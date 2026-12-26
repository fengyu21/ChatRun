import asyncio
import json
import math

import httpx
import pytest
import sqlalchemy as sa
from app.agent.model import OpenAIChatModel
from app.agent.model_wire import (
    INPUT_ESTIMATOR,
    INPUT_METER_VERSION,
    InputCalibrator,
    input_size,
    script_heuristic_tokens,
    tool_message_size,
    utf8_input_estimate,
    wire_input_size,
)
from app.agent.runtime import AgentLoop
from app.agent.tools import ToolRegistry
from app.agent.web_search import SearchHit, SearchResult, register_web_search
from app.config import Settings
from app.contracts import ContextMessage, ModelRequest, ToolResult
from app.db.schema import runs
from conftest import (
    chat_chunk,
    conversation,
    database_settings,
    persisted_events,
    running_app,
    sse_response,
    submit,
    wait_run,
)
from test_context_compaction import (
    WireModel,
    checkpoints,
    configured,
    events_of,
    is_summary,
    output,
    send,
)
from test_file_upload_http import live_api


def test_script_heuristic_weights_and_utf8_separation():
    english = "hello world " * 100  # 1200 ASCII letters/spaces -> 360 tokens
    chinese = "中文测试样本。" * 100  # 700 CJK chars/punct -> 840 tokens (vs 2100 UTF-8 bytes)
    digits = "0123456789" * 100  # 1000 ASCII digits -> 500 tokens
    punct = "{}[]:,\"\\'\n" * 100  # 1000 ASCII punctuation/syntax -> 1000 tokens
    cyrillic = "Привет" * 100  # 600 2-byte non-ASCII -> 1200 tokens
    emoji = "🧪🙂" * 100  # 200 4-byte emoji -> 500 tokens (capped at 2.5 vs 4.0 UTF-8 bytes)

    assert script_heuristic_tokens("") == 0
    assert script_heuristic_tokens(english) == 360
    assert script_heuristic_tokens(english) < len(english.encode("utf-8")) // 3 + 1
    assert script_heuristic_tokens(chinese) == 840
    assert len(chinese.encode("utf-8")) == 2100
    assert script_heuristic_tokens(chinese) * 2.5 == len(chinese.encode("utf-8"))
    assert script_heuristic_tokens(digits) == 500
    assert script_heuristic_tokens(punct) == 1000
    assert script_heuristic_tokens(cyrillic) == 1200
    assert script_heuristic_tokens(emoji) == 500
    assert script_heuristic_tokens(emoji) < len(emoji.encode("utf-8"))

    request = ModelRequest(messages=[ContextMessage(role="user", content=chinese)])
    raw = input_size(request)
    scaled_down = input_size(request, scale=0.7)
    scaled_up = input_size(request, scale=1.5)
    assert raw.wire_bytes == scaled_down.wire_bytes == scaled_up.wire_bytes
    assert raw.characters == scaled_down.characters == scaled_up.characters
    assert scaled_down.estimated_tokens == math.ceil(raw.estimated_tokens * 0.7)
    assert scaled_up.estimated_tokens == math.ceil(raw.estimated_tokens * 1.5)
    assert raw.estimated_tokens < utf8_input_estimate(request)


@pytest.mark.parametrize("scale", [0.5, 0.75, 1.0, 1.35, 2.0])
def test_script_heuristic_is_monotonic_and_tool_subadditive(scale):
    chunks = ["hello ", "12345", "中文内容，标点。", '{"k":"v\\n"}', "Привет", "🧪🚀"]
    prefix = ""
    previous_text = 0
    previous_payload = 0
    for chunk in chunks:
        prefix += chunk
        current_text = script_heuristic_tokens(prefix)
        assert current_text >= previous_text
        previous_text = current_text

        payload = {
            "messages": [
                {"role": "system", "content": "s"},
                {"role": "user", "content": prefix},
            ]
        }
        current_payload = wire_input_size(payload, scale=scale).estimated_tokens
        assert current_payload >= previous_payload
        previous_payload = current_payload

    base_payload = {
        "messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "查看中文报告和 JSON 结果。"},
        ]
    }
    tool = ToolResult(
        tool_call_id="call_1",
        name="read_document",
        result={"text": '第 1 页: "数据" \\ 123 🧪'},
    )
    with_tool_payload = {
        "messages": [
            *base_payload["messages"],
            {"role": "tool", "tool_call_id": tool.tool_call_id, "content": tool.model_dump_json()},
        ]
    }
    before = wire_input_size(base_payload, scale=scale).estimated_tokens
    after = wire_input_size(with_tool_payload, scale=scale).estimated_tokens
    tool_est = tool_message_size(tool, scale=scale).estimated_tokens
    assert after <= before + tool_est


def test_input_calibrator_warmup_ema_clamps_and_restore():
    cal = InputCalibrator()
    assert cal.scale == 1.0 and cal.samples == 0
    assert cal.scale_tokens(0) == 0
    assert cal.scale_tokens(100) == 100

    # Ignores tiny warmup samples, None, zero, negative, and booleans.
    assert cal.observe(31, 100) == 1.0
    assert cal.observe(100, None) == 1.0
    assert cal.observe(None, 100) == 1.0
    assert cal.observe(100, 0) == 1.0
    assert cal.observe(100, -50) == 1.0
    assert cal.observe(True, 100) == 1.0
    assert cal.observe(100, True) == 1.0
    assert cal.samples == 0

    # Dense tokenizer (0.7x) -> first valid sample sets scale directly.
    assert cal.observe(1000, 700) == pytest.approx(0.7)
    assert cal.samples == 1
    assert cal.scale_tokens(100) == 70
    # Second valid sample blends via EMA (alpha=0.5).
    assert cal.observe(1000, 900) == pytest.approx(0.8)
    assert cal.samples == 2

    # Sparse tokenizer (1.5x).
    sparse = InputCalibrator()
    assert sparse.observe(1000, 1500) == pytest.approx(1.5)
    assert sparse.scale_tokens(101) == math.ceil(101 * 1.5)

    # Extreme/bogus values clamp strictly to [MIN_SCALE, MAX_SCALE].
    low = InputCalibrator()
    assert low.observe(1000, 10) == InputCalibrator.MIN_SCALE
    high = InputCalibrator()
    assert high.observe(1000, 99_999) == InputCalibrator.MAX_SCALE
    # Per-sample ratio clamp [0.4, 2.5] before EMA blend.
    blended = InputCalibrator()
    blended.observe(1000, 1000)  # scale = 1.0
    assert blended.observe(1000, 99_999) == pytest.approx(0.5 * 2.5 + 0.5 * 1.0)
    assert blended.observe(1000, 1) == pytest.approx(0.5 * 0.4 + 0.5 * 1.75)

    # Deterministic replay from persisted steps (skips tool steps, v1 steps, and missing usage).
    steps = [
        {
            "kind": "model",
            "usage": {
                "input_measurement": {
                    "version": 1,
                    "estimated_tokens": 500,
                    "provider_tokens": 250,
                }
            },
        },
        {
            "kind": "model",
            "usage": {
                "input_measurement": {
                    "version": INPUT_METER_VERSION,
                    "raw_estimated_tokens": 1000,
                    "provider_tokens": 700,
                }
            },
        },
        {"kind": "tool", "usage": None},
        {
            "kind": "model",
            "usage": {
                "input_measurement": {
                    "version": INPUT_METER_VERSION,
                    "raw_estimated_tokens": 2000,
                    "provider_tokens": None,
                }
            },
        },
        {
            "kind": "model",
            "usage": {
                "input_measurement": {
                    "version": INPUT_METER_VERSION,
                    "raw_estimated_tokens": 1000,
                    "provider_tokens": 900,
                }
            },
        },
    ]
    replayed = InputCalibrator()
    replayed.restore_from_steps(steps)
    assert replayed.scale == pytest.approx(cal.scale)
    assert replayed.samples == cal.samples


@pytest.mark.parametrize("ratio", [0.7, 1.5])
async def test_multiturn_tool_loop_calibrates_subsequent_iterations(tmp_path, ratio):
    sent = []

    def handle(request):
        body = json.loads(request.content)
        sent.append(body)
        wire = {key: body[key] for key in ("messages", "tools") if key in body}
        raw_tokens = wire_input_size(wire).estimated_tokens
        provider_tokens = round(raw_tokens * ratio)
        if len(sent) == 1:
            return sse_response(
                [
                    chat_chunk(
                        {
                            "tool_calls": [
                                dict(
                                    index=0,
                                    id="call-search",
                                    type="function",
                                    function=dict(
                                        name="web_search",
                                        arguments=json.dumps({"query": "calibration"}),
                                    ),
                                )
                            ]
                        }
                    ),
                    chat_chunk(finish="tool_calls"),
                    chat_chunk(
                        usage=dict(
                            prompt_tokens=provider_tokens,
                            completion_tokens=10,
                            total_tokens=provider_tokens + 10,
                        )
                    ),
                ]
            )
        return sse_response(
            [
                chat_chunk({"content": "Calibrated answer."}),
                chat_chunk(finish="stop"),
                chat_chunk(
                    usage=dict(
                        prompt_tokens=provider_tokens,
                        completion_tokens=6,
                        total_tokens=provider_tokens + 6,
                    )
                ),
            ]
        )

    class StubSearch:
        async def search(self, query):
            return SearchResult(
                hits=[
                    SearchHit(
                        title="Calibration reference",
                        url="https://example.com/cal",
                        snippet="Online calibration aligns estimates with provider usage.",
                    )
                ]
            )

    settings = Settings(
        model_base_url="http://model.test/v1", model_api_key="test", model_name="cal-fixture"
    )
    model = OpenAIChatModel(settings, transport=httpx.MockTransport(handle))
    try:
        async with running_app(
            tmp_path, model=model, model_name=settings.model_name, search=StubSearch()
        ) as (api, client):
            room = await conversation(client)
            accepted = await submit(client, room, "请搜索并汇总 calibration 的关键说明。")
            rid = accepted.json()["run_id"]
            assert (await wait_run(client, rid))["state"] == "succeeded"

            steps = await api.state.store.list_steps(rid)
            model_steps = [step for step in steps if step["kind"] == "model"]
            assert len(model_steps) == 2
            trace = await persisted_events(api.state.store, rid)
            stats = events_of(trace, "context.stats")
            assert len(stats) == 2

            # Iteration 1 runs uncalibrated (scale=1.0).
            m1 = model_steps[0]["usage"]["input_measurement"]
            assert m1["estimator"] == INPUT_ESTIMATOR
            assert m1["version"] == INPUT_METER_VERSION
            assert m1["calibration_scale"] == 1.0
            assert stats[0]["calibration_scale"] == 1.0
            assert m1["estimated_tokens"] == m1["raw_estimated_tokens"]

            expected_scale = InputCalibrator().observe(
                m1["raw_estimated_tokens"], m1["provider_tokens"]
            )
            # Iteration 2 uses calibrated scale from iteration 1's provider usage.
            m2 = model_steps[1]["usage"]["input_measurement"]
            assert m2["calibration_scale"] == round(expected_scale, 4)
            assert stats[1]["calibration_scale"] == round(expected_scale, 4)
            assert m2["estimated_tokens"] == math.ceil(m2["raw_estimated_tokens"] * expected_scale)
            assert stats[1]["estimated_input_tokens"] == m2["estimated_tokens"]
    finally:
        await model.close()


async def test_takeover_reconstructs_calibration_scale_from_persisted_steps(tmp_path):
    sent = []
    tool_started = asyncio.Event()
    release_tool = asyncio.Event()
    target_ratio = 0.65

    def handle(request):
        body = json.loads(request.content)
        sent.append(body)
        wire = {key: body[key] for key in ("messages", "tools") if key in body}
        raw_tokens = wire_input_size(wire).estimated_tokens
        provider_tokens = round(raw_tokens * target_ratio)
        if len(sent) == 1:
            return sse_response(
                [
                    chat_chunk(
                        {
                            "tool_calls": [
                                dict(
                                    index=0,
                                    id="takeover-search",
                                    type="function",
                                    function=dict(
                                        name="web_search",
                                        arguments=json.dumps({"query": "takeover"}),
                                    ),
                                )
                            ]
                        }
                    ),
                    chat_chunk(finish="tool_calls"),
                    chat_chunk(
                        usage=dict(
                            prompt_tokens=provider_tokens,
                            completion_tokens=8,
                            total_tokens=provider_tokens + 8,
                        )
                    ),
                ]
            )
        return sse_response(
            [
                chat_chunk({"content": "Recovered calibrated answer."}),
                chat_chunk(finish="stop"),
                chat_chunk(
                    usage=dict(
                        prompt_tokens=provider_tokens,
                        completion_tokens=5,
                        total_tokens=provider_tokens + 5,
                    )
                ),
            ]
        )

    class BlockingSearch:
        async def search(self, query):
            if not tool_started.is_set():
                tool_started.set()
                await release_tool.wait()
            return SearchResult(
                hits=[
                    SearchHit(
                        title="Takeover note",
                        url="https://example.com/takeover",
                        snippet="Worker 2 recovered calibration from persisted step usage.",
                    )
                ]
            )

    async def allowed():
        return None

    settings = Settings(
        model_base_url="http://model.test/v1", model_api_key="test", model_name="takeover-fixture"
    )
    model = OpenAIChatModel(settings, transport=httpx.MockTransport(handle))
    try:
        async with running_app(
            tmp_path,
            embedded_worker=False,
            model=model,
            model_name=settings.model_name,
        ) as (api, client):
            store = api.state.store
            room = await conversation(client)
            accepted = await submit(client, room, "请检索并验证接管后的 token 校准恢复。")
            rid = accepted.json()["run_id"]

            tools = ToolRegistry()
            register_web_search(tools, BlockingSearch())
            agent1 = AgentLoop(store, model, tools, api.state.settings)
            first_claim = await store.claim_run("worker-1", 30)
            task1 = asyncio.create_task(agent1.execute(first_claim, allowed))
            try:
                async with asyncio.timeout(5):
                    await tool_started.wait()
            finally:
                task1.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task1

            # Expire Worker 1's lease and take over with a fresh AgentLoop (Worker 2).
            async with store.transaction() as db:
                await db.execute(
                    runs.update()
                    .where(runs.c.id == rid)
                    .values(lease_until=sa.func.clock_timestamp())
                )
            recovered = (await store.reap_expired("worker-2", 30)).run
            assert recovered["fencing_token"] == 2
            release_tool.set()

            agent2 = AgentLoop(store, model, tools, api.state.settings)
            await agent2.execute(recovered, allowed)
            assert (await wait_run(client, rid))["state"] == "succeeded"

            steps = await store.list_steps(rid)
            model_steps = [step for step in steps if step["kind"] == "model"]
            assert len(model_steps) == 2
            m1 = model_steps[0]["usage"]["input_measurement"]
            m2 = model_steps[1]["usage"]["input_measurement"]
            expected_scale = InputCalibrator().observe(
                m1["raw_estimated_tokens"], m1["provider_tokens"]
            )
            assert m1["calibration_scale"] == 1.0
            assert m2["calibration_scale"] == round(expected_scale, 4)
            assert m2["estimated_tokens"] == math.ceil(m2["raw_estimated_tokens"] * expected_scale)
            trace = await persisted_events(store, rid)
            stats = events_of(trace, "context.stats")
            assert stats[-1]["calibration_scale"] == round(expected_scale, 4)
    finally:
        await model.close()


async def test_chinese_conversation_avoids_premature_summary_but_compresses_and_recovers(tmp_path):
    db = await database_settings(tmp_path)
    # Base request (no memory) is ~1857 tokens.
    # 4 turns x 500 Chinese chars = 2000 Chinese chars:
    # - Legacy UTF-8 bytes: ~6000 bytes + ~4200 base = ~10,200 (far above 6,000 waterline!).
    # - script_heuristic_v2: ~2400 tokens + ~1857 base = ~4,500 (below 6,000 waterline).
    window = 7_500  # input_budget=7116, waterline=6000

    async with live_api(configured(db, 24_000), model=WireModel()) as (_api, client):
        conv = await conversation(client)
        for index in range(4):
            await send(client, conv, f"第{index + 1}轮讨论：" + "中文内容测试" * 80)

    # 1. Well within real token budget -> must NOT trigger premature rolling summary.
    probe = WireModel()
    async with live_api(configured(db, window), model=probe) as (api, client):
        run_id = await send(client, conv, "请继续总结上述中文材料的核心结论。")
        trace = await persisted_events(api.state.store, run_id)
        (stats,) = events_of(trace, "context.stats")
        assert stats["compression_reason"] == "below_waterline"
        assert stats["summary_calls"] == 0
        assert stats["utf8_bytes_estimate"] > stats["waterline_tokens"]
        assert stats["estimated_input_tokens"] < stats["waterline_tokens"]
        assert not await checkpoints(api.state.store, conv)

    # 2. If upstream still rejects with context_length_exceeded below waterline,
    #    prepare_replacement compresses and recovers cleanly.
    business_calls = 0

    def reject_once(body):
        nonlocal business_calls
        if is_summary(body):
            return output("早期中文讨论摘要：已核对全部核心要点。")
        business_calls += 1
        if business_calls == 1:
            return httpx.Response(
                400,
                json={"error": {"code": "context_length_exceeded", "message": "Fixture limit"}},
            )
        return output("已通过替换压缩完成回答。")

    fallback_model = WireModel(reject_once)
    async with live_api(configured(db, window), model=fallback_model) as (api, client):
        run_id = await send(client, conv, "模拟上游拒绝时的回退压缩。")
        trace = await persisted_events(api.state.store, run_id)
        steps = await api.state.store.list_steps(run_id)
        assert len(steps) == 2
        assert steps[0]["error"]["code"] == "model_context_rejected"
        assert steps[1]["parent_step_id"] == steps[0]["id"]
        assert any(is_summary(req) for req in fallback_model.requests)
        assert len(await checkpoints(api.state.store, conv)) == 1
        assert trace[-1]["type"] == "run.finished"

    # 3. Adding more Chinese turns genuinely above waterline triggers rolling summary normally.
    async with live_api(configured(db, 24_000, context_policy="p1"), model=WireModel()) as (
        _api,
        client,
    ):
        for index in range(5):
            await send(client, conv, f"后续第{index + 1}轮：" + "实验对比记录" * 160)

    compress_model = WireModel()
    async with live_api(configured(db, window), model=compress_model) as (api, client):
        run_id = await send(client, conv, "现在真正超过水位线，请压缩并回答。")
        trace = await persisted_events(api.state.store, run_id)
        (stats,) = events_of(trace, "context.stats")
        assert stats["compression_reason"] == "committed"
        assert stats["summary_calls"] == 1
        assert len(await checkpoints(api.state.store, conv)) == 2
