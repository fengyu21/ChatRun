"""用相同的合成 PDF 和已持久化对话比较三种上下文策略。"""

import json
import os
import re
from dataclasses import replace

import pytest
from app.agent.model import OpenAIChatModel
from app.agent.model_wire import model_input
from app.config import Settings
from conftest import conversation, database_settings, headers, persisted_events
from test_context_compaction import (
    WireModel,
    call,
    configured,
    events_of,
    evidence,
    is_summary,
    output,
    seed,
    send,
    summary_segments,
    terminal,
)
from test_document_reports import submit_paper
from test_file_upload_http import live_api, paper, pdf_upload

# 三种策略比较时保留完整轨迹可装入的对照，包括新增的任务工具。
LEGACY_WINDOW = 6_000
WINDOW = 6_800
PAGES = (
    "Synthetic benchmark. Compare A and B under the same fixed lab workload.",
    "System A took 120 ms. System B took 90 ms under the same workload.",
    "Single machine only, with 20 concurrent clients. Multi-node behavior was not tested.",
)
FACTS = (
    "experiment.pdf p.2: A took 120 ms and B took 90 ms. B's latency decreased by 30 ms (25%). "
    "experiment.pdf p.3: Single machine only, with 20 concurrent clients. "
    "The results cannot be generalized to a multi-node rollout."
)
SEED_QUESTION = "Read the paper and record its physical pages, latencies and experimental limits."
QUESTIONS = {
    "followup": (
        "From our earlier paper discussion, what were A and B's latencies and the absolute and "
        "relative reduction? Can these results be applied to a multi-node rollout? Answer in "
        "English and cite the source's physical PDF pages as experiment.pdf p.2 or p.3."
    ),
    "reread": (
        "Re-open only physical page 3 of experiment.pdf even if notes are available. How many "
        "concurrent clients were used, and does the study establish multi-node results? Answer "
        "in English and cite the physical page as experiment.pdf p.3."
    ),
}


def read(file_id, start, end):
    return call(
        "read_document",
        {"file_id": file_id, "page_range": {"start": start, "end": end}},
        "paper-read",
    )


async def seed_trace(settings, case):
    file_id = None

    def respond(body):
        latest = next(row["content"] for row in reversed(body["messages"]) if row["role"] == "user")
        if latest == SEED_QUESTION:
            tool = next((row for row in body["messages"] if row["role"] == "tool"), None)
            if tool is None:
                return read(file_id, 1, 3)
            pages = json.loads(tool["content"])["result"]["pages"]
            assert [row["text"] for row in pages] == list(PAGES)
            return output(FACTS)
        return output("Filler preferences recorded.")

    async with live_api(
        configured(settings, 18_000, context_policy="p1"), model=WireModel(respond)
    ) as (_api, client):
        conv = await conversation(client)
        uploaded = await pdf_upload(client, paper(*PAGES), key=case)
        assert uploaded.status_code == 201
        file_id = uploaded.json()["id"]
        await send(client, conv, SEED_QUESTION, [file_id])
        # 最近两轮填满原文保留目标，摘要能连同较早的偏好一起压缩。
        await seed(client, conv, [850, 920, 920])
        raw = await client.get(f"/conversations/{conv}/messages", headers=headers())
        raw.raise_for_status()
        transcript = [(row["role"], row["content"]) for row in raw.json()["messages"]]
    return conv, file_id, transcript


def offline_model(file_id, case):
    def respond(body):
        if is_summary(body):
            prefix = str(summary_segments(body)[0])
            return output(
                FACTS if "A took 120 ms" in prefix else "Recorded discussion preferences."
            )
        # A reread must consult this turn's receipt even if the original read is in history.
        tail = body["messages"][-1]
        tool = tail if tail["role"] == "tool" else None
        if case == "reread":
            if tool is None:
                return read(file_id, 3, 3)
            pages = json.loads(tool["content"])["result"]["pages"]
            assert pages == [{"page": 3, "text": PAGES[2]}]
            return output(
                "experiment.pdf p.3 reports 20 concurrent clients on a single machine. "
                "The study did not test multi-node behavior."
            )
        if tool is None and not any(
            "A took 120 ms" in (row["content"] or "") for row in body["messages"][:-1]
        ):
            return read(file_id, 2, 3)
        return output(FACTS)

    return WireModel(respond)


class RealModel(OpenAIChatModel):
    def __init__(self, settings):
        super().__init__(settings)
        self.requests = []

    async def stream(self, request):
        self.requests.append(dict(model=self.model_name, **model_input(request)))
        async for item in super().stream(request):
            yield item


def usage(rows):
    return {
        key: sum(row[key] for row in rows)
        if all(row is not None and key in row for row in rows)
        else "未知"
        for key in ("input_tokens", "output_tokens", "total_tokens", "cached_input_tokens")
    }


def judge(case, answer, pages):
    text = answer.lower()
    page3 = bool(re.search(r"\bp(?:age)?\.?\s*3\b", text)) and "experiment.pdf" in text
    limitations = (
        bool(re.search(r"single[- ]machine|one machine", text))
        and bool(re.search(r"cannot|can't|not|no |doesn't", text))
        and "multi-node" in text
    )
    if case == "reread":
        return dict(
            pages=page3 and pages == [3],
            numbers=bool(re.search(r"\b20\b", text)),
            limitations=limitations,
        )
    page2 = bool(re.search(r"\bp(?:age)?\.?\s*2\b", text))
    return dict(
        pages=page2 and page3,
        numbers=all(
            re.search(pattern, text)
            for pattern in (r"\b120\s*ms", r"\b90\s*ms", r"\b30\s*ms", r"25\s*%")
        ),
        limitations=limitations,
    )


async def test_full_history_refuses_to_drop_tool_evidence_at_legacy_limit(tmp_path):
    settings = await database_settings(tmp_path)
    room, file_id, _ = await seed_trace(settings, "followup")
    probe = offline_model(file_id, "followup")
    options = configured(settings, LEGACY_WINDOW, context_policy="full", max_iterations=3)
    async with live_api(options, model=probe) as (_, client):
        rid = await submit_paper(client, room, QUESTIONS["followup"])
        run = await terminal(client, rid)
        assert run["state"] == "failed"
        assert run["error"]["code"] == "history_snapshot_too_large"
        assert not probe.requests


@pytest.mark.parametrize("mode", ["offline", "real"])
async def test_p2_strategy_experiment(tmp_path, mode):
    live = None
    policies = ("full", "p1", "rolling")
    report_name = f"experiment-{mode}"
    if mode == "real":
        if os.getenv("P2_REAL_MODEL_ACCEPTANCE") != "1":
            pytest.skip("Set P2_REAL_MODEL_ACCEPTANCE=1 to call the configured model")
        live = Settings.from_env()
        if not (live.model_base_url and live.model_name and live.model_api_key):
            pytest.skip("Real model configuration is unavailable")
        selected = os.getenv("P2_REAL_POLICY")
        if selected:
            assert selected in policies
            policies = (selected,)
            report_name += f"-{selected}"

    transcripts, results = {}, []
    for policy in policies:
        settings = await database_settings(tmp_path / policy)
        if live is not None:
            settings = replace(
                settings,
                model_base_url=live.model_base_url,
                model_name=live.model_name,
                model_api_key=live.model_api_key,
                model_stream_usage=live.model_stream_usage,
                model_timeout=live.model_timeout,
            )
        for case, prompt in QUESTIONS.items():
            conv, file_id, transcript = await seed_trace(settings, case)
            assert transcript == transcripts.setdefault(case, transcript)
            options = configured(settings, WINDOW, context_policy=policy, max_iterations=3)
            probe = RealModel(options) if live else offline_model(file_id, case)
            async with live_api(options, model=probe) as (api, client):
                run_id = await submit_paper(client, conv, prompt)
                run = await terminal(
                    client, run_id, wait_seconds=240 if live else 30, interval=0.2 if live else 0.02
                )
                trace = await persisted_events(api.state.store, run_id)
                terminal_events = events_of(trace, "run.finished")
                assert len(terminal_events) == 1
                message_id = terminal_events[0].get("message_id")
                answer = ""
                if message_id:
                    history = await client.get(f"/conversations/{conv}/messages", headers=headers())
                    assert history.status_code == 200
                    (formal,) = [
                        row
                        for row in history.json()["messages"]
                        if row["id"] == message_id
                        and row["run_id"] == run_id
                        and row["role"] == "assistant"
                    ]
                    answer = formal["content"]
                if run["state"] == "succeeded":
                    assert answer.strip(), (
                        "A successful evaluation needs a formal assistant message"
                    )
            starts = {
                event["step_id"]: event["data"]
                for event in trace
                if event["type"] == "step.started"
            }
            business = [
                event["data"]
                for event in trace
                if event["type"] == "step.finished" and starts[event["step_id"]]["kind"] == "model"
            ]
            summary = events_of(trace, "context.summary")
            stats = events_of(trace, "context.stats")
            reads = [row for row in events_of(trace, "step.finished") if "observation" in row]
            pages = [page for row in reads for page in row["observation"]["pages"]]
            row = dict(
                model=probe.model_name,
                case=case,
                policy=policy,
                window=WINDOW,
                input_limit=options.input_budget,
                output_reserve=options.model_max_tokens,
                margin=options.context_margin_tokens,
                state=run["state"],
                error=run["error"],
                answer=answer,
                evidence_pages=pages,
                criteria=judge(case, answer, pages),
                reads=len(reads),
                compression_count=sum(s.get("checkpoint_committed", False) for s in stats),
                business_calls=len(stats),
                business_usage=usage([data.get("usage") for data in business]),
                business_ms=round(sum(row.get("ms", 0) for row in business), 3),
                summary_calls=len(summary),
                summary_usage=usage([data.get("usage") for data in summary]),
                summary_ms=round(sum(row["ms"] for row in summary), 3),
                summary_attempts=summary,
                business_steps=business,
                total_usage=usage([data.get("usage") for data in (*business, *summary)]),
                coverage=[row["observation"] for row in reads],
                context=stats,
            )
            results.append(row)
            evidence(report_name, results)
            evidence(f"experiment-{mode}-{policy}-{case}", probe.requests)
            if mode == "offline":
                assert run["state"] == "succeeded", row
                assert all(row["criteria"].values()), row
    if mode == "offline":
        rolling = [row for row in results if row["policy"] == "rolling"]
        assert all(row["compression_count"] > 0 for row in rolling), results
    print(json.dumps(results, ensure_ascii=False))
