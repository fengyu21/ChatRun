import asyncio
import logging
from contextlib import aclosing
from itertools import count
from time import perf_counter

from pydantic import ValidationError

from app.agent.clients import ModelClient
from app.agent.context import RunContext
from app.agent.context_budget import omitted_tool_result
from app.agent.model_wire import (
    SUPPORTED_METER_VERSIONS,
    estimate_tool_message_tokens,
    input_usage,
    tool_message_size,
)
from app.agent.tool_loop import LOOP_VERSION, ToolLoop, call_fingerprint, result_fingerprint
from app.agent.tools import ToolExecutionContext, ToolRegistry
from app.agent.visible_output import VisibleOutput
from app.config import Settings
from app.contracts import (
    ExecutionError,
    ModelDelta,
    ModelResponse,
    RunError,
    ToolResult,
    failure,
)
from app.db.chat_history import ChatInputsChanged
from app.db.execution import RunExecution, current_attempt_error, interrupted, output_message
from app.db.store import Store
from app.streaming.stream_protocol import WorkerEvent

DELTA_FLUSH_INTERVAL = 0.1
logger = logging.getLogger(__name__)


def loop_reply(call):
    return ToolResult(
        tool_call_id=call.id,
        name=call.name,
        result={
            "warning": "tool_loop_detected",
            "guidance": "Reuse the previous result, try a different approach, or answer now.",
        },
    )


def input_window_rejected(error):
    return (
        error.error.source == "model"
        and error.error.category == "limit"
        and error.error.code == "model_context_rejected"
        and not error.outcome_unknown
    )


class AgentLoop:
    def __init__(self, store: Store, model: ModelClient, tools: ToolRegistry, settings: Settings):
        self.store, self.model, self.tools, self.settings = store, model, tools, settings

    async def execute(self, run: dict, wait_for_lease, visible=None) -> str | None:
        if visible is None:
            visible = VisibleOutput()
        execution = RunExecution(self.store, run)
        limits = await execution.initialize(self.settings)

        async def before_summary():
            await wait_for_lease()
            await execution.authorize_summary()

        context = await RunContext.load(
            self.store, self.model, self.tools, self.settings, run, before_summary
        )
        resuming = run["fencing_token"] > 1
        rows = await execution.load_steps() if resuming else []
        context.calibrator.restore_from_steps(rows)
        models = {row["iteration"]: row for row in rows if row["kind"] == "model"}
        tools = {row["tool_call_id"]: row for row in rows if row["kind"] == "tool"}
        resume_at = max(
            (
                row["iteration"]
                for row in models.values()
                if row["execution"] or row["parent_step_id"]
            ),
            default=0,
        )
        references = {
            output_message(row).model_dump_json(): [row["kind"], row["id"]]
            for row in rows
            if row["output"] is not None and row["state"] == "succeeded"
        }
        run_text, seen_calls = [], set()
        total_usage, usage_complete, output_size = {}, True, 0
        policy = limits.get("loop_policy", {})
        detector = ToolLoop(policy) if policy.get("version") == LOOP_VERSION else None
        max_iterations, max_tools = limits["max_iterations"], limits["max_tool_calls"]
        decision_count = 0

        for iteration in count(1):
            step = models.get(iteration)
            following = models.get(iteration + 1)
            if (
                step
                and following
                and following["parent_step_id"] == step["id"]
                and step["state"] == "failed"
                and step["output"] is None
                and (step["error"] or {}).get("code") == "model_context_rejected"
            ):
                continue
            decision_count += 1
            if max_iterations is not None and decision_count > max_iterations:
                raise failure(
                    "limit", "too_many_iterations", "Agent iteration budget exceeded", "runtime"
                )
            if iteration < resume_at:
                output = self._saved_model(step)
                await execution.note_recovery(step["id"], "reused_result")
                completed = []
                for call in output.tool_calls:
                    tool = tools.get(call.id)
                    if not tool or tool["parent_step_id"] != step["id"] or not tool["output"]:
                        raise interrupted()
                    await execution.note_recovery(tool["id"], "reused_result")
                    seen_calls.add(call.id)
                    if item := tool["execution"].get("loop"):
                        completed.append((tool["id"], item))
                if detector is not None:
                    detector.record(completed)
            else:
                remaining_tools = None if max_tools is None else max_tools - len(seen_calls)
                if step and step["execution"]:
                    request, current = await execution.restore_model(step, rows)
                    context.restore_batch(request, current, step["execution"])
                    step_id = step["id"]
                elif step and step["parent_step_id"]:
                    source = models[iteration - 1]
                    frozen, current = await execution.restore_model(source, rows)
                    context.restore_batch(frozen, current, source["execution"])
                    request = await context.prepare_replacement(
                        execution, step, source, frozen, remaining_tools
                    )
                    step_id = step["id"]
                    await execution.checkpoint_model(
                        step_id, request, context, references, replaces=source["id"]
                    )
                else:
                    step_id = step["id"] if step else None
                    snapshot = (
                        context.current,
                        context.metadata_index,
                        list(context.base_inventory),
                        set(context.announced_file_ids),
                        context.metadata_anchored,
                    )
                    for attempt in range(3):
                        step_id, request = await context.prepare_model_step(
                            iteration,
                            remaining_tools,
                            step_id=step_id,
                            close_epoch=detector.close_epoch if detector is not None else None,
                        )
                        try:
                            await execution.checkpoint_model(step_id, request, context, references)
                        except ChatInputsChanged as exc:
                            if attempt == 2:
                                raise failure(
                                    "limit",
                                    "context_file_access_revoked",
                                    "Attachment access kept changing during preparation",
                                    "runtime",
                                ) from exc
                            (
                                context.current,
                                context.metadata_index,
                                context.base_inventory,
                                context.announced_file_ids,
                                context.metadata_anchored,
                            ) = snapshot
                        else:
                            break

                try:
                    output, step_usage = await self._model_step(
                        execution,
                        context,
                        step_id,
                        step,
                        request,
                        limits,
                        output_size,
                        wait_for_lease,
                        visible,
                    )
                except ExecutionError as exc:
                    if not input_window_rejected(exc):
                        raise
                    if step and step["parent_step_id"]:
                        raise failure(
                            "limit",
                            "context_too_large",
                            "Model rejected the compressed input",
                            "runtime",
                        ) from exc
                    if not await execution.reserve_context_replacement(step_id, exc.error):
                        raise
                    rows = await execution.load_steps()
                    models.update({row["iteration"]: row for row in rows if row["kind"] == "model"})
                    decision_count -= 1
                    continue

            if output.text:
                run_text.append(output.text)
                output_size += len(output.text)
            if output.usage is None:
                usage_complete = False
            else:
                for key in ("input_tokens", "output_tokens", "total_tokens"):
                    total_usage[key] = total_usage.get(key, 0) + getattr(output.usage, key)

            if iteration < resume_at:
                continue
            if not output.tool_calls:
                return await self.store.succeed_run(
                    run,
                    step_id,
                    "".join(run_text),
                    usage=total_usage if usage_complete else None,
                    step_usage=step_usage,
                )

            batch_ids = {call.id for call in output.tool_calls}
            if len(batch_ids) != len(output.tool_calls) or not batch_ids.isdisjoint(seen_calls):
                raise failure(
                    "tool_error", "duplicate_tool_call", "Model repeated a tool call id", "model"
                )
            context.append_calls(output)
            references[context.current[-1].model_dump_json()] = ["model", step_id]
            metered = context.batch_meter_version in SUPPORTED_METER_VERSIONS
            scale = context.calibrator.scale
            reserves = (
                [self.tools.receipt_reserve(call, scale=scale) for call in output.tool_calls]
                if metered
                else []
            )
            decisions = [None] * len(output.tool_calls)
            if detector is not None:
                decisions = detector.decisions(
                    context.input_epoch,
                    [call_fingerprint(self.tools, call) for call in output.tool_calls],
                )
                if metered:
                    for index, (call, decision) in enumerate(
                        zip(output.tool_calls, decisions, strict=True)
                    ):
                        if decision.get("action") in {"warn", "repeat"}:
                            reserves[index] = max(
                                reserves[index],
                                estimate_tool_message_tokens(loop_reply(call), scale=scale),
                            )
            after_batch = (
                None if max_tools is None else max(0, max_tools - len(seen_calls) - len(batch_ids))
            )
            completed = []
            for index, call in enumerate(output.tool_calls):
                seen_calls.add(call.id)
                if max_tools is not None and len(seen_calls) > max_tools:
                    raise failure(
                        "limit",
                        "too_many_tool_calls",
                        "Tool call budget exceeded",
                        "runtime",
                    )
                old = tools.get(call.id)
                loop_info = decisions[index]
                if old:
                    if old["parent_step_id"] != step_id or old["execution"]["index"] != index:
                        raise interrupted()
                    tool_step, budget = old["id"], old["execution"]["budget"]
                    budget_version = old["execution"].get("input_meter_version")
                    tool_scale = old["execution"].get("calibration_scale", scale)
                    loop_info = old["execution"].get("loop")
                else:
                    remaining = len(output.tool_calls) - index
                    budget_version = context.batch_meter_version
                    tool_scale = scale
                    if metered:
                        spare = context.tool_input_headroom(after_batch) - sum(reserves[index:])
                        if spare < 0:
                            raise failure(
                                "limit",
                                "context_too_large",
                                "The tool batch and its required replies exceed model input budget",
                                "runtime",
                            )
                        budget = reserves[index] + spare // remaining
                    else:
                        remaining_tools = None if max_tools is None else max_tools - len(seen_calls)
                        headroom = context.tool_input_headroom(remaining_tools)
                        budget = max(0, headroom // remaining)
                    tool_step = await self.store.start_step(
                        run,
                        "tool",
                        iteration,
                        tool_name=call.name,
                        parent_step_id=step_id,
                        tool_call_id=call.id,
                        execution=dict(
                            version=1,
                            index=index,
                            budget=budget,
                            input_meter_version=budget_version,
                            calibration_scale=tool_scale,
                            read_only=self.tools.is_read_only(call.name),
                            loop=loop_info,
                        ),
                    )
                tool_context = ToolExecutionContext(
                    run_id=run["id"],
                    step_id=tool_step,
                    tool_call_id=call.id,
                    tenant_id=run["tenant_id"],
                    user_id=run["user_id"],
                    result_budget=budget,
                    lease=execution.lease,
                    memory_versions=context.memory_versions,
                    memory_write_allowed=context.memory_write_allowed,
                    input_meter_version=budget_version,
                    calibration_scale=tool_scale,
                    result_wire_limit=self.tools.result_wire_limit(call.name),
                )
                result, loop_info = await self._tool_step(
                    execution,
                    call,
                    old,
                    tool_context,
                    limits,
                    wait_for_lease,
                    loop_info,
                )
                if loop_info is not None:
                    completed.append((tool_step, loop_info))
                context.append_result(result)
                references[context.current[-1].model_dump_json()] = ["tool", tool_step]
            if detector is not None:
                detector.record(completed)

    @staticmethod
    def _saved_model(step):
        if not step or step["output"] is None:
            raise interrupted()
        return ModelResponse.model_validate_json(step["output"])

    @staticmethod
    def _saved_error(step):
        saved = current_attempt_error(step)
        if saved:
            return ExecutionError(
                RunError.model_validate(saved["error"]),
                tool_result=saved["tool_result"],
                outcome_unknown=saved["outcome_unknown"],
            )
        return None

    @staticmethod
    async def _begin_attempt(execution, step_id, limits, wait_for_lease):
        while True:
            await wait_for_lease()
            attempt, delay = await execution.begin_attempt(step_id, limits["step_attempts"])
            if not delay:
                return attempt
            await asyncio.sleep(delay)

    async def _model_step(
        self,
        execution,
        context,
        step_id,
        record,
        request,
        limits,
        output_size,
        wait_for_lease,
        visible,
    ):
        if record and record["output"] is not None:
            self._log_reused(execution, record)
            await execution.note_recovery(step_id, "reused_result")
            return self._saved_model(record), record["usage"]
        if record and await execution.output_attempted(step_id):
            raise interrupted()

        previous_error = self._saved_error(record)
        while True:
            attempt = await self._begin_attempt(execution, step_id, limits, wait_for_lease)
            if attempt is None:
                raise previous_error or interrupted()
            visible.start_attempt(step_id, attempt)
            model_started = perf_counter()
            try:
                output, input_stats = await self._read_model_step(
                    execution,
                    context,
                    step_id,
                    request,
                    limits["max_output_chars"] - output_size,
                    wait_for_lease,
                    visible,
                )
            except (ValidationError, TypeError, ValueError) as exc:
                if await execution.output_attempted(step_id):
                    raise interrupted() from exc
                raise failure(
                    "upstream_permanent",
                    "model_output_invalid",
                    "Model returned malformed output",
                    "model",
                ) from exc
            except ExecutionError as exc:
                if input_window_rejected(exc):
                    raise
                attempted_output = await execution.output_attempted(step_id)
                if attempted_output and exc.error.category in {
                    "upstream_transient",
                    "upstream_permanent",
                }:
                    if context.new_chat:
                        raise
                    raise interrupted() from exc
                if not await execution.record_error(
                    step_id, exc, limits, retry=exc.error.retryable and not attempted_output
                ):
                    raise
                previous_error = exc
                visible.discard_attempt()
                continue
            break

        raw_tokens = input_stats["raw_estimated_tokens"]
        provider_tokens = output.usage.input_tokens if output.usage is not None else None
        step_usage = {
            "finish_reason": output.finish_reason,
            "ms": round((perf_counter() - model_started) * 1000, 3),
            "input_measurement": input_usage(
                input_stats["estimated_input_tokens"],
                provider_tokens,
                model=request.config.model_name or self.settings.model_name or None,
                raw_estimate=raw_tokens,
                calibration_scale=input_stats["calibration_scale"],
                utf8_estimate=input_stats["utf8_bytes_estimate"],
            ),
            **(output.usage.model_dump(exclude_none=True) if output.usage else {}),
        }
        if output.tool_calls and request.config.loop_closing:
            raise failure(
                "limit",
                "loop_detected",
                "Model kept calling tools after loop correction",
                "runtime",
            )
        if output.tool_calls:
            await self.store.finish_step(execution.lease, step_id, usage=step_usage, output=output)
        elif not output.text or not output.text.strip():
            raise failure(
                "upstream_permanent",
                "model_output_invalid",
                "Model returned empty text",
                "model",
            )
        else:
            # 发布移动可能先于数据库提交。先保存完整响应供接管者重试发布事务。
            await execution.save_final_response(step_id, output, step_usage)
        context.calibrator.observe(raw_tokens, provider_tokens)
        return output, step_usage

    async def _tool_step(self, execution, call, record, tool_context, limits, wait_for_lease, loop):
        if record and record["output"] is not None:
            self._log_reused(execution, record)
            await execution.note_recovery(tool_context.step_id, "reused_result")
            return ToolResult.model_validate_json(record["output"]), loop
        tool = self.tools.get(call.name)
        blocked = loop is not None and loop.get("action") in {"warn", "repeat"}
        if blocked and (not record or record["attempt_token"] is None):
            result = loop_reply(call)
        else:
            if blocked:
                # A dispatched tool must be verified before its result can be reused.
                loop = {"epoch": loop["epoch"], "input": loop["input"]}
                blocked = False
            try:
                self.tools.arguments(call.name, call.arguments, call.invalid_arguments)
            except ExecutionError as exc:
                if not exc.tool_result:
                    raise
                result = self._tool_error(call, exc)
            else:
                result = await self._invoke_tool(
                    execution, call, record, tool, tool_context, limits, wait_for_lease
                )
        observation = None
        size = (
            tool_message_size(result, scale=tool_context.calibration_scale)
            if tool_context.input_meter_version in SUPPORTED_METER_VERSIONS
            else None
        )
        if size is not None and (
            size.estimated_tokens > tool_context.result_budget
            or (
                tool_context.result_wire_limit is not None
                and size.wire_bytes > tool_context.result_wire_limit
            )
        ):
            if tool.required_receipt is not None and "error" not in result.result:
                raise interrupted()
            result = omitted_tool_result(result)
        elif tool.observe and not blocked and "error" not in result.result:
            observation = tool.observe(call.arguments, result.result)
        if loop is not None:
            loop = dict(loop, result=None if blocked else result_fingerprint(tool, result))
            if loop.get("action"):
                observation = dict(
                    observation or {},
                    loop={key: loop[key] for key in ("action", "period", "steps")},
                )
        await self.store.finish_step(
            execution.lease,
            tool_context.step_id,
            observation=observation,
            output=result,
            loop=loop,
        )
        return result, loop

    @staticmethod
    def _log_reused(execution, record):
        logger.info(
            "Reused output run_id=%s step_id=%s attempt=%s token=%s",
            execution.lease.run_id,
            record["id"],
            record["attempt"],
            execution.lease.token,
        )

    @staticmethod
    def _tool_error(call, error):
        return ToolResult(
            tool_call_id=call.id, name=call.name, result={"error": error.error.model_dump()}
        )

    async def _invoke_tool(
        self, execution, call, record, tool, tool_context, limits, wait_for_lease
    ):
        step_id = tool_context.step_id
        dispatched = record is not None and record["attempt_token"] is not None
        previous_error = self._saved_error(record)
        safe = tool.repeatable or tool.recover is not None

        while True:
            if dispatched and (
                previous_error is None
                or previous_error.outcome_unknown
                or (safe and previous_error.error.retryable)
            ):
                if not safe:
                    raise interrupted()
                if tool.recover:
                    await wait_for_lease()
                    result = await self.tools.recover(call.name, call.arguments, tool_context)
                    if result is not None:
                        await execution.note_recovery(step_id, "verified_effect")
                        logger.info(
                            "Reused tool effect run_id=%s step_id=%s token=%d",
                            execution.lease.run_id,
                            step_id,
                            execution.lease.token,
                        )
                        return result

            if not await self._begin_attempt(execution, step_id, limits, wait_for_lease):
                if previous_error and (
                    previous_error.tool_result
                    or (tool.repeatable and previous_error.error.retryable)
                ):
                    return self._tool_error(call, previous_error)
                if previous_error and not previous_error.error.retryable:
                    raise previous_error
                raise interrupted()

            await wait_for_lease()
            await execution.check_current()
            try:
                return await self.tools.dispatch(call.name, call.arguments, tool_context)
            except ExecutionError as exc:
                if exc.outcome_unknown and not safe:
                    raise interrupted() from exc
                await execution.record_error(
                    step_id, exc, limits, retry=exc.error.retryable and safe
                )
                previous_error = exc
                dispatched = True

    async def _read_model_step(
        self, execution, context, step_id, request, remaining_chars, wait_for_lease, visible
    ):
        lease = execution.lease
        loop = asyncio.get_running_loop()
        items = asyncio.Queue(maxsize=1)
        end_of_stream = object()
        stopping = False
        input_stats = None

        async def read_stream():
            nonlocal input_stats
            remaining_time = self.settings.model_timeout
            try:
                await wait_for_lease()
                await execution.check_current()
                outgoing = await context.prepare_send(request, membership_authorized=True)
                input_stats = outgoing.context_stats
                await execution.record_context_stats(
                    step_id,
                    outgoing.context_stats,
                    context.redactions(outgoing),
                    missing_schedule_files=context.missing_schedule_files,
                )
                async with aclosing(self.model.stream(outgoing)) as stream:
                    while True:
                        if remaining_time <= 0:
                            raise TimeoutError
                        started = loop.time()
                        try:
                            async with asyncio.timeout(remaining_time):
                                item = await anext(stream)
                        except StopAsyncIteration:
                            break
                        remaining_time -= loop.time() - started
                        # 等待写库消费缓冲不占用上游读取预算。
                        await items.put(item)
            except asyncio.CancelledError as exc:
                if stopping:
                    raise
                await items.put(exc)
            except TimeoutError:
                await items.put(
                    failure(
                        "upstream_transient",
                        "model_timeout",
                        "Model timed out",
                        "model",
                        retryable=True,
                        outcome_unknown=True,
                    )
                )
            except Exception as exc:
                await items.put(exc)
            else:
                await items.put(end_of_stream)

        output, parts = None, visible.parts
        written, buffered_chars, flush_at = 0, 0, 0.0

        async def flush():
            nonlocal written, buffered_chars
            if not buffered_chars:
                return
            delta = "".join(parts[written:])
            written, buffered_chars = len(parts), 0
            publisher = visible.publisher
            if publisher is None or not publisher.open:
                return
            if not visible.marked:
                await self.store.mark_first_output(lease, step_id, visible.attempt)
                visible.marked = True
            await publisher.offer(WorkerEvent.body(step_id, delta))

        reader = asyncio.create_task(read_stream())
        try:
            while True:
                if buffered_chars:
                    try:
                        async with asyncio.timeout_at(flush_at):
                            item = await items.get()
                    except TimeoutError:
                        await flush()
                        continue
                else:
                    item = await items.get()
                if item is end_of_stream:
                    break
                if isinstance(item, (Exception, asyncio.CancelledError)):
                    raise item
                if output is not None:
                    raise ValueError("Model emitted data after its final response")
                if not isinstance(item, ModelDelta):
                    output = ModelResponse.model_validate(item)
                    continue
                if not item.text:
                    continue

                remaining_chars -= len(item.text)
                if remaining_chars < 0:
                    raise failure(
                        "limit", "output_too_large", "Model output exceeds budget", "model"
                    )
                parts.append(item.text)
                if not buffered_chars:
                    flush_at = loop.time() + DELTA_FLUSH_INTERVAL
                buffered_chars += len(item.text)
                if len(parts) == 1 or buffered_chars >= self.settings.delta_chars:
                    await flush()
        finally:
            stopping = True
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
            if not asyncio.current_task().cancelling():
                await flush()

        if output is None or (output.text or "") != "".join(parts):
            raise failure(
                "upstream_permanent",
                "model_output_invalid",
                "Model stream did not produce a consistent final response",
                "model",
            )
        return output, input_stats
