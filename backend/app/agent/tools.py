import asyncio
import json
from collections.abc import Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any, Protocol

from pydantic import BaseModel, ValidationError

from app.agent.context_budget import omitted_tool_result
from app.agent.model_wire import estimate_tool_message_tokens
from app.contracts import ExecutionError, ToolCall, ToolResult, ToolSchema, failure
from app.db.run_lease import LeaseLost, RunLease


def serialized_result_chars(result: dict[str, Any]) -> int:
    return len(json.dumps(result, ensure_ascii=False))


@dataclass(frozen=True)
class ToolExecutionContext:
    run_id: str
    step_id: str
    tool_call_id: str
    tenant_id: str
    user_id: str
    result_budget: int = 30_000
    lease: RunLease | None = None
    memory_versions: dict[str, int] = field(default_factory=dict)
    memory_write_allowed: bool = False
    input_meter_version: int | None = None
    calibration_scale: float = 1.0
    result_wire_limit: int | None = None

    def require_lease(self) -> RunLease:
        if self.lease is None or self.lease.run_id != self.run_id:
            raise LeaseLost(self.run_id)
        return self.lease


@dataclass(frozen=True)
class ToolExecutionResult:
    name: str
    context: ToolExecutionContext
    raw_result: dict[str, Any]

    def to_tool_result(self, *, result: dict[str, Any] | None = None) -> ToolResult:
        return ToolResult(
            tool_call_id=self.context.tool_call_id,
            name=self.name,
            result=deepcopy(self.raw_result if result is None else result),
        )


class ToolResultProcessor(Protocol):
    async def process(self, execution: ToolExecutionResult, question: str) -> dict[str, Any]: ...


@dataclass(frozen=True)
class ToolDefinition:
    name: str
    description: str
    input_model: type[BaseModel]
    output_model: type[BaseModel]
    handler: Callable[[BaseModel, ToolExecutionContext], Awaitable[BaseModel]]
    metadata: dict[str, str] = field(default_factory=dict)
    result_limit: int | None = None
    observe: Callable[[dict, dict], dict] | None = None
    repeatable: bool = False
    recover: Callable[[BaseModel, ToolExecutionContext], Awaitable[BaseModel | None]] | None = None
    required_receipt: Callable[[BaseModel], dict[str, Any]] | None = None
    read_only: bool = False
    loop_exempt: bool = False
    result_wire_limit: int | None = None


class ToolRegistry:
    def __init__(self, timeout: float = 10.0, max_result_chars: int = 16000):
        self._tools: dict[str, ToolDefinition] = {}
        self.timeout = timeout
        self.max_result_chars = max_result_chars

    def register(self, definition: ToolDefinition) -> None:
        if definition.name in self._tools:
            raise ValueError(f"Duplicate tool: {definition.name}")
        self._tools[definition.name] = definition

    def get(self, name: str) -> ToolDefinition:
        if name not in self._tools:
            raise failure("tool_error", "unknown_tool", "Tool is not allowed", "runtime")
        return self._tools[name]

    def is_read_only(self, name: str):
        tool = self._tools.get(name)
        return tool is not None and tool.read_only

    def execution_budget(self, name):
        tool = self._tools.get(name)
        # Independent per-call safety bound. The actual character and byte ceilings
        # remain enforced by the registry and the corresponding handler.
        return 2 * ((tool.result_limit if tool else None) or self.max_result_chars)

    def result_wire_limit(self, name: str):
        tool = self._tools.get(name)
        return tool.result_wire_limit if tool is not None else None

    def definitions(self) -> list[ToolSchema]:
        return [
            ToolSchema(
                name=tool.name,
                description=tool.description,
                parameters=tool.input_model.model_json_schema(),
            )
            for tool in self._tools.values()
        ]

    def receipt_reserve(self, call: ToolCall, *, scale: float = 1.0):
        envelope = ToolResult(tool_call_id=call.id, name=call.name, result={})
        minimum = estimate_tool_message_tokens(omitted_tool_result(envelope), scale=scale)
        tool = self._tools.get(call.name)
        if tool is None or tool.required_receipt is None:
            return minimum
        try:
            arguments = self.arguments(call.name, call.arguments, call.invalid_arguments)
        except ExecutionError:
            return minimum
        envelope.result = tool.required_receipt(arguments)
        return max(minimum, estimate_tool_message_tokens(envelope, scale=scale))

    async def dispatch(
        self, name: str, arguments: dict, context: ToolExecutionContext
    ) -> ToolResult:
        execution = await self.execute(name, arguments, context)
        return execution.to_tool_result()

    def arguments(self, name, arguments, invalid_arguments=None):
        tool = self.get(name)
        prefix = tool.metadata.get("error_prefix", "tool")
        source = tool.metadata.get("error_source", "runtime")
        if invalid_arguments is not None:
            raise failure(
                "tool_error",
                f"{prefix}_arguments_invalid",
                "Tool arguments must be a valid JSON object",
                source,
                tool_result=True,
            )
        try:
            return tool.input_model.model_validate(arguments, strict=True)
        except ValidationError as exc:
            details = [
                ".".join(str(item) for item in error["loc"]) + " (" + error["type"] + ")"
                for error in exc.errors(include_input=False, include_context=False)[:4]
            ]
            raise failure(
                "tool_error",
                f"{prefix}_arguments_invalid",
                "Invalid tool arguments: " + ", ".join(details),
                source,
                tool_result=True,
            ) from exc

    async def recover(self, name, arguments, context):
        tool = self.get(name)
        parsed = self.arguments(name, arguments)
        raw = await tool.recover(parsed, context)
        return self._result(tool, context, raw).to_tool_result() if raw is not None else None

    async def execute(
        self, name: str, arguments: dict, context: ToolExecutionContext
    ) -> ToolExecutionResult:
        tool = self.get(name)
        prefix = tool.metadata.get("error_prefix", "tool")
        source = tool.metadata.get("error_source", "runtime")
        parsed = self.arguments(name, arguments)
        try:
            async with asyncio.timeout(self.timeout):
                raw = await tool.handler(parsed, context)
            return self._result(tool, context, raw)
        except TimeoutError as exc:
            raise failure(
                "upstream_transient",
                f"{prefix}_timeout",
                "Tool timed out",
                source,
                retryable=True,
                outcome_unknown=True,
            ) from exc
        except (ValidationError, ValueError, TypeError) as exc:
            raise failure(
                "tool_error", f"{prefix}_result_invalid", "Tool returned malformed results", source
            ) from exc

    def _result(self, tool, context, raw):
        result = tool.output_model.model_validate(raw, strict=True).model_dump(mode="json")
        if serialized_result_chars(result) > (tool.result_limit or self.max_result_chars):
            raise failure(
                "tool_error",
                f"{tool.metadata.get('error_prefix', 'tool')}_result_too_large",
                "Tool result exceeds the size limit",
                tool.metadata.get("error_source", "runtime"),
            )
        return ToolExecutionResult(name=tool.name, context=context, raw_result=result)
