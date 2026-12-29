import json
import math
from collections.abc import Mapping, Sequence
from typing import Any, NamedTuple

from app.contracts import ModelRequest, ToolResult

INPUT_ESTIMATOR = "script_heuristic_v2"
INPUT_METER_VERSION = 2
SUPPORTED_METER_VERSIONS = frozenset({1, INPUT_METER_VERSION})
MESSAGE_FRAMING = 8
TOOL_MESSAGE_FRAMING = 9


class InputSize(NamedTuple):
    characters: int
    wire_bytes: int
    estimated_tokens: int


def script_heuristic_tokens(text: str) -> int:
    """Accumulate tenths of a token and round up to whole tokens."""
    tenths = 0
    for char in text:
        code = ord(char)
        if code < 128:
            if code == 32 or (65 <= code <= 90) or (97 <= code <= 122):
                tenths += 3
            elif 48 <= code <= 57:
                tenths += 5
            else:
                tenths += 10
        elif (
            0x4E00 <= code <= 0x9FFF
            or 0x3000 <= code <= 0x30FF
            or 0x3400 <= code <= 0x4DBF
            or 0xAC00 <= code <= 0xD7AF
            or 0xF900 <= code <= 0xFAFF
            or 0xFF00 <= code <= 0xFFEF
            or 0x20000 <= code <= 0x2FA1F
        ):
            tenths += 12
        elif code < 0x800:
            tenths += 20
        else:
            tenths += 25
    return (tenths + 9) // 10


def apply_scale(raw_tokens: int, scale: float = 1.0) -> int:
    if raw_tokens <= 0:
        return 0
    if scale == 1.0:
        return raw_tokens
    return max(1, math.ceil(raw_tokens * scale))


class InputCalibrator:
    """Online EMA calibrator adapting heuristic token estimates to provider usage."""

    MIN_SAMPLE_RAW_TOKENS = 32
    MIN_SCALE = 0.5
    MAX_SCALE = 2.0
    SAMPLE_MIN_RATIO = 0.4
    SAMPLE_MAX_RATIO = 2.5
    EMA_ALPHA = 0.5

    def __init__(self, *, scale: float = 1.0) -> None:
        self.scale: float = min(self.MAX_SCALE, max(self.MIN_SCALE, float(scale)))
        self.samples: int = 0

    def observe(self, raw_estimated_tokens: int | None, provider_tokens: int | None) -> float:
        if (
            type(raw_estimated_tokens) is not int
            or type(provider_tokens) is not int
            or raw_estimated_tokens < self.MIN_SAMPLE_RAW_TOKENS
            or provider_tokens <= 0
        ):
            return self.scale
        ratio = provider_tokens / raw_estimated_tokens
        sample_ratio = min(self.SAMPLE_MAX_RATIO, max(self.SAMPLE_MIN_RATIO, ratio))
        if self.samples == 0:
            updated = sample_ratio
        else:
            updated = self.EMA_ALPHA * sample_ratio + (1.0 - self.EMA_ALPHA) * self.scale
        self.scale = min(self.MAX_SCALE, max(self.MIN_SCALE, updated))
        self.samples += 1
        return self.scale

    def scale_tokens(self, raw_tokens: int) -> int:
        return apply_scale(raw_tokens, self.scale)

    def restore_from_steps(self, steps: Sequence[Mapping[str, Any]]) -> None:
        self.scale = 1.0
        self.samples = 0
        for step in steps:
            if not isinstance(step, Mapping):
                continue
            kind = step.get("kind")
            if kind is not None and kind != "model":
                continue
            usage = step.get("usage")
            if not isinstance(usage, Mapping):
                continue
            measurement = usage.get("input_measurement")
            if not isinstance(measurement, Mapping):
                continue
            version = measurement.get("version")
            if version is not None and version != INPUT_METER_VERSION:
                continue
            self.observe(
                measurement.get("raw_estimated_tokens"),
                measurement.get("provider_tokens"),
            )


def input_usage(
    estimate: int,
    observed: int | None,
    *,
    model: str | None = None,
    raw_estimate: int | None = None,
    calibration_scale: float = 1.0,
    utf8_estimate: int | None = None,
):
    raw = estimate if raw_estimate is None else raw_estimate
    return dict(
        model=model,
        estimator=INPUT_ESTIMATOR,
        version=INPUT_METER_VERSION,
        estimated_tokens=estimate,
        raw_estimated_tokens=raw,
        calibration_scale=round(float(calibration_scale), 4),
        provider_tokens=observed,
        error_tokens=None if observed is None else estimate - observed,
        underestimate_tokens=None if observed is None else max(0, observed - estimate),
        utf8_bytes_estimate=utf8_estimate,
    )


def tool_message(tool: ToolResult):
    return {
        "role": "tool",
        "tool_call_id": tool.tool_call_id,
        "content": json.dumps(
            tool.model_dump(mode="json"), ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ),
    }


def tool_message_size(tool: ToolResult, *, scale: float = 1.0) -> InputSize:
    wire = json.dumps(tool_message(tool), ensure_ascii=False, separators=(",", ":"))
    wire_bytes = len(wire.encode("utf-8"))
    raw_tokens = script_heuristic_tokens(wire) + TOOL_MESSAGE_FRAMING
    return InputSize(len(wire), wire_bytes, apply_scale(raw_tokens, scale))


def estimate_tool_message_tokens(tool: ToolResult, *, scale: float = 1.0) -> int:
    return tool_message_size(tool, scale=scale).estimated_tokens


def model_input(request: ModelRequest):
    messages = [{"role": "system", "content": request.system_instruction}]
    for message in request.messages:
        if message.role == "tool":
            messages.append(tool_message(message.tool_result))
        else:
            # 参考资料使用兼容 API 的普通用户通道。系统角色只由固定指令生成。
            role = "user" if message.role in {"memory", "reference"} else message.role
            row = {"role": role, "content": message.content}
            if message.tool_calls:
                row["tool_calls"] = [
                    {
                        "id": call.id,
                        "type": "function",
                        "function": {
                            "name": call.name,
                            "arguments": (
                                json.dumps(call.arguments, ensure_ascii=False, sort_keys=True)
                                if call.invalid_arguments is None
                                else call.invalid_arguments
                            ),
                        },
                    }
                    for call in message.tool_calls
                ]
            messages.append(row)

    result = {"messages": messages}
    if request.tools:
        result["tools"] = [
            {
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                },
            }
            for tool in request.tools
        ]
        if request.config.loop_closing:
            result["tool_choice"] = "none"
    return result


def wire_input_size(payload, *, scale: float = 1.0) -> InputSize:
    wire = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    wire_bytes = len(wire.encode("utf-8"))
    raw_tokens = script_heuristic_tokens(wire) + MESSAGE_FRAMING * len(payload["messages"])
    return InputSize(len(wire), wire_bytes, apply_scale(raw_tokens, scale))


def utf8_wire_estimate(payload) -> int:
    wire = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return len(wire.encode("utf-8")) + MESSAGE_FRAMING * len(payload["messages"])


def utf8_input_estimate(request: ModelRequest) -> int:
    return utf8_wire_estimate(model_input(request))


def character_wire_estimate(payload):
    """Legacy shadow estimator kept for diagnostic probes."""
    wire = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    tenths = 80 * len(payload["messages"])
    for char in wire:
        code = ord(char)
        if char == " " or (char.isascii() and char.isalpha()):
            tenths += 3
        elif 0x3400 <= code <= 0x4DBF or 0x4E00 <= code <= 0x9FFF or 0x20000 <= code <= 0x2FA1F:
            tenths += 7
        else:
            tenths += 10 * len(char.encode("utf-8"))
    return (tenths + 9) // 10


def input_size(request: ModelRequest, *, scale: float = 1.0) -> InputSize:
    return wire_input_size(model_input(request), scale=scale)


def measure_input(request: ModelRequest, *, scale: float = 1.0):
    size = input_size(request, scale=scale)
    return size.characters, size.estimated_tokens
