import json
from typing import NamedTuple

from app.contracts import ModelRequest, ToolResult

INPUT_ESTIMATOR = "utf8_bytes_plus_framing"
INPUT_METER_VERSION = 1
TOOL_MESSAGE_FRAMING = 9


class InputSize(NamedTuple):
    characters: int
    wire_bytes: int
    estimated_tokens: int


def input_usage(estimate: int, observed: int | None, *, model: str | None = None, shadow=None):
    return dict(
        model=model,
        estimator=INPUT_ESTIMATOR,
        version=INPUT_METER_VERSION,
        estimated_tokens=estimate,
        provider_tokens=observed,
        error_tokens=None if observed is None else estimate - observed,
        underestimate_tokens=None if observed is None else max(0, observed - estimate),
        character_estimate_tokens=shadow,
        character_underestimate_tokens=None
        if observed is None or shadow is None
        else max(0, observed - shadow),
    )


def tool_message(tool: ToolResult):
    return {
        "role": "tool",
        "tool_call_id": tool.tool_call_id,
        "content": tool.model_dump_json(),
    }


def tool_message_size(tool: ToolResult) -> InputSize:
    wire = json.dumps(tool_message(tool), ensure_ascii=False, separators=(",", ":"))
    wire_bytes = len(wire.encode("utf-8"))
    return InputSize(len(wire), wire_bytes, wire_bytes + TOOL_MESSAGE_FRAMING)


def tool_message_bytes(tool: ToolResult):
    return tool_message_size(tool).estimated_tokens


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
                                json.dumps(call.arguments, ensure_ascii=False)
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
    return result


def wire_input_size(payload) -> InputSize:
    wire = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    # 没有已校准的模型 tokenizer 时，以 UTF-8 字节加逐消息开销估计，并预留安全余量。
    wire_bytes = len(wire.encode("utf-8"))
    return InputSize(len(wire), wire_bytes, wire_bytes + 8 * len(payload["messages"]))


def character_wire_estimate(payload):
    """Shadow candidate. Keep punctuation, escapes and unknown scripts conservative."""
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


def character_input_estimate(request: ModelRequest):
    return character_wire_estimate(model_input(request))


def input_size(request: ModelRequest) -> InputSize:
    return wire_input_size(model_input(request))


def measure_input(request: ModelRequest):
    size = input_size(request)
    return size.characters, size.estimated_tokens
