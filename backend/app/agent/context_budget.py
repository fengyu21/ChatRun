from app.agent.model_wire import measure_input
from app.contracts import ContextMessage, failure

P1_HISTORY_LIMIT = 200


def max_fitting(count, fits):
    low, high = 0, count
    while low < high:
        middle = (low + high + 1) // 2
        if fits(middle):
            low = middle
        else:
            high = middle - 1
    return low


def history_messages(blocks):
    return [
        ContextMessage(role=row["role"], content=row["content"])
        for block in blocks
        for row in block.rows
    ]


def with_earlier_messages(messages, earlier):
    prefix = [message for message in messages if message.role == "memory"]
    return prefix + earlier + [message for message in messages if message.role != "memory"]


def position_ranges(positions):
    result = []
    for position in sorted(positions):
        if result and position == result[-1][1] + 1:
            result[-1][1] = position
        else:
            result.append([position, position])
    return result


def omitted_tool_result(result):
    return result.model_copy(
        update={"result": {"warning": "tool_result_omitted_due_to_context_budget"}}
    )


def fit_p1(fixed, history, input_limit, *, scale: float = 1.0):
    current = list(fixed.messages)
    request = fixed.model_copy(update={"messages": current})
    if measure_input(request, scale=scale)[1] > input_limit:
        # 保留 tool_call_id 和工具响应消息，使每个调用仍有匹配的响应。
        for index, message in enumerate(current):
            if message.tool_result is not None:
                compact = omitted_tool_result(message.tool_result)
                current[index] = message.model_copy(update={"tool_result": compact})
                if measure_input(request, scale=scale)[1] <= input_limit:
                    break
    if measure_input(request, scale=scale)[1] > input_limit:
        raise failure(
            "limit", "context_too_large", "Required messages exceed model input budget", "runtime"
        )

    recent, total = [], 0
    for block in reversed(history):
        total += len(block.rows)
        if total > P1_HISTORY_LIMIT:
            break
        recent.append(block)

    def fits(count):
        request.messages = with_earlier_messages(
            current, history_messages(reversed(recent[:count]))
        )
        return measure_input(request, scale=scale)[1] <= input_limit

    count = max_fitting(len(recent), fits)
    retained = list(reversed(recent[:count]))
    request.messages = with_earlier_messages(current, history_messages(retained))
    return request, retained
