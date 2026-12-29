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


def history_message(row):
    role, content = row["role"], row["content"]
    if role == "runtime":
        role, content = "reference", "Prior Run status (reference only): " + content[:512]
    elif role == "tool" or (row.get("tool_calls") and not content):
        content = None
    return ContextMessage(
        role=role,
        content=content,
        message_id=row.get("message_id"),
        source_step_id=row.get("source_step_id"),
        tool_calls=row.get("tool_calls") or [],
        tool_result=row.get("tool_result"),
    )


def history_messages(blocks):
    return [history_message(row) for block in blocks for row in block.rows]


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


def clip_result(tool, limit):
    """Apply a deterministic character boundary to body fields, never to encoded JSON."""
    original = tool.result
    if "error" in original or tool.name in {"create_report", "manage_memory", "create_task"}:
        return tool
    data = dict(original)
    if tool.name == "web_search" and "hits" in data:
        hits = []
        for hit in data["hits"]:
            if limit <= 0:
                break
            text = hit["snippet"][:limit]
            hits.append(dict(hit, snippet=text))
            limit -= len(text)
        if hits == data["hits"]:
            return tool
        data.update(hits=hits, truncated=True)
    elif tool.name == "read_document" and data.get("pages"):
        pages = []
        for page in data["pages"]:
            text = page["text"][:limit]
            if text or not page["text"]:
                pages.append(dict(page, text=text))
            limit -= len(text)
            if text != page["text"]:
                number = page["page"]
                data.update(
                    pages=pages,
                    next_page=number,
                    suggested_range={"start": number, "end": number},
                    warnings=[
                        *(w for w in data.get("warnings", []) if not w.startswith("context_page_")),
                        f"context_page_{number}_text_truncated",
                    ],
                )
                break
        else:
            return tool
    elif isinstance(data.get("text"), str) and len(data["text"]) > limit:
        data["text"] = data["text"][:limit]
        if tool.name == "read_document" and "char_range" in data:
            end = data["char_range"]["start"] + limit
            data.update(
                char_range=dict(data["char_range"], end=end),
                next_char=end,
                eof=False,
                warnings=list(dict.fromkeys([*data.get("warnings", []), "text_truncated"])),
            )
        else:
            data["truncated"] = True
    else:
        return tool
    return tool.model_copy(update={"result": data})


def limit_receipts(request, limit, scale, boundaries):
    """Clip oldest bodies first, keeping all declarations, status and receipt identities."""
    result = request.model_copy(update={"messages": list(request.messages)})
    for index, item in enumerate(result.messages):
        tool = item.tool_result
        if not tool or not item.source_step_id:
            continue

        def apply(count, index=index, item=item, tool=tool):
            shortened = clip_result(tool, count)
            result.messages[index] = item.model_copy(update={"tool_result": shortened})
            return measure_input(result, scale=scale)[1] <= limit

        fits = apply(0)
        if result.messages[index].tool_result is tool:
            continue
        if measure_input(result, scale=scale)[1] >= measure_input(request, scale=scale)[1]:
            result.messages[index] = item
            continue
        count = 0
        if fits:
            count = max_fitting(len(str(tool.result)), apply)
            apply(count)
        boundaries[item.source_step_id] = count
        if fits:
            break
        request = result.model_copy(update={"messages": list(result.messages)})
    return result
