"""Match admitted Run messages with PG history coordinates, excluding synthetic slots."""

from app.db.context_history import HistoryBlock
from app.db.execution import interrupted


def uncovered(position, checkpoint):
    return (
        not checkpoint
        or position > checkpoint["covered_through"]
        or any(lo <= position <= hi for lo, hi in checkpoint["uncovered_ranges"])
    )


def coordinates(items, positions, task):
    seq = iter(positions)
    for item in items:
        if item.role in ("reference", "memory"):
            yield None, item
        elif task:
            task = False
            yield None, item
        else:
            point = next(seq, None)
            if point is None:
                raise interrupted()
            yield point, item
    if next(seq, None) is not None:
        raise interrupted()


class ActivePrefix:
    def __init__(self, positions=(), task=False):
        self.positions = positions
        self.task = task

    def visible(self, items, checkpoint):
        return [
            item
            for pos, item in coordinates(items, self.positions, self.task)
            if pos is None or uncovered(pos, checkpoint)
        ]

    def blocks(self, fixed, checkpoint):
        blocks = []
        pending = []
        for pos, item in coordinates(fixed.messages, self.positions, self.task):
            if pos is None:
                continue
            if pending:
                if item.role != "tool" or item.tool_result.tool_call_id != pending.pop(0):
                    raise interrupted()
            elif item.role == "tool":
                raise interrupted()
            else:
                blocks.append(HistoryBlock([], set(), True))
                pending = [c.id for c in item.tool_calls]
            block = blocks[-1]
            if item.tool_result and (fid := item.tool_result.result.get("file_id")):
                block.file_ids.add(fid)
            block.rows.append(
                dict(
                    position=pos,
                    active=True,
                    role=item.role,
                    content=item.content,
                    source_step_id=item.source_step_id,
                    tool_calls=item.tool_calls,
                    tool_result=item.tool_result,
                )
            )
        if pending:
            raise interrupted()
        visible = []
        for block in blocks:
            flags = {uncovered(row["position"], checkpoint) for row in block.rows}
            if len(flags) != 1:
                raise interrupted()
            if flags.pop():
                visible.append(block)
        # The latest user intent may form a gap before an older exchange.
        for role in ("user", "assistant"):
            last = next((b for b in reversed(visible) if b.rows[0]["role"] == role), None)
            if last:
                last.ended = False
        return visible
