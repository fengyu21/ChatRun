"""Read-through projection for Step results owned by messages."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from app.contracts import ModelResponse
from app.db.schema import messages, steps


def metadata(output):
    if isinstance(output, ModelResponse):
        return dict(
            text_null=output.text is None,
            **output.model_dump(mode="json", exclude={"text", "tool_calls"}),
        )
    return {}


def result_text(step=steps):
    # Preserve the private list_steps/Agent contract without a second stored body.
    row = messages.alias()
    meta = step.c.output_meta
    model = sa.func.jsonb_build_object(
        "text",
        sa.case((meta["text_null"].as_boolean(), sa.null()), else_=row.c.content),
        "tool_calls",
        sa.func.coalesce(row.c.tool_calls, sa.literal([], type_=JSONB)),
        "finish_reason",
        meta["finish_reason"].astext,
        "usage",
        meta["usage"],
    )
    payload = sa.case((step.c.kind == "tool", row.c.tool_result), else_=model)
    return (
        sa.select(sa.cast(payload, sa.Text))
        .where(row.c.id == step.c.output_message_id, row.c.source_step_id == step.c.id)
        .correlate(step)
        .scalar_subquery()
        .label("output")
    )


async def save_answer(db, run, step_id, output, usage):
    from app.db.execution import interrupted
    from app.db.tool_batches import _message

    if output.tool_calls:
        raise interrupted()
    mid = await db.scalar(
        _message(run, "assistant", output.text or "", source_step_id=step_id).returning(
            messages.c.id
        )
    )
    changed = await db.execute(
        steps.update()
        .where(
            steps.c.id == step_id,
            steps.c.run_id == run["id"],
            steps.c.kind == "model",
            steps.c.state == "running",
            steps.c.output_message_id.is_(None),
        )
        .values(output_message_id=mid, output_meta=metadata(output), usage=usage)
    )
    if not changed.rowcount:
        raise interrupted()
    return mid
