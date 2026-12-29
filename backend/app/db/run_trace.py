from datetime import datetime

import sqlalchemy as sa

from app.db.file_access import MARKDOWN_TYPE
from app.db.schema import run_events, steps
from app.db.store import iso_utc, public_error

TRACE_FIELDS = {
    "run.created": ("state", "trigger"),
    "run.state": ("state",),
    "run.cancel_requested": ("requested_at",),
    "run.recovered": ("reason",),
    "run.recovery_result": ("recovery_seq", "outcome"),
    "step.started": ("kind", "iteration", "tool", "parent_step_id"),
    "step.finished": ("state", "ms"),
    "artifact.created": ("file_id", "name", "size_bytes", "media_type"),
    "run.finished": ("state",),
}
KNOWN_TOOLS = frozenset(
    {"web_search", "read_document", "create_report", "create_task", "manage_memory"}
)


def tool_name(value):
    if value is None or value in KNOWN_TOOLS:
        return value
    return "unknown_tool"


def trace_error(error):
    if error := public_error(error):
        return {key: error[key] for key in ("category", "code", "source", "retryable")}
    return None


def trace_event(event):
    kind, data = event["type"], event["data"]
    visible = {key: data[key] for key in TRACE_FIELDS[kind] if key in data}
    if "tool" in visible:
        visible["tool"] = tool_name(visible["tool"])
    if kind in {"run.finished", "step.finished"}:
        visible["error"] = trace_error(data.get("error"))
    if kind == "step.finished" and (observation := data.get("observation")):
        if observation.get("media_type") == MARKDOWN_TYPE:
            visible["observation"] = {
                key: observation[key]
                for key in (
                    "media_type",
                    "requested_start",
                    "char_range",
                    "total_chars",
                    "next_char",
                    "eof",
                    "warnings",
                )
            }
    return {key: event[key] for key in ("seq", "ts", "type", "step_id") if key in event} | {
        "data": visible
    }


def elapsed_ms(row):
    if row["started_at"] and row["finished_at"]:
        start = datetime.fromisoformat(row["started_at"])
        end = datetime.fromisoformat(row["finished_at"])
        return max(0, round((end - start).total_seconds() * 1000))
    return None


def trace_step(row):
    errors = [
        {
            "attempt": item["attempt"],
            "error": trace_error(item["error"]),
            "recorded_at": item.get("recorded_at"),
            "not_before": item.get("not_before"),
            "outcome_unknown": item.get("outcome_unknown"),
        }
        for item in row["retry_errors"] or []
    ]
    return {
        **{
            key: row[key]
            for key in (
                "id",
                "kind",
                "iteration",
                "state",
                "parent_step_id",
                "started_at",
                "finished_at",
                "result_recorded",
            )
        },
        "tool": tool_name(row["tool_name"]),
        "elapsed_ms": elapsed_ms(row),
        "attempt": row["attempt"],
        "attempt_registrations": [
            {"attempt": record["attempt"], "registered_at": record["registered_at"]}
            for record in row["attempt_registrations"] or []
        ],
        "retry_wait": row["retry_wait"],
        "first_output_at": iso_utc(row["first_output_at"]) if row["first_output_at"] else None,
        "not_before": iso_utc(row["not_before"]) if row["not_before"] else None,
        "errors": errors,
    }


async def run_trace(store, auth, run_id):
    async with store.engine.connect() as connection:
        db = await connection.execution_options(isolation_level="REPEATABLE READ")
        async with db.begin():
            await store._active_membership(db, auth)
            run = await store.owned_run(db, auth, run_id)
            records = await db.execute(
                sa.select(
                    *(
                        steps.c[key]
                        for key in (
                            "id",
                            "kind",
                            "iteration",
                            "state",
                            "parent_step_id",
                            "started_at",
                            "finished_at",
                            "tool_name",
                            "attempt",
                            "attempt_registrations",
                            "retry_wait",
                            "first_output_at",
                            "not_before",
                            "retry_errors",
                        )
                    ),
                    steps.c.output_message_id.is_not(None).label("result_recorded"),
                )
                .where(steps.c.run_id == run_id, store._scope(steps, auth))
                .order_by(steps.c.position)
            )
            events = await db.execute(
                sa.select(run_events.c.payload)
                .where(
                    run_events.c.run_id == run_id,
                    store._scope(run_events, auth),
                    run_events.c.payload["type"].astext.in_(TRACE_FIELDS),
                )
                .order_by(run_events.c.seq)
            )
            return {
                "run": {
                    **{
                        key: run[key]
                        for key in (
                            "id",
                            "state",
                            "created_at",
                            "started_at",
                            "finished_at",
                        )
                    },
                    "error": trace_error(run["error"]),
                    "elapsed_ms": elapsed_ms(run),
                    "cancel_requested_at": (
                        iso_utc(run["cancel_requested_at"]) if run["cancel_requested_at"] else None
                    ),
                },
                "steps": [trace_step(row) for row in records.mappings()],
                "events": [trace_event(event) for event in events.scalars()],
            }
