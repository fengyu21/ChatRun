"""Shared database domain errors and pure formatting/serialization helpers."""

import json
from datetime import UTC, datetime
from uuid import uuid4


class IdempotencyConflict(Exception):
    def __init__(self, detail="Idempotency-Key already used with different request content"):
        super().__init__(detail)


class ConversationHasActiveRuns(Exception):
    pass


def sql_constraint(exc):
    return getattr(exc.orig.__cause__, "constraint_name", None)


def timestamp() -> str:
    return iso_utc(datetime.now(UTC))


def iso_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


def encode(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def public_error(error):
    if error and error["code"] in {"worker_lease_expired", "worker_shutdown"}:
        return error | {"code": "worker_interrupted"}
    return error


def run_origin(row):
    if row["task_id"] is None:
        return {}
    origin = dict(trigger=row["trigger"], task_id=row["task_id"])
    if row["schedule_id"] is not None:
        origin.update(schedule_id=row["schedule_id"], scheduled_for=iso_utc(row["scheduled_for"]))
    if row.get("rerun_of_run_id") is not None:
        origin["rerun_of_run_id"] = row["rerun_of_run_id"]
    return origin
