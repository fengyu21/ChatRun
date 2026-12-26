import logging
import re
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from app.db.schema import authorization_audit

logger = logging.getLogger(__name__)
WRITE_ERRORS = (sa.exc.SQLAlchemyError, OSError, TimeoutError)
RECOVERABLE_AUDIT_SQLSTATE_PREFIXES = ("22", "23", "42")
RECOVERABLE_AUDIT_SQLSTATES = frozenset({"P0001"})


class AuditUnavailable(Exception):
    pass


def file_audit_id(value):
    return value if re.fullmatch(r"file_[0-9a-f]{32}", value) else "invalid_file_id"


def request_audit_id(request=None):
    if request is None:
        return uuid4().hex
    if not hasattr(request.state, "audit_request_id"):
        request.state.audit_request_id = uuid4().hex
    return request.state.audit_request_id


async def write_event(db, actor, *, action, resource_type, resource_id, result, **data):
    identifier = uuid4().hex
    await db.execute(
        authorization_audit.insert().values(
            id=identifier,
            tenant_id=actor["tenant_id"],
            user_id=actor["user_id"],
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            result=result,
            **data,
        )
    )
    return identifier


async def write_request_event(db, actor, **event):
    try:
        await write_event(db, actor, **event)
    except WRITE_ERRORS as exc:
        log_access_write_error(event, exc)
        raise AuditUnavailable() from exc


def log_access_write_error(event, exc):
    logger.error(
        "Authorization audit write failed action=%s result=%s request_id=%s run_id=%s "
        "step_id=%s error_type=%s",
        event["action"],
        event["result"],
        event.get("request_id"),
        event.get("run_id"),
        event.get("step_id"),
        type(exc).__name__,
    )


def _sqlstate(exc: sa.exc.DBAPIError) -> str | None:
    orig = getattr(exc, "orig", None)
    return getattr(orig, "sqlstate", None) or getattr(
        getattr(orig, "__cause__", None), "sqlstate", None
    )


def _is_recoverable_audit_error(db: AsyncConnection, exc: Exception) -> bool:
    if not isinstance(exc, sa.exc.DBAPIError):
        return False
    if isinstance(
        exc,
        (
            sa.exc.DisconnectionError,
            sa.exc.OperationalError,
            sa.exc.InterfaceError,
            sa.exc.TimeoutError,
        ),
    ):
        return False
    if exc.connection_invalidated or db.invalidated or db.closed or not db.in_transaction():
        return False
    state = _sqlstate(exc)
    if not state:
        return False
    return state in RECOVERABLE_AUDIT_SQLSTATES or state.startswith(
        RECOVERABLE_AUDIT_SQLSTATE_PREFIXES
    )


async def write_best_effort_events(
    db: AsyncConnection,
    actor: Mapping[str, Any],
    events: Sequence[Mapping[str, Any]],
) -> bool:
    """Write a scoped group of best-effort audit rows inside a single savepoint.

    Only recoverable audit-table write failures degrade after confirming the
    savepoint rollback left the outer transaction usable. Connection loss,
    deadlocks (40P01), serialization failures (40001), outer transaction
    invalidation, and cancellation always propagate.
    """
    if not events:
        return True
    try:
        async with db.begin_nested():
            for event in events:
                await write_event(db, actor, **event)
        return True
    except Exception as exc:
        if not _is_recoverable_audit_error(db, exc):
            raise
        await db.scalar(sa.select(1))
        first = events[0]
        logger.warning(
            "Authorization audit degraded action=%s schedule_id=%s run_id=%s "
            "reason=%s count=%d error_type=%s",
            first.get("action"),
            first.get("schedule_id"),
            first.get("run_id"),
            first.get("reason"),
            len(events),
            type(exc).__name__,
        )
        return False


async def audit_document_result(
    db: AsyncConnection,
    step: Mapping[str, Any],
    effect: Mapping[str, Any],
    result: Mapping[str, Any],
) -> None:
    warnings = result.get("warnings", [])
    reason = next(
        (
            warning
            for warning in warnings
            if warning
            in {
                "file_not_available_to_this_run",
                "unsupported_document_type",
            }
        ),
        None,
    )
    if reason is None or not result.get("file_id"):
        return
    event = dict(
        action="document_unreadable",
        resource_type="file",
        resource_id=file_audit_id(result["file_id"]),
        result="returned",
        reason=reason,
        run_id=effect["run_id"],
        step_id=effect["step_id"],
        attempt=step["attempt"],
        event_seq=effect["seq"],
    )
    try:
        async with db.begin_nested():
            audit = authorization_audit.c
            decision = await db.scalar(
                sa.select(audit.id).where(
                    audit.run_id == event["run_id"],
                    audit.step_id == event["step_id"],
                    audit.attempt == event["attempt"],
                    audit.action == "document_read",
                    audit.resource_id == event["resource_id"],
                    audit.result == "denied",
                )
            )
            await write_event(db, step, **event, decision_id=decision)
    except WRITE_ERRORS as exc:
        # 拒绝结果照常保存。审计故障只在内部记录。
        log_access_write_error(event, exc)
