import logging
import re
from collections.abc import Mapping
from typing import Any
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from app.db.schema import authorization_audit

logger = logging.getLogger(__name__)
WRITE_ERRORS = (sa.exc.SQLAlchemyError, OSError, TimeoutError)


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
