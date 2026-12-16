import logging
import re
from uuid import uuid4

import sqlalchemy as sa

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
