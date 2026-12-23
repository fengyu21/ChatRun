"""Shared ownership predicates and resource lookup errors."""

from collections.abc import Iterable

import sqlalchemy as sa

from app.auth import AuthContext


class ResourceNotFound(Exception):
    pass


class AttachmentUnavailable(ResourceNotFound):
    def __init__(self, file_ids: Iterable[str] = ()) -> None:
        super().__init__()
        self.file_ids = tuple(sorted(file_ids))


def owner_scope(table: sa.Table, auth: AuthContext) -> sa.ColumnElement[bool]:
    auth.require_membership()
    return sa.and_(table.c.tenant_id == auth.tenant_id, table.c.user_id == auth.user_id)
