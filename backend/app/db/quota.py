"""Quota mutations share the caller's transaction with the owning file record."""

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

from app.auth import AuthContext
from app.db.resources import owner_scope
from app.db.schema import files, memberships
from app.db.schema import workspace_quotas as quotas
from app.workspace.io import FileError


async def reserve(db: AsyncConnection, auth: AuthContext, size: int) -> None:
    if size <= 0:
        raise ValueError("A reservation must be positive")
    owner = owner_scope(quotas, auth)
    result = await db.scalar(
        quotas.update()
        .where(owner, quotas.c.allocated_bytes <= quotas.c.quota_bytes - size)
        .values(allocated_bytes=quotas.c.allocated_bytes + size)
        .returning(quotas.c.user_id)
    )
    if result is None:
        if await db.scalar(sa.select(quotas.c.user_id).where(owner)) is None:
            raise FileError(503, "quota_missing", "Workspace quota unavailable")
        raise FileError(413, "file_quota_exceeded", "Workspace quota exceeded")


async def release_deleted(
    db: AsyncConnection, table: sa.Table, condition: sa.ColumnElement[bool]
) -> None:
    """Only the transaction that deletes the billable row may refund it."""
    row = (
        await db.execute(
            table.delete()
            .where(condition)
            .returning(table.c.tenant_id, table.c.user_id, table.c.size_bytes)
        )
    ).one_or_none()
    if row is None:
        return
    released = await db.scalar(
        quotas.update()
        .where(
            quotas.c.tenant_id == row.tenant_id,
            quotas.c.user_id == row.user_id,
            quotas.c.allocated_bytes >= row.size_bytes,
        )
        .values(allocated_bytes=quotas.c.allocated_bytes - row.size_bytes)
        .returning(quotas.c.user_id)
    )
    if released is None:
        raise FileError(503, "quota_inconsistent", "Workspace quota unavailable")


async def balance(db: AsyncConnection, owner: AuthContext) -> tuple[int, int]:
    """Read recorded and billable usage in one snapshot. Never count object replicas."""
    total = (
        sa.select(sa.func.coalesce(sa.func.sum(files.c.size_bytes), 0))
        .where(owner_scope(files, owner))
        .scalar_subquery()
    )
    row = (
        await db.execute(
            sa.select(quotas.c.allocated_bytes, total).where(owner_scope(quotas, owner))
        )
    ).one_or_none()
    if row is None:
        raise FileError(503, "quota_missing", "Workspace quota unavailable")
    return row[0], int(row[1])


def balances(tenant: str | None = None, user: str | None = None):
    """Include memberships without a quota row, even when they have no files."""
    totals = (
        sa.select(
            files.c.tenant_id,
            files.c.user_id,
            sa.func.sum(files.c.size_bytes).label("billable_bytes"),
        )
        .group_by(files.c.tenant_id, files.c.user_id)
        .subquery()
    )

    def owner_match(table):
        return sa.and_(
            memberships.c.tenant_id == table.c.tenant_id, memberships.c.user_id == table.c.user_id
        )

    usage = sa.cast(sa.func.coalesce(totals.c.billable_bytes, 0), sa.BigInteger)
    query = sa.select(
        memberships.c.tenant_id,
        memberships.c.user_id,
        quotas.c.quota_bytes,
        quotas.c.allocated_bytes,
        usage.label("billable_bytes"),
        quotas.c.allocated_bytes.is_distinct_from(usage).label("mismatch"),
    ).select_from(
        memberships.outerjoin(quotas, owner_match(quotas)).outerjoin(totals, owner_match(totals))
    )
    if tenant is not None:
        query = query.where(memberships.c.tenant_id == tenant)
    if user is not None:
        query = query.where(memberships.c.user_id == user)
    return query.order_by(memberships.c.tenant_id, memberships.c.user_id)
