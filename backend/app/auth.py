from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol

import sqlalchemy as sa

from app.db.schema import login_sessions, memberships


@dataclass(frozen=True)
class AuthContext:
    user_id: str
    tenant_id: str
    membership: tuple[str, ...]
    login_digest: bytes | None = field(default=None, repr=False)
    tenant_revision: int = 0

    def require_membership(self) -> None:
        if self.tenant_id not in self.membership:
            raise AuthenticationError("Identity does not belong to this tenant")


class AuthenticationError(Exception):
    pass


class AccountError(Exception):
    def __init__(self, status, message, *, retry_after=None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class TenantChanged(Exception):
    pass


def active_member(tenant_id, user_id):
    return sa.and_(
        memberships.c.tenant_id == tenant_id,
        memberships.c.user_id == user_id,
        memberships.c.status == "active",
    )


def live_login():
    return sa.and_(
        login_sessions.c.revoked_at.is_(None),
        login_sessions.c.expires_at > sa.func.clock_timestamp(),
    )


def login_matches(auth: AuthContext):
    return sa.and_(
        login_sessions.c.token_digest == auth.login_digest,
        login_sessions.c.user_id == auth.user_id,
        login_sessions.c.tenant_id == auth.tenant_id,
        login_sessions.c.tenant_revision == auth.tenant_revision,
        live_login(),
    )


def subscription_active(auth: AuthContext):
    if auth.login_digest is None:
        return sa.true()
    return sa.exists(
        sa.select(1)
        .select_from(
            login_sessions.join(
                memberships,
                sa.and_(
                    memberships.c.tenant_id == login_sessions.c.tenant_id,
                    memberships.c.user_id == login_sessions.c.user_id,
                ),
            )
        )
        .where(login_matches(auth), memberships.c.status == "active")
    )


class AuthenticationAdapter(Protocol):
    def authenticate(self, demo_user: str | None) -> AuthContext: ...


def can(auth: AuthContext, resource: Mapping) -> bool:
    return (
        auth.tenant_id in auth.membership
        and resource["tenant_id"] == auth.tenant_id
        and resource["user_id"] == auth.user_id
    )


class FakeIdentity:
    """Development only: select a synthetic identity, never trust tenant in request JSON."""

    def __init__(self, identities: Mapping[str, AuthContext] | None = None):
        self.identities = dict(
            identities
            if identities is not None
            else {
                "user-a": AuthContext("user-a", "tenant-a", ("tenant-a",)),
                "user-b": AuthContext("user-b", "tenant-b", ("tenant-b",)),
                "user-a2": AuthContext("user-a2", "tenant-a", ("tenant-a",)),
            }
        )

    def authenticate(self, demo_user: str | None) -> AuthContext:
        identity = self.identities.get(demo_user or "")
        if identity is None:
            raise AuthenticationError("Supply X-Demo-User: user-a or user-b")
        identity.require_membership()
        return identity
