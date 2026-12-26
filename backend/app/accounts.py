import asyncio
import hashlib
import math
import re
import secrets
import time
import unicodedata
from collections import OrderedDict, deque
from datetime import timedelta
from functools import cache

import sqlalchemy as sa
from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError

from app.auth import (
    AccountError,
    AuthContext,
    AuthenticationError,
    TenantChanged,
    live_login,
    login_matches,
)
from app.auth_rate_limit import SharedLoginLimiter, SharedRegistrationLimiter
from app.db.authorization_audit import request_audit_id, write_request_event
from app.db.schema import login_credentials, login_sessions, memberships, tenants, users
from app.db.store import Store, new_id

PASSWORD_HASHER = PasswordHasher(time_cost=3, memory_cost=65536, parallelism=4)
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}")


def normalize_username(value: str) -> str | None:
    name = unicodedata.normalize("NFKC", value).strip().casefold()
    if (
        3 <= len(name) <= 64
        and name[0].isalnum()
        and all(char.isalnum() or char in "_.-" for char in name)
    ):
        return name
    return None


def token_digest(token: str | None) -> bytes | None:
    if token and TOKEN_PATTERN.fullmatch(token):
        return hashlib.sha256(token.encode("ascii")).digest()
    return None


@cache
def dummy_hash():
    return PASSWORD_HASHER.hash(secrets.token_urlsafe(32))


class PasswordCapacity:
    def __init__(self, slots, waiters):
        self.slots = asyncio.Semaphore(slots)
        self.capacity = slots + waiters
        self.pending = 0

    async def run(self, operation, *args):
        if self.pending >= self.capacity:
            raise AccountError(429, "Password verification is busy", retry_after=1)
        self.pending += 1
        try:
            await self.slots.acquire()
        except asyncio.CancelledError:
            self.pending -= 1
            raise

        def release(job):
            self.pending -= 1
            self.slots.release()
            if not job.cancelled():
                job.exception()

        job = asyncio.create_task(asyncio.to_thread(operation, *args))
        # Cancelled HTTP requests cannot free the slot while Argon2 is still running.
        job.add_done_callback(release)
        return await asyncio.shield(job)


class AttemptWindow:
    def __init__(self, window, capacity, message):
        self.window = window
        self.capacity = capacity
        self.message = message
        self.attempts = OrderedDict()

    def _recent(self, key, now):
        entries = self.attempts.get(key)
        if entries is None:
            return deque()
        while entries and entries[0][0] <= now - self.window:
            entries.popleft()
        if not entries:
            del self.attempts[key]
        return entries

    def _reserve(self, keys, limits):
        now = time.monotonic()
        # Oldest reservation first. Never evict active limits to admit new identities.
        while self.attempts:
            oldest = next(iter(self.attempts))
            if self.attempts[oldest][-1][0] > now - self.window:
                break
            self.attempts.popitem(last=False)
        entries = [self._recent(key, now) for key in keys]
        retry = max(
            (
                items[0][0] + self.window - now
                for items, limit in zip(entries, limits, strict=True)
                if len(items) >= limit
            ),
            default=0,
        )
        if retry:
            raise AccountError(429, self.message, retry_after=max(1, math.ceil(retry)))
        if len(self.attempts) + sum(not items for items in entries) > self.capacity:
            raise AccountError(429, self.message, retry_after=1)
        attempt = (now, object())
        for key, items in zip(keys, entries, strict=True):
            items.append(attempt)
            self.attempts[key] = items
            self.attempts.move_to_end(key)
        return keys, attempt


class RegistrationAttempts(AttemptWindow):
    def __init__(self, window, limit, capacity):
        super().__init__(window, capacity, "Too many registration attempts")
        self.limit = limit

    def reserve(self, address):
        self._reserve((address,), (self.limit,))


class LoginAttempts(AttemptWindow):
    def __init__(self, window, account_limit, address_limit, capacity):
        super().__init__(window, capacity, "Too many login attempts")
        self.limits = account_limit, address_limit

    def reserve(self, name, address):
        return self._reserve((("name", name), ("address", address)), self.limits)

    def release(self, reservation):
        keys, attempt = reservation
        for key in keys:
            items = self.attempts.get(key)
            if items is not None and attempt in items:
                items.remove(attempt)
                if not items:
                    del self.attempts[key]


class Accounts:
    def __init__(self, store: Store, settings):
        self.store = store
        self.ttl = timedelta(seconds=settings.auth_session_seconds)
        self.hashes = PasswordCapacity(settings.auth_hash_slots, settings.auth_hash_waiters)
        self.register_hashes = PasswordCapacity(
            settings.auth_register_slots, settings.auth_hash_waiters
        )
        self.local_registrations = RegistrationAttempts(
            settings.auth_failure_window,
            settings.auth_register_limit,
            settings.auth_attempt_capacity,
        )
        self.local_attempts = LoginAttempts(
            settings.auth_failure_window,
            settings.auth_account_failures,
            settings.auth_address_failures,
            settings.auth_attempt_capacity,
        )
        self.registrations = SharedRegistrationLimiter(
            store,
            settings.redis_prefix,
            self.local_registrations,
        )
        self.attempts = SharedLoginLimiter(
            store,
            settings.redis_prefix,
            self.local_attempts,
        )

    async def start(self):
        self.unknown_hash = await self.hashes.run(dummy_hash)

    async def register(self, username, password, address, request_id=None):
        await self.registrations.reserve(address)
        name = normalize_username(username)
        if not name or len(password.decode("utf-8")) < 8:
            raise AccountError(422, "Username or password does not meet the registration rules")
        async with self.store.engine.connect() as db:
            if await db.scalar(sa.select(sa.exists().where(login_credentials.c.username == name))):
                raise AccountError(409, "Username already registered")
        # The unique constraint still arbitrates concurrent registrations.
        password_hash = await self.register_hashes.run(PASSWORD_HASHER.hash, password)
        user_id, tenant_id = new_id("user"), new_id("tenant")
        now = sa.cast(sa.func.clock_timestamp(), sa.Text)
        try:
            async with self.store.transaction() as db:
                await db.execute(
                    users.insert().values(id=user_id, display_name=name, created_at=now)
                )
                await db.execute(tenants.insert().values(id=tenant_id, name=name, created_at=now))
                await db.execute(
                    memberships.insert().values(
                        user_id=user_id,
                        tenant_id=tenant_id,
                        status="active",
                        created_at=now,
                    )
                )
                await db.execute(
                    login_credentials.insert().values(
                        user_id=user_id,
                        tenant_id=tenant_id,
                        username=name,
                        password_hash=password_hash,
                    )
                )
                await write_request_event(
                    db,
                    {"tenant_id": tenant_id, "user_id": user_id},
                    action="member_activate",
                    resource_type="membership",
                    resource_id=user_id,
                    result="changed",
                    reason="account_registered",
                    target_user_id=user_id,
                    request_id=request_id or request_audit_id(),
                )
        except sa.exc.IntegrityError as exc:
            if (
                getattr(exc.orig.__cause__, "constraint_name", None)
                == "login_credentials_username_key"
            ):
                raise AccountError(409, "Username already registered") from None
            raise

    async def login(self, username, password, address, previous):
        name = normalize_username(username)
        reservation = await self.attempts.reserve(name, address)
        failure = False
        try:
            async with self.store.engine.connect() as db:
                credential = (
                    (
                        await db.execute(
                            sa.select(login_credentials).where(
                                login_credentials.c.username == name,
                            )
                        )
                    )
                    .mappings()
                    .first()
                )
            saved_hash = credential["password_hash"] if credential else self.unknown_hash
            try:
                await self.hashes.run(PASSWORD_HASHER.verify, saved_hash, password)
            except VerifyMismatchError:
                failure = True
            if failure or credential is None:
                failure = True
                raise AccountError(401, "Invalid username or password")
        finally:
            if not failure:
                await self.attempts.release(reservation)
        token = secrets.token_urlsafe(32)
        digest = token_digest(token)
        now = sa.func.clock_timestamp()
        async with self.store.transaction() as db:
            auth, view = await self._view(db, credential, credential["tenant_id"], digest, 0)
            auth.require_membership()
            if previous:
                await self._revoke(db, previous)
            await db.execute(
                login_sessions.insert().values(
                    token_digest=digest,
                    user_id=auth.user_id,
                    tenant_id=auth.tenant_id,
                    created_at=now,
                    expires_at=now + self.ttl,
                )
            )
        return token, view

    @staticmethod
    async def _view(db, credential, tenant_id, digest, revision):
        options = (
            (
                await db.execute(
                    sa.select(tenants.c.id, tenants.c.name)
                    .select_from(
                        memberships.join(tenants, memberships.c.tenant_id == tenants.c.id),
                    )
                    .where(
                        memberships.c.user_id == credential["user_id"],
                        memberships.c.status == "active",
                    )
                    .order_by(tenants.c.name, tenants.c.id)
                )
            )
            .mappings()
            .all()
        )
        auth = AuthContext(
            credential["user_id"],
            tenant_id,
            tuple(item["id"] for item in options),
            digest,
            revision,
        )
        return auth, dict(
            user_id=auth.user_id,
            username=credential["username"],
            tenant_id=auth.tenant_id,
            tenants=[dict(option) for option in options],
        )

    @staticmethod
    async def _login_row(db, digests, *, lock=False):
        if not digests:
            raise AuthenticationError()
        query = (
            sa.select(login_sessions, login_credentials.c.username, live_login().label("active"))
            .join(
                login_credentials,
                login_credentials.c.user_id == login_sessions.c.user_id,
            )
            .where(login_sessions.c.token_digest.in_(list(digests)))
            .order_by(login_sessions.c.created_at.desc(), login_sessions.c.token_digest.desc())
            .limit(1)
        )
        if lock:
            query = query.with_for_update(of=login_sessions)
        row = (await db.execute(query)).mappings().first()
        # 浏览器可能刚收到旧响应。只检查最近签发的登录，避免回退到较早的账号。
        if row is None or not row["active"]:
            raise AuthenticationError()
        return row

    async def resolve(self, digests):
        async with self.store.engine.connect() as db:
            row = await self._login_row(db, digests)
            auth, view = await self._view(
                db, row, row["tenant_id"], row["token_digest"], row["tenant_revision"]
            )
        auth.require_membership()
        return auth, view

    async def switch(self, digests, tenant_id, expected, expected_user):
        async with self.store.transaction() as db:
            row = await self._login_row(db, digests, lock=True)
            digest = row["token_digest"]
            if (expected is not None and expected != row["tenant_id"]) or (
                expected_user is not None and expected_user != row["user_id"]
            ):
                raise TenantChanged()
            revision = row["tenant_revision"] + (row["tenant_id"] != tenant_id)
            auth, view = await self._view(db, row, tenant_id, digest, revision)
            if tenant_id not in auth.membership:
                raise AccountError(403, "No active membership in the selected tenant")
            renewed = await db.scalar(
                login_sessions.update()
                .where(
                    login_sessions.c.token_digest == digest,
                    live_login(),
                )
                .values(
                    tenant_id=tenant_id,
                    tenant_revision=revision,
                    expires_at=self._later_expiry(),
                )
                .returning(login_sessions.c.expires_at)
            )
            if renewed is None:
                raise AuthenticationError()
        return digest, view

    def _later_expiry(self):
        return sa.func.greatest(login_sessions.c.expires_at, sa.func.clock_timestamp() + self.ttl)

    async def renew(self, auth):
        async with self.store.transaction() as db:
            return await db.scalar(
                login_sessions.update()
                .where(login_matches(auth))
                .values(
                    expires_at=self._later_expiry(),
                )
                .returning(login_sessions.c.expires_at)
            )

    @staticmethod
    async def _revoke(db, digests):
        await db.execute(
            login_sessions.update()
            .where(
                login_sessions.c.token_digest.in_(list(digests)),
                login_sessions.c.revoked_at.is_(None),
            )
            .values(revoked_at=sa.func.clock_timestamp())
        )

    async def logout(self, digests):
        if not digests:
            return
        async with self.store.transaction() as db:
            await self._revoke(db, digests)
