import asyncio
import hashlib
import json
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from time import monotonic

import sqlalchemy as sa

from app.auth import AuthenticationError, TenantChanged
from app.db.cancel_listener import listen_for_database_notifications

PG_UNAVAILABLE = (sa.exc.DBAPIError, sa.exc.TimeoutError, OSError)
IDENTITY_CHANNEL = "stream_identity_v1"


@dataclass
class StreamActor:
    key: tuple
    login: str | None
    waiters: set = field(default_factory=set)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    checked_at: float = 0
    check_after: float = 0
    revision: int = 0
    dirty: bool = True
    denied: bool = False

    def refresh(self):
        self.dirty = True
        self.check_after = 0
        self.revision += 1
        for wake in self.waiters:
            wake.set()


class ConversationAccess:
    def __init__(self, store, settings):
        self.store = store
        self.settings = settings
        self.actors = {}
        self.connected = asyncio.Event()

    @contextmanager
    def watch(self, auth, wake):
        key = (auth.user_id, auth.tenant_id, auth.login_digest, auth.tenant_revision)
        actor = self.actors.get(key)
        if actor is None:
            login = hashlib.sha256(auth.login_digest).hexdigest() if auth.login_digest else None
            actor = self.actors[key] = StreamActor(key, login)
        actor.waiters.add(wake)
        try:
            yield actor
        finally:
            actor.waiters.remove(wake)
            if not actor.waiters:
                del self.actors[key]

    def advance(self):
        self.connected.set()
        self.recheck()

    def recheck(self):
        for actor in self.actors.values():
            actor.refresh()

    def notice(self, _connection, _pid, _channel, payload):
        try:
            schema, scope, first, second = json.loads(payload)
        except (TypeError, ValueError):
            return
        if schema != self.settings.database_schema:
            return
        for actor in self.actors.values():
            user, tenant, _, revision = actor.key
            if (scope == "member" and (first, second) == (user, tenant)) or (
                scope == "login" and (first, second) == (actor.login, revision)
            ):
                actor.refresh()

    async def verify(self, auth, actor):
        if actor.denied:
            raise AuthenticationError()
        if actor.lock.locked() or monotonic() >= actor.check_after:
            async with actor.lock:
                if actor.denied:
                    raise AuthenticationError()
                started = monotonic()
                if started >= actor.check_after:
                    revision = actor.revision
                    actor.check_after = started + min(1, self.settings.stream_auth_interval)
                    try:
                        async with asyncio.timeout(self.settings.worker_db_timeout):
                            async with self.store.engine.connect() as db:
                                await self.store.revalidate_chat_actor(db, auth)
                    except PG_UNAVAILABLE:
                        pass
                    except (AuthenticationError, TenantChanged):
                        actor.denied = True
                        raise
                    else:
                        if revision == actor.revision:
                            actor.checked_at = started
                            actor.check_after = started + self.settings.stream_auth_interval
                            actor.dirty = False
        return not actor.dirty and monotonic() < self.expires(actor)

    def expires(self, actor):
        return actor.checked_at + self.settings.stream_auth_max_age


@asynccontextmanager
async def conversation_access(store, settings):
    access = ConversationAccess(store, settings)
    listener = asyncio.create_task(
        listen_for_database_notifications(
            store.engine.url,
            IDENTITY_CHANNEL,
            "conversation-identity",
            access.notice,
            access.advance,
            database_timeout=settings.worker_db_timeout,
            interval=min(1, settings.stream_auth_interval),
        )
    )
    try:
        yield access
    finally:
        listener.cancel()
        await asyncio.gather(listener, return_exceptions=True)
