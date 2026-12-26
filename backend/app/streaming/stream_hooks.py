"""Transaction hook bridging committed PG events to Redis wakes and live display streams."""

from collections.abc import Mapping
from typing import Any

from sqlalchemy.ext.asyncio import AsyncConnection

from app.streaming.redis_streams import CONTROL_EVENTS, WAKE_QUEUE, Wake
from app.streaming.run_publisher import active_publisher
from app.streaming.stream_protocol import WorkerEvent


class _StreamTransactionSession:
    def __init__(self, db: AsyncConnection, streams, publisher):
        self._info = db.info
        self._streams = streams
        self._notices = {} if streams is not None else None
        self._publisher = publisher
        self._display = []
        self._capture_display = publisher is not None and publisher.open
        if self._notices is not None:
            db.info["stream_notices"] = self._notices
        if self._capture_display:
            db.info["run_display"] = (publisher.lease, self._display)

    def on_event(self, run: Mapping[str, Any], event: dict[str, Any]) -> None:
        event_type = event["type"]
        run_id = event["run_id"]
        if event_type in CONTROL_EVENTS and self._notices is not None:
            if len(self._notices) < WAKE_QUEUE or (run_id, event_type) in self._notices:
                self._notices[(run_id, event_type)] = Wake(
                    run["conversation_id"], run_id, run["fencing_token"], event_type
                )
        if self._capture_display:
            lease = self._publisher.lease
            if run_id == lease.run_id and run["fencing_token"] == lease.token:
                projected = WorkerEvent.committed(event)
                if projected is not None:
                    self._display.append(projected)

    def cleanup(self) -> None:
        self._info.pop("stream_notices", None)
        self._info.pop("run_display", None)

    async def after_commit(self) -> None:
        if self._notices:
            self._streams.committed(self._notices.values())
        if self._publisher is not None:
            if (
                self._notices
                and (self._publisher.lease.run_id, "run.finished") in self._notices
            ):
                self._publisher.terminal_committed()
            else:
                try:
                    for event in self._display:
                        await self._publisher.offer(event)
                except Exception:
                    # A presentation failure after COMMIT must never retry the transaction.
                    self._publisher.degrade()


class StreamTransactionHook:
    def __init__(self, store):
        self._store = store

    def begin(self, db: AsyncConnection):
        streams = self._store.streams
        publisher = active_publisher.get()
        if streams is None and publisher is None:
            return None
        return _StreamTransactionSession(db, streams, publisher)


def attach_stream_hook(store) -> StreamTransactionHook:
    for hook in store.transaction_hooks:
        if isinstance(hook, StreamTransactionHook):
            return hook
    hook = StreamTransactionHook(store)
    store.register_transaction_hook(hook)
    return hook
