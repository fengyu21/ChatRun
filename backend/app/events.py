import asyncio
import json
import time

from app.auth import AuthContext
from app.config import Settings
from app.contracts import TERMINAL_STATES
from app.db.store import ResourceNotFound, Store


def encode_sse(event: dict) -> str:
    cursor = f"id: {event['seq']}\n" if "seq" in event else ""
    return (
        f"{cursor}event: {event['type']}\n"
        f"data: {json.dumps(event, ensure_ascii=False, separators=(',', ':'))}\n\n"
    )


async def event_stream(
    store: Store, auth: AuthContext, run_id: str, after: int, settings: Settings
):
    """Read durable history then tail it. Disconnect only ends this reader."""
    cursor, last_heartbeat = after, time.monotonic()
    while True:
        try:
            events, state = await store.read_events(auth, run_id, cursor)
        except ResourceNotFound:
            return
        for event in events:
            yield encode_sse(event)
            cursor = event["seq"]
        if state in TERMINAL_STATES and len(events) < 100:
            return
        if len(events) == 100:
            continue
        if time.monotonic() - last_heartbeat >= settings.heartbeat_interval:
            yield ": heartbeat\n\n"
            last_heartbeat = time.monotonic()
        await asyncio.sleep(min(settings.event_poll_interval, 5.0))
