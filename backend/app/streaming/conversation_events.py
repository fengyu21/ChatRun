import asyncio
import time
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from app.auth import AuthenticationError, TenantChanged
from app.contracts import TERMINAL_STATES
from app.db.schema import run_events, steps, task_proposals
from app.db.store import ResourceNotFound
from app.events import encode_sse
from app.streaming.conversation_access import PG_UNAVAILABLE
from app.streaming.redis_delivery import RedisDelivery, SnapshotProof
from app.streaming.redis_streams import StreamUnavailable, StreamWake
from app.streaming.stream_protocol import STREAM_VERSION, WorkerEvent

PAGE_EVENTS = 64
PAGE_BYTES = 256 * 1024
MAX_ACTIVE_RUNS = 128


@dataclass(frozen=True)
class Watch:
    run_id: str
    generation: int
    active: tuple
    step_boundary: tuple
    proposals: tuple
    degraded: bool


@dataclass
class ConversationBatch:
    watch: Watch | None
    events: list
    proof: SnapshotProof | None = None


@dataclass
class StatusPoll:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    deadline: float = 0
    value: ConversationBatch | None = None


class DegradedPolls:
    def __init__(self):
        self.polls = {}

    @contextmanager
    def subscribe(self, auth, conversation_id):
        key = auth.user_id, auth.tenant_id, conversation_id
        group = self.polls.setdefault(key, {})
        group[None] = group.get(None, 0) + 1
        try:
            yield group
        finally:
            group[None] -= 1
            if not group[None]:
                del self.polls[key]

    async def read(self, group, load, watch, degraded, revision):
        # Keep only the latest sample for each policy. Stalled subscribers retain their own view.
        key = degraded
        cached_key, poll = group.get(key, (None, None))
        identity = (watch, revision)
        if cached_key != identity:
            poll = StatusPoll()
            group[key] = identity, poll
        async with poll.lock:
            now = time.monotonic()
            if now >= poll.deadline:
                poll.value = None
                poll.deadline = now + 0.25
                poll.value = await load()
            if poll.value is None:
                raise TimeoutError("PostgreSQL state is temporarily unavailable")
            return poll.value


def control(conversation_id, event_type, data=None):
    return dict(v=STREAM_VERSION, conversation_id=conversation_id, type=event_type, data=data or {})


async def read_terminal(db, scope):
    return await db.scalar(
        sa.select(run_events.c.payload)
        .where(scope, run_events.c.payload["type"].astext == "run.finished")
        .order_by(run_events.c.seq.desc())
        .limit(1)
    )


async def read_step_boundary(db, run_id):
    rows = (
        await db.execute(
            sa.select(steps.c.id, steps.c.kind, steps.c.state, steps.c.tool_name, steps.c.iteration)
            .where(
                steps.c.run_id == run_id,
                sa.or_(
                    steps.c.state == "running",
                    sa.and_(steps.c.kind == "model", steps.c.state == "succeeded"),
                ),
            )
            .order_by(steps.c.position)
        )
    ).all()
    completed = tuple(row.id for row in rows if row.state == "succeeded")
    running = next((row for row in reversed(rows) if row.state == "running"), None)
    active = (
        None
        if running is None
        else dict(
            stepId=running.id,
            kind=running.kind,
            tool=running.tool_name,
            iteration=running.iteration,
        )
    )
    return (completed, running.id if running else None), active


async def read_completed_model_output(db, run_id, completed):
    if not completed:
        return ""
    output = await db.scalars(
        sa.select(sa.cast(steps.c.output, JSONB)["text"].astext)
        .where(steps.c.run_id == run_id, steps.c.id.in_(completed))
        .order_by(steps.c.position)
    )
    return "".join(text or "" for text in output)


def terminal_frame(conversation_id, tracked, raw):
    data = raw["data"]
    return control(
        conversation_id,
        "run.finished",
        {
            key: data[key]
            for key in ("state", "error", "message_id", "followup_run_id")
            if key in data
        },
    ) | {
        "run_id": tracked["id"],
        "generation": tracked["fencing_token"],
        "pg_seq": raw["seq"],
        "ts": raw["ts"],
    }


async def read_conversation_batch(store, auth, conversation_id, watch=None, degraded=False):
    async with store.engine.connect() as connection:
        db = await connection.execution_options(isolation_level="REPEATABLE READ")
        async with db.begin():
            return await read_view(db, store, auth, conversation_id, watch, degraded)


async def read_view(db, store, auth, conversation_id, watch, degraded):
    if watch is None:
        await store._conversation(db, auth, conversation_id)
        await store.revalidate_chat_actor(db, auth)
    rows = await store.conversation_runs(
        db,
        auth,
        conversation_id,
        tracked=watch.run_id if watch else None,
        limit=MAX_ACTIVE_RUNS + 2,
    )
    active = [row for row in rows if row["state"] not in TERMINAL_STATES]
    status = await store.conversation_status_view(
        db, auth, conversation_id, active[:MAX_ACTIVE_RUNS]
    )
    current = active[0] if active else None
    events = []
    if watch and (not current or current["id"] != watch.run_id):
        tracked = next((row for row in rows if row["id"] == watch.run_id), None)
        if tracked and tracked["state"] in TERMINAL_STATES:
            terminal = await read_terminal(db, store.run_event_scope(auth, watch.run_id))
            if terminal is not None:
                events.append(terminal_frame(conversation_id, tracked, terminal))

    proposals = ()
    sources = [rid for rid in (status["stream_run_id"], status["latest_finished_run_id"]) if rid]
    if sources:
        proposals = tuple(
            await db.scalars(
                sa.select(task_proposals.c.id)
                .where(
                    store._scope(task_proposals, auth),
                    task_proposals.c.source_conversation_id == conversation_id,
                    task_proposals.c.source_run_id.in_(sources),
                    task_proposals.c.status == "pending",
                )
                .order_by(task_proposals.c.created_at.desc(), task_proposals.c.id)
                .limit(PAGE_EVENTS)
            )
        )
    data = status | {"baseline": None, "pending_proposal_ids": list(proposals), "degraded": False}
    if current is None:
        events.extend(
            [
                control(conversation_id, "conversation.snapshot", data),
                control(conversation_id, "conversation.idle"),
            ]
        )
        return ConversationBatch(None, events)

    run_id, generation = current["id"], current["fencing_token"]
    same_generation = watch and (watch.run_id, watch.generation) == (run_id, generation)
    degraded = bool(
        (watch and watch.run_id == run_id and degraded)
        or await store.stream_writer_degraded(db, run_id)
        or len(active) > MAX_ACTIVE_RUNS
    )
    signature = tuple((row["id"], row["state"], row["cancel_requested_at"]) for row in active)
    if degraded and same_generation:
        boundary, current_step = watch.step_boundary, None
    else:
        boundary, current_step = await read_step_boundary(db, run_id)
    viewing = Watch(run_id, generation, signature, boundary, proposals, degraded)
    if viewing == watch and not degraded:
        return ConversationBatch(viewing, events)
    state_only = bool(degraded and same_generation)
    output, pg_seq, stats = "", 0, None
    if not state_only:
        output = await read_completed_model_output(db, run_id, boundary[0])
        scope = store.run_event_scope(auth, run_id)
        pg_seq = await db.scalar(
            sa.select(sa.func.coalesce(sa.func.max(run_events.c.seq), 0)).where(scope)
        )
        raw = await db.scalar(
            sa.select(run_events.c.payload)
            .where(scope, run_events.c.payload["type"].astext == "context.stats")
            .order_by(run_events.c.seq.desc())
            .limit(1)
        )
        if raw:
            stats = WorkerEvent.committed(raw).wire() | {"ts": raw["ts"]}
    data.update(
        baseline=dict(
            run_id=run_id,
            generation=generation,
            pg_seq=pg_seq,
            text=output,
            active_step=current_step,
            context_stats=stats,
        ),
        degraded=degraded,
        status_only=state_only and proposals == watch.proposals,
    )
    events.append(control(conversation_id, "conversation.snapshot", data))
    return ConversationBatch(
        viewing,
        events,
        SnapshotProof(frozenset(boundary[0])) if not state_only else None,
    )


async def boundary_matches(store, auth, cid, watch):
    async with store.engine.connect() as connection:
        db = await connection.execution_options(isolation_level="REPEATABLE READ")
        async with db.begin():
            await store.revalidate_chat_actor(db, auth)
            runs = await store.conversation_runs(db, auth, cid, limit=1)
            if not runs or (runs[0]["id"], runs[0]["fencing_token"]) != (
                watch.run_id,
                watch.generation,
            ):
                return False
            boundary, _ = await read_step_boundary(db, watch.run_id)
            return boundary == watch.step_boundary and not await store.stream_writer_degraded(
                db, watch.run_id
            )


async def compose_frames(store, auth, cid, batch, delivery, signal, watch, db_timeout):
    for attempt in range(3):
        frames = []
        for event in batch.events:
            if event["type"] != "conversation.snapshot":
                frames.append(event)
                continue
            signal.run = (batch.watch.run_id, batch.watch.generation) if batch.watch else None
            was_degraded = delivery.degraded
            snapshot = await delivery.snapshot(event, batch.proof)
            if watch and watch.run_id == delivery.run_id and delivery.degraded and not was_degraded:
                frames.append(delivery.control("stream.degraded"))
            frames.append(snapshot)
        if not batch.proof or delivery.degraded or not delivery.generation:
            return batch, frames
        async with asyncio.timeout(db_timeout):
            if await boundary_matches(store, auth, cid, batch.watch):
                return batch, frames
            batch = await read_conversation_batch(store, auth, cid, watch)
        if attempt == 2 and batch.watch:
            delivery.follow(batch.watch.run_id, batch.watch.generation)
            delivery.degrade()
    return batch, [
        await delivery.snapshot(frame, batch.proof)
        if frame["type"] == "conversation.snapshot"
        else frame
        for frame in batch.events
    ]


async def conversation_stream(
    store, auth, conversation_id, batch, settings, access, polls, degraded_run=None
):
    owner = auth.tenant_id, auth.user_id
    streams = store.streams
    delivery = RedisDelivery(streams, conversation_id, owner, degraded_run)
    listener = streams.listen_to(conversation_id) if streams else nullcontext(StreamWake())
    watch = None
    now = time.monotonic()
    pg_checked = redis_checked = last_activity = last_heartbeat = now
    unavailable = False
    calibrate = True
    with (
        listener as signal,
        access.watch(auth, signal.event) as actor,
        polls.subscribe(auth, conversation_id) as group,
    ):
        try:
            while await access.verify(auth, actor):
                notified = signal.event.is_set()
                calibrate = calibrate or signal.calibrate
                signal.event.clear()
                signal.calibrate = False
                now = time.monotonic()
                if delivery.degraded or unavailable:
                    pg_due = pg_checked + settings.degraded_poll_interval
                else:
                    pg_due = min(
                        pg_checked + 15,
                        max(pg_checked, last_activity) + settings.redis_recheck_interval,
                    )
                frames = []
                if calibrate or now >= pg_due:
                    try:
                        if batch is None:
                            async with asyncio.timeout(settings.worker_db_timeout):
                                if watch is None:
                                    # A cached polling view can predate a takeover.
                                    batch = await read_conversation_batch(
                                        store, auth, conversation_id
                                    )
                                else:
                                    batch = await polls.read(
                                        group,
                                        lambda current=watch: read_conversation_batch(
                                            store, auth, conversation_id, current, delivery.degraded
                                        ),
                                        watch,
                                        delivery.degraded,
                                        streams.revision if notified and streams else None,
                                    )
                        batch, frames = await compose_frames(
                            store,
                            auth,
                            conversation_id,
                            batch,
                            delivery,
                            signal,
                            watch,
                            settings.worker_db_timeout,
                        )
                    except PG_UNAVAILABLE:
                        if not unavailable:
                            frames = [control(conversation_id, "stream.unavailable")]
                        unavailable = True
                    else:
                        watch = batch.watch
                        if unavailable:
                            frames.insert(0, control(conversation_id, "stream.available"))
                        unavailable = False
                    finally:
                        pg_checked = time.monotonic()
                        batch = None
                        calibrate = False
                if (
                    watch
                    and not unavailable
                    and not delivery.degraded
                    and (
                        notified or frames or now >= redis_checked + settings.redis_recheck_interval
                    )
                ):
                    try:
                        deltas, calibrate = await delivery.delta()
                    except StreamUnavailable:
                        if await access.verify(auth, actor):
                            yield encode_sse(control(conversation_id, "stream.degraded"))
                        return
                    if deltas:
                        last_activity = time.monotonic()
                    frames.extend(deltas)
                    redis_checked = time.monotonic()
                for frame in frames:
                    if not await access.verify(auth, actor):
                        return
                    encoded = encode_sse(frame)
                    if len(encoded.encode("utf-8")) > PAGE_BYTES:
                        if (
                            frame["type"] != "conversation.snapshot"
                            or frame["data"]["baseline"] is None
                        ):
                            yield encode_sse(control(conversation_id, "stream.degraded"))
                            return
                        delivery.degrade()
                        frame["data"]["degraded"] = True
                        frame["data"]["baseline"] = {
                            key: frame["data"]["baseline"].get(key)
                            for key in ("run_id", "generation", "stream_id", "pg_seq")
                        } | {"text": "", "retain_prefix": True}
                        encoded = encode_sse(frame)
                        if len(encoded.encode("utf-8")) > PAGE_BYTES:
                            yield encode_sse(delivery.control("stream.degraded"))
                            return
                    yield encoded
                if watch is None and not unavailable:
                    return
                if calibrate or signal.event.is_set():
                    continue
                now = time.monotonic()
                if now >= last_heartbeat + settings.heartbeat_interval:
                    if not await access.verify(auth, actor):
                        return
                    yield ": heartbeat\n\n"
                    last_heartbeat = now
                deadline = min(
                    actor.check_after,
                    access.expires(actor),
                    last_heartbeat + settings.heartbeat_interval,
                )
                if delivery.degraded or unavailable:
                    deadline = min(deadline, pg_checked + settings.degraded_poll_interval)
                else:
                    deadline = min(
                        deadline,
                        pg_checked + 15,
                        max(pg_checked, last_activity) + settings.redis_recheck_interval,
                        redis_checked + settings.redis_recheck_interval,
                    )
                try:
                    async with asyncio.timeout(max(0, deadline - time.monotonic())):
                        await signal.event.wait()
                except TimeoutError:
                    pass
        except (AuthenticationError, TenantChanged, ResourceNotFound):
            return
