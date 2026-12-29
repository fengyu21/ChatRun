import asyncio
from dataclasses import dataclass

from app.streaming.redis_streams import REDIS_ERRORS, StreamUnavailable
from app.streaming.stream_protocol import STREAM_VERSION, WorkerEvent


@dataclass(frozen=True)
class SnapshotProof:
    completed_steps: frozenset[str]


class RedisDelivery:
    def __init__(self, streams, conversation_id, owner, degraded_run=None):
        self.streams = streams
        self.conversation_id = conversation_id
        self.owner = owner
        self.run_id = degraded_run
        self.generation = None
        self.degraded = degraded_run is not None
        self.cursor = 0
        self.covered = frozenset()
        self.active_model = None
        self.pg_boundary = 0

    def follow(self, run_id, generation):
        if run_id != self.run_id:
            self.degraded = False
        if (run_id, generation) != (self.run_id, self.generation):
            self.cursor = 0
            self.covered = frozenset()
            self.active_model = None
            self.pg_boundary = 0
        self.run_id, self.generation = run_id, generation

    def degrade(self):
        if not self.degraded and self.streams is not None:
            self.streams.statistics["reader_degraded"] += 1
        self.degraded = True

    async def read(self):
        if self.streams is None:
            raise StreamUnavailable("Redis is not configured")
        async with asyncio.timeout(self.streams.settings.redis_timeout * 5):
            return await self.streams.read_entries(
                self.owner, self.run_id, self.generation, previous=self.cursor
            )

    async def snapshot(self, frame, proof):
        data = frame["data"]
        baseline = data["baseline"]
        if baseline is None:
            self.follow(None, None)
            return frame
        self.follow(baseline["run_id"], baseline["generation"])
        baseline = dict(baseline)
        if proof is not None:
            self.covered = proof.completed_steps
            self.pg_boundary = baseline["pg_seq"]
        replayed = []
        if data["degraded"] or self.streams is None:
            self.degrade()
        if not self.degraded and self.generation > 0:
            try:
                entries = await self.read()
                active = baseline["active_step"] or {}
                self.active_model = active.get("stepId") if active.get("kind") == "model" else None
                for entry in entries:
                    event = WorkerEvent.decode(entry.payload)
                    if (
                        event.kind == "message.delta"
                        and event.step_id == self.active_model
                        and event.step_id not in self.covered
                    ):
                        replayed.append(event.data["text"])
                self.cursor = len(entries)
                if entries:
                    baseline["source"] = "redis"
                    self.streams.statistics["snapshots_verified"] += 1
            except (*REDIS_ERRORS, StreamUnavailable):
                self.degrade()
        if self.degraded:
            baseline["retain_prefix"] = True
        baseline["text"] += "".join(replayed)
        baseline["stream_id"] = f"{self.cursor}-0"
        return frame | {"data": data | {"baseline": baseline, "degraded": self.degraded}}

    async def delta(self):
        if self.degraded or not self.generation:
            return [], False
        try:
            entries = await self.read()
        except (*REDIS_ERRORS, StreamUnavailable):
            self.degrade()
            return [self.control("stream.degraded")], False
        pending = entries[self.cursor :]
        if len(pending) > 128 or sum(entry.size for entry in pending) > 256 * 1024:
            raise StreamUnavailable("Subscriber replay limit exceeded")
        frames = []
        calibrate = False
        for entry in pending:
            self.cursor = entry.number
            event = WorkerEvent.decode(entry.payload)
            if event.kind in {"task.proposed", "artifact.created"}:
                calibrate = calibrate or event.pg_seq > self.pg_boundary
                continue
            if event.kind == "message.delta":
                if event.step_id in self.covered:
                    continue
                if event.step_id != self.active_model:
                    # A Step transition raced the PG snapshot. Rebase from PG
                    # before replaying any text from the new Step.
                    calibrate = True
                    continue
                self.streams.statistics["deltas_verified"] += 1
            elif event.pg_seq <= self.pg_boundary:
                continue
            elif event.kind in {"step.started", "step.finished"}:
                calibrate = True
                if event.kind == "step.started" or event.step_id == self.active_model:
                    self.active_model = None
            frames.append(
                event.wire()
                | {
                    "conversation_id": self.conversation_id,
                    "run_id": self.run_id,
                    "generation": self.generation,
                    "stream_id": entry.stream_id,
                    "data": event.data | {"source": "redis"}
                    if event.kind == "message.delta"
                    else event.data,
                }
            )
        return frames, calibrate

    def control(self, kind):
        return {
            "v": STREAM_VERSION,
            "conversation_id": self.conversation_id,
            "type": kind,
            "data": {"run_id": self.run_id},
        }
