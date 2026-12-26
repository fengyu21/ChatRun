"""The public Redis display protocol. PostgreSQL event payloads stay in PostgreSQL."""

import json
from dataclasses import dataclass

STREAM_VERSION = 2
WORKER_FIELDS = {
    "run.state": ("state",),
    "run.recovered": ("reason",),
    "inputs.applied": (),
    "step.started": ("kind", "tool", "iteration"),
    "step.finished": ("state", "ms"),
    "context.stats": (
        "context_policy",
        "characters",
        "input_wire_bytes",
        "estimated_input_tokens",
        "input_limit_tokens",
        "candidate_input_tokens",
        "waterline_tokens",
        "token_estimator",
        "input_meter_version",
        "messages",
        "tool_results",
        "history_cutoff",
        "checkpoint_id",
        "checkpoint_parent_id",
        "checkpoint_covered_through",
        "first_retained_position",
        "first_uncovered_position",
        "history_omitted_messages",
        "compression_reason",
        "summary_calls",
        "checkpoint_committed",
        "memory_input_tokens",
    ),
    "artifact.created": ("file_id", "name", "media_type", "size_bytes"),
    "task.proposed": ("proposal_id",),
}


def public_fields(kind, data):
    return {
        key: data[key]
        for key in WORKER_FIELDS[kind]
        if key in data and type(data[key]) in (str, int, float, bool, type(None))
    }


@dataclass(frozen=True)
class WorkerEvent:
    kind: str
    data: dict
    step_id: str | None = None
    pg_seq: int | None = None

    @classmethod
    def committed(cls, event):
        kind = event["type"]
        if kind not in WORKER_FIELDS:
            return None
        return cls(kind, public_fields(kind, event["data"]), event.get("step_id"), event["seq"])

    @classmethod
    def body(cls, step_id, text):
        return cls("message.delta", {"text": text}, step_id)

    def wire(self):
        result = {"v": STREAM_VERSION, "type": self.kind, "data": self.data}
        if self.step_id is not None:
            result["step_id"] = self.step_id
        if self.pg_seq is not None:
            result["pg_seq"] = self.pg_seq
        return result

    def encode(self):
        return json.dumps(self.wire(), ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    @classmethod
    def decode(cls, raw):
        payload = json.loads(raw)
        if not isinstance(payload, dict) or payload.get("v") != STREAM_VERSION:
            raise ValueError("Unknown worker stream version")
        kind, data = payload.get("type"), payload.get("data")
        step_id, pg_seq = payload.get("step_id"), payload.get("pg_seq")
        if not isinstance(kind, str) or not isinstance(data, dict):
            raise ValueError("Invalid worker event")
        if step_id is not None and (not isinstance(step_id, str) or not 0 < len(step_id) <= 128):
            raise ValueError("Invalid step reference")
        if kind == "message.delta":
            if (
                not step_id
                or pg_seq is not None
                or set(data) != {"text"}
                or not isinstance(data["text"], str)
                or not data["text"]
            ):
                raise ValueError("Invalid body event")
        elif (
            kind not in WORKER_FIELDS
            or type(pg_seq) is not int
            or pg_seq <= 0
            or public_fields(kind, data) != data
        ):
            raise ValueError("Invalid worker control event")
        if set(payload) - {"v", "type", "data", "step_id", "pg_seq"}:
            raise ValueError("Unexpected worker event field")
        return cls(kind, data, step_id, pg_seq)
