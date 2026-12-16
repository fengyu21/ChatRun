import hashlib
import json
from collections import deque

from app.contracts import ExecutionError

LOOP_VERSION = 1
LOOP_WINDOW = 30
MAX_PERIOD = 5


def fingerprint(value):
    body = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()


def call_fingerprint(registry, call):
    try:
        tool = registry.get(call.name)
    except ExecutionError:
        return None
    if tool.loop_exempt:
        return None
    try:
        value = registry.arguments(call.name, call.arguments, call.invalid_arguments)
    except ExecutionError as exc:
        raw = call.invalid_arguments
        if raw is not None:
            try:
                raw = json.loads(raw)
            except (ValueError, RecursionError):
                raw = raw.strip()
        else:
            raw = call.arguments
        return fingerprint([call.name, "invalid", exc.error.code, raw])
    return fingerprint([call.name, value.model_dump(mode="json")])


def result_fingerprint(tool, result):
    value = result.result
    if "error" in value:
        error = value["error"]
        if isinstance(error, dict) and error.get("code") and not error.get("retryable"):
            return fingerprint(["error", error["code"]])
        return None
    if tool.read_only and "warning" not in value:
        return fingerprint(
            {
                key: body
                for key, body in value.items()
                if key not in {"served_at", "timestamp", "trace_id", "request_id"}
            }
        )
    return None


class ToolLoop:
    def __init__(self, policy):
        self.policy = policy
        self.recent = deque(maxlen=policy["window"])
        self.warned = set()
        self.epoch = None
        self.close_epoch = None

    def decisions(self, epoch, inputs):
        recent = list(self.recent) if epoch == self.epoch else []
        decisions = []
        for key in inputs:
            decision = {"epoch": epoch, "input": key}
            for period in range(1, min(self.policy["max_period"], len(recent) // 2) + 1):
                first = recent[-2 * period : -period]
                last = recent[-period:]
                signature = [item[:2] for item in last]
                if (
                    key is None
                    or signature[0][0] != key
                    or any(item is None or result is None for item, result in signature)
                    or signature != [item[:2] for item in first]
                ):
                    continue
                # Canonicalize the starting position so that rotations share one warning.
                pattern = fingerprint(min(signature[i:] + signature[:i] for i in range(period)))
                action = "repeat" if epoch == self.epoch and pattern in self.warned else "warn"
                if self.policy["mode"] == "observe":
                    action = "observe"
                decision.update(
                    action=action, pattern=pattern, period=period, steps=[item[2] for item in last]
                )
                # A batch is one decision. Advance the candidate cycle without treating
                # the planned block as a committed tool result or a new warning.
                recent.append(last[0])
                break
            decisions.append(decision)
        return decisions

    def record(self, completed):
        self.close_epoch = None
        if not completed:
            return
        epoch = completed[0][1]["epoch"]
        if epoch != self.epoch:
            self.recent.clear()
            self.warned.clear()
            self.epoch = epoch
        for step_id, item in completed:
            if item.get("action") in {"warn", "repeat"}:
                self.warned.add(item["pattern"])
                continue
            result = item.get("result")
            signature = (item["input"], result)
            if result is not None and not any(entry[1] == result for entry in self.recent):
                self.warned.clear()
            self.recent.append((*signature, step_id))
        if all(item.get("action") == "repeat" for _, item in completed):
            self.close_epoch = epoch
