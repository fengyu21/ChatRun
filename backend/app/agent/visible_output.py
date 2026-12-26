from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from app.streaming.run_publisher import RunPublisher


@dataclass(frozen=True)
class VisiblePrefix:
    step_id: str
    attempt: int
    text: str


@dataclass
class VisibleOutput:
    # Only the current attempt needs buffering; completed model Steps are in PostgreSQL.
    step_id: str | None = None
    attempt: int = 0
    parts: list[str] = field(default_factory=list)
    marked: bool = False
    publisher: "RunPublisher | None" = None

    def start_attempt(self, step_id, attempt):
        self.step_id, self.attempt = step_id, attempt
        self.parts.clear()
        self.marked = False

    def discard_attempt(self):
        self.step_id = None
        self.parts.clear()

    def snapshot(self):
        if self.step_id is not None and self.parts:
            return VisiblePrefix(self.step_id, self.attempt, "".join(self.parts))
        return None
