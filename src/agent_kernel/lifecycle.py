from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import Enum


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


_ALLOWED_TRANSITIONS = {
    TaskStatus.PENDING: frozenset({TaskStatus.RUNNING}),
    TaskStatus.RUNNING: frozenset(
        {
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.SUCCEEDED: frozenset(),
    TaskStatus.FAILED: frozenset(),
    TaskStatus.CANCELLED: frozenset(),
}


class InvalidTransitionError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    status: TaskStatus
    timestamp: datetime
    error: str | None = None


@dataclass(frozen=True, slots=True)
class ExecutionRecord:
    task_id: str
    agent_id: str
    history: tuple[ExecutionEvent, ...]

    @classmethod
    def create(cls, task_id: str, agent_id: str) -> "ExecutionRecord":
        return cls(
            task_id=task_id,
            agent_id=agent_id,
            history=(
                ExecutionEvent(
                    status=TaskStatus.PENDING,
                    timestamp=datetime.now(UTC),
                ),
            ),
        )

    @property
    def status(self) -> TaskStatus:
        return self.history[-1].status

    def transition(
        self,
        status: TaskStatus,
        *,
        error: str | None = None,
    ) -> "ExecutionRecord":
        if status not in _ALLOWED_TRANSITIONS[self.status]:
            raise InvalidTransitionError(f"{self.status.value} -> {status.value}")

        event = ExecutionEvent(
            status=status,
            timestamp=datetime.now(UTC),
            error=error,
        )

        return replace(
            self,
            history=(*self.history, event),
        )
