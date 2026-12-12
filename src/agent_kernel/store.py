from typing import Protocol

from agent_kernel.lifecycle import ExecutionRecord, TaskStatus


class DuplicateTaskError(ValueError):
    pass


class ExecutionStore(Protocol):
    def create(
        self,
        task_id: str,
        agent_id: str,
    ) -> ExecutionRecord: ...

    def get(self, task_id: str) -> ExecutionRecord: ...

    def transition(
        self,
        task_id: str,
        status: TaskStatus,
        *,
        error: str | None = None,
    ) -> ExecutionRecord: ...


class InMemoryExecutionStore:
    def __init__(self) -> None:
        self._records: dict[str, ExecutionRecord] = {}

    def create(
        self,
        task_id: str,
        agent_id: str,
    ) -> ExecutionRecord:
        if task_id in self._records:
            raise DuplicateTaskError(task_id)

        record = ExecutionRecord.create(task_id, agent_id)

        self._records[task_id] = record

        return record

    def get(self, task_id: str) -> ExecutionRecord:
        return self._records[task_id]

    def transition(
        self,
        task_id: str,
        status: TaskStatus,
        *,
        error: str | None = None,
    ) -> ExecutionRecord:
        current = self.get(task_id)

        updated = current.transition(
            status,
            error=error,
        )

        self._records[task_id] = updated

        return updated
