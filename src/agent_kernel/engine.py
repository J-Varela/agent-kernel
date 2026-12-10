import asyncio
from collections.abc import Mapping, Sequence

from agent_kernel.agents import Agent
from agent_kernel.contracts import Task, TaskResult
from agent_kernel.lifecycle import ExecutionRecord, TaskStatus


class UnknownAgentError(LookupError):
    pass


class DuplicateTaskError(ValueError):
    pass


class Orchestrator:
    def __init__(self, agents: Mapping[str, Agent]) -> None:
        self._agents = dict(agents)
        self._executions: dict[str, ExecutionRecord] = {}

    def get_execution(self, task_id: str) -> ExecutionRecord:
        return self._executions[task_id]

    def _transition(
        self,
        task_id: str,
        status: TaskStatus,
        *,
        error: str | None = None,
    ) -> None:
        record = self._executions[task_id]

        self._executions[task_id] = record.transition(
            status,
            error=error,
        )

    async def execute(self, task: Task) -> TaskResult:
        if task.task_id in self._executions:
            raise DuplicateTaskError(task.task_id)

        try:
            agent = self._agents[task.agent_id]
        except KeyError as exc:
            raise UnknownAgentError(task.agent_id) from exc

        self._executions[task.task_id] = ExecutionRecord.create(
            task.task_id,
            task.agent_id,
        )

        self._transition(task.task_id, TaskStatus.RUNNING)

        try:
            output = await agent.run(task)

            result = TaskResult(
                task_id=task.task_id,
                agent_id=task.agent_id,
                output=output,
            )

        except asyncio.CancelledError:
            self._transition(task.task_id, TaskStatus.CANCELLED)
            raise

        except Exception as exc:
            self._transition(
                task.task_id,
                TaskStatus.FAILED,
                error=f"{type(exc).__name__}: {exc}",
            )
            raise

        self._transition(task.task_id, TaskStatus.SUCCEEDED)

        return result

    async def execute_batch(
        self,
        tasks: Sequence[Task],
        *,
        max_concurrency: int = 4,
    ) -> list[TaskResult | Exception]:
        if (
            isinstance(max_concurrency, bool)
            or not isinstance(max_concurrency, int)
            or max_concurrency < 1
        ):
            raise ValueError("max_concurrency must be a positive integer")

        submitted = tuple(tasks)
        seen: set[str] = set()

        for task in submitted:
            if task.task_id in seen:
                raise DuplicateTaskError(task.task_id)

            seen.add(task.task_id)

        semaphore = asyncio.Semaphore(max_concurrency)

        async def run_one(task: Task) -> TaskResult | Exception:
            async with semaphore:
                try:
                    return await self.execute(task)
                except Exception as exc:
                    return exc

        workers = [asyncio.create_task(run_one(task)) for task in submitted]

        try:
            return await asyncio.gather(*workers)

        except BaseException:
            for worker in workers:
                if not worker.done():
                    worker.cancel()

            await asyncio.gather(*workers, return_exceptions=True)
            raise
