import asyncio
from collections import deque
from collections.abc import Sequence

from agent_kernel.contracts import TaskResult
from agent_kernel.engine import DuplicateTaskError, Orchestrator
from agent_kernel.graph import WorkflowTask, topological_order
from agent_kernel.outcomes import (
    BlockedOutcome,
    FailedOutcome,
    SucceededOutcome,
    WorkflowOutcome,
)


async def execute_workflow(
    engine: Orchestrator,
    nodes: Sequence[WorkflowTask],
    *,
    max_concurrency: int = 4,
) -> dict[str, TaskResult]:
    outcomes = await _schedule(
        engine,
        nodes,
        max_concurrency=max_concurrency,
        fail_fast=True,
    )

    results: dict[str, TaskResult] = {}

    for task_id, outcome in outcomes.items():
        if not isinstance(outcome, SucceededOutcome):
            raise RuntimeError("Unexpected fail-fast outcome")

        results[task_id] = outcome.result

    return results


async def execute_workflow_outcomes(
    engine: Orchestrator,
    nodes: Sequence[WorkflowTask],
    *,
    max_concurrency: int = 4,
) -> dict[str, WorkflowOutcome]:
    return await _schedule(
        engine,
        nodes,
        max_concurrency=max_concurrency,
        fail_fast=False,
    )


async def _schedule(
    engine: Orchestrator,
    nodes: Sequence[WorkflowTask],
    *,
    max_concurrency: int,
    fail_fast: bool,
) -> dict[str, WorkflowOutcome]:
    if (
        isinstance(max_concurrency, bool)
        or not isinstance(max_concurrency, int)
        or max_concurrency < 1
    ):
        raise ValueError("max_concurrency must be a positive integer")

    submitted = tuple(nodes)
    order = topological_order(submitted)

    by_id = {node.task.task_id: node for node in submitted}

    # Reject previously accepted task identifiers.
    for task_id in order:
        try:
            engine.get_execution(task_id)
        except KeyError:
            continue

        raise DuplicateTaskError(task_id)

    remaining = {task_id: len(by_id[task_id].depends_on) for task_id in order}

    successors: dict[str, list[str]] = {task_id: [] for task_id in order}

    for node in submitted:
        for dependency in node.depends_on:
            successors[dependency].append(node.task.task_id)

    ready = deque(task_id for task_id in order if remaining[task_id] == 0)

    running: dict[asyncio.Task[TaskResult], str] = {}
    outcomes: dict[str, WorkflowOutcome] = {}

    def settle(
        task_id: str,
        outcome: WorkflowOutcome,
    ) -> None:
        pending: deque[tuple[str, WorkflowOutcome]] = deque([(task_id, outcome)])

        while pending:
            current_id, current_outcome = pending.popleft()

            outcomes[current_id] = current_outcome

            for successor in successors[current_id]:
                remaining[successor] -= 1

                if remaining[successor] != 0:
                    continue

                blocked_by = tuple(
                    dependency
                    for dependency in by_id[successor].depends_on
                    if outcomes[dependency].status != "succeeded"
                )

                if blocked_by:
                    pending.append(
                        (
                            successor,
                            BlockedOutcome(
                                task_id=successor,
                                blocked_by=blocked_by,
                            ),
                        )
                    )
                else:
                    ready.append(successor)

    try:
        while ready or running:
            # Dispatch eligible tasks within available capacity.
            while ready and len(running) < max_concurrency:
                task_id = ready.popleft()

                worker = asyncio.create_task(
                    engine.execute(by_id[task_id].task),
                    name=f"workflow:{task_id}",
                )

                running[worker] = task_id

            if not running:
                break

            done, _ = await asyncio.wait(
                running,
                return_when=asyncio.FIRST_COMPLETED,
            )

            for worker in done:
                task_id = running.pop(worker)

                try:
                    result = worker.result()

                except Exception as exc:
                    if fail_fast:
                        raise

                    settle(
                        task_id,
                        FailedOutcome(
                            task_id=task_id,
                            error_type=type(exc).__name__,
                            error_message=str(exc),
                        ),
                    )

                else:
                    settle(
                        task_id,
                        SucceededOutcome(
                            task_id=task_id,
                            result=result,
                        ),
                    )

    finally:
        for worker in running:
            if not worker.done():
                worker.cancel()

        if running:
            await asyncio.gather(
                *running,
                return_exceptions=True,
            )

    if len(outcomes) != len(order):
        raise RuntimeError("Workflow ended with unresolved tasks")

    return {task_id: outcomes[task_id] for task_id in order}
