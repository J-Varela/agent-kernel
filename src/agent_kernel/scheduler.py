import asyncio
from collections import deque
from collections.abc import Sequence

from agent_kernel.contracts import TaskResult
from agent_kernel.engine import DuplicateTaskError, Orchestrator
from agent_kernel.graph import WorkflowTask, topological_order


async def execute_workflow(
    engine: Orchestrator,
    nodes: Sequence[WorkflowTask],
    *,
    max_concurrency: int = 4,
) -> dict[str, TaskResult]:
    if (
        isinstance(max_concurrency, bool)
        or not isinstance(max_concurrency, int)
        or max_concurrency < 1
    ):
        raise ValueError("max_concurrency must be a positive integer")

    submitted = tuple(nodes)

    # Phase 1: Validate the entire workflow.
    order = topological_order(submitted)

    by_id = {node.task.task_id: node for node in submitted}

    # Reject previously accepted task IDs before dispatch.
    for task_id in order:
        try:
            engine.get_execution(task_id)
        except KeyError:
            continue

        raise DuplicateTaskError(task_id)

    # Phase 2: Construct scheduling state.
    remaining = {task_id: len(by_id[task_id].depends_on) for task_id in order}

    successors: dict[str, list[str]] = {task_id: [] for task_id in order}

    for node in submitted:
        for dependency in node.depends_on:
            successors[dependency].append(node.task.task_id)

    ready = deque(task_id for task_id in order if remaining[task_id] == 0)

    running: dict[asyncio.Task[TaskResult], str] = {}
    results: dict[str, TaskResult] = {}

    try:
        # Phase 3: Event-driven scheduling loop.
        while ready or running:
            # Dispatch tasks while execution slots are available.
            while ready and len(running) < max_concurrency:
                task_id = ready.popleft()

                worker = asyncio.create_task(
                    engine.execute(by_id[task_id].task),
                    name=f"workflow:{task_id}",
                )

                running[worker] = task_id

            if not running:
                break

            # Wait for at least one execution to finish.
            done, _ = await asyncio.wait(
                running,
                return_when=asyncio.FIRST_COMPLETED,
            )

            # Phase 4: Process completion events.
            for worker in done:
                task_id = running.pop(worker)

                result = worker.result()
                results[task_id] = result

                for successor in successors[task_id]:
                    remaining[successor] -= 1

                    if remaining[successor] == 0:
                        ready.append(successor)

    finally:
        # Phase 5: Clean up unfinished executions.
        for worker in running:
            if not worker.done():
                worker.cancel()

        if running:
            await asyncio.gather(
                *running,
                return_exceptions=True,
            )

    if len(results) != len(order):
        raise RuntimeError("Workflow ended with unresolved tasks")

    # Return results in deterministic topological order.
    return {task_id: results[task_id] for task_id in order}
