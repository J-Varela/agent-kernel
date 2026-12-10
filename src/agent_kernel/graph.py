from collections import deque
from collections.abc import Sequence
from typing import ClassVar

from pydantic import BaseModel, ConfigDict

from agent_kernel.contracts import Task


class WorkflowValidationError(ValueError):
    pass


class CycleDetectedError(WorkflowValidationError):
    pass


class WorkflowTask(BaseModel):
    model_config: ClassVar[ConfigDict] = {
        "frozen": True,
        "strict": True,
        "extra": "forbid",
    }

    task: Task
    depends_on: tuple[str, ...] = ()


def topological_order(
    nodes: Sequence[WorkflowTask],
) -> tuple[str, ...]:
    submitted = tuple(nodes)

    task_ids: set[str] = set()
    in_degree: dict[str, int] = {}
    successors: dict[str, list[str]] = {}

    # Phase 1: Register every vertex.
    for node in submitted:
        task_id = node.task.task_id

        if task_id in task_ids:
            raise WorkflowValidationError(f"Duplicate task ID: {task_id}")

        task_ids.add(task_id)
        in_degree[task_id] = 0
        successors[task_id] = []

    # Phase 2: Validate and construct directed edges.
    for node in submitted:
        task_id = node.task.task_id
        seen_dependencies: set[str] = set()

        for dependency in node.depends_on:
            if dependency == task_id:
                raise CycleDetectedError(f"Self dependency: {task_id}")

            if dependency not in task_ids:
                raise WorkflowValidationError(
                    f"Unknown dependency: {dependency} for task {task_id}"
                )

            if dependency in seen_dependencies:
                raise WorkflowValidationError(
                    f"Duplicate dependency: {dependency} for task {task_id}"
                )

            seen_dependencies.add(dependency)

            successors[dependency].append(task_id)
            in_degree[task_id] += 1

    # Phase 3: Initialize the ready queue.
    ready = deque(task_id for task_id, degree in in_degree.items() if degree == 0)

    ordered: list[str] = []

    # Phase 4: Process vertices using Kahn's algorithm.
    while ready:
        task_id = ready.popleft()
        ordered.append(task_id)

        for successor in successors[task_id]:
            in_degree[successor] -= 1

            if in_degree[successor] == 0:
                ready.append(successor)

    # Phase 5: Detect unresolved cycles.
    if len(ordered) != len(submitted):
        unresolved = [task_id for task_id, degree in in_degree.items() if degree > 0]

        raise CycleDetectedError(f"Cycle detected; unresolved tasks: {unresolved}")

    return tuple(ordered)
