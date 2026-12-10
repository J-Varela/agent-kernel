import pytest

from agent_kernel.contracts import Task
from agent_kernel.graph import (
    CycleDetectedError,
    WorkflowTask,
    WorkflowValidationError,
    topological_order,
)


def node(
    task_id: str,
    dependencies: tuple[str, ...] = (),
) -> WorkflowTask:
    return WorkflowTask(
        task=Task(
            task_id=task_id,
            agent_id="echo",
            payload=task_id,
        ),
        depends_on=dependencies,
    )


def test_empty_graph():
    assert topological_order([]) == ()


def test_linear_dependency_chain():
    nodes = [
        node("C", ("B",)),
        node("B", ("A",)),
        node("A"),
    ]

    assert topological_order(nodes) == ("A", "B", "C")


def test_diamond_dependency_graph():
    nodes = [
        node("A"),
        node("B", ("A",)),
        node("C", ("A",)),
        node("D", ("B", "C")),
    ]

    assert topological_order(nodes) == ("A", "B", "C", "D")


def test_independent_tasks_preserve_input_order():
    nodes = [
        node("C"),
        node("A"),
        node("B"),
    ]

    assert topological_order(nodes) == ("C", "A", "B")


def test_duplicate_task_ids_are_rejected():
    nodes = [
        node("A"),
        node("A"),
    ]

    with pytest.raises(
        WorkflowValidationError,
        match="Duplicate task ID",
    ):
        topological_order(nodes)


def test_missing_dependency_is_rejected():
    nodes = [
        node("A", ("missing",)),
    ]

    with pytest.raises(
        WorkflowValidationError,
        match="Unknown dependency",
    ):
        topological_order(nodes)


def test_self_dependency_is_rejected():
    nodes = [
        node("A", ("A",)),
    ]

    with pytest.raises(CycleDetectedError):
        topological_order(nodes)


def test_duplicate_dependency_is_rejected():
    nodes = [
        node("A"),
        node("B", ("A", "A")),
    ]

    with pytest.raises(
        WorkflowValidationError,
        match="Duplicate dependency",
    ):
        topological_order(nodes)


def test_cycle_is_detected():
    nodes = [
        node("A", ("C",)),
        node("B", ("A",)),
        node("C", ("B",)),
    ]

    with pytest.raises(CycleDetectedError):
        topological_order(nodes)


def test_cycle_in_disconnected_component():
    nodes = [
        node("A"),
        node("B", ("A",)),
        node("C", ("D",)),
        node("D", ("C",)),
    ]

    with pytest.raises(CycleDetectedError):
        topological_order(nodes)
