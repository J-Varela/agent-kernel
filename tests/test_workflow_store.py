import sqlite3
from contextlib import closing

import pytest
from pydantic import ValidationError

from agent_kernel.contracts import Task
from agent_kernel.graph import WorkflowTask
from agent_kernel.lifecycle import TaskStatus
from agent_kernel.sqlite_store import SQLiteExecutionStore
from agent_kernel.workflow import WorkflowDefinition
from agent_kernel.workflow_store import (
    DuplicateWorkflowError,
    SQLiteWorkflowStore,
)


def node(
    task_id: str,
    dependencies: tuple[str, ...] = (),
) -> WorkflowTask:
    return WorkflowTask(
        task=Task(
            task_id=task_id,
            agent_id="echo",
            payload=f"payload-{task_id}",
        ),
        depends_on=dependencies,
    )


def test_workflow_round_trip(tmp_path):
    path = tmp_path / "kernel.db"

    definition = WorkflowDefinition(
        workflow_id="experiment-001",
        nodes=(
            node("D", ("C", "B")),
            node("B", ("A",)),
            node("C", ("A",)),
            node("A"),
        ),
    )

    store = SQLiteWorkflowStore(path)

    assert store.create(definition) == definition

    reopened = SQLiteWorkflowStore(path)
    restored = reopened.get("experiment-001")

    assert restored == definition
    assert restored.nodes[0].depends_on == ("C", "B")
    assert restored.nodes[0].task.payload == "payload-D"


def test_empty_workflow(tmp_path):
    store = SQLiteWorkflowStore(tmp_path / "kernel.db")

    definition = WorkflowDefinition(workflow_id="empty")

    store.create(definition)

    assert store.get("empty").nodes == ()


@pytest.mark.parametrize(
    ("nodes", "message"),
    [
        (
            (node("A", ("B",)), node("B", ("A",))),
            "Cycle detected",
        ),
        (
            (node("A", ("missing",)),),
            "Unknown dependency",
        ),
        (
            (node("A"), node("A")),
            "Duplicate task ID",
        ),
    ],
)
def test_invalid_workflow_is_rejected(nodes, message):
    with pytest.raises(ValidationError, match=message):
        WorkflowDefinition(
            workflow_id="invalid",
            nodes=nodes,
        )


def test_unknown_workflow(tmp_path):
    store = SQLiteWorkflowStore(tmp_path / "kernel.db")

    with pytest.raises(KeyError):
        store.get("missing")


def test_duplicate_workflow_is_rejected(tmp_path):
    path = tmp_path / "kernel.db"

    first = SQLiteWorkflowStore(path)
    second = SQLiteWorkflowStore(path)

    original = WorkflowDefinition(
        workflow_id="experiment-001",
        nodes=(node("A"),),
    )

    replacement = WorkflowDefinition(
        workflow_id="experiment-001",
        nodes=(node("B"),),
    )

    first.create(original)

    with pytest.raises(DuplicateWorkflowError):
        second.create(replacement)

    assert second.get(original.workflow_id) == original


def test_task_ids_are_local_to_workflow_definitions(tmp_path):
    store = SQLiteWorkflowStore(tmp_path / "kernel.db")

    first = WorkflowDefinition(
        workflow_id="workflow-001",
        nodes=(node("A"),),
    )

    second = WorkflowDefinition(
        workflow_id="workflow-002",
        nodes=(node("A"),),
    )

    store.create(first)
    store.create(second)

    assert store.get("workflow-001") == first
    assert store.get("workflow-002") == second


def test_unsupported_format_version_is_rejected(tmp_path):
    path = tmp_path / "kernel.db"
    store = SQLiteWorkflowStore(path)

    store.create(WorkflowDefinition(workflow_id="w1"))

    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute(
            """
            UPDATE workflow_definitions
            SET format_version = 999
            WHERE workflow_id = ?
            """,
            ("w1",),
        )

    with pytest.raises(RuntimeError, match="format version"):
        store.get("w1")


def test_mismatched_workflow_identity_is_rejected(tmp_path):
    path = tmp_path / "kernel.db"
    store = SQLiteWorkflowStore(path)

    store.create(WorkflowDefinition(workflow_id="w1"))

    wrong = WorkflowDefinition(workflow_id="w2")

    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute(
            """
            UPDATE workflow_definitions
            SET definition_json = ?
            WHERE workflow_id = ?
            """,
            (wrong.model_dump_json(), "w1"),
        )

    with pytest.raises(RuntimeError, match="identity"):
        store.get("w1")


def test_creation_revalidates_definition(tmp_path):
    store = SQLiteWorkflowStore(tmp_path / "kernel.db")

    valid = WorkflowDefinition(
        workflow_id="w1",
        nodes=(node("A"),),
    )

    # model_copy updates can bypass Pydantic validation.
    invalid = valid.model_copy(update={"nodes": (node("A", ("missing",)),)})

    with pytest.raises(ValidationError):
        store.create(invalid)

    with pytest.raises(KeyError):
        store.get("w1")


def test_execution_and_workflow_stores_coexist(tmp_path):
    path = tmp_path / "kernel.db"

    executions = SQLiteExecutionStore(path)
    workflows = SQLiteWorkflowStore(path)

    definition = WorkflowDefinition(
        workflow_id="w1",
        nodes=(node("A"),),
    )

    workflows.create(definition)

    executions.create("A", "echo")
    executions.transition("A", TaskStatus.RUNNING)
    executions.transition("A", TaskStatus.SUCCEEDED)

    assert workflows.get("w1") == definition
    assert executions.get("A").status == TaskStatus.SUCCEEDED
