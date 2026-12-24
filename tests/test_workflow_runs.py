from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from agent_kernel.contracts import Task, TaskResult
from agent_kernel.graph import WorkflowTask
from agent_kernel.outcomes import (
    BlockedOutcome,
    FailedOutcome,
    SucceededOutcome,
)
from agent_kernel.workflow import WorkflowDefinition
from agent_kernel.workflow_run import execution_id
from agent_kernel.workflow_run_store import (
    DuplicateRunError,
    RunAlreadyCompletedError,
    SQLiteWorkflowRunStore,
)
from agent_kernel.workflow_store import SQLiteWorkflowStore


def make_store(tmp_path):
    path = tmp_path / "kernel.db"

    definition = WorkflowDefinition(
        workflow_id="experiment",
        nodes=(
            WorkflowTask(
                task=Task(
                    task_id="A",
                    agent_id="echo",
                    payload="input",
                )
            ),
            WorkflowTask(
                task=Task(
                    task_id="B",
                    agent_id="echo",
                    payload="validate",
                ),
                depends_on=("A",),
            ),
        ),
    )

    SQLiteWorkflowStore(path).create(definition)

    return SQLiteWorkflowRunStore(path)


def success(run_id, task_id, output="ok"):
    physical_id = execution_id(run_id, task_id)

    return SucceededOutcome(
        task_id=physical_id,
        result=TaskResult(
            task_id=physical_id,
            agent_id="echo",
            output=output,
        ),
    )


def test_execution_identity_is_unambiguous():
    assert execution_id("r1", "A") == execution_id("r1", "A")
    assert execution_id("r1", "A") != execution_id("r2", "A")
    assert execution_id("a:b", "c") != execution_id("a", "b:c")


def test_create_and_reopen_run(tmp_path):
    store = make_store(tmp_path)
    original = store.create("r1", "experiment")

    reopened = SQLiteWorkflowRunStore(tmp_path / "kernel.db")

    assert reopened.get("r1") == original
    assert original.is_completed is False
    assert original.outcomes is None
    assert original.started_at.utcoffset() is not None


def test_unknown_workflow_is_rejected(tmp_path):
    store = make_store(tmp_path)

    with pytest.raises(KeyError):
        store.create("r1", "missing")

    with pytest.raises(KeyError):
        store.get("r1")


def test_duplicate_run_is_rejected(tmp_path):
    store = make_store(tmp_path)

    original = store.create("r1", "experiment")

    reopened = SQLiteWorkflowRunStore(tmp_path / "kernel.db")

    with pytest.raises(DuplicateRunError):
        reopened.create("r1", "experiment")

    assert reopened.get("r1") == original


def test_successful_results_survive_reopening(tmp_path):
    store = make_store(tmp_path)

    store.create("r1", "experiment")
    store.create("r2", "experiment")

    completed = store.complete(
        "r1",
        [
            success("r1", "B", "validated"),
            success("r1", "A", "0.004"),
        ],
    )

    store.complete(
        "r2",
        [
            success("r2", "A", "0.0038"),
            success("r2", "B", "validated"),
        ],
    )

    reopened = SQLiteWorkflowRunStore(tmp_path / "kernel.db")

    restored = reopened.get("r1")

    assert restored == completed
    assert restored.is_completed

    first = restored.outcome_for("A")
    second = reopened.get("r2").outcome_for("A")

    assert isinstance(first, SucceededOutcome)
    assert isinstance(second, SucceededOutcome)

    assert first.result.output == "0.004"
    assert second.result.output == "0.0038"
    assert first.task_id != second.task_id


def test_failed_and_blocked_outcomes_persist(tmp_path):
    store = make_store(tmp_path)
    store.create("r1", "experiment")

    a = execution_id("r1", "A")
    b = execution_id("r1", "B")

    outcomes = [
        FailedOutcome(
            task_id=a,
            error_type="RuntimeError",
            error_message="solver diverged",
        ),
        BlockedOutcome(
            task_id=b,
            blocked_by=(a,),
        ),
    ]

    store.complete("r1", outcomes)

    reopened = SQLiteWorkflowRunStore(tmp_path / "kernel.db")
    restored = reopened.get("r1")

    assert restored.outcomes == tuple(outcomes)
    assert restored.is_completed


@pytest.mark.parametrize(
    "case",
    ["missing", "duplicate", "extra"],
)
def test_outcomes_must_account_for_every_task(tmp_path, case):
    store = make_store(tmp_path)
    original = store.create("r1", "experiment")

    a = success("r1", "A")
    b = success("r1", "B")

    if case == "missing":
        outcomes = [a]
    elif case == "duplicate":
        outcomes = [a, a]
    else:
        outcomes = [a, b, success("r1", "C")]

    with pytest.raises(ValueError, match="exactly once"):
        store.complete("r1", outcomes)

    assert store.get("r1") == original


def test_unsuccessful_prerequisite_requires_blocking(tmp_path):
    store = make_store(tmp_path)
    original = store.create("r1", "experiment")

    failed = FailedOutcome(
        task_id=execution_id("r1", "A"),
        error_type="RuntimeError",
        error_message="solver failed",
    )

    with pytest.raises(ValueError, match="blocked"):
        store.complete(
            "r1",
            [failed, success("r1", "B")],
        )

    assert store.get("r1") == original


def test_completed_run_cannot_be_overwritten(tmp_path):
    store = make_store(tmp_path)
    store.create("r1", "experiment")

    outcomes = [
        success("r1", "A"),
        success("r1", "B"),
    ]

    original = store.complete("r1", outcomes)

    with pytest.raises(RunAlreadyCompletedError):
        store.complete("r1", outcomes)

    assert store.get("r1") == original


def test_empty_workflow_can_complete(tmp_path):
    path = tmp_path / "kernel.db"

    SQLiteWorkflowStore(path).create(WorkflowDefinition(workflow_id="empty"))

    store = SQLiteWorkflowRunStore(path)
    store.create("r1", "empty")

    completed = store.complete("r1", [])

    assert completed.is_completed
    assert completed.outcomes == ()


def test_competing_run_completions(tmp_path):
    first = make_store(tmp_path)
    second = SQLiteWorkflowRunStore(tmp_path / "kernel.db")

    first.create("r1", "experiment")

    barrier = Barrier(2)

    def attempt(store, output):
        barrier.wait(timeout=5)

        try:
            store.complete(
                "r1",
                [
                    success("r1", "A", output),
                    success("r1", "B"),
                ],
            )
        except RunAlreadyCompletedError:
            return "rejected"

        return "accepted"

    with ThreadPoolExecutor(max_workers=2) as executor:
        a = executor.submit(attempt, first, "result-a")
        b = executor.submit(attempt, second, "result-b")

        results = [a.result(timeout=10), b.result(timeout=10)]

    assert sorted(results) == ["accepted", "rejected"]

    assert first.get("r1").is_completed


def test_result_identity_must_match_execution(tmp_path):
    store = make_store(tmp_path)
    original = store.create("r1", "experiment")

    invalid = SucceededOutcome(
        task_id=execution_id("r1", "A"),
        result=TaskResult(
            task_id="wrong-id",
            agent_id="echo",
            output="ok",
        ),
    )

    with pytest.raises(ValueError, match="result identity"):
        store.complete(
            "r1",
            [invalid, success("r1", "B")],
        )

    assert store.get("r1") == original
