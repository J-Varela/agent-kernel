import asyncio
import sqlite3
from contextlib import closing

import pytest

from agent_kernel.contracts import Task
from agent_kernel.engine import DuplicateTaskError
from agent_kernel.graph import WorkflowTask
from agent_kernel.lifecycle import TaskStatus
from agent_kernel.outcomes import (
    BlockedOutcome,
    FailedOutcome,
    SucceededOutcome,
)
from agent_kernel.sqlite_store import SQLiteExecutionStore
from agent_kernel.workflow import WorkflowDefinition
from agent_kernel.workflow_run import execution_id
from agent_kernel.workflow_run_store import (
    DuplicateRunError,
    SQLiteWorkflowRunStore,
)
from agent_kernel.workflow_runner import (
    WorkflowRunner,
    materialize_run_tasks,
)
from agent_kernel.workflow_store import SQLiteWorkflowStore


class EchoAgent:
    async def run(self, task: Task) -> str:
        return task.payload


class CountingAgent:
    def __init__(self) -> None:
        self.calls = 0

    async def run(self, task: Task) -> str:
        self.calls += 1
        return f"{task.payload}:{self.calls}"


class SelectiveFailureAgent:
    async def run(self, task: Task) -> str:
        if task.payload == "fail":
            raise RuntimeError("solver diverged")

        return task.payload


def node(
    task_id: str,
    dependencies: tuple[str, ...] = (),
    *,
    agent_id: str = "echo",
    payload: str = "ok",
) -> WorkflowTask:
    return WorkflowTask(
        task=Task(
            task_id=task_id,
            agent_id=agent_id,
            payload=payload,
        ),
        depends_on=dependencies,
    )


def register(path, nodes):
    definition = WorkflowDefinition(
        workflow_id="experiment",
        nodes=tuple(nodes),
    )

    SQLiteWorkflowStore(path).create(definition)

    return definition


def test_materialization_preserves_graph():
    definition = WorkflowDefinition(
        workflow_id="experiment",
        nodes=(
            node("A"),
            node("B", ("A",)),
            node("C", ("B", "A")),
        ),
    )

    physical = materialize_run_tasks(definition, "r1")

    assert physical[0].task.task_id == execution_id("r1", "A")

    assert physical[2].depends_on == (
        execution_id("r1", "B"),
        execution_id("r1", "A"),
    )

    assert physical[2].task.payload == "ok"
    assert definition.nodes[0].task.task_id == "A"
    assert definition.nodes[2].depends_on == ("B", "A")


def test_workflow_can_execute_multiple_times(tmp_path):
    path = tmp_path / "kernel.db"

    register(path, [node("A"), node("B", ("A",))])

    agent = CountingAgent()
    runner = WorkflowRunner(path, {"echo": agent})

    first = asyncio.run(runner.execute("experiment", "r1", max_concurrency=1))

    second = asyncio.run(runner.execute("experiment", "r2", max_concurrency=1))

    assert first.is_completed
    assert second.is_completed
    assert agent.calls == 4

    first_result = first.outcome_for("A")
    second_result = second.outcome_for("A")

    assert isinstance(first_result, SucceededOutcome)
    assert isinstance(second_result, SucceededOutcome)

    assert first_result.result.output == "ok:1"
    assert second_result.result.output == "ok:3"

    assert first_result.task_id != second_result.task_id

    runs = SQLiteWorkflowRunStore(path)
    executions = SQLiteExecutionStore(path)

    assert runs.get("r1") == first
    assert runs.get("r2") == second

    for run_id in ("r1", "r2"):
        for task_id in ("A", "B"):
            record = executions.get(execution_id(run_id, task_id))

            assert record.status == TaskStatus.SUCCEEDED


def test_failed_and_independent_branches_persist(tmp_path):
    path = tmp_path / "kernel.db"

    register(
        path,
        [
            node("A", payload="fail"),
            node("B", ("A",)),
            node("C"),
        ],
    )

    runner = WorkflowRunner(
        path,
        {"echo": SelectiveFailureAgent()},
    )

    run = asyncio.run(runner.execute("experiment", "r1"))

    assert run.is_completed
    assert isinstance(run.outcome_for("A"), FailedOutcome)
    assert isinstance(run.outcome_for("B"), BlockedOutcome)
    assert isinstance(run.outcome_for("C"), SucceededOutcome)

    assert SQLiteWorkflowRunStore(path).get("r1") == run

    executions = SQLiteExecutionStore(path)

    assert executions.get(execution_id("r1", "A")).status == TaskStatus.FAILED

    with pytest.raises(KeyError):
        executions.get(execution_id("r1", "B"))


def test_unknown_agent_failure_is_persisted(tmp_path):
    path = tmp_path / "kernel.db"

    register(
        path,
        [
            node("A", agent_id="missing"),
            node("B", ("A",)),
        ],
    )

    runner = WorkflowRunner(path, {})

    run = asyncio.run(runner.execute("experiment", "r1"))

    failed = run.outcome_for("A")

    assert isinstance(failed, FailedOutcome)
    assert failed.error_type == "UnknownAgentError"
    assert isinstance(run.outcome_for("B"), BlockedOutcome)
    assert run.is_completed


def test_duplicate_run_does_not_dispatch_again(tmp_path):
    path = tmp_path / "kernel.db"

    register(path, [node("A")])

    agent = CountingAgent()
    runner = WorkflowRunner(path, {"echo": agent})

    original = asyncio.run(runner.execute("experiment", "r1"))

    with pytest.raises(DuplicateRunError):
        asyncio.run(runner.execute("experiment", "r1"))

    assert agent.calls == 1
    assert SQLiteWorkflowRunStore(path).get("r1") == original


@pytest.mark.parametrize("limit", [0, -1, True])
def test_invalid_concurrency_does_not_reserve_run(tmp_path, limit):
    path = tmp_path / "kernel.db"

    register(path, [node("A")])

    runner = WorkflowRunner(path, {"echo": EchoAgent()})

    with pytest.raises(ValueError):
        asyncio.run(
            runner.execute(
                "experiment",
                "r1",
                max_concurrency=limit,
            )
        )

    with pytest.raises(KeyError):
        SQLiteWorkflowRunStore(path).get("r1")


def test_unknown_workflow_does_not_reserve_run(tmp_path):
    path = tmp_path / "kernel.db"

    runner = WorkflowRunner(path, {})

    with pytest.raises(KeyError):
        asyncio.run(runner.execute("missing", "r1"))

    with pytest.raises(KeyError):
        SQLiteWorkflowRunStore(path).get("r1")


def test_empty_workflow_completes(tmp_path):
    path = tmp_path / "kernel.db"

    register(path, [])

    runner = WorkflowRunner(path, {})

    run = asyncio.run(runner.execute("experiment", "r1"))

    assert run.is_completed
    assert run.outcomes == ()


def test_cancellation_leaves_run_incomplete(tmp_path):
    async def scenario():
        path = tmp_path / "kernel.db"
        started = asyncio.Event()

        class WaitingAgent:
            async def run(self, task: Task) -> str:
                started.set()
                await asyncio.Event().wait()
                return task.payload

        register(path, [node("A"), node("B", ("A",))])

        runner = WorkflowRunner(
            path,
            {"echo": WaitingAgent()},
        )

        execution = asyncio.create_task(runner.execute("experiment", "r1"))

        await asyncio.wait_for(started.wait(), timeout=2)
        execution.cancel()

        with pytest.raises(asyncio.CancelledError):
            await execution

        run = SQLiteWorkflowRunStore(path).get("r1")

        assert not run.is_completed
        assert run.outcomes is None

        store = SQLiteExecutionStore(path)

        assert store.get(execution_id("r1", "A")).status == TaskStatus.CANCELLED

        with pytest.raises(KeyError):
            store.get(execution_id("r1", "B"))

    asyncio.run(scenario())


def test_execution_storage_failure_prevents_completion(tmp_path):
    path = tmp_path / "kernel.db"

    register(path, [node("A")])

    runner = WorkflowRunner(path, {"echo": EchoAgent()})

    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute(
            """
            CREATE TRIGGER reject_success
            BEFORE INSERT ON execution_events
            WHEN NEW.status = 'succeeded'
            BEGIN
                SELECT RAISE(ABORT, 'storage failure');
            END;
            """
        )

    with pytest.raises(
        RuntimeError,
        match="Execution history mismatch",
    ):
        asyncio.run(runner.execute("experiment", "r1"))

    run = SQLiteWorkflowRunStore(path).get("r1")

    assert not run.is_completed
    assert run.outcomes is None

    assert (
        SQLiteExecutionStore(path).get(execution_id("r1", "A")).status
        == TaskStatus.RUNNING
    )


def test_runner_enforces_concurrency_limit(tmp_path):
    class ConcurrencyProbe:
        def __init__(self) -> None:
            self.active = 0
            self.peak = 0

        async def run(self, task: Task) -> str:
            self.active += 1
            self.peak = max(self.peak, self.active)

            try:
                await asyncio.sleep(0)
                return task.payload
            finally:
                self.active -= 1

    path = tmp_path / "kernel.db"

    register(path, [node(str(i)) for i in range(6)])

    agent = ConcurrencyProbe()
    runner = WorkflowRunner(path, {"echo": agent})

    run = asyncio.run(runner.execute("experiment", "r1", max_concurrency=2))

    assert run.is_completed
    assert agent.peak == 2
    assert agent.active == 0


def test_existing_physical_execution_prevents_run(tmp_path):
    path = tmp_path / "kernel.db"

    register(path, [node("A"), node("B")])

    executions = SQLiteExecutionStore(path)
    executions.create(execution_id("r1", "B"), "echo")

    agent = CountingAgent()
    runner = WorkflowRunner(path, {"echo": agent})

    with pytest.raises(DuplicateTaskError):
        asyncio.run(runner.execute("experiment", "r1"))

    assert agent.calls == 0

    run = SQLiteWorkflowRunStore(path).get("r1")

    assert not run.is_completed
