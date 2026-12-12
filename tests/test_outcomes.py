import asyncio
import json

import pytest

from agent_kernel.contracts import Task
from agent_kernel.engine import Orchestrator
from agent_kernel.graph import CycleDetectedError, WorkflowTask
from agent_kernel.lifecycle import TaskStatus
from agent_kernel.outcomes import (
    BlockedOutcome,
    FailedOutcome,
    SucceededOutcome,
)
from agent_kernel.scheduler import (
    execute_workflow,
    execute_workflow_outcomes,
)


class EchoAgent:
    async def run(self, task: Task) -> str:
        return task.payload


class SelectiveFailureAgent:
    async def run(self, task: Task) -> str:
        if task.payload == "fail":
            raise RuntimeError("experiment failed")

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


def test_empty_workflow_outcomes():
    engine = Orchestrator({})

    assert asyncio.run(execute_workflow_outcomes(engine, [])) == {}


def test_successful_outcomes_match_existing_interface():
    nodes = [
        node("B", ("A",)),
        node("A"),
    ]

    outcomes = asyncio.run(
        execute_workflow_outcomes(
            Orchestrator({"echo": EchoAgent()}),
            nodes,
        )
    )

    results = asyncio.run(
        execute_workflow(
            Orchestrator({"echo": EchoAgent()}),
            nodes,
        )
    )

    assert tuple(outcomes) == ("A", "B")

    assert outcomes == {
        task_id: SucceededOutcome(
            task_id=task_id,
            result=result,
        )
        for task_id, result in results.items()
    }


def test_failure_isolation_and_transitive_blocking():
    engine = Orchestrator({"echo": SelectiveFailureAgent()})

    nodes = [
        node("A", payload="fail"),
        node("B"),
        node("C", ("A",)),
        node("D", ("B",)),
        node("E", ("C", "D")),
    ]

    outcomes = asyncio.run(
        execute_workflow_outcomes(
            engine,
            nodes,
            max_concurrency=2,
        )
    )

    assert {task_id: outcome.status for task_id, outcome in outcomes.items()} == {
        "A": "failed",
        "B": "succeeded",
        "C": "blocked",
        "D": "succeeded",
        "E": "blocked",
    }

    assert outcomes["C"] == BlockedOutcome(
        task_id="C",
        blocked_by=("A",),
    )

    assert outcomes["E"] == BlockedOutcome(
        task_id="E",
        blocked_by=("C",),
    )

    assert engine.get_execution("A").status == TaskStatus.FAILED
    assert engine.get_execution("D").status == TaskStatus.SUCCEEDED

    for task_id in ("C", "E"):
        with pytest.raises(KeyError):
            engine.get_execution(task_id)


def test_multiple_failed_prerequisites():
    engine = Orchestrator({"echo": SelectiveFailureAgent()})

    nodes = [
        node("A", payload="fail"),
        node("B", payload="fail"),
        node("C", ("B", "A")),
    ]

    outcomes = asyncio.run(execute_workflow_outcomes(engine, nodes))

    assert outcomes["C"] == BlockedOutcome(
        task_id="C",
        blocked_by=("B", "A"),
    )


def test_unknown_agent_produces_failed_outcome():
    engine = Orchestrator({"echo": EchoAgent()})

    nodes = [
        node("A", agent_id="missing"),
        node("B", ("A",)),
        node("C"),
    ]

    outcomes = asyncio.run(execute_workflow_outcomes(engine, nodes))

    failed = outcomes["A"]

    assert isinstance(failed, FailedOutcome)
    assert failed.error_type == "UnknownAgentError"
    assert outcomes["B"].status == "blocked"
    assert outcomes["C"].status == "succeeded"

    with pytest.raises(KeyError):
        engine.get_execution("A")


def test_outcomes_are_json_serializable():
    engine = Orchestrator({"echo": SelectiveFailureAgent()})

    nodes = [
        node("A", payload="fail"),
        node("B", ("A",)),
        node("C"),
    ]

    outcomes = asyncio.run(execute_workflow_outcomes(engine, nodes))

    encoded = json.dumps(
        {
            task_id: outcome.model_dump(mode="json")
            for task_id, outcome in outcomes.items()
        }
    )

    decoded = json.loads(encoded)

    assert decoded["A"]["error_message"] == "experiment failed"
    assert decoded["B"]["blocked_by"] == ["A"]
    assert decoded["C"]["result"]["output"] == "ok"


def test_invalid_graph_produces_no_execution():
    engine = Orchestrator({"echo": EchoAgent()})

    nodes = [
        node("A"),
        node("B", ("C",)),
        node("C", ("B",)),
    ]

    with pytest.raises(CycleDetectedError):
        asyncio.run(execute_workflow_outcomes(engine, nodes))

    with pytest.raises(KeyError):
        engine.get_execution("A")


def test_outcome_workflow_cancellation_propagates():
    async def scenario():
        started = asyncio.Event()

        class WaitingAgent:
            async def run(self, task: Task) -> str:
                started.set()
                await asyncio.Event().wait()
                return task.payload

        engine = Orchestrator({"echo": WaitingAgent()})

        workflow = asyncio.create_task(
            execute_workflow_outcomes(
                engine,
                [node("A"), node("B", ("A",))],
            )
        )

        await asyncio.wait_for(started.wait(), timeout=2)
        workflow.cancel()

        with pytest.raises(asyncio.CancelledError):
            await workflow

        assert engine.get_execution("A").status == TaskStatus.CANCELLED

        with pytest.raises(KeyError):
            engine.get_execution("B")

    asyncio.run(scenario())


def test_agent_cancellation_cleans_up_workflow():
    async def scenario():
        started = asyncio.Event()

        class CancellingAgent:
            async def run(self, task: Task) -> str:
                if task.task_id == "A":
                    started.set()
                    await asyncio.Event().wait()

                await started.wait()
                raise asyncio.CancelledError()

        engine = Orchestrator({"echo": CancellingAgent()})

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(
                execute_workflow_outcomes(
                    engine,
                    [node("A"), node("B")],
                    max_concurrency=2,
                ),
                timeout=2,
            )

        assert engine.get_execution("A").status == TaskStatus.CANCELLED
        assert engine.get_execution("B").status == TaskStatus.CANCELLED

    asyncio.run(scenario())


def test_deep_failure_propagation():
    engine = Orchestrator({"echo": SelectiveFailureAgent()})

    nodes = [node("0", payload="fail")]

    nodes.extend(node(str(i), (str(i - 1),)) for i in range(1, 1500))

    outcomes = asyncio.run(execute_workflow_outcomes(engine, nodes))

    assert len(outcomes) == 1500

    assert outcomes["1499"] == BlockedOutcome(
        task_id="1499",
        blocked_by=("1498",),
    )
