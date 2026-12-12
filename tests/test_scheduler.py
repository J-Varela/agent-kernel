import asyncio

import pytest

from agent_kernel.contracts import Task
from agent_kernel.engine import DuplicateTaskError, Orchestrator
from agent_kernel.graph import CycleDetectedError, WorkflowTask
from agent_kernel.lifecycle import TaskStatus
from agent_kernel.scheduler import execute_workflow


class EchoAgent:
    async def run(self, task: Task) -> str:
        return task.payload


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


def test_empty_workflow():
    engine = Orchestrator({})

    assert asyncio.run(execute_workflow(engine, [])) == {}


def test_diamond_workflow_respects_dependencies():
    completed: set[str] = set()

    dependencies = {
        "A": (),
        "B": ("A",),
        "C": ("A",),
        "D": ("B", "C"),
    }

    class DependencyProbe:
        async def run(self, task: Task) -> str:
            assert all(
                dependency in completed for dependency in dependencies[task.task_id]
            )

            await asyncio.sleep(0)
            completed.add(task.task_id)

            return task.payload

    engine = Orchestrator({"echo": DependencyProbe()})

    nodes = [
        node("D", ("B", "C")),
        node("B", ("A",)),
        node("C", ("A",)),
        node("A"),
    ]

    results = asyncio.run(execute_workflow(engine, nodes, max_concurrency=2))

    assert tuple(results) == ("A", "B", "C", "D")
    assert completed == {"A", "B", "C", "D"}

    assert all(
        engine.get_execution(task_id).status == TaskStatus.SUCCEEDED
        for task_id in completed
    )


def test_scheduler_has_no_level_barrier():
    async def scenario():
        c_finished = asyncio.Event()

        class EventDrivenAgent:
            async def run(self, task: Task) -> str:
                if task.task_id == "B":
                    await c_finished.wait()

                if task.task_id == "C":
                    c_finished.set()

                return task.payload

        engine = Orchestrator({"echo": EventDrivenAgent()})

        nodes = [
            node("A"),
            node("B"),
            node("C", ("A",)),
            node("D", ("B",)),
        ]

        results = await asyncio.wait_for(
            execute_workflow(
                engine,
                nodes,
                max_concurrency=2,
            ),
            timeout=2,
        )

        assert tuple(results) == ("A", "B", "C", "D")

    asyncio.run(scenario())


@pytest.mark.parametrize("limit", [1, 2])
def test_workflow_respects_concurrency_limit(limit):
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

    agent = ConcurrencyProbe()
    engine = Orchestrator({"echo": agent})

    nodes = [node(str(i)) for i in range(6)]

    results = asyncio.run(
        execute_workflow(
            engine,
            nodes,
            max_concurrency=limit,
        )
    )

    assert len(results) == 6
    assert agent.peak == limit
    assert agent.active == 0


def test_invalid_graph_executes_nothing():
    engine = Orchestrator({"echo": EchoAgent()})

    nodes = [
        node("A"),
        node("B", ("C",)),
        node("C", ("B",)),
    ]

    with pytest.raises(CycleDetectedError):
        asyncio.run(execute_workflow(engine, nodes))

    with pytest.raises(KeyError):
        engine.get_execution("A")


@pytest.mark.parametrize("limit", [0, -1, True])
def test_invalid_concurrency_limit(limit):
    engine = Orchestrator({"echo": EchoAgent()})

    with pytest.raises(ValueError):
        asyncio.run(
            execute_workflow(
                engine,
                [node("A")],
                max_concurrency=limit,
            )
        )


def test_existing_task_id_rejects_workflow():
    engine = Orchestrator({"echo": EchoAgent()})

    asyncio.run(engine.execute(node("B").task))

    with pytest.raises(DuplicateTaskError):
        asyncio.run(
            execute_workflow(
                engine,
                [node("A"), node("B")],
            )
        )

    with pytest.raises(KeyError):
        engine.get_execution("A")

    assert engine.get_execution("B").status == TaskStatus.SUCCEEDED


def test_workflow_failure_cleans_up_running_tasks():
    async def scenario():
        started = asyncio.Event()

        class FailureProbe:
            async def run(self, task: Task) -> str:
                if task.task_id == "A":
                    started.set()
                    await asyncio.Event().wait()

                if task.task_id == "B":
                    await started.wait()
                    raise RuntimeError("experiment failed")

                return task.payload

        engine = Orchestrator({"echo": FailureProbe()})

        nodes = [
            node("A"),
            node("B"),
            node("C", ("B",)),
        ]

        with pytest.raises(RuntimeError, match="experiment failed"):
            await asyncio.wait_for(
                execute_workflow(
                    engine,
                    nodes,
                    max_concurrency=2,
                ),
                timeout=2,
            )

        assert engine.get_execution("A").status == TaskStatus.CANCELLED
        assert engine.get_execution("B").status == TaskStatus.FAILED

        with pytest.raises(KeyError):
            engine.get_execution("C")

    asyncio.run(scenario())


def test_workflow_cancellation():
    async def scenario():
        started = asyncio.Event()

        class WaitingAgent:
            async def run(self, task: Task) -> str:
                started.set()
                await asyncio.Event().wait()
                return task.payload

        engine = Orchestrator({"echo": WaitingAgent()})

        workflow = asyncio.create_task(
            execute_workflow(
                engine,
                [node("A"), node("B")],
                max_concurrency=1,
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
