import asyncio

import pytest

from agent_kernel.contracts import Task, TaskResult
from agent_kernel.engine import (
    DuplicateTaskError,
    Orchestrator,
    UnknownAgentError,
)
from agent_kernel.lifecycle import TaskStatus


class EchoAgent:
    async def run(self, task: Task) -> str:
        return task.payload


class FailingAgent:
    async def run(self, task: Task) -> str:
        raise RuntimeError("agent failed")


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


def make_tasks(count: int, agent_id: str = "echo") -> list[Task]:
    return [
        Task(
            task_id=f"t{i}",
            agent_id=agent_id,
            payload=f"payload-{i}",
        )
        for i in range(count)
    ]


@pytest.mark.parametrize("limit", [1, 2])
def test_batch_respects_concurrency_limit(limit):
    agent = ConcurrencyProbe()
    engine = Orchestrator({"echo": agent})
    tasks = make_tasks(6)

    results = asyncio.run(engine.execute_batch(tasks, max_concurrency=limit))

    assert agent.peak == limit
    assert agent.active == 0
    assert len(results) == 6

    assert all(
        engine.get_execution(task.task_id).status == TaskStatus.SUCCEEDED
        for task in tasks
    )


def test_batch_preserves_input_order():
    async def scenario():
        second_finished = asyncio.Event()

        class OrderedAgent:
            async def run(self, task: Task) -> str:
                if task.task_id == "t0":
                    await second_finished.wait()
                else:
                    second_finished.set()

                return task.payload

        engine = Orchestrator({"echo": OrderedAgent()})
        tasks = make_tasks(2)

        results = await asyncio.wait_for(
            engine.execute_batch(tasks, max_concurrency=2),
            timeout=2,
        )

        assert results == [
            TaskResult(
                task_id=task.task_id,
                agent_id=task.agent_id,
                output=task.payload,
            )
            for task in tasks
        ]

    asyncio.run(scenario())


def test_batch_isolates_failures():
    engine = Orchestrator(
        {
            "echo": EchoAgent(),
            "failing": FailingAgent(),
        }
    )

    tasks = [
        Task(task_id="t1", agent_id="echo", payload="a"),
        Task(task_id="t2", agent_id="failing", payload="b"),
        Task(task_id="t3", agent_id="echo", payload="c"),
        Task(task_id="t4", agent_id="missing", payload="d"),
    ]

    results = asyncio.run(engine.execute_batch(tasks, max_concurrency=2))

    assert isinstance(results[0], TaskResult)
    assert isinstance(results[1], RuntimeError)
    assert isinstance(results[2], TaskResult)
    assert isinstance(results[3], UnknownAgentError)

    assert engine.get_execution("t1").status == TaskStatus.SUCCEEDED
    assert engine.get_execution("t2").status == TaskStatus.FAILED
    assert engine.get_execution("t3").status == TaskStatus.SUCCEEDED

    with pytest.raises(KeyError):
        engine.get_execution("t4")


@pytest.mark.parametrize("limit", [0, -1])
def test_invalid_concurrency_limit(limit):
    engine = Orchestrator({"echo": EchoAgent()})

    with pytest.raises(ValueError):
        asyncio.run(
            engine.execute_batch(
                make_tasks(1),
                max_concurrency=limit,
            )
        )


def test_batch_rejects_duplicate_task_ids():
    engine = Orchestrator({"echo": EchoAgent()})
    task = make_tasks(1)[0]

    with pytest.raises(DuplicateTaskError):
        asyncio.run(
            engine.execute_batch(
                [task, task],
                max_concurrency=2,
            )
        )

    with pytest.raises(KeyError):
        engine.get_execution(task.task_id)


def test_empty_batch():
    engine = Orchestrator({})

    assert asyncio.run(engine.execute_batch([])) == []


def test_batch_cancellation():
    async def scenario():
        started = asyncio.Event()

        class WaitingAgent:
            async def run(self, task: Task) -> str:
                started.set()
                await asyncio.Event().wait()
                return task.payload

        engine = Orchestrator({"echo": WaitingAgent()})

        batch = asyncio.create_task(
            engine.execute_batch(
                make_tasks(2),
                max_concurrency=1,
            )
        )

        await asyncio.wait_for(started.wait(), timeout=2)

        batch.cancel()

        with pytest.raises(asyncio.CancelledError):
            await batch

        assert engine.get_execution("t0").status == TaskStatus.CANCELLED

        with pytest.raises(KeyError):
            engine.get_execution("t1")

    asyncio.run(scenario())


def test_agent_cancellation_cleans_up_batch():
    async def scenario():
        started = asyncio.Event()

        class CancellingAgent:
            async def run(self, task: Task) -> str:
                if task.task_id == "t0":
                    started.set()
                    await asyncio.Event().wait()

                await started.wait()
                raise asyncio.CancelledError()

        engine = Orchestrator({"echo": CancellingAgent()})

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(
                engine.execute_batch(
                    make_tasks(2),
                    max_concurrency=2,
                ),
                timeout=2,
            )

        assert engine.get_execution("t0").status == TaskStatus.CANCELLED
        assert engine.get_execution("t1").status == TaskStatus.CANCELLED

    asyncio.run(scenario())
