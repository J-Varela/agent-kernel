import asyncio
from typing import cast

import pytest
from pydantic import ValidationError

from agent_kernel.agents import Agent
from agent_kernel.contracts import Task, TaskResult
from agent_kernel.engine import (
    DuplicateTaskError,
    Orchestrator,
    UnknownAgentError,
)
from agent_kernel.lifecycle import TaskStatus


class UppercaseAgent:
    async def run(self, task: Task) -> str:
        return task.payload.upper()


class ReverseAgent:
    async def run(self, task: Task) -> str:
        return task.payload[::-1]


class FailingAgent:
    async def run(self, task: Task) -> str:
        raise RuntimeError("agent failed")


def test_dispatches_to_selected_agent():
    engine = Orchestrator(
        {
            "uppercase": UppercaseAgent(),
            "reverse": ReverseAgent(),
        }
    )
    task = Task(task_id="t1", agent_id="reverse", payload="abc")

    result = asyncio.run(engine.execute(task))

    assert result == TaskResult(task_id="t1", agent_id="reverse", output="cba")


def test_unknown_agent_is_rejected():
    engine = Orchestrator({})
    task = Task(task_id="t2", agent_id="missing", payload="abc")

    with pytest.raises(UnknownAgentError, match="missing"):
        asyncio.run(engine.execute(task))


def test_invalid_task_is_rejected():
    with pytest.raises(ValidationError):
        Task(task_id="", agent_id="reverse", payload="abc")


def test_agent_failure_propagates():
    engine = Orchestrator({"failing": FailingAgent()})
    task = Task(task_id="t3", agent_id="failing", payload="abc")

    with pytest.raises(RuntimeError, match="agent failed"):
        asyncio.run(engine.execute(task))


def test_successful_execution_history():
    engine = Orchestrator({"reverse": ReverseAgent()})
    task = Task(task_id="t1", agent_id="reverse", payload="abc")

    asyncio.run(engine.execute(task))
    record = engine.get_execution("t1")

    assert record.status == TaskStatus.SUCCEEDED
    assert [event.status for event in record.history] == [
        TaskStatus.PENDING,
        TaskStatus.RUNNING,
        TaskStatus.SUCCEEDED,
    ]


def test_failed_execution_history():
    engine = Orchestrator({"failing": FailingAgent()})
    task = Task(task_id="t1", agent_id="failing", payload="abc")

    with pytest.raises(RuntimeError):
        asyncio.run(engine.execute(task))

    record = engine.get_execution("t1")

    assert record.status == TaskStatus.FAILED
    assert record.history[-1].error == "RuntimeError: agent failed"


def test_duplicate_task_is_rejected():
    engine = Orchestrator({"reverse": ReverseAgent()})
    task = Task(task_id="t1", agent_id="reverse", payload="abc")

    asyncio.run(engine.execute(task))

    with pytest.raises(DuplicateTaskError):
        asyncio.run(engine.execute(task))

    assert engine.get_execution("t1").status == TaskStatus.SUCCEEDED


def test_unknown_agent_creates_no_execution():
    engine = Orchestrator({})
    task = Task(task_id="t1", agent_id="missing", payload="abc")

    with pytest.raises(UnknownAgentError):
        asyncio.run(engine.execute(task))

    with pytest.raises(KeyError):
        engine.get_execution("t1")


def test_invalid_agent_output_marks_execution_failed():
    class InvalidOutputAgent:
        async def run(self, task: Task) -> int:
            return 123

    # Deliberately violate the agent contract to test
    # runtime validation at the orchestration boundary.
    agent = cast(Agent, InvalidOutputAgent())

    engine = Orchestrator({"invalid": agent})
    task = Task(task_id="t1", agent_id="invalid", payload="abc")

    with pytest.raises(ValidationError):
        asyncio.run(engine.execute(task))

    assert engine.get_execution("t1").status == TaskStatus.FAILED


def test_cancelled_execution():
    async def scenario():
        started = asyncio.Event()

        class WaitingAgent:
            async def run(self, task: Task) -> str:
                started.set()
                await asyncio.Event().wait()
                return task.payload

        engine = Orchestrator({"waiting": WaitingAgent()})
        task = Task(task_id="t1", agent_id="waiting", payload="abc")

        execution = asyncio.create_task(engine.execute(task))
        await asyncio.wait_for(started.wait(), timeout=2)

        assert engine.get_execution("t1").status == TaskStatus.RUNNING

        with pytest.raises(DuplicateTaskError):
            await engine.execute(task)

        execution.cancel()

        with pytest.raises(asyncio.CancelledError):
            await execution

        assert engine.get_execution("t1").status == TaskStatus.CANCELLED

    asyncio.run(scenario())
