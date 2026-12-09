import asyncio

import pytest
from pydantic import ValidationError

from agent_kernel.contracts import Task, TaskResult
from agent_kernel.engine import Orchestrator, UnknownAgentError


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
