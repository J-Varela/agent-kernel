import asyncio

import pytest

from agent_kernel.contracts import Task
from agent_kernel.engine import DuplicateTaskError, Orchestrator
from agent_kernel.lifecycle import (
    InvalidTransitionError,
    TaskStatus,
)
from agent_kernel.store import InMemoryExecutionStore


class EchoAgent:
    async def run(self, task: Task) -> str:
        return task.payload


def test_create_and_retrieve_execution():
    store = InMemoryExecutionStore()

    record = store.create("t1", "echo")

    assert record.task_id == "t1"
    assert record.agent_id == "echo"
    assert record.status == TaskStatus.PENDING
    assert store.get("t1") == record


def test_unknown_execution():
    store = InMemoryExecutionStore()

    with pytest.raises(KeyError):
        store.get("missing")


def test_duplicate_execution_is_rejected():
    store = InMemoryExecutionStore()

    original = store.create("t1", "echo")

    with pytest.raises(DuplicateTaskError):
        store.create("t1", "another-agent")

    assert store.get("t1") == original


def test_transition_preserves_execution_history():
    store = InMemoryExecutionStore()

    pending = store.create("t1", "echo")
    running = store.transition("t1", TaskStatus.RUNNING)

    failed = store.transition(
        "t1",
        TaskStatus.FAILED,
        error="experiment failed",
    )

    assert pending.status == TaskStatus.PENDING
    assert running.status == TaskStatus.RUNNING
    assert failed.status == TaskStatus.FAILED

    assert [event.status for event in failed.history] == [
        TaskStatus.PENDING,
        TaskStatus.RUNNING,
        TaskStatus.FAILED,
    ]

    assert failed.history[-1].error == "experiment failed"
    assert store.get("t1") == failed


def test_invalid_transition_preserves_original_record():
    store = InMemoryExecutionStore()

    original = store.create("t1", "echo")

    with pytest.raises(InvalidTransitionError):
        store.transition("t1", TaskStatus.SUCCEEDED)

    assert store.get("t1") == original


def test_transition_of_unknown_execution():
    store = InMemoryExecutionStore()

    with pytest.raises(KeyError):
        store.transition("missing", TaskStatus.RUNNING)


def test_orchestrators_can_share_execution_store():
    store = InMemoryExecutionStore()

    first = Orchestrator(
        {"echo": EchoAgent()},
        store=store,
    )

    second = Orchestrator(
        {"echo": EchoAgent()},
        store=store,
    )

    task = Task(
        task_id="t1",
        agent_id="echo",
        payload="scientific experiment",
    )

    result = asyncio.run(first.execute(task))

    assert result.output == "scientific experiment"
    assert second.get_execution("t1").status == (TaskStatus.SUCCEEDED)

    with pytest.raises(DuplicateTaskError):
        asyncio.run(second.execute(task))


def test_default_stores_are_independent():
    first = Orchestrator({"echo": EchoAgent()})
    second = Orchestrator({"echo": EchoAgent()})

    task = Task(
        task_id="t1",
        agent_id="echo",
        payload="abc",
    )

    asyncio.run(first.execute(task))

    with pytest.raises(KeyError):
        second.get_execution("t1")

    asyncio.run(second.execute(task))

    assert second.get_execution("t1").status == (TaskStatus.SUCCEEDED)


def test_duplicate_check_precedes_agent_lookup():
    store = InMemoryExecutionStore()
    original = store.create("t1", "echo")

    engine = Orchestrator({}, store=store)

    task = Task(
        task_id="t1",
        agent_id="missing",
        payload="abc",
    )

    with pytest.raises(DuplicateTaskError):
        asyncio.run(engine.execute(task))

    assert store.get("t1") == original
