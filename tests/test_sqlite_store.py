import asyncio
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC
from threading import Barrier

import pytest

from agent_kernel.contracts import Task
from agent_kernel.engine import DuplicateTaskError, Orchestrator
from agent_kernel.lifecycle import (
    InvalidTransitionError,
    TaskStatus,
)
from agent_kernel.sqlite_store import SQLiteExecutionStore


class EchoAgent:
    async def run(self, task: Task) -> str:
        return task.payload


def test_create_and_reopen_database(tmp_path):
    path = tmp_path / "executions.db"

    store = SQLiteExecutionStore(path)
    original = store.create("t1", "echo")

    reopened = SQLiteExecutionStore(path)
    restored = reopened.get("t1")

    assert restored == original
    assert restored.status == TaskStatus.PENDING
    assert restored.history[0].timestamp.tzinfo == UTC


def test_unknown_execution(tmp_path):
    store = SQLiteExecutionStore(tmp_path / "executions.db")

    with pytest.raises(KeyError):
        store.get("missing")


def test_transition_of_unknown_execution(tmp_path):
    store = SQLiteExecutionStore(tmp_path / "executions.db")

    with pytest.raises(KeyError):
        store.transition("missing", TaskStatus.RUNNING)


def test_duplicate_execution_across_connections(tmp_path):
    path = tmp_path / "executions.db"

    first = SQLiteExecutionStore(path)
    second = SQLiteExecutionStore(path)

    original = first.create("t1", "echo")

    with pytest.raises(DuplicateTaskError):
        second.create("t1", "different-agent")

    assert second.get("t1") == original


def test_persistent_execution_history(tmp_path):
    path = tmp_path / "executions.db"

    store = SQLiteExecutionStore(path)

    pending = store.create("t1", "echo")
    running = store.transition("t1", TaskStatus.RUNNING)

    failed = store.transition(
        "t1",
        TaskStatus.FAILED,
        error="solver diverged",
    )

    reopened = SQLiteExecutionStore(path)
    restored = reopened.get("t1")

    assert pending.status == TaskStatus.PENDING
    assert running.status == TaskStatus.RUNNING
    assert restored == failed

    assert [event.status for event in restored.history] == [
        TaskStatus.PENDING,
        TaskStatus.RUNNING,
        TaskStatus.FAILED,
    ]

    assert restored.history[-1].error == "solver diverged"

    assert all(event.timestamp.tzinfo == UTC for event in restored.history)


def test_invalid_transition_preserves_record(tmp_path):
    path = tmp_path / "executions.db"

    store = SQLiteExecutionStore(path)
    original = store.create("t1", "echo")

    with pytest.raises(InvalidTransitionError):
        store.transition("t1", TaskStatus.SUCCEEDED)

    reopened = SQLiteExecutionStore(path)

    assert reopened.get("t1") == original


def test_execution_creation_is_atomic(tmp_path):
    path = tmp_path / "executions.db"

    store = SQLiteExecutionStore(path)

    # Simulate a database failure while inserting
    # the initial execution event.
    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute(
            """
            CREATE TRIGGER reject_event_insert
            BEFORE INSERT ON execution_events
            BEGIN
                SELECT RAISE(ABORT, 'injected failure');
            END;
            """
        )

    with pytest.raises(
        sqlite3.IntegrityError,
        match="injected failure",
    ):
        store.create("t1", "echo")

    with closing(sqlite3.connect(path)) as connection:
        count = connection.execute("SELECT COUNT(*) FROM executions").fetchone()[0]

    assert count == 0

    with pytest.raises(KeyError):
        store.get("t1")


def test_failed_transition_rolls_back(tmp_path):
    path = tmp_path / "executions.db"

    store = SQLiteExecutionStore(path)
    original = store.create("t1", "echo")

    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute(
            """
            CREATE TRIGGER reject_transition
            BEFORE INSERT ON execution_events
            WHEN NEW.sequence > 0
            BEGIN
                SELECT RAISE(ABORT, 'transition failure');
            END;
            """
        )

    with pytest.raises(
        sqlite3.IntegrityError,
        match="transition failure",
    ):
        store.transition("t1", TaskStatus.RUNNING)

    assert store.get("t1") == original


def test_competing_terminal_transitions(tmp_path):
    path = tmp_path / "executions.db"

    first = SQLiteExecutionStore(path)
    second = SQLiteExecutionStore(path)

    first.create("t1", "echo")
    first.transition("t1", TaskStatus.RUNNING)

    barrier = Barrier(2)

    def attempt(store, status):
        barrier.wait(timeout=5)

        try:
            store.transition("t1", status)
        except InvalidTransitionError:
            return "rejected"

        return "accepted"

    with ThreadPoolExecutor(max_workers=2) as executor:
        a = executor.submit(
            attempt,
            first,
            TaskStatus.SUCCEEDED,
        )

        b = executor.submit(
            attempt,
            second,
            TaskStatus.FAILED,
        )

        outcomes = [
            a.result(timeout=10),
            b.result(timeout=10),
        ]

    assert sorted(outcomes) == ["accepted", "rejected"]

    record = first.get("t1")

    assert len(record.history) == 3
    assert record.status in {
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
    }


def test_competing_execution_creation(tmp_path):
    path = tmp_path / "executions.db"

    first = SQLiteExecutionStore(path)
    second = SQLiteExecutionStore(path)

    barrier = Barrier(2)

    def attempt(store):
        barrier.wait(timeout=5)

        try:
            store.create("t1", "echo")
        except DuplicateTaskError:
            return "rejected"

        return "accepted"

    with ThreadPoolExecutor(max_workers=2) as executor:
        a = executor.submit(attempt, first)
        b = executor.submit(attempt, second)

        outcomes = [
            a.result(timeout=10),
            b.result(timeout=10),
        ]

    assert sorted(outcomes) == ["accepted", "rejected"]
    assert len(first.get("t1").history) == 1


def test_orchestrator_with_sqlite_store(tmp_path):
    path = tmp_path / "executions.db"

    first = Orchestrator(
        {"echo": EchoAgent()},
        store=SQLiteExecutionStore(path),
    )

    task = Task(
        task_id="t1",
        agent_id="echo",
        payload="scientific experiment",
    )

    result = asyncio.run(first.execute(task))

    assert result.output == "scientific experiment"

    second = Orchestrator(
        {"echo": EchoAgent()},
        store=SQLiteExecutionStore(path),
    )

    assert second.get_execution("t1").status == (TaskStatus.SUCCEEDED)

    with pytest.raises(DuplicateTaskError):
        asyncio.run(second.execute(task))


def test_execution_survives_process_exit(tmp_path):
    path = tmp_path / "executions.db"

    script = """
import sys

from agent_kernel.lifecycle import TaskStatus
from agent_kernel.sqlite_store import SQLiteExecutionStore

store = SQLiteExecutionStore(sys.argv[1])
store.create("experiment-001", "researcher")
store.transition("experiment-001", TaskStatus.RUNNING)
store.transition("experiment-001", TaskStatus.SUCCEEDED)
"""

    subprocess.run(
        [sys.executable, "-c", script, str(path)],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )

    reopened = SQLiteExecutionStore(path)
    record = reopened.get("experiment-001")

    assert record.status == TaskStatus.SUCCEEDED
    assert len(record.history) == 3
