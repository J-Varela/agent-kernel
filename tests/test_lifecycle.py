from datetime import UTC

import pytest

from agent_kernel.lifecycle import (
    ExecutionRecord,
    InvalidTransitionError,
    TaskStatus,
)


def test_execution_starts_pending():
    record = ExecutionRecord.create("t1", "agent-1")

    assert record.status == TaskStatus.PENDING
    assert len(record.history) == 1
    assert record.history[0].timestamp.tzinfo == UTC


@pytest.mark.parametrize(
    "terminal_status",
    [
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
    ],
)
def test_valid_lifecycle(terminal_status):
    pending = ExecutionRecord.create("t1", "agent-1")
    running = pending.transition(TaskStatus.RUNNING)
    completed = running.transition(terminal_status)

    assert pending.status == TaskStatus.PENDING
    assert running.status == TaskStatus.RUNNING
    assert completed.status == terminal_status

    assert [event.status for event in completed.history] == [
        TaskStatus.PENDING,
        TaskStatus.RUNNING,
        terminal_status,
    ]


def test_cannot_complete_before_running():
    record = ExecutionRecord.create("t1", "agent-1")

    with pytest.raises(InvalidTransitionError):
        record.transition(TaskStatus.SUCCEEDED)


@pytest.mark.parametrize(
    "terminal_status",
    [
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
    ],
)
def test_terminal_states_cannot_restart(terminal_status):
    record = (
        ExecutionRecord.create("t1", "agent-1")
        .transition(TaskStatus.RUNNING)
        .transition(terminal_status)
    )

    with pytest.raises(InvalidTransitionError):
        record.transition(TaskStatus.RUNNING)


def test_running_cannot_return_to_pending():
    record = ExecutionRecord.create("t1", "agent-1").transition(TaskStatus.RUNNING)

    with pytest.raises(InvalidTransitionError):
        record.transition(TaskStatus.PENDING)
