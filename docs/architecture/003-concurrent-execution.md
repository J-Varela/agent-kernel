
# ADR-003: Bounded Concurrent Execution

## Status

Accepted

## Context

The orchestration engine supports individual agent execution
and lifecycle tracking but lacks a batch execution interface.

Independent tasks should execute concurrently without
unrestricted resource consumption.

## Decisions

- Introduce an execute_batch interface.
- Use asyncio for cooperative concurrency.
- Use semaphores to bound active executions per batch.
- Default to a maximum concurrency of four.
- Reuse the existing lifecycle-aware execute method.
- Reject duplicate identifiers within a submitted batch
  before executing any of its tasks.
- Preserve submission order in returned outcomes.
- Isolate ordinary execution exceptions between tasks.
- Propagate cancellation and clean up unfinished workers.
- Use a concurrency limit of one for sequential execution.

## Invariants

- Active executions never exceed the batch concurrency limit.
- Every submitted task has one corresponding outcome
  when a batch completes normally.
- Returned outcomes preserve submission order.
- Semaphore permits are released after execution.
- Existing task lifecycle rules remain enforced.

## Failure Semantics

Ordinary exceptions are returned as batch outcomes.

Cancellation propagates to the caller and triggers cleanup
of unfinished batch workers.

Rejected tasks do not create execution records.

## Limitations

- Concurrency limits apply per batch, not globally.
- Direct execute calls bypass batch concurrency limits.
- One asyncio task is allocated per submitted task.
- Waiting batch tasks have no execution record until admitted.
- No bounded submission queue or backpressure.
- No scheduling priorities or fairness guarantees.
- Agent implementations must support overlapping calls
  or use their own synchronization.
- Exception objects are not serialization-friendly.
- Cancellation depends on cooperative agent behavior.
- Repeated cancellation may interrupt cleanup.
- No CPU-bound parallel execution.
- No dependency-aware scheduling.

## Acceptance Criteria

- All previous tests continue to pass.
- Sequential and concurrent execution are supported.
- Active execution respects configured limits.
- Result order is preserved.
- Ordinary failures do not terminate independent tasks.
- Cancellation cleans up unfinished cooperative workers.
- Invalid limits and duplicate batch IDs are rejected.
- All tests and linting checks pass.
