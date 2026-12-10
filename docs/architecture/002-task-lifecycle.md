
# ADR-002: Task Lifecycle Management

## Status

Accepted

## Context

The initial execution kernel does not maintain execution
state or historical information about completed tasks.

A reliable orchestration engine must represent execution
progress and prevent illegal state transitions.

## Decisions

- Represent task states using an enumeration.
- Define legal transitions explicitly.
- Maintain immutable execution records.
- Derive current status from the latest execution event.
- Record execution events using UTC timestamps.
- Track accepted executions in an in-memory dictionary.
- Reject duplicate task identifiers.
- Distinguish failures from cancellation.
- Preserve exception propagation.
- Validate agent output before recording success.

## Legal Transitions

- PENDING -> RUNNING
- RUNNING -> SUCCEEDED
- RUNNING -> FAILED
- RUNNING -> CANCELLED

Terminal states have no outgoing transitions.

## Invariants

- Every accepted execution begins in PENDING.
- Terminal states require prior execution.
- Accepted task IDs are unique per orchestrator instance.
- State transitions preserve previous execution events.

## Limitations

- Execution history is lost when the process exits.
- Execution records accumulate without eviction.
- Duplicate protection is local to one engine instance.
- No thread-safe or distributed coordination.
- No retry or execution-attempt model.
- Cancellation remains cooperative.
- Rejected submissions are not recorded.
- Results are returned but not stored in execution records.
- Exception text is not sanitized.
- Record invariants are enforced through the lifecycle API,
  not arbitrary direct dataclass construction.

## Acceptance Criteria

- All original execution tests continue to pass.
- Valid state transitions succeed.
- Invalid state transitions are rejected.
- Success, failure, and cancellation are recorded.
- Duplicate execution is rejected.
- All tests and linting checks pass.
