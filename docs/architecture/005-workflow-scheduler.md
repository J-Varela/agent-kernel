
# ADR-005: Event-Driven Workflow Scheduling

## Status

Accepted

## Context

Agent Kernel supports individual execution, lifecycle
tracking, concurrent batches, and directed acyclic graph
validation.

These capabilities must be combined to execute workflows
with explicit task dependencies.

## Decisions

- Implement scheduling in a separate module.
- Validate the complete graph before dispatching tasks.
- Reject previously accepted task identifiers.
- Track unresolved dependency counts.
- Maintain a FIFO ready queue.
- Allocate asyncio workers only when capacity is available.
- Use asyncio.wait with FIRST_COMPLETED.
- Release successors after successful prerequisite completion.
- Reuse the existing Orchestrator.execute interface.
- Return successful results in topological order.
- Use a temporary fail-fast workflow policy.
- Cancel and await unfinished workers during cleanup.

## Invariants

- No task executes before all prerequisites succeed.
- Active workers never exceed the workflow concurrency limit.
- Each workflow vertex is dispatched at most once.
- Invalid graphs produce no execution side effects.
- Existing execution lifecycle rules remain enforced.

## Failure Semantics

An execution exception terminates the workflow and
propagates to the caller.

Unfinished workers are cancelled and awaited.

Completed execution records remain available.

Tasks that have not been dispatched have no execution record.

## Limitations

- No dependency output passing.
- No structured workflow-level execution records.
- No blocked task state.
- No independent branch continuation after failure.
- No partial result collection interface on failure.
- Concurrency limits apply per workflow, not globally.
- No atomic task ID reservation across workflows.
- Graph structure is static during execution.
- Dispatch order may vary for simultaneous completions.
- Returned result order is deterministic.
- Cancellation remains cooperative.
- Repeated cancellation may interrupt cleanup.
- No persistent scheduling state or crash recovery.

## Acceptance Criteria

- Empty workflows execute successfully.
- Valid workflows respect all dependency relationships.
- Tasks execute without unnecessary level barriers.
- Concurrency limits are enforced.
- Invalid graphs are rejected before dispatch.
- Previously accepted task IDs are rejected.
- Failures and cancellation clean up unfinished workers.
- All previous tests continue to pass.
- All tests and linting checks pass.
