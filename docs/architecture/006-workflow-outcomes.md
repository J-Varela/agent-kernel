
# ADR-006: Dependency-Aware Failure Propagation

## Status

Accepted

## Context

The event-driven workflow scheduler currently uses
fail-fast execution.

Scientific and engineering workflows may produce useful
partial results even when independent computations fail.

## Decisions

- Preserve the existing fail-fast execution interface.
- Introduce execute_workflow_outcomes.
- Share one internal scheduling algorithm.
- Define immutable structured workflow outcomes.
- Represent successful, failed, and blocked tasks separately.
- Serialize ordinary exceptions as type and message strings.
- Continue independent branches after ordinary failures.
- Prevent execution of tasks with unsuccessful prerequisites.
- Settle blocked tasks after all immediate prerequisites
  reach terminal workflow outcomes.
- Preserve prerequisite declaration order in blocked_by.
- Propagate blocked outcomes using iterative graph traversal.
- Keep blocked outcomes separate from execution records.
- Return outcomes in deterministic topological order.
- Preserve cooperative cancellation and worker cleanup.

## Invariants

- Every vertex has exactly one terminal outcome when
  the outcome-based workflow returns normally.
- Blocked tasks are never dispatched.
- Every executed dependent task has successful prerequisites.
- Independent branches remain eligible after ordinary failures.
- Active workers respect the workflow concurrency limit.
- Existing fail-fast behavior remains supported.

## Complexity

Graph bookkeeping: O(V + E)
Graph and outcome bookkeeping space: O(V + E)

These bounds exclude agent execution, result sizes,
serialization, and asynchronous runtime overhead.

## Failure Semantics

Ordinary execution and dispatch exceptions become
FailedOutcome objects in outcome-based workflows.

Dependent tasks with unsuccessful prerequisites become
BlockedOutcome objects.

Cancellation propagates rather than becoming an ordinary
failed outcome.

Invalid workflow submissions still raise exceptions.

## Limitations

- Blocked outcomes are finalized only after all immediate
  prerequisites settle.
- Exception messages are not sanitized.
- No persistent workflow state.
- No structured traceback preservation.
- No partial outcome return on workflow cancellation.
- No dependency output passing.
- No atomic task ID reservation across workflows.
- No retries or crash recovery.
- No global resource coordination.

## Acceptance Criteria

- Existing 51 tests continue to pass.
- Independent branches survive ordinary execution failures.
- Transitive descendants are blocked.
- Multiple unsuccessful prerequisites are recorded.
- Outcomes are JSON serializable.
- Deep dependency chains do not require recursion.
- Cancellation cleans up unfinished workers.
- All tests and linting checks pass.
