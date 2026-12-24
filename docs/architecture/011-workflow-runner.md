
# ADR-011: Persistent Workflow Runner

## Status

Accepted

## Context

Agent Kernel can persist workflow definitions, execution
histories, and workflow run outcomes independently.

These components must be integrated to support repeated,
durable computational experiments.

## Decisions

- Introduce a dedicated WorkflowRunner.
- Configure all persistent repositories using one
  database path.
- Keep the existing orchestrator and scheduler unchanged.
- Transform logical task IDs into physical execution IDs.
- Transform dependency references consistently.
- Preserve original workflow definitions.
- Reserve run identity before dispatch.
- Execute through the dependency-aware scheduler.
- Cross-check workflow outcomes against execution history.
- Finalize complete outcome sets using the run repository.
- Propagate cancellation without finalizing interrupted runs.

## Invariants

- Workflow definitions remain unchanged during execution.
- Identical logical tasks have distinct physical execution
  identities across different runs.
- Duplicate run identities prevent repeated dispatch.
- Completed outcomes agree with persisted lifecycle states.
- Blocked tasks have no execution record.
- Cancelled workflows are not falsely finalized.
- Invalid concurrency settings do not reserve runs.

## Limitations

- No automatic recovery of incomplete runs.
- No complete infrastructure failure classification.
- Exception type strings are used to recognize unknown
  agent dispatch failures without execution records.
- No atomic transaction spanning the entire workflow.
- No execution leases or global namespace enforcement.
- No persistent agent implementation or environment version.
- No dependency output passing.
- No CPU-bound parallel execution.
- Synchronous database operations may block the event loop.
- Run records preserve results but cannot independently
  verify their scientific correctness.

## Acceptance Criteria

- All previous 108 tests continue to pass.
- Identical workflows can execute under distinct run IDs.
- Actual agent outputs persist automatically.
- Failed and blocked outcomes are preserved.
- Duplicate runs do not dispatch again.
- Cancellation leaves runs incomplete.
- Inconsistent execution histories prevent finalization.
- Concurrency limits remain enforced.
- All tests and linting checks pass.
