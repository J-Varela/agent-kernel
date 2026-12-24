
# ADR-010: Persistent Workflow Runs

## Status

Accepted

## Context

Workflow definitions are persistent, but computational
outcomes are currently returned only to the caller.

Repeated experiments require independent run identities
and durable computational results.

## Decisions

- Separate workflow definitions from workflow runs.
- Assign globally unique run IDs within a database.
- Derive physical execution IDs from run and logical task IDs.
- Use length-prefixed execution identities.
- Reserve the workflow execution ID namespace by convention.
- Persist runs before they are eligible for execution.
- Represent incomplete and completed runs explicitly.
- Serialize outcomes using discriminated unions.
- Enforce workflow references using foreign keys.
- Validate outcomes against their workflow definition.
- Preserve deterministic topological outcome ordering.
- Validate successful result identities.
- Use conditional SQL updates to finalize runs.
- Reject attempts to overwrite completed runs.
- Retain versioned JSON snapshots.

## Invariants

- Every run references an existing workflow definition.
- Run IDs are unique within a database.
- Completed runs contain exactly one outcome per vertex.
- Blocked tasks have unsuccessful prerequisites.
- Successful result identities match their assigned tasks.
- Completion timestamps and outcomes appear together.
- Completed runs cannot be overwritten through the store.

## Limitations

- Scheduler integration is deferred to stage 05C.2B.
- Stored outcomes are not yet cross-checked against
  execution history records.
- The repository does not enforce execution namespace
  restrictions on direct orchestrator calls.
- Run creation records reservation time, not the exact
  start of agent execution.
- Incomplete runs may be abandoned.
- No durable cancellation or interruption outcome.
- No atomic transaction covering an entire workflow.
- No automatic recovery or execution attempt tracking.
- No exactly-once execution guarantee.
- No schema migration mechanism.
- Synchronous database operations may block the event loop.

## Acceptance Criteria

- All previous 94 tests continue to pass.
- Distinct runs can preserve independent results.
- Run records survive database reopening.
- Successful, failed, and blocked outcomes are restored.
- Inconsistent outcome sets are rejected.
- Competing writers cannot overwrite completed runs.
- All tests and linting checks pass.
