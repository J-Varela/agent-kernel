
# ADR-007: Execution Store Abstraction

## Status

Accepted

## Context

The orchestration engine currently owns an in-memory
dictionary containing execution records.

Introducing persistent storage directly into the
orchestrator would couple execution and storage concerns.

## Decisions

- Introduce an ExecutionStore protocol.
- Define create, get, and transition operations.
- Implement InMemoryExecutionStore as the default backend.
- Inject storage through the Orchestrator constructor.
- Preserve existing public execution interfaces.
- Delegate lifecycle validation to ExecutionRecord.
- Enforce duplicate execution identity within the store.
- Preserve DuplicateTaskError imports from engine.
- Allow multiple orchestrators to share a repository.
- Keep storage operations synchronous for this stage.

## Invariants

- New executions begin in PENDING.
- Execution identifiers are unique within a repository.
- Invalid transitions preserve the original record.
- Execution history remains immutable.
- Existing lifecycle rules remain enforced.
- Default orchestrator instances have independent stores.
- Shared repositories expose shared execution history.

## Limitations

- Execution records remain in volatile memory.
- No database transactions or durable storage.
- No thread-safe or multiprocess coordination.
- No atomic reservation of complete workflows.
- No persistent task payloads or execution results.
- No repository eviction or retention policies.
- No distinction between storage infrastructure failures
  and ordinary execution failures at the scheduler level.
- No crash recovery or execution attempt tracking.
- No shared agent knowledge or artifact storage.

## Acceptance Criteria

- All existing 61 tests continue to pass.
- Execution records can be created and retrieved.
- Duplicate identifiers are rejected.
- Legal transitions preserve execution history.
- Invalid transitions do not modify stored records.
- Orchestrators can share an injected repository.
- Default repositories remain independent.
- All tests and linting checks pass.
