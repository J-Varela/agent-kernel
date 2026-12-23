
# ADR-008: SQLite Execution Persistence

## Status

Accepted

## Context

Agent Kernel supports interchangeable execution stores,
but its default repository retains state only in memory.

Execution histories must survive process termination
and remain consistent across database connections.

## Decisions

- Implement SQLiteExecutionStore using sqlite3.
- Preserve the existing ExecutionStore protocol.
- Keep the in-memory repository as the default.
- Use separate execution and execution event tables.
- Enforce execution identity using primary keys.
- Enforce referential integrity using foreign keys.
- Append lifecycle events through the repository.
- Derive current status from the latest event.
- Serialize timestamps using ISO 8601.
- Enable write-ahead logging.
- Configure synchronous FULL and a five-second timeout.
- Open and close connections per repository operation.
- Use explicit transactions for reads and writes.
- Use BEGIN IMMEDIATE for write transactions.
- Delegate transition validation to ExecutionRecord.
- Roll back transactions when operations fail.
- Use parameterized SQL statements.
- Preserve DuplicateTaskError compatibility.

## Invariants

- Execution identifiers are unique within a database.
- Execution creation includes its initial PENDING event.
- Execution creation is atomic.
- Repository transitions preserve existing history.
- Invalid transitions do not modify stored state.
- Competing writers cannot both commit conflicting
  terminal transitions through the repository.
- Execution histories survive normal process termination.
- Existing orchestrator interfaces remain unchanged.

## Limitations

- Storage operations are synchronous and may block
  the asyncio event loop.
- Connections are opened for every repository operation.
- SQLite supports one active writer at a time.
- No schema migration framework.
- No comprehensive database corruption validation.
- Append-only behavior is enforced by the repository,
  not against arbitrary direct SQL modifications.
- No persistent task payloads or computation results.
- No persistent workflow definitions or outcomes.
- No automatic recovery of interrupted executions.
- No execution leases or attempt tracking.
- No atomic reservation of complete workflows.
- No retention or database maintenance policies.
- Filesystem databases are required.
- Storage failures are not yet distinguished from agent
  failures at the workflow scheduler level.

## Acceptance Criteria

- All existing 70 tests continue to pass.
- Execution records survive database reopening.
- Duplicate execution identifiers are rejected.
- Legal transitions preserve complete execution history.
- Failed transactions roll back correctly.
- Competing writers preserve lifecycle invariants.
- Orchestrator supports SQLite without modification.
- Execution records survive independent process exit.
- All tests and linting checks pass.
