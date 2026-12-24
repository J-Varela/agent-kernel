
# ADR-009: Persistent Workflow Definitions

## Status

Accepted

## Context

Agent Kernel can persist individual execution histories
but cannot persist the computational plans that describe
complete workflows.

Workflow definitions should be stored independently
of their execution state.

## Decisions

- Introduce an immutable WorkflowDefinition contract.
- Assign unique identities to workflow definitions.
- Reuse existing graph validation.
- Store complete definitions as versioned JSON documents.
- Use SQLite primary keys to enforce workflow uniqueness.
- Preserve task declaration and dependency order.
- Revalidate definitions before storing and after loading.
- Reject unsupported serialization format versions.
- Reject mismatched stored workflow identities.
- Allow workflow and execution stores to share a database.
- Keep the existing scheduler unchanged.

## Invariants

- Workflow identities are unique within a database.
- Stored definitions pass graph validation.
- Duplicate workflow creation does not overwrite data.
- Retrieved definitions preserve their original graph.
- Workflow creation is a single atomic SQL statement.

## Limitations

- No workflow execution-run identity.
- No automatic linkage between definitions and executions.
- No repeated execution under the same stored task IDs.
- No persistent computational outputs or outcomes.
- No dependency output passing.
- No definition update or deletion operations.
- No definition timestamps or revision lineage.
- No graph-level SQL queries.
- No schema migration mechanism.
- Synchronous storage may block the event loop.
- No comprehensive database corruption detection.

## Acceptance Criteria

- All previous 82 tests continue to pass.
- Valid workflow definitions survive database reopening.
- Invalid graphs are rejected.
- Duplicate identities preserve existing definitions.
- Unsupported formats are rejected.
- Serialized definitions preserve their task information.
- Workflow and execution storage coexist.
- All tests and linting checks pass.
