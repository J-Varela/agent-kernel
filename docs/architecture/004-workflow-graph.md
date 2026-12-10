
# ADR-004: Workflow Graph Representation

## Status

Accepted

## Context

The orchestration engine supports independent concurrent
tasks but cannot yet represent dependencies between tasks.

Scientific and engineering workflows require coordinated
execution with explicit prerequisites.

## Decisions

- Represent workflows as directed acyclic graphs.
- Represent individual workflow vertices using WorkflowTask.
- Preserve the existing Task execution contract.
- Represent dependencies using immutable task ID tuples.
- Validate the entire graph before execution.
- Reject duplicate task IDs and duplicate dependencies.
- Reject missing dependencies and self dependencies.
- Implement Kahn's topological sorting algorithm.
- Use adjacency lists to represent successor relationships.
- Use a deque for the topological traversal queue.
- Preserve deterministic ordering for identical input.
- Keep graph processing independent of agent execution.

## Complexity

Time: O(V + E)
Auxiliary space: O(V + E)

V represents workflow vertices.
E represents directed dependency edges.

These bounds assume average constant-time dictionary
and set operations.

## Invariants

- Every workflow task has a unique identifier.
- Every dependency references an existing task.
- No task depends on itself.
- The workflow contains no directed cycles.
- Every prerequisite precedes its dependent tasks
  in the topological ordering.

## Limitations

- Graph validation does not execute tasks.
- Topological ordering is not necessarily unique.
- Cycle detection reports unresolved tasks, which may
  include descendants of cyclic vertices.
- No dynamic graph modification.
- No dependency output passing.
- No critical path analysis.
- No dependency-aware failure propagation.

## Acceptance Criteria

- Empty and disconnected acyclic graphs are supported.
- Linear and diamond dependencies are ordered correctly.
- Independent tasks are ordered deterministically.
- Invalid dependencies and cycles are rejected.
- All existing tests continue to pass.
- All tests and linting checks pass.
