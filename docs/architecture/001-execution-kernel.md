
# ADR-001: Deterministic Execution Kernel

## Status

Accepted

## Context

Agent Kernel requires a model-independent foundation for
executing structured tasks through interchangeable agents.

## Decisions

- Use Pydantic for validated task and result contracts.
- Use immutable message objects.
- Define agents using Python Protocol.
- Use asyncio-compatible execution interfaces.
- Inject agents through an in-memory registry.
- Keep coordination centralized in the orchestrator.
- Propagate execution failures to the caller.
- Validate behavior using deterministic mock agents.

## Rationale

The system must establish predictable execution semantics
before introducing probabilistic language models,
concurrent scheduling, or distributed infrastructure.

## Limitations

- No persistent execution state.
- No explicit task lifecycle.
- No task dependencies or scheduling.
- No retries, timeouts, or recovery.
- No dynamic agent registration.
- No task ID uniqueness enforcement.
- No language model integration.

## Acceptance Criteria

- Valid tasks are dispatched to the correct agent.
- Unknown agents produce explicit errors.
- Invalid task contracts are rejected.
- Agent execution failures propagate to the caller.
- All tests and linting checks pass.
