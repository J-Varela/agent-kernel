# Agent Kernel

**A lightweight orchestration engine for dependency-aware workflows.**

Agent Kernel is an experimental Python framework for structured
agent execution, bounded asynchronous concurrency, dependency-aware
scheduling, and persistent workflow execution.

It separates agent implementations from execution infrastructure,
providing reusable components for computational and multi-agent
workflows.

## Capabilities

- Structured task and execution contracts
- Task lifecycle tracking
- Bounded asynchronous concurrency
- Directed acyclic graph (DAG) validation
- Event-driven dependency scheduling
- Fail-fast and outcome-based execution
- Dependency-aware failure propagation
- Transactional SQLite execution persistence
- Persistent workflow definitions and run outcomes
- Repeated execution with distinct run identities

## Architecture

```mermaid
flowchart TD
    WD[Workflow Definition] --> WR[Workflow Runner]
    WR --> WS[Dependency-Aware Scheduler]
    WS --> EE[Execution Engine]
    EE --> A[Agent Implementations]
    EE --> ES[Execution Store]
    WR --> RS[Workflow Run Store]
    ES --> DB[(SQLite Database)]
    RS --> DB
```

The workflow runner integrates persisted workflow definitions,
dependency-aware scheduling, execution history, and terminal
workflow outcomes.

Agent implementations supply the computational behavior.
The kernel manages execution and lifecycle coordination.

## Failure Semantics

Outcome-based workflows distinguish three terminal task outcomes:

| Outcome | Meaning |
|---|---|
| Succeeded | The task completed successfully. |
| Failed | Execution or dispatch failed. |
| Blocked | One or more prerequisites were unsuccessful. |

Ordinary failures do not prevent unrelated branches from
executing. Blocked tasks are never dispatched.

Outcomes are returned in deterministic topological order.
Asynchronous execution completion order may vary.

## Installation

Requirements:

- Python 3.12 or newer
- uv

From the repository root:

```bash
uv sync --locked
```

## Quick Start

Run the persistent workflow example:

```bash
uv run python examples/persistent_workflow.py
```

The example intentionally fails one computation, blocks its
dependent task, and allows an independent computation to finish.

Expected output:

```text
solve: FailedOutcome
postprocess: BlockedOutcome
independent: SucceededOutcome
Run completed: True
Persistence verified: True
```

A completed workflow run means its tasks have reached terminal
outcomes; it does not imply every task succeeded.

See [the example implementation](examples/persistent_workflow.py).

## Development

```bash
uv run pytest -q
uv run ruff check .
uv run ruff format --check .
```

## Architecture Documentation

The [architecture decisions](docs/architecture/) document
the evolution of the kernel, including:

- [Execution kernel](docs/architecture/001-execution-kernel.md)
- [Concurrent execution](docs/architecture/003-concurrent-execution.md)
- [Workflow scheduler](docs/architecture/005-workflow-scheduler.md)
- [Failure propagation](docs/architecture/006-workflow-outcomes.md)
- [SQLite persistence](docs/architecture/008-sqlite-persistence.md)
- [Persistent workflow runner](docs/architecture/011-workflow-runner.md)

## Current Limitations

- No automatic retry or crash recovery.
- No dependency output passing.
- No distributed execution or global resource coordination.
- No CPU-bound parallel execution.
- Synchronous database operations may block the event loop.
- Interrupted workflow runs are not automatically recovered.
- Persisted results do not independently establish scientific
  correctness.

Agent Kernel is an early-stage research and engineering project,
not a production distributed workflow platform.

## License

Released under the [MIT License](LICENSE).

## Author

Jonathan Varela
