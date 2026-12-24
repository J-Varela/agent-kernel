import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from agent_kernel.graph import topological_order
from agent_kernel.outcomes import (
    BlockedOutcome,
    SucceededOutcome,
    WorkflowOutcome,
)
from agent_kernel.workflow import WorkflowDefinition
from agent_kernel.workflow_run import (
    StoredOutcome,
    WorkflowRun,
    execution_id,
)
from agent_kernel.workflow_store import SQLiteWorkflowStore

_FORMAT_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id TEXT NOT NULL PRIMARY KEY,
    workflow_id TEXT NOT NULL,
    format_version INTEGER NOT NULL,
    completed INTEGER NOT NULL CHECK (completed IN (0, 1)),
    record_json TEXT NOT NULL,
    FOREIGN KEY (workflow_id)
        REFERENCES workflow_definitions(workflow_id)
);
"""


class DuplicateRunError(ValueError):
    pass


class RunAlreadyCompletedError(ValueError):
    pass


def _validate_outcomes(
    definition: WorkflowDefinition,
    run: WorkflowRun,
) -> tuple[StoredOutcome, ...]:
    outcomes = run.outcomes

    if outcomes is None:
        raise ValueError("Run has no outcomes")

    ordered = topological_order(definition.nodes)

    nodes = {node.task.task_id: node for node in definition.nodes}

    expected_ids = {execution_id(run.run_id, task_id) for task_id in ordered}

    by_id = {outcome.task_id: outcome for outcome in outcomes}

    if len(by_id) != len(outcomes) or set(by_id) != expected_ids:
        raise ValueError("Outcomes must account for every task exactly once")

    validated: list[StoredOutcome] = []

    for logical_id in ordered:
        node = nodes[logical_id]

        physical_id = execution_id(
            run.run_id,
            logical_id,
        )

        outcome = by_id[physical_id]

        prerequisites = tuple(
            execution_id(run.run_id, dependency) for dependency in node.depends_on
        )

        blockers = tuple(
            dependency
            for dependency in prerequisites
            if by_id[dependency].status != "succeeded"
        )

        if blockers:
            if (
                not isinstance(outcome, BlockedOutcome)
                or outcome.blocked_by != blockers
            ):
                raise ValueError(
                    f"Task {logical_id} must be blocked "
                    "by its unsuccessful prerequisites"
                )

        elif isinstance(outcome, BlockedOutcome):
            raise ValueError(
                f"Task {logical_id} cannot be blocked "
                "without unsuccessful prerequisites"
            )

        if isinstance(outcome, SucceededOutcome):
            if (
                outcome.result.task_id != physical_id
                or outcome.result.agent_id != node.task.agent_id
            ):
                raise ValueError(f"Invalid result identity for {logical_id}")

        validated.append(outcome)

    return tuple(validated)


class SQLiteWorkflowRunStore:
    def __init__(self, path: str | Path) -> None:
        self._workflows = SQLiteWorkflowStore(path)
        self._path = Path(path).resolve()

        with self._connection() as connection:
            connection.execute(_SCHEMA)

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        with closing(
            sqlite3.connect(
                self._path,
                timeout=5.0,
                autocommit=True,
            )
        ) as connection:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA synchronous = FULL")

            yield connection

    def create(
        self,
        run_id: str,
        workflow_id: str,
    ) -> WorkflowRun:
        record = WorkflowRun(
            run_id=run_id,
            workflow_id=workflow_id,
            started_at=datetime.now(UTC),
        )

        self._workflows.get(workflow_id)

        with self._connection() as connection:
            cursor = connection.execute(
                """
                INSERT INTO workflow_runs (
                    run_id,
                    workflow_id,
                    format_version,
                    completed,
                    record_json
                )
                VALUES (?, ?, ?, 0, ?)
                ON CONFLICT(run_id) DO NOTHING
                """,
                (
                    run_id,
                    workflow_id,
                    _FORMAT_VERSION,
                    record.model_dump_json(),
                ),
            )

            if cursor.rowcount == 0:
                raise DuplicateRunError(run_id)

        return record

    def get(self, run_id: str) -> WorkflowRun:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT
                    workflow_id,
                    format_version,
                    completed,
                    record_json
                FROM workflow_runs
                WHERE run_id = ?
                """,
                (run_id,),
            ).fetchone()

        if row is None:
            raise KeyError(run_id)

        workflow_id, version, completed, payload = row

        if version != _FORMAT_VERSION:
            raise RuntimeError(f"Unsupported run format version: {version}")

        record = WorkflowRun.model_validate_json(payload)

        if (
            record.run_id != run_id
            or record.workflow_id != workflow_id
            or record.is_completed != bool(completed)
        ):
            raise RuntimeError(f"Inconsistent stored run: {run_id}")

        return record

    def complete(
        self,
        run_id: str,
        outcomes: Sequence[WorkflowOutcome],
    ) -> WorkflowRun:
        original = self.get(run_id)

        if original.is_completed:
            raise RunAlreadyCompletedError(run_id)

        definition = self._workflows.get(original.workflow_id)

        candidate = WorkflowRun(
            run_id=original.run_id,
            workflow_id=original.workflow_id,
            started_at=original.started_at,
            completed_at=datetime.now(UTC),
            outcomes=tuple(outcomes),
        )

        # Revalidate the serialized representation before saving.
        candidate = WorkflowRun.model_validate_json(candidate.model_dump_json())

        ordered_outcomes = _validate_outcomes(
            definition,
            candidate,
        )

        completed = candidate.model_copy(update={"outcomes": ordered_outcomes})

        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE workflow_runs
                SET completed = 1,
                    record_json = ?
                WHERE run_id = ?
                  AND completed = 0
                """,
                (
                    completed.model_dump_json(),
                    run_id,
                ),
            )

            if cursor.rowcount == 0:
                raise RunAlreadyCompletedError(run_id)

        return completed
