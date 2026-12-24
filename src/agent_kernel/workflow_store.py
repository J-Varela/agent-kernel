import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from agent_kernel.workflow import WorkflowDefinition

_FORMAT_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS workflow_definitions (
    workflow_id TEXT NOT NULL PRIMARY KEY,
    format_version INTEGER NOT NULL
        CHECK (format_version >= 1),
    definition_json TEXT NOT NULL
);
"""


class DuplicateWorkflowError(ValueError):
    pass


class SQLiteWorkflowStore:
    def __init__(self, path: str | Path) -> None:
        if str(path) in {"", ":memory:"}:
            raise ValueError("A filesystem database path is required")

        self._path = Path(path).resolve()

        with self._connection() as connection:
            row = connection.execute("PRAGMA journal_mode = WAL").fetchone()

            if row is None or row[0] != "wal":
                raise RuntimeError("Could not enable WAL mode")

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
            connection.execute("PRAGMA synchronous = FULL")
            yield connection

    def create(
        self,
        definition: WorkflowDefinition,
    ) -> WorkflowDefinition:
        payload = definition.model_dump_json()

        # Revalidate at the persistence boundary.
        validated = WorkflowDefinition.model_validate_json(payload)

        with self._connection() as connection:
            cursor = connection.execute(
                """
                INSERT INTO workflow_definitions (
                    workflow_id,
                    format_version,
                    definition_json
                )
                VALUES (?, ?, ?)
                ON CONFLICT(workflow_id) DO NOTHING
                """,
                (
                    validated.workflow_id,
                    _FORMAT_VERSION,
                    payload,
                ),
            )

            if cursor.rowcount == 0:
                raise DuplicateWorkflowError(validated.workflow_id)

        return validated

    def get(self, workflow_id: str) -> WorkflowDefinition:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT format_version, definition_json
                FROM workflow_definitions
                WHERE workflow_id = ?
                """,
                (workflow_id,),
            ).fetchone()

        if row is None:
            raise KeyError(workflow_id)

        version, payload = row

        if version != _FORMAT_VERSION:
            raise RuntimeError(f"Unsupported workflow format version: {version}")

        definition = WorkflowDefinition.model_validate_json(payload)

        if definition.workflow_id != workflow_id:
            raise RuntimeError(f"Workflow identity mismatch: {workflow_id}")

        return definition
