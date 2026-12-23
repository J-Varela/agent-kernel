import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path

from agent_kernel.lifecycle import (
    ExecutionEvent,
    ExecutionRecord,
    TaskStatus,
)
from agent_kernel.store import DuplicateTaskError

_EXECUTIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS executions (
    task_id TEXT NOT NULL PRIMARY KEY,
    agent_id TEXT NOT NULL
);
"""


_EVENTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS execution_events (
    task_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    status TEXT NOT NULL CHECK (
        status IN (
            'pending',
            'running',
            'succeeded',
            'failed',
            'cancelled'
        )
    ),
    timestamp TEXT NOT NULL,
    error TEXT,
    PRIMARY KEY (task_id, sequence),
    FOREIGN KEY (task_id)
        REFERENCES executions(task_id)
);
"""


class SQLiteExecutionStore:
    def __init__(self, path: str | Path) -> None:
        if str(path) in {"", ":memory:"}:
            raise ValueError("A filesystem database path is required")

        self._path = Path(path).resolve()

        self._initialize()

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

    @contextmanager
    def _transaction(
        self,
        *,
        write: bool,
    ) -> Iterator[sqlite3.Connection]:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")

            try:
                yield connection
                connection.execute("COMMIT")

            except BaseException:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")

                raise

    def _initialize(self) -> None:
        with self._connection() as connection:
            row = connection.execute("PRAGMA journal_mode = WAL").fetchone()

            if row is None or row[0] != "wal":
                raise RuntimeError("Could not enable WAL mode")

        with self._transaction(write=True) as connection:
            connection.execute(_EXECUTIONS_SCHEMA)
            connection.execute(_EVENTS_SCHEMA)

    @staticmethod
    def _insert_event(
        connection: sqlite3.Connection,
        task_id: str,
        sequence: int,
        event: ExecutionEvent,
    ) -> None:
        connection.execute(
            """
            INSERT INTO execution_events (
                task_id,
                sequence,
                status,
                timestamp,
                error
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                task_id,
                sequence,
                event.status.value,
                event.timestamp.isoformat(),
                event.error,
            ),
        )

    @staticmethod
    def _read_record(
        connection: sqlite3.Connection,
        task_id: str,
    ) -> ExecutionRecord:
        execution = connection.execute(
            """
            SELECT agent_id
            FROM executions
            WHERE task_id = ?
            """,
            (task_id,),
        ).fetchone()

        if execution is None:
            raise KeyError(task_id)

        rows = connection.execute(
            """
            SELECT sequence, status, timestamp, error
            FROM execution_events
            WHERE task_id = ?
            ORDER BY sequence
            """,
            (task_id,),
        ).fetchall()

        if not rows:
            raise RuntimeError(f"Execution has no events: {task_id}")

        history = tuple(
            ExecutionEvent(
                status=TaskStatus(status),
                timestamp=datetime.fromisoformat(timestamp),
                error=error,
            )
            for _, status, timestamp, error in rows
        )

        return ExecutionRecord(
            task_id=task_id,
            agent_id=execution[0],
            history=history,
        )

    def create(
        self,
        task_id: str,
        agent_id: str,
    ) -> ExecutionRecord:
        with self._transaction(write=True) as connection:
            record = ExecutionRecord.create(
                task_id,
                agent_id,
            )

            cursor = connection.execute(
                """
                INSERT INTO executions (task_id, agent_id)
                VALUES (?, ?)
                ON CONFLICT(task_id) DO NOTHING
                """,
                (task_id, agent_id),
            )

            if cursor.rowcount == 0:
                raise DuplicateTaskError(task_id)

            self._insert_event(
                connection,
                task_id,
                0,
                record.history[0],
            )

        return record

    def get(self, task_id: str) -> ExecutionRecord:
        with self._transaction(write=False) as connection:
            return self._read_record(connection, task_id)

    def transition(
        self,
        task_id: str,
        status: TaskStatus,
        *,
        error: str | None = None,
    ) -> ExecutionRecord:
        with self._transaction(write=True) as connection:
            current = self._read_record(
                connection,
                task_id,
            )

            updated = current.transition(
                status,
                error=error,
            )

            self._insert_event(
                connection,
                task_id,
                len(updated.history) - 1,
                updated.history[-1],
            )

        return updated
