"""Persist Forge tasks and time-limited worker claims."""

import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from time import time
from typing import Callable, Iterator
from uuid import UUID, uuid4

from forge.tasks import Task, TaskState


@dataclass(frozen=True)
class StoredTask:
    task: Task
    worker_id: str | None
    attempt_id: UUID | None = None
    lease_expires_at: float | None = None


class SQLiteTaskStore:
    """Keep one current attempt per task in a local SQLite database."""

    def __init__(
        self, path: Path, *, lease_seconds: float = 30, clock: Callable[[], float] = time
    ) -> None:
        if not isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive and finite")
        self._path = Path(path).resolve()
        self._lease_seconds = lease_seconds
        self._clock = clock
        with self._write() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY NOT NULL,
                    state TEXT NOT NULL,
                    worker_id TEXT,
                    attempt_id TEXT,
                    lease_expires_at REAL
                )
                """
            )
            columns = {row[1] for row in connection.execute("PRAGMA table_info(tasks)")}
            if "attempt_id" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN attempt_id TEXT")
            if "lease_expires_at" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN lease_expires_at REAL")

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self._path)

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as connection, connection:
            # Wait for the write lock before sampling the clock.
            connection.execute("BEGIN IMMEDIATE")
            yield connection

    def create(self) -> Task:
        task = Task()
        with self._write() as connection:
            connection.execute(
                "INSERT INTO tasks (id, state) VALUES (?, ?)",
                (str(task.id), task.state.value),
            )
        return task

    def get(self, task_id: UUID) -> StoredTask | None:
        with closing(self._connect()) as connection:
            return self._read(connection, task_id)

    def _read(self, connection: sqlite3.Connection, task_id: UUID) -> StoredTask | None:
        row = connection.execute(
            "SELECT state, worker_id, attempt_id, lease_expires_at FROM tasks WHERE id = ?",
            (str(task_id),),
        ).fetchone()
        if row is None:
            return None
        state, worker_id, attempt_id, expiry = row
        return StoredTask(
            Task(id=task_id, state=TaskState(state)),
            worker_id,
            UUID(attempt_id) if attempt_id is not None else None,
            expiry,
        )

    def claim(self, task_id: UUID, worker_id: str) -> StoredTask | None:
        """Start a fresh attempt for queued work or an expired active attempt."""
        if not worker_id.strip():
            raise ValueError("worker_id must not be blank")

        queued = Task(id=task_id)
        claimed = queued.transition_to(TaskState.PROVISIONING)
        attempt_id = uuid4()
        with self._write() as connection:
            now = self._clock()
            expiry = now + self._lease_seconds
            result = connection.execute(
                """
                UPDATE tasks
                SET state = ?, worker_id = ?, attempt_id = ?, lease_expires_at = ?
                WHERE id = ? AND (
                    state = ?
                    OR (state IN (?, ?) AND (lease_expires_at IS NULL OR lease_expires_at <= ?))
                )
                """,
                (
                    claimed.state.value, worker_id, str(attempt_id), expiry, str(task_id),
                    queued.state.value, TaskState.PROVISIONING.value, TaskState.RUNNING.value, now,
                ),
            )
            updated = result.rowcount
        if updated == 0:
            return None
        return StoredTask(claimed, worker_id, attempt_id, expiry)

    def heartbeat(self, task_id: UUID, worker_id: str, attempt_id: UUID) -> bool:
        """Extend the current attempt's live lease."""
        with self._write() as connection:
            now = self._clock()
            result = connection.execute(
                """
                UPDATE tasks SET lease_expires_at = MAX(lease_expires_at, ?)
                WHERE id = ? AND worker_id = ? AND attempt_id = ? AND lease_expires_at > ?
                """,
                (now + self._lease_seconds, str(task_id), worker_id, str(attempt_id), now),
            )
            return result.rowcount == 1

    def transition(
        self,
        task_id: UUID,
        worker_id: str,
        expected_state: TaskState,
        target: TaskState,
        *,
        attempt_id: UUID,
    ) -> StoredTask | None:
        """Persist a valid transition for the current, unexpired attempt."""
        if not worker_id.strip():
            raise ValueError("worker_id must not be blank")

        next_task = Task(id=task_id, state=expected_state).transition_to(target)
        terminal = next_task.state in (TaskState.COMPLETED, TaskState.FAILED)
        with self._write() as connection:
            result = connection.execute(
                """
                UPDATE tasks
                SET state = ?, lease_expires_at = CASE WHEN ? THEN NULL ELSE lease_expires_at END
                WHERE id = ? AND worker_id = ? AND state = ?
                    AND attempt_id = ? AND lease_expires_at > ?
                """,
                (
                    next_task.state.value, terminal, str(task_id), worker_id,
                    expected_state.value, str(attempt_id), self._clock(),
                ),
            )
            if result.rowcount == 0:
                return None
            return self._read(connection, task_id)
