"""Persist Forge tasks and time-limited worker claims."""

import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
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
    max_attempts: int = 3
    failure_reason: str | None = None
    result: dict[str, object] | None = None


@dataclass(frozen=True)
class ClaimedJob:
    claim: StoredTask
    payload: dict[str, object]


@dataclass(frozen=True)
class TaskAttempt:
    id: UUID
    number: int
    worker_id: str
    started_at: float | None
    finished_at: float | None
    outcome: str | None


@dataclass(frozen=True)
class TaskEvent:
    id: int
    task_id: UUID
    type: str
    state: TaskState
    attempt_id: UUID | None
    timestamp: float


class IdempotencyConflict(ValueError):
    """The tenant already used this key for a different submission."""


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
                    lease_expires_at REAL,
                    max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
                    failure_reason TEXT,
                    result_json TEXT
                )
                """
            )
            columns = {row[1] for row in connection.execute("PRAGMA table_info(tasks)")}
            additions = {
                "attempt_id": "TEXT",
                "lease_expires_at": "REAL",
                "max_attempts": "INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts > 0)",
                "failure_reason": "TEXT",
                "result_json": "TEXT",
            }
            for name, definition in additions.items():
                if name not in columns:
                    connection.execute(f"ALTER TABLE tasks ADD COLUMN {name} {definition}")

            attempt_schema = connection.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'task_attempts'"
            ).fetchone()
            migrate_attempts = attempt_schema is not None and "'cancelled'" not in attempt_schema[0]
            if migrate_attempts:
                connection.execute("ALTER TABLE task_attempts RENAME TO task_attempts_legacy")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS task_attempts (
                    id TEXT PRIMARY KEY NOT NULL,
                    task_id TEXT NOT NULL REFERENCES tasks(id),
                    number INTEGER NOT NULL,
                    worker_id TEXT NOT NULL,
                    started_at REAL,
                    finished_at REAL,
                    outcome TEXT CHECK (outcome IN ('completed', 'failed', 'expired', 'cancelled')),
                    UNIQUE (task_id, number)
                )
                """
            )
            if migrate_attempts:
                connection.execute(
                    """
                    INSERT INTO task_attempts (
                        id, task_id, number, worker_id, started_at, finished_at, outcome
                    )
                    SELECT id, task_id, number, worker_id, started_at, finished_at, outcome
                    FROM task_attempts_legacy
                    """
                )
                connection.execute("DROP TABLE task_attempts_legacy")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS task_submissions (
                    tenant_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    task_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
                    PRIMARY KEY (tenant_id, idempotency_key)
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS task_jobs (
                    task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
                    payload_json TEXT NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS task_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL REFERENCES tasks(id),
                    type TEXT NOT NULL,
                    state TEXT NOT NULL,
                    attempt_id TEXT,
                    timestamp REAL NOT NULL
                )
                """
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS task_events_cursor ON task_events (task_id, id)"
            )
            if "max_attempts" not in columns and "attempt_id" in columns:
                connection.execute(
                    """
                    INSERT INTO task_attempts (id, task_id, number, worker_id, outcome)
                    SELECT attempt_id, id, 1, worker_id,
                           CASE WHEN state IN ('completed', 'failed') THEN state END
                    FROM tasks WHERE attempt_id IS NOT NULL
                    """
                )

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self._path)
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as connection, connection:
            # Wait for the write lock before sampling the clock.
            connection.execute("BEGIN IMMEDIATE")
            yield connection

    def create(self, *, max_attempts: int = 3) -> Task:
        self._validate_max_attempts(max_attempts)
        with self._write() as connection:
            return self._insert_task(connection, max_attempts)

    def submit(
        self,
        tenant_id: str,
        idempotency_key: str,
        payload: dict[str, object],
        *,
        max_attempts: int = 3,
    ) -> UUID:
        """Return the task ID for a new submission or an identical replay."""
        if not tenant_id.strip() or not idempotency_key.strip():
            raise ValueError("tenant_id and idempotency_key must not be blank")
        self._validate_max_attempts(max_attempts)
        if not isinstance(payload, dict):
            raise TypeError("payload must be a JSON object")
        request = json.dumps(
            {"payload": payload, "max_attempts": max_attempts},
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        request_hash = sha256(request.encode("utf-8")).hexdigest()
        with self._write() as connection:
            existing = connection.execute(
                """
                SELECT request_hash, task_id FROM task_submissions
                WHERE tenant_id = ? AND idempotency_key = ?
                """,
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                previous_hash, task_id = existing
                if previous_hash != request_hash:
                    raise IdempotencyConflict("idempotency key already used for a different request")
                return UUID(task_id)

            task = self._insert_task(connection, max_attempts)
            connection.execute(
                """
                INSERT INTO task_submissions (tenant_id, idempotency_key, request_hash, task_id)
                VALUES (?, ?, ?, ?)
                """,
                (tenant_id, idempotency_key, request_hash, str(task.id)),
            )
            connection.execute(
                "INSERT INTO task_jobs (task_id, payload_json) VALUES (?, ?)",
                (str(task.id), json.dumps(payload, sort_keys=True, allow_nan=False)),
            )
            return task.id

    @staticmethod
    def _validate_max_attempts(max_attempts: int) -> None:
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")

    def _insert_task(self, connection: sqlite3.Connection, max_attempts: int) -> Task:
        task = Task()
        connection.execute(
            "INSERT INTO tasks (id, state, max_attempts) VALUES (?, ?, ?)",
            (str(task.id), task.state.value, max_attempts),
        )
        self._record_event(connection, str(task.id), "submitted", task.state, None, self._clock())
        return task

    @staticmethod
    def _record_event(
        connection: sqlite3.Connection, task_id: str, event_type: str,
        state: TaskState, attempt_id: str | None, timestamp: float,
    ) -> None:
        connection.execute(
            """
            INSERT INTO task_events (task_id, type, state, attempt_id, timestamp)
            VALUES (?, ?, ?, ?, ?)
            """,
            (task_id, event_type, state.value, attempt_id, timestamp),
        )

    def list_events(
        self, task_id: UUID, *, after_id: int = 0, limit: int = 100
    ) -> list[TaskEvent]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT id, type, state, attempt_id, timestamp
                FROM task_events WHERE task_id = ? AND id > ? ORDER BY id LIMIT ?
                """,
                (str(task_id), after_id, limit),
            ).fetchall()
        return [
            TaskEvent(event_id, task_id, kind, TaskState(state),
                      UUID(attempt_id) if attempt_id else None, timestamp)
            for event_id, kind, state, attempt_id, timestamp in rows
        ]

    def belongs_to_tenant(self, task_id: UUID, tenant_id: str) -> bool:
        with closing(self._connect()) as connection:
            return connection.execute(
                "SELECT 1 FROM task_submissions WHERE task_id = ? AND tenant_id = ?",
                (str(task_id), tenant_id),
            ).fetchone() is not None

    def get(self, task_id: UUID) -> StoredTask | None:
        with closing(self._connect()) as connection:
            return self._read(connection, task_id)

    def _read(self, connection: sqlite3.Connection, task_id: UUID) -> StoredTask | None:
        row = connection.execute(
            """
            SELECT state, worker_id, attempt_id, lease_expires_at, max_attempts, failure_reason, result_json
            FROM tasks WHERE id = ?
            """,
            (str(task_id),),
        ).fetchone()
        if row is None:
            return None
        state, worker_id, attempt_id, expiry, max_attempts, failure_reason, result_json = row
        return StoredTask(
            Task(id=task_id, state=TaskState(state)),
            worker_id,
            UUID(attempt_id) if attempt_id is not None else None,
            expiry,
            max_attempts,
            failure_reason,
            json.loads(result_json) if result_json is not None else None,
        )

    def list_attempts(self, task_id: UUID) -> list[TaskAttempt]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT id, number, worker_id, started_at, finished_at, outcome
                FROM task_attempts WHERE task_id = ? ORDER BY number
                """,
                (str(task_id),),
            ).fetchall()
        return [TaskAttempt(UUID(attempt_id), *details) for attempt_id, *details in rows]

    def claim(self, task_id: UUID, worker_id: str) -> StoredTask | None:
        """Start an attempt for a queued task with budget remaining."""
        if not worker_id.strip():
            raise ValueError("worker_id must not be blank")

        with self._write() as connection:
            return self._claim(connection, task_id, worker_id)

    def claim_next(self, worker_id: str) -> ClaimedJob | None:
        """Claim the oldest queued task that has a stored job payload."""
        if not worker_id.strip():
            raise ValueError("worker_id must not be blank")
        with self._write() as connection:
            row = connection.execute(
                """
                SELECT tasks.id, task_jobs.payload_json
                FROM tasks JOIN task_jobs ON tasks.id = task_jobs.task_id
                WHERE tasks.state = ?
                  AND tasks.max_attempts > (
                      SELECT COUNT(*) FROM task_attempts WHERE task_id = tasks.id
                  )
                ORDER BY tasks.rowid LIMIT 1
                """,
                (TaskState.QUEUED.value,),
            ).fetchone()
            if row is None:
                return None
            task_id, payload_json = row
            claim = self._claim(connection, UUID(task_id), worker_id)
            if claim is None:
                return None
            return ClaimedJob(claim, json.loads(payload_json))

    def _claim(
        self, connection: sqlite3.Connection, task_id: UUID, worker_id: str
    ) -> StoredTask | None:
        queued = Task(id=task_id)
        claimed = queued.transition_to(TaskState.PROVISIONING)
        attempt_id = str(uuid4())
        now = self._clock()
        attempt_count = self._attempt_count(connection, str(task_id))
        result = connection.execute(
            """
            UPDATE tasks
            SET state = ?, worker_id = ?, attempt_id = ?, lease_expires_at = ?
            WHERE id = ? AND state = ? AND max_attempts > ?
            """,
            (
                claimed.state.value, worker_id, attempt_id, now + self._lease_seconds,
                str(task_id), queued.state.value, attempt_count,
            ),
        )
        if result.rowcount == 0:
            return None
        connection.execute(
            """
            INSERT INTO task_attempts (id, task_id, number, worker_id, started_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (attempt_id, str(task_id), attempt_count + 1, worker_id, now),
        )
        self._record_event(connection, str(task_id), "claimed", claimed.state, attempt_id, now)
        return self._read(connection, task_id)

    def _attempt_count(self, connection: sqlite3.Connection, task_id: str) -> int:
        return connection.execute(
            "SELECT COUNT(*) FROM task_attempts WHERE task_id = ?", (task_id,)
        ).fetchone()[0]

    def cancel(self, task_id: UUID) -> StoredTask | None:
        """Cancel a pending or active task and return its resulting state."""
        with self._write() as connection:
            task = self._read(connection, task_id)
            if task is None or task.task.state not in (
                TaskState.QUEUED, TaskState.PROVISIONING, TaskState.RUNNING,
            ):
                return task

            connection.execute(
                "UPDATE tasks SET state = ?, lease_expires_at = NULL WHERE id = ?",
                (TaskState.CANCELLED.value, str(task_id)),
            )
            now = self._clock()
            attempt_id = str(task.attempt_id) if task.attempt_id is not None else None
            if attempt_id is not None:
                self._finish_attempt(connection, attempt_id, TaskState.CANCELLED.value, now)
            self._record_event(
                connection, str(task_id), "cancelled", TaskState.CANCELLED, attempt_id, now
            )
            return self._read(connection, task_id)

    @property
    def docker_scope(self) -> str:
        """Identify the database path without exposing it in Docker labels."""
        return sha256(str(self._path).encode("utf-8")).hexdigest()

    def owns_live_attempt(self, task_id: UUID, attempt_id: UUID) -> bool:
        """Check whether the attempt still owns a live claim."""
        task = self.get(task_id)
        return (
            task is not None
            and task.attempt_id == attempt_id
            and task.task.state in (TaskState.PROVISIONING, TaskState.RUNNING)
            and task.lease_expires_at is not None
            and task.lease_expires_at > self._clock()
        )

    def recover_expired(self) -> int:
        """Close expired attempts and requeue or fail their tasks in one transaction."""
        with self._write() as connection:
            now = self._clock()
            rows = connection.execute(
                """
                SELECT id, attempt_id, max_attempts, state FROM tasks
                WHERE state IN (?, ?) AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
                """,
                (TaskState.PROVISIONING.value, TaskState.RUNNING.value, now),
            ).fetchall()
            for task_id, attempt_id, max_attempts, previous_state in rows:
                self._finish_attempt(connection, attempt_id, "expired", now)
                self._record_event(
                    connection, task_id, "lease_expired", TaskState(previous_state), attempt_id, now
                )
                exhausted = self._attempt_count(connection, task_id) >= max_attempts
                state = TaskState.FAILED if exhausted else TaskState.QUEUED
                reason = "retry_limit_exhausted" if exhausted else None
                connection.execute(
                    """
                    UPDATE tasks SET state = ?, failure_reason = ?,
                        worker_id = NULL, attempt_id = NULL, lease_expires_at = NULL
                    WHERE id = ?
                    """,
                    (state.value, reason, task_id),
                )
                self._record_event(
                    connection, task_id, "failed" if exhausted else "requeued", state, attempt_id, now
                )
            return len(rows)

    def _finish_attempt(
        self, connection: sqlite3.Connection, attempt_id: str | None, outcome: str, now: float
    ) -> None:
        connection.execute(
            "UPDATE task_attempts SET outcome = ?, finished_at = ? WHERE id = ?",
            (outcome, now, attempt_id),
        )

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
        result: dict[str, object] | None = None,
    ) -> StoredTask | None:
        """Persist a valid transition for the current, unexpired attempt."""
        if not worker_id.strip():
            raise ValueError("worker_id must not be blank")

        next_task = Task(id=task_id, state=expected_state).transition_to(target)
        if result is not None and target not in (TaskState.COMPLETED, TaskState.FAILED):
            raise ValueError("only a completed or failed task can store a result")
        result_json = json.dumps(result, allow_nan=False) if result is not None else None
        terminal = next_task.state in (TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELLED)
        failure_reason = "worker_reported_failure" if target == TaskState.FAILED else None
        with self._write() as connection:
            now = self._clock()
            result = connection.execute(
                """
                UPDATE tasks
                SET state = ?, failure_reason = ?, result_json = ?,
                    lease_expires_at = CASE WHEN ? THEN NULL ELSE lease_expires_at END
                WHERE id = ? AND worker_id = ? AND state = ?
                    AND attempt_id = ? AND lease_expires_at > ?
                """,
                (
                    next_task.state.value, failure_reason, result_json, terminal, str(task_id), worker_id,
                    expected_state.value, str(attempt_id), now,
                ),
            )
            if result.rowcount == 0:
                return None
            if terminal:
                self._finish_attempt(connection, str(attempt_id), target.value, now)
            self._record_event(connection, str(task_id), target.value, target, str(attempt_id), now)
            return self._read(connection, task_id)
