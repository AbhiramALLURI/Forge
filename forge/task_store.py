"""Persist Forge tasks and enforce worker ownership on state changes."""

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from forge.tasks import Task, TaskState


@dataclass(frozen=True)
class StoredTask:
    task: Task
    worker_id: str | None


class SQLiteTaskStore:
    """A task store backed by a local SQLite database file."""

    def __init__(self, path: Path) -> None:
        self._path = Path(path).resolve()
        with closing(self._connect()) as connection, connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY NOT NULL,
                    state TEXT NOT NULL,
                    worker_id TEXT
                )
                """
            )

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self._path)

    def create(self) -> Task:
        task = Task()
        with closing(self._connect()) as connection, connection:
            connection.execute(
                "INSERT INTO tasks (id, state) VALUES (?, ?)",
                (str(task.id), task.state.value),
            )
        return task

    def get(self, task_id: UUID) -> StoredTask | None:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT state, worker_id FROM tasks WHERE id = ?",
                (str(task_id),),
            ).fetchone()
        if row is None:
            return None
        state, worker_id = row
        return StoredTask(Task(id=task_id, state=TaskState(state)), worker_id)

    def claim(self, task_id: UUID, worker_id: str) -> StoredTask | None:
        """Claim a queued task, or return None when it cannot be claimed."""
        if not worker_id.strip():
            raise ValueError("worker_id must not be blank")

        queued = Task(id=task_id)
        claimed = queued.transition_to(TaskState.PROVISIONING)
        with closing(self._connect()) as connection, connection:
            result = connection.execute(
                """
                UPDATE tasks
                SET state = ?, worker_id = ?
                WHERE id = ? AND state = ?
                """,
                (claimed.state.value, worker_id, str(task_id), queued.state.value),
            )
            updated = result.rowcount
        if updated == 0:
            return None
        return StoredTask(claimed, worker_id)

    def transition(
        self, task_id: UUID, worker_id: str, expected_state: TaskState, target: TaskState
    ) -> StoredTask | None:
        """Persist an owned transition, or return None if the row no longer matches."""
        if not worker_id.strip():
            raise ValueError("worker_id must not be blank")

        next_task = Task(id=task_id, state=expected_state).transition_to(target)
        with closing(self._connect()) as connection, connection:
            result = connection.execute(
                """
                UPDATE tasks SET state = ?
                WHERE id = ? AND worker_id = ? AND state = ?
                """,
                (next_task.state.value, str(task_id), worker_id, expected_state.value),
            )
            updated = result.rowcount
        if updated == 0:
            return None
        return StoredTask(next_task, worker_id)
