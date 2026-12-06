"""HTTP entry point for the local Forge task runtime."""

from dataclasses import asdict
from os import environ
from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field

from forge.execution_spec import ExecutionSpec
from forge.task_store import IdempotencyConflict, SQLiteTaskStore, StoredTask
from forge.tasks import TaskState
from forge.worker import validate_echo


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payload: dict[str, object]
    max_attempts: Annotated[int, Field(strict=True, ge=1, le=2**63 - 1)] = 3


class SubmissionReceipt(BaseModel):
    task_id: UUID


class TaskStatus(BaseModel):
    task_id: UUID
    state: TaskState
    attempt_id: UUID | None
    max_attempts: int
    failure_reason: str | None
    result: dict[str, object] | None

    @classmethod
    def from_task(cls, task: StoredTask) -> "TaskStatus":
        return cls(
            task_id=task.task.id,
            state=task.task.state,
            attempt_id=task.attempt_id,
            max_attempts=task.max_attempts,
            failure_reason=task.failure_reason,
            result=task.result,
        )


class AttemptStatus(BaseModel):
    id: UUID
    number: int
    worker_id: str
    started_at: float | None
    finished_at: float | None
    outcome: str | None


def create_app(database: Path | None = None, tenant_id: str | None = None) -> FastAPI:
    database = database if database is not None else Path(
        environ.get("FORGE_DATABASE", "forge.sqlite3")
    )
    tenant_id = tenant_id if tenant_id is not None else environ.get("FORGE_TENANT", "local")
    if not tenant_id.strip():
        raise ValueError("Forge tenant must not be blank")
    store = SQLiteTaskStore(database)
    app = FastAPI(title="Forge")

    def require_owned_task(task_id: UUID) -> None:
        if not store.belongs_to_tenant(task_id, tenant_id):
            raise HTTPException(404, "Task not found")

    @app.post("/v1/tasks", status_code=202)
    def submit_task(
        request: Submission,
        response: Response,
        idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
    ) -> SubmissionReceipt:
        try:
            if request.payload.get("job") == "sandbox":
                ExecutionSpec.from_payload(request.payload)
            else:
                validate_echo(request.payload)
            task_id = store.submit(
                tenant_id, idempotency_key, request.payload, max_attempts=request.max_attempts
            )
        except IdempotencyConflict as error:
            raise HTTPException(409, str(error)) from error
        except ValueError as error:
            raise HTTPException(422, str(error)) from error
        response.headers["Location"] = str(app.url_path_for("get_task", task_id=str(task_id)))
        return SubmissionReceipt(task_id=task_id)

    @app.get("/v1/tasks/{task_id}")
    def get_task(task_id: UUID) -> TaskStatus:
        require_owned_task(task_id)
        task = store.get(task_id)
        if task is None:
            raise HTTPException(404, "Task not found")
        return TaskStatus.from_task(task)

    @app.get("/v1/tasks/{task_id}/attempts")
    def list_attempts(task_id: UUID) -> list[AttemptStatus]:
        require_owned_task(task_id)
        return [AttemptStatus(**asdict(attempt)) for attempt in store.list_attempts(task_id)]

    @app.post("/v1/tasks/{task_id}/cancel")
    def cancel_task(task_id: UUID) -> TaskStatus:
        require_owned_task(task_id)
        task = store.cancel(task_id)
        if task is None:
            raise HTTPException(404, "Task not found")
        if task.task.state != TaskState.CANCELLED:
            raise HTTPException(409, f"Task is already {task.task.state.value}")
        return TaskStatus.from_task(task)

    return app
