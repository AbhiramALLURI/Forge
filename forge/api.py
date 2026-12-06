"""HTTP entry point for the local Forge task runtime."""

from asyncio import sleep
from collections.abc import AsyncIterator
from dataclasses import asdict
from os import environ
from pathlib import Path
from time import monotonic
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from forge.execution_spec import ExecutionSpec
from forge.task_store import IdempotencyConflict, SQLiteTaskStore, StoredTask, TaskEvent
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


class EventStatus(BaseModel):
    id: int
    task_id: UUID
    type: str
    state: TaskState
    attempt_id: UUID | None
    timestamp: float


EventCursor = Annotated[int, Query(ge=0, le=2**63 - 1)]
TERMINAL_STATES = {TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELLED}
EVENT_BATCH_SIZE = 100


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

    @app.get("/v1/tasks/{task_id}/events")
    def list_events(
        task_id: UUID, after_id: EventCursor = 0,
        limit: Annotated[int, Query(ge=1, le=100)] = EVENT_BATCH_SIZE,
    ) -> list[EventStatus]:
        require_owned_task(task_id)
        return [EventStatus(**asdict(event)) for event in store.list_events(
            task_id, after_id=after_id, limit=limit
        )]

    @app.get(
        "/v1/tasks/{task_id}/events/stream",
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}}, 204: {"description": "Stream drained"}},
    )
    def stream_events(
        task_id: UUID, request: Request, after_id: EventCursor = 0,
        last_event_id: Annotated[int | None, Header(ge=0, le=2**63 - 1)] = None,
    ) -> Response:
        require_owned_task(task_id)
        cursor = last_event_id if last_event_id is not None else after_id

        def read_batch(current_id: int) -> tuple[bool, list[TaskEvent]]:
            # Read state first so a terminal decision cannot skip a newly committed event.
            task = store.get(task_id)
            finished = task is None or task.task.state in TERMINAL_STATES
            return finished, store.list_events(task_id, after_id=current_id)

        finished, events = read_batch(cursor)
        if finished and not events:
            return Response(status_code=204)

        async def generate() -> AsyncIterator[str]:
            current_id = cursor
            last_frame = monotonic()
            batch, terminal = events, finished
            while not await request.is_disconnected():
                for event in batch:
                    current_id = event.id
                    data = EventStatus(**asdict(event)).model_dump_json()
                    yield f"id: {event.id}\nevent: {event.type}\ndata: {data}\n\n"
                    last_frame = monotonic()
                if terminal and len(batch) < EVENT_BATCH_SIZE:
                    return
                if len(batch) < EVENT_BATCH_SIZE:
                    if monotonic() - last_frame >= 15:
                        yield ": keep-alive\n\n"
                        last_frame = monotonic()
                    await sleep(0.5)
                terminal, batch = await run_in_threadpool(read_batch, current_id)

        return StreamingResponse(
            generate(), media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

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
