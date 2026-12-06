# Forge

Forge is the execution layer for coding agents. Forge currently defines the task lifecycle and supports durable task creation, atomic claims, attempt IDs, renewable leases, attempt history, and periodic recovery through SQLite.

## Run the tests

From this directory, run:

```sh
python3 -m unittest discover -s tests -v
```

## Walk through the model

Start with `forge/tasks.py`. A submitted task starts queued and keeps its ID as it changes state. Provisioning and execution can each fail.

| Current state | Allowed next states |
|---|---|
| Queued | Provisioning |
| Provisioning | Running, Failed |
| Running | Completed, Failed |
| Completed | None |
| Failed | None |

Each transition returns a new snapshot of the task. This lets callers reason about the old and new states separately. Check `tests/test_tasks.py` to see all 25 state pairs exercised.

## Try a durable claim

Run from the repository root with Python 3.10 or newer.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from forge.task_store import SQLiteTaskStore
from forge.tasks import TaskState

with TemporaryDirectory() as directory:
    path = Path(directory) / "forge.sqlite3"
    store = SQLiteTaskStore(path)
    task = store.create()
    claim = store.claim(task.id, "worker-a")
    print(claim)
    store.heartbeat(task.id, "worker-a", claim.attempt_id)
    print(SQLiteTaskStore(path).get(task.id))
    print(store.claim(task.id, "worker-b"))  # None
    store.transition(
        task.id, "worker-a", TaskState.PROVISIONING, TaskState.RUNNING,
        attempt_id=claim.attempt_id,
    )
    store.transition(
        task.id, "worker-a", TaskState.RUNNING, TaskState.COMPLETED,
        attempt_id=claim.attempt_id,
    )
    print(SQLiteTaskStore(path).get(task.id))
```

## Submit a task with an idempotency key

With a `SQLiteTaskStore` instance:

```python
task_id = store.submit("tenant-a", "request-1", {"job": "example"}, max_attempts=3)
assert store.submit("tenant-a", "request-1", {"job": "example"}) == task_id
```

Use the same tenant, key, and request when retrying a submission. Reusing the key for a different payload or attempt limit raises `IdempotencyConflict`. New submissions store both a request fingerprint and the job payload. Tasks created with `create()` and submissions made before payload storage remain available through the task store. The worker selects queued tasks with stored payloads.

## Run a job through the local worker

From the repository root, submit an echo job, run one worker iteration, and inspect the saved result:

```sh
python3 - <<'PY'
from pathlib import Path
from uuid import uuid4
from forge.task_store import SQLiteTaskStore

store = SQLiteTaskStore(Path("forge.sqlite3"))
print(store.submit("demo", str(uuid4()), {
    "job": "echo", "message": "hello Forge", "delay_seconds": 1,
}))
PY
python3 -m forge.worker ./forge.sqlite3 worker-a --once
```

Open the store and call `store.get(task_id).result` using the printed UUID. The worker supports an echo job with an optional delay from zero to 60 seconds. Omit `--once` to keep polling. The default heartbeat interval is five seconds on a 30-second lease. Run the recovery process separately when testing worker loss.

## Run automatic recovery

Start the recovery process against the same local SQLite file your workers use:

```sh
python3 -m forge.recovery ./forge.sqlite3 --interval 5
```

The process checks immediately and then every five seconds by default. It requeues tasks whose lease expired, up to the task's attempt limit. Set the limit with `store.create(max_attempts=3)`. Three total attempts is the default. Use `store.list_attempts(task.id)` to see the ordered history, or `store.recover_expired()` for a single sweep. Stop the process with Ctrl+C.

See the [build log](docs/build-log.md) for the implementation history and the [engineering notes](docs/engineering-notes.md) for the runtime design.

## Run the local task API

From the repository root, install the dependencies and start the API on loopback:

```sh
python3 -m pip install -r requirements.txt
python3 -m uvicorn forge.api:create_app --factory --host 127.0.0.1 --port 8000
```

The API defaults to `./forge.sqlite3` and the `local` tenant. Set
`FORGE_DATABASE` and `FORGE_TENANT` to override these values. The API is
intended for trusted local clients. Run the worker and recovery process in
separate terminals against the same database:

```sh
python3 -m forge.worker ./forge.sqlite3 worker-a
python3 -m forge.recovery ./forge.sqlite3
```

Submit an echo task. The response contains a `task_id` and a `Location` header.
Use a new idempotency key for each new task.

```sh
curl -i http://127.0.0.1:8000/v1/tasks \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: echo-demo-1' \
  -d '{"payload":{"job":"echo","message":"hello Forge","delay_seconds":10}}'
```

To queue a Docker report job, use
`{"payload":{"job":"sandbox","workload":"report","arguments":[]}}`.
The worker needs Docker and the report image for this workload.

| Method and path | Behavior |
|---|---|
| `POST /v1/tasks` | Queues a job and returns HTTP 202. An identical replay returns the same task ID. A changed request with the same key returns HTTP 409. |
| `GET /v1/tasks/{task_id}` | Returns the current state and any saved result or failure reason. |
| `GET /v1/tasks/{task_id}/attempts` | Returns attempt history in order. |
| `POST /v1/tasks/{task_id}/cancel` | Records cancellation and returns the current state. Repeated cancellation succeeds. Completed and failed tasks return HTTP 409. A running worker observes cancellation on its next heartbeat. |

Interactive API documentation is available at `http://127.0.0.1:8000/docs`.

## Follow task events

Restart the API, worker, and recovery process on the updated code to record
lifecycle events. Existing databases gain the events table on startup.
Event history begins with changes recorded by the updated runtime.

Submit an echo job with a delay and copy its task ID. Stream its lifecycle
with curl (the `-N` flag displays frames as they arrive):

```sh
TASK_ID='<task UUID>'
EVENTS="http://127.0.0.1:8000/v1/tasks/$TASK_ID/events"
curl -N "$EVENTS/stream"
```

The stream replays saved events, then follows new events until the task
finishes. Events carry a database-wide ID, the task and attempt IDs, the
lifecycle state, and a Unix timestamp in seconds. IDs can have gaps within
a task. Use the last processed ID to reconnect:

```sh
LAST_ID='<last event ID>'
curl -N -H "Last-Event-ID: $LAST_ID" "$EVENTS/stream"
curl "$EVENTS?after_id=$LAST_ID&limit=100"
```

The stream also accepts `after_id` as an initial cursor. The header takes
precedence when both are supplied. A finished task with no later events
returns HTTP 204 from the stream endpoint.

## Run the sample Python test workload

Build the image locally, then run the API and worker from this branch
against the same database.

```sh
docker build -t forge-python-tests:dev workloads/python-tests
python3 -m forge.worker ./forge.sqlite3 worker-a
```

Submit a passing job. Change the argument to `fail` and use a fresh
idempotency key to add a deliberate assertion failure.

```sh
curl -fsS http://127.0.0.1:8000/v1/tasks \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: python-tests-$(date +%s)" \
  -d '{"payload":{"job":"sandbox","workload":"python-tests","arguments":["pass"]}}'
```

The task status includes `result.exit_code` and `result.log_path` for
a normal container exit, including a failing test. The log is on the
worker's filesystem. The report workload also returns `result.report_path`
when it produces a report. Each attempt gets its own log and output
directory. The sample workload uses the tests baked into its image.
