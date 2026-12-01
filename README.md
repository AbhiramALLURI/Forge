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
