# Forge

Forge is the execution layer for coding agents. Forge currently defines the task lifecycle and supports durable task creation, atomic claims, attempt IDs, renewable leases, and worker-owned state transitions through SQLite.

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

See the [build log](docs/build-log.md) for the implementation history and the [engineering notes](docs/engineering-notes.md) for the runtime design.
