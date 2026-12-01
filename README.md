# Forge

Forge is the execution layer for coding agents. This first increment defines the task lifecycle in plain Python.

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

The next increment will persist tasks. When workers eventually claim queued tasks concurrently, the repository will need an atomic conditional update. Two callers can both hold a valid queued snapshot, so the state machine alone cannot decide which caller owns the claim.
