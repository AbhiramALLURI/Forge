# Forge build log

Forge is a model-agnostic execution layer for coding agents. The agent chooses actions. Forge manages the lifecycle of the work, assigns it to workers, and will provide a controlled environment for execution. See the [engineering notes](engineering-notes.md) for the reasoning behind the design.

## Phase 0 · Scope and architecture

| Step | What we did | Why |
| --- | --- | --- |
| 1 | Chose a cloud-native coding harness for Forge. | This gives us a project focused on task execution, isolation, scheduling, and observability. A coding agent can later serve as a client of that runtime. |
| 2 | Walked through worker failure, duplicate submission, and concurrent claims. | A worker can disappear or pause during a subprocess, overload, or network delay. Durable state and explicit ownership let the system recover and reject stale updates. |
| 3 | Discussed execution policy and a shared worker's isolation boundaries. | Repository code and test commands can read files, start processes, and make network requests. The runtime needs explicit policies for those capabilities. |
| 4 | Practiced assigning work using available CPU, memory, and session slots. | Capacity is multidimensional. A worker needs sufficient resources in every required dimension before it can accept a task. |
| 5 | Chose the task lifecycle as the first implementation milestone. | It defines which state changes are valid before persistence, concurrency, and sandbox failures enter the design. Plain Python also lets us develop and run the tests without Docker. |

## Phase 1 · Task lifecycle

| Step | What we did | Why |
| --- | --- | --- |
| 6 | Introduced a UUID for each task and made new tasks start in `queued`. | Task identity stays stable across every transition. |
| 7 | Defined five states and encoded allowed transitions in [forge/tasks.py](../forge/tasks.py). | Provisioning and execution can fail independently. Keeping the rules in one place makes the model easy to inspect and test. |
| 8 | Used a frozen dataclass and returned a new snapshot from each transition. | A caller can retain the original state while using the updated snapshot. |
| 9 | Added five unit tests in [tests/test_tasks.py](../tests/test_tasks.py). | They cover distinct IDs, identity preservation, all 25 source and target pairs, and rejection of raw strings. |
| 10 | Imported the lifecycle module, tests, and README into the empty GitHub repository on `main`. | The implementation and its history now live together. All five tests passed locally and the four imported files were verified at [the import revision](https://github.com/AbhiramALLURI/Forge/commit/321f3223f4c32b376f74300cf85c6ff8283fa49b). |

### Reproduce the checkpoint

From the repository root:

```sh
python3 -m unittest discover -s tests -v
```

Trace `Task().transition_to(TaskState.PROVISIONING)` in the code. The returned snapshot retains the UUID and has the new state. The original snapshot remains queued. That explains why two workers can independently produce valid provisioning snapshots and why the database must decide which worker owns the task.

## Phase 1 · Durable storage and atomic claim

| Step | What we did | Why |
| --- | --- | --- |
| 11 | Added [SQLiteTaskStore](../forge/task_store.py) using a local database file. | We can verify persistence and concurrent claims using the Python standard library on a laptop without Docker. |
| 12 | Added task creation and lookup. | A separate store instance can recover a task's UUID, state, and assigned worker from disk. |
| 13 | Made a single conditional UPDATE move a queued task to provisioning and record the worker. | The database checks the current state at the moment of the write. The row count tells the caller whether it acquired the task. |
| 14 | Added [storage tests](../tests/test_task_store.py) for reopening the database, competing workers, missing tasks, and blank worker IDs. | The concurrent test starts two workers with separate connections and verifies one winner and durable ownership. All nine tests passed locally. |

## Phase 1 · Worker-owned transitions

| Step | What we did | Why |
| --- | --- | --- |
| 15 | Added a store operation for an assigned worker to record `running`, `completed`, or `failed`. | Progress and outcomes survive a restart. The existing state machine still defines which moves are legal. |
| 16 | Matched the task ID, worker ID, and expected state in the UPDATE. | A different worker or a delayed report from an earlier state cannot overwrite current progress. |
| 17 | Tested successful execution, failure from both active states, invalid jumps, wrong workers, and stale reports. | The tests verify both the state-machine rules and the persisted write conditions. |

## Phase 1 · Attempts and leases

| Step | What we did | Why |
| --- | --- | --- |
| 18 | Gave each successful claim a new attempt UUID and a lease that defaults to 30 seconds. | Each run has its own identity, including two runs by the same worker. |
| 19 | Added heartbeat renewal and required a live lease and matching attempt ID for state writes. | A worker that has lost its lease cannot finish or extend the old attempt. |
| 20 | Let callers claim expired active tasks again and start a fresh attempt in provisioning. | A stopped worker no longer leaves the task permanently stuck. Existing active rows from before leases are eligible for reclaim. |

Recovery currently happens when a caller tries to claim an expired task. The store keeps the latest attempt. Automatic recovery, retry limits, and attempt history are future work.

## Phase 1 · Attempt history, retry limits, and automatic recovery

| Step | What we did | Why |
| --- | --- | --- |
| 21 | Added a numbered attempt history in SQLite. A claim and its attempt row commit together. | Reassignment no longer erases the previous worker's identity or outcome. |
| 22 | Persisted a per-task retry budget of three total attempts by default. Expiry closes the attempt, and the sweep requeues the task while budget remains. | A worker can disappear without leaving the task stuck or causing unlimited retries. |
| 23 | Added a periodic recovery process. Claims now start only from queued. | The recovery transaction makes the retry decision even when no worker asks for the expired task. |

The older store kept only the latest attempt. The migration preserves that attempt when its ID is available and leaves unknown timestamps empty. Attempt numbers start with the history we can recover. The recovery process must be running against the workers' SQLite file for automatic sweeps.

## Phase 1 · Idempotent submission

| Step | What we did | Why |
| --- | --- | --- |
| 24 | Added the `submit()` operation and a unique tenant and key pair in SQLite. | Clients can retry a timed-out submission and get the original task ID. Different tenants can use the same key independently. |
| 25 | Compared a fingerprint of the JSON payload and attempt limit in the same transaction that creates the task and key mapping. | Reusing a key with changed input raises a conflict. Concurrent matching submissions create only one task, and a failed write leaves neither row behind. |



## Phase 2 · First local worker

| Step | What we did | Why |
| --- | --- | --- |
| 26 | Persisted new job payloads with submission and added an atomic claim for the oldest queued job. | A worker can find work without being given a task ID. Replaying a submission still returns the original ID. |
| 27 | Added a local worker that runs a bounded echo job and renews its lease in a heartbeat thread. | The first runnable path exercises leases independently of job duration. Unknown job types fail. |
| 28 | Saved successful job results in the same transaction that finishes the attempt. | A result survives a restart and a worker that loses its claim cannot publish it. |

Older submissions have only fingerprints. Submit a fresh demo job to use the worker.
