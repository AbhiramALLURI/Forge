# Forge engineering notes

Start with the [build log](build-log.md) to see which pieces are implemented. The current code defines the lifecycle and implements durable task creation, lookup, atomic claims, and worker-owned transitions in SQLite. The runtime flow below captures the design direction.

## From agent intent to task result

1. An agent or client asks Forge to perform a unit of work. The request carries tenant identity and enough information to describe the work and its resource needs.
2. The control plane records the task and makes it available to workers. A scheduler considers CPU, memory, and available session slots.
3. A worker claims the task, provisions an isolated workspace, and executes the permitted work.
4. Forge records the outcome and exposes task status and authorized artifacts to the caller.

| Component | Responsibility |
| --- | --- |
| Agent and model | Interpret the issue, select tools, propose edits, and decide how to respond to test feedback. |
| Control plane | Accept tasks, maintain authoritative state, and coordinate ownership and recovery. |
| Worker and sandbox | Provision a workspace, enforce execution policy, execute work, and collect results. |
| Tool registry and model adapters | Describe available capabilities, expose the tools needed for a task, and translate provider-specific interfaces at the boundary. |

## State, ownership, and retries

| Concept | Meaning in Forge |
| --- | --- |
| Task ID | Stable identity for one logical task. |
| Submission idempotency key | A caller-supplied key scoped to a tenant. Repeating the same submission should resolve to the existing task. Reusing the key with different input should yield a conflict. |
| Attempt ID | Identity for a particular execution of a task. A retry gets a fresh attempt so its ownership, logs, and outcome are traceable. |
| Atomic claim | Verify that the task is queued and record the new owner in one database operation or transaction. Only one competing worker should succeed. |
| Heartbeat and lease | A heartbeat renews a worker's time-limited claim. Expiry allows recovery even when a worker has stalled or lost connectivity. |
| Stale update rejection | A renewed or completed attempt must still hold the current claim. Check the attempt identity and lease conditions on the write so a former owner cannot overwrite the current result. |

Suppose worker A claims a task and loses connectivity while running tests. When its lease expires, a recovery policy can permit worker B to start a new attempt. If A reconnects and reports success, the store rejects its write because A no longer owns the claim. Any external side effect needs its own idempotency or deduplication mechanism because A's process might still have run.

Use a durable database as the authoritative state store. An in-memory worker loses state on restart. A queue or cache can help deliver work and speed up reads. The task record and conditional claim let workers reconcile duplicate deliveries or restarts. The current Python model treats `failed` as terminal. Retry and lease expiry semantics are future design work.

### Why the SQLite claim works

The Python state machine computes a valid queued-to-provisioning transition. SQLite commits that state and the worker ID together only if the persisted row is still queued. Two workers may both compute valid transitions, but the second write sees a row that no longer matches the condition. The caller gets the claim only after the transaction commits.

An unavailable claim returns `None` for either a missing task or one that has already moved past queued. A database error propagates to the caller so a storage failure can be handled separately. The SQLite implementation is for a local database file shared by connections on one host. The store supports time-limited claims and periodic recovery. Multi-host coordination is future work.

## Scheduling and execution boundaries

Filter workers by all required resource dimensions, then choose among eligible workers using available headroom and active sessions. A worker can have spare CPU and RAM while its session slots are full. Reserve capacity when assigning work so concurrent decisions account for the same limits. Backpressure keeps demand within system capacity by bounding admission or delaying work when no worker can take it.

The design discussion favored workspace-scoped file operations and bounded test execution. Credentials, host files, and other tenants' processes need separate access boundaries. Treat network access as an explicit capability because a subprocess can send workspace data or fetch additional code. Containers share the host kernel, so the isolation design must account for untrusted workloads across the filesystem, process visibility, credentials, network, and resource limits. The first lifecycle increment runs entirely in Python.

## AI engineering concepts connected to Forge

| Topic | How it applies |
| --- | --- |
| Model-agnostic harness | Provider adapters translate message and tool formats. Task identity, sandbox policy, and telemetry live in the runtime so switching models preserves execution semantics. |
| API, MCP, and code mode | An API exposes application operations. MCP standardizes how a client discovers and calls server capabilities. Code mode is an execution pattern where a model can compose multiple permitted calls in code. MCP tools can be made available through that pattern. |
| Tool discovery and context budgets | Use task intent and policy to select relevant capabilities, then provide the model with the matching schemas. Keep stable internal tool IDs or explicit bindings so provider naming changes are handled in the registry. |
| Agent loop and retries | A coding agent can locate relevant files, patch, test, and revise using test output. Track agent retries separately from infrastructure retries so quality failures and worker failures can be measured independently. |
| Evaluation | For the coding agent, compare issue resolution rates, steps, and cost across models or retry budgets. For Forge, measure task success, throughput, queue delay, execution latency, and cost per task under a defined workload. Track infrastructure failure modes by attempt. |

### Recall exercise

Two workers both load the same queued task. Where should Forge enforce ownership? In the database claim. Both workers can calculate a valid next state locally.

A client times out and submits the same request again. Which identifier prevents a duplicate task? The submission idempotency key. The attempt ID identifies a run after the task exists.

A worker has enough CPU and RAM but no remaining session slots. Can it accept the task? It must wait for capacity or let another eligible worker take it.

### Recording progress after a claim

The worker supplies the state it observed and the state it wants to record. The state machine rejects illegal moves. For a legal move, SQLite updates the row only if the task ID, worker ID, and expected state still match. A legal move that loses this check returns `None`. For example, a delayed provisioning failure cannot change a task that has already entered running. The worker ID identifies the assignment inside this local store. The attempt ID and a live lease are also required on each write, so SQLite can distinguish two executions even when the same worker runs both.

### How an expired attempt is recovered

The store takes SQLite's write lock before reading its clock, so time spent waiting for the lock cannot extend an expired lease. A heartbeat renews a lease only while it is live. At the expiry timestamp the attempt loses permission to update the task. The recovery sweep closes the attempt as expired and either requeues the task or fails it when its budget is used up. A worker claims requeued work with a fresh UUID. The recovery sweep applies the retry policy, and normal worker transitions continue to use the state machine. Terminal rows keep their attempt ID and release the lease.

A lease controls whose writes the store accepts. An expired worker process can still be running. External side effects need their own deduplication. The local clock is injectable so tests can exercise the expiry boundary without sleeping.

### Why attempt history and recovery share a transaction

A task row answers what is happening now. Attempt rows explain how it got there. The sweep checks deadlines under SQLite's write lock, closes the expired attempt, and changes the task state in the same transaction. Two sweeps cannot both close the same attempt. A heartbeat that renewed the lease before the sweep acquired the lock keeps the task active. A worker-reported failure closes the task immediately. Only lease expiry uses the automatic retry budget.

### Idempotency covers submission retries

The client picks the key and sends it again if the submission response is lost. SQLite scopes the key to a tenant. The store hashes the JSON payload with sorted keys and includes the attempt limit because it affects execution. A matching retry returns the original task ID regardless of its current state. Task creation and key registration commit together. The attempt ID still identifies each worker run, including runs started after lease recovery.

The store accepts tenant identity from its caller. A future API will need to supply that identity from its authentication layer.

### The first worker execution loop

Submission saves the job payload with the task and key. The worker claims the oldest queued task with a stored job in one SQLite write transaction, then enters running. A heartbeat thread renews the lease while the echo job waits. If renewal fails, the worker stops the demo and recovery can requeue it when the lease expires. The terminal write checks the current attempt and live lease again, so a worker cannot publish a stale result.

The worker supports a built-in echo handler and runs on the SQLite host. It provides an end-to-end example of execution, lease renewal, and result persistence before Forge adds sandbox provisioning or agent integrations.
