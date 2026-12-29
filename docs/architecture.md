# mini-ray Architecture

mini-ray is an educational Ray-like runtime. The implementation is intentionally small: one head service owns scheduling metadata and an in-memory object store, while workers poll the head for leases and execute registered Rust handlers.

The [capability matrix](capability-evidence.md) connects scheduling and recovery
guarantees to their tests and identifies gaps in coverage. Use the
[learning entry template](capability-evidence.md#learning-entry-template) to
record a failure and the evidence for its repair.

## Components

- `mini-ray-client`: submits tasks, creates actors, calls actor methods, and reads objects from the head.
- `mini-ray-head`: exposes the gRPC API, owns the scheduler, actor metadata, actor-task lease metadata, and the in-memory object store.
- `mini-ray-scheduler`: tracks task state, dependency readiness, worker leases, retries, actor ordering, and object reference metadata.
- `mini-ray-worker`: registers task and actor handlers, polls leases, executes work, and reports completion or failure.
- `mini-ray-runtime`: stores task handlers, actor constructors, actor methods, and per-worker actor instances.

## Task Lifecycle

Tasks start as `Pending` when one or more dependencies are unavailable, otherwise they enter `Ready`. A worker polling the head can lease ready tasks up to its available capacity. Leased tasks move through:

```text
Pending -> Ready -> Leased -> Running -> Finished
                           \-> Failed
```

Every lease gets a fresh assignment ID, including work stolen before execution. The worker calls `StartTask` and waits for acceptance before fetching inputs or running a handler. The scheduler only steals queued leases. If the acknowledgement is lost, repeating `StartTask` for the same running task, worker and assignment succeeds without changing state. The worker must dispatch the handler only once for that assignment. A stale or terminal assignment cannot start.

A completion or failure must match the running worker, task and assignment. The head also checks the declared output ID before storing any bytes. Once a report succeeds, the head rejects duplicates and stale reports with `FAILED_PRECONDITION`. They cannot replace output bytes, consume another retry or release dependencies again. Upgrade the head and workers together because older workers omit this handshake.

Failed tasks retry until `max_retries` is exhausted. A terminal failure propagates to pending consumers of a missing output and to later consumers while the failure record exists. Supplying the object explicitly allows new consumers to use it. Already failed tasks stay terminal. Worker expiry can trigger retries even if a disconnected handler is still running, so external side effects can occur more than once.

## Worker Execution

Workers request up to `poll_capacity` leases, bounded by configured slots.

Stateless task leases execute concurrently:

- each lease gets a cloned head client
- each lease uses a cloned task registry
- handler execution runs through `tokio::task::spawn_blocking`

Actor method leases are intentionally not spawned onto the stateless path. They execute through the worker's `ActorInstanceStore`, preserving a single mutable actor instance per actor id on that worker.

Workers track in-flight stateless tasks and actor methods with a shared counter. They also track leases accepted from the head but not yet started as a local `queued` count. The worker run loop sends heartbeats from a separate async task, so long-running task execution does not prevent the head from seeing current load counts.

## Task lifecycle tracing

Use [task lifecycle tracing](lifecycle-tracing.md) to correlate scheduler
decisions with worker reports across steals and retries. The
[heartbeat-loss experiment](lifecycle-tracing.md#reproduce-heartbeat-loss)
keeps the old handler alive while a replacement executes the same task.

## Worker process recovery

Run the separate-process regression from the repository root. It also runs in
`cargo test --workspace` and normally takes about 11 seconds.

```sh
cargo test --locked -p mini-ray-worker --lib process_recovery::worker_death -- --exact
```

The test starts the head service and a worker fixture in separate child
processes on loopback. The fixture uses the worker's polling and execution
paths with controlled handlers. The test waits for the lease records, handler
entry and an acknowledged heartbeat with three running and two queued tasks.
The worker keeps sending heartbeats every second while its handlers block, so
only its death can stop them. The test then kills it without unregistering it.

The client waits for the task with zero retries to report heartbeat expiry.
Only then does the test start the replacement. This ordering exercises the
head's background cleanup loop because worker polls can also trigger cleanup.

| Work at the time of death | Expected result |
| --- | --- |
| Queued task with one retry | Only the replacement runs its handler. |
| Running task with one retry | Both workers enter the handler. The replacement publishes the result. |
| Running task with zero retries | The client receives a terminal producer error. |
| Interrupted counter with one restart | A counter previously changed from 10 to 15 is rebuilt from 10. Adding 3 returns 13. |
| Counter with zero restarts | Its leased and pending calls fail, and the head rejects new calls. |

For every retry the test checks the same task and output IDs, a different
worker and assignment, and an attempt increase from zero to one. On failure
the test prints the directory containing child logs and lease records. On
success it removes that directory. The test keeps the head alive throughout.
It does not cover a live handler losing heartbeats, durable recovery or
exactly-once external effects.

## Memory and Disk Pressure

Workers include execution load and best-effort memory and disk usage in heartbeats:

- running task count
- queued task count
- memory used bytes
- memory total bytes
- memory pressure
- disk used bytes
- disk total bytes
- disk pressure

Pressure levels are `Unknown`, `Low`, `Moderate`, `High`, and `Critical`. The worker derives pressure from used/total ratios:

```text
< 70%  -> Low
>= 70% -> Moderate
>= 85% -> High
>= 95% -> Critical
```

The scheduler stores the latest resource usage for each worker. Workers reporting `High` or `Critical` memory or disk pressure do not receive new leases, even if they still have free execution slots. This keeps CPU slot availability separate from memory/disk safety.

Sampling is intentionally lightweight and best effort:

- Linux memory is read from `/proc/meminfo`.
- macOS memory is read from `sysctl` and `vm_stat`.
- Disk capacity is read with `df -Pk` for the worker's configured pressure path.

If sampling fails, the worker reports `Unknown`, which does not block leases.

## Actor Execution

Actors are single-threaded and ordered.

The head assigns each actor method an actor-wide sequence number when the method is submitted. The scheduler only leases an actor method when:

- dependencies are ready
- placement matches the actor owner worker, if one exists
- no same-actor method is currently `Leased` or `Running`
- no lower-sequence same-actor method is still nonterminal

Lower-sequence actor methods stop blocking later methods only after reaching `Finished` or `Failed`.

The first worker to lease an actor method becomes the actor owner. The scheduler checks the current owner at lease time, including for calls queued before placement or recovery. The head serializes submission, leasing and worker recovery under one lock. An actor with restart budget left can be reconstructed from its constructor inputs on another worker. In-memory mutations from the lost worker are gone.

## Object Ownership and Reference Tracking

mini-ray tracks object metadata in the scheduler:

- `available`: whether object data is known to exist in the object store
- `ref_count`: how many active task inputs and live actor constructor inputs reference the object

When a task is submitted, each dependency increments that object's internal reference count. When the task reaches a terminal state, those dependency references are released. The head retains a separate reference for each constructor input from actor creation through idle periods and restarts. Permanent actor failure releases it. There is no explicit actor deletion API.

Completed task outputs become available objects. A completed output is eligible for deletion only when its internal reference count is zero. This prevents deleting a producer output while an active downstream task still depends on it.

This is Ray-like for task dependency ownership, but it is not complete Ray-style distributed reference counting yet. Client-held `ObjectRef`s are not tracked because mini-ray has no protocol for clients or workers to report reference creation and drop events back to the head.

## Metadata Cleanup

The head exposes an internal cleanup hook:

```rust
cleanup_terminal_metadata(retain_terminal_tasks)
```

Cleanup removes old terminal task records and actor-task lease metadata. For finished tasks, it also removes the output object from the object store when its internal reference count reaches zero.

Cleanup deliberately keeps terminal producer metadata when its output is still referenced by active work. This preserves enough ownership information to clean the object once downstream tasks finish.

Failed task records are retained until cleanup so `get_object` can report producer failure for missing outputs. After failed task metadata is cleaned, that failure provenance is no longer available.

## Current Limitations

- The object store is centralized and in-memory.
- Client-held `ObjectRef`s are not reference-counted.
- There is no object spilling, lineage reconstruction, or durable recovery.
- Cleanup is explicit; there is no automatic background retention policy yet.
- Worker heartbeat payloads report real `running` and local `queued` counts.
- Actor restart behavior exists but is still intentionally simple.
