# Task lifecycle tracing

The head records scheduling decisions. A worker records the start response and
the report it sends. Together they distinguish a handler running twice from
the head accepting two results.

## Capture a task

Build the binaries from the repository root.

```sh
cargo build --locked -p mini-ray-head -p mini-ray-worker
cargo build --locked -p mini-ray-client --example add_one
```

Run the head and worker in separate terminals. Choose fresh log filenames for
each run. Both binaries use the `RUST_LOG` filter and write JSON lines to stderr.

```sh
RUST_LOG=mini_ray::lifecycle=info target/debug/mini-ray-head 2>head.jsonl
```

```sh
RUST_LOG=mini_ray::lifecycle=info target/debug/mini-ray-worker 2>worker.jsonl
```

Run `target/debug/examples/add_one` in another terminal. On a healthy idle
worker it prints `42`. The lifecycle events omit arguments, results and handler
error text. Leave `RUST_LOG` unset to suppress these info events or use
`RUST_LOG=off` to disable logging. Library callers supply their own subscriber.

The head writes lifecycle events to stderr while holding its state lock. A
slow or blocked log reader can therefore delay scheduling and heartbeats. Write
to a local file as above, or drain the pipe promptly.

To inspect one task, take its `task_id` from a `leased` event. With `jq` installed,
replace `TASK_ID` below with that value.

```sh
jq -c --arg id 'TASK_ID' 'select(.fields.task_id == $id) | .fields' head.jsonl worker.jsonl
```

## Read the records

Use `fields.source` and `fields.event`. Within one head lifetime, group by
`task_id` and match `assignment_id` across the two logs. A new grant gets a new
assignment even if `worker_id` and `attempt` repeat. Attempts start at zero.
Actor calls also carry `actor_id` and `actor_sequence`. The sequence is an optional
lease field, so an older head can omit it. File order across processes and
wall-clock timestamps alone cannot establish ownership.

| Decision | Head events | Worker events |
| --- | --- | --- |
| Register | None | `register_timeout` identifies a worker that gave up before taking any work. |
| Assign or transfer | `leased`. A `stolen` event connects `old_worker_id` and `old_assignment_id` to `new_worker_id` and `assignment_id`. | `poll_timeout` identifies a worker whose poll reply never arrived. Otherwise the worker must obtain a start acknowledgement. |
| Start | `started`, `start_repeated`, `start_rejected` | `start_acknowledged`, `start_rejected`, `start_error`, `start_timeout` |
| Fetch inputs | None | `fetch_timeout` names the input in `object_id`. |
| Finish or fail | `completed`, `failure_reported`, `failed` | `report_completion` or `report_failure`, then `report_accepted`, `report_rejected`, `report_error` or `report_timeout` |
| Lose ownership | `worker_expired` identifies the worker. `lease_expired` identifies each lost grant. Explicit removal emits `lease_released`. | `unregister_timeout` identifies a worker that stopped waiting for cleanup. An isolated worker can keep executing. |
| Retry | `retry_scheduled` identifies the old grant and `next_attempt`. Look for a new `leased` event with that attempt. | The replacement reports under its own grant. |
| Reject a report | `completion_rejected`, `failure_rejected` or `output_rejected` | `report_rejected` indicates a failed precondition. A transport error leaves the outcome uncertain. |

On `report_timeout`, use the preceding `report_completion` or `report_failure`
for the same assignment to identify the RPC. Check the head events for
`completed` or `failure_reported` before concluding that the report was lost.
If the lease was still outstanding, look for `lease_released` or `lease_expired`.

A worker can log `start_timeout` even when the head logged `started` for
the same assignment. The worker received no acknowledgement by its
deadline and skipped the handler. Look for `lease_released` or
`lease_expired` on the head to confirm recovery.

After a `fetch_timeout` the handler does not run. Expect `report_failure` from
the same worker for that assignment, then `retry_scheduled` or `failed` on the
head. The worker stays registered.

A `poll_timeout` event has only a `worker_id`, because the worker never saw
which tasks it was given. Match it to the head's `leased` events for that worker.

A `register_timeout` event also has only a `worker_id`. The worker never
polled, so the head has no `leased` events for it. If the head had accepted
the registration, `worker_expired` follows without any `lease_expired`.

An `unregister_timeout` event also identifies the worker by `worker_id`.
Look for `lease_released` on the head if it processed the request, or
`worker_expired` and `lease_expired` if heartbeat expiry released the work.
The worker can return an earlier error even when cleanup timed out.

For a rejection, `assignment_id` identifies the submitted grant. Look up
its attempt on the matching `leased` event. The head includes its own
`current_attempt` and `current_assignment_id` when available. After a terminal
failure or completion these fields describe the task's last grant, which can be
the rejected one. They do not mean that the grant is still active. A pending task that
fails because of a dependency may have no worker or assignment.

## Reproduce heartbeat loss

```sh
cargo test --locked -p mini-ray-worker --test lifecycle
```

The tests use in-process gRPC on loopback with a dedicated JSON subscriber.
They compare fields and IDs. On failure the test prints the retained trace
path. To run only the overlap case, append
`live_worker_loses_heartbeats -- --exact` to the command.

1. `live_worker_loses_heartbeats` waits for A's handler to increment a shared
   counter and block. The fixture sends an acknowledged heartbeat RPC on
   behalf of A every second for 12 seconds. The lease must outlive the
   10-second timeout. The fixture then stops the heartbeats. A stays alive.
2. The test waits for the head's background `lease_expired` event before
   registering B. Polling any earlier could trigger cleanup itself.
3. B starts the same task on attempt 1 with a fresh assignment. Both handlers
   are now blocked and the counter is 2. The test injects a failure for A's
   old grant and checks that the head rejects it while B owns the task.
4. B publishes its result. A is released and sends its own late completion.
   The head rejects it and the client still reads B's value.

The regression normally takes about 22 seconds with the default expiry
timeout. It models missing heartbeats while other RPCs work. It does not
simulate a full network partition. The [process-death test](architecture.md#worker-process-recovery)
covers a different failure.

**Operational consequence.** A missed heartbeat cannot establish that a
handler stopped. The head protects the stored result, but both attempts can
perform external effects. For operations that must take effect once, use a
stable operation ID and deduplicate at the destination across retries.

The same suite checks transfer and terminal failure in
`stolen_lease_links_both_grants_and_terminal_failure` and checks two successive
actor calls in `actor_sequence_survives_the_wire`.
