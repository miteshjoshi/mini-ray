# Scheduling and recovery evidence

Use this matrix alongside the [runtime architecture](architecture.md). **Verified** means the named check passed under the stated conditions. **Implemented** means the code path exists but the stated scenario still needs a test. **Planned** identifies a proposed experiment.

## What changed since the original verification?

On **2026-10-10**, 83 workspace tests passed at [`e9b2ea6`][old]. That historical run covered [expiry without another poll][old-expiry] and [stealing after a manual transition to `Running`][old-steal]. The [protocol][old-proto] had no `StartTask` acknowledgement. The [worker tests][old-worker] ran in one process, leaving recovery after abrupt process death unverified.

On 2026-12-24 the in-process gRPC probe [`running_work_can_be_stolen`](specular-review/2026-12-24/routing.rs#L205) exposed an [implementation defect at `1e92c09`](specular-review/2026-12-24/analysis-report.md#findings-in-recommended-repair-order). A second worker ran a handler that had already started on the first. The scheduler excluded `Running` tasks, but the head still saw a queued lease. The [fix at `7dfde3f`][fix] requires the head to accept `StartTask` before dispatch.

## Verified behavior

**2026-12-29 · [`ead65e8`][current] · 160 Rust tests passed locally** with `cargo test --workspace --locked`. This date and revision apply to the first table. Local checks call the scheduler or head directly. In-process gRPC checks use loopback within one process. Separate-process checks run the head and worker fixtures in different processes on one host.

| Guarantee | Evidence | Assumptions and limits | Revisit when |
| --- | --- | --- | --- |
| The head requeues an expired lease without another worker poll if the task has a retry left. | Local · [`liveness_loop_expires_workers_without_poll_requests`][expiry] | The head loop runs with a shortened interval and an artificially aged heartbeat. The task has one retry. With none left, expiry fails it. This isolates the timer decision. | Cleanup moves or its cadence changes. |
| Ordinary stealing skips a running task and can take a queued lease. | Local · [`idle_worker_steals_queued_not_running_task`][steal] | The test calls `mark_running` directly. It bypasses the worker. | Lease selection or task states change. |
| A second worker cannot steal either of two running handlers. The original worker skips a queued lease stolen before start. | In-process gRPC · [`running_work_cannot_be_stolen`][running] and [`worker_skips_a_lease_stolen_before_start`][queued] | Two healthy workers use the start handshake. No heartbeat expires. | Start acknowledgement or dispatch order changes. |
| An old assignment cannot publish a result or fail the current task, even after ownership returns to the same worker. | Local · [`stale_reports_cannot_replace_a_same_worker_retry`][retry] and [`returning_to_the_same_worker_does_not_revive_an_old_assignment`][transfer] | Direct calls inject stale reports across retries and transfers from A to B and back. Rejecting a report cannot undo a handler's external effects. | Assignment IDs, reporting or retry accounting change. |
| After a worker dies, a replacement completes both running and unstarted work with fresh assignments if each task has a retry left. A task with zero retries returns a terminal failure. | Separate-process · [`process_recovery::worker_death`][death] | Recovered tasks have one retry, the client default. A retried handler runs again from the start, so its external effects can happen twice. The head stays alive through one kill. The replacement starts only after the client observes expiry. | Heartbeats, background expiry or retry budgets change. |
| An actor with a restart left is rebuilt from its constructor inputs. With zero restarts, the `create_actor` default, outstanding calls fail and new calls are rejected. | Separate-process · [`process_recovery::worker_death`][death] | The recovered actor has one restart, set through `create_actor_with_restarts`, and its interrupted call has one retry. The head retains constructor input 10. The old value was 15. Adding 3 after reconstruction returns 13. Prior mutations are lost. | Constructor retention, restart policy or checkpointing changes. |

The last two rows share **one test**. The test covers death before start acknowledgement and during execution. The interval between acknowledgement and handler entry remains untested. See the [reproduction command and process sequence](architecture.md#worker-process-recovery).

### Live-worker heartbeat loss and tracing

**2026-12-30 · [`4e1e727`][tracing] · 163 Rust tests passed locally** with
`cargo test --workspace --locked`. All three checks use in-process gRPC.
See the [trace guide](lifecycle-tracing.md) for the command and event fields.

| Guarantee | Evidence | Assumptions and limits | Revisit when |
| --- | --- | --- | --- |
| The replacement's output survives both a stale failure and a late completion. | [`live_worker_loses_heartbeats`][overlap] | The lease survives 12 seconds of heartbeats with a 10-second timeout. Once heartbeats stop, other RPCs still work. Both handlers increment the counter. | Expiry, retry or report validation changes. |
| A steal links both owners and grants through the terminal failure. | [`stolen_lease_links_both_grants_and_terminal_failure`][stolen] | A missing handler triggers failure with zero retries. | Stealing or report handling changes. |
| The head and worker record the same actor sequence and assignment. | [`actor_sequence_survives_the_wire`][actor-trace] | Two consecutive calls use the updated lease format. | The protocol or actor sequencing changes. |

**Why the renewal check matters.** On 2026-12-30, a local in-process gRPC
experiment changed only `Scheduler::heartbeat_with_resources` in a scratch
copy of `4e1e727`. The head still acknowledged heartbeats but skipped the
`last_heartbeat` update. The [earlier test][early-heartbeat] passed because
both heartbeats arrived near registration. The revised test failed at
the renewal assertion. The trace showed `lease_expired` while heartbeats
were still arriving. Repeat this check if the timeout or heartbeat cadence
changes.

The experiment in [#5][loss] rules out treating expiry as proof that the
old handler stopped. Keep the assignment checks for stored results and
deduplicate external effects at their destination when needed.

### Retry and restart exhaustion after two deaths

**2026-12-30 · [`1b683e9`][budgets] · 164 Rust tests passed locally** with
`cargo test --workspace --locked --quiet`. The separate-process test
[`process_recovery::second_worker_death`][twice] for [#6][second] also passed
three concurrent runs. See the [reproduction command](architecture.md#two-successive-worker-deaths).

| Guarantee | Evidence | Assumptions and limits | Revisit when |
| --- | --- | --- | --- |
| The task fails after its only retry dies. | The handler runs once per killed worker. The replacement receives attempt 1 with the original task and output IDs and a fresh assignment. A third worker leases only a fresh task, then polls an empty queue. | The client observes each expiry before the next worker polls. The head stays alive. | Retry accounting or expiry changes. |
| The actor fails after its only restart dies. | The interrupted method sees 15 on the original and 10 on the replacement. Both outstanding calls report restart exhaustion. A new call is rejected. | The method has two retries, leaving one available at the second death. | Reconstruction, restart accounting or call ordering changes. |

Two independent changes in a scratch copy made the test fail. Removing
the attempt increment in [`Scheduler::release_worker`][attempt-increment]
left the replacement at attempt 0. Removing the restart increment in
[`HeadState::recover_actors`][restart-increment] left the interrupted
call without a terminal failure after the second expiry.

### Lost start acknowledgements and scheduler trace replay

On 2026-12-30, [eight Rust traces](../.specular-lite/scheduler-4c682e7/harness/trace-coverage.md)
matched the bounded scheduler model. The [report checks](../.specular-lite/scheduler-4c682e7/traces/report_boundaries.ndjson)
cover rejection of another task’s output ID and terminal failure after the
last retry. In two loopback gRPC
cases, the head accepted `StartTask` and the harness returned `UNAVAILABLE`
instead of the acknowledgement. [Worker::execute_leases][worker] skipped
the handler. The worker unregistered and returned the error. With one retry,
the replacement ran attempt 1 once and returned 41. With zero retries,
the client-facing object lookup failed and the next poll was empty.

Both cases also run in `cargo test --workspace` as
[`lost_start_ack_retries_on_another_worker` and `lost_start_ack_without_retries_fails_the_task`](../crates/mini-ray-worker/tests/lost_start_ack.rs).
These in-process gRPC tests failed in a scratch copy where the worker ran the
handler despite the error. The other workspace tests passed with that defect.
[Trace replay](../.specular-lite/scheduler-4c682e7/harness/INSTRUMENTATION.md)
is a manual check. Rerun it when scheduler transitions change.

### Lost start acknowledgements and failed unregister

On 2026-12-30, [`lost_start_ack_and_failed_unregister_recover_on_heartbeat_expiry`](../crates/mini-ray-worker/tests/lost_start_ack.rs)
passed locally in about 11 seconds, including three concurrent runs.
Run the loopback cases with
`cargo test --locked -p mini-ray-worker --test lost_start_ack`.

The production head accepted two starts and a real worker heartbeat.
The proxy returned `UNAVAILABLE` for both start replies and rejected
`UnregisterWorker` before it reached the head. The worker exited its run
loop without entering either handler. Both outputs were initially pending.

The client used only `GetObject` until the zero-retry task failed with
`worker heartbeat expired`. This ordering matters because `PollTask` also
triggers cleanup. Only then did a replacement poll. It ran the other task
once at attempt 1 with the original task and output IDs and a new assignment,
returned 41, and found the queue empty on its next poll.

Two changes in a scratch copy each caused the test to fail. Disabling the
background loop left the client waiting until its 20-second timeout.
Forwarding unregister and dropping only its reply failed the zero-retry
task immediately with `worker unregistered`.

A third change removed `heartbeat_handle.abort()` from [`Worker::run`][worker-run],
so the stopped worker kept sending heartbeats and never expired. Only this
test failed, at its 20-second wait. The other 166 workspace tests passed
with that defect.

### Stalled start acknowledgements

On 2026-12-30, the [loopback proxy](../crates/mini-ray-worker/tests/lost_start_ack.rs)
forwarded a start to the production head and held the accepted reply open.
With the worker from `06370bc`, both unregister scenarios reached the
12-second test limit with one accepted start, 12 heartbeats and zero
handler calls. The worker kept renewing the lease while waiting for the reply.

All 171 workspace tests passed locally after adding the [start deadline](architecture.md#task-lifecycle).
The four new cases also passed in three concurrent runs. Reproduce them
with `cargo test --locked -p mini-ray-worker --test lost_start_ack stalled_start_ack`.

- With successful unregister, a replacement ran the task once at attempt 1
  with a new assignment. With zero retries, the task failed and no handler ran.
- When the proxy rejected unregister, the worker skipped the rest of the batch. The queued
  zero-retry task failed from background heartbeat expiry before another
  worker polled. The replacement then completed the stalled task once.
- With a one-second deadline, a heartbeat showed one running handler and
  zero queued leases after the second start timed out. The first handler
  completed on the original worker and the second ran on the replacement.

These tests stall a single RPC while the head and heartbeat channel remain
available. They do not bound handler execution, reporting, or worker shutdown.

### Stalled poll replies

On 2026-12-30, the same proxy let the production head lease a task and then
held the `PollTask` reply open. At `39f6aea` the task had not run after
20 seconds. The worker kept sending heartbeats, and a healthy worker could not
take the task because stealing skips workers that hold a single lease.

The worker now [limits each poll](architecture.md#task-lifecycle). Reproduce
the three cases with
`cargo test --locked -p mini-ray-worker --test lost_start_ack stalled_poll_reply`.

- With successful unregister, a replacement ran the task once at attempt 1
  with a new assignment.
- With a one-second limit, a healthy worker that was already polling
  completed the task within four seconds.
- When the proxy rejected unregister, background heartbeat expiry failed the
  zero-retry task before another worker polled. The replacement then
  completed the other task once.

### Stalled completion and failure reports

On 2026-12-31, the [report tests](../crates/mini-ray-worker/tests/report_timeouts/mod.rs)
reproduced a hang on `9823042` for both `CompleteTask` and `FailTask`.
With two reports in flight, the worker was still waiting after 12 seconds
and 12 heartbeats. This happened both before delivery and after the head
had accepted the reports.

All 179 workspace tests passed locally after the fix. The five new cases
also passed in three concurrent runs. Reproduce the [deadline checks](architecture.md#task-lifecycle) with
`cargo test --locked -p mini-ray-worker --test lost_start_ack report_timeouts`.

- **Before delivery**, the proxy held both reports and rejected unregister.
  At the default five-second deadline the worker stopped renewing the leases.
  The zero-retry task failed from background expiry before the replacement
  polled. The replacement received attempt 1 with a fresh assignment and
  returned 41. A handler can therefore run again after producing a result.
- **After acceptance**, the proxy withheld both replies. With a one-second
  deadline the worker unregistered. Committed outputs remained 17 and the
  replacement received no work. Accepted failures preserved the original
  zero-retry error and scheduled exactly one retry for the other task.
  In all four loopback cases the worker sent one report per assignment.
- **Actor coverage** used a separate worker process running `Counter.increment` with
  `--task-report-timeout-ms 1000`. The head applied the completion. The
  worker traced `report_timeout` with the actor ID and exited with a
  transport error. The client still read 13.

The proxy isolates the report RPC while heartbeats can reach the head.
These checks do not bound handler execution or unregister.

### Stalled input fetches

On 2027-01-01, a probe on `f547aeb` stalled one worker's `GetObject` request.
The worker kept sending heartbeats for the full 25 seconds and never ran the
handler. A healthy worker that joined after three seconds never received
the task.

The [fetch tests](../crates/mini-ray-worker/tests/fetch_timeouts/mod.rs) stall the
first fetch of one input. All 183 workspace tests passed locally after the fix.
Reproduce the four cases with
`cargo test --locked -p mini-ray-worker --test lost_start_ack fetch_timeouts`.

- **Zero retries**, at the default limit: the task failed with the fetch
  error. Another task in the same batch completed, and the same worker then
  ran a new task using the input that had stalled.
- **One retry**, with a one-second limit: attempt 1 ran on the same worker under
  a new assignment. The handler ran once.
- **Actor argument**: the call failed without running. The next call
  returned 18 from a counter at 13, so the actor kept its state. The actor had no
  restart budget.
- **Actor constructor input**, in a separate worker process with
  `--input-fetch-timeout-ms 1000`: the retry built the actor and returned
  13. The worker traced `fetch_timeout` with the actor and object IDs and
  kept running.

### Stalled worker unregister

On 2027-01-01, two [shutdown tests](../crates/mini-ray-worker/tests/unregister_timeouts/mod.rs)
on `4404bde` reached their eight-second test limit. The worker kept waiting
whether the proxy held the unregister request or only its reply.
All 187 workspace tests passed locally after the fix. The four new cases
also passed in three concurrent runs.
Reproduce the [bounded cleanup](architecture.md#worker-shutdown) checks with
`cargo test --locked -p mini-ray-worker --test lost_start_ack unregister_timeouts`.

- **Before delivery**, the worker returned the original start error after
  waiting five seconds for unregister. The zero-retry task was still pending.
  The client observed heartbeat expiry before a replacement polled.
- **After delivery**, the worker returned the same start error. The head
  had already failed the zero-retry task with `worker unregistered`.
  In both cases the replacement ran the retry once with a fresh assignment.
- **Direct unregister** returned a transport error with the worker ID when
  the head accepted the request but the reply exceeded a 500 ms limit.
- **Ctrl+C on Unix** sent SIGINT to an idle worker subprocess after two
  heartbeats. With `--unregister-timeout-ms 1500` the worker traced
  `unregister_timeout` and exited with status 1 within four seconds.

The proxy observed one unregister attempt and no further heartbeats
during cleanup. These tests do not bound the time to finish a running handler.

### Stalled worker registration

On 2027-01-01, a probe on `5645071` held back the `RegisterWorker` reply.
The worker was still waiting after 25 seconds, with no error logged.

The [registration tests](../crates/mini-ray-worker/tests/register_timeouts/mod.rs)
cover the fix. All 191 workspace tests passed locally. Run them with
`cargo test --locked -p mini-ray-worker --test lost_start_ack register_timeouts`.
The filter also matches the unregister tests.

- **Before and after delivery**, at the default limit, the worker returned a
  transport error after one attempt. It sent no heartbeat, poll or
  unregister. A healthy worker then completed a waiting zero-retry task.
- **Direct registration** timed out at 500 ms after the head had accepted
  it. Registering the same worker again succeeded, and it ran a task.
- **Silent server**: a worker process with `--register-timeout-ms 1500`
  connected to a listener that never answered. It traced `register_timeout` and
  exited with status 1 within four seconds.

## Recording an unexpected result

Reduce the failure to the smallest repeatable sequence. Keep the observation that distinguishes the old behavior from the repair. When changing a guarantee, update its row with the new evidence and preserve the scope of earlier results.

For example, the first death test at [`76caac5`][once] sent a single heartbeat. Delaying the kill until after expiry still let the test pass. This was a **verification gap**. [`27bf3d6`][loop] kept the production heartbeat loop running. In a separate-process check on 2026-12-29, killing the worker allowed recovery in about 11 seconds. Delaying the kill made the expiry check time out after 25 seconds, as expected. To repeat the delayed-kill check, temporarily move `victim.terminate()` and its exit-status assertions in `scenario` to just before the replacement starts. The test should then fail. Repeat both checks if the fixture's heartbeat behavior changes.

### Learning entry template

Copy this block into the relevant maintained feature document.

```md
### <Behavior under review>

- **Guarantee** — What should a caller observe, and under what conditions?
- **Evidence** — Date, commit, test or experiment, command, and scope
  (local, in-process gRPC or separate-process). Give the smallest event
  sequence, expected result and actual result.
- **Assumptions** — Which processes, timing, budgets and inputs matter?
- **Limit** — Which nearby failure or stronger claim remains untested?
- **Diagnosis** — Did code violate a clear requirement, was the requirement
  ambiguous, was an operating assumption unrealistic, or did the test miss
  a failure? State the observation that supports the diagnosis.
- **Repair** — Name the code fix, clarified requirement, revised operating
  assumption or test change. Link the regression and its before/after result.
- **Status** — Planned, implemented or verified at the stated scope.
- **Revisit when** — Name a specific change or observation that should
  trigger another run or a revision of the guarantee.
```

[old]: https://github.com/miteshjoshi/mini-ray/commit/e9b2ea6f688348fbf1521c2957ee850a595fc789
[current]: https://github.com/miteshjoshi/mini-ray/commit/ead65e851fec27c721db411341e8513b4255287f
[once]: https://github.com/miteshjoshi/mini-ray/commit/76caac5823e46074760baaed2f8c0432fa182524
[loop]: https://github.com/miteshjoshi/mini-ray/commit/27bf3d606ee7a0efb89d064f77b3d089b46aeeb5
[loss]: https://github.com/miteshjoshi/mini-ray/issues/5
[second]: https://github.com/miteshjoshi/mini-ray/issues/6
[old-expiry]: https://github.com/miteshjoshi/mini-ray/blob/e9b2ea6f688348fbf1521c2957ee850a595fc789/crates/mini-ray-head/src/lib.rs#L1799
[old-steal]: https://github.com/miteshjoshi/mini-ray/blob/e9b2ea6f688348fbf1521c2957ee850a595fc789/crates/mini-ray-scheduler/src/lib.rs#L1024
[old-proto]: https://github.com/miteshjoshi/mini-ray/blob/e9b2ea6f688348fbf1521c2957ee850a595fc789/crates/mini-ray-proto/proto/mini_ray.proto#L5
[old-worker]: https://github.com/miteshjoshi/mini-ray/blob/e9b2ea6f688348fbf1521c2957ee850a595fc789/crates/mini-ray-worker/tests/end_to_end.rs#L17
[expiry]: https://github.com/miteshjoshi/mini-ray/blob/ead65e851fec27c721db411341e8513b4255287f/crates/mini-ray-head/src/lib.rs#L1948
[steal]: https://github.com/miteshjoshi/mini-ray/blob/ead65e851fec27c721db411341e8513b4255287f/crates/mini-ray-scheduler/src/lib.rs#L1142
[running]: https://github.com/miteshjoshi/mini-ray/blob/ead65e851fec27c721db411341e8513b4255287f/crates/mini-ray-worker/tests/end_to_end.rs#L205
[queued]: https://github.com/miteshjoshi/mini-ray/blob/ead65e851fec27c721db411341e8513b4255287f/crates/mini-ray-worker/tests/end_to_end.rs#L255
[retry]: https://github.com/miteshjoshi/mini-ray/blob/ead65e851fec27c721db411341e8513b4255287f/crates/mini-ray-head/tests/leases.rs#L125
[transfer]: https://github.com/miteshjoshi/mini-ray/blob/ead65e851fec27c721db411341e8513b4255287f/crates/mini-ray-scheduler/src/lib.rs#L1184
[death]: https://github.com/miteshjoshi/mini-ray/blob/ead65e851fec27c721db411341e8513b4255287f/crates/mini-ray-worker/src/process_recovery.rs#L403
[fix]: https://github.com/miteshjoshi/mini-ray/commit/7dfde3fdc97b2d067a338b6980a9f1d49411eb05
[worker]: https://github.com/miteshjoshi/mini-ray/blob/4c682e7d94490e27db95dfcaf32c2e28b450c7d9/crates/mini-ray-worker/src/lib.rs#L207
[worker-run]: https://github.com/miteshjoshi/mini-ray/blob/4c682e7d94490e27db95dfcaf32c2e28b450c7d9/crates/mini-ray-worker/src/lib.rs#L307
[tracing]: https://github.com/miteshjoshi/mini-ray/commit/4e1e72718672af5a7b04ccd40bc8c7c771f827c2
[overlap]: https://github.com/miteshjoshi/mini-ray/blob/4e1e72718672af5a7b04ccd40bc8c7c771f827c2/crates/mini-ray-worker/tests/lifecycle.rs#L148
[stolen]: https://github.com/miteshjoshi/mini-ray/blob/4e1e72718672af5a7b04ccd40bc8c7c771f827c2/crates/mini-ray-worker/tests/lifecycle.rs#L279
[actor-trace]: https://github.com/miteshjoshi/mini-ray/blob/4e1e72718672af5a7b04ccd40bc8c7c771f827c2/crates/mini-ray-worker/tests/lifecycle.rs#L350
[early-heartbeat]: https://github.com/miteshjoshi/mini-ray/blob/74a50a1240fc3a0b511328f17c9fe41e8fb27875/crates/mini-ray-worker/tests/lifecycle.rs#L148
[budgets]: https://github.com/miteshjoshi/mini-ray/commit/1b683e9db6ff7a91d4dc2184d268d88a9d7175f3
[twice]: https://github.com/miteshjoshi/mini-ray/blob/1b683e9db6ff7a91d4dc2184d268d88a9d7175f3/crates/mini-ray-worker/src/process_recovery.rs#L439-L546
[attempt-increment]: https://github.com/miteshjoshi/mini-ray/blob/1b683e9db6ff7a91d4dc2184d268d88a9d7175f3/crates/mini-ray-scheduler/src/lib.rs#L596
[restart-increment]: https://github.com/miteshjoshi/mini-ray/blob/1b683e9db6ff7a91d4dc2184d268d88a9d7175f3/crates/mini-ray-head/src/lib.rs#L188
