# Scheduler correctness and worker recovery

**1 January 2027 · [`39272ab`](https://github.com/miteshjoshi/mini-ray/commit/39272ab16cc796ceb37fcd723dc51c4390bf4244) · Git milestone `v0.2.0`**

The head now decides which assignment may start and publish a result. If a worker disappears, the head can recover its leases without waiting for a replacement to poll. **A retry can still repeat a handler’s external effects.** A disconnected worker can keep executing after the head has given its task to another worker.

The tag identifies the tested source tree. The Rust crates remain at `0.1.0`. Upgrade the head and workers together for the assignment-aware protocol. Callers that construct `WorkerConfig` with a struct literal must supply the new timeout fields.

## What changed

| Failure or race | Behavior at the milestone | Evidence |
| --- | --- | --- |
| A second worker polls during execution | Only queued leases can move. The original worker must receive an accepted `StartTask` before dispatch. | [Worker integration tests](../../crates/mini-ray-worker/tests/end_to_end.rs) |
| A stale worker reports after reassignment | The head validates owner, task, assignment and completion output ID. Even a grant that returns to the same worker has a new identity. | [Head lease tests](../../crates/mini-ray-head/tests/leases.rs) |
| A worker dies or stops renewing its lease | Background expiry applies the retry budget. A terminal failure reaches consumers waiting for the output. A live worker can overlap its replacement. | [Process tests](../../crates/mini-ray-worker/src/process_recovery.rs) and [live heartbeat loss](../lifecycle-tracing.md#reproduce-heartbeat-loss) |
| An actor loses its worker | The replacement reconstructs from constructor inputs, losing previous in-memory mutations. Exhausting restarts fails outstanding and later calls. | [Two successive deaths](../architecture.md#two-successive-worker-deaths) |
| A worker RPC stalls | Registration, polling, start, each input fetch, each report and unregister have independent five-second defaults. See the [timeout tests](../../crates/mini-ray-worker/tests/lost_start_ack.rs). | [Runtime behavior](../architecture.md#task-lifecycle) and [trace events](../lifecycle-tracing.md#read-the-records) |

Registration can time out before the worker polls. A fetch timeout fails only the affected task and may consume a retry. A poll, start or report timeout makes the worker exit after the batch, which can also cost it its actors. A timed-out report may already have succeeded on the head. The worker sends no second outcome. Cleanup stops heartbeats before attempting unregister and preserves any earlier error.

These deadlines do not cover an entire batch, handler execution, the initial connection or heartbeat replies. The head and object store are in memory. This milestone assumes the head survives.

## Verification

**191 passed, 0 failed, 0 ignored** on the isolated workspace run. The first run overlapped the release build and model checking. Three fetch cases hit four-second guards during that run (stateless retry, actor argument and CLI constructor). The unchanged suite then passed in isolation, and all four fetch tests passed in each of three additional isolated runs. The cause of the initial timeouts remains unconfirmed.

| Check | Local result |
| --- | --- |
| [Bounded scheduler model](../../.specular-lite/scheduler-4c682e7/report.md) | Nine searches completed with empty queues. No violation of the ten enabled safety invariants. |
| [Model controls](../../.specular-lite/scheduler-4c682e7/check.py) | All 12 deliberately faulty models violated the expected invariant. We reran the controls with Python 3.11 because the system Python 3.8 could not load the counterexample reader. |
| [Implementation trace replay](../../.specular-lite/scheduler-4c682e7/harness/trace-coverage.md) | Seven capture tests emitted eight traces. All 90 events matched, including eight initial snapshots. The saved and fresh traces were identical after excluding timestamps. |
| Replay controls | Both runs rejected all five altered traces at the expected events. |
| Separate post-replay safety check | 79,568 distinct states, no invariant violation. |

The nine searches generated 2,748,733 states. Their distinct counts sum to 530,438 and can overlap. Each configuration used at most three workers, three jobs, one actor and seven grants. The model considers one grant per poll and one worker loss at a time. It omits wall-clock deadlines, pressure and re-registration. Trace replay checks head decisions and scheduler state on selected paths. It does not establish timeout behavior, fairness or unbounded progress.

## Performance

Median throughput changed by less than 0.2% at both polling intervals. One of the three default trials had a large latency spike. The medians alone hide it.

| Polling | Dec 12 tasks/s | Jan 1 tasks/s (range) | Dispatch p95, Dec → Jan | End-to-end p95, Dec → Jan |
| --- | ---: | ---: | ---: | ---: |
| 100 ms, default | 80.29 | 80.38 (59.54–80.58) | 404.53 → 405.75 ms | 410.91 → 408.17 ms |
| 10 ms | 800.43 | 799.38 (795.39–801.46) | 39.96 → 40.10 ms | 42.17 → 42.54 ms |

**Slow trial.** In the third default trial, 32 of 500 tasks took over one second to reach a handler, split evenly between both workers. Dispatch p95 reached 2,391 ms. Three additional default trials delivered 80.43–80.61 tasks/s with p95 dispatch of 400.15–401.42 ms. The table retains the original trial and excludes the follow-up runs. The logs do not establish a cause.

**Recovery.** All three kills interrupted a running handler. A survivor produced the same output ID each time. Median kill-to-retry-handler time was 10.003 s. Median kill-to-result time was 10.007 s (range 9.898–11.102 s), compared with 9.902 s in December. Heartbeat expiry was set to 10 s.

**Comparison limits.** Both runs used an Apple M1, Rust 1.78.0 release builds, two workers with four slots each, concurrency 32 and 1 ms result polling. Each trial used a fresh cluster, 100 warmups and 500 measured tiny tasks. Latencies are medians of trial percentiles. The [December baseline](../benchmark-results/2026-12-12.json) used a modified working tree at `1a41416`. The [January measurements](../benchmark-results/2027-01-01.json) used a clean tree at `39272ab`. These short loopback runs cannot isolate the cost of any one RPC or predict sustained application throughput.

## Next cycle

Issues #1–#6 were closed at the milestone. The six follow-ups below were open on 1 January 2027.

| Priority | Issue | What to establish |
| --- | --- | --- |
| P1 | [#19 Oversized gRPC results](https://github.com/miteshjoshi/mini-ray/issues/19) | Surface a clear size error and keep workers serving. A longer timeout cannot raise the message limit. |
| P1 | [#20 Client wait deadlines](https://github.com/miteshjoshi/mini-ray/issues/20) | Keep the full wait within one budget even if a single lookup stalls. |
| P2 | [#21 Heartbeat RPCs](https://github.com/miteshjoshi/mini-ray/issues/21) | Define behavior for missing requests and replies during active work. |
| P2 | [#22 Death before dispatch](https://github.com/miteshjoshi/mini-ray/issues/22) | Kill the worker after acknowledgement and before handler entry. |
| P2 | [#23 Simultaneous expiry](https://github.com/miteshjoshi/mini-ray/issues/23) | Verify retry and restart accounting when one sweep removes multiple workers. |
| P2 | [#24 Timed recovery model](https://github.com/miteshjoshi/mini-ray/issues/24) | Extend the bounded model with renewal, expiry and re-registration. |

## Reproduction

Use a clean checkout of `39272ab` with cached Cargo dependencies, protoc, loopback access, GNU timeout (or gtimeout), Java 21+, Python 3.10+ and [Specular Lite](../../.specular-lite/scheduler-4c682e7/harness/INSTRUMENTATION.md#install-the-checker). These runs used Rust 1.78.0, Java 25.0.1 and TLC revision `52a6ba2`. Set `SPECULAR_LITE_JAVA` to the Java executable if needed. Run the stages sequentially from the repository root.

```sh
(
  set -e
  py="$HOME/.local/share/specular-cli/bin/python"
  out=$(mktemp -d)
  echo "Writing verification evidence to $out"
  cargo test --offline --locked --workspace
  "$py" .agents/skills/specular-lite/scripts/prepare.py
  cd .specular-lite/scheduler-4c682e7
  "$py" check.py "$out/model"
  harness/run.sh "$out/traces"
  "$py" harness/replay.py "$out/fresh" --traces "$out/traces" --controls
  "$py" harness/replay.py "$out/saved" --controls
  "$py" ../../.agents/skills/specular-lite/scripts/tlc.py check MC.tla \
    --config MC.cfg --workers 1 --heap 512m --log "$out/mc.log" -- -fp 0 -coverage 1
)
```

Follow the [benchmark commands](../benchmarks.md#run) with a new output directory for each profile. For the extra default trials use `--poll-ms 100 --recovery-trials 0`. The [capability matrix](../capability-evidence.md) records individual experiments and their limits.
