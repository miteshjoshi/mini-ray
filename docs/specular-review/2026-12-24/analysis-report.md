# mini-ray correctness review

Reviewed `llm-serving` at `1e92c0937cd88dc03dba63da95a0546ce49a72de` on 2026-12-24. **Fix actor placement first.** Two healthy workers returned incorrect values for one actor with no crash, timeout or retry. The existing single-worker counter test passes.

## Replaying the fixes

The observations below describe the original revision. The serving branch now checks that submission to a lost replica fails over and that the IPC cases preserve service or shut down cleanly. Run the commands under **Evidence and replay** from the checkout being tested. With the scheduler fixes present, `check.py` uses the new head and worker regression tests for actor placement, lease identity, failure propagation and slot limits. On the original scheduler it still exercises the baseline symptoms. The two concurrency concerns have regression coverage on the scheduler branch, without an exhaustive model check.

## Findings in recommended repair order

1. **Queued calls can split an actor across workers (D-1).** The [two-worker counter](routing.rs#L44) started at 10. The client submitted +2 and +5 before the first poll, then +1 after both completed. Workers A, B and A returned **12, 15, 13**. Serial execution should return **12, 17, 18**. Both initial calls captured an empty owner at [submission](../../../crates/mini-ray-head/src/lib.rs#L373). [Polling](../../../crates/mini-ray-head/src/lib.rs#L467) assigned A without updating the second task's placement. The [scheduler](../../../crates/mini-ray-scheduler/src/lib.rs#L559) allowed B to lease it, and B [constructed a new counter](../../../crates/mini-ray-runtime/src/lib.rs#L334). Resolve the current owner during leasing and make owner assignment and lease visibility atomic. Test queued calls before first poll and after restart.
2. **A second worker can execute work already in progress (D-2, [known issue #1](https://github.com/miteshjoshi/mini-ray/issues/1)).** [Two handlers had already started](routing.rs#L207) on A when B polled. B executed one again. The head accepted B's result and A received an error. [Stealing](../../../crates/mini-ray-scheduler/src/lib.rs#L515) excludes Running tasks, but the [worker](../../../crates/mini-ray-worker/src/lib.rs#L186) does not acknowledge start before invoking handlers. Require an accepted start before execution. Fence all reports with a unique assignment ID and check the output ID, as proposed in [issue #2](https://github.com/miteshjoshi/mini-ray/issues/2). The [same-worker retry probe](leases.rs#L90) verified D-3 with synthetic conflicting reports. A stock worker emitting both reports was not demonstrated. D-4 is based on source inspection.
3. **A stale pool can skip failover (D-8).** A [cached member](routing.rs#L104) lost its worker through unregister. The head had one ready survivor. The next request returned TaskFailed immediately, the failed member remained cached, and a separate call succeeded on the survivor. [Submission propagates errors directly](../../../crates/mini-ray-client/src/serving.rs#L268). Only a failure during the wait reaches the exclusion and retry branch. Handle definitive actor loss at submission too. Keep ambiguous transport failures and request rejections separate.
4. **Cleanup can remove a constructor input still needed by an actor (D-5).** The [head-service probe](leases.rs#L122) used a completed task output as a constructor argument. Cleanup retained it during the first lease, then deleted it during the second. [Later submissions omit constructor references](../../../crates/mini-ray-head/src/lib.rs#L394), yet the [worker fetches them on every call](../../../crates/mini-ray-worker/src/lib.rs#L303). Retain constructor inputs through their required lifetime, including reconstruction. This requires explicit cleanup in the current build.
5. **Python selection and request errors affect replica availability (D-9 to D-13).** A symlinked virtual environment lost its selected interpreter prefix. Local frame rejection, a fixture chunk exceeding the byte limit and a multibyte diagnostic each disrupted service. A disconnect also exposed shutdown before stream cleanup. See [IPC evidence, controls and remedies](ipc/README.md). The test establishes the order of cleanup only. GPU resource impact is unknown.

Two additional behaviors need narrower interpretation. [A terminal producer failure](leases.rs#L12) leaves a dependent pending with no downstream failure (D-6). Decide whether to propagate that failure or define how a missing input can be replaced. [A one-slot registration](leases.rs#L31) granted two leases when explicitly asked for two (D-7). Default worker configuration requests its slot count. Clamp grants on the head as well.

## Controls and remaining questions

- [Expiry after submission](routing.rs#L143) behaved correctly in this run. A spent 13 seconds generating a token without heartbeats. B kept sending heartbeats and returned the result on attempt two after the head's 10-second timeout. The head rejected A's late result and ignored its subsequent heartbeat for registry membership. The harness uses separate execution for the slow call because running both pollers on one Tokio task initially stalled B as well. This exercised two workers in one Rust process and separate fixture children. Killing an entire worker process remains a separate check.
- The scheduler already rejects high and critical pressure before assigning work. Its existing tests cover this guard. The heartbeat handler holds the scheduler lock through registry update, and the pool filters locally failed members when applying a refresh. No stale-heartbeat resurrection or raw refresh reinstatement was observed. Concurrent refresh schedules remain unenumerated.
- D-14 and D-15 are open interleaving questions. The [modeling brief](modeling-brief.md) identifies the exact lock boundaries for polling during actor metadata publication and exhausted restart recovery. No TLA+ specification, trace validation, or exhaustive model checking was run in this phase.
- Client-only reference retention, durable head recovery, real vLLM and GPU behavior remain outside the evidence. Existing launcher tests cover partial frames, EOF, timeouts, process groups and terminal artifacts.

## Evidence and replay

The [baseline snapshot](baseline.diff) records the starting revision and setup edits. The CLI invocation `20261224-120004-a6c1` was a dry run. The analysis used Specular's interactive code-analysis workflow. Its history lookup returned no prior matches. No production source files were edited.

The baseline passed 145 Rust tests, 28 Python tests and Rust formatting. The eight additional Rust checks passed their **observed-behavior assertions**. Several deliberately assert incorrect outcomes so a repair should change those assertions into regression expectations. Run from the repository root on Unix with a warm Cargo cache, local socket access, Rust, Python 3 and the project's normal build dependencies.

```sh
cargo test --workspace --locked --quiet
PYTHONPATH=python python3 -m unittest discover -s python/tests
cargo fmt --all -- --check
python3 docs/specular-review/2026-12-24/check.py
python3 docs/specular-review/2026-12-24/ipc/probe.py
python3 docs/specular-review/2026-12-24/ipc/worker_probe.py
```

[check.py](check.py) copies the workspace sources to a temporary directory, adds the two Rust integration test files there, runs them offline and removes the copy. The IPC probes use the workspace launcher library and local fixtures.

## History and coverage

The history review scanned all 31 commit messages, including 20 commits touching core scheduling, head, worker or protocol files. No explicit fix-keyword matches surfaced. Relevant feature commits include affinity (a0ce8b2), worker cleanup (bc7e3f8), restart budgets (82f0c60), failure lookup (7c4a461), sequencing (e51a419), reference tracking (519717e), launcher (ee98173) and serving (1a41416).

All five GitHub issues were open, with no comments. Their full bodies were reviewed. Two match current defects and three describe validation or documentation work. No issue was rejected as false. There were no PRs. The [benchmark](../../benchmarks.md) partially covers [#3](https://github.com/miteshjoshi/mini-ray/issues/3). [#4](https://github.com/miteshjoshi/mini-ray/issues/4) and [#5](https://github.com/miteshjoshi/mini-ray/issues/5) concern evidence and tracing. See the [15-row ledger](defect-ledger.json) for evidence levels, known issues and open hypotheses.
