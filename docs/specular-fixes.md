# mini-ray fixes from the Specular review

The [December 24 review][review] tracked [15 findings][ledger] against `1e92c09`.
Both sets of fixes landed on `main` in [merge commit `f00e18a`][merge].

| Branch | Commit | Coverage |
| --- | --- | --- |
| `fix/scheduler-correctness` | [`7dfde3f`][scheduler] | Actor ownership, task execution, dependencies and recovery |
| `llm-serving` | [`f086b00`][serving] | Replica failover, Python environments and IPC |

**Upgrade the head and workers together.** The scheduler change adds a
`StartTask` RPC and requires an assignment ID on start, completion and failure.
Older workers omit the handshake and cannot complete work under the new protocol.

## Scheduler and actor fixes

The clearest failure involved two healthy workers. A counter started at 10.
The client queued `+2` and `+5` before either worker polled, then submitted
`+1`. Both queued calls initially had no owner, so the second worker could
construct a fresh counter. The original run returned **12, 15, 13**.
The [two-worker regression test][workers] now verifies **12, 17, 18**.

| ID | Failure | Change |
| --- | --- | --- |
| D-1 | Queued calls could run on different copies of an actor. | The scheduler checks the current owner when granting each lease, including calls queued before placement or recovery. |
| D-2 | An idle worker could steal a task whose handler had already started. | The worker waits for the head to accept `StartTask` before fetching inputs or running the handler. Only queued leases remain eligible for stealing. |
| D-3 | A late report could replace a retry on the same worker. | Every grant gets a fresh assignment ID. Reports must match the running task, worker and assignment. |
| D-4 | A completion could overwrite an unrelated object. | The head checks the declared output ID before writing any bytes. |
| D-5 | Cleanup could delete constructor inputs needed by later methods. | The head retains inputs through idle periods and restarts, then releases them on permanent actor failure. |
| D-6 | A consumer could wait indefinitely after its producer exhausted retries. | Terminal failure propagates through pending consumers. Later submissions see the failure while its record exists. Supplying the missing object permits new work. |
| D-7 | A one-slot worker requesting two tasks could receive both. | The scheduler caps each grant at the smaller of requested capacity and free registered slots. |
| D-14 | A poll could see a task before its actor metadata was published. | The head records the task and actor metadata under the same lock used by polling. |
| D-15 | A replacement could poll between worker removal and the actor restart decision. | The head completes recovery or fails the actor's outstanding methods before releasing the lock. |

D-14 and D-15 were potential races in the original review. The [head regression
test][races] checks polling during submission and recovery. It does not explore
every possible interleaving.

## Replica and Python IPC fixes

Worker loss previously produced different outcomes depending on timing.
An accepted request could fail over after heartbeat expiry, while a request
submitted just after the head removed the worker could fail immediately.
The [pool regression test][pool] checks that the second case now succeeds on
the surviving replica on attempt two.

| ID | Failure | Change |
| --- | --- | --- |
| D-8 | A cached route to a failed actor bypassed failover at submission. | The pool excludes a definitively failed member and tries the next ready replica within `max_attempts`. Request rejection and ambiguous client timeouts still return directly. |
| D-9 | Resolving a Python symlink bypassed the selected virtual environment. | Both launch paths preserve the interpreter symlink when making its path absolute. |
| D-10 | JSON escaping could push a valid prompt past the 64 KiB frame limit and disable a healthy replica. | Rust encodes the frame before advancing the session. Local rejection leaves the replica ready. |
| D-11 | A 1,025-byte output chunk caused a fatal engine error. | Python returns `chunk_too_large` for chunks over 1,024 UTF-8 bytes. The same replica can serve the next request. |
| D-12 | A multibyte error message could exceed its wire limit and prevent a reply. | The worker truncates diagnostics by UTF-8 byte count and drops an incomplete trailing character. |
| D-13 | A disconnect could shut down the engine before closing the active stream. | The worker closes the generator while the engine can still abort it. The async bridge closes its event loop on exit. |

## Verification

At `f00e18a`, 157 Rust tests and 30 Python tests passed. Rust formatting also
passed. The review script ran 14 regression checks, including both worker-loss
scenarios. Some of those checks also run in the Rust workspace suite.

Run these commands from the repository root to repeat the merged checks.

```sh
cargo test --workspace --locked
cargo fmt --all -- --check
PYTHONPATH=python python3 -m unittest discover -s python/tests
python3 docs/specular-review/2026-12-24/check.py
```

**Scheduler** — [lease and recovery tests][leases] and [worker tests][workers]

```sh
cargo test --locked -p mini-ray-head --test leases
cargo test --locked -p mini-ray-worker --test end_to_end
```

**Serving** — [pool tests][pool] and [IPC probes][ipc]

```sh
cargo test --locked -p mini-ray-worker --test replica_pool
cargo test --locked -p mini-ray-launcher
python3 docs/specular-review/2026-12-24/ipc/probe.py
python3 docs/specular-review/2026-12-24/ipc/worker_probe.py
```

The tests use local fixtures. Real vLLM GPU behavior and exhaustive TLA+
model checking remain unverified. Actor restart reconstructs the initial state
from constructor inputs. It loses earlier in-memory mutations. A disconnected
worker may continue executing after expiry, so retries can repeat external
side effects even though the head rejects stale results.

[merge]: https://github.com/miteshjoshi/mini-ray/commit/f00e18ae48394a2e7fcc9a4504a97d6009f81945
[review]: https://github.com/miteshjoshi/mini-ray/blob/cbe504d/docs/specular-review/2026-12-24/analysis-report.md
[ledger]: https://github.com/miteshjoshi/mini-ray/blob/cbe504d/docs/specular-review/2026-12-24/defect-ledger.json
[scheduler]: https://github.com/miteshjoshi/mini-ray/commit/7dfde3fdc97b2d067a338b6980a9f1d49411eb05
[serving]: https://github.com/miteshjoshi/mini-ray/commit/f086b003e6dbadcf12f2a137caa829823635aa4a
[workers]: https://github.com/miteshjoshi/mini-ray/blob/7dfde3f/crates/mini-ray-worker/tests/end_to_end.rs#L157
[races]: https://github.com/miteshjoshi/mini-ray/blob/7dfde3f/crates/mini-ray-head/tests/leases.rs#L289
[leases]: https://github.com/miteshjoshi/mini-ray/blob/7dfde3f/crates/mini-ray-head/tests/leases.rs
[pool]: https://github.com/miteshjoshi/mini-ray/blob/f086b00/crates/mini-ray-worker/tests/replica_pool.rs#L241
[ipc]: https://github.com/miteshjoshi/mini-ray/tree/f086b00/docs/specular-review/2026-12-24/ipc
