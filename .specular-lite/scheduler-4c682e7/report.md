# Bounded scheduler safety checks

**2026-12-30 · mini-ray [4c682e7](https://github.com/miteshjoshi/mini-ray/commit/4c682e7d94490e27db95dfcaf32c2e28b450c7d9)**

TLC finished nine breadth-first searches with **no violation of the ten enabled
safety invariants**. Each search reached an empty queue. They generated
2,748,733 states and found 530,438 distinct states **summed across runs**.
Configurations can overlap. The largest search found 398,770 distinct states.
No implementation bug was reproduced and no unresolved candidate remains
within this investigation. The Rust code was unchanged.

The most useful regression check is [same_worker](same_worker.cfg).
After a handler fails on assignment 1 the same worker can start assignment 2
for the same task. A delayed success or failure for assignment 1 must still
be rejected. The model checks both report guards in that state. A
[deliberately weakened guard](evidence/controls/old-report/check.txt) failed
in seven states. The corresponding [Rust lease test](../../crates/mini-ray-head/tests/leases.rs#L125)
passed on the original code. Keep the assignment check if optimizing dispatch.

## Results and bounds

The [brief](modeling-brief.md) maps the [base model](Scheduler.tla) to Rust.
The [checker](MC.tla) limits new assignments, including steals. Start, report,
submission and worker removal can continue after the grant limit. Each task
has the listed retry budget. The first *Calls* jobs are consecutive methods
of one actor. Delay holds back job 1's input until an independent action.
Depth is TLC's reported state graph depth.

| Config | Workers | Jobs | Calls | Retries | Restarts | Delay | Grants | Generated | Distinct | Depth | Log |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
| [steal](steal.cfg) | 2 | 2 | 0 | 1 | 0 | no | 5 | 6,447 | 1,748 | 16 | [pass](evidence/steal.txt) |
| [actor](actor.cfg) | 2 | 2 | 2 | 1 | 1 | yes | 4 | 749 | 331 | 18 | [pass](evidence/actor.txt) |
| [zero](zero.cfg) | 2 | 2 | 1 | 0 | 0 | no | 3 | 719 | 224 | 12 | [pass](evidence/zero.txt) |
| [exhaust](exhaust.cfg) | 3 | 2 | 2 | 2 | 1 | no | 5 | 4,880 | 1,679 | 21 | [pass](evidence/exhaust.txt) |
| [mixed](mixed.cfg) | 2 | 3 | 2 | 1 | 1 | no | 5 | 32,555 | 9,933 | 21 | [pass](evidence/mixed.txt) |
| [ordering](ordering.cfg) | 3 | 3 | 2 | 1 | 1 | yes | 6 | 433,888 | 103,745 | 24 | [pass](evidence/ordering.txt) |
| [contention](contention.cfg) | 3 | 3 | 1 | 1 | 1 | no | 6 | 2,208,669 | 398,770 | 23 | [pass](evidence/contention.txt) |
| [same_worker](same_worker.cfg) | 1 | 1 | 0 | 1 | 0 | no | 2 | 25 | 16 | 9 | [pass](evidence/same_worker.txt) |
| [transfer](transfer.cfg) | 2 | 3 | 0 | 0 | 0 | no | 7 | 60,801 | 13,992 | 19 | [pass](evidence/transfer.txt) |

## Coverage audit

Every configuration enables all ten invariants. The following runs exercise
the mechanisms that make each check meaningful.

| Invariants | What is checked | Relevant configurations |
| --- | --- | --- |
| `TypeOK`, `QueueIntegrity` | Ready and worker queues agree with task state. No duplicate queue entries or simultaneous owners. Two slots per live worker. | All |
| `Fencing`, `FreshAssignments` | Starts require a current grant, including repeated starts. Reporting requires running state. Completion must name the task’s own output. Check all task IDs and the unrelated ID zero. Test every worker against grant numbers from zero through one past the latest issued number. | same_worker, transfer, steal |
| `QueuedStealsOnly`, `TerminalStable` | A running grant cannot be transferred by a poll. Completed and failed states stay terminal. | transfer, contention, mixed |
| `RetryAccounting` | Use the reported task ID or the lost lease to check that failure consumes one available retry. Exhaustion fails the task. Actor cancellation takes precedence over retry eligibility. | same_worker, zero, steal, exhaust |
| `ActorOrder` | Each active call uses the pinned worker and all earlier calls are terminal, including when the first call waits for input. | actor, ordering |
| `RestartAccounting`, `ActorExhaustion` | Pins persist between calls until loss. Losing a pin consumes a restart or fails the actor, leaving no outstanding call. | zero, exhaust, mixed |

## Negative controls and dispositions

[check.py](check.py) changes one rule per isolated copy of the model. All twelve
controls produced the expected TLC invariant violation. These are intentional
model faults. The links lead to the last state change. Each directory includes the TLC counterexample.
The logs omit parser and expression coverage details, replace local paths
with placeholders and retain the state counts or error trace. Replaying
generates fresh raw logs, receipts and JSON traces.

| Fault injected | First failing invariant |
| --- | --- |
| [Allow stealing running work](evidence/controls/running-steal/last-step.txt) | QueuedStealsOnly |
| [Accept an old start](evidence/controls/old-start/last-step.txt) | Fencing |
| [Accept an old report](evidence/controls/old-report/last-step.txt) | Fencing |
| [Ignore output identity](evidence/controls/wrong-output/last-step.txt) | Fencing |
| [Allow another submitted task’s output](evidence/controls/cross-task-output/last-step.txt) | Fencing |
| [Mark an exhausted failure successful](evidence/controls/exhausted-success/last-step.txt) | RetryAccounting |
| [Reuse the grant on transfer](evidence/controls/reused-assignment/last-step.txt) | FreshAssignments |
| [Skip a pending earlier call](evidence/controls/skip-order/last-step.txt) | ActorOrder |
| [Omit a retry increment on removal](evidence/controls/lost-retry/last-step.txt) | RetryAccounting |
| [Omit a restart increment](evidence/controls/lost-restart/last-step.txt) | RestartAccounting |
| [Skip all actor cancellation](evidence/controls/missed-cancel/last-step.txt) | RetryAccounting |
| [Cancel only active methods](evidence/controls/missed-waiter/last-step.txt) | ActorExhaustion |

The earlier checker missed both cross-task completion and a final failure
reported as success. The revised checker compares every possible output ID
and passes the failed task directly from the report action to the retry
check. The [Rust trace](traces/report_boundaries.ndjson) independently
rejects those two faulty models at events 7 and 13. The original nine
searches retained the same state counts and depths.

During model development, TLC rejected an [unbound initial Boolean](evidence/draft/steal.txt).
An [early actor run](evidence/v1/actor.txt) exposed an unassigned next-state
value on exhaustion. The disjunction needed parentheses on the right of
the assignment. The final model sets `broken = FALSE` initially and assigns
`broken' = (broken \/ exhaust)` on loss. The Rust branch explicitly fails the
actor under the head lock. Neither artifact represented an implementation
failure. Both were corrected before the reported searches. The initial
cancellation control tripped retry accounting first because a lost lease
was requeued. A separate control isolates the waiting call. No safety
property was removed to obtain a passing baseline.

## Reproduction

Use Python 3.10+, Specular Lite and Java 21+ from the repository root.
See the [install steps](harness/INSTRUMENTATION.md#install-the-checker).
This run used Java 25.0.1 and the Specular Lite 1.8.0 tools JAR
(TLC revision 52a6ba2), one worker, 512 MiB heap, fingerprint polynomial
index 0 and coverage enabled. The [receipt](evidence/command.json)
records the TLC command with local paths normalized. Use a new output directory for each repeat.

```sh
python3 .agents/skills/specular-lite/scripts/prepare.py
python3 .specular-lite/scheduler-4c682e7/check.py /tmp/mini-ray-tlc-repeat
cargo test --offline --locked -p mini-ray-scheduler --lib
cargo test --offline --locked -p mini-ray-head --test leases
```

Set `SPECULAR_LITE_JAVA` to the Java executable if the default Java is older
than 21. On this machine it was `/opt/homebrew/opt/openjdk@25/bin/java`.
Use `--only baseline` or `--only controls` to run a subset. The Rust commands
ran under a 180-second outer timeout each. [31 scheduler tests](evidence/rust-scheduler.txt)
and [7 head lease tests](evidence/rust-leases.txt) passed. Three replay checks
(same_worker, steal and actor) returned the same distinct-state counts.

## Rust implementation trace validation

[Eight Rust traces](harness/trace-coverage.md) matched all 90 events using
[Trace.tla](Trace.tla). The replay checked scheduler decisions, queue
contents, assignment identity, attempts and actor state. Five negative
controls failed at the expected events. A separate [post-replay check](MC.cfg)
found 79,568 distinct states and no invariant violation. Its counts are
separate from the nine original runs above.

For the two loopback cases, the head accepted a start but the worker
received a gRPC error. The original worker never ran the handler and
unregistered before returning the error. With a retry, the replacement
ran once and returned 41. With zero retries, the output failed and no
worker ran the handler. See the [harness](harness/INSTRUMENTATION.md) and
[results](evidence/replay.txt).

## Limits

Each poll requests one grant. Worker removal occurs one worker at a time.
The model omits timed heartbeats, re-registration, simultaneous batch expiry,
resource pressure, arbitrary dependencies, metadata retention, canceled
storage writes, external effects and head recovery. Terminal and grant-limited
states can have no successors, so deadlock checking is disabled. No liveness,
fairness or unbounded correctness claim follows from the searches.
