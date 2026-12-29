# mini-ray modeling brief at 1e92c09

## 1. System overview

Category A, distributed message passing. One Rust head coordinates polling workers over gRPC. This is an in-memory task runtime with no consensus or durable head recovery. The scheduler and head have about 1,285 lines before their test modules. Tokio handlers share a scheduler mutex, separate actor, task metadata and replica locks, and a separate object store lock. The local worker stores mutable actor instances by ID. See `crates/mini-ray-head/src/lib.rs:32-64`, `crates/mini-ray-object-store/src/lib.rs:7-18` and `crates/mini-ray-runtime/src/lib.rs:325-358`.

## 2. Scenarios

Source shorthand below uses the crate suffix and its `src/lib.rs` unless a file is named.

1. **High priority — owner selection and publication.** Affinity (a0ce8b2) and sequence checks (e51a419) interact. Head lines 373–422 snapshot the owner and allocate a sequence before submission. The scheduler checks the snapshot and visible lower sequences at 559–601. Poll assigns the first owner later at head lines 467–483. Capture both the assigned owner and each worker's independent actor state. Split sequence reservation, task visibility, metadata publication, poll and owner assignment. A method can be ordered yet run on the wrong worker.
2. **High priority — dispatch and execution.** Scheduler lines 216–262 and 515–547 distinguish leased and running. Worker lines 186–237 and 331–355 begin execution without sending a start transition. Preserve local starts independently of head state. Track reports in transit, registration, assignment history and attempt. Check both stealing without failure and worker loss with a retry. See issues [1](https://github.com/miteshjoshi/mini-ray/issues/1) and [2](https://github.com/miteshjoshi/mini-ray/issues/2).
3. **High priority — dependency lifetime.** Reference tracking (519717e) covers scheduled inputs. Compare what the worker fetches at 303–306 with what the head retains at 394–415. Separate scheduler cleanup from object deletion (head 100–132). Track failed producers and pending downstream consumers separately from the diagnostic retained for each failed output (7c4a461).
4. **High priority — cached routes and worker loss.** In 1a41416, the pool cached membership separately from the head. Split pick, submission, wait, registry refresh and failure handling (`client/src/serving.rs:259-357`). Compare loss before submission with loss during work. Include the head's scheduler lock around heartbeat acceptance (528–559), snapshot deletion and failed-actor override (134–186).

## 3. Modeling recommendations

### 3.1 Scope

Start with two workers, one actor and two queued methods. Compare a serial reference counter with the values returned by the worker that actually executed each call. Check the ordinary path before adding recovery. Use separate runs for stealing with two tasks, constructor output cleanup, and routing with two replicas. Preserve the head's scheduler lock through validation and publication at 498–506. Expiry and actor recovery have separate critical sections at 90–98 and 188–244.

### 3.2 Exclusions

Use fixture tests for byte encoding, interpreter resolution and generator shutdown. The [IPC report](ipc/README.md) covers those directly. Exclude durable head recovery, client reference tracking and GPU behavior from this model because the first two are outside the runtime contract and the third depends on hardware.

### 3.3 Fault model

| Event | Effect | Scenarios |
| --- | --- | --- |
| Missed heartbeats or unregister | Release pins, retry or fail tasks, recover or fail actors, discard snapshots. A late worker may still be executing. See scheduler 418–479 and head 90–98, 134–156. | 1, 2, 4 |
| Handler error | Consume task retry budget or record terminal failure and release inputs at scheduler 284–300, 489–506. | 2, 3 |
| Engine rejection, lost process or uncertain client timeout | Preserve, exclude or return without another attempt according to the observed outcome at client serving 277–297. | 4 |

### 3.4 Assumptions

The client normally generates fresh IDs (client 193–208, 252–273). Distinguish conflicting synthetic RPCs from the stock worker's behavior. Explicit cleanup is a separate action. Client-only references do not retain data. See [architecture](../../architecture.md). Do not assume that a worker always knows it has lost its lease.

## 4. Proposed extensions

| State | Why it matters |
| --- | --- |
| Current owner, submission snapshot, visible metadata, worker-local value | Detect split state even when sequence numbers increase |
| Accepted leases, local executions, report origin, terminal output | Distinguish duplicate execution from duplicate publication |
| Scheduled refs, fetch requirements, stored bytes, failure provenance | Distinguish unrecoverable input from a late input |
| Worker snapshots, actor health, per-client ready and excluded sets | Isolate stale views and retry decisions |

## 5. Proposed invariants

| Property | Type | Observable check |
| --- | --- | --- |
| Actor continuity | Safety | Before recovery, every method executes on the owner and sees prior successful mutations. No lower nonterminal method is overtaken. |
| Lease safety | Safety | Stealing cannot reassign work already started. A superseded report cannot commit a result. Pressure and capacity constrain new grants. |
| Input retention | Safety | Cleanup preserves bytes required by accepted work until its last fetch. |
| Failure visibility | Progress question | With a permanently failed producer and no replacement put, can a consumer ever terminate? Even repeated polls and heartbeats cannot supply a missing failure transition. Check the intended contract before imposing it. |
| Routing | Safety | Definite member loss excludes it and permits a bounded retry. Uncertain timeouts and request rejection do not cause failover. |

## 6. Verification handoff

### 6.1 Model-checkable questions

- Can publication or recovery interleave with a poll so that a method loses actor metadata or runs after restart exhaustion? Check D-14 and D-15 against actor continuity.
- Can repeated transfers invalidate a report and later make it appear current? Check D-2 and D-3 against lease safety, preserving realistic message origins.
- Does cleanup after owner change invalidate a fresh lease? Check D-5 against input retention and D-6 against failure visibility.
- Can concurrent refresh and failure alter which replica is retried? Check D-8 under both event orders.

### 6.2 Defect ledger

The [JSON copy](defect-ledger.json) uses the same IDs. MC denotes a proposed model check and CR denotes code or test review. Neither label implies a completed formal check. A dash in Known means no matching issue was identified in this review.

| ID | Location | Trigger | Wrong behavior | Evidence | Category | Verification | Scenario | Known |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| D-1 | crates/mini-ray-head/src/lib.rs:373-422,467-483 | Queue two calls before first poll | Second worker starts fresh actor state | routing.rs:44, results 12/15/13 | protocol | MC | 1 | — |
| D-2 | crates/mini-ray-scheduler/src/lib.rs:515-547 | Another worker polls after two handlers start | Live work can be stolen and run twice | routing.rs:207 and worker/src/lib.rs:186-236 | protocol | MC | 2 | #1 open |
| D-3 | crates/mini-ray-head/src/lib.rs:490-525 | Conflicting old completion after same-worker retry | Earlier data wins over the new execution | leases.rs:90, synthetic reports | protocol | MC | 2 | #2 open |
| D-4 | crates/mini-ray-head/src/lib.rs:495-505 | Current owner reports a different output ID | Publication can target the wrong object | No binding to spec.output_id in scheduler/src/lib.rs:264-278, code only | protocol | CR | — | #2 open |
| D-5 | crates/mini-ray-head/src/lib.rs:394-397 | Run explicit cleanup while a later method is leased | Constructor bytes disappear before fetch | leases.rs:122 and worker/src/lib.rs:303-306 | protocol | MC | 3 | — |
| D-6 | crates/mini-ray-scheduler/src/lib.rs:284-300 | An input producer exhausts retries | Consumer stays pending with no failure of its own | leases.rs:12, no automatic propagation | protocol | MC | 3 | — |
| D-7 | crates/mini-ray-scheduler/src/lib.rs:224-228 | Empty one-slot worker requests two tasks | Two leases are granted | leases.rs:31, nondefault capacity | low-level | CR | — | — |
| D-8 | crates/mini-ray-client/src/serving.rs:267-297 | Cached member loses worker before submit | Definitive failure skips exclusion and retry | routing.rs:104 with a live alternative | protocol | MC | 4 | — |
| D-9 | crates/mini-ray-launcher/src/replica.rs:231-235 | Select symlinked venv Python | Child uses base environment | ipc/probe.rs, also launcher/src/launcher.rs:126-129 by inspection | low-level | CR | — | — |
| D-10 | crates/mini-ray-launcher/src/replica.rs:429-465 | JSON encoding exceeds frame budget | Local rejection disables healthy replica | ipc/probe.rs and launcher/src/protocol.rs:259-265 | protocol | CR | — | — |
| D-11 | python/mini_ray_worker/engines/fixture.py:37-41 | Generate one 1025-byte word | Fixture fails replica on chunk limit | ipc/probe.rs and serve_protocol.py:64-68 | protocol | CR | — | — |
| D-12 | python/mini_ray_worker/replica_worker.py:79-82 | Request error contains 2049 two-byte characters | Worker shuts down before replying | ipc/worker_probe.py and serve_protocol.py:75-79 | protocol | CR | — | — |
| D-13 | python/mini_ray_worker/replica_worker.py:69-96 | Channel closes during streaming | Engine shuts down before stream closes | ipc/worker_probe.py, abort impact unmeasured | concurrency | CR | — | — |
| D-14 | crates/mini-ray-head/src/lib.rs:417-422 | Poll between scheduler insertion and metadata insertion | Actor method may be dispatched as a stateless task | head/src/lib.rs:470,599-633, interleaving untested | concurrency | MC | 1 | — |
| D-15 | crates/mini-ray-head/src/lib.rs:90-98 | Replacement polls between worker removal and exhausted actor recovery | Method may be leased despite exhausted restart budget | head/src/lib.rs:188-244,467-484, interleaving untested | concurrency | MC | 1 | — |

## 7. Reference pointers

See the [review and replay instructions](analysis-report.md), [original review plan](../../specular-review-plan.md), [serving contract](../../llm-serving.md), and [protobuf interface](../../../crates/mini-ray-proto/proto/mini_ray.proto).
