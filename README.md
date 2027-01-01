# mini-ray

A small Rust-native distributed task framework inspired by Ray.

This project is an educational MVP for learning how a Ray-like system can be built from first principles in Rust. The current design focuses on remote task submission, typed object references, centralized in-memory object storage, worker execution, actors, and a basic scheduler.

## API Sketch

```rust
let cluster = mini_ray_client::connect("http://127.0.0.1:50051").await?;

let input: ObjectRef<u64> = cluster.put(41u64).await?;
let output: ObjectRef<u64> = cluster.submit::<u64, u64>("add_one", vec![input]).await?;

let result: u64 = cluster.get(output).await?;
```

## Workspace Layout

- `mini-ray-core`: shared IDs, typed object refs, task specs, errors, and serialization helpers
- `mini-ray-proto`: gRPC protobuf contracts and generated tonic bindings
- `mini-ray-object-store`: in-memory object storage by object ID
- `mini-ray-scheduler`: task lifecycle, dependency tracking, worker leases, and work stealing
- `mini-ray-runtime`: worker-side task and actor registry plus execution engine
- `mini-ray-head`: head-node gRPC service for objects, task submission, actors, leases, and worker heartbeats
- `mini-ray-worker`: worker binary that registers task and actor handlers, polls leases, executes them, and reports results
- `mini-ray-client`: user-facing Rust client API
- `mini-ray-launcher`: Rust/Python frame protocols, the one-shot training fixture launcher, and the persistent replica host

## Current Status

mini-ray can run simple remote tasks and single-threaded actors end to end. Actor method calls are sequenced per actor: later methods wait behind lower-sequence methods until those methods finish or fail terminally, while different actors and normal tasks can schedule independently.

Workers execute stateless task leases concurrently up to their slot capacity. Actor method leases still execute through the worker's actor instance store, preserving single-threaded actor state.

Workers report active and locally queued execution counts plus best-effort memory and disk pressure in heartbeats. The scheduler avoids leasing new work to workers reporting high or critical pressure.

The scheduler tracks object availability and internal task dependency references. Completed task outputs are eligible for cleanup only after no active task still references them. The object store is still centralized and in-memory, and the project remains an educational MVP rather than a production runtime.

See the [architecture guide](docs/architecture.md) for runtime behavior and the
[capability matrix](docs/capability-evidence.md) for the tests, assumptions and
limits behind scheduling and recovery guarantees. To follow a task across
workers, [enable lifecycle tracing](docs/lifecycle-tracing.md).

The [scheduler and worker recovery milestone](docs/milestones/scheduler-recovery.md)
compares the January run with the [December benchmark](docs/benchmarks.md).
On an Apple M1, two workers with four slots each handled a median of 80.4 tiny
tasks/sec with default 100 ms polling and 799.4 tasks/sec with 10 ms polling
(concurrency 32, release build). Recovery after worker death took a median of
10.01 seconds with the default 10-second heartbeat timeout. The report includes
one unusually slow trial and the results of three follow-up runs.

## LLM Serving

mini-ray can host a persistent LLM replica as an `LlmReplica` actor. The replica loads a model once in a long-lived Python process and serves repeated generate requests over a private socket, with a lifecycle that separates request failures from replica failures. Engines are pluggable: a deterministic echo fixture for tests and a vLLM adapter (`--engine vllm`), built so SGLang can be added the same way. A `ReplicaPool` router discovers ready replicas through the head's replica registry, sends requests round-robin, and fails over to another replica when one dies. Client streaming, load telemetry, and token-aware scheduling are next.

See [docs/llm-serving.md](docs/llm-serving.md) for the roadmap, the protocol, and known gaps.

## Proposed PyTorch Integration

The standalone IPC milestone now runs a Python fixture through the launch handshake and result flow. PyTorch training and registration in the default worker remain planned.

- [Run and test the IPC fixture](crates/mini-ray-launcher/README.md): implemented codecs, launcher API, behavior, and limits.
- [Launcher design](pytorch-integration/launcher-design.md): first CPU training job, process lifecycle, and result contract.
- [IPC design comparison](pytorch-integration/ipc-design-comparison.md): Ray worker/raylet communication, transport tradeoffs, and proposed local control protocol.

## Running Locally

Start the head:

```sh
cargo run -p mini-ray-head
```

Start a worker in another shell:

```sh
cargo run -p mini-ray-worker
```

Run a task example:

```sh
cargo run -p mini-ray-client --example add_one
```

Run an actor method sequencing example:

```sh
cargo run -p mini-ray-client --example counter_actor
```

## Non-Goals for V1

- Python bindings
- Shared memory object storage
- Durable recovery
- Client-side `ObjectRef` drop tracking
- Autoscaling
- Dashboard UI
