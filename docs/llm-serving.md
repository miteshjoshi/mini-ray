# LLM Serving on mini-ray

Goal: mini-ray can host persistent LLM replicas and route requests to them. Token-aware scheduling depends on this layer.

```text
Inference request
      ↓
Request scheduler            (milestone 4: token-aware)
      ↓
Pool of ready replicas       (milestones 2, 3, 5)
      ↓
Persistent inference engine  (milestone 1: this document)
      ↓
GPU
```

A mini-ray worker slot is not an inference replica. A replica is a long-lived process with a model loaded and memory held by weights and KV cache. It serves many requests over its lifetime.

## Roadmap

| # | Milestone | Status |
|---|---|---|
| 1 | One persistent replica started through mini-ray that serves repeated requests | **Done** (fixture engine; vLLM adapter untested on GPU) |
| 2 | Fixed replica pool: discover ready replicas, round-robin dispatch | **Done** (client-side router) |
| 3 | Request queues and telemetry: outstanding work, cancellation, streaming to clients | Next |
| 4 | Token-aware scheduling using that telemetry | Planned |
| 5 | Capacity management: start and drain replicas on demand | Planned |

## Milestone 1: what exists

### Replica process (`mini-ray-launcher::Replica`)

`Replica::start` spawns a Python engine process, authenticates it over a private Unix socket, and blocks until the engine reports `Ready` for the requested model. `generate` runs one request on that process and streams tokens to a callback. `shutdown` drains and reaps the process. Drop does the same.

```text
start ──► Ready ──generate──► Ready ──shutdown──► Stopped
            │                    │
            └── crash / fatal / timeout / protocol violation ──► Failed (process killed)
```

- **Request failure vs. replica failure:** when the engine rejects one request (`RequestFailed`), the replica stays `Ready`. A crash, a `Fatal` from the engine, a request timeout, or a protocol violation kills the process, and every later call returns `NotReady(Failed)`. `ReplicaError::is_replica_failure` tells the two apart.
- **Health:** `health()` reports state, pid, completed and failed request counts, and tokens generated. `state()` also detects a process that died while idle.
- **Bounded waits:** startup (including model load), each request, each frame, and shutdown all have deadlines.
- **Process cleanup:** each serving replica starts in its own Unix process group. Failure, startup timeout, shutdown, and Drop terminate remaining group members and reap the direct child, including when the group leader has already exited. Engine subprocesses must remain in the inherited group; independently detached processes are outside this ownership boundary.

### Serving wire protocol (`mini-ray-launcher::serve`, `python/mini_ray_worker/serve_protocol.py`)

It reuses the training launcher's length-prefixed JSON framing, but the conversation is a loop instead of a single invocation:

```text
child  hello{token}  →  parent hello_ack  →  child ready{model}
loop:  parent generate{request_id, prompt, max_tokens}
       child  token{request_id, index, text}* → completed{...} | request_failed{...}
parent shutdown  →  child closes the channel and exits 0
child  fatal{code, message} is allowed at any point after hello
```

Every request-scoped message carries `request_id`, so batching replicas (milestone 3) can interleave requests without a new wire version. For now the session state machine allows one active request and checks that token indexes are contiguous and that `completion_tokens` matches the number of streamed tokens.

### Engine process (`python/mini_ray_worker/replica_worker.py`, `engines/`)

The replica process owns the wire protocol. The engine behind it is chosen with `--engine` from a registry in `engines/__init__.py`:

| Engine | Module | Status |
|---|---|---|
| `fixture` | `engines/fixture.py` | Deterministic echo for tests (`!fail`, `!crash`, `!hang`, `!fatal` fault prompts). Not a model. |
| `vllm` | `engines/vllm_engine.py` | Real model via vLLM's `AsyncLLMEngine`. Tested against a fake vLLM module, not on a GPU yet. |
| `sglang` | planned | Same async bridge; see "Adding an engine" below. |

Engine interface (`engines/base.py`):

```python
engine.load(model)
stream = engine.generate(request_id, prompt, max_tokens)  # yields non-empty text chunks
finish = <StopIteration.value>                            # Finish(reason, prompt_tokens, completion_tokens)
engine.shutdown()
```

`RequestError` fails only that request. Any other exception is fatal for the replica. A missing library is reported as `engine_unavailable` at start.

**Chunks, not tokens.** vLLM streams text chunks. A chunk can carry several tokens, and a token can produce no visible text until a multi-byte character completes. A `token` message is therefore a text chunk, and `completed.completion_tokens` is the engine's real token count. The session requires that count to be at least the number of chunks.

#### vLLM adapter

- **Async bridge** (`engines/async_bridge.py`): vLLM's async engine needs an event loop that outlives each request, so the loop runs in a dedicated thread for the replica's whole life. Each request is pumped through a queue into the synchronous protocol loop.
- **Abort:** a stream closed early, for example on a protocol failure, calls `engine.abort(request_id)` to free its KV cache.
- **Request errors vs. fatal errors:** legacy `ValueError` and current `VLLMClientError` validation failures, admission rejections (`QueueOverflowError`, `MaxQueuedTokensError`), recoverable `GenerationError` / `EngineGenerateError`, and a stream finishing with `abort` fail only the request. Typed exports are loaded when available, allowing older versions without those modules. Engine death and unexpected exceptions remain fatal. Tests cover both exception shapes; real-library version compatibility still requires GPU validation.
- **Raw prompts:** no chat template is applied.
- **Options:** `--engine-arg k=v` goes to `AsyncEngineArgs(model=..., k=v)`. `--sampling-arg k=v` goes to `SamplingParams(max_tokens=<per request>, k=v)`. Values are parsed as JSON when possible. vLLM's sampling defaults apply unless overridden (for example `temperature=0`).

Run a worker that hosts vLLM replicas on GPU 0:

```sh
cargo run -p mini-ray-worker -- \
  --replica-script python/mini_ray_worker/replica_worker.py \
  --replica-python /path/to/venv/bin/python \
  --replica-env CUDA_VISIBLE_DEVICES=0 \
  --replica-arg=--engine --replica-arg=vllm \
  --replica-arg=--engine-arg --replica-arg=gpu_memory_utilization=0.85 \
  --replica-arg=--engine-arg --replica-arg=max_model_len=8192 \
  --replica-arg=--sampling-arg --replica-arg=temperature=0 \
  --replica-startup-timeout 900
```

Then create the actor with `ReplicaSpec { model: "Qwen/Qwen2.5-0.5B-Instruct".into() }`, or any model vLLM can load. Logs, including load tracebacks, are written to `<replica-output>/<replica_id>/stderr.log`.

#### Adding an engine (SGLang)

1. Add `engines/sglang_engine.py` with a class that subclasses `AsyncStreamingEngine`. Implement `aload(model)` (build the SGLang engine), `astream(request_id, prompt, max_tokens)` (yield `Step(text_delta, prompt_tokens, completion_tokens, finish_reason)`), and optionally `aabort` and `ashutdown`.
2. Register it in `ENGINES` in `engines/__init__.py`.
3. Start replicas with `--replica-arg=--engine --replica-arg=sglang`.

The protocol, the Rust host, the actor, and the bridge are unchanged.

#### Tests

- `python/tests/test_engines.py`: the bridge and vLLM adapter against `python/tests/fakes/vllm`, a stand-in that mimics vLLM's cumulative output stream, multi-token chunks, empty deltas, aborts, and errors.
- `crates/mini-ray-launcher/tests/replica.rs` (`vllm_*`): the adapter through the real Rust replica host, including engine-arg and `CUDA_VISIBLE_DEVICES` passthrough.
- No test has run a real vLLM model. That needs a Linux host with an NVIDIA GPU.

### mini-ray integration (`mini-ray-worker::replica_actor`, `mini_ray_core::serving`)

A replica is hosted as an actor of type `LlmReplica`:

- constructor `ReplicaSpec { model }` starts the process
- `info(())` returns `ReplicaInfo`; calling it right after `create_actor` forces the model load
- `generate(GenerateRequest)` returns `GenerateResponse`, including replica id, pid, TTFT, and latency

The worker decides which interpreter and engine script to use (`--replica-script`). The client decides only the model. Actor ownership pins every call to the worker holding the process, and actor sequencing runs one call at a time, which matches the replica's current single-request protocol.

```sh
cargo run -p mini-ray-head
cargo run -p mini-ray-worker -- --replica-script python/mini_ray_worker/replica_worker.py
cargo run -p mini-ray-client --example llm_replica
```

## Milestone 2: fixed replica pool

```text
client ── ReplicaPool ── ListReplicas ──► head: replica registry ◄── heartbeats ── worker: ReplicaBoard
   │        round-robin over Ready                                                  ▲
   └── try_generate (max_retries = 0) ──► scheduler ──► worker ──► LlmReplica actor ┘ publishes status
```

### Replica registry (head)

- Each worker keeps a `ReplicaBoard`: one `ReplicaReport` per replica actor it hosts, with actor id, replica id, model, status, pid, and request and token counters.
- Replica actors write to the board after starting, after a failed start, after every call, and when dropped. Constructors receive their actor id through the new `ActorContext`.
- Every heartbeat carries the full board. The head stores the latest snapshot per worker, accepted only from registered workers, and drops it when the worker unregisters or expires.
- `ListReplicas{model}` returns the registry. A replica whose actor the head has already failed (worker lost, restarts exhausted) is reported as `FAILED` even if its worker's last snapshot said `READY`.
- Staleness is bounded by the heartbeat interval (1 second by default).

### Router (`mini_ray_client::ReplicaPool`)

- `ReplicaPool::create(client, model, n, config)` creates `n` actors with no restarts and starts each one with an `info` call. It waits until every replica appears in the registry, ready or failed, and fails with `NoReadyReplica` if none load.
- `ReplicaPool::discover(client, model, config)` routes over replicas that already exist, so other clients can share a pool.
- `generate(request)` sends the request to the next ready replica in strict round-robin order, using the `try_generate` method with scheduler retries disabled:
  - `RequestFailed` (the engine rejected the request) is returned as `PoolError::Request`, with no retry and no change to the pool.
  - A failed task (replica crashed, timed out, or its worker was lost) marks that replica failed for the pool's lifetime and retries on the next ready replica, up to `max_attempts`.
  - A client-side timeout or transport error is returned without failing over, because the attempt may still be running.
- `routed_counts()` and `ready()` expose what the router did.

`cargo run -p mini-ray-client --example replica_pool` runs it against a head and two workers.

### Tests

- Head (`mini-ray-head`): snapshots per worker, filtering by model, removal on unregister, rejection from unregistered workers, and the failed-actor override.
- Worker (`heartbeat_request_carries_replica_snapshot`): the board becomes the heartbeat.
- End to end (`crates/mini-ray-worker/tests/replica_pool.rs`, with real background workers):
  - 3 replicas on 3 workers with strict rotation, plus discovery by a second pool
  - a replica killed with `kill -9`, where exactly one request fails over and the registry then shows it failed
  - a rejected request with no failover
  - a pool where no replica can load

### Known gaps carried into later milestones

- **No streaming to the client.** Tokens stream from the engine to the worker, but an actor result is one object, so the client gets the full completion at the end. (Milestone 3)
- **Round-robin is blind to load.** The router does not see queue depth, in-flight tokens, or memory pressure, and each client routes on its own with no global view. Moving routing into a shared request scheduler is part of milestones 3–4.
- **One request at a time per replica.** Actor sequencing serializes calls to a replica, and a worker runs actor leases one after another. Batching inside vLLM is not used yet. (Milestone 3)
- **Blocking execution.** Replica start and requests block a worker runtime thread, as all actor methods do today.
- **Failed replicas are not replaced.** A pool shrinks as replicas fail. Starting replacements is capacity management. (Milestone 5)
- **No GPU ownership.** Workers do not assign devices or reserve GPU memory. `--replica-env CUDA_VISIBLE_DEVICES=...` is set by hand for each worker. (Milestone 5)
- **Worker loss is not covered end to end.** It relies on the head failing a dead worker's actors after heartbeat expiry (10 seconds). The router treats that as a replica failure, but no test exercises it.
- **vLLM unverified on hardware.** The adapter is tested against a fake module that matches vLLM's async API. A real GPU run is still needed, and API details can shift between vLLM releases.
