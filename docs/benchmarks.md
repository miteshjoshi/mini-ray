# Task benchmarks

The harness starts a real head process and separate worker processes on loopback. It uses
the production head, scheduler, worker loop, retry logic, and gRPC client APIs. The task is
a nullary Rust handler returning `42`, its PID, and a handler-entry timestamp. This measures
framework overhead for tiny tasks; it does not measure application compute or LLM inference.

## Run

```sh
cargo build --release -p mini-ray-worker --example benchmark --locked
target/release/examples/benchmark run \
  --tasks 500 --warmup 100 --concurrency 32 \
  --workers 2 --slots 4 --poll-ms 100 \
  --repetitions 3 --recovery-trials 3 \
  --output benchmark-results/default-poll
```

For a controlled polling comparison, repeat with `--poll-ms 10`, `--recovery-trials 0`, and
a new output directory. Existing output directories are rejected rather than overwritten.
`--timeout-s` bounds each task batch and each recovery wait (default 30 seconds).

## Measurement definitions

- **Tasks per second:** successfully completed and retrieved tasks divided by batch wall
  time, including submission and result retrieval. Clients use bounded, closed-loop
  concurrency: each lane submits a task and waits for it before submitting another.
- **Dispatch latency:** client time immediately before `SubmitTask` to handler entry. It
  includes submission RPC time, queueing, worker polling, and worker dispatch. It excludes
  handler execution and client result polling. Timestamps use the same host's system clock;
  backwards-clock samples fail the trial. Do not use this timestamp method across hosts.
- **End-to-end latency:** monotonic client elapsed time from submission to observing the
  result. Result polling is included and can inflate this metric.
- **Recovery:** the victim writes an execution marker inside the handler and then blocks.
  A survivor is registered, the victim is forcibly killed, and the harness awaits the
  **same output ID**. It verifies the returned PID belongs to the survivor. Report both
  kill-to-retry-handler and kill-to-result; these include heartbeat failure detection.

Each repetition uses a fresh cluster. Connections and warmup are outside the measured
batch. Each lane has independent connections, avoiding the shared mutex in `Client::clone`.
All task outputs are checked. Unexpected RPC errors and missing results fail the run;
only `NotFound` while awaiting an unfinished output is retried. A partial run has no final
`summary.json`. Child processes are killed and reaped on normal exit and error unwinding.

Workers retain production resource-pressure checks. The default worker poll interval is
100 ms; the default heartbeat is 1 second, expiry is 10 seconds, and the head liveness loop
runs every second. Shortening the poll interval is an explicit experimental setting.
The head and each worker use two Tokio runtime threads in these runs.

The output directory contains a machine/configuration manifest, per-task raw samples,
per-trial summaries, and child logs. Metadata includes source revision, dirty state,
compiler, build profile, CPU, available parallelism, memory, and executable hash. The
macOS CPU/memory fields may be empty on other operating systems. Use release builds and
multiple trials; report trial medians and ranges rather than treating one run as a limit.

## Local results: 12 December 2026

Apple M1, 8 logical CPUs, 8 GiB RAM, macOS (Darwin 25.0.0), Rust 1.78.0, release
build. Source revision `1a41416ba623a4b5258bb0d0fae954b211073c04` plus the benchmark
changes in this working tree; exact executable hashes are in the saved manifests.
Two workers, four slots each, concurrency 32, 100 warmup tasks and 500 measured tasks
per trial. Three fresh-cluster trials per setting; 1 ms result-poll interval.

| Worker polling | Tasks/sec, median (range) | Dispatch P50 | Dispatch P95 | Dispatch P99 | End-to-end P95 |
| --- | --- | --- | --- | --- | --- |
| 100 ms (default) | 80.3 (78.6–80.6) | 397.85 ms | 404.53 ms | 436.25 ms | 410.91 ms |
| 10 ms (explicit setting) | 800.4 (795.3–801.4) | 38.28 ms | 39.96 ms | 40.59 ms | 42.17 ms |

Latency columns are medians of the three trial percentiles, not pooled percentiles.
The same binary and workload were used for both settings. The shorter setting's trials
lasted about 0.62 seconds each, so these are short local measurements rather than a
sustained-load capacity claim.

Three additional trials at the default polling interval killed a confirmed in-flight
worker and recovered its original task on an already-ready survivor. Kill-to-result
time was **9.902 seconds median**
(range 9.901–10.000 seconds). The default 10-second
heartbeat expiry dominates recovery; the result does not imply instant failover.

For this tiny-task workload, throughput closely follows the configured polling budget:
eight slots divided by 100 ms is roughly 80 tasks/sec; divided by 10 ms is roughly
800 tasks/sec. This is evidence of polling dominating these runs. It is a comparison
of runtime settings, not a claim that the benchmark changed scheduler performance.

[Machine-readable trial results](benchmark-results/2026-12-12.json) retain each trial's
configuration, distributions, metadata, and recovery evidence. Full raw samples and
process logs remain locally under `benchmark-results/2026-12-12-default-poll/` and
`benchmark-results/2026-12-12-fast-poll/` (gitignored).

A defensible project description is: “Built and benchmarked a Rust distributed task
runtime; measured 80 tasks/sec with default polling and 800 tasks/sec with 10 ms
polling on an Apple M1, and verified in-flight task recovery after worker death
in 9.9 seconds under the default failure detector.”
