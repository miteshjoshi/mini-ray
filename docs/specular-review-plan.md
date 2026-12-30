# mini-ray review with Specular

Prepared 2026-12-24 against commit `1e92c0937cd88dc03dba63da95a0546ce49a72de`.
The [interactive analysis and replay report](specular-review/2026-12-24/analysis-report.md)
and [modeling brief](specular-review/2026-12-24/modeling-brief.md) are complete.
The [scheduler verification report](../.specular-lite/scheduler-4c682e7/report.md)
covers the bounded TLA+ checks and Rust trace replay at `4c682e7`.
The wider object lifecycle and replica review remain outside this model.

## Objective

Review the implemented runtime for failures in task ownership, actor sequencing,
object lifetime, and persistent replica recovery. Use Specular's TLA+ workflow
for state transitions and interleavings, then reproduce candidate defects in
the Rust/Python implementation. The priorities below are proposed from the code
and documented behavior; they are questions to investigate, not findings.

## Installation

- CLI: `specular 1.7.1`, installed from the official `specular-cli` package in
  `~/.local/share/specular-cli`, using Python 3.11.
- Entry point: `~/.local/bin/specular`. Its wrapper selects the existing
  `/opt/homebrew/opt/openjdk@25` and Homebrew coreutils for GNU `timeout`.
  The shell's default Java remains unchanged.
- Tools and Python tool environments: `~/.specular/runtime/4aceaf0488f5a546`.
- Review outputs: `~/.specular/runs` by default.
- Codex integration: project-local skill links in `.agents/skills/`, with
  profile-wide MCP registrations managed by `specular setup`.
- Verify from this repository with `specular setup --check`. Restart Codex to
  load newly registered MCP servers and discover the installed skills.
- Upgrade with
  `~/.local/share/specular-cli/bin/python -m pip install --upgrade specular-cli`,
  followed by `specular setup --check` and setup if repairs are needed.

## Review order

### 1. Scheduler and head service

Start here: this layer controls correctness for both ordinary tasks and replicas.

| Priority | Question and intended behavior | Source anchors |
| --- | --- | --- |
| First | Can a delayed completion or failure from an earlier attempt be accepted after retry, reassignment, or stealing, especially when the same worker later owns the task again? Only the current execution should determine the result. Trace whether the wire protocol supplies enough identity to enforce that expectation. | `Scheduler::{lease_tasks,fail,remove_worker,ensure_owned_by_worker}`, protobuf `TaskLease`, `CompleteTaskRequest`, `FailTaskRequest` |
| First | Can worker expiry race with polling, actor ownership assignment, or method submission and leave methods on different owners or stranded? The actor's methods should remain serialized and respect sequence order across recovery. | `HeadService::{cleanup_expired_workers,recover_actors_owned_by,poll_task,submit_actor_task}`, `Scheduler::actor_turn_available` |
| First | Can terminal cleanup overlap a new consumer submission or object publication and delete bytes still needed by active work? Dependency references and physical object availability should remain consistent. Include constructor dependencies. | `HeadService::{cleanup_terminal_metadata,complete_task,submit_actor_task}`, `Scheduler::{submit,record_terminal_task,cleanup_terminal_tasks}`, object store |
| Next | Can repeated polling or stealing lease more work than configured capacity, or grant work after high/critical pressure is recorded? Compare the scheduler's accounting with worker-side acceptance and execution. | `Scheduler::{lease_tasks,steal_from_busiest}`, `steal_capacity`, `Worker::poll_and_execute_once` |
| Next | Can failure, retry exhaustion, or actor restart exhaustion leave a dependent task permanently pending without an observable producer failure? Distinguish documented retention behavior from lost progress. | `Scheduler::{fail,fail_tasks,output_failure}`, `HeadService::{get_object,recover_actors_owned_by}` |

Follow calls across scheduler, actor metadata, object store, and gRPC boundaries.
Scheduler methods mutate under one lock, but head handlers release/acquire
different locks across awaits. Preserve those boundaries in the analysis rather
than assuming an entire handler is atomic. The production worker does not call
`mark_running`; include executions that remain represented as `Leased` while
actually running when investigating stealing.

### 2. Replica discovery and routing

Follow `ReplicaBoard` heartbeat snapshots through `HeadService::heartbeat`,
`list_replicas_for`, and `ReplicaPool::{generate,refresh,apply}`.

- Can a heartbeat overlapping worker removal restore a stale ready replica?
  Does actor failure consistently override an older ready report?
- When a worker disappears during generation, does the pool fail over after
  heartbeat expiry, bound attempts, and stop choosing the failed replica?
  Add this real-process case: `docs/llm-serving.md` identifies it as missing.
- Do request rejection, replica failure, and uncertain client timeout take
  distinct paths? Rejection should preserve the replica; client timeout or
  transport uncertainty should return without issuing a second attempt.
- Can concurrent callers and registry refresh produce invalid routing choices
  or revive a replica the pool has already marked failed?

Use fixture replicas and existing pool tests before considering GPU execution.
Cross-replica exactly-once execution is not an existing runtime guarantee;
describe ambiguity honestly when an execution loses contact with the head.

### 3. Rust/Python protocol and process lifecycle

Inspect `mini-ray-launcher::{replica,serve,session,launcher}`, Python
`replica_worker.py`, both protocol modules, and `engines/async_bridge.py`.

- Can partial frames, EOF, terminal-message/exit races, or wrong request identity
  produce success, hang past deadlines, or contaminate the next request?
- Does a recoverable request failure return a replica to Ready while fatal,
  timeout, crash, and protocol errors make it unusable?
- Do startup failure, request failure, shutdown, and Drop terminate the owned
  process group and reap the direct child, including a leader that exits first?
- Can early stream closure leave generation active in the async engine bridge,
  leak pending work, or prevent later shutdown?

Use deterministic fixtures, fake engines, and protocol vectors. Real vLLM/GPU
compatibility is a separate hardware validation task.

## Execution sequence

1. Record the reviewed commit and working-tree diff. Run the existing baseline
   checks below and retain failures before attributing anything to Specular.
2. Start with analysis only. Inspect its modeling brief, source mappings, and
   scenario coverage against pass 1 before spending resources on model checking.
3. For each pass, agree its scope and write focused `--guidance` using the
   installed `writing-modeling-guidance` skill. Keep later passes separate so
   scheduler and protocol concerns do not create one oversized model.
4. Generate the specification and harness. Review source correspondence, actual
   synchronization boundaries, fault assumptions, and reachable failure paths.
   Let specification generation select abstractions and state-space bounds.
5. Validate traces against the implementation, then check safety and progress.
   State fairness and delivery assumptions explicitly for progress claims.
6. Reproduce each candidate with a deterministic test or controlled real-process
   scenario. Investigate model-only violations before labeling them code bugs.
7. Deliver findings ordered by impact, with source locations, triggering event
   sequence, expected/actual behavior, reproduction command, and evidence.
   Record checked bounds, uncovered questions, and environment limits separately.

Baseline commands, run from the repository root:

```sh
cargo test --workspace --locked
PYTHONPATH=python python3 -m unittest discover -s python/tests -v
cargo fmt --all -- --check
```

The CLI dry run used the following command. The review used the interactive
code-analysis skill and local probes.

```sh
specular run --dry-run --agent=codex --effort=high --max-parallel=1 \
  --artifact=/Users/mitesh/mini-ray --keep-original \
  --skip-specgen --skip-harness --skip-validate \
  --skip-confirmation --skip-classification \
  'mini-ray|miteshjoshi/mini-ray|Rust|docs/architecture.md and docs/llm-serving.md'
```

The first command surveys the repository; focused later runs should add the
approved pass-specific guidance. Use `--dry-run` to inspect launch commands.
Use `--keep-original` for implementation instrumentation and reproduction work;
inspect its resulting source patch before applying changes. Save the emitted run
ID for resuming with `--run-id`. Omit `--model` to use the configured Codex model.

## Resource limits and completion criteria

At setup, the machine had about 12 GiB of free disk space, below Specular's
recommended 100 GB. Check disk and available memory before a full run; expand
storage or move runs to a larger volume if needed. Keep agent concurrency at one
initially, and set explicit `--tlc-memory-limit` and `--tlc-worker-limit` budgets
for model checking after inspecting available resources. Do not treat an
out-of-memory run or incomplete search as verification success.

Complete a pass when every priority question has evidence or an explicit coverage
gap, candidate bugs have implementation-level verdicts, and the report identifies
the source revision, model bounds, assumptions, harness checks, and reproduction
results. A bounded search with no violations is evidence within those bounds,
not a proof of the entire runtime.

References: [Specular installation and usage](https://github.com/specular-org/Specular/blob/main/docs/Usage.md),
[mini-ray architecture](architecture.md), [serving behavior and gaps](llm-serving.md),
[launcher contract](../crates/mini-ray-launcher/README.md).
