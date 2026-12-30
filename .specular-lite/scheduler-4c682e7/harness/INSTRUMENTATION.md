# Reproducing Rust trace validation

## Install the checker

Specular Lite ships in the `specular-cli` package from
[Specular](https://github.com/specular-org/Specular/blob/main/docs/Usage.md).
These checks used version 1.7.1. The repository ignores `.agents/skills/`, so
create the link once per clone. From the repository root, run

```sh
python3 -m venv ~/.local/share/specular-cli
~/.local/share/specular-cli/bin/pip install specular-cli==1.7.1
skill=$(~/.local/share/specular-cli/bin/python -c 'import pathlib, specular_cli; print(pathlib.Path(specular_cli.__file__).parent / "_runtime/skills/specular-lite")')
mkdir -p .agents/skills
ln -s "$skill" .agents/skills/specular-lite
```

To check one model configuration without Specular Lite, use Java and
[`tla2tools.jar`](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0)
from the model directory.

```sh
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 1 -fp 0 -config steal.cfg MC.tla
```

## Which code this checks

The first seven traces came from `4c682e7`. The report boundaries trace
was added during review at `5f8378f` with the updated harness. The Rust
implementation is unchanged between them. `run.sh` copies the crates in
the **current checkout**, so fresh traces describe that revision. Nothing runs
the replay automatically. Rerun it after changing scheduler or head transitions.
To reproduce the original capture, use a separate worktree of this branch and
restore `crates/`, `Cargo.toml` and `Cargo.lock` from `4c682e7` there. The
lost-acknowledgement cases also run in `cargo test --workspace`.

## Replay the traces

Select a Java 21+ executable with
`SPECULAR_LITE_JAVA` when necessary. Use Python 3.10+. Run the following in a shell with GNU timeout
(`gtimeout` also works), protoc, Rust, the Cargo dependencies cached
and loopback access. The first command may populate the Specular cache.

```sh
python3 .agents/skills/specular-lite/scripts/prepare.py
cd .specular-lite/scheduler-4c682e7
out=$(mktemp -d)
python3 harness/replay.py "$out/saved" --controls
harness/run.sh "$out/traces"
python3 harness/replay.py "$out/fresh" --traces "$out/traces" --controls
```

The first replay uses the committed traces and needs no Rust build or
network listener. The next two commands collect and validate new events.
Each output directory must be new. The driver requires all eight cases.
For an alternate skill location, pass `--scripts /path/to/specular-lite/scripts`.
The config header selects the model constants. The footer records the number
of events. TLC checks `TraceMatched`, the post-state after every event and
the recorded RPC decisions. The runner requires one distinct state per
event plus the starting state. Negative controls use copies under the
results directory. Each must fail at its specific event.

## Capture points

- `apply.sh` copies the manifests and crates to scratch space. It adds
  observer modules and test dependencies there. `run.sh` removes the
  scratch repository on exit. No production dependency or binary changes.
- `src/head.rs` extends the scenarios in crates/mini-ray-head/tests/leases.rs.
  Run::emit snapshots the head after a request and before the next one.
  `src/scheduler.rs` reads private state without mutating it.
- `src/wire.rs` forwards worker traffic to HeadService over loopback.
  It records the real start decision before injecting the reply error.
  Both workers are registered before Init. Re-registration preserves the
  same two slots. Heartbeats and registration refreshes leave the modeled
  fields unchanged. Handler counters and the returned object are checked
  in Rust. The original worker must return the injected error.
- See the [capture map](../instrumentation-spec.md) for each modeled event.
  Add new state fields to the snapshot and ValidatePostState together.
  For a new operation, record the response, call the corresponding base
  action in TraceStep and rerun every case.

For the post-replay safety run, use the following from the model directory.

```sh
timer=$(command -v timeout || command -v gtimeout)
"$timer" 1800 python3 ../../.agents/skills/specular-lite/scripts/tlc.py check MC.tla \
  --config MC.cfg --workers 1 --heap 512m --log "$out/mc.log" -- -fp 0 -coverage 1
```
