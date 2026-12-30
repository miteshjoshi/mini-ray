# Reproducing Rust trace validation

From the repository root, select a Java 21+ executable with
`SPECULAR_LITE_JAVA` when necessary. Use the project-local Specular Lite
skill and Python 3.10+. Run the following in a shell with GNU timeout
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
Each output directory must be new. The driver requires all seven cases.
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
