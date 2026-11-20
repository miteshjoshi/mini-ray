# mini-ray-launcher

Implemented milestone: matching Rust/Python frame codecs and a one-child Unix-socket fixture launcher. The fixture uses the Python standard library and writes test bytes to `model.pt`; it does not import PyTorch or create trained weights.

The launcher is a standalone library in the workspace. Registration as a `pytorch_train` worker handler, real CPU training, live metric callbacks, cooperative cancellation, and process reuse remain future work.

## Run the fixture

Requires Rust 1.78 or newer and Python 3.8 or newer on macOS/Linux. No Python packages need installation. Set `MINIRAY_TEST_PYTHON` to choose another interpreter; it is a path/name, not a shell command with arguments.

From the repository root:

```sh
cargo run -p mini-ray-launcher --example fixture -- /tmp/mini-ray-fixture-output
```

Each invocation gets a new directory containing `stdout.log`, `stderr.log`, and the fixture artifact. Logs/artifacts remain for inspection; the temporary private runtime directory and socket are removed. The example prints the resulting paths.

## Library entrypoint

```rust
use mini_ray_launcher::{Launcher, LauncherConfig};
use mini_ray_launcher::protocol::TrainConfig;

let launcher = Launcher::new(LauncherConfig::new(
    "python3",
    "python/mini_ray_worker/fixture_worker.py",
    "/tmp/mini-ray-fixture-output",
));
let result = launcher.launch(TrainConfig {
    learning_rate: 0.01,
    steps: 20,
    seed: 42,
})?;
```

This fragment belongs in a function that returns a compatible `Result`. The script implements the same wire protocol; arbitrary Python programs need a bootstrap adapter.

## Implemented behavior

- Frames have a four-byte big-endian length and a UTF-8 JSON envelope, limited to 64 KiB before body allocation.
- Typed messages validate version, canonical invocation UUID, positive monotonic per-direction sequences, direction/order, field shapes, numeric limits, and finite losses. Unknown/duplicate fields and nonstandard JSON numeric constants are rejected. Hello debug output and protocol errors omit the launch secret.
- Rust binds a private Unix socket, starts the configured Python executable with argument-vector parameters, and performs `Hello → HelloAck → Ready → Run → Started → Metric… → Result/Error`.
- The subprocess uses a fresh random launch token and invocation identity. The socket path must be shorter than 100 bytes; choose a short `runtime_root` when needed. Private runtime directory/endpoint permissions restrict admission, but do not sandbox same-user code.
- The launcher returns success only after one valid Result, clean channel EOF, exit zero, and a nonempty model file resolving within the invocation directory. Buffered terminal messages are drained before exit classification. A reported Error remains a failure even if the process exits zero.
- Startup/execution/exit waits are bounded. A frame's shorter total timeout starts with its first byte; quiet execution uses the execution deadline. Partial bytes do not reset a frame timeout.
- The synchronous first implementation uses nonblocking socket reads/writes and a 5 ms polling interval. It keeps only a metric count; it has no unbounded progress queue. Stdout/stderr go directly to files. Files can grow on disk; retention/quotas are not implemented.
- On failed launches, the immediate child is killed if still running and reaped; socket cleanup is attempted. Cleanup errors preserve the primary failure when available. OS termination/reaping can exceed nominal deadlines. Descendant termination and parent-death handling are not implemented; the fixture does not spawn descendants.

The schemas/session validators include Cancel/Cancelled for the planned conversation, but `Launcher::launch` does not expose cooperative cancellation yet. IPC disconnect or a killed child is not classified as confirmed OOM. The launcher neither retries nor changes scheduler ownership.

## Tests

```sh
cargo test -p mini-ray-launcher
PYTHONPATH=python python3 -m unittest discover -s python/tests -v
cargo test --workspace
cargo fmt --all -- --check
```

Python is required for the subprocess tests; a missing interpreter is a failure, not a skipped success. Unix socket tests require permission to bind local sockets. Windows can use the pure codec/session library, but the launcher and its integration tests are Unix-only.

Both languages consume the same [wire vectors](../../python/tests/wire_cases.json): 12 valid messages and 37 invalid cases. A real Python subprocess decodes/re-encodes Rust frames and Rust validates the responses. Other tests exercise partial reads/writes, coalesced frames, exact/oversized/truncated frames, invalid UTF-8/JSON, wrong identity/token/version/sequence, duplicate terminals, startup/application/process failures, model validation, repeated invocations, paths with spaces, and deadline cleanup.

The subprocess checks use fixtures, not real training. The existing head/worker integration tests remain separate evidence for the Rust runtime; they do not yet execute this launcher through the head.

Related: [IPC comparison](../../pytorch-integration/ipc-design-comparison.md), [implementation sketch](../../pytorch-integration/ipc-implementation-sketch.md).
