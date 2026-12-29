# Replica IPC review at 1e92c09

Run these checks from the repository root on Unix with Python 3 and Rust.
The table records the original failures. The probes now check the fixes.
A word above 1,024 UTF-8 bytes returns a request error. Wire version 1 requires
at least one token per chunk, so splitting a single token would violate the
completion count. A subsequent request must succeed on the same replica.

```sh
python3 docs/specular-review/2026-12-24/ipc/probe.py
python3 docs/specular-review/2026-12-24/ipc/worker_probe.py
```

The first check builds the workspace launcher, links a temporary Rust probe
and starts local Python processes over Unix sockets. The second uses the
Python worker's actual serve loop with a synthetic engine and byte stream.
Both passed on macOS with Python 3.14. No GPU or real vLLM was involved.

## Observations

| Case | Observed behavior | Where to look |
| --- | --- | --- |
| Symlinked virtual environment | Direct invocation used the selected environment. The replica child reported the base interpreter's prefix. Packages installed only in the selected environment may be unavailable. | `crates/mini-ray-launcher/src/replica.rs:231-235` resolves the executable symlink. The one-shot path uses the same operation at `launcher.rs:126-129`. Only the serving path was exercised here. |
| Local encoding error | A prompt within the 16 KiB text limit exceeded the 64 KiB frame limit after JSON encoding. The serializer rejected it before any socket write. The host marked the replica failed and refused the next ordinary request. | `serve.rs:115-125,262-268`, `protocol.rs:259-265`, `replica.rs:429-449,463-465` in the launcher |
| Oversized fixture output | A single 1,024-byte word succeeded. At 1,025 bytes the fixture emitted a chunk exceeding the protocol limit. The worker sent a fatal engine error and the replica failed. | `python/mini_ray_worker/engines/fixture.py:37-41`, `serve_protocol.py:64-68`, `replica_worker.py:77-86` |
| Multibyte request error | A 2,049-character ASCII error reached the caller as a request rejection. The same count of two-byte characters triggered a protocol exception and engine shutdown before the rejection was sent. | `replica_worker.py:79-82` slices characters. `serve_protocol.py:75-79` and `protocol.py:43-49` enforce a UTF-8 byte limit. |
| Disconnect while sending a chunk | The engine shut down before the generator closed. The async bridge's abort path depends on an event loop which shutdown clears. The probe confirms the order only. GPU resource retention remains unmeasured. | `replica_worker.py:69-96`, `engines/async_bridge.py:99-120`. The test at `python/tests/test_engines.py:153-157` closes the stream explicitly. |

In the normal control, the fixture's `!fail` rejection preserved readiness.
The distinction matters for routing. The worker maps a replica failure to
task failure at `crates/mini-ray-worker/src/replica_actor.rs:208-217`, and
`crates/mini-ray-client/src/serving.rs:287-297` removes the replica from the
pool and allows another attempt. The probes stop at the launcher or worker.

Preserve the virtual environment's symlink when making the executable path
absolute. Check the encoded request size before advancing the session. Apply
wire byte budgets to generated output and diagnostics, report recoverable
request errors where appropriate, and close streams before engine shutdown.
