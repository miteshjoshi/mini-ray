"""Run from the repository root. Replay the review against the scheduler version in this checkout."""
from pathlib import Path
import shutil
import subprocess
import tempfile

here = Path(__file__).resolve().parent
with tempfile.TemporaryDirectory(prefix="mr-check-", dir="/tmp") as scratch:
    root = Path(scratch)
    for name in ("Cargo.lock", "Cargo.toml"):
        shutil.copy2(name, root)
    for name in ("crates", "python"):
        shutil.copytree(name, root / name, ignore=shutil.ignore_patterns("__pycache__", "target"))
    def check(package, name, *options):
        subprocess.run(["cargo", "test", "--locked", "--offline", "--quiet",
                        "-p", f"mini-ray-{package}", "--test", name, "--",
                        "--nocapture", "--test-threads=1", *options], cwd=root, check=True)

    shutil.copyfile(here / "routing.rs", root / "crates/mini-ray-worker/tests/routing.rs")
    leases = root / "crates/mini-ray-head/tests/leases.rs"
    if leases.exists():
        # The scheduler fixes supply live RPC tests and replace the two worker
        # probes that deliberately reproduced incorrect results on the baseline.
        check("head", "leases")
        check("worker", "end_to_end")
        check("worker", "routing", "--skip", "queued_calls_split_actor_state",
              "--skip", "running_work_can_be_stolen")
    else:
        leases.parent.mkdir(exist_ok=True)
        shutil.copyfile(here / "leases.rs", leases)
        check("head", "leases")
        check("worker", "routing")
