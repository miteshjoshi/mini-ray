"""Run from the repository root. These checks assert the observed symptoms at 1e92c09."""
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
    for package, name in [("worker", "routing"), ("head", "leases")]:
        tests = root / f"crates/mini-ray-{package}/tests"
        tests.mkdir(exist_ok=True)
        shutil.copyfile(here / f"{name}.rs", tests / f"{name}.rs")
        subprocess.run(["cargo", "test", "--locked", "--offline", "--quiet",
                        "-p", f"mini-ray-{package}", "--test", name, "--",
                        "--nocapture", "--test-threads=1"], cwd=root, check=True)
