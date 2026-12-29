"""Run python3 docs/specular-review/2026-12-24/ipc/probe.py from the repository root."""

import json
from pathlib import Path
import subprocess
import tempfile
import venv


with tempfile.TemporaryDirectory(prefix="mr-ipc-", dir="/tmp") as temp:
    scratch = Path(temp).resolve()
    venv.EnvBuilder(symlinks=True, with_pip=False).create(scratch / "venv")
    probe = scratch / "prefix.py"
    probe.write_text("from pathlib import Path\nimport sys\n"
                     "Path(__file__).with_name('prefix').write_text(sys.prefix)\n")
    subprocess.run([scratch / "venv/bin/python", probe], check=True)
    prefix = scratch / "prefix"
    assert Path(prefix.read_text()).resolve() == scratch / "venv"
    print("Direct child sys.prefix =", prefix.read_text(), flush=True)
    prefix.unlink()

    build = subprocess.run(
        ["cargo", "build", "--locked", "-p", "mini-ray-launcher", "--message-format=json"],
        capture_output=True, text=True, check=True,
    )
    library, = (Path(path) for line in build.stdout.splitlines()
                for path in json.loads(line).get("filenames", [])
                if path.endswith("/libmini_ray_launcher.rlib"))
    subprocess.run(["rustc", "--edition=2021", Path(__file__).with_suffix(".rs"),
                    "-L", f"dependency={library.parent}/deps",
                    "--extern", f"mini_ray_launcher={library}",
                    "-o", scratch / "probe"], check=True)
    subprocess.run([scratch / "probe", scratch], check=True)
