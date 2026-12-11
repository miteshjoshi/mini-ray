"""Replica fixture with a subprocess that intentionally outlives the engine host.

Used by Rust supervisor tests. The supervisor must clean up the inherited process group,
including when the direct child exits first. The subprocess also has its own time limit.
"""

from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "mini_ray_worker"))
from replica_worker import main


if __name__ == "__main__":
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    Path("descendant.pid").write_text(str(child.pid))
    sys.exit(main())
