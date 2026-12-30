"""Replay Rust NDJSON with Specular Lite. Require full consumption and a nonempty search."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

MODEL = Path(__file__).resolve().parents[1]
SCENARIOS = ("retry", "report_boundaries", "steal", "ordering", "exhaustion", "expiry",
             "lost_ack_retry", "lost_ack_zero")


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def replay(scripts, trace, dest, mismatch=None):
    dest.mkdir()
    for name in ("Trace.cfg", "Trace.tla", "Scheduler.tla"):
        shutil.copyfile(MODEL / name, dest / name)
    log = dest / "check.log"
    result = subprocess.run(
        [sys.executable, scripts / "tlc.py", "check", "Trace.tla", "--config", "Trace.cfg",
         "--workers", "1", "--heap", "512m", "--log", log, "--", "-fp", "0"],
        cwd=dest, env={**os.environ, "JSON": str(trace.resolve())},
        stdout=subprocess.DEVNULL, timeout=90,
    )
    text = log.read_text()
    if mismatch is not None:
        cursors = re.findall(r"^/\\ l = (\d+)$", text, re.MULTILINE)
        if (result.returncode != 13 or "Temporal property TraceMatched was violated" not in text
                or not cursors or int(cursors[-1]) != mismatch):
            raise RuntimeError(f"Expected TraceMatched to fail at event {mismatch}. See {log}")
        print(f"{trace.stem} rejected at event {mismatch}")
        return
    events = rows(trace)[1:-1]
    search = re.search(r"(\d+) distinct states found, 0 states left on queue\.", text)
    if (result.returncode or "No error has been found." not in text or not search
            or "Finished checking temporal properties" not in text
            or int(search[1]) != len(events) + 1):
        raise RuntimeError(f"Replay incomplete or failed. See {log}")
    print(f"{trace.stem} matched {len(events)} events")
    return Counter(row["event"]["name"] for row in events)


def controls(scripts, source, out):
    # Derive negative examples only in the new results directory.
    for name, scenario in [("bad-start", "retry"), ("bad-restart", "exhaustion"),
                           ("bad-final", "steal"), ("bad-output", "report_boundaries"),
                           ("bad-exhaustion", "report_boundaries")]:
        data = rows(source / (scenario + ".ndjson"))
        if name == "bad-start":
            event = next(i for i, row in enumerate(data[1:-1], 1)
                         if row["event"]["name"] == "Start" and not row["event"]["msg"]["accepted"])
            data[event]["event"]["msg"]["accepted"] = True
        elif name == "bad-restart":
            event = next(i for i, row in enumerate(data[1:-1], 1)
                         if row["event"]["name"] == "Lose")
            data[event]["event"]["state"]["restarts"] = 0
        elif name == "bad-output":
            event = next(i for i, row in enumerate(data[1:-1], 1)
                         if row["event"]["name"] == "Report" and not row["event"]["msg"]["accepted"])
            data[event]["event"]["msg"]["accepted"] = True
        elif name == "bad-exhaustion":
            event = next(i for i, row in enumerate(data[1:-1], 1)
                         if row["event"]["state"]["tasks"]
                         and row["event"]["state"]["tasks"][0]["phase"] == "failed")
            data[event]["event"]["state"]["tasks"][0]["phase"] = "done"
        else:
            event = len(data) - 2
            data[event]["event"]["state"]["tasks"][0]["phase"] = "running"
        path = out / (name + ".ndjson")
        path.write_text("".join(json.dumps(row) + "\n" for row in data))
        replay(scripts, path, out / name, mismatch=event)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="New directory for TLC logs")
    parser.add_argument("--traces", type=Path, default=MODEL / "traces")
    parser.add_argument("--scripts", type=Path,
                        default=MODEL.parents[1] / ".agents/skills/specular-lite/scripts")
    parser.add_argument("--controls", action="store_true")
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    scripts = args.scripts.resolve()
    totals = Counter()
    for name in SCENARIOS:
        totals.update(replay(scripts, args.traces / (name + ".ndjson"), out / name))
    print("Matched events", dict(totals))
    if args.controls:
        controls(scripts, args.traces, out)


if __name__ == "__main__":
    main()
