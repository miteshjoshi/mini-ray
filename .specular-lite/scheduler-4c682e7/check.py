"""Repeat the bounded checks with Specular Lite. Write to a fresh directory."""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
CONFIGS = ("steal", "actor", "zero", "exhaust", "mixed", "ordering", "contention",
           "same_worker", "transfer")
# Each fault is injected separately in a disposable model copy.
CONTROLS = {
    "running-steal": ("steal", 'phase[t] = "leased" /\\ CanRun(t,w)',
                      "CanRun(t,w)", "QueuedStealsOnly"),
    "old-report": ("same_worker", "owner[t] = w /\\ grant[t] = a",
                   "owner[t] = w /\\ a > 0 /\\ a <= grant[t]", "Fencing"),
    "old-start": ("same_worker", "grant[t] = a /\\ owner[t] = w",
                  "a > 0 /\\ a <= grant[t] /\\ owner[t] = w", "Fencing"),
    "wrong-output": ("steal", "AcceptReport(t,w,a) /\\ out = t",
                     "AcceptReport(t,w,a)", "Fencing"),
    "cross-task-output": ("steal", "AcceptReport(t,w,a) /\\ out = t",
                          "AcceptReport(t,w,a) /\\ out \\in 1..submitted", "Fencing"),
    "reused-assignment": ("transfer", "![t] = serial + 1",
                          "![t] = IF v = 0 THEN serial + 1 ELSE @", "FreshAssignments"),
    "skip-order": ("actor", "u < t => phase[u] \\in EndStates",
                   'u < t => phase[u] \\in EndStates \\cup {"pending"}', "ActorOrder"),
    "lost-retry": ("steal", "THEN attempt[t]+1 ELSE attempt[t]",
                   "THEN attempt[t] ELSE attempt[t]", "RetryAccounting"),
    "exhausted-success": ("same_worker", 'ELSE IF retry THEN "ready" ELSE "failed"]',
                          'ELSE IF retry THEN "ready" ELSE "done"]', "RetryAccounting"),
    "lost-restart": ("exhaust", "THEN restarts+1 ELSE restarts",
                     "THEN restarts ELSE restarts", "RestartAccounting"),
    "missed-cancel": ("exhaust", "cancel(t) == exhaust", "cancel(t) == FALSE",
                      "RetryAccounting"),
    "missed-waiter": ("exhaust", "cancel(t) == exhaust",
                      "cancel(t) == exhaust /\\ phase[t] \\in Active", "ActorExhaustion"),
}


def run(scripts, root, scenario, fault=None):
    name = fault or scenario
    path = root / name
    path.mkdir()
    source = (HERE / "Scheduler.tla").read_text()
    if fault:
        _, old, new, expected = CONTROLS[fault]
        if source.count(old) != 1:
            raise ValueError(f"Unexpected patch site for {name}")
        source = source.replace(old, new)
    (path / "Scheduler.tla").write_text(source)
    for file in ("MC.tla", scenario + ".cfg"):
        shutil.copyfile(HERE / file, path / file)
    log = path / "check.log"
    result = subprocess.run([
        sys.executable, scripts / "tlc.py", "check", "MC.tla", "--workers", "1",
        "--heap", "512m", "--config", scenario + ".cfg", "--log", log,
        "--", "-fp", "0", "-coverage", "1",
    ], cwd=path, stdout=subprocess.DEVNULL)
    text = log.read_text()
    if fault:
        if result.returncode != 12 or f"Invariant {expected} is violated" not in text:
            raise RuntimeError(f"Expected {expected} violation. Inspect {log}")
        reader = [sys.executable, scripts / "read_tlc.py", log]
        summary = subprocess.check_output(reader + ["--summary", "--json"], text=True)
        (path / "summary.json").write_text(summary)
        diff = subprocess.check_output(reader + ["--diff", "-2", "-1"], text=True)
        (path / "last-step.txt").write_text(diff)
        data = json.loads(summary)
        if data["violation_name"] != expected or "unexpected exception" in text:
            raise RuntimeError(f"Invalid counterexample in {log}")
        print(name, "detected", expected, data["trace_length"], "states", flush=True)
    else:
        counts = re.search(r"(\d+) states generated, (\d+) distinct states found, "
                           r"0 states left on queue\.", text)
        if result.returncode or not counts or "No error has been found." not in text:
            raise RuntimeError(f"Incomplete or failed check. Inspect {log}")
        print(name, counts[2], "distinct states", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="New directory for logs and model copies")
    parser.add_argument("--scripts", type=Path,
                        default=HERE.parents[1] / ".agents/skills/specular-lite/scripts")
    parser.add_argument("--only", choices=["baseline", "controls"])
    args = parser.parse_args()
    scripts = args.scripts.resolve()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    if args.only != "controls":
        for name in CONFIGS:
            run(scripts, root, name)
    if args.only != "baseline":
        for fault, (scenario, *_) in CONTROLS.items():
            run(scripts, root, scenario, fault)


if __name__ == "__main__":
    main()
