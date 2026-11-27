"""Run the real edge agent against the simulator's store-day, twice, and stop it like `docker stop`.

Usage (from the repo root):  python3 -I tools/run_agent.py "$PWD"
Needs the simulator output: .venv/bin/python -m sim.run --seed 1 --date 2026-11-23 --stores 1
Deletes and rebuilds data/agent-state/ (git-ignored) each time.
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

root = Path(sys.argv[1])
out = root / "src/EdgeAgent/bin/Debug/net10.0"
state = root / "data/agent-state"
day = root / "data/out/feeds/2026-11-23/STORE-001"

subprocess.run(["dotnet", "build", str(root / "src/EdgeAgent"), "-v", "q", "-nologo"], check=True, capture_output=True)
shutil.rmtree(state, ignore_errors=True)  # start from a clean state folder

env = dict(os.environ,
           EdgeAgent__HeartbeatSeconds="2",
           EdgeAgent__StateFolder=str(state),
           EdgeAgent__PosDrop__DropFolder=str(day / "pos"),
           EdgeAgent__PosDrop__SettleSeconds="1",
           EdgeAgent__PosDrop__UnterminatedAfterSeconds="10",
           EdgeAgent__CoolerDrop__DropFolder=str(day / "sensors"),
           EdgeAgent__CoolerDrop__SettleSeconds="1",
           EdgeAgent__CoolerDrop__UnterminatedAfterSeconds="10")


def count(name):
    p = state / name
    return sum(1 for _ in p.open()) if p.exists() else 0


def outcomes(ledger):
    tally = {}
    for line in (state / ledger).open():
        o = json.loads(line)["Outcome"]
        tally[o] = tally.get(o, 0) + 1
    return tally


for run in (1, 2):
    # cwd = the build output, as WORKDIR /app is in the container, so appsettings.json is found.
    agent = subprocess.Popen(["dotnet", "EdgeAgent.dll"], cwd=out, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(8)  # four 2-second ticks: first sighting, then ready
    agent.send_signal(signal.SIGTERM)  # what `docker stop` sends
    log, _ = agent.communicate(timeout=30)
    print(f"run {run}: exit code {agent.returncode}")
    print(f"   POS:    ledger {outcomes('pos-ledger.jsonl')}; lines {count('pos-lines.jsonl'):,}; "
          f"quarantine {count('pos-quarantine.jsonl'):,}")
    print(f"   Cooler: ledger {outcomes('cooler-ledger.jsonl')}; readings {count('cooler-readings.jsonl'):,}; "
          f"quarantine {count('cooler-quarantine.jsonl'):,}")
    errors = [l for l in log.splitlines() if "fail" in l.lower() or "error" in l.lower()]
    print(f"   log: {len(errors)} error lines; started with: "
          + next((l.strip() for l in log.splitlines() if "Connectors:" in l), "?"))
