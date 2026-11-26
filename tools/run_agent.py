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
drop = root / "data/out/feeds/2026-11-23/STORE-001/pos"

subprocess.run(["dotnet", "build", str(root / "src/EdgeAgent"), "-v", "q", "-nologo"], check=True, capture_output=True)
shutil.rmtree(state, ignore_errors=True)  # start from a clean state folder

env = dict(os.environ,
           EdgeAgent__HeartbeatSeconds="2",
           EdgeAgent__PosDrop__SettleSeconds="1",
           EdgeAgent__PosDrop__UnterminatedAfterSeconds="10",
           EdgeAgent__PosDrop__DropFolder=str(drop),
           EdgeAgent__PosDrop__StateFolder=str(state))


def count(name):
    p = state / name
    return sum(1 for _ in p.open()) if p.exists() else 0


for run in (1, 2):
    # cwd = the build output, as WORKDIR /app is in the container, so appsettings.json is found.
    agent = subprocess.Popen(["dotnet", "EdgeAgent.dll"], cwd=out, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(8)  # four 2-second ticks: first sighting, then ready
    agent.send_signal(signal.SIGTERM)  # what `docker stop` sends
    log, _ = agent.communicate(timeout=30)
    outcomes = {}
    for line in (state / "pos-ledger.jsonl").open():
        o = json.loads(line)["Outcome"]
        outcomes[o] = outcomes.get(o, 0) + 1
    print(f"run {run}: exit code {agent.returncode}; ledger {outcomes}; "
          f"lines file {count('pos-lines.jsonl'):,}; quarantine file {count('pos-quarantine.jsonl'):,}")
    print("   log:", " | ".join(l.strip() for l in log.splitlines()
                                 if "POS file" in l or "heartbeat" in l or "fail" in l.lower())[:300], "...")
