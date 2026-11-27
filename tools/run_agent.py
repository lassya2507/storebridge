"""Run the real edge agent against the simulator's store-day, twice, and stop it like `docker stop`.

Usage (from the repo root):  python3 -I tools/run_agent.py "$PWD"
Needs the simulator output: .venv/bin/python -m sim.run --seed 1 --date 2026-11-23 --stores 1
Deletes and rebuilds data/agent-state/ (git-ignored) each time.

The scheduling API runs too, over real HTTP, with faults on: every 4th call answers 503, more than
2 calls a second answer 429, and tokens last 60 s. Between the runs one shift is cancelled; halfway
through run 2 the API restarts, forgetting every token it issued.
"""
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

root = Path(sys.argv[1])
out = root / "src/EdgeAgent/bin/Debug/net10.0"
state = root / "data/agent-state"
day = root / "data/out/feeds/2026-11-23/STORE-001"
# A temporary copy of the scheduling system's data, so editing a shift never touches the simulator output.
api_data = Path(tempfile.mkdtemp(prefix="storebridge-api-")) / "systems"

subprocess.run(["dotnet", "build", str(root / "src/EdgeAgent"), "-v", "q", "-nologo"], check=True, capture_output=True)
shutil.rmtree(state, ignore_errors=True)  # start from a clean state folder
shutil.copytree(root / "data/out/systems/2026-11-23", api_data)
shifts_file = api_data / "STORE-001/shifts.json"

with socket.socket() as s:  # a free port for the API
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
secret = secrets.token_urlsafe(32)  # made up per run; never written to disk
api_env = dict(os.environ, SCHEDULING_CLIENT_ID="edge-agent", SCHEDULING_CLIENT_SECRET=secret)
served = Counter()


def start_api():
    return subprocess.Popen(
        [str(root / ".venv/bin/python"), "-m", "sim.scheduling_api", "--data", str(api_data), "--port", str(port),
         "--fail-every", "4", "--rate-limit", "2", "--token-ttl", "60", "--page-size", "5"],
        cwd=root, env=api_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def stop_api(api):
    api.send_signal(signal.SIGTERM)
    _, log = api.communicate(timeout=10)
    served.update(line.rsplit(" ", 1)[-1] for line in log.splitlines() if line.count(" ") >= 2)


env = dict(os.environ,
           EdgeAgent__HeartbeatSeconds="2",
           EdgeAgent__StateFolder=str(state),
           EdgeAgent__PosDrop__DropFolder=str(day / "pos"),
           EdgeAgent__PosDrop__SettleSeconds="1",
           EdgeAgent__PosDrop__UnterminatedAfterSeconds="10",
           EdgeAgent__CoolerDrop__DropFolder=str(day / "sensors"),
           EdgeAgent__CoolerDrop__SettleSeconds="1",
           EdgeAgent__CoolerDrop__UnterminatedAfterSeconds="10",
           EdgeAgent__Scheduling__Enabled="true",
           EdgeAgent__Scheduling__BaseUrl=f"http://127.0.0.1:{port}/",
           EdgeAgent__Scheduling__AllowInsecureHttp="true",
           EdgeAgent__Scheduling__ClientId="edge-agent",
           EdgeAgent__Scheduling__ClientSecret=secret,
           EdgeAgent__Scheduling__PollEverySeconds="2",
           EdgeAgent__Scheduling__PageSize="5")


def count(name):
    p = state / name
    return sum(1 for _ in p.open()) if p.exists() else 0


def outcomes(ledger):
    tally = {}
    for line in (state / ledger).open():
        o = json.loads(line)["Outcome"]
        tally[o] = tally.get(o, 0) + 1
    return tally


api = start_api()
time.sleep(1)
for run in (1, 2):
    if run == 2:
        # A call-out after the first run: one more shift cancelled, stamped later than anything so far.
        doc = json.loads(shifts_file.read_text())
        target = next(s for s in doc["shifts"] if s["status"] == "scheduled")
        target.update(status="cancelled", updated_at="2026-11-23T15:30:00Z")
        shifts_file.write_text(json.dumps(doc))
    # cwd = the build output, as WORKDIR /app is in the container, so appsettings.json is found.
    agent = subprocess.Popen(["dotnet", "EdgeAgent.dll"], cwd=out, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if run == 2:
        time.sleep(4)
        stop_api(api)  # the vendor restarts its API: every token it issued is gone
        api = start_api()
        time.sleep(6)
    else:
        time.sleep(10)
    agent.send_signal(signal.SIGTERM)  # what `docker stop` sends
    log, _ = agent.communicate(timeout=30)
    print(f"run {run}: exit code {agent.returncode}")
    print(f"   POS:        ledger {outcomes('pos-ledger.jsonl')}; lines {count('pos-lines.jsonl'):,}; "
          f"quarantine {count('pos-quarantine.jsonl'):,}")
    print(f"   Cooler:     ledger {outcomes('cooler-ledger.jsonl')}; readings {count('cooler-readings.jsonl'):,}; "
          f"quarantine {count('cooler-quarantine.jsonl'):,}")
    sync = json.loads((state / "scheduling-sync.json").read_text()) if (state / "scheduling-sync.json").exists() else {}
    print(f"   Scheduling: shift versions {count('schedule-shifts.jsonl')}; quarantine {count('schedule-quarantine.jsonl')}; "
          f"watermark {sync.get('Watermark')}")
    (state / f"agent-run{run}.log").write_text(log)  # git-ignored, for a closer look
    errors = [l for l in log.splitlines() if "fail" in l.lower() or "error" in l.lower()]
    print(f"   log: {len(errors)} error lines, {sum('poll failed' in l for l in log.splitlines())} failed polls "
          f"(data/agent-state/agent-run{run}.log); started with: "
          + next((l.strip() for l in log.splitlines() if "Connectors:" in l), "?"))
stop_api(api)
shifts = json.loads(shifts_file.read_text())["shifts"]
shutil.rmtree(api_data.parent, ignore_errors=True)
print(f"API answers over both runs: {dict(sorted(served.items()))}; the API holds {len(shifts)} shifts")
