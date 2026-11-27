"""Run the agent in Docker Compose from scratch and check what it can and cannot do.

Usage (from the repo root):  python3 -I tools/docker_check.py "$PWD"
Needs Docker running and the simulator output (.venv/bin/python -m sim.run --seed 1 --date 2026-11-23).
Deletes the agent-state volume first, so each run starts clean. Takes about three minutes.
Uses SCHEDULING_CLIENT_SECRET from the environment, or makes one up for this run (never written down).
"""
import json
import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

root = Path(sys.argv[1])
day = root / "data/out/feeds/2026-11-23/STORE-001"
# feed name -> (folder, ledger, records file, quarantine file) inside the state volume
FEEDS = {
    "POS": (day / "pos", "pos-ledger.jsonl", "pos-lines.jsonl", "pos-quarantine.jsonl"),
    "Cooler": (day / "sensors", "cooler-ledger.jsonl", "cooler-readings.jsonl", "cooler-quarantine.jsonl"),
}
# Counted on the host without the agent's parser: files, and newline-terminated rows minus headers.
expected = {name: (len(list(folder.glob("*.csv"))),
                   sum(f.read_bytes().count(b"\n") - 1 for f in folder.glob("*.csv")))
            for name, (folder, *_) in FEEDS.items()}
# The scheduling system's shifts, counted from its own data: each should arrive once.
expected_shifts = len(json.loads((root / "data/out/systems/2026-11-23/STORE-001/shifts.json").read_text())["shifts"])
env = dict(os.environ)
env.setdefault("SCHEDULING_CLIENT_SECRET", secrets.token_urlsafe(32))
results = []


def sh(*cmd, check=False):
    r = subprocess.run(cmd, cwd=root, capture_output=True, text=True, env=env)
    if check and r.returncode:
        sys.exit(f"{' '.join(cmd)} failed:\n{r.stdout}{r.stderr}")
    return r


def inside(script):
    return sh("docker", "compose", "exec", "-T", "edge-agent", "sh", "-c", script)


def check(name, ok, detail=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}{'  (' + detail + ')' if detail else ''}")


def lines_in(file):
    return int(inside(f"wc -l < /var/lib/storebridge/{file} 2>/dev/null || echo 0").stdout.strip() or 0)


def state():
    """Per feed: ledger outcomes, records stored, rows quarantined."""
    out = {}
    for name, (_, ledger, records, quarantine) in FEEDS.items():
        entries = inside(f"cat /var/lib/storebridge/{ledger} 2>/dev/null").stdout.splitlines()
        out[name] = ([json.loads(l)["Outcome"] for l in entries], lines_in(records), lines_in(quarantine))
    out["Scheduling"] = lines_in("schedule-shifts.jsonl"), lines_in("schedule-quarantine.jsonl")
    return out


def wait_until_all_read(timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        s = state()
        if all(len(s[name][0]) >= expected[name][0] for name in FEEDS) and sum(s["Scheduling"]) >= expected_shifts:
            return time.time()
        time.sleep(5)
    return None


sh("docker", "compose", "down", "-v", check=True)
sh("docker", "compose", "build", check=True)
started = time.time()
sh("docker", "compose", "up", "-d", check=True)
done = wait_until_all_read()
check("all files read", done is not None,
      f"{sum(f for f, _ in expected.values())} expected, {round(done - started) if done else '-'} s after start")

first = state()
for name in FEEDS:
    outcomes, records, quarantined = first[name]
    files, rows = expected[name]
    check(f"{name}: every file processed", outcomes.count("Processed") == files, f"{len(outcomes)} ledger entries")
    check(f"{name}: every row accounted for", records + quarantined == rows,
          f"{records:,} stored + {quarantined} quarantined = {rows:,} rows")
shifts, bad_shifts = first["Scheduling"]
check("Scheduling: every shift stored once, over the API", shifts == expected_shifts and bad_shifts == 0,
      f"{shifts} stored, {bad_shifts} quarantined, {expected_shifts} in the scheduling system")
check("runs as non-root", inside("id -u").stdout.strip() != "0", "uid " + inside("id -u").stdout.strip())
check("no capabilities", "0000000000000000" in inside("grep CapEff /proc/1/status").stdout)
# `test -w` asks "could I write here?" without writing, so a failure leaves nothing behind.
check("feeds are read-only", inside("test -w /feeds").returncode != 0)
# The app user's home, not /app: /app belongs to root, so the non-root agent cannot write there
# even on a writable filesystem, and that check passed with read_only switched off.
check("image filesystem is read-only", inside("test -w /home/app").returncode != 0)
check("state folder is writable", inside("touch /var/lib/storebridge/.probe && rm /var/lib/storebridge/.probe").returncode == 0)
leak = inside("ls /truth 2>&1; find / -name 'incidents*' -not -path '/proc/*' 2>/dev/null").stdout
check("answer key not reachable", "incidents" not in leak and "No such file" in leak)
check("no ports published", all(sh("docker", "compose", "port", service, port).stdout.strip() == ""
                                for service, port in (("edge-agent", "80"), ("scheduling-api", "8081"))))
mem = sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", "storebridge-edge-agent-1").stdout.strip()
print(f"      machine type {inside('uname -m').stdout.strip()}; memory after reading the day: {mem}")

sh("docker", "compose", "stop", check=True)
code = sh("docker", "inspect", "--format", "{{.State.ExitCode}}", "storebridge-edge-agent-1").stdout.strip()
check("docker stop exits cleanly", code == "0", f"exit code {code}")

sh("docker", "compose", "start", check=True)
time.sleep(75)  # two 30 s ticks: a restarted agent would have re-read everything by now
check("restart reads nothing again", state() == first,
      ", ".join(f"{n} {len(first[n][0])} files" for n in FEEDS) + f", {shifts} shifts")
errors = [l for l in sh("docker", "compose", "logs", "edge-agent").stdout.splitlines() if "fail" in l.lower() or "error" in l.lower()]
check("no errors in the log", not errors, f"{len(errors)} lines")

sh("docker", "compose", "stop")
print(f"\n{sum(results)}/{len(results)} checks passed. The agent is stopped; its volume is kept.")
sys.exit(0 if all(results) else 1)
