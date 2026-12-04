"""The demo in a real browser: the replayed day through the whole system, watched in Google Chrome.

Usage (from the repo root):  python3 -I tools/demo_check.py "$PWD"
Needs Docker, the simulator output, Google Chrome, and the page's packages (npm ci in src/dashboard-web).
Starts compose.yaml with compose.demo.yaml from empty volumes, the day replayed at 300x with a 5 s
tick (REPLAY_SPEED, REPLAY_TICK), so the warm cooler comes about a minute and a quarter in. Playwright
(src/dashboard-web/e2e) signs in as STORE-001 and waits for the day's alerts. Checks: the page runs
under its Content Security Policy with nothing refused; the rings come over the hub's WebSocket and
nothing over HTTP polling; each alert appears while the page is open, pops up in the corner and is
counted in the tab's title, and the cooler's says, live,
that it is back below its limit (the export that never came, nothing since); another store's alerts are
refused from the signed-in browser; the cooler chart, the sales (the missing export a half hour with
none) and the data health are drawn; Kafka stopped for real, the panel says the agent has gone quiet.
Measures the time from the replayer writing the reading that raised the warm-cooler alert (Docker's timestamp on its log line) to the alert on screen (the
browser's clock; both clocks are this machine's). Uses the five secrets from the environment, or
makes them up for this run (never written down). Leaves the containers stopped.
"""
import json
import os
import re
import secrets
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

root = Path(sys.argv[1])
env = dict(os.environ)
for secret in ("SCHEDULING_CLIENT_SECRET", "POSTGRES_PASSWORD", "CLOUD_INGEST_PASSWORD", "CLOUD_READER_PASSWORD", "DASHBOARD_STORE_KEY"):
    env.setdefault(secret, secrets.token_urlsafe(32))
env.setdefault("REPLAY_SPEED", "300")
env.setdefault("REPLAY_TICK", "5")
COMPOSE = ["docker", "compose", "-f", "compose.yaml", "-f", "compose.demo.yaml"]
URL = "http://127.0.0.1:8080"
results = []


def sh(*cmd, check=False, cwd=root, timeout=900):
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, env=env, timeout=timeout)
    if check and r.returncode:
        sys.exit(f"{' '.join(cmd)} failed:\n{r.stdout[-2000:]}{r.stderr[-2000:]}")
    return r


def check(name, ok, detail=""):
    results.append(bool(ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}{'  (' + detail + ')' if detail else ''}")


def ready():
    try:
        with urllib.request.urlopen(URL + "/", timeout=2) as r:
            return r.status == 200
    except OSError:
        return False


def sql(query):
    return sh(*COMPOSE, "exec", "-T", "postgres", "psql", "-U", "storebridge_admin", "-d", "storebridge", "-tAc", query).stdout.strip()


def ticks():
    """The replayer's lines with Docker's time for each: (when, store clock, readings written up to)."""
    out = []
    for line in sh(*COMPOSE, "logs", "--timestamps", "--no-log-prefix", "replayer").stdout.splitlines():
        m = re.match(r"(\S+) (\d\d:\d\d) .*\(to (\d\d:\d\d)\)", line)
        if m:
            stamp = datetime.fromisoformat(m.group(1)[:26].rstrip("Z") + "+00:00")  # nanoseconds cut to microseconds
            out.append((stamp.timestamp(), m.group(2), m.group(3)))
    return out


sh(*COMPOSE, "down", "-v", check=True)
sh(*COMPOSE, "build", check=True)
sh(*COMPOSE, "up", "-d", check=True)
started = time.time()
deadline = time.time() + 120
while not ready() and time.time() < deadline:
    time.sleep(1)
check("demo: up from empty volumes, the dashboard answering on 127.0.0.1:8080", ready(), f"{time.time() - started:.0f} s after up")

web = root / "src/dashboard-web"
env["DEMO_STOP_KAFKA"] = "1"  # the spec's last step: Kafka stopped for real, the panel must notice
run = sh("npx", "playwright", "test", cwd=web, timeout=900)
line = next((l for l in run.stdout.splitlines() if l.startswith("DEMO_RESULT ")), None)
result = json.loads(line.split(" ", 1)[1]) if line else {}
seen = result.get("seen", {})
check("demo: in Chrome, signed in as STORE-001, the day's alerts appeared while the page was open, each marked new",
      run.returncode == 0 and set(seen) == {"cooler_warm", "missing_export"},
      ", ".join(f"{rule} {(t - result['opened']) / 1000:.1f} s after the page went live" for rule, t in seen.items())
      if seen else (run.stdout + run.stderr)[-1500:])
popped = result.get("poppedUp") or []
check("demo: each alert popped up in the corner as it arrived, and the tab's title counted the new ones",
      popped == ["cooler_warm", "missing_export"] and result.get("news") == 2 and result.get("title") == "(2) STORE-001 · StoreBridge",
      f"popped up: {', '.join(popped) or 'none'}; {result.get('news')} marked new; title {result.get('title')!r}")
since = result.get("since") or {}
check("demo: what has happened since an alert, read live from the events: COOLER-01 back below 5 °C before the next alert existed; the export that never came, nothing",
      (since.get("text") or "").startswith("Since then: Back below 5 °C at") and since.get("exportShown") is False and result.get("exportSince") == 0,
      f"{since.get('text')!r} {(since['at'] - result['opened']) / 1000:.1f} s after the page went live, the export's alert "
      f"{'already shown' if since.get('exportShown') else 'not yet shown'}; {result.get('exportSince')} 'since' lines on the export's alert"
      if since.get("at") else "never shown")
check("demo: nothing refused under the Content Security Policy (the page's own violation events and Chrome's console)",
      result.get("csp") == [] and result.get("refused") == [],
      f"{len(result.get('csp', []))} violation events, {len(result.get('refused', []))} console messages" if result else "no result")
hubs = [s for s in result.get("sockets", []) if s["url"].split("?")[0].endswith("/hub")]
check("demo: the rings came over the hub's one WebSocket, none by HTTP polling",
      len(hubs) == 1 and hubs[0]["rings"] >= 2 and not hubs[0]["closed"] and result.get("polled") == [],
      f"{len(hubs)} hub socket(s), {hubs[0]['rings'] if hubs else 0} rings; {len(result.get('polled', []))} polling requests")
check("demo: another store's alerts refused to the signed-in browser", result.get("other") == 404, f"GET STORE-002's alerts: {result.get('other')}")
check("demo: the cooler chart drawn in Chrome, its sentence showing COOLER-01's warm spell",
      "at or above 5 °C in" in (result.get("coolerText") or "") and result.get("linePoints", 0) > 100,
      f"{result.get('coolerText')!r}; {result.get('linePoints')} points drawn; coolers answer {result.get('coolersBytes')} bytes")
health_text = result.get("healthText") or ""
check("demo: the data-health panel says what each feed delivered, and that nothing was set aside",
      "Till exports:" in health_text and "Cooler sensors:" in health_text and "Nothing set aside, refused or given up." in health_text,
      health_text[:400] or "no panel text")
check("demo: the sales drawn in Chrome as the exports arrived, the export that never came a half hour with none",
      "No sales arrived for 18:30–19:00 UTC" in (result.get("salesText") or "") and result.get("salesBars", 0) >= 20,
      f"{result.get('salesText')!r}; {result.get('salesBars')} bars drawn; sales answer {result.get('salesBytes')} bytes")

quiet = next((json.loads(l.split(" ", 1)[1]) for l in run.stdout.splitlines() if l.startswith("DEMO_QUIET ")), None)
check("demo: Kafka stopped for real, the agent's word stopped reaching the cloud, and the page said so",
      quiet is not None and quiet.startswith("Not heard from the store's agent since") and "it reports every 5 s" in quiet,
      quiet or "the page never said it")

# Evidence written to alert on screen, for the warm cooler: the first tick that wrote readings up to
# the reading that raised it, against when the browser first showed it.
raised = sql("SELECT to_char(raised_at AT TIME ZONE 'UTC', 'HH24:MI') FROM alerts WHERE rule = 'cooler_warm' AND asset_id = 'COOLER-01'")
written = next((when for when, _, upto in ticks() if raised and upto >= raised), None)
latency = seen["cooler_warm"] / 1000 - written if written and "cooler_warm" in seen else None
peak = sh(*COMPOSE, "exec", "-T", "dashboard", "cat", "/sys/fs/cgroup/memory.peak").stdout.strip()
now = sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", "storebridge-dashboard-1").stdout.strip()
print(f"      warm cooler (raised at store {raised or '?'}): written by the replayer to on screen in "
      f"{f'{latency:.1f} s' if latency is not None else '?'}; alerts answer {result.get('alertsBytes', '?')} bytes; "
      f"dashboard memory {now} (peak {int(peak) // 2**20 if peak.isdigit() else '?'} MiB) with Chrome connected; "
      f"replay {env['REPLAY_SPEED']}x, tick {env['REPLAY_TICK']} s")

sh(*COMPOSE, "stop")
print(f"\n{sum(results)}/{len(results)} checks passed. The containers are stopped.")
sys.exit(0 if results and all(results) else 1)
