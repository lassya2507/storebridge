"""Run the agent, Kafka, the cloud service and the dashboard in Docker Compose from scratch and check what they can and cannot do.

Usage (from the repo root):  python3 -I tools/docker_check.py "$PWD"
Needs Docker running and the simulator output (.venv/bin/python -m sim.run --seed 1 --date 2026-11-23).
Deletes the volumes first, so each run starts clean. Takes about four and a half minutes.
Uses the five secrets in .env.example from the environment, or makes them up for this run (never written down).
The dashboard is reached as a browser would, on 127.0.0.1:8080; tools/demo_check.py drives a real one.
The agent's image has no SQLite tools, so its outbox is read by a throwaway container: the pinned
Python image the scheduling API runs on, the agent's volume, the agent's user, no network. The topic
is read the same way, by Kafka's own console consumer in a throwaway container, so no Java tool runs
inside the broker's memory limit. PostgreSQL is read with its own psql, as its admin.
"""
import csv
import json
import os
import re
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

root = Path(sys.argv[1])
day = root / "data/out/feeds/2026-11-23/STORE-001"
FEEDS = {"POS": (day / "pos", "PosLine"), "Cooler": (day / "sensors", "SensorReading")}  # connector: (folder, event type)
# Run inside the reader container. One read transaction, so every count is from the same moment.
READ_OUTBOX = """
import json, os, sqlite3
db, out = "/var/lib/storebridge/outbox.db", {"files": [], "counts": [], "keys": [], "pending": 0, "dead": 0}
if os.path.exists(db):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=10, autocommit=True)
    con.execute("BEGIN")
    if con.execute("PRAGMA user_version").fetchone()[0]:
        out["files"] = con.execute("SELECT connector, outcome FROM files ORDER BY seq").fetchall()
        # A quarantined row stored in parts counts once, by its first part.
        out["counts"] = con.execute("SELECT connector, type, count(*) FROM events WHERE type != 'Quarantined' "
                                    "OR json_extract(payload, '$.Part') = 1 GROUP BY 1, 2").fetchall()
        out["keys"] = [k for (k,) in con.execute("SELECT key FROM events ORDER BY seq")]
        out["pending"], out["dead"] = con.execute("SELECT count(*) FILTER (WHERE sent_at IS NULL AND dead_reason IS NULL), "
                                                  "count(dead_reason) FROM events").fetchone()
print(json.dumps(out))
"""
# Counted on the host without the agent's parser: files, and newline-terminated rows minus headers.
expected = {name: (len(list(folder.glob("*.csv"))),
                   sum(f.read_bytes().count(b"\n") - 1 for f in folder.glob("*.csv")))
            for name, (folder, *_) in FEEDS.items()}
# The scheduling system's shifts, counted from its own data: each should arrive once.
expected_shifts = len(json.loads((root / "data/out/systems/2026-11-23/STORE-001/shifts.json").read_text())["shifts"])
env = dict(os.environ)
for secret in ("SCHEDULING_CLIENT_SECRET", "POSTGRES_PASSWORD", "CLOUD_INGEST_PASSWORD", "CLOUD_READER_PASSWORD", "DASHBOARD_STORE_KEY"):
    env.setdefault(secret, secrets.token_urlsafe(32))
results = []
# One JSON value from PostgreSQL: the events' keys, then the repeats and rejects. The admin is not filtered by RLS.
READ_CLOUD = ("SELECT json_build_object('keys', (SELECT coalesce(json_agg(key), '[]') FROM events WHERE type <> 'AgentStatus'), "
              "'repeats', (SELECT count(*) FROM repeats), 'rejected', (SELECT count(*) FROM rejected))")


def sh(*cmd, check=False):
    r = subprocess.run(cmd, cwd=root, capture_output=True, text=True, env=env)
    if check and r.returncode:
        sys.exit(f"{' '.join(cmd)} failed:\n{r.stdout}{r.stderr}")
    return r


def inside(script, service="edge-agent"):
    return sh("docker", "compose", "exec", "-T", service, "sh", "-c", script)


def check(name, ok, detail=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}{'  (' + detail + ')' if detail else ''}")


def state():
    """Per feed: ledger outcomes, records stored, rows quarantined; the shifts; every key; how many wait, how many are dead."""
    r = sh("docker", "run", "--rm", "--network", "none", "--user", agent_uid,
           "--volumes-from", "storebridge-edge-agent-1", python_image, "python", "-I", "-c", READ_OUTBOX, check=True)
    saved = json.loads(r.stdout)
    counts = {(connector, kind): n for connector, kind, n in saved["counts"]}
    out = {name: ([outcome for connector, outcome in saved["files"] if connector == name],
                  counts.get((name, kind), 0), counts.get((name, "Quarantined"), 0))
           for name, (_, kind) in FEEDS.items()}
    out["Scheduling"] = counts.get(("Scheduling", "Shift"), 0), counts.get(("Scheduling", "Quarantined"), 0)
    out.update(keys=saved["keys"], pending=saved["pending"], dead=saved["dead"])
    return out


def topic():
    """Every event message in the topic, oldest first, as (message key, envelope); the agent's statuses (ADR 018) are not events."""
    r = sh("docker", "run", "--rm", "--network", "storebridge_default", "--entrypoint", "/opt/kafka/bin/kafka-console-consumer.sh",
           kafka_image, "--bootstrap-server", "kafka:19092", "--topic", "store-events", "--from-beginning",
           "--timeout-ms", "15000", "--formatter-property", "print.key=true")
    every = [(key, json.loads(value)) for key, value in (line.split("\t", 1) for line in r.stdout.splitlines() if "\t" in line)]
    return [(key, e) for key, e in every if e.get("Type") != "AgentStatus"]


def sql(query):
    return sh("docker", "compose", "exec", "-T", "postgres", "psql", "-U", "storebridge_admin", "-d", "storebridge",
              "-tAc", query).stdout.strip()


def cloud():
    """What the cloud stored. Empty until the schema exists."""
    out = sql(READ_CLOUD)
    return json.loads(out) if out.startswith("{") else {"keys": [], "repeats": 0, "rejected": 0}


def read_only(service):
    """The container's root filesystem is mounted read-only (a write test proves nothing where the user owns no folder)."""
    return inside("awk '$2 == \"/\" {print $4}' /proc/mounts", service).stdout.startswith("ro")


DASHBOARD = "http://127.0.0.1:8080"
# What serve sends on every answer (src/CloudService/Dashboard/DashboardApp.cs).
CSP = ("default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; "
       "base-uri 'none'; form-action 'self'; frame-ancestors 'none'")


def http(method, path, body=None, cookie=None, headers=None):
    """One request to the dashboard from this machine, as a browser would make it: (status, headers, body)."""
    request = urllib.request.Request(DASHBOARD + path, data=body, method=method,
                                     headers={**(headers or {}), **({"Cookie": cookie} if cookie else {})})
    try:
        with urllib.request.urlopen(request, timeout=10) as r:
            return r.status, r.headers, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read()
    except OSError:
        return None, None, b""


def sign_in():
    """The session cookie for STORE-001, or None."""
    status, headers, _ = http("POST", "/api/session", json.dumps({"store": "STORE-001", "key": env["DASHBOARD_STORE_KEY"]}).encode(),
                              headers={"Content-Type": "application/json"})
    cookie = next((c for c in (headers.get_all("Set-Cookie") or []) if c.startswith("storebridge-session=")), None) if headers else None
    return (cookie.split(";")[0], cookie) if status == 204 and cookie else (None, None)


def ip(service):
    return sh("docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", f"storebridge-{service}-1").stdout.strip()


def wait_for(condition, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return time.time()
        time.sleep(5)
    return None


def all_read():
    s = state()
    return all(len(s[name][0]) >= expected[name][0] for name in FEEDS)


def all_sent():
    s = state()
    return sum(s["Scheduling"]) >= expected_shifts and s["pending"] == 0


sh("docker", "compose", "down", "-v", check=True)
sh("docker", "compose", "build", check=True)
started = time.time()
sh("docker", "compose", "up", "-d", check=True)
# The reader container runs as the agent's user, so the database's shared-memory file stays theirs.
agent_uid = inside("id -u").stdout.strip()
python_image = sh("docker", "inspect", "--format", "{{.Config.Image}}", "storebridge-scheduling-api-1", check=True).stdout.strip()
kafka_image = sh("docker", "inspect", "--format", "{{.Config.Image}}", "storebridge-kafka-1", check=True).stdout.strip()
done = wait_for(all_read, 180)
check("all files read", done is not None,
      f"{sum(f for f, _ in expected.values())} expected, {round(done - started) if done else '-'} s after start")
drained = wait_for(all_sent, 90)

first = state()
startup = next((l for l in sh("docker", "compose", "logs", "edge-agent").stdout.splitlines() if "Outbox outbox.db:" in l), "")
check("outbox commits durably on a local disk (WAL, synchronous FULL, Fixed)",
      "journal wal, synchronous FULL" in startup and "(Fixed)" in startup,
      startup.split("Outbox ", 1)[-1].strip() or "no 'Outbox' line in the log")
for name in FEEDS:
    outcomes, records, quarantined = first[name]
    files, rows = expected[name]
    check(f"{name}: every file processed", outcomes.count("Processed") == files, f"{len(outcomes)} ledger entries")
    check(f"{name}: every row accounted for", records + quarantined == rows,
          f"{records:,} stored + {quarantined} quarantined = {rows:,} rows")
shifts, bad_shifts = first["Scheduling"]
check("Scheduling: every shift stored once, over the API", shifts == expected_shifts and bad_shifts == 0,
      f"{shifts} stored, {bad_shifts} quarantined, {expected_shifts} in the scheduling system")
messages = topic()
keys = [envelope["Key"] for _, envelope in messages]
check("every event reached Kafka once, keyed by its store; none waiting, none dead",
      drained is not None and sorted(keys) == sorted(first["keys"]) and first["dead"] == 0
      and all(key == "STORE-001" and envelope["Version"] == 1 for key, envelope in messages),
      f"{len(messages):,} messages for {len(first['keys']):,} events, {len(keys) - len(set(keys))} repeated, "
      f"{first['pending']} waiting, {first['dead']} dead, sent {round(drained - started) if drained else '-'} s after start")
# Every message read lands in exactly one of the three tables (ADR 013).
stored_at = wait_for(lambda: len(cloud()["keys"]) >= len(set(keys)), 60)
held = cloud()
check("cloud: every message stored once in PostgreSQL (events + repeats + rejected = messages); none rejected",
      sorted(held["keys"]) == sorted(first["keys"]) and len(held["keys"]) + held["repeats"] + held["rejected"] == len(messages)
      and held["rejected"] == 0,
      f"{len(held['keys']):,} events, {held['repeats']} repeats, {held['rejected']} rejected for {len(messages):,} messages, "
      f"{round(stored_at - started) if stored_at else '-'} s after start")
migrated = sh("docker", "inspect", "--format", "{{.State.ExitCode}}", "storebridge-cloud-migrate-1").stdout.strip()
# The schema's version is its newest numbered file (ADR 013), so a new file needs no change here.
schema_version = max(int(f.name[:3]) for f in (root / "src/CloudService/Storage/Schema").glob("[0-9][0-9][0-9]_*.sql"))
# Who each container is logged in as, told apart by its address on the Compose network.
logins = {c: sql("SELECT coalesce(string_agg(DISTINCT usename, ','), '') FROM pg_stat_activity "
                 f"WHERE datname = 'storebridge' AND client_addr = '{ip(c)}'") for c in ("cloud", "dashboard")}
cloud_env = sh("docker", "inspect", "--format", "{{json .Config.Env}}", "storebridge-cloud-1").stdout
dashboard_env = sh("docker", "inspect", "--format", "{{json .Config.Env}}", "storebridge-dashboard-1").stdout
check("cloud: schema set by the one-shot migrate container (exit 0); the service logs in as storebridge_ingest only, "
      "the dashboard as storebridge_reader only; neither has the admin password, the dashboard not the ingest one",
      migrated == "0" and f"Schema at version {schema_version};" in sh("docker", "logs", "storebridge-cloud-migrate-1").stdout
      and logins == {"cloud": "storebridge_ingest", "dashboard": "storebridge_reader"}
      and "ConnectionStrings__Admin" not in cloud_env + dashboard_env
      and env["POSTGRES_PASSWORD"] not in cloud_env + dashboard_env and env["CLOUD_INGEST_PASSWORD"] not in dashboard_env,
      f"migrate exit code {migrated}, schema at version {schema_version}; logged in: cloud {logins['cloud'] or 'nobody'}, dashboard {logins['dashboard'] or 'nobody'}")

# The dashboard, as a browser on this machine reaches it, once the rules have raised the day's alerts.
wait_for(lambda: int(sql("SELECT count(*) FROM alerts") or 0) >= 2, 60)
page_status, page_headers, page = http("GET", "/")
script = re.search(rb'src="(/assets/[^"]+\.js)"', page)
script_status = http("GET", script.group(1).decode())[0] if script else None
cookie, set_cookie = sign_in()
alerts_status, _, alerts_body = http("GET", "/api/stores/STORE-001/alerts", cookie=cookie)
alerts = json.loads(alerts_body) if alerts_status == 200 else []
other = http("GET", "/api/stores/STORE-002/alerts", cookie=cookie)[0]
coolers_status, _, coolers_body = http("GET", "/api/stores/STORE-001/coolers", cookie=cookie)
coolers = json.loads(coolers_body)["coolers"] if coolers_status == 200 else []
buckets = {c["assetId"]: len(c["buckets"]) for c in coolers}
health_status, _, health_body = http("GET", "/api/stores/STORE-001/health", cookie=cookie)
health = json.loads(health_body) if health_status == 200 else {}
feeds = {f["connector"]: (f["records"], {o["outcome"]: o["files"] for o in f["files"]}) for f in health.get("feeds", [])}
foreign = http("POST", "/api/session", b"{}", headers={"Content-Type": "application/json", "Origin": "http://evil.example"})[0]
too_big = http("POST", "/api/session", b"{" + b" " * (100 * 1024) + b"}", headers={"Content-Type": "application/json"})[0]
check("dashboard: the page on 127.0.0.1:8080 under its Content Security Policy; a sign-in opens STORE-001's alerts and coolers, "
      "another store's answer 404, a foreign Origin 403, a 100 KB body 413",
      page_status == 200 and page_headers["Content-Security-Policy"] == CSP and b'<div id="root">' in page and script_status == 200
      and cookie is not None and "httponly" in set_cookie.lower() and "samesite=strict" in set_cookie.lower()
      and alerts_status == 200 and {a["rule"] for a in alerts} >= {"cooler_warm", "missing_export"}
      and other == 404 and foreign == 403 and too_big == 413
      and set(buckets) == {"COOLER-01", "COOLER-02"} and all(n >= 280 for n in buckets.values())
      and feeds.get("POS") == (expected["POS"][1], {"Processed": expected["POS"][0]}) and feeds.get("Cooler", (0,))[0] == expected["Cooler"][1]
      and "Scheduling" in feeds and health.get("quarantinedRows") == 0 and health.get("rejected") == [],
      f"page {page_status}, script {script_status}; alerts {alerts_status}: {len(alerts)} alerts in {len(alerts_body):,} bytes "
      f"({', '.join(sorted(a['rule'] + ' ' + a['assetId'] for a in alerts))}); other store {other}, foreign Origin {foreign}, "
      f"100 KB body {too_big}; coolers {coolers_status}: {buckets} five-minute buckets in {len(coolers_body):,} bytes; health {health_status}: {feeds}, "
      f"{health.get('quarantinedRows')} set aside, in {len(health_body):,} bytes")

# What has happened since each alert, read from the events (ADR 014: an alert never changes), against
# the cooler's own file read here: its first air reading below the limit after the alert. The 19:00
# export never came, so its alert has nothing since.
def utc(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)
warm = next((a for a in alerts if (a["rule"], a["assetId"]) == ("cooler_warm", "COOLER-01")), None)
missing = next((a for a in alerts if a["rule"] == "missing_export"), None)
with (day / "sensors/cooler_STORE-001_COOLER-01.csv").open(newline="") as f:
    cooled = next(((utc(r["timestamp"]), Decimal(r["value"])) for r in csv.DictReader(f)
                   if warm and r["metric"] == "air_temperature_c" and utc(r["timestamp"]) > utc(warm["raisedAt"]) and Decimal(r["value"]) < 5), None)
since = (warm or {}).get("since") or {}
check("dashboard: each alert says what happened since, from the events: the cooler back below 5 °C as its file shows; "
      "the export that never came, nothing",
      cooled is not None and since.get("what") == "cooled" and utc(since.get("at", "1970-01-01T00:00:00Z")) == cooled[0]
      and Decimal(str(since.get("value_c"))) == cooled[1] and missing is not None and missing.get("since") is None,
      f"COOLER-01 alert at {warm and warm['raisedAt']}: since {since or None}; its file: below 5 °C first at "
      f"{f'{cooled[0]:%H:%M} UTC ({cooled[1]} °C)' if cooled else 'never'}; 19:00 export since {missing and missing.get('since')}")


def till_sales(folder, zone="Europe/London"):
    """Each half hour's sales, cancellations and receipts, worked out here from the till files, not by
    the agent's parser: a row is a sale unless a field count, a quantity (zero or not whole), a price
    (negative or not a number) or a time is wrong, as the parser's rules say; the same sale (invoice,
    item, quantity, price, time) read from two files counts once, two in one file twice."""
    sales, keys = {}, set()
    for f in sorted(folder.glob("*.csv")):
        with f.open(newline="", encoding="utf-8") as h:
            rows = csv.reader(h)
            header = next(rows, [])
            col = {name: i for i, name in enumerate(header)}
            seen = Counter()
            for row in rows:
                if len(row) != len(header):
                    continue
                invoice, sku, qty, price, when = (row[col[c]] for c in ("Invoice", "StockCode", "Quantity", "Price", "InvoiceDate"))
                if not (invoice.strip() and sku.strip() and re.fullmatch(r"[+-]?\d+", qty) and re.fullmatch(r"[+-]?(\d+\.?\d*|\.\d+)", price)):
                    continue
                qty, price = int(qty), Decimal(price)
                try:
                    at = datetime.strptime(when, "%Y-%m-%d %H:%M:%S").replace(tzinfo=ZoneInfo(zone)).astimezone(timezone.utc)
                except ValueError:
                    continue
                if qty == 0 or price < 0:
                    continue
                identity = (invoice, sku, qty, price.normalize(), at)
                seen[identity] += 1
                if (identity, seen[identity]) in keys:
                    continue
                keys.add((identity, seen[identity]))
                half = at.replace(minute=at.minute // 30 * 30, second=0)
                b = sales.setdefault(half, [Decimal(0), Decimal(0), set()])
                if invoice.startswith("C"):
                    b[1] -= qty * price
                else:
                    b[0] += qty * price
                    b[2].add(invoice)
    return {half: (s, c, len(r)) for half, (s, c, r) in sales.items()}


# Sales per half hour (item 6d): the dashboard's answer against the till files, to the penny. The day's
# files are one trading day, so every sale in them is on the panel.
truth = till_sales(day / "pos")
sales_status, _, sales_body = http("GET", "/api/stores/STORE-001/sales", cookie=cookie)
sales = json.loads(sales_body, parse_float=Decimal) if sales_status == 200 else {}
answered = {datetime.fromisoformat(b["at"]): (Decimal(b["sales"]), Decimal(b["cancelled"]), b["receipts"]) for b in sales.get("buckets", [])}
halves = sorted(truth)
gaps = [f"{(a + timedelta(minutes=30)):%H:%M}–{b:%H:%M}" for a, b in zip(halves, halves[1:]) if b - a > timedelta(minutes=30)]
check("dashboard: sales per half hour match the till files to the penny, worked out here with the agent's rules",
      sales_status == 200 and sales.get("currency") == "GBP" and sales.get("bucketMinutes") == 30 and answered == truth
      and sales.get("day") == "2026-11-23" and (sales.get("opens"), sales.get("closes")) == ("2026-11-23T07:00:00+00:00", "2026-11-23T22:00:00+00:00"),
      f"{sales.get('day')}, open {sales.get('opens', '')[11:16]}–{sales.get('closes', '')[11:16]} UTC: {len(answered)} half hours in {len(sales_body):,} bytes; {sum(v[0] for v in truth.values()):,} sold on "
      f"{sum(v[2] for v in truth.values()):,} receipts, {sum(v[1] for v in truth.values()):,} cancelled; "
      f"no sales in {', '.join(gaps) or 'no half hour'} UTC (the export that never came)"
      if answered == truth else f"sales {sales_status}: {len(answered)} half hours answered, {len(truth)} in the files; "
      f"differ at {sorted(h.strftime('%H:%M') for h in set(answered) ^ set(truth) | {h for h in truth if answered.get(h) != truth[h]})[:5]}")
# Once the edge marks an event sent, Kafka holds the only copy until the cloud stores it (ADR 013).
described = sh("docker", "run", "--rm", "--network", "storebridge_default", "--entrypoint", "/opt/kafka/bin/kafka-configs.sh",
               kafka_image, "--bootstrap-server", "kafka:19092", "--entity-type", "topics", "--entity-name", "store-events",
               "--describe", "--all").stdout
retention = dict(re.findall(r"(retention\.(?:ms|bytes))=(-?\d+)", described))
check("Kafka keeps the topic's messages 7 days, with no size limit: the cloud's time to catch up",
      retention.get("retention.ms") == str(7 * 24 * 3600 * 1000) and retention.get("retention.bytes") == "-1",
      ", ".join(f"{k}={v}" for k, v in retention.items()) or "no retention settings read")
pg_uid, cloud_uid = inside("id -u", "postgres").stdout.strip(), inside("id -u", "cloud").stdout.strip()
pg_limit = inside("cat /sys/fs/cgroup/memory.max", "postgres").stdout.strip()
check("PostgreSQL and the cloud service: non-root, read-only image, no capabilities; PostgreSQL's memory capped at 512 MiB",
      pg_uid not in ("", "0") and cloud_uid not in ("", "0") and read_only("postgres") and read_only("cloud")
      and all("0000000000000000" in inside("grep CapEff /proc/1/status", s).stdout for s in ("postgres", "cloud"))
      and pg_limit == str(512 * 1024 * 1024),
      f"uids {pg_uid} and {cloud_uid}, PostgreSQL memory.max {pg_limit}")
check("runs as non-root", inside("id -u").stdout.strip() != "0", "uid " + inside("id -u").stdout.strip())
check("no capabilities", "0000000000000000" in inside("grep CapEff /proc/1/status").stdout)
# `test -w` asks "could I write here?" without writing, so a failure leaves nothing behind.
check("feeds are read-only", inside("test -w /feeds").returncode != 0)
# The app user's home, not /app: /app belongs to root, so the non-root agent cannot write there
# even on a writable filesystem, and that check passed with read_only switched off.
check("image filesystem is read-only", inside("test -w /home/app").returncode != 0)
check("state folder is writable", inside("touch /var/lib/storebridge/.probe && rm /var/lib/storebridge/.probe").returncode == 0)
# /opt/kafka belongs to Kafka's own user, so only the read-only filesystem stops it writing there. A
# real write is tried: Alpine's `test -w` looks only at the permission bits, and said "writable".
kafka_uid, kafka_limit = inside("id -u", "kafka").stdout.strip(), inside("cat /sys/fs/cgroup/memory.max", "kafka").stdout.strip()
KAFKA_WRITE = "touch /opt/kafka/.probe 2>/dev/null && rm /opt/kafka/.probe && echo writable"
check("Kafka: non-root, read-only image, no capabilities, memory capped at 768 MiB",
      kafka_uid not in ("", "0") and "writable" not in inside(KAFKA_WRITE, "kafka").stdout
      and "0000000000000000" in inside("grep CapEff /proc/1/status", "kafka").stdout and kafka_limit == str(768 * 1024 * 1024),
      f"uid {kafka_uid}, memory.max {kafka_limit}")
leak = inside("ls /truth 2>&1; find / -name 'incidents*' -not -path '/proc/*' 2>/dev/null").stdout
check("answer key not reachable", "incidents" not in leak and "No such file" in leak)
# Every published port of each container. Not `docker compose port`: for a port the image declares and
# compose does not publish (PostgreSQL's 5432) it prints ":0", and it only asks about the port named.
published = {s: sh("docker", "port", f"storebridge-{s}-1").stdout.strip()
             for s in ("edge-agent", "scheduling-api", "kafka", "postgres", "cloud", "dashboard")}
check("no ports published but the dashboard's, on this machine only",
      not any(p for s, p in published.items() if s != "dashboard") and published["dashboard"] == "8080/tcp -> 127.0.0.1:8080",
      "; ".join(f"{s}: {p}" for s, p in published.items() if p))
dash_uid, dash_limit = inside("id -u", "dashboard").stdout.strip(), inside("cat /sys/fs/cgroup/memory.max", "dashboard").stdout.strip()
listener = sql("SELECT state || ' ' || (xact_start IS NULL)::text FROM pg_stat_activity WHERE application_name = 'storebridge-dashboard-listener'")
check("dashboard: non-root, read-only image, no capabilities, memory capped at 256 MiB; its listener idle, never in a transaction",
      dash_uid not in ("", "0") and read_only("dashboard") and "0000000000000000" in inside("grep CapEff /proc/1/status", "dashboard").stdout
      and dash_limit == str(256 * 1024 * 1024) and listener == "idle true",
      f"uid {dash_uid}, memory.max {dash_limit}, listener {listener or 'not connected'}")
memory = {c: sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", f"storebridge-{c}-1").stdout.strip()
          for c in ("edge-agent", "kafka", "postgres", "cloud", "dashboard")}
# Each container's own highest use since it started (cgroup v2), and their sum: an upper bound for the
# stack, as the peaks need not coincide. The whole day at once is the heaviest load the stack sees.
peak = {c: int(inside("cat /sys/fs/cgroup/memory.peak", c).stdout.strip() or 0) // 2**20
        for c in ("edge-agent", "scheduling-api", "kafka", "postgres", "cloud", "dashboard")}
print(f"      machine type {inside('uname -m').stdout.strip()}; memory after the day: agent {memory['edge-agent']} (peak {peak['edge-agent']} MiB), "
      f"Kafka {memory['kafka']} (peak {peak['kafka']} MiB), PostgreSQL {memory['postgres']} (peak {peak['postgres']} MiB), "
      f"cloud {memory['cloud']} (peak {peak['cloud']} MiB), dashboard {memory['dashboard']} (peak {peak['dashboard']} MiB), "
      f"scheduling API peak {peak['scheduling-api']} MiB; the peaks add up to {sum(peak.values())} MiB")

sh("docker", "compose", "stop", check=True)
codes = {c: sh("docker", "inspect", "--format", "{{.State.ExitCode}}", f"storebridge-{c}-1").stdout.strip()
         for c in ("edge-agent", "cloud", "postgres", "dashboard")}
check("docker stop exits cleanly (agent, cloud service, PostgreSQL, dashboard)", set(codes.values()) == {"0"},
      ", ".join(f"{c} {code}" for c, code in codes.items()))

sh("docker", "compose", "start", check=True)
time.sleep(75)  # two 30 s ticks: a restarted agent would have re-read and re-sent everything by now
again_status = http("GET", "/api/session", cookie=cookie)[0]
check("dashboard: a session from before the restart still opens (its cookie keys on their volume)", again_status == 200,
      f"GET /api/session {again_status}")
# The agent's word on what waits at the store (ADR 018), every 60 s as shipped, through Kafka to the dashboard.
agent_status, _, agent_body = http("GET", "/api/stores/STORE-001/health", cookie=cookie)
agent = (json.loads(agent_body).get("agent") if agent_status == 200 else None) or {}
heard = (datetime.fromisoformat(json.loads(agent_body)["now"]) - datetime.fromisoformat(agent["lastHeardAt"])).total_seconds() if agent else None
check("dashboard: the agent's status reaches it every 60 s, never as an event; it says nothing waits, and keeps the dashboard's time zone",
      agent.get("pending") == 0 and agent.get("dead") == 0 and agent.get("everySeconds") == 60 and heard is not None and heard < 120
      and sql("SELECT count(*) FROM events WHERE type = 'AgentStatus' AND occurred_at IS NOT NULL") == "0"
      and agent.get("timeZone") == "Europe/London" and agent.get("sameTimeZone") is True,
      f"{agent.get('pending')} waiting, {agent.get('dead')} given up, last heard {heard:.0f} s before the dashboard's now; "
      f"the agent's time zone {agent.get('timeZone')}, the same as the dashboard's: {agent.get('sameTimeZone')}"
      if heard is not None else f"health {agent_status}: no word from the agent")
again, held_again = len(topic()), cloud()
check("restart reads, sends and stores nothing again", state() == first and again == len(messages)
      and sorted(held_again["keys"]) == sorted(held["keys"]) and held_again["repeats"] == held["repeats"],
      ", ".join(f"{n} {len(first[n][0])} files" for n in FEEDS)
      + f", {shifts} shifts, {again:,} messages, {len(held_again['keys']):,} events in PostgreSQL")
errors = [l for s in ("edge-agent", "cloud-migrate", "cloud", "dashboard") for l in sh("docker", "compose", "logs", s).stdout.splitlines()
          if "fail" in l.lower() or "error" in l.lower()]
check("no errors in the logs (agent, migrate, cloud service, dashboard)", not errors, f"{len(errors)} lines" + (f": {errors[0][:160]}" if errors else ""))

sh("docker", "compose", "stop")

# A state folder in memory must stop the agent at startup, and its container with it: /tmp is a
# tmpfs in compose.yaml. Without an init as PID 1 the crash never ended (the agent spun at 100% CPU).
probe = "storebridge-state-on-tmpfs"
sh("docker", "rm", "-f", "-v", probe)
sh("docker", "compose", "run", "-d", "--no-deps", "--name", probe, "-e", "EdgeAgent__StateFolder=/tmp", "edge-agent", check=True)
probe_started = time.time()
while time.time() - probe_started < 30 and sh("docker", "inspect", "--format", "{{.State.Running}}", probe).stdout.strip() == "true":
    time.sleep(0.5)
probe_took = time.time() - probe_started
running, code = sh("docker", "inspect", "--format", "{{.State.Running}} {{.State.ExitCode}}", probe).stdout.split()
said = sh("docker", "logs", probe)
sh("docker", "rm", "-f", "-v", probe)
check("refuses a state folder in memory (tmpfs), and its container stops",
      running == "false" and code != "0" and "is on tmpfs (Ram)" in said.stdout + said.stderr,
      f"exit code {code} after {probe_took:.1f} s" if running == "false" else "still running after 30 s")

print(f"\n{sum(results)}/{len(results)} checks passed. The containers are stopped; their volumes are kept.")
sys.exit(0 if all(results) else 1)
