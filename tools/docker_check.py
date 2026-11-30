"""Run the agent, Kafka and the cloud service in Docker Compose from scratch and check what they can and cannot do.

Usage (from the repo root):  python3 -I tools/docker_check.py "$PWD"
Needs Docker running and the simulator output (.venv/bin/python -m sim.run --seed 1 --date 2026-11-23).
Deletes the volumes first, so each run starts clean. Takes about four minutes.
Uses the four secrets in .env.example from the environment, or makes them up for this run (never written down).
The agent's image has no SQLite tools, so its outbox is read by a throwaway container: the pinned
Python image the scheduling API runs on, the agent's volume, the agent's user, no network. The topic
is read the same way, by Kafka's own console consumer in a throwaway container, so no Java tool runs
inside the broker's memory limit. PostgreSQL is read with its own psql, as its admin.
"""
import json
import os
import re
import secrets
import subprocess
import sys
import time
from pathlib import Path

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
for secret in ("SCHEDULING_CLIENT_SECRET", "POSTGRES_PASSWORD", "CLOUD_INGEST_PASSWORD", "CLOUD_READER_PASSWORD"):
    env.setdefault(secret, secrets.token_urlsafe(32))
results = []
# One JSON value from PostgreSQL: the events' keys, then the repeats and rejects. The admin is not filtered by RLS.
READ_CLOUD = ("SELECT json_build_object('keys', (SELECT coalesce(json_agg(key), '[]') FROM events), "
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
    """Every message in the topic, oldest first, as (message key, envelope)."""
    r = sh("docker", "run", "--rm", "--network", "storebridge_default", "--entrypoint", "/opt/kafka/bin/kafka-console-consumer.sh",
           kafka_image, "--bootstrap-server", "kafka:19092", "--topic", "store-events", "--from-beginning",
           "--timeout-ms", "15000", "--formatter-property", "print.key=true")
    return [(key, json.loads(value)) for key, value in (line.split("\t", 1) for line in r.stdout.splitlines() if "\t" in line)]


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
sessions = sql("SELECT string_agg(DISTINCT usename, ',') FROM pg_stat_activity WHERE datname = 'storebridge' AND pid <> pg_backend_pid()")
cloud_env = sh("docker", "inspect", "--format", "{{json .Config.Env}}", "storebridge-cloud-1").stdout
check("cloud: schema set by the one-shot migrate container (exit 0); the service logs in as storebridge_ingest only, "
      "and has no admin password",
      migrated == "0" and "Schema at version 2" in sh("docker", "logs", "storebridge-cloud-migrate-1").stdout
      and sessions == "storebridge_ingest" and "ConnectionStrings__Admin" not in cloud_env and env["POSTGRES_PASSWORD"] not in cloud_env,
      f"migrate exit code {migrated}; logged in: {sessions or 'nobody'}")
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
             for s in ("edge-agent", "scheduling-api", "kafka", "postgres", "cloud")}
check("no ports published", not any(published.values()), "; ".join(f"{s}: {p}" for s, p in published.items() if p))
memory = {c: sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", f"storebridge-{c}-1").stdout.strip()
          for c in ("edge-agent", "kafka", "postgres", "cloud")}
peak = {c: int(inside("cat /sys/fs/cgroup/memory.peak", c).stdout.strip() or 0) // 2**20 for c in ("kafka", "postgres", "cloud")}
print(f"      machine type {inside('uname -m').stdout.strip()}; memory after the day: agent {memory['edge-agent']}, "
      f"Kafka {memory['kafka']} (peak {peak['kafka']} MiB), PostgreSQL {memory['postgres']} (peak {peak['postgres']} MiB), "
      f"cloud {memory['cloud']} (peak {peak['cloud']} MiB)")

sh("docker", "compose", "stop", check=True)
codes = {c: sh("docker", "inspect", "--format", "{{.State.ExitCode}}", f"storebridge-{c}-1").stdout.strip()
         for c in ("edge-agent", "cloud", "postgres")}
check("docker stop exits cleanly (agent, cloud service, PostgreSQL)", set(codes.values()) == {"0"},
      ", ".join(f"{c} {code}" for c, code in codes.items()))

sh("docker", "compose", "start", check=True)
time.sleep(75)  # two 30 s ticks: a restarted agent would have re-read and re-sent everything by now
again, held_again = len(topic()), cloud()
check("restart reads, sends and stores nothing again", state() == first and again == len(messages)
      and sorted(held_again["keys"]) == sorted(held["keys"]) and held_again["repeats"] == held["repeats"],
      ", ".join(f"{n} {len(first[n][0])} files" for n in FEEDS)
      + f", {shifts} shifts, {again:,} messages, {len(held_again['keys']):,} events in PostgreSQL")
errors = [l for s in ("edge-agent", "cloud-migrate", "cloud") for l in sh("docker", "compose", "logs", s).stdout.splitlines()
          if "fail" in l.lower() or "error" in l.lower()]
check("no errors in the logs (agent, migrate, cloud service)", not errors, f"{len(errors)} lines" + (f": {errors[0][:160]}" if errors else ""))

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
