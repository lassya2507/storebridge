"""Score the alert rules against the simulator's labelled incidents (ADRs 014, 015). All data is simulated.

Usage (from the repo root):
  python3 -I sim/eval_alerts.py "$PWD" tune       seeds 1-25 (6-25 with ADR 014's held-out faults, spent
                                                  since their results were read): score every candidate N, pick one
  python3 -I sim/eval_alerts.py "$PWD" held-out   seeds 26-45 with the held-out faults and the stuck defrost,
                                                  never tuned on, at the N in src/CloudService/appsettings.json;
                                                  exit 1 below a target
Needs Docker (one Kafka and one PostgreSQL, the images compose.yaml pins) and the .NET SDK.

Each seed's store-day is a store of its own (seed 6 is STORE-006). The real edge agent reads it, the
real cloud service stores it from Kafka, and `CloudService rules` lists what the rules find. The
simulator never grades its own homework: the rules see only the feeds, and the answer key in
truth/ is read here, after. Results go to data/eval/<split>.json (git-ignored).
"""
import json
import math
import os
import re
import secrets
import signal
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

root, split = Path(sys.argv[1]), sys.argv[2]
assert split in ("tune", "held-out"), "split: tune or held-out"
DAY = "2026-11-23"
SEEDS = range(1, 26) if split == "tune" else range(26, 46)  # ADR 015
CANDIDATES = [15, 30, 45, 60, 90]  # minutes, frozen in ADR 014 before tuning, again in ADR 015
# Frozen in ADR 014 before any scoring, kept in ADR 015; checked on the held-out seeds only.
TARGETS = {"cooler_warm": {"recall": 0.95, "precision": 0.90}, "missing_export": {"recall": 0.95, "precision": 0.95}}
MATCH_AFTER_END = timedelta(minutes=120)
PARALLEL_AGENTS = 5

compose = (root / "compose.yaml").read_text()
kafka_image = re.search(r"apache/kafka:\S+@sha256:[0-9a-f]{64}", compose).group(0)
postgres_image = re.search(r"postgres:\S+@sha256:[0-9a-f]{64}", compose).group(0)
edge_out, cloud_out = root / "src/EdgeAgent/bin/Debug/net10.0", root / "src/CloudService/bin/Debug/net10.0"
work = Path(tempfile.mkdtemp(prefix="storebridge-eval-"))
KAFKA, POSTGRES = "storebridge-eval-kafka", "storebridge-eval-postgres"
admin_password, ingest_password, reader_password = (secrets.token_urlsafe(32) for _ in range(3))  # never written down


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


kafka_port, pg_port = free_port(), free_port()


def run(*cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def wait_for(condition, timeout, step=0.5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(step)
    return False


def connection(user, password):
    return (f"Host=127.0.0.1;Port={pg_port};Database=storebridge;Username={user};Password={password};"
            "SSL Mode=Disable;GSS Encryption Mode=Disable")


def kafka_tool(tool, *args):
    return run("docker", "exec", KAFKA, f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:19093", *args)


def sql(query):
    return run("docker", "exec", POSTGRES, "psql", "-U", "storebridge_admin", "-d", "storebridge", "-tAc", query).stdout.strip()


def start_stack():
    """Kafka and PostgreSQL with compose.yaml's images on free local ports; the topic; the schema by the real migrate."""
    run("docker", "rm", "-f", "-v", KAFKA, POSTGRES)
    settings = {"KAFKA_HEAP_OPTS": "-Xmx256m -Xms256m", "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
                "KAFKA_LISTENERS": "CONTROLLER://:29093,HOST://:19092,INSIDE://:19093",
                "KAFKA_ADVERTISED_LISTENERS": f"HOST://127.0.0.1:{kafka_port},INSIDE://localhost:19093",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,HOST:PLAINTEXT,INSIDE:PLAINTEXT",
                "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:29093", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                "KAFKA_INTER_BROKER_LISTENER_NAME": "INSIDE", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR": "1",
                "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}
    run("docker", "run", "-d", "--name", KAFKA, "-p", f"127.0.0.1:{kafka_port}:19092",
        *(a for k, v in settings.items() for a in ("-e", f"{k}={v}")), kafka_image, check=True)
    run("docker", "run", "-d", "--name", POSTGRES, "-p", f"127.0.0.1:{pg_port}:5432", "-e", "POSTGRES_PASSWORD",
        "-e", "POSTGRES_USER=storebridge_admin", "-e", "POSTGRES_DB=storebridge", postgres_image,
        check=True, env=dict(os.environ, POSTGRES_PASSWORD=admin_password))
    if not wait_for(lambda: kafka_tool("kafka-topics.sh", "--list").returncode == 0, 120):
        sys.exit("Kafka did not start")
    kafka_tool("kafka-topics.sh", "--create", "--topic", "store-events", "--partitions", "3", "--replication-factor", "1")
    ready = ("docker", "exec", POSTGRES, "pg_isready", "-h", "127.0.0.1", "-U", "storebridge_admin", "-d", "storebridge")
    if not wait_for(lambda: run(*ready).returncode == 0, 60):
        sys.exit("PostgreSQL did not start")
    migrated = run("dotnet", "CloudService.dll", "migrate", cwd=cloud_out, env=dict(
        os.environ, ConnectionStrings__Admin=connection("storebridge_admin", admin_password),
        CloudService__Database__IngestPassword=ingest_password, CloudService__Database__ReaderPassword=reader_password))
    if migrated.returncode:
        sys.exit(f"migrate failed:\n{migrated.stdout}{migrated.stderr}")


def store_of(seed):
    return f"STORE-{seed:03d}"


def generate(seed):
    """The seed's store-day, in its own folder: feeds/ for the agent, truth/ for this script only."""
    out = work / f"seed-{seed}"
    args = ["--seed", str(seed), "--date", DAY, "--stores", "1", "--first-store", str(seed), "--out", str(out)]
    # Seeds 6-25 carry ADR 014's held-out faults, now tuning data; seeds 26-45 add the stuck defrost.
    flags = (["--held-out"] if seed >= 6 else []) + (["--stuck-defrost"] if split == "held-out" else [])
    made = run(sys.executable, "-m", "sim.run", *args, *flags, cwd=root)
    if made.returncode:
        sys.exit(f"the simulator failed for seed {seed}:\n{made.stderr}")
    return out


def outbox_done(state, files):
    """The agent has recorded every file and sent every event."""
    db = state / "outbox.db"
    if not db.exists():
        return False
    try:
        with closing(sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True, timeout=5)) as con:
            if con.execute("PRAGMA user_version").fetchone()[0] == 0:
                return False
            recorded = con.execute("SELECT count(DISTINCT path) FROM files").fetchone()[0]
            waiting = con.execute("SELECT count(*) FROM events WHERE sent_at IS NULL AND dead_reason IS NULL").fetchone()[0]
            return recorded >= files and waiting == 0
    except sqlite3.OperationalError:
        return False  # being created


def run_agents(days):
    """The real edge agent once per store-day, a few at a time, each stopped once it has sent everything."""
    for start in range(0, len(days), PARALLEL_AGENTS):
        group = []
        for seed, out in days[start:start + PARALLEL_AGENTS]:
            feeds, state = out / "feeds" / DAY / store_of(seed), work / f"state-{seed}"
            env = dict(os.environ, EdgeAgent__StoreId=store_of(seed), EdgeAgent__StateFolder=str(state), EdgeAgent__HeartbeatSeconds="2",
                       EdgeAgent__PosDrop__DropFolder=str(feeds / "pos"), EdgeAgent__PosDrop__SettleSeconds="1",
                       EdgeAgent__CoolerDrop__DropFolder=str(feeds / "sensors"), EdgeAgent__CoolerDrop__SettleSeconds="1",
                       EdgeAgent__Kafka__Enabled="true", EdgeAgent__Kafka__BootstrapServers=f"127.0.0.1:{kafka_port}",
                       EdgeAgent__Kafka__AllowPlaintext="true")
            files = len(list((feeds / "pos").glob("*.csv"))) + len(list((feeds / "sensors").glob("*.csv")))
            proc = subprocess.Popen(["dotnet", "EdgeAgent.dll"], cwd=edge_out, env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            group.append((seed, proc, state, files))
        for seed, proc, state, files in group:
            if not wait_for(lambda: proc.poll() is not None or outbox_done(state, files), 180):
                sys.exit(f"the edge agent for seed {seed} did not send its day")
            if proc.poll() is not None:
                sys.exit(f"the edge agent for seed {seed} exited by itself (code {proc.returncode})")
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)


def topic_messages():
    r = kafka_tool("kafka-get-offsets.sh", "--topic", "store-events")
    return sum(int(line.rsplit(":", 1)[1]) for line in r.stdout.split())


def store_in_cloud():
    """The real cloud service, until every message in the topic is in one of its three tables."""
    expected = topic_messages()
    env = dict(os.environ, ConnectionStrings__Ingest=connection("storebridge_ingest", ingest_password),
               CloudService__Kafka__BootstrapServers=f"127.0.0.1:{kafka_port}", CloudService__Kafka__AllowPlaintext="true")
    if split == "tune":
        # The service will not start without an N; tuning has none yet. Its own alerts are not
        # what is scored: `CloudService rules` is run for each candidate.
        env["CloudService__Rules__CoolerMinutes"] = str(CANDIDATES[0])
    proc = subprocess.Popen(["dotnet", "CloudService.dll"], cwd=cloud_out, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    count = "SELECT (SELECT count(*) FROM events) + (SELECT count(*) FROM repeats) + (SELECT count(*) FROM rejected)"
    try:
        if not wait_for(lambda: proc.poll() is not None or sql(count) == str(expected), 600, step=2):
            sys.exit(f"the cloud stored {sql(count)} of {expected} messages")
        if proc.poll() is not None:
            sys.exit(f"the cloud service exited by itself (code {proc.returncode})")
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=30)
    rejected = sql("SELECT count(*) FROM rejected")
    if rejected != "0":
        sys.exit(f"{rejected} messages rejected: the evaluation needs every event stored")
    return expected


def alerts_at(minutes):
    """What the rules find in everything stored, at this N: the same SQL the service runs."""
    r = run("dotnet", "CloudService.dll", "rules", f"--CloudService:Rules:CoolerMinutes={minutes}", cwd=cloud_out,
            env=dict(os.environ, ConnectionStrings__Ingest=connection("storebridge_ingest", ingest_password)))
    if r.returncode:
        sys.exit(f"CloudService rules failed:\n{r.stdout}{r.stderr}")
    return [json.loads(line) for line in r.stdout.splitlines() if line.startswith("{")]


def utc(text):
    t = datetime.fromisoformat(text)
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)  # the answer key's times are UTC


def wilson(k, n, z=1.96):
    """95% Wilson score interval for k of n: honest at small n, unlike p ± z·sqrt(p(1-p)/n)."""
    if n == 0:
        return None
    p, d = k / n, 1 + z * z / n
    centre, half = p + z * z / (2 * n), z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return [round((centre - half) / d, 3), round((centre + half) / d, 3)]


def score(alerts, incidents, kind):
    """Matched as ADR 014 says: the first alert in an incident's window is a hit, later ones repeats, the rest false alarms."""
    mine = [a for a in alerts if a["Rule"] == kind]
    labelled = [i for i in incidents if i["kind"] == kind]
    used, hits, misses = set(), [], []
    for i in labelled:
        def matches(a):
            if a["StoreId"] != i["store_id"]:
                return False
            if kind == "missing_export":
                return utc(a["EvidenceFrom"]) == utc(i["started_at"])
            return a["AssetId"] == i["asset_id"] and utc(i["detectable_at"]) <= utc(a["RaisedAt"]) <= utc(i["ended_at"]) + MATCH_AFTER_END
        found = sorted((n for n, a in enumerate(mine) if matches(a)), key=lambda n: mine[n]["RaisedAt"])
        used.update(found)
        if found:
            hits.append((i, mine[found[0]]))
        else:
            misses.append(i)
    repeats = len(used) - len(hits)
    false_alarms = [a for n, a in enumerate(mine) if n not in used]
    tp, fp = len(hits), len(false_alarms)
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / len(labelled) if labelled else None
    f1 = 2 * precision * recall / (precision + recall) if precision and recall else 0.0
    ttd = [(utc(a["RaisedAt"]) - utc(i["detectable_at"])).total_seconds() / 60 for i, a in hits]
    by_cause = {}
    for i in labelled:
        cause = i["ground_truth"].get("cause") or f"{i['ground_truth'].get('missing_in_a_row', 1)} in a row"
        found, total = by_cause.get(cause, (0, 0))
        by_cause[cause] = (found + (i not in misses), total + 1)
    return {
        "incidents": len(labelled), "alerts": len(mine), "hits": tp, "repeats": repeats, "false_alarms": fp,
        "precision": precision, "precision_95": wilson(tp, tp + fp), "recall": recall, "recall_95": wilson(tp, len(labelled)),
        "f1": round(f1, 3),
        "minutes_to_detect": {"median": statistics.median(ttd), "min": min(ttd), "max": max(ttd)} if ttd else None,
        "recall_by_kind": {c: f"{k}/{n}" for c, (k, n) in sorted(by_cause.items())},
        "missed": [i["incident_id"] for i in misses],
        "false_alarm_list": [f"{a['StoreId']} {a['AssetId']} from {a['EvidenceFrom']}" for a in false_alarms],
    }


def show(name, s):
    p = "-" if s["precision"] is None else f"{s['precision']:.3f} {s['precision_95']}"
    r = "-" if s["recall"] is None else f"{s['recall']:.3f} {s['recall_95']}"
    ttd = s["minutes_to_detect"]
    print(f"  {name}: {s['hits']}/{s['incidents']} found, {s['false_alarms']} false alarms, {s['repeats']} repeats; "
          f"precision {p}; recall {r}; F1 {s['f1']}"
          + (f"; minutes to detect median {ttd['median']:.0f} (min {ttd['min']:.0f}, max {ttd['max']:.0f})" if ttd else ""))
    print(f"    by kind: {s['recall_by_kind']}")
    for m in s["missed"]:
        print(f"    MISSED {m}")
    for f in s["false_alarm_list"]:
        print(f"    FALSE ALARM {f}")


try:
    started = time.monotonic()
    for project in ("src/EdgeAgent", "src/CloudService"):
        run("dotnet", "build", str(root / project), "-v", "q", "-nologo", check=True)
    days = [(seed, generate(seed)) for seed in SEEDS]
    incidents = [i for _, out in days for i in json.loads((out / "truth" / DAY / "incidents.json").read_text())["incidents"]]
    start_stack()
    run_agents(days)
    messages = store_in_cloud()
    print(f"{split}: seeds {SEEDS.start}-{SEEDS.stop - 1}, {len(days)} store-days, {messages:,} messages stored, "
          f"{len(incidents)} labelled incidents ({time.monotonic() - started:.0f} s)")

    if split == "tune":
        results = {}
        for minutes in CANDIDATES:
            alerts = alerts_at(minutes)
            results[minutes] = {kind: score(alerts, incidents, kind) for kind in TARGETS}
            print(f"N = {minutes}:")
            for kind in TARGETS:
                show(kind, results[minutes][kind])
        # Frozen in ADRs 014 and 015: the highest cooler F1; a tie goes to the smaller N.
        pick = max(CANDIDATES, key=lambda n: (results[n]["cooler_warm"]["f1"], -n))
        print(f"\nPICK: N = {pick} (cooler F1 {results[pick]['cooler_warm']['f1']})")
        report = {"split": split, "seeds": list(SEEDS), "candidates": results, "pick": pick}
        failed = False
    else:
        minutes = json.loads((root / "src/CloudService/appsettings.json").read_text())["CloudService"]["Rules"]["CoolerMinutes"]
        alerts = alerts_at(minutes)
        results = {kind: score(alerts, incidents, kind) for kind in TARGETS}
        print(f"N = {minutes} (from appsettings.json):")
        failed = False
        for kind, target in TARGETS.items():
            show(kind, results[kind])
            for measure, floor in target.items():
                value = results[kind][measure]
                ok = value is not None and value >= floor
                failed |= not ok
                print(f"    {'PASS' if ok else 'FAIL'}  {measure} {value if value is None else round(value, 3)} >= {floor}")
        ttd = results["cooler_warm"]["minutes_to_detect"]
        ok = ttd is not None and ttd["median"] <= minutes + 5
        failed |= not ok
        print(f"    {'PASS' if ok else 'FAIL'}  cooler median minutes to detect {ttd and ttd['median']} <= {minutes + 5}")
        report = {"split": split, "seeds": list(SEEDS), "cooler_minutes": minutes, "results": results, "passed": not failed}
    out = root / "data/eval" / f"{split}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str) + "\n")
    print(f"\n{out.relative_to(root)} written; {time.monotonic() - started:.0f} s in all")
finally:
    run("docker", "rm", "-f", "-v", KAFKA, POSTGRES)
    subprocess.run(["rm", "-rf", str(work)])

sys.exit(1 if failed else 0)
