"""Run the real edge agent on the simulated store-day through crashes and outages, and check what it saved and sent.

Usage (from the repo root):  python3 -I tools/run_agent.py "$PWD"
Needs the simulator output:  python -m sim.run --seed 1 --date 2026-11-23 --stores 1
Needs Docker, for one Kafka broker and one PostgreSQL (the images compose.yaml pins) on local ports.
Prints PASS or FAIL per check and exits 1 if any fails; CI runs it on every push. If the agent
exits by itself, the run stops there with one FAIL and the end of the agent's log: every later
check needs it running. Rebuilds data/agent-state/ (git-ignored): the outbox and each run's log.

The scheduling API runs over real HTTP with its faults on: every 4th call answers 503, more than 2
calls a second answer 429, tokens last 60 s. Run 1 is killed with SIGKILL as soon as it has saved
its first file, as a power cut would stop it, and run 1b reads the rest of the day. Run 2 restarts
the agent, and part-way the API's port goes quiet for longer than the agent's retries: it accepts
connections and never answers, as a dropped Wi-Fi link does. While it is quiet a shift is
cancelled and the till resends an export. Then a fresh API comes back, knowing none of the tokens
it issued before. Two till files nobody designed for are in the day: a quote that never closes,
mid-file, and a line of 3,000,000 characters.

Run 2b is the till's own faults. A till stalls mid-row for longer than the agent waits: the agent
stores the complete rows and sets the cut row aside, and when the till finishes the row, the agent
reads it once and marks it resolved. A till update renames a column: the agent refuses the file
whole and names the column. In run 2c the store's IT has mapped the new name in the agent's
configuration and restarted it: the agent tries the refused file again, as it does every file it
did not read after a restart, and stores every row once.

Run 3 takes Kafka away while the agent runs: stopped (its port refuses connections), back, then
paused (its port still accepts, and nothing answers: a dead Wi-Fi link). While Kafka is paused the
agent is killed with SIGKILL with a batch on the wire, which Kafka writes once it wakes: in Kafka,
never marked sent. Run 3b sends it again, then is stopped with SIGTERM while Kafka is paused, and
must exit within Docker's 10 s. Everything is counted in the agent's outbox,
data/agent-state/outbox.db, and in the Kafka topic, where a consumer keeping one message per key
must end with exactly the outbox's events.

Run 4 is the real cloud service, its schema applied by its own `migrate`: it reads the topic, is
killed with SIGKILL once it has stored its first batch, before Kafka has its offsets, and restarts.
Killed, it never left its consumer group, so the restarted one is given the partitions only once
that session times out; the run times that wait and the reading apart. Whatever it had stored past the last commit it must read again and store nothing twice; PostgreSQL
must end with exactly the outbox's events, the topic's repeats, and nothing rejected; and its alert
rules must have raised the day's labelled incidents (data/out/truth, read here, never by the agent).

Run 5 replays the same day as a store writes it (sim/replay.py, 07:00 to midnight at 1,200x): each
export at its slot, each cooler log growing by whole lines. A fresh agent reads it into its own
topic and a fresh consumer stores it in the emptied cloud, as it arrives. The cloud must store every
row once and raise exactly the alerts run 4 raised for the day that arrived at once, each while the
replay is still running: a reading that overtook an export would raise a missing-export alert the
day never had.

Each read of a file starts a trace (ADR 020): every event it stored keeps it in the outbox, in the
message's header and in the cloud's events table, and each alert keeps the trace of the event that
raised it. A local run makes the same spans and sends none anywhere.

With `--event-hubs .env.azure` the agent and the cloud service go to Azure Event Hubs' Kafka endpoint
instead (ADR 019): TLS, each with its own key from that git-ignored file (made by `az`, never printed).
Every run but run 3 is the same; run 3 needs a broker it can stop and pause, so it runs only locally.
Kafka's own tools reach Event Hubs from a throwaway container, the cloud's read-only key piped in;
they read offsets there, but Kafka 4.4's Java consumer cannot fetch (Event Hubs closes its
connection to the partition's broker), so what crossed is read back from the cloud's store instead:
each offset Event Hubs holds stored once, each event equal to the outbox's. Event Hubs keeps the
cloud's committed offsets but does not list its group, so run 4c shows them: the cloud, restarted
with the same group, must be given nothing to read. Both event hubs must be new (never written to),
as a local run's fresh broker is. The agent and the cloud also send their spans to Application
Insights (the file's APPLICATIONINSIGHTS_CONNECTION_STRING), and the run ends by finding a till
file's trace there, from its read to its alert, through `az rest` as the signed-in account.
"""
import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter, namedtuple
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

root, options = Path(sys.argv[1]), sys.argv[2:]
if options and (options[0] != "--event-hubs" or len(options) != 2):
    sys.exit("usage: run_agent.py <repo root> [--event-hubs <the file az wrote the keys to, e.g. .env.azure>]")


def keys_file(path):
    """KEY=VALUE lines; a value may hold '=' and ';', as a connection string does."""
    pairs = (line.split("=", 1) for line in Path(path).read_text().splitlines() if "=" in line and not line.startswith("#"))
    return {k.strip(): v.strip() for k, v in pairs}


azure = keys_file(options[1]) if options else None  # Event Hubs: EVENTHUBS_NAMESPACE, _AGENT_CONNECTION, _CLOUD_CONNECTION
out = root / "src/EdgeAgent/bin/Debug/net10.0"
cloud_out = root / "src/CloudService/bin/Debug/net10.0"
state = root / "data/agent-state"
outbox = state / "outbox.db"
# Copies of the store's feeds and the scheduling system's data: the run adds a file and cancels a
# shift, and the simulator output must stay as generated.
work = Path(tempfile.mkdtemp(prefix="storebridge-run-"))
feeds, api_data = work / "feeds", work / "systems"
FEEDS = {"POS": ("pos", "PosLine"), "Cooler": ("sensors", "SensorReading")}  # connector: (folder, event type)

for project in ("src/EdgeAgent", "src/CloudService"):
    subprocess.run(["dotnet", "build", str(root / project), "-v", "q", "-nologo"], check=True, capture_output=True)
shutil.rmtree(state, ignore_errors=True)  # start from a clean state folder
shutil.copytree(root / "data/out/feeds/2026-11-23/STORE-001", feeds)
shutil.copytree(root / "data/out/systems/2026-11-23", api_data)
shifts_file = api_data / "STORE-001/shifts.json"


def till_row(n, description="TOMATOES"):
    """A sale of its own (invoice 99…), so no key is shared with the day's exports."""
    return f"99{n:09d},4087,{description},1,2026-11-23 21:{n:02d}:00,3.27,,United Kingdom"


# Two till files nobody designed for. Their names sort after the day's exports, so run 1 is still
# killed after a real export and run 2 still resends the first one.
pos_header = next((feeds / "pos").glob("*.csv")).read_text().split("\n", 1)[0]
BAD_QUOTE, LONG_LINE = "pos_bad_quote.csv", "pos_long_line.csv"
(feeds / "pos" / BAD_QUOTE).write_text("\n".join([pos_header, *(till_row(n, '"TOMATOES' if n == 3 else "TOMATOES")
                                                                  for n in range(1, 7))]) + "\n")
long_line = till_row(8, "X" * 3_000_000)
(feeds / "pos" / LONG_LINE).write_text("\n".join([pos_header, till_row(7), long_line, till_row(9)]) + "\n")
# Two more, written while the agent runs (run 2b): a file the till leaves cut off mid-row, then
# finishes; and one whose Price column a till update renamed, read once the column map is fixed.
HALF_WRITTEN, RENAMED = "pos_half_written.csv", "pos_renamed_column.csv"
MADE_UP_ALERTS = [("rows_quarantined", BAD_QUOTE), ("rows_quarantined", LONG_LINE), ("rows_quarantined", HALF_WRITTEN),
                  ("file_not_read", RENAMED)]
UNTERMINATED = "no newline at the end of the file: the last row may be cut off"  # the agent's reason (FileDropConnector)
# Counted from the files, not by the agent's parser: newline-terminated lines minus the header.
expected = {name: (len(list((feeds / folder).glob("*.csv"))),
                   sum(f.read_bytes().count(b"\n") - 1 for f in (feeds / folder).glob("*.csv")))
            for name, (folder, _) in FEEDS.items()}

with socket.socket() as s, socket.socket() as k, socket.socket() as p:  # free ports for the API, Kafka and PostgreSQL
    for sock in (s, k, p):
        sock.bind(("127.0.0.1", 0))
    port, kafka_port, pg_port = s.getsockname()[1], k.getsockname()[1], p.getsockname()[1]
KAFKA, POSTGRES = "storebridge-run-kafka", "storebridge-run-postgres"
compose = (root / "compose.yaml").read_text()
kafka_image = re.search(r"apache/kafka:\S+@sha256:[0-9a-f]{64}", compose).group(0)
postgres_image = re.search(r"postgres:\S+@sha256:[0-9a-f]{64}", compose).group(0)
# Made up per run; never written to disk.
secret, admin_password, ingest_password, reader_password = (secrets.token_urlsafe(32) for _ in range(4))
TRACES = "APPLICATIONINSIGHTS_CONNECTION_STRING"  # where the agent and the cloud send their spans (ADR 020)
os.environ.pop(TRACES, None)  # a local run sends no span anywhere, whatever the shell has set
if azure is not None:
    missing = {"EVENTHUBS_NAMESPACE", "EVENTHUBS_AGENT_CONNECTION", "EVENTHUBS_CLOUD_CONNECTION", TRACES} - azure.keys()
    if missing:
        sys.exit(f"{options[1]} lacks {', '.join(sorted(missing))}: write it again with the az commands in ADRs 019 and 020")
    EVENT_HUBS = f"{azure['EVENTHUBS_NAMESPACE']}.servicebus.windows.net:9093"
tracing = {TRACES: azure[TRACES]} if azure else {}


def broker_settings(service, key):
    """How a service (EdgeAgent or CloudService) reaches Kafka: the run's broker in plain text, or Event Hubs over TLS with its own key."""
    if azure is None:
        return {f"{service}__Kafka__BootstrapServers": f"127.0.0.1:{kafka_port}", f"{service}__Kafka__AllowPlaintext": "true"}
    return {f"{service}__Kafka__BootstrapServers": EVENT_HUBS, f"{service}__Kafka__SaslUsername": "$ConnectionString",
            f"{service}__Kafka__SaslPassword": azure[key],
            # Microsoft's value for Event Hubs (ADR 019); the agent tells the broker the same.
            **({"EdgeAgent__Kafka__AckTimeoutSeconds": "60"} if service == "EdgeAgent" else {})}


env = dict(os.environ,
           EdgeAgent__HeartbeatSeconds="2",
           EdgeAgent__StateFolder=str(state),
           EdgeAgent__PosDrop__DropFolder=str(feeds / "pos"),
           EdgeAgent__PosDrop__SettleSeconds="1",
           EdgeAgent__PosDrop__UnterminatedAfterSeconds="10",
           EdgeAgent__CoolerDrop__DropFolder=str(feeds / "sensors"),
           EdgeAgent__CoolerDrop__SettleSeconds="1",
           EdgeAgent__CoolerDrop__UnterminatedAfterSeconds="10",
           EdgeAgent__Scheduling__Enabled="true",
           EdgeAgent__Scheduling__BaseUrl=f"http://127.0.0.1:{port}/",
           EdgeAgent__Scheduling__AllowInsecureHttp="true",
           EdgeAgent__Scheduling__ClientId="edge-agent",
           EdgeAgent__Scheduling__ClientSecret=secret,
           EdgeAgent__Scheduling__PollEverySeconds="2",
           EdgeAgent__Scheduling__PageSize="5",
           EdgeAgent__Kafka__Enabled="true",
           **broker_settings("EdgeAgent", "EVENTHUBS_AGENT_CONNECTION"), **tracing,
           # The agent's status (ADR 018) off in runs 1-4: their pause checks count exactly what Kafka
           # wrote. Run 5 reports every 2 s, and its alerts must still equal run 4's.
           EdgeAgent__Kafka__StatusEverySeconds="0")
STATUS = "AgentStatus"


def connection(user, password):
    return (f"Host=127.0.0.1;Port={pg_port};Database=storebridge;Username={user};Password={password};"
            "SSL Mode=Disable;GSS Encryption Mode=Disable")


cloud_env = dict(os.environ,
                 ConnectionStrings__Ingest=connection("storebridge_ingest", ingest_password),
                 **broker_settings("CloudService", "EVENTHUBS_CLOUD_CONNECTION"), **tracing)
# What the cloud holds, as one JSON value: the events' keys (the agent's statuses apart: they are not
# outbox events), how many statuses, repeats and rejects. The admin is not filtered by RLS.
READ_CLOUD = ("SELECT json_build_object('keys', (SELECT coalesce(json_agg(key), '[]') FROM events WHERE type <> 'AgentStatus'), "
              "'statuses', (SELECT count(*) FROM events WHERE type = 'AgentStatus'), "
              "'repeats', (SELECT count(*) FROM repeats), 'rejected', (SELECT count(*) FROM rejected))")
READ_ALERTS = ("SELECT coalesce(json_agg(json_build_object('rule', rule, 'asset', asset_id, "
               "'from', evidence_from, 'at', raised_at, 'detail', detail, 'trace', trace)), '[]') FROM alerts")
# Each event's trace as the cloud stored it: the span that stored it, in the trace of the file it came from (ADR 020).
READ_TRACES = "SELECT coalesce(json_object_agg(key, trace), '{}') FROM events WHERE type <> 'AgentStatus'"
# Run 5: the simulator's untouched day, replayed into its own folder, topic, agent state and
# consumer group. No scheduling API: no shift raises an alert. 2 store hours a 6 s tick: longer than
# the agent's settle time (1 s) and two of its ticks (2 s each), as the replayer requires.
DAY_FEEDS = root / "data/out/feeds/2026-11-23"
live, REPLAY_TOPIC, REPLAY_SPEED, REPLAY_TICK = work / "live", "store-events-replay", 1200, 6
replay_env = dict(env, EdgeAgent__StateFolder=str(state / "replay"), EdgeAgent__Kafka__StatusEverySeconds="2",
                  EdgeAgent__PosDrop__DropFolder=str(live / "STORE-001/pos"),
                  EdgeAgent__CoolerDrop__DropFolder=str(live / "STORE-001/sensors"),
                  EdgeAgent__Scheduling__Enabled="false", EdgeAgent__Kafka__Topic=REPLAY_TOPIC)
replay_cloud_env = dict(cloud_env, CloudService__Kafka__Topic=REPLAY_TOPIC, CloudService__Kafka__GroupId="storebridge-cloud-replay")
results = []


def check(name, ok, detail=""):
    results.append(bool(ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}{'  (' + detail + ')' if detail else ''}")


def wait_for(condition, timeout, unless=lambda: False, step=0.2):
    """Seconds until condition() held; None if it did not within the timeout, or unless() held first."""
    start = time.monotonic()
    while time.monotonic() - start < timeout and not unless():
        if condition():
            return round(time.monotonic() - start, 1)
        time.sleep(step)
    return None


Saved = namedtuple("Saved", "files counts shifts sources keys pending dead")
NOTHING_SAVED = Saved([], Counter(), [], set(), [], 0, 0)


def saved(db_path=outbox):
    """What the agent has saved so far, read in one transaction so every part is from the same moment.

    files: (connector, path, outcome) per ledger entry, oldest first. counts: events per
    (connector, type), a quarantined row in parts counted once. shifts: the stored shift versions.
    sources: (connector, file) with events. keys: every event's. pending: waiting to be sent. dead:
    dead-lettered.
    """
    if not db_path.exists():
        return NOTHING_SAVED
    with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, timeout=10, autocommit=True)) as db:
        db.execute("BEGIN")
        if db.execute("PRAGMA user_version").fetchone()[0] == 0:  # the agent is still creating its tables
            return NOTHING_SAVED
        return Saved(
            db.execute("SELECT connector, path, outcome FROM files ORDER BY seq").fetchall(),
            Counter({(c, t): n for c, t, n in db.execute("SELECT connector, type, count(*) FROM events WHERE type != "
                                                         "'Quarantined' OR json_extract(payload, '$.Part') = 1 GROUP BY 1, 2")}),
            [json.loads(p) for (p,) in db.execute("SELECT payload FROM events WHERE type = 'Shift'")],
            set(db.execute("SELECT DISTINCT connector, source FROM events WHERE connector != 'Scheduling'")),
            [k for (k,) in db.execute("SELECT key FROM events ORDER BY seq")],
            *db.execute("SELECT count(*) FILTER (WHERE sent_at IS NULL AND dead_reason IS NULL), count(dead_reason) "
                        "FROM events").fetchone())


def kafka_tool(tool, *args):
    """One of Kafka's own command-line tools: inside the run's broker, on its inside listener; or for Event
    Hubs, in a throwaway container of the same image, the cloud's read-only key piped in (on no command line)."""
    if azure is None:
        return subprocess.run(["docker", "exec", KAFKA, f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:19093", *args],
                              capture_output=True, text=True)
    client = ("security.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain."
              f'PlainLoginModule required username="$ConnectionString" password="{azure["EVENTHUBS_CLOUD_CONNECTION"]}";\n')
    return subprocess.run(["docker", "run", "--rm", "-i", kafka_image, "sh", "-c",
                           'cat > /tmp/client.properties && exec "$@" --command-config /tmp/client.properties', "sh",
                           f"/opt/kafka/bin/{tool}", "--bootstrap-server", EVENT_HUBS, *args],
                          input=client, capture_output=True, text=True)


def start_broker():
    """The run's own broker; or Event Hubs, whose two event hubs must be new, as a fresh broker's topics are."""
    if azure is None:
        start_kafka()
        return
    print(f"Broker: Event Hubs, {EVENT_HUBS} (run 3 runs only against a local broker)")
    for name in ("store-events", REPLAY_TOPIC):
        r = kafka_tool("kafka-get-offsets.sh", "--topic", name)
        if r.returncode:
            sys.exit(f"Event Hubs did not answer for {name}:\n{r.stdout[-1000:]}{r.stderr[-1500:]}")
        if any(int(line.rsplit(":", 1)[1]) for line in r.stdout.split()):
            sys.exit(f"{name} has been written to before: delete both event hubs and deploy again (ADR 019)")


def start_kafka():
    """One broker with compose.yaml's image and heap, reachable from this machine on a free port; then the topic.

    Its listeners use fixed ports below Linux's ephemeral range (32768 and up), so no connection made
    inside the container can be given one as its own port; only the host side of the mapping is free-
    chosen. With the listener on the free port itself, one start in nine stopped 2 s in (2026-11-28).
    """
    subprocess.run(["docker", "rm", "-f", "-v", KAFKA], capture_output=True)
    settings = {"KAFKA_HEAP_OPTS": "-Xmx256m -Xms256m", "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
                "KAFKA_LISTENERS": "CONTROLLER://:29093,HOST://:19092,INSIDE://:19093",
                "KAFKA_ADVERTISED_LISTENERS": f"HOST://127.0.0.1:{kafka_port},INSIDE://localhost:19093",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,HOST:PLAINTEXT,INSIDE:PLAINTEXT",
                "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:29093", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                "KAFKA_INTER_BROKER_LISTENER_NAME": "INSIDE", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR": "1",
                "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}
    subprocess.run(["docker", "run", "-d", "--name", KAFKA, "-p", f"127.0.0.1:{kafka_port}:19092",
                    *(a for name, value in settings.items() for a in ("-e", f"{name}={value}")), kafka_image],
                   check=True, capture_output=True)
    if wait_for(broker_ready, 120) is None:
        log = subprocess.run(["docker", "logs", KAFKA], capture_output=True, text=True)
        lines = (log.stdout + log.stderr).splitlines()
        sys.exit("Kafka did not start. Its errors, then the end of its log:\n"
                 + "\n".join([l for l in lines if " ERROR " in l or "Exception" in l][:10] + ["..."] + lines[-5:]))
    made = kafka_tool("kafka-topics.sh", "--create", "--topic", "store-events", "--partitions", "3", "--replication-factor", "1")
    if made.returncode:
        sys.exit(f"could not make the topic:\n{made.stdout}{made.stderr}")


def broker_ready():
    return kafka_tool("kafka-topics.sh", "--list").returncode == 0


def start_postgres():
    """PostgreSQL with compose.yaml's image on a free local port; then the schema, by the real `CloudService migrate`."""
    subprocess.run(["docker", "rm", "-f", "-v", POSTGRES], capture_output=True)
    # The password by name only: docker reads its value from this environment, so it is on no command line.
    subprocess.run(["docker", "run", "-d", "--name", POSTGRES, "-p", f"127.0.0.1:{pg_port}:5432", "-e", "POSTGRES_PASSWORD",
                    "-e", "POSTGRES_USER=storebridge_admin", "-e", "POSTGRES_DB=storebridge", postgres_image],
                   check=True, capture_output=True, env=dict(os.environ, POSTGRES_PASSWORD=admin_password))
    # Over TCP: while it sets up a new database, a temporary server listens on the socket only.
    ready = ["docker", "exec", POSTGRES, "pg_isready", "-h", "127.0.0.1", "-U", "storebridge_admin", "-d", "storebridge"]
    if wait_for(lambda: subprocess.run(ready, capture_output=True).returncode == 0, 60) is None:
        sys.exit("PostgreSQL did not start:\n" + subprocess.run(["docker", "logs", POSTGRES], capture_output=True, text=True).stderr[-1500:])
    migrated = subprocess.run(["dotnet", "CloudService.dll", "migrate"], cwd=cloud_out, capture_output=True, text=True,
                              env=dict(os.environ, ConnectionStrings__Admin=connection("storebridge_admin", admin_password),
                                       CloudService__Database__IngestPassword=ingest_password,
                                       CloudService__Database__ReaderPassword=reader_password))
    if migrated.returncode:
        sys.exit(f"CloudService migrate failed:\n{migrated.stdout}{migrated.stderr}")


def sql(query):
    """One query as the database's admin, through psql inside PostgreSQL's container."""
    return subprocess.run(["docker", "exec", POSTGRES, "psql", "-U", "storebridge_admin", "-d", "storebridge", "-tAc", query],
                          capture_output=True, text=True).stdout.strip()


def app_insights(query):
    """Rows of one query of Application Insights' workspace (Log Analytics), asked as the signed-in Azure CLI
    account through `az rest`; None if az failed. The workspace is the one ADR 020's template made."""
    if not WORKSPACE:
        found = subprocess.run(["az", "monitor", "log-analytics", "workspace", "show", "--resource-group", "rg-storebridge",
                                "--workspace-name", f"log-{azure['EVENTHUBS_NAMESPACE']}", "--query", "customerId", "-o", "tsv"],
                               capture_output=True, text=True)
        if found.returncode or not found.stdout.strip():
            return None
        WORKSPACE.append(found.stdout.strip())
    asked = subprocess.run(["az", "rest", "--method", "post", "--url", f"https://api.loganalytics.io/v1/workspaces/{WORKSPACE[0]}/query",
                            "--resource", "https://api.loganalytics.io", "--headers", "Content-Type=application/json",
                            "--body", json.dumps({"query": query})], capture_output=True, text=True)
    if asked.returncode:
        return None
    table = json.loads(asked.stdout)["tables"][0]
    names = [c["name"] for c in table["columns"]]
    return [dict(zip(names, row)) for row in table["rows"]]


WORKSPACE = []  # its ID, once asked
# A span of the agent's is a dependency there, the cloud's store span (a consumer's) a request.
TRACE_SPANS = ("union AppDependencies, AppRequests | where TimeGenerated > ago(1d) and OperationId == '{}' "
               "| project Name, AppRoleName, AppRoleInstance, Id, ParentId, Success")
CHAIN = ("read file", "send to Kafka", "store events", "raise alert")


def whole_chain(spans):
    """The spans of CHAIN, each with its parent among the spans before it; None while a link is missing."""
    chain, parents = [], None
    for name in CHAIN:
        found = [s for s in spans if s["Name"] == name and (parents is None or s["ParentId"] in parents)]
        if not found:
            return None
        chain.append(found)
        parents = {s["Id"] for s in found}
    return chain


def in_cloud():
    """What the cloud stored, and how many messages that accounts for (every one lands in exactly one table)."""
    held = json.loads(sql(READ_CLOUD))
    return held, len(held["keys"]) + held["statuses"] + held["repeats"] + held["rejected"]


def committed():
    """Messages the cloud's consumer group has committed in Kafka, over every partition ("-" is none yet)."""
    r = kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", "storebridge-cloud")
    rows = (line.split() for line in r.stdout.splitlines())
    return sum(int(f[3]) for f in rows if len(f) > 3 and f[1] == "store-events" and f[3].isdigit())


def broker(action):
    """docker stop, start, pause or unpause on the run's broker. Paused, its process is frozen; its port still accepts."""
    subprocess.run(["docker", action, KAFKA], check=True, capture_output=True)


def link():
    """What a client meets at Kafka's port: "refused", or "accepted" (by a broker that may never answer)."""
    try:
        with socket.create_connection(("127.0.0.1", kafka_port), timeout=2):
            return "accepted"
    except ConnectionRefusedError:
        return "refused"
    except OSError as e:
        return type(e).__name__


def topic():
    """Every message in the topic, oldest first, as (message key, envelope)."""
    r = kafka_tool("kafka-console-consumer.sh", "--topic", "store-events", "--from-beginning",
                   "--timeout-ms", "10000" if azure is None else "30000", "--formatter-property", "print.key=true")
    return [(key, json.loads(value)) for key, value in (line.split("\t", 1) for line in r.stdout.splitlines() if "\t" in line)]


def end_offsets():
    """Each partition's end offset ("store-events:0:4050"): how many messages it has had."""
    r = kafka_tool("kafka-get-offsets.sh", "--topic", "store-events")
    if r.returncode:
        raise RuntimeError(f"kafka-get-offsets failed:\n{r.stderr}")
    return {int(p): int(n) for p, n in (line.split(":")[1:] for line in r.stdout.split())}


def offsets():
    """How many messages the topic holds, over every partition."""
    return sum(end_offsets().values())


def written_after(before):
    """Messages Kafka wrote beyond `before`, with no agent running: what it took in while frozen."""
    wait_for(lambda: offsets() > before, 10, step=0)
    return offsets() - before


def ledger(s, name):
    """A file connector's ledger: (file name, outcome) per entry, oldest first."""
    return [(Path(path).name, outcome) for connector, path, outcome in s.files if connector == name]


def export(name, first):
    """A new till export of ten sales, invoices from `first` on. Returns a check that the agent has read it."""
    (feeds / "pos" / name).write_text("\n".join([pos_header, *(till_row(n) for n in range(first, first + 10))]) + "\n")
    return lambda: any(f == name for f, _ in ledger(saved(), "POS"))


def outbox_events():
    """Every event in the outbox, by key: what its message must carry."""
    with closing(sqlite3.connect(f"{outbox.as_uri()}?mode=ro", uri=True, timeout=10)) as db:
        return {key: (t, c, s, at, json.loads(p)) for key, t, c, s, at, p
                in db.execute("SELECT key, type, connector, source, stored_at, payload FROM events")}


def outbox_traces():
    """Each event's trace as the outbox stored it, by key: (type, connector, source, W3C traceparent or None)."""
    with closing(sqlite3.connect(f"{outbox.as_uri()}?mode=ro", uri=True, timeout=10)) as db:
        return {key: (t, c, s, trace) for key, t, c, s, trace in db.execute("SELECT key, type, connector, source, trace FROM events")}


# The agent stores its span's flags as .NET writes them: 03, sampled and (W3C level 2) a random trace ID.
TRACE_PARENT = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}")


def trace_id(trace):
    """The trace a traceparent belongs to; None if it is not one."""
    m = TRACE_PARENT.fullmatch(trace or "")
    return m and m.group(1)


def span_id(trace):
    m = TRACE_PARENT.fullmatch(trace or "")
    return m and m.group(2)


def made_up_files_arrived(kept, where):
    """The two till files nobody designed for, as a reader holding one envelope per key (`kept`) has them."""
    from_bad_quote = Counter(e["Type"] for e in kept.values() if e["Source"] == BAD_QUOTE)
    check("an unclosed quote cost its own row, not the rows after it",  # and the file said it came (ADR 014)
          from_bad_quote == Counter(PosLine=5, Quarantined=1, FileReceived=1), f"{dict(from_bad_quote)} from {BAD_QUOTE}")
    parts = sorted((e["Data"] for e in kept.values() if e["Source"] == LONG_LINE and e["Type"] == "Quarantined"),
                   key=lambda data: data["Part"])
    joined = "".join(part["Content"] for part in parts)
    check(f"a line of {len(long_line):,} characters reached {where} whole, in parts",
          len(parts) > 1 and [p["Part"] for p in parts] == list(range(1, len(parts) + 1))
          and all(p["Parts"] == len(parts) for p in parts) and joined == long_line
          and hashlib.sha256(joined.encode()).hexdigest() == parts[0]["ContentSha256"],
          f"{len(parts)} parts, {len(joined):,} characters joined, SHA-256 checked")


# Against Event Hubs the cloud's store is the read-back (Kafka 4.4's Java consumer cannot fetch there,
# ADR 019): every message lands in exactly one table, with the partition and offset it came from.
READ_OFFSETS = ("SELECT coalesce(json_agg(json_build_array(kafka_partition, kafka_offset)), '[]') FROM ("
                + " UNION ALL ".join(f"SELECT kafka_partition, kafka_offset FROM {t} WHERE kafka_topic = 'store-events'"
                                     for t in ("events", "repeats", "rejected")) + ") m")
READ_ENVELOPES = ("SELECT coalesce(json_agg(json_build_object('Key', key, 'Type', type, 'Connector', connector, 'Source', source, "
                  "'StoredAt', stored_at, 'Data', data)), '[]') FROM events WHERE type <> 'AgentStatus'")


def same_event(envelope, outbox_event):
    """The cloud's copy of an event against the outbox's: equal, but for time to the microsecond PostgreSQL keeps."""
    kind, connector, source, stored_at, data = outbox_event
    apart = abs(datetime.fromisoformat(envelope["StoredAt"]) - datetime.fromisoformat(stored_at))  # .NET writes 7 digits
    return ((envelope["Type"], envelope["Connector"], envelope["Source"], envelope["Data"]) == (kind, connector, source, data)
            and apart <= timedelta(microseconds=1))


def listening():
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


class Api:
    """The simulated scheduling API as a process. Its log (method, path, status) goes to a file."""

    def __init__(self, name):
        self.log = work / f"{name}.log"
        self._log_file = self.log.open("w")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "sim.scheduling_api", "--data", str(api_data), "--port", str(port),
             "--fail-every", "4", "--rate-limit", "2", "--token-ttl", "60", "--page-size", "5"],
            cwd=root, env=dict(os.environ, SCHEDULING_CLIENT_ID="edge-agent", SCHEDULING_CLIENT_SECRET=secret),
            stdout=subprocess.DEVNULL, stderr=self._log_file)
        if wait_for(lambda: self.proc.poll() is not None or listening(), 15) is None or self.proc.poll() is not None:
            # Its log is in the temporary folder, which is deleted on the way out: show it now.
            sys.exit(f"the scheduling API did not start; its log:\n{self.log.read_text()[-2000:]}")

    def stop(self):
        """Stops it and returns its answers counted by status code."""
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait(timeout=10)
        self._log_file.close()
        return Counter(line.rsplit(" ", 1)[-1] for line in self.log.read_text().splitlines() if line.count(" ") >= 2)


class Agent:
    """The real agent, started from its build output as WORKDIR /app is in the container."""
    name, program, folder, environment = "agent", "EdgeAgent.dll", out, env

    def __init__(self, run):
        self.run, self.lines, self.started = run, [], time.monotonic()
        self.proc = subprocess.Popen(["dotnet", self.program], cwd=self.folder, env=self.environment,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.proc.stdout:
            self.lines.append(line.rstrip("\n"))

    def logged(self, text):
        return sum(text in line for line in list(self.lines))

    def exited(self):
        return self.proc.poll() is not None

    def stop(self):
        """SIGTERM, which is what `docker stop` sends; nothing if it already exited. Returns the exit code."""
        self.proc.send_signal(signal.SIGTERM)
        return self._finish()

    def kill(self):
        """SIGKILL, as a power cut would stop it: no shutdown code runs, nothing is closed."""
        self.proc.kill()
        return self._finish()

    def _finish(self):
        code = self.proc.wait(timeout=30)
        self.reader.join(timeout=10)
        state.mkdir(parents=True, exist_ok=True)  # an agent that crashed at startup never made it
        (state / f"{self.name}-run{self.run}.log").write_text("\n".join(self.lines) + "\n")  # git-ignored
        return code


class Cloud(Agent):
    """The real cloud service, from its build output, logged in as storebridge_ingest."""
    name, program, folder, environment = "cloud", "CloudService.dll", cloud_out, cloud_env


class ReplayedAgent(Agent):
    environment = replay_env


class RemappedAgent(Agent):
    """The agent once the store's IT has mapped the till's renamed column (configuration, not code)."""
    environment = dict(env, EdgeAgent__PosDrop__Columns__UnitPrice="UnitPrice")


class ReplayedCloud(Cloud):
    environment = replay_cloud_env


class Replayer:
    """sim/replay.py as a process: each line it prints, with the seconds since it started."""

    def __init__(self):
        self.lines, self.started = [], time.monotonic()
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "sim.replay", "--source", str(DAY_FEEDS), "--to", str(live), "--speed", str(REPLAY_SPEED),
             "--tick", str(REPLAY_TICK), "--from", "07:00"], cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.proc.stdout:
            self.lines.append((round(time.monotonic() - self.started, 1), line.rstrip("\n")))


class AgentDied(Exception):
    """The agent (or the cloud service) exited by itself. Every later check needs it running, so the run stops here."""

    def __init__(self, agent):
        super().__init__(f"{agent.name} run {agent.run} exited by itself")
        self.agent, self.after = agent, round(time.monotonic() - agent.started, 1)


def alive(agent):
    """Called after every wait, because a wait also ends early when the agent has exited."""
    if agent.exited():
        raise AgentDied(agent)


def describe(code):
    """An exit code as people read it: a negative one is the signal that ended the process."""
    return f"{code} ({signal.Signals(-code).name})" if code < 0 else str(code)


def quiet_port():
    """Accepts connections on the API's port and never answers: a link that has gone quiet."""
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", port))
    s.listen(64)
    return s


def shifts_missing(s):
    """Shift versions the scheduling system holds now that the agent has not stored."""
    want = {(x["shift_id"], x["status"], datetime.fromisoformat(x["updated_at"]))
            for x in json.loads(shifts_file.read_text())["shifts"]}
    have = {(x["ShiftId"], x["Status"], datetime.fromisoformat(x["UpdatedAtUtc"])) for x in s.shifts}
    return want - have


def errors_and_failed_polls(lines):
    # The console logger starts an error entry with "fail:"; the message is on the next line.
    return sum("fail: " in l for l in lines), sum("Scheduling: poll failed" in l for l in lines)


def all_read(s):
    return all(len(ledger(s, name)) >= files for name, (files, _) in expected.items()) and not shifts_missing(s)


agent = cloud = api = quiet = crashed = replayer = None
try:
    start_broker()
    start_postgres()
    # --- Run 1: killed hard part-way through the day, then started again ------------------------
    api = Api("api-run1")
    agent = Agent("1")
    # Watched closely (every 5 ms), so the kill lands while the rest of the day's files are being read.
    wait_for(lambda: agent.logged("POS file ") >= 1, 60, unless=agent.exited, step=0.005)
    alive(agent)
    killed_lines, killed_code = list(agent.lines), agent.kill()
    after_kill = saved()
    agent = Agent("1b")
    read_in = wait_for(lambda: all_read(saved()), 120, unless=agent.exited)
    alive(agent)
    sent_in = wait_for(lambda: saved().pending == 0, 60, unless=agent.exited)
    alive(agent)
    code = agent.stop()
    lines1 = killed_lines + agent.lines  # after it stopped: shutdown messages count too
    agent = None
    served1 = api.stop()
    api = None
    print(next((l.strip() for l in lines1 if "Connectors:" in l), "no 'Connectors:' line in the log"))
    print(next((l.strip() for l in lines1 if "Outbox outbox.db:" in l), "no 'Outbox' line in the log"))

    # A file counts as done only with its ledger entry. Events whose file has none were stored
    # without being marked done: what one transaction per read rules out.
    done = {(c, Path(p).name) for c, p, outcome in after_kill.files if outcome == "Processed"}
    files_total = sum(f for f, _ in expected.values())
    check("run 1: killed mid-read, no file's events were saved without its ledger entry",
          killed_code == -signal.SIGKILL and not after_kill.sources - done,
          f"SIGKILL once {len(done)} of {files_total} files were saved; "
          f"{len(after_kill.sources - done)} files had events but no ledger entry")
    check("run 1b: the restarted agent read everything and sent it", read_in is not None and sent_in is not None,
          f"{files_total} files and every shift in {read_in} s; nothing waiting {sent_in} s later")
    after1 = saved()
    for name, (_, event_type) in FEEDS.items():
        files, rows = expected[name]
        entries = ledger(after1, name)
        processed = [f for f, outcome in entries if outcome == "Processed"]
        check(f"run 1b: {name}: every file processed exactly once, across the kill",
              len(processed) == files == len(set(processed)), f"{len(entries)} ledger entries for {files} files")
        stored, quarantined = after1.counts[(name, event_type)], after1.counts[(name, "Quarantined")]
        check(f"run 1b: {name}: every row accounted for", stored + quarantined == rows,
              f"{stored:,} stored + {quarantined:,} quarantined = {rows:,} rows")
    api_versions = len(json.loads(shifts_file.read_text())["shifts"])
    versions = after1.counts[("Scheduling", "Shift")]
    check("run 1b: Scheduling: every shift stored once, none quarantined",
          not shifts_missing(after1) and versions == api_versions and not after1.counts[("Scheduling", "Quarantined")],
          f"{versions} versions stored, {api_versions} in the scheduling system")
    errors, failed = errors_and_failed_polls(lines1)
    check("run 1: retries rode out the API's faults; no poll failed",
          served1["429"] >= 1 and served1["503"] >= 1 and failed == 0 and errors == 0,
          f"429 x{served1['429']}, 503 x{served1['503']}, {failed} failed polls, {errors} errors")
    check("run 1b: stops cleanly on SIGTERM, like docker stop", code == 0, f"exit code {code}")

    # --- Run 2: a restart, then the API's link goes quiet for longer than the retries ------------
    api = Api("api-run2-before")
    agent = Agent("2")
    first_poll = wait_for(lambda: agent.logged("shift versions stored") >= 1, 60, unless=agent.exited)
    alive(agent)
    served2 = api.stop()
    api = None
    quiet = quiet_port()
    went_quiet = time.monotonic()

    # While the agent cannot reach the API, a call-out cancels a shift, stamped later than anything so far.
    doc = json.loads(shifts_file.read_text())
    next(s for s in doc["shifts"] if s["status"] == "scheduled").update(status="cancelled", updated_at="2026-11-23T15:30:00Z")
    shifts_file.write_text(json.dumps(doc))
    # Once a poll is stuck on the quiet link (its first attempt has timed out), the till resends an
    # export. Reading it now needs the agent to keep ticking during the hang; dropped any earlier,
    # it was read on the tick before the hang began, and a stalled agent passed (2026-11-27).
    stuck = wait_for(lambda: agent.logged("EventName: 'OnTimeout'") >= 1, 60, unless=agent.exited)
    alive(agent)
    resent = feeds / "pos" / "pos_resent.csv"
    shutil.copyfile(sorted((feeds / "pos").glob("*.csv"))[0], resent)

    file_read = poll_failed = None
    while time.monotonic() - went_quiet < 120 and (file_read is None or poll_failed is None) and not agent.exited():
        t = round(time.monotonic() - went_quiet, 1)
        if file_read is None and any(f == resent.name for f, _ in ledger(saved(), "POS")):
            file_read = t
        if poll_failed is None and agent.logged("Scheduling: poll failed"):
            poll_failed = t
        time.sleep(0.2)
    alive(agent)

    quiet.close()
    quiet = None
    api = Api("api-run2-after")  # a fresh process: every token it issued before is forgotten
    caught_up = wait_for(lambda: not shifts_missing(saved()), 60, unless=agent.exited)
    alive(agent)
    wait_for(lambda: saved().pending == 0, 60, unless=agent.exited)  # run 3 starts with nothing waiting
    alive(agent)
    code = agent.stop()
    lines2 = list(agent.lines)
    errors, failed = errors_and_failed_polls(lines2)
    agent = None
    served2 += api.stop()
    api = None

    check("run 2: the restarted agent polled the API before the outage", first_poll is not None, f"{first_poll} s after start")
    check("run 2: the outage was real: a poll got stuck, then failed", stuck is not None and poll_failed is not None,
          f"stuck {stuck} s and failed {poll_failed} s after the link went quiet")
    check("run 2: the till kept being read while the API hung", file_read is not None and poll_failed is not None
          and file_read < poll_failed, f"export resent once the poll was stuck, read {file_read} s in; "
          f"the API poll failed {poll_failed} s in")
    check("run 2: the only errors are the outage's failed polls", errors == failed, f"{errors} errors, {failed} failed polls")
    after2 = saved()
    new_entries = ledger(after2, "POS")[len(ledger(after1, "POS")):]
    check("run 2: the resent export was recognised, nothing stored again",
          [outcome for _, outcome in new_entries] == ["Duplicate"] and ledger(after2, "Cooler") == ledger(after1, "Cooler")
          and all(after2.counts[(n, t)] == after1.counts[(n, t)] for n in FEEDS for t in (FEEDS[n][1], "Quarantined")),
          f"new POS ledger entries: {[outcome for _, outcome in new_entries]}")
    check("run 2: the shift cancelled during the outage arrived once the API was back", caught_up is not None,
          f"{caught_up} s after it came back")
    check("run 2: exactly one new shift version", after2.counts[("Scheduling", "Shift")] == versions + 1,
          f"{versions} -> {after2.counts[('Scheduling', 'Shift')]} versions")
    check("run 2: the new API refused the old token, and the agent got a new one", served2["401"] >= 1,
          f"401 x{served2['401']}")
    check("run 2: stops cleanly on SIGTERM, like docker stop", code == 0, f"exit code {code}")

    # --- Run 2b: the till's own faults: a file left cut off mid-row, then a column renamed -----------
    agent = Agent("2b")
    # A till that stalls mid-row for longer than the agent waits: three rows and half a fourth, no
    # newline at the end. After UnterminatedAfterSeconds (10 s here) the agent stores the complete
    # rows and sets the cut row aside; before that, it reads nothing of it.
    half = feeds / "pos" / HALF_WRITTEN
    half_rows = [till_row(n) for n in range(50, 55)]
    cut = len(half_rows[3]) // 2
    half.write_text("\n".join([pos_header, *half_rows[:3], half_rows[3][:cut]]))
    stalled = time.monotonic()
    first_read = wait_for(lambda: any(f == HALF_WRITTEN for f, _ in ledger(saved(), "POS")), 60, unless=agent.exited)
    alive(agent)
    waited = round(time.monotonic() - stalled, 1)
    cut_events = [(t, p) for t, _, source, _, p in outbox_events().values() if source == HALF_WRITTEN]
    # The till wakes up, finishes the row, and writes one more.
    with half.open("a") as f:
        f.write(half_rows[3][cut:] + "\n" + half_rows[4] + "\n")
    finished = wait_for(lambda: sum(f == HALF_WRITTEN for f, _ in ledger(saved(), "POS")) >= 2, 60, unless=agent.exited)
    alive(agent)
    # A till update renames Price to UnitPrice: the agent refuses the file whole and guesses at nothing.
    renamed_rows = [till_row(n) for n in range(55, 58)]
    (feeds / "pos" / RENAMED).write_text("\n".join([pos_header.replace(",Price,", ",UnitPrice,"), *renamed_rows]) + "\n")
    refused_in = wait_for(lambda: (RENAMED, "Rejected") in ledger(saved(), "POS"), 60, unless=agent.exited)
    alive(agent)
    wait_for(lambda: saved().pending == 0, 60, unless=agent.exited)
    alive(agent)
    code2b = agent.stop()
    refusal = next((line for line in agent.lines if RENAMED in line and "Rejected" in line), "")
    agent = None
    refused_events = [(t, p) for t, _, source, _, p in outbox_events().values() if source == RENAMED]
    # The store's IT maps the new name in the agent's configuration and restarts it; nothing is resent.
    agent = RemappedAgent("2c")
    read_again = wait_for(lambda: (RENAMED, "Processed") in ledger(saved(), "POS"), 60, unless=agent.exited)
    alive(agent)
    wait_for(lambda: saved().pending == 0, 60, unless=agent.exited)  # run 3 starts with nothing waiting
    alive(agent)
    code2c = agent.stop()
    agent = None

    events2 = outbox_events().values()
    def from_file(name):
        return [(t, p) for t, _, source, _, p in events2 if source == name]
    def invoices(rows):
        return sorted(row.split(",")[0] for row in rows)
    def stored_invoices(events):
        return sorted(p["Invoice"] for t, p in events if t == "PosLine")
    half_events = from_file(HALF_WRITTEN)
    check("run 2b: a till file left cut off mid-row: read only after the wait, its complete rows stored, the cut row set aside",
          first_read is not None and waited >= 10 and Counter(t for t, _ in cut_events) == Counter(PosLine=3, Quarantined=1, FileReceived=1)
          and [p["Reason"] for t, p in cut_events if t == "Quarantined"] == [UNTERMINATED],
          f"read {waited} s after the till stalled: {dict(Counter(t for t, _ in cut_events))}")
    check("run 2b: the till finished the row: every row of the file stored once, the cut row marked resolved",
          finished is not None and stored_invoices(half_events) == invoices(half_rows)
          and Counter(t for t, _ in half_events) == Counter(PosLine=5, Quarantined=1, Resolved=1, FileReceived=2),
          f"{dict(Counter(t for t, _ in half_events))}")
    check("run 2b: a column renamed by a till update: the file refused whole, the column named, no row guessed at",
          refused_in is not None and [(t, p["Outcome"]) for t, p in refused_events] == [("FileReceived", "Rejected")]
          and "'Price'" in refusal and code2b == 0,
          f"{[(t, p['Outcome']) for t, p in refused_events]}; the agent's log: {refusal.split(': ', 1)[-1][:140]!r}")
    renamed = from_file(RENAMED)
    check("run 2c: the column mapped in configuration, the agent restarted: the refused file read, every row stored once",
          read_again is not None and Counter(t for t, _ in renamed) == Counter(PosLine=3, FileReceived=2)
          and stored_invoices(renamed) == invoices(renamed_rows) and code2c == 0,
          f"{dict(Counter(t for t, _ in renamed))}, read {read_again} s after the restart")

    # --- Run 3: Kafka goes away while the agent runs: refused, back, then quiet --------------------
    if azure is not None:
        # Event Hubs cannot be stopped or paused from here: run 3 runs only against a local broker.
        lines3 = []
    else:
        api = Api("api-run3")
        agent = Agent("3")
        # Something sent first, so the producer has a live connection when Kafka goes.
        read = export("pos_kafka_up.csv", 10)
        up = wait_for(lambda: read() and saved().pending == 0, 60, unless=agent.exited)
        alive(agent)

        broker("stop")
        refused = link()
        read_refused = wait_for(export("pos_kafka_refused.csv", 20), 60, unless=agent.exited)
        alive(agent)
        waiting_refused = saved().pending
        warned = wait_for(lambda: agent.logged("not acknowledged"), 60, unless=agent.exited)  # after its 30 s ack timeout
        alive(agent)
        broker("start")
        back = wait_for(broker_ready, 120)
        recovered = wait_for(lambda: saved().pending == 0 and agent.logged("Kafka: sending again after"), 90, unless=agent.exited)
        alive(agent)

        # Paused, Kafka takes the next batch into its socket and never answers. The agent dies with it on
        # the wire; Kafka writes it once it wakes, and the agent never heard.
        before = offsets()
        broker("pause")
        quiet_link = link()
        PAUSED_KILL, PAUSED_STOP = "pos_kafka_paused_kill.csv", "pos_kafka_paused_stop.csv"
        read_paused = wait_for(export(PAUSED_KILL, 30), 60, unless=agent.exited)
        alive(agent)
        time.sleep(2)  # the sender looks every second; this puts the batch well on the wire
        unsent_at_kill = saved().pending
        killed3_code = agent.kill()
        lines3 = list(agent.lines)
        broker("unpause")
        written_kill = written_after(before)
        after_kill3 = saved()

        agent = Agent("3b")
        resent = wait_for(lambda: saved().pending == 0, 60, unless=agent.exited)
        alive(agent)
        before = offsets()
        broker("pause")
        wait_for(export(PAUSED_STOP, 40), 60, unless=agent.exited)
        alive(agent)
        time.sleep(2)
        unsent_at_stop = saved().pending
        t = time.monotonic()
        stop_code = agent.stop()
        stop_seconds = round(time.monotonic() - t, 1)
        lines3 += agent.lines
        broker("unpause")
        written_stop = written_after(before)

        agent = Agent("3c")
        drained = wait_for(lambda: saved().pending == 0, 60, unless=agent.exited)
        alive(agent)
        code = agent.stop()
        lines3 += agent.lines
        errors, failed = errors_and_failed_polls(lines3)
        agent = None
        api.stop()
        api = None

        check("run 3: Kafka stopped: its port refused, the till was still read, its events waited",
              up is not None and refused == "refused" and read_refused is not None and waiting_refused >= 10,
              f"an export sent {up} s after start; then port {refused}, the next export read {read_refused} s after, "
              f"{waiting_refused} events waiting")
        check("run 3: the agent warned, then sent by itself once Kafka was back",
              warned is not None and back is not None and recovered is not None,
              f"warned {warned} s after; Kafka back {back} s after its start; all sent {recovered} s later, no restart")
        check("run 3: killed mid-send, Kafka paused: the batch on the wire reached Kafka, never marked sent",
              killed3_code == -signal.SIGKILL and quiet_link == "accepted" and read_paused is not None
              and 0 < written_kill <= unsent_at_kill == after_kill3.pending,
              f"port {quiet_link}; SIGKILL with {unsent_at_kill} events unacknowledged; Kafka wrote {written_kill} once it woke")
        check("run 3b: restarted, it sent again what Kafka never acknowledged", resent is not None, f"{resent} s after start")
        stopping = f"stopping; {unsent_at_stop} events waiting"
        check("run 3b: SIGTERM with Kafka paused and a batch in flight: exit 0 within Docker's 10 s",
              stop_code == 0 and stop_seconds < 10 and any(stopping in l for l in lines3),
              f"exit code {stop_code} after {stop_seconds} s, logged '{stopping}'; Kafka wrote {written_stop} of them once it woke")
        check("run 3c: everything sent; Kafka's outages were warnings, never errors", drained is not None and code == 0
              and errors == failed == 0, f"nothing waiting {drained} s after start; exit code {code}; {errors} errors")

    # --- What reached Kafka, read back from the topic --------------------------------------------
    after_all, events = saved(), outbox_events()
    if azure is None:
        everything = topic()  # every message: the events, and the agent's statuses (ADR 018)
        statuses = [e for _, e in everything if e["Type"] == STATUS]
        messages = [(k, e) for k, e in everything if e["Type"] != STATUS]
        kept = {}  # what a consumer keeping one message per key ends with
        for _, envelope in messages:
            kept.setdefault(envelope["Key"], envelope)
        repeats = Counter(e["Source"] for _, e in messages) - Counter(e["Source"] for e in kept.values())
        check("every event reached Kafka, keyed by its store; none waiting, none dead",
              kept.keys() == events.keys() and after_all.pending == 0 and after_all.dead == 0
              and all(key == "STORE-001" for key, _ in messages),
              f"{len(messages):,} messages for {len(events):,} events")
        check("a consumer keeping one per key has exactly the outbox's events; each repeat is a copy",
              all((e["Type"], e["Connector"], e["Source"], e["StoredAt"], e["Data"]) == events.get(k) for k, e in kept.items())
              and all(e == kept[e["Key"]] for _, e in messages)
              and repeats[PAUSED_KILL] == written_kill and repeats[PAUSED_STOP] == written_stop,
              f"{len(messages) - len(kept)} repeats, by file: {dict(repeats)}")
        made_up_files_arrived(kept, "Kafka")
        total, statuses_sent, repeats_sent = len(everything), len(statuses), len(messages) - len(kept)
    else:
        # Event Hubs' end offsets say how many messages it holds; what they were is read back from the
        # cloud after run 4. No statuses in runs 1-4, so every message past one per event is a repeat.
        total = offsets()
        statuses_sent, repeats_sent = 0, total - len(events)

    # --- Run 4: the cloud service reads the topic, is killed mid-batch, and restarts -------------
    cloud = Cloud("4")
    # Watched closely, so the kill lands with the next batch on its way and its first offsets not yet committed.
    wait_for(lambda: cloud.logged("Stored ") >= 1, 60, unless=cloud.exited, step=0.005)
    alive(cloud)
    cloud_killed = cloud.kill()
    lines4 = list(cloud.lines)
    # Event Hubs keeps a group's committed offsets but does not list Kafka's groups (ADR 019), so Kafka's
    # tools cannot read them there: run 4b's re-read and run 4c's restart show them instead.
    (_, held_at_kill), committed_at_kill = in_cloud(), committed() if azure is None else None
    cloud = Cloud("4b")
    # Kafka gives the partitions to the restarted consumer once the killed one's session times out
    # (SessionTimeoutMs, 30 s). Then the reading, at the link's speed: through Event Hubs the whole
    # catch-up took 44.3 s and 57.7 s, and once over 60 s (2026-12-03, 2026-12-05), so 120 s there.
    given = wait_for(lambda: cloud.logged("Kafka: reading partitions"), 60, unless=cloud.exited)
    alive(cloud)
    caught_up = wait_for(lambda: in_cloud()[1] >= total, 60 if azure is None else 120, unless=cloud.exited) \
        if given is not None else None
    alive(cloud)
    t = time.monotonic()
    cloud_code = cloud.stop()
    cloud_stop_seconds = round(time.monotonic() - t, 1)
    lines4b = list(cloud.lines)
    lines4 += lines4b
    cloud = None
    (held, accounted), end = in_cloud(), offsets()
    # Each batch logs "Stored N events; R repeats, A read again, J rejected".
    read_again = sum(int(n) for l in lines4b for n in re.findall(r"(\d+) read again", l))
    if azure is None:
        committed_end = committed()
    else:
        # Run 4c: restarted with the same group, it must be given nothing to read. A message read again writes
        # nothing, so the tables cannot show it; its batch's log line can (only a batch with messages logs one).
        # A fresh group read all 12,217 messages from Event Hubs in under 20 s (2026-12-03), so 20 s would show it.
        cloud = Cloud("4c")
        assigned = wait_for(lambda: cloud.logged("Kafka: reading partitions"), 60, unless=cloud.exited)
        alive(cloud)
        reread = wait_for(lambda: cloud.logged("Stored "), 20, unless=cloud.exited)
        alive(cloud)
        code4c = cloud.stop()
        lines4 += cloud.lines
        cloud = None
    cloud_errors = sum("fail: " in l for l in lines4)
    if azure is None:
        check("run 4: the cloud service, killed mid-batch, had stored more than Kafka had committed",
              cloud_killed == -signal.SIGKILL and held_at_kill > committed_at_kill,
              f"SIGKILL with {held_at_kill:,} messages stored and {committed_at_kill:,} committed")
    else:
        check("run 4: the cloud service, killed mid-batch, had stored messages it had not committed",
              cloud_killed == -signal.SIGKILL and 0 < read_again <= held_at_kill,
              f"SIGKILL with {held_at_kill:,} messages stored; run 4b read {read_again:,} of them again")
    check("run 4b: restarted, it read those again and stored nothing twice: the outbox's events, "
          "the topic's repeats, none rejected",
          caught_up is not None and sorted(held["keys"]) == sorted(events) and held["repeats"] == repeats_sent
          and held["rejected"] == 0 and held["statuses"] == statuses_sent and accounted == total
          and (azure is not None or read_again == held_at_kill - committed_at_kill),
          f"{len(held['keys']):,} events, {held['statuses']} agent statuses, {held['repeats']} repeats, {held['rejected']} rejected "
          f"for {total:,} messages; {read_again:,} read again; given its partitions {given} s after the restart, "
          f"caught up {caught_up} s later")
    if azure is None:
        check("run 4b: SIGTERM: exit 0 within 10 s, its offsets committed to the topic's end; no errors logged",
              cloud_code == 0 and cloud_stop_seconds < 10 and committed_end == end and cloud_errors == 0,
              f"exit code {cloud_code} after {cloud_stop_seconds} s; {committed_end:,} of {end:,} committed; {cloud_errors} errors")
    else:
        check("run 4b: SIGTERM: exit 0 within 10 s; run 4c: restarted with the same group, it read nothing again; no errors logged",
              cloud_code == 0 and cloud_stop_seconds < 10 and assigned is not None and reread is None and code4c == 0
              and cloud_errors == 0, f"exit code {cloud_code} after {cloud_stop_seconds} s; run 4c given its partitions "
              f"{assigned} s after start, then nothing read in 20 s; {cloud_errors} errors")
    if azure is not None:
        # --- What crossed Event Hubs, read back from the cloud's store --------------------------------
        ends, seen = end_offsets(), Counter(map(tuple, json.loads(sql(READ_OFFSETS))))
        check("Event Hubs: every message it holds was read and stored once, each offset of each partition in one table; "
              "none waiting or dead at the store",
              seen.keys() == {(p, o) for p, n in ends.items() for o in range(n)} and set(seen.values()) == {1}
              and after_all.pending == 0 and after_all.dead == 0,
              f"{sum(ends.values()):,} messages, by partition {ends}; each stored {set(seen.values())} time(s)")
        kept = {e["Key"]: e for e in json.loads(sql(READ_ENVELOPES))}
        differ = [k for k, e in kept.items() if k not in events or not same_event(e, events[k])]
        check("Event Hubs: the cloud holds exactly the outbox's events, content for content",
              kept.keys() == events.keys() and not differ, f"{len(kept):,} events in the cloud, {len(events):,} in the outbox; "
              f"{len(differ)} differ")
        made_up_files_arrived(kept, "Event Hubs and the cloud")

    # The service's own alerts, raised after each batch it stored: the day's two labelled incidents
    # must be among them. Seed 1 is a tuning seed, so this checks the path, not the score (ADR 014).
    truth = json.loads((root / "data/out/truth/2026-11-23/incidents.json").read_text())["incidents"]
    raised = json.loads(sql(READ_ALERTS))
    def utc(text):
        t = datetime.fromisoformat(text)
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    def found(i):
        if i["kind"] == "missing_export":
            return any(a["rule"] == "missing_export" and utc(a["from"]) == utc(i["started_at"]) for a in raised)
        return any(a["rule"] == "cooler_warm" and a["asset"] == i["asset_id"]
                   and utc(i["detectable_at"]) <= utc(a["at"]) <= utc(i["ended_at"]) + timedelta(minutes=120) for a in raised)
    # Besides those, exactly one alert for each till file with rows set aside (three made above, the
    # cut-off one included: rows were set aside when it was read) and one for the file not read.
    others = sorted((a["rule"], a["asset"]) for a in raised if a["rule"] not in ("cooler_warm", "missing_export"))
    # And no more missing exports than the day has: an agent status that moved the store's clock would add some.
    missing = sum(a["rule"] == "missing_export" for a in raised)
    check("run 4b: the cloud's own rules raised the day's labelled incidents, one alert per file with rows set aside, one for the file not read",
          len(truth) == 2 and all(found(i) for i in truth) and missing == sum(i["kind"] == "missing_export" for i in truth)
          and others == sorted(MADE_UP_ALERTS),
          f"{sum(map(found, truth))} of {len(truth)} labelled incidents alerted; {len(raised)} alerts in all: "
          + ", ".join(sorted(f"{a['rule']} {a['asset']}" for a in raised)))
    not_read = next((a["detail"] for a in raised if (a["rule"], a["asset"]) == ("file_not_read", RENAMED)), {})
    check("run 4b: the cloud's alert for the file not read gives the agent's reason, naming the renamed column",
          not_read.get("outcome") == "Rejected" and "'Price' (for UnitPrice) is not in the header" in (not_read.get("reason") or ""),
          f"{not_read.get('outcome')}: {(not_read.get('reason') or '')[:120]!r}")

    # --- Traces (ADR 020): one per read, from the file to the cloud's tables and the alerts ------
    traced = outbox_traces()
    reads = Counter(trace_id(tp) for t, _, _, tp in traced.values() if t == "FileReceived")  # one event per file read
    file_traces = {trace_id(tp) for _, c, _, tp in traced.values() if c in FEEDS}
    page_traces = {trace_id(tp) for _, c, _, tp in traced.values() if c == "Scheduling"}
    untraced = Counter(t for t, _, _, tp in traced.values() if trace_id(tp) is None)
    check("traces: every event the agent stored keeps the trace of the read that stored it: one trace per file read, "
          "the API's pages of shifts in traces of their own",
          traced and not untraced and set(reads.values()) == {1} and file_traces == set(reads)
          and page_traces and not page_traces & file_traces,
          f"{len(traced):,} events, {sum(untraced.values())} without a trace {dict(untraced) or ''}; "
          f"{len(reads)} file reads, {len(file_traces)} file traces; {len(page_traces)} traces of shift pages")
    stored_traces = json.loads(sql(READ_TRACES))
    moved = [k for k, tp in stored_traces.items() if k not in traced or trace_id(tp) is None
             or trace_id(tp) != trace_id(traced[k][3]) or span_id(tp) == span_id(traced[k][3])]
    check("traces: each event in the cloud is in its file's trace, under the cloud's span that stored it",
          stored_traces.keys() == traced.keys() and not moved,
          f"{len(stored_traces):,} events in the cloud, {len(moved)} outside their read's trace; "
          f"{len({span_id(tp) for tp in stored_traces.values()}):,} store spans in {len({trace_id(tp) for tp in stored_traces.values()}):,} traces")
    def evidence(a):
        """The cloud's traces of the events that can have raised an alert, by its rule (AlertRules.cs)."""
        if a["rule"] in ("rows_quarantined", "file_not_read"):  # the file's arrival event
            return {stored_traces.get(k) for k, (t, _, s, _) in traced.items() if t == "FileReceived" and s == a["asset"]}
        if a["rule"] == "cooler_warm":  # the reading that had been warm long enough
            return {stored_traces.get(k) for k, (t, _, _, _, d) in events.items()
                    if t == "SensorReading" and d["AssetId"] == a["asset"] and utc(d["OccurredAtUtc"]) == utc(a["at"])}
        return set(stored_traces.values())  # missing_export: the first event past the slot and its grace
    wrong = [f"{a['rule']} {a['asset']}" for a in raised if a["trace"] is None or a["trace"] not in evidence(a)]
    check("traces: each alert is in the trace of the event that raised it: a file's alert in that file's read, "
          "a cooler's in the reading that crossed the limit",
          raised and not wrong, f"{len(raised)} alerts, {len(wrong)} not: {', '.join(wrong) or 'none'}")
    till_trace = next((a["trace"] for a in raised if (a["rule"], a["asset"]) == ("rows_quarantined", BAD_QUOTE)), None)

    # --- Run 5: the same day replayed over time, as a store writes it ----------------------------
    # What run 4 raised for the day, less the alerts for the files made up above.
    made_up = set(MADE_UP_ALERTS)
    def key(a):
        return a["rule"], a["asset"], utc(a["from"]), utc(a["at"])
    day_alerts = sorted(key(a) for a in raised if (a["rule"], a["asset"]) not in made_up)
    day_rows = {folder: sum(f.read_bytes().count(b"\n") - 1 for f in (DAY_FEEDS / "STORE-001" / folder).glob("*.csv"))
                for folder in ("pos", "sensors")}
    day_exports = len(list((DAY_FEEDS / "STORE-001/pos").glob("*.csv")))
    sql("TRUNCATE events, repeats, rejected, alerts")
    if azure is None:  # Event Hubs' are made by the template; Kafka's tools cannot make them there
        made = kafka_tool("kafka-topics.sh", "--create", "--topic", REPLAY_TOPIC, "--partitions", "3", "--replication-factor", "1")
        if made.returncode:
            sys.exit(f"could not make the replay's topic:\n{made.stdout}{made.stderr}")

    replayer = Replayer()
    wait_for(lambda: replayer.lines or replayer.proc.poll() is not None, 30)  # the drop folders and the night are written
    agent, cloud = ReplayedAgent("5"), ReplayedCloud("5")
    first_seen = {}  # alert -> seconds after the replay began that PostgreSQL first held it

    def watch():
        for a in json.loads(sql(READ_ALERTS)):
            first_seen.setdefault(key(a), round(time.monotonic() - replayer.started, 1))
        return replayer.proc.poll() is not None

    wait_for(watch, 180, unless=lambda: agent.exited() or cloud.exited(), step=0.5)
    alive(agent)
    alive(cloud)
    replay_seconds = replayer.lines[-1][0] if replayer.lines else None
    outbox5 = state / "replay/outbox.db"

    def caught_up():
        s = saved(outbox5)
        return (s.counts[("POS", "PosLine")] == day_rows["pos"] and s.counts[("Cooler", "SensorReading")] == day_rows["sensors"]
                and s.pending == 0 and len(in_cloud()[0]["keys"]) == len(s.keys))

    caught = wait_for(lambda: (watch(), caught_up())[1], 60, unless=lambda: agent.exited() or cloud.exited())
    alive(agent)
    alive(cloud)
    wait_for(lambda: (watch(), set(first_seen) >= set(day_alerts))[1], 15)  # the last batch's rules
    # The agent's last word once the day is in: nothing waiting (it reports every 2 s).
    LAST_STATUS = ("SELECT coalesce(json_build_object('n', (SELECT count(*) FROM events WHERE type = 'AgentStatus'), "
                   "'timed', (SELECT count(*) FROM events WHERE type = 'AgentStatus' AND (data ? 'OccurredAtUtc' OR occurred_at IS NOT NULL)), "
                   "'last', (SELECT data FROM events WHERE type = 'AgentStatus' ORDER BY received_at DESC, key DESC LIMIT 1)), '{}')")
    said = wait_for(lambda: (json.loads(sql(LAST_STATUS)).get("last") or {}).get("Pending") == 0, 15)
    statuses5 = json.loads(sql(LAST_STATUS))
    last5 = statuses5.get("last") or {}
    s5 = saved(outbox5)
    code5 = (agent.stop(), cloud.stop())
    lines5 = agent.lines + cloud.lines
    agent = cloud = None
    held5 = in_cloud()[0]
    replayed_alerts = sorted(key(a) for a in json.loads(sql(READ_ALERTS)))
    grown = Counter(Path(path).name for connector, path, _ in s5.files if connector == "Cooler")
    check("run 5: the day replayed over time; the agent read every export once and each cooler log as it grew",
          replayer.proc.returncode == 0 and caught is not None and len(ledger(s5, "POS")) == day_exports
          and all(outcome == "Processed" for _, outcome in ledger(s5, "POS")) and len(grown) == 2 and min(grown.values()) > 2
          and s5.counts[("POS", "Quarantined")] == 0 and s5.counts[("Cooler", "Quarantined")] == 0 and s5.dead == 0,
          f"07:00 to midnight at {REPLAY_SPEED:,}x in {replay_seconds} s; {len(ledger(s5, 'POS'))} exports; cooler logs read "
          f"{', '.join(str(n) for n in sorted(grown.values()))} times as they grew; {day_rows['pos']:,} sales and "
          f"{day_rows['sensors']:,} readings, none quarantined; caught up {caught} s after the replay ended")
    check("run 5: the cloud stored every event once, as it arrived: the outbox's events, no repeats, none rejected",
          sorted(held5["keys"]) == sorted(s5.keys) and held5["repeats"] == 0 and held5["rejected"] == 0,
          f"{len(held5['keys']):,} events for {len(s5.keys):,} in the outbox; {held5['repeats']} repeats, {held5['rejected']} rejected")
    check("run 5: the cloud raised exactly the alerts of the day that arrived at once, each while the replay ran",
          replayed_alerts == day_alerts and replay_seconds is not None
          and all(first_seen.get(a, replay_seconds + 1) < replay_seconds for a in day_alerts),
          "; ".join(f"{r} {asset} (store {at:%H:%M}) at {first_seen.get((r, asset, f, at))} s" for r, asset, f, at in replayed_alerts)
          + f"; the replay ended at {replay_seconds} s")
    check("run 5: the agent's status reached the cloud every 2 s, never with an event time; its last said nothing waits",
          said is not None and statuses5.get("n", 0) >= 10 and statuses5.get("timed") == 0 and last5.get("Dead") == 0,
          f"{statuses5.get('n')} statuses, {statuses5.get('timed')} with an event time; the last: {last5.get('Pending')} waiting, "
          f"{last5.get('Dead')} given up; the alerts above match run 4's, which had none")
    check("run 5: agent and cloud stop cleanly on SIGTERM; no errors logged",
          code5 == (0, 0) and not any("fail: " in l for l in lines5), f"exit codes {code5}")
    # Every rules run logs how long it took (EventConsumer): the evidence for the 5 s a stop gives them.
    # Run 4b's first judged the whole day at once; run 5's, a day arriving over time. Run 5 stops on
    # SIGTERM, so each alert it raised has its own log line (run 4 was killed, its last lines lost).
    took = sorted(int(m) for l in lines4 + lines5 for m in re.findall(r"Alert rules for [^:]+: (\d+) ms", l))
    logged5 = sum("Alert raised: " in l for l in lines5)
    check("cloud: every rules run logged how long it took, each inside the 5 s a stop allows; each alert of run 5 logged once",
          bool(took) and took[-1] < 5000 and logged5 == len(replayed_alerts),
          f"{len(took)} runs in runs 4, 4b and 5: median {took[len(took) // 2] if took else '?'} ms, longest {took[-1] if took else '?'} ms; "
          f"run 5: {logged5} alerts logged, {len(replayed_alerts)} stored")

    logs = lines1 + lines2 + lines3 + lines4 + lines5
    hub_keys = [dict(part.split("=", 1) for part in azure[name].split(";") if "=" in part)[part_name]
                for name, part_name in (("EVENTHUBS_AGENT_CONNECTION", "SharedAccessKey"), ("EVENTHUBS_CLOUD_CONNECTION", "SharedAccessKey"),
                                        (TRACES, "InstrumentationKey"))] if azure else []
    check("logs never contain a staff ID, the secret, a database password" + (", an Event Hubs key or Application Insights' key" if azure else ""),
          not any("EMP-" in l or any(s in l for s in (secret, admin_password, ingest_password, reader_password, *hub_keys))
                  for l in logs), f"{len(logs)} log lines")
    if azure is not None:
        # --- Azure Monitor: the till file's trace, from its read to its alert (ADR 020) --------------
        # Application Insights shows spans minutes after they are sent; each process sent its last at its stop.
        seen, t = [], time.monotonic()
        def chained():
            seen[:] = app_insights(TRACE_SPANS.format(trace_id(till_trace))) or []
            return whole_chain(seen) is not None
        waited = wait_for(chained, 900, step=30) if trace_id(till_trace) else None
        chain = whole_chain(seen) or []
        roles = {(s["AppRoleName"], s["AppRoleInstance"]) for s in seen}
        check("Azure Monitor: the till file's trace, from reading the file to raising its alert, each span the child of the one before; "
              "the store and the service named, never this computer",
              waited is not None and len(chain[0]) == 1 and roles <= {("storebridge-edge-agent", "STORE-001"), ("storebridge-cloud", "consumer")},
              f"{BAD_QUOTE}: trace {trace_id(till_trace)}, " + " → ".join(f"{n} ×{len(c)}" for n, c in zip(CHAIN, chain))
              + f"; {len(seen)} spans, roles {sorted(roles)}; found {round(time.monotonic() - t)} s after the run")
    print(f"API answers: run 1 {dict(sorted(served1.items()))}; run 2 {dict(sorted(served2.items()))}")
except AgentDied as died:
    # One FAIL with the cause, rather than a FAIL for every check that needed a running agent.
    crashed = died.agent
    code = crashed.stop()
    check(f"run {crashed.run}: the {crashed.name} kept running", False,
          f"it exited by itself {died.after} s after starting, exit code {describe(code)}")
    print(f"      the end of its log (all of it in {state / f'{crashed.name}-run{crashed.run}.log'}):")
    for line in crashed.lines[-15:]:
        print(f"      | {line}")
finally:
    # Never leave a process or a container behind, even when a step above fails.
    for proc in (agent and agent.proc, cloud and cloud.proc, api and api.proc, replayer and replayer.proc):
        if proc and proc.poll() is None:
            proc.kill()
    if quiet:
        quiet.close()
    subprocess.run(["docker", "rm", "-f", "-v", KAFKA, POSTGRES], capture_output=True)
    shutil.rmtree(work, ignore_errors=True)

print(f"{sum(results)}/{len(results)} checks passed" + ("; stopped at the crash, the later checks were not run" if crashed else ""))
sys.exit(0 if results and all(results) else 1)
