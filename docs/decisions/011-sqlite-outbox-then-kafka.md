# 011 — A SQLite outbox on the edge agent, sent to Kafka

- **Date:** 2026-11-27
- **Status:** accepted; 4a (decisions 1–3) built 2026-11-27, 4b (decisions 4–5) 2026-11-28, 4c
  (decision 6) 2026-11-29; what a quarantined row's content may be, 012

## Context

Before this, each feed appended to its own JSON Lines files, and nothing left the store PC. Item 4 sends
every event to the cloud. The store's internet drops, the PC can lose power, and the agent can be
killed mid-send. The rules: never lose an event, never duplicate one downstream, never drop bad
data silently. The container's filesystem is read-only except the state folder, and Docker on the
development Mac has about 4 GB of memory for everything, Kafka included.

## Decision

1. **One SQLite database per store, `outbox.db`, in the state folder.** It replaces the three
   pairs of JSON Lines files. One table holds every event (a POS line, a reading, a shift version, a
   quarantined row, a resolved row) in arrival order, each with its idempotency key, and the key is
   `UNIQUE`. A re-read file's rows or a shift the lookback returns again are refused by the
   database itself (`ON CONFLICT (key) DO NOTHING`), so the store PC keeps one copy of each. Not
   `INSERT OR IGNORE`: that also skips a row breaking any other rule, which would then vanish.
   The tables are `STRICT` (types enforced) and versioned in `PRAGMA user_version`; an outbox from
   a newer agent is refused. A separate `agent.lock` stops a second agent using the same folder.
   Since step 3 (2026-12-02) the database also refuses to change a stored event's key or content,
   or to delete one Kafka has not acknowledged (two triggers): only `sent_at` and `dead_reason`
   change, so the cloud's copy can always be checked against the store's.
2. **Durable on commit:** WAL (write-ahead log) mode with `synchronous=FULL`, which SQLite documents
   as durable "in WAL mode", while `NORMAL` "might roll back following a power loss". The bundled
   SQLite (3.53.4) already defaults to FULL (`DEFAULT_WAL_SYNCHRONOUS=2`); the agent sets it anyway,
   so another build cannot lower it, and logs the level SQLite reports. `temp_store=MEMORY`: this
   build puts temporary files on disk (`TEMP_STORE=1`), and the image's disk is read-only.
   **And only on a local disk:** the outbox opens only where the operating system reports a fixed
   disk (.NET's `DriveInfo`). On a network share SQLite's file locking "is buggy in many network
   filesystem implementations" and the database can be corrupted; in memory (tmpfs) the outbox is
   gone after a restart. Anything else stops the agent at startup, before it writes a byte, and the
   message names the filesystem.
3. **One transaction per read.** A file's records, its quarantined rows and its ledger entry are
   committed together, and so are an API page and the sync state. Either all of it is stored or
   none of it is. That moves the file ledgers and the scheduling state into the same database.
4. **Sending:** a sender runs beside the Worker, so a slow or absent Kafka never holds up reading.
   It takes the oldest unsent events, 500 at a time, and sends each as one JSON message, the outbox
   row in an envelope (`Version`, `Key`, `StoreId`, `Type`, `Connector`, `Source`, `StoredAt`,
   `Data`), through the idempotent producer (`acks=all`, `enable.idempotence=true`). It marks an
   event sent only once Kafka has acknowledged it. The message key is the store ID, so one store's
   events stay in order on one partition. A crash between the acknowledgement and the mark sends
   that event again; the cloud consumer drops repeats by key (item 5).
   **Dead letters:** only the agent's own checks condemn an event: a message over 1,000,000 bytes,
   or a stored payload that is not JSON. An error from Kafka can be about the whole batch, so it
   never dead-letters one event: nothing is marked, and the batch is tried again after a pause that
   doubles up to a minute, at random between half and all of it, so stores that lose the cloud
   together do not all retry in the same second. A dead letter stays in the outbox with its
   reason, and a notice (its key, type, size and reason, never its content) is sent in its place,
   so the cloud can count it and alert. It never blocks the events behind it.
5. **Kafka locally:** one `apache/kafka:4.4.0` broker in Compose (KRaft mode, so no ZooKeeper),
   pinned by digest (amd64 and arm64; the `latest` tag still pointed at 4.3.1). Heap 256 MiB and a
   768 MiB memory limit, from measurements (below). Locked down like the agent: non-root, read-only
   image (its settings folder in memory, its logs to standard output only), no capabilities, no
   ports. Topic auto-creation is off; `kafka-init` makes `store-events` (3 partitions) and exits,
   because the agent may only send. Azure Event Hubs' Kafka endpoint (Should tier) uses the same
   client code; Microsoft documents that it takes the idempotent producer.
6. **Proof:** the real run takes Kafka away twice while the agent runs. First stopped: its port
   refuses, as when the store's internet is down. Then paused: its port accepts and nothing
   answers, as with dead Wi-Fi behind a working router. With Kafka paused, the agent is killed
   with `SIGKILL` while a batch is on the wire, and later stopped with `SIGTERM` the same way. It
   passes only if:
   - every event reaches Kafka;
   - a consumer keeping one message per key ends with exactly the outbox's events, and every
     repeat is an identical copy;
   - the stop exits cleanly within Docker's 10 s.

## Alternatives considered

- **Keep JSON Lines plus a "sent up to here" offset file:** nothing enforces uniqueness, and the
  records, the ledger and the offset are three files that cannot change together, so every crash
  point needs its own replay logic.
- **Send straight to Kafka, no outbox:** a Wi-Fi drop would either stop the agent reading or lose
  events. The store must keep working offline.
- **A server on the store PC, a broker (Kafka, RabbitMQ) or a database (PostgreSQL, SQL Server
  Express):** one more service to run, patch, secure and monitor on a back-office PC. Database
  servers are built for many programs writing over a network; here one program writes to its own
  disk. SQLite is a library and one file, and its own checklist picks a server only for data across
  a network, many writers at once, or data heading for a terabyte
  (<https://www.sqlite.org/whentouse.html>). The cloud, where every store's events meet, uses
  PostgreSQL (item 5).
- **Refuse only what .NET calls a network share** (a deny list): sshfs reaches .NET as
  `fuse.sshfs`, which it does not recognise, so a network filesystem would get through, and memory
  too. **Or only write "use a local disk" in the install notes:** a store would find out from a
  corrupted database.
- **LiteDB or RocksDB:** fewer engineers know them. SQLite is on every phone, and Python reads it
  with the standard library, so the check scripts can too.
- **`synchronous=NORMAL`:** faster, but the last commits can vanish in a power cut.
- **Exactly-once end to end with Kafka transactions:** that covers Kafka-to-Kafka. From a local
  database it would still need an idempotent consumer, so at-least-once with keys gives the same
  result more simply.
- **Dead-letter whatever Kafka refuses:** librdkafka reports an event over its limit and a batch
  the broker refused with the same code (10, `MSG_SIZE_TOO_LARGE`), so good events in a refused
  batch would be condemned. The agent measures each message itself before sending it.
- **A dead-letter topic in Kafka:** Kafka has just refused the event, and a too-large one would be
  refused there too.
- **Kafka's default heap (1 GiB):** measured, its memory grows towards it; a quarter of Docker's
  memory on the development Mac, for one store's events.
- **A fault-injecting proxy (Toxiproxy) between the agent and Kafka:** one more container and
  tool. `docker stop` and `docker pause` give the two outages that matter, refused and quiet, on
  the real broker.
- **Flush the producer before closing it:** with Kafka gone, the flush waits out its whole timeout,
  past Docker's 10 s, for events already safe in the outbox (measured below, R4).
- **A short acknowledgement timeout in the real run, to save time:** a stop that waited for the
  batch in flight would then still end inside 10 s and pass. The run keeps the shipped 30 s.

## Why (the short version)

Store first, send later, and mark an event sent only when the broker confirms it. Unique keys make
every repeat harmless, at the store and in the cloud. One transaction per read means a crash leaves
either all of it or none of it.

## Real-life example

A card terminal when the shop's internet is down: it keeps taking payments and stores each one
locally ("store and forward"). It uploads the batch when the line is back, and the bank ignores
any payment it has already seen.

## Consequences

**Easier:** one file holds the store's whole backlog, so it can be inspected, counted, backed up
and replayed. Duplicates stop at the edge. The dashboard's "outbox depth" is one query.

**Measured** (2026-11-27, 4a):

- `OutboxTests`: a ledger entry the database refuses takes the file's events with it, and a sync
  state it refuses takes the page's shifts; nothing half-saved.
- `python3 -I tools/mutate.py "$PWD" outbox ledger connector scheduling worker options scheduling-setup`:
  64 injected bugs, 64 caught, 11 of them in the outbox (B1–B11).
- `python3 -I tools/run_agent.py "$PWD"`: **19/19**. Run 1 was killed with `SIGKILL` once 1 of 31
  files was saved; the restarted agent read the other 30 once each, and all 9,214 POS and 2,880
  cooler rows were stored once.
- With B2 (a file's events and its ledger entry in two transactions) put back, the real run still
  passed 3 of 3: the kill landed after 2–3 files each time, never in the milliseconds between the
  two commits. The unit test catches B2 every time. So the real run proves recovery from a hard
  kill; the transaction is proven by the test that fails part-way on purpose.
- `python3 -I tools/docker_check.py "$PWD"`: 17/17, WAL and `synchronous FULL` on the Docker volume.
- 2026-11-28, the disk check: `OutboxTests` refuse a network share, memory, an unrecognised and a
  removable filesystem with nothing written, and the real check refuses `/dev` (a memory
  filesystem). `mutate.py … outbox`: 15 bugs, 15 caught (B12–B15 new). `docker_check.py`: 18/18,
  the volume is `ext4 (Fixed)`, and the agent pointed at `/tmp` (tmpfs) stops with exit code 134 in
  0.6 s (that check needed ADR 007's decision 4). The real run: 19/19, `apfs (Fixed)`.

**Measured** (2026-11-28, 4b):

- Kafka's memory, before it went into Compose: the broker alone in its container, a second container
  sending 362-byte messages (the outbox's average) with `acks=all` and idempotence on; `docker stats`
  and the container's own `memory.peak` (which counts file cache too).

  | Heap | Limit | Idle | 1 store-day (12,112) | 10 store-days | Peak |
  | --- | --- | --- | --- | --- | --- |
  | 1 GiB (default) | none | 332.6 MiB | 410.2 MiB | 509.6 MiB | 562 MiB |
  | 256 MiB | none | 352.2 MiB | 402.9 MiB | 435.7 MiB | 491 MiB |
  | 256 MiB | 768 MiB | 309.9 MiB | 401.2 MiB | 417.1 MiB | 471 MiB, no out-of-memory kill |

  Throughput varied between identical runs (62,000 and 137,000 messages a second), so none is quoted.
- The image: 413.7 MB before Kafka; 567.2 MB with it, because SQLite's and Kafka's packages bring
  native libraries for 32 platforms; 366.3 MB published for its own platform only (arm64).
- `python3 -I tools/run_agent.py "$PWD"`: **22/22** at 13:14, 13:17 and 13:19 EST. Every one of
  12,151 events reached Kafka, 0 sent twice (the kill landed between batches), none dead. A first
  attempt at 13:10 failed before the agent started: its broker stopped 2 s after starting, and the
  cause was not captured. Eight starts in a row did not repeat it. The run's broker listened on a
  port in Linux's ephemeral range, which a connection made inside the container can be given as its
  own; it now listens on fixed ports below that range, and a failure shows the broker's errors.
- `python3 -I tools/docker_check.py "$PWD"`: **20/20** (13:30–13:33 EST, arm64). All 12,111 events
  in the topic once each, 73 s after start; a restart sent nothing again; Kafka non-root, read-only,
  no capabilities, capped at 768 MiB. Kafka after the day, over two runs: 378–523 MiB, peak 394–550
  MiB. The first run's read-only check failed: Alpine's `test -w` answers from the permission bits,
  not the read-only mount. It now tries a real write, which says "writable" on the same image
  without the lockdown.
- `python3 -I tools/mutate.py "$PWD" csv connector outbox sender kafka-setup scheduling options`:
  85 injected bugs, 85 caught; 29 new (K5–K8, B16–B24, S1–S9, Q1–Q6, H13), G2 turned round by 012.

**Measured** (2026-11-29, 4c):

- `python3 -I tools/run_agent.py "$PWD"`: **29/29** at 00:58, 01:19 and 01:22 EST (2 min 20 s to
  2 min 29 s each). The same each time:
  - **Kafka stopped:** its port refused. An export was read 3.7–4.0 s later, and its 10 events
    waited. The warning came 30.0–30.2 s after, the shipped acknowledgement timeout.
  - **Kafka back:** ready 3.1–3.3 s after `docker start`. Everything was sent 0.1 s later, with no
    restart.
  - **Killed with Kafka paused**, 10 events unacknowledged: Kafka wrote all 10 when it woke, and the
    restart sent them again 1.2–1.3 s after starting.
  - **Stopped with Kafka paused:** exit code 0 after 5.1–5.2 s.
  - **In the topic:** 12,211 messages for 12,191 events. The 20 repeats were exactly those two
    batches, each a copy of the first. No errors in run 3's logs.
- `python3 -I tools/mutate.py "$PWD" real-run-sender real-run-publisher`: 4 bugs put through the
  real run, 4 caught (01:03–01:19 EST). R1 (any answer from Kafka taken as an acknowledgement)
  lost the events sent while Kafka refused. R2 (a stop that waits for the batch in flight however
  long) and R4 (the producer flushed before it closes) failed the 10 s stop; R4 took 29.2 s. R3
  (the envelope stamped when sent) made repeats that were not copies. The unit tests also missed
  R3 until `OutboxSenderTests` checked the stored time (S10: survived the old test, caught by the
  new one).
- `python3 -I tools/docker_check.py "$PWD"`: 20/20 (01:24–01:27 EST), unchanged by 4c.

**Harder:** a native library (SQLite) in the image, and schema changes need a version number
(`PRAGMA user_version`) and a migration. The agent's image has no SQLite tools, so the container
check reads the outbox through a throwaway Python container. SQLite takes one writer at a time, so
the agent's writes take turns on its one connection. Accepting only a fixed disk also refuses a few
local filesystems .NET does not recognise (Linux's newer `ntfs3`, say) and FUSE ones it calls
network (`ntfs-3g`): the safe side, and the message names the filesystem. Windows is not run yet.
The ledger keeps every read of a growing file (a cooler log read once a minute adds an entry each
time), so it grows until retention prunes it. After the real run (one simulated
store-day and run 2's changes: 12,112 events, 32 ledger entries), `outbox.db` was 7.8 MB
(`ls -l data/agent-state/outbox.db`, 2026-11-28). How long sent events and ledger entries are
kept: [fill in].

The local broker keeps one copy, so `acks=all` there means one broker has the message, not that it
would survive that broker's disk; Event Hubs keeps copies. Repeats are not theoretical: a batch on
the wire when the agent stops can still be written, so the cloud's consumer must drop repeats by
key (item 5). A stop with Kafka gone spends 5 s of Docker's 10 waiting for the batch in flight;
anything added to shutdown must fit in the other 5. A batch tried again after a partial
failure can put an event behind later ones, so the cloud must order by each event's own time, not
by arrival. The image is built for one platform at a time. Kafka's image logs a CDS (class data
sharing) error at start, as the stock image does; the JVM carries on without it.

**At 500 stores:** each store has its own outbox, so nothing here grows with the chain. The load
moves to Kafka partitions and the consumer (items 5 and the load test).
