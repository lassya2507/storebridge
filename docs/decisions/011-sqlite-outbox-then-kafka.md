# 011 — A SQLite outbox on the edge agent, sent to Kafka

- **Date:** 2026-11-27
- **Status:** accepted; 4a (decisions 1–3) built 2026-11-27, 4b and 4c to come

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
4. **Sending:** a sender loop reads unsent events in order and produces them to Kafka with the
   idempotent producer (`acks=all`, `enable.idempotence=true`). It marks an event sent only after
   Kafka acknowledges it. The message key is the store ID, so one store's events stay in order on
   one partition. A crash between Kafka's acknowledgement and the mark sends that event again; the
   cloud consumer drops repeats by idempotency key (item 5). An event Kafka refuses for good (too
   large, say) is marked dead with its reason, counted and alerted on: the dead-letter queue. It
   never blocks the events behind it.
5. **Kafka locally:** one `apache/kafka:4.4.0` broker in Compose (KRaft mode, so no ZooKeeper),
   pinned by digest, heap capped to fit the memory budget [fill in once measured]. Azure Event
   Hubs' Kafka endpoint (Should tier) uses the same client code.
6. **Proof:** the real run kills the agent with `SIGKILL` mid-send and takes Kafka away, as a Wi-Fi
   drop would. It passes only if every event reaches Kafka and the consumer keeps exactly one per key.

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

**At 500 stores:** each store has its own outbox, so nothing here grows with the chain. The load
moves to Kafka partitions and the consumer (items 5 and the load test).
