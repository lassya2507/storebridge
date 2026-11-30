# 013 — The cloud service: PostgreSQL, one row per Kafka message, offsets stored after the database commits

- **Date:** 2026-11-29
- **Status:** accepted 2026-11-29; built in 5a (versions checked, memory measured), 5b (decisions
  1, 2, 4), 5c (decisions 3, 5) and 5d (in Compose and the real run)

## Context

The edge agent sends at least once (ADR 011): a batch on the wire when the agent stops can be
written by Kafka and sent again after the restart. The real run puts 20 such repeats in the topic
on purpose, each an identical copy with the same `Key`. The cloud must store every event once,
never lose one, never drop bad data silently, and keep each store's events from every other
store. Docker on the development Mac has 3.8 GiB for everything, Kafka's 768 MiB included.

## Decision

1. **PostgreSQL 18, through Npgsql, with parameterized SQL.** `postgres:18.7-trixie`, pinned by
   digest (amd64 and arm64). The schema is numbered SQL files in the service, applied by its
   `migrate` command as the database's admin: one transaction, under an advisory lock, recorded in
   `schema_version`. Role passwords come from the environment, never from the SQL files. The
   running service never holds the admin password.
2. **Every Kafka message ends in exactly one of three tables**, each keyed so that reading a
   message again changes nothing:
   - `events`: the first copy of each event. Primary key `(store_id, key)`, inserted with
     `ON CONFLICT DO NOTHING`; the row keeps the SHA-256 of the message and its Kafka position.
   - `repeats`: a later copy whose SHA-256 matches, keyed by its Kafka position.
   - `rejected`: anything else, whole, with its reason, keyed by its Kafka position: not JSON, an
     unknown `Version`, a `StoreId` that differs from the message's Kafka key, the same key as an
     earlier event with different content, or a message PostgreSQL refuses.

   A message read again after a crash finds its own position already recorded. So messages read =
   `events` + `repeats` + `rejected`, exactly. The key is unique per store, not alone: a store's PC
   is untrusted, and with the key alone, store B sending a key store A used would hide A's event.
3. **Offsets: Kafka's automatic commit on, its automatic store off.** The consumer reads up to 500
   messages, stores them in one PostgreSQL transaction, and only after the commit calls
   `StoreOffset` for each. Every 5 s Kafka's client commits what was stored; `Close()` commits the
   rest on shutdown. A new consumer group starts from the oldest message (`earliest`).
   A database error that may be the batch's (a lost connection, a shutdown) is retried on the same
   batch, with nothing stored. One that may be a single message's (SQLSTATE class 22 or 54, data
   or size) makes the consumer try that batch one message per transaction; only a message
   PostgreSQL refuses on its own is rejected. One bad message costs one row.
4. **Row-level security (RLS), two roles.** `storebridge_ingest` (the consumer) may read and add
   rows for every store, never change or delete one. `storebridge_reader` (the dashboard's API,
   item 6) may only read, and PostgreSQL itself returns only rows whose `store_id` equals
   `storebridge.store_id`, set per transaction. Nothing set, or set to empty, returns nothing.
   Neither role owns the tables or is a superuser, the two kinds PostgreSQL lets past RLS; the
   tables have `FORCE ROW LEVEL SECURITY` too, so moving ownership cannot open them. The service
   refuses to start logged in as a superuser or a `BYPASSRLS` role, or on any schema but its own.
5. **One ASP.NET Core service, `src/CloudService`:** the consumer now, the API and SignalR (item 6)
   later. Its checks of the envelope: `Version` 1; `StoreId` equal to the Kafka key and to
   `Data.StoreId` when present; `StoreId` and `Key` 1–128 characters with no control characters;
   `Data` a JSON object; a JSON property named twice refused, so a message cannot carry two
   `StoreId`s.

## Alternatives considered

- **EF Core** (Microsoft's ORM): the two statements this rests on, `ON CONFLICT DO NOTHING` and
  setting the store for RLS, are raw SQL in EF Core too, so it adds a layer and a migrations tool
  without paying for itself. EF Core's PostgreSQL provider runs on Npgsql anyway.
- **Spark:** a cluster engine for jobs too big for one machine; it writes to PostgreSQL through a
  driver too (PostgreSQL's JDBC driver). One store-day is 12,191 events; 500 stores is about 70 a
  second on average (arithmetic, not measured), well within one PostgreSQL.
- **PostgreSQL 19.0:** released 2026-11-19. Azure's managed PostgreSQL has it in preview, East
  Asia only; 18 is generally available there, so local matches the cloud.
- **A separate "processed messages" (inbox) table:** a second write per event; it pays only when
  handling a message changes something outside this database.
- **A set of seen keys in memory or Redis:** lost on restart, and not in the insert's transaction.
- **Kafka's automatic store left on** (its default): the timer commits what was handed to the
  program, stored or not. A crash after that commit and before PostgreSQL's loses the batch.
- **Committing by hand after each batch:** also correct, but waits on Kafka every batch, and a
  crash almost never lands between the two commits, so the real run would not show a re-read.
- **Offsets kept in PostgreSQL**, in the events' transaction: saves re-reading one batch after a
  crash, but the edge's repeats sit at other offsets, so de-duplication by key is needed anyway.
- **Rejecting a whole batch PostgreSQL refuses:** good events would go with the bad one.
- **Schema in the image's `docker-entrypoint-initdb.d`:** runs only on an empty volume, so every
  later change needs another way in. **The service migrating itself at startup:** the process
  that runs all day would hold the password that passes RLS.

## Why (the short version)

The database decides what is new: one row per store and key, and a message read twice lands on
its own row. Kafka is told "done" only after the database has committed, so a crash re-reads and
never skips. PostgreSQL filters by store itself, so a forgotten `WHERE` cannot show one store
another's data.

## Real-life example

A warehouse clerk ticks the delivery note only once the boxes are on the shelf. If the clerk is
called away before ticking, the next one re-checks and finds the boxes there. A bank does the same
with a payment reference: seen before, ignored; seen before with a different amount, sent to a
person.

## Consequences

**Measured** (2026-11-29):

- PostgreSQL's memory before it goes into Compose: the pinned image alone, default settings, the
  real run's 12,191 events loaded by `COPY` into a table shaped like `events`, measured with
  `docker stats` and the container's `memory.peak` (which counts file cache):

  | Limit | Idle | 1 store-day (18 MB) | 10 store-days (102 MB) | Peak |
  | --- | --- | --- | --- | --- |
  | none | 50.3 MiB | 62.6 MiB | 150.4 MiB | 333.2 MiB |
  | 256 MiB | 26.1 MiB | 38.5 MiB | 124.9 MiB | 256.0 MiB, no out-of-memory kill |

  So 512 MiB in Compose (item 5d), measured again there.
- Versions, from NuGet's API, Microsoft's release metadata and postgresql.org: Npgsql 11.0.0
  (`net10.0`; published 2026-11-20, the newest stable), Confluent.Kafka 2.16.0 (newest stable, as
  the agent), Testcontainers.PostgreSql 4.17.0, .NET 10.0.15 (SDK 10.0.404, the newest patch),
  PostgreSQL 18.7 (supported until 2030-11-14).
- Tests: 48 for the cloud service, each against the pinned PostgreSQL (Testcontainers), 3.5–4.2 s
  for all 48 over five runs in a row (16:03 EST); `dotnet test` 242 in all (16:11 EST).
- `python3 -I tools/mutate.py "$PWD" cloud-envelope cloud-store cloud-schema cloud-schema-code
  cloud-consumer cloud-kafka cloud-setup` (16:05–16:10 EST): 33 bugs, 33 caught. Among them: the
  reader seeing every store (S1), RLS not forced (S2), the key unique on its own (S5), the store
  kept for the whole session on a pooled connection (C1), a batch marked done before it is stored
  (N1), Kafka's automatic store left on (K1). Not testable without a broker: the offset stored is
  the message's plus one; that bug goes through the real run (5d, below).
- In Compose (5d): `postgres` runs as its image's own user (uid 999) with no capabilities, a
  read-only image and 512 MiB; `cloud-migrate` sets the schema and exits; `cloud` logs in as
  `storebridge_ingest` and never gets the admin password. `python3 -I tools/docker_check.py "$PWD"`
  (18:06–18:10 EST): 24/24; 12,111 events for 12,111 messages; PostgreSQL 47.6 MiB after the day
  (peak 135 MiB), the cloud service 64.9 MiB (peak 72 MiB).
- Real run (5d): `python3 -I tools/run_agent.py "$PWD"` (18:02–18:06 EST): 32/32. The cloud
  service, killed with SIGKILL after its first batch, had 500 messages stored and 0 committed; the
  restart read those 500 again and PostgreSQL ended with the outbox's 12,191 events, the topic's 20
  repeats, 0 rejected, for 12,211 messages; on SIGTERM it exited 0 in 0.8 s with 12,211 of 12,211
  committed. `python3 -I tools/mutate.py "$PWD" real-run-consumer` (18:10–18:17 EST): the offset
  stored without `+ 1` left 12,210 committed, with `+ 2` 12,212; both caught.
- After a crash the restarted consumer waits for the dead one's Kafka session to end before it gets
  the partitions: 43 s after SIGKILL against 3 s after SIGTERM (`docker kill`/`docker stop`, then
  `docker start`, timed by `docker logs -t`, 18:18 EST). Kept: nothing is lost, the events wait in
  Kafka. Static group membership (`group.instance.id`) would remove the wait, at the cost of a
  stable, unique ID per replica.
- Two bugs the tests found while it was built: a refused message lost its store and key in
  `rejected`; and the consumer's loop, resumed by the fake clock on the test's thread, kept that
  thread and hung the run (fixed by `Task.Yield()` at each turn; N4 puts it back, and a test with
  a 60 s timeout catches it).

**Easier:** one query answers "was anything lost": messages read against the three tables.
Repeats and rejects are counted, not guessed.

**Harder:** the cloud's tests need Docker (Testcontainers starts the pinned PostgreSQL), in CI too.
Once the edge marks an event sent, Kafka holds the only copy until the cloud stores it; the running
broker keeps the topic 7 days with no size limit (`retention.ms=604800000`, `retention.bytes=-1`,
read by `docker_check.py`), so a consumer down longer loses events. A database outage longer than Kafka's `max.poll.interval.ms`
(300,000 ms) makes the consumer leave its group; it rejoins and re-reads, so nothing is lost.
PostgreSQL keeps microseconds; the edge's stored times have seven decimals, so `stored_at` is
rounded (the message's SHA-256 is of the exact bytes).

**At 500 stores:** about 6.1 million events a day (arithmetic). The `events` table will need
partitioning by time, and PostgreSQL requires a partitioned table's primary key to include the
partition column, so the `(store_id, key)` check would move to its own table then. Three
partitions let three consumers share the work.
