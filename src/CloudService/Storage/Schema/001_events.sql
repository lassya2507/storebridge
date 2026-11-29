-- Schema version 1 (ADR 013). Applied by `CloudService migrate` as the database's admin, in one
-- transaction. Every Kafka message ends in exactly one of three tables: events, repeats, rejected.

-- The two roles the service logs in as. Their passwords are set by the migrate command from the
-- environment, never here. Roles belong to the whole server, so another database may have made them.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'storebridge_ingest') THEN
    CREATE ROLE storebridge_ingest NOLOGIN;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'storebridge_reader') THEN
    CREATE ROLE storebridge_reader NOLOGIN;
  END IF;
END $$;

-- The first copy of each event. Unique per store and key: a key alone would let one store's
-- message hide another store's event.
CREATE TABLE events (
  store_id        text        NOT NULL CHECK (store_id <> ''),
  key             text        NOT NULL CHECK (key <> ''),
  type            text        NOT NULL,
  connector       text        NOT NULL,
  source          text        NOT NULL,
  stored_at       timestamptz NOT NULL,  -- when the edge agent stored it
  occurred_at     timestamptz,           -- the event's own time (Data.OccurredAtUtc), when it has one
  data            jsonb       NOT NULL,
  message_sha256  bytea       NOT NULL,  -- of the Kafka message's value, exactly as received
  kafka_topic     text        NOT NULL,
  kafka_partition integer     NOT NULL,
  kafka_offset    bigint      NOT NULL,
  received_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, key),
  UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);

-- A later message identical to an event's first copy: the edge sent it again (ADR 011).
CREATE TABLE repeats (
  kafka_topic     text        NOT NULL,
  kafka_partition integer     NOT NULL,
  kafka_offset    bigint      NOT NULL,
  store_id        text        NOT NULL,
  key             text        NOT NULL,
  received_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset),
  FOREIGN KEY (store_id, key) REFERENCES events (store_id, key)
);

-- Every message that could not be stored as an event, whole, with the reason. Never dropped.
CREATE TABLE rejected (
  kafka_topic     text        NOT NULL,
  kafka_partition integer     NOT NULL,
  kafka_offset    bigint      NOT NULL,
  store_id        text,                  -- the message's Kafka key, when it is a valid store ID
  key             text,                  -- the envelope's Key, when it could be read
  reason          text        NOT NULL,
  message         bytea       NOT NULL,  -- the value as received (Kafka caps a message at 1 MB)
  message_sha256  bytea       NOT NULL,
  received_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);

-- Row-level security: PostgreSQL itself filters rows. FORCE makes it apply to the tables' owner
-- too; superusers always pass it, which is why the service never logs in as one.
ALTER TABLE events   ENABLE ROW LEVEL SECURITY;
ALTER TABLE events   FORCE ROW LEVEL SECURITY;
ALTER TABLE repeats  ENABLE ROW LEVEL SECURITY;
ALTER TABLE repeats  FORCE ROW LEVEL SECURITY;
ALTER TABLE rejected ENABLE ROW LEVEL SECURITY;
ALTER TABLE rejected FORCE ROW LEVEL SECURITY;

-- The consumer reads and adds every store's rows. It never changes or deletes one: no grant.
CREATE POLICY ingest_every_store ON events   TO storebridge_ingest USING (true) WITH CHECK (true);
CREATE POLICY ingest_every_store ON repeats  TO storebridge_ingest USING (true) WITH CHECK (true);
CREATE POLICY ingest_every_store ON rejected TO storebridge_ingest USING (true) WITH CHECK (true);
GRANT SELECT, INSERT ON events, repeats, rejected TO storebridge_ingest;

-- The API reads one store: the one set for its transaction (StoreScope). Nothing set gives NULL,
-- which equals nothing; set to '' after an earlier transaction, it matches no store either.
CREATE POLICY reader_one_store ON events   FOR SELECT TO storebridge_reader
  USING (store_id = current_setting('storebridge.store_id', true));
CREATE POLICY reader_one_store ON repeats  FOR SELECT TO storebridge_reader
  USING (store_id = current_setting('storebridge.store_id', true));
CREATE POLICY reader_one_store ON rejected FOR SELECT TO storebridge_reader
  USING (store_id = current_setting('storebridge.store_id', true));
GRANT SELECT ON events, repeats, rejected TO storebridge_reader;

-- Both check at startup that the schema is the one their code expects.
GRANT SELECT ON schema_version TO storebridge_ingest, storebridge_reader;
