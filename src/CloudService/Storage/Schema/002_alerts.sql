-- What the alert rules raised (ADR 014). Add-only, like the events: an alert is never changed or
-- deleted, and running a rule again finds its alert already there (the primary key).

CREATE TABLE alerts (
    store_id      text        NOT NULL CHECK (store_id <> ''),
    rule          text        NOT NULL,              -- cooler_warm, missing_export
    asset_id      text        NOT NULL,              -- the cooler, or pos-export
    evidence_from timestamptz NOT NULL,              -- the first warm reading, or the slot the file was due
    raised_at     timestamptz NOT NULL,              -- event time: the reading, or the store's clock, that raised it
    severity      text        NOT NULL,
    detail        jsonb       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(), -- wall clock: how long the pipeline took
    PRIMARY KEY (store_id, rule, asset_id, evidence_from)
);

ALTER TABLE alerts ENABLE ROW LEVEL SECURITY;
ALTER TABLE alerts FORCE ROW LEVEL SECURITY;
CREATE POLICY ingest_every_store ON alerts TO storebridge_ingest USING (true) WITH CHECK (true);
GRANT SELECT, INSERT ON alerts TO storebridge_ingest;
CREATE POLICY reader_one_store ON alerts FOR SELECT TO storebridge_reader
    USING (store_id = current_setting('storebridge.store_id', true));
GRANT SELECT ON alerts TO storebridge_reader;

-- The rules read one store's events of one type in time order.
CREATE INDEX events_store_type_time ON events (store_id, type, occurred_at);
