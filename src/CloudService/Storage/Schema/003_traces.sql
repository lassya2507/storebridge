-- Each event's and each alert's place in its trace (ADR 020): a W3C traceparent, null for rows
-- stored outside any trace. An event keeps the span that stored it; an alert, its evidence's. The
-- CHECK is the database's own guard: only the format the service writes is ever stored.
ALTER TABLE events ADD COLUMN trace text CHECK (trace ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$');
ALTER TABLE alerts ADD COLUMN trace text CHECK (trace ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$');
