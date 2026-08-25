-- The outbox. A row here is an event that has been decided but not yet
-- published: it holds the message exactly as it will appear on the topic,
-- not a pointer to state the relay would have to re-read later.
CREATE TABLE IF NOT EXISTS outbox (
    id           bigserial   PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,  -- stable across redelivery; the consumer's dedup key
    aggregate_id text        NOT NULL,         -- the Kafka partition key
    event_type   text        NOT NULL,
    payload      jsonb       NOT NULL,
    occurred_at  timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz                   -- NULL = still queued
);

-- The relay only ever reads unpublished rows, so only those are indexed.
-- The index stays small even after millions of published rows accumulate.
CREATE INDEX IF NOT EXISTS outbox_unpublished
    ON outbox (id)
    WHERE published_at IS NULL;
