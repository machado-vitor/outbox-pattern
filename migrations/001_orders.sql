-- The business table. Its rows and the outbox rows that announce them are
-- written in the same transaction, which is the whole point of the pattern.
CREATE TABLE IF NOT EXISTS orders (
    id           uuid        PRIMARY KEY,
    customer_id  text        NOT NULL,
    amount_cents bigint      NOT NULL CHECK (amount_cents > 0),
    created_at   timestamptz NOT NULL DEFAULT now()
);
