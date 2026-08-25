-- Stands in for a downstream service's own database. It is filled only by
-- consuming order.events, never by the order code.
--
-- The upsert that maintains it is keyed on order_id, so applying the same
-- event twice is a no-op. Delivery is at-least-once; this is what makes that
-- survivable without an inbox table.
CREATE TABLE IF NOT EXISTS order_projection (
    order_id     uuid        PRIMARY KEY,
    customer_id  text        NOT NULL,
    amount_cents bigint      NOT NULL,
    created_at   timestamptz NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now()
);
