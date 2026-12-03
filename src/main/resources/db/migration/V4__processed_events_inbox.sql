-- Module 6: idempotency inbox.
-- The consumer registers an event_id here and performs its business write in the
-- SAME transaction. The PRIMARY KEY makes a replay a no-op (ON CONFLICT DO
-- NOTHING returns 0 rows), and a crash between register and business-write rolls
-- back BOTH, so redelivery reprocesses cleanly. This is the unique-constraint
-- enforcement that makes at-least-once safe.
CREATE TABLE processed_events (
    event_id       UUID PRIMARY KEY,
    consumer_group VARCHAR(64) NOT NULL DEFAULT 'payment-service',
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
