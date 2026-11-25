-- Module 1: the consumer persists every payment event it reads here.
-- NOTE: event_id is NOT unique yet. That is deliberate.
-- In Module 6 (idempotency) we will add a UNIQUE constraint and watch
-- duplicate Kafka deliveries get rejected at the database level.

CREATE TABLE payment_events (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      UUID          NOT NULL,
    payment_id    VARCHAR(64)   NOT NULL,
    amount        NUMERIC(19,2) NOT NULL,
    currency      VARCHAR(3)    NOT NULL,
    status        VARCHAR(32)   NOT NULL,
    event_time    TIMESTAMPTZ   NOT NULL,
    -- Observability: which partition/offset did this record come from?
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    received_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX idx_payment_events_payment_id ON payment_events (payment_id);
