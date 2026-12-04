-- Module 10: transactional outbox + saga.

-- Outbox: an event row is inserted in the SAME transaction as the business
-- change. A separate publisher ships rows to Kafka and stamps published_at.
CREATE TABLE outbox (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aggregate_id VARCHAR(64) NOT NULL,
    event_type   VARCHAR(64) NOT NULL,
    payload      TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
-- Partial index: the publisher only ever scans the unpublished tail.
CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Inventory for the saga: one abundant SKU, one scarce SKU to force a failure.
CREATE TABLE inventory (
    sku       VARCHAR(32) PRIMARY KEY,
    available INT NOT NULL
);
INSERT INTO inventory (sku, available) VALUES
    ('SKU-ABUNDANT', 1000),
    ('SKU-SCARCE', 1);
