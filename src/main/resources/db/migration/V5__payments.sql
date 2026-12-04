-- Module 8: the payment aggregate (distinct from payment_events, the event log).
-- Carries the lifecycle status plus the fields Modules 9 (reconciliation) and
-- 10 (outbox/saga) need: a STABLE idempotency_key for gateway calls and a
-- version column for optimistic fencing.
CREATE TABLE payments (
    payment_id      VARCHAR(64) PRIMARY KEY,
    idempotency_key VARCHAR(64) NOT NULL,          -- stable across retries/reconciliation
    amount          NUMERIC(19,2) NOT NULL,
    currency        VARCHAR(3)  NOT NULL,
    status          VARCHAR(32) NOT NULL,          -- PENDING, SUCCEEDED, FAILED, UNKNOWN, REFUND_INITIATED, REFUNDED
    gateway_ref     VARCHAR(64),
    version         INT         NOT NULL DEFAULT 0,-- fencing / optimistic lock
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Reconciliation (Module 9) scans for stale PENDING rows by updated_at.
CREATE INDEX idx_payments_status_updated ON payments (status, updated_at);
