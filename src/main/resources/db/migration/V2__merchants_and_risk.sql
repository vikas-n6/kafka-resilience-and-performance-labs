-- Module 3: database performance.
-- A large reference table that every consumed payment must look up (merchant
-- risk score). It is seeded with 500k rows and DELIBERATELY has NO index on
-- merchant_code, so a lookup is a sequential scan -> our baseline bottleneck.
-- V3 adds the index so we can measure the before/after.

CREATE TABLE merchants (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    merchant_code VARCHAR(16) NOT NULL,   -- intentionally NOT unique / NOT indexed yet
    name          VARCHAR(64) NOT NULL,
    risk_score    INT         NOT NULL,
    country       VARCHAR(2)  NOT NULL
);

INSERT INTO merchants (merchant_code, name, risk_score, country)
SELECT
    'M' || lpad(g::text, 7, '0'),
    'Merchant ' || g,
    (g % 100),
    (ARRAY['US','GB','IN','DE','SG'])[1 + (g % 5)]
FROM generate_series(1, 500000) AS g;

-- Payment events now carry the merchant and the risk score we resolved.
ALTER TABLE payment_events ADD COLUMN merchant_code VARCHAR(16);
ALTER TABLE payment_events ADD COLUMN risk_score    INT;

-- Throwaway table for the single-row-vs-batch INSERT experiment.
CREATE TABLE perf_sandbox (
    id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payload TEXT NOT NULL
);
