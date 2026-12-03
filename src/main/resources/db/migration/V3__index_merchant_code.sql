-- Module 3: the fix for the missing-index bottleneck introduced in V2.
-- Turns the merchant_code lookup from a sequential scan over 500k rows into an
-- index scan. IF NOT EXISTS keeps this robust if the index was created manually
-- during a measurement run.
CREATE INDEX IF NOT EXISTS idx_merchants_merchant_code ON merchants (merchant_code);
