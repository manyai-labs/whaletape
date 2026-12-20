-- Phase 0/1 Market-Making Quant Upgrade:
-- 1. `mm_funding`: exact 8h perpetual funding cashflows per (strategy, symbol, settlement time),
--    keyed idempotently so restarts never double-count a funding event.
-- 2. `mm_fill.hawkes_exposed`: paired counterfactual A/B flag indicating whether the cross-venue
--    FAST_PERP + BTC Hawkes-Exp adverse-selection guard was firing against this fill's side
--    at `at - LATENCY_MS` (early enough to cancel on Binance).

CREATE TABLE IF NOT EXISTS mm_funding (
    id TEXT PRIMARY KEY,
    at BIGINT NOT NULL,
    strategy TEXT NOT NULL,
    symbol TEXT NOT NULL,
    pos DOUBLE PRECISION NOT NULL,
    mark_price DOUBLE PRECISION NOT NULL,
    rate DOUBLE PRECISION NOT NULL,
    payment_usd DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS mm_funding_at_idx ON mm_funding (at DESC);
CREATE INDEX IF NOT EXISTS mm_funding_bot_idx ON mm_funding (strategy, symbol, at DESC);

ALTER TABLE mm_fill
    ADD COLUMN IF NOT EXISTS hawkes_exposed BOOLEAN NOT NULL DEFAULT FALSE;
