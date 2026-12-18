-- V71: Phase 3 Whale Intelligence
-- 1. Shadow strategy Telegram notifications (`notify_telegram`)
-- 2. Smart Money Consensus Flips log (`whale_consensus_flip`)
-- 3. Dynamic Smart Money Cohorts (`cohort`, `cohort_coin`, `rebalance_hours`, `last_rebalanced_at`)
-- 4. Opt-In Micro-Capital Shadow-to-Live Promotion (`live_enabled`, `live_max_notional_usd`, `live_daily_loss_cap_usd`, `promoted_at`)

ALTER TABLE whale_shadow_strategy
    ADD COLUMN IF NOT EXISTS notify_telegram BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS cohort TEXT,
    ADD COLUMN IF NOT EXISTS cohort_coin TEXT,
    ADD COLUMN IF NOT EXISTS rebalance_hours INTEGER NOT NULL DEFAULT 24,
    ADD COLUMN IF NOT EXISTS last_rebalanced_at BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS live_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS live_max_notional_usd DOUBLE PRECISION NOT NULL DEFAULT 100.0,
    ADD COLUMN IF NOT EXISTS live_daily_loss_cap_usd DOUBLE PRECISION NOT NULL DEFAULT 50.0,
    ADD COLUMN IF NOT EXISTS promoted_at BIGINT;

CREATE TABLE IF NOT EXISTS whale_consensus_flip (
    id              BIGSERIAL PRIMARY KEY,
    at              BIGINT NOT NULL,
    coin            TEXT NOT NULL,
    direction       TEXT NOT NULL,
    wallet_count    INTEGER NOT NULL,
    total_usd       DOUBLE PRECISION NOT NULL,
    avg_smart_score DOUBLE PRECISION NOT NULL,
    wallets         TEXT[] NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS whale_consensus_flip_at_idx
    ON whale_consensus_flip (at DESC);
