-- V71: Phase 3 Whale Intelligence
-- 1. Shadow strategy Telegram notifications (`notify_telegram`)
-- 2. Smart Money Consensus Flips log (`whale_consensus_flip`)
-- 3. Dynamic Smart Money Cohorts (`cohort`, `cohort_coin`, `rebalance_hours`, `last_rebalanced_at`)
-- 4. Opt-In Micro-Capital Shadow-to-Live Promotion (`live_enabled`, `live_mode`, `live_max_notional_usd`,
--    `live_daily_loss_cap_usd`, `promoted_at`) + per-trade live execution tracking on `whale_shadow_trade`.

ALTER TABLE whale_shadow_strategy
    ADD COLUMN IF NOT EXISTS notify_telegram BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS cohort TEXT,
    ADD COLUMN IF NOT EXISTS cohort_coin TEXT,
    ADD COLUMN IF NOT EXISTS rebalance_hours INTEGER NOT NULL DEFAULT 24 CHECK (rebalance_hours >= 1 AND rebalance_hours <= 168),
    ADD COLUMN IF NOT EXISTS last_rebalanced_at BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS live_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS live_mode TEXT,
    ADD COLUMN IF NOT EXISTS live_max_notional_usd DOUBLE PRECISION NOT NULL DEFAULT 100.0 CHECK (live_max_notional_usd > 0),
    ADD COLUMN IF NOT EXISTS live_daily_loss_cap_usd DOUBLE PRECISION NOT NULL DEFAULT 50.0 CHECK (live_daily_loss_cap_usd > 0),
    ADD COLUMN IF NOT EXISTS promoted_at BIGINT;

ALTER TABLE whale_shadow_trade
    ADD COLUMN IF NOT EXISTS live_submitted BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS live_notional_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    ADD COLUMN IF NOT EXISTS live_qty TEXT,
    ADD COLUMN IF NOT EXISTS live_stop_order_id TEXT;

CREATE TABLE IF NOT EXISTS whale_consensus_flip (
    id              BIGSERIAL PRIMARY KEY,
    at              BIGINT NOT NULL,
    coin            TEXT NOT NULL,
    direction       TEXT NOT NULL CHECK (direction IN ('long', 'short')),
    wallet_count    INTEGER NOT NULL CHECK (wallet_count >= 2),
    total_usd       DOUBLE PRECISION NOT NULL CHECK (total_usd >= 0),
    avg_smart_score DOUBLE PRECISION NOT NULL,
    wallets         TEXT[] NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS whale_consensus_flip_at_idx
    ON whale_consensus_flip (at DESC, id DESC);

CREATE INDEX IF NOT EXISTS whale_consensus_flip_coin_at_idx
    ON whale_consensus_flip (coin, at DESC, id DESC);
