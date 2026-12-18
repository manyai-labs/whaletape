-- Per-owner tracked wallet alert subscriptions (Telegram/Discord/Push)
-- and historical Hyperliquid whale position exposure snapshots.

CREATE TABLE IF NOT EXISTS whale_wallet_watch (
    owner       TEXT NOT NULL,
    wallet      TEXT NOT NULL,
    label       TEXT,
    min_usd     DOUBLE PRECISION NOT NULL DEFAULT 50000,
    notify      BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at  BIGINT NOT NULL,
    PRIMARY KEY (owner, wallet)
);

CREATE INDEX IF NOT EXISTS whale_wallet_watch_active_idx
    ON whale_wallet_watch (wallet) WHERE notify = TRUE;

CREATE TABLE IF NOT EXISTS whale_position_snapshot (
    id             BIGSERIAL PRIMARY KEY,
    wallet         TEXT NOT NULL,
    coin           TEXT NOT NULL,
    at             BIGINT NOT NULL,
    szi            DOUBLE PRECISION NOT NULL,
    notional_usd   DOUBLE PRECISION NOT NULL,
    entry_px       DOUBLE PRECISION NOT NULL,
    mark_px        DOUBLE PRECISION NOT NULL,
    liquidation_px DOUBLE PRECISION,
    leverage       DOUBLE PRECISION,
    unrealized_pnl DOUBLE PRECISION NOT NULL DEFAULT 0,
    account_value  DOUBLE PRECISION NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS whale_pos_snap_wallet_at_idx
    ON whale_position_snapshot (wallet, at DESC);
CREATE INDEX IF NOT EXISTS whale_pos_snap_coin_at_idx
    ON whale_position_snapshot (coin, at DESC);
CREATE INDEX IF NOT EXISTS whale_pos_snap_at_idx
    ON whale_position_snapshot (at DESC);
