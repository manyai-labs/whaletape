-- V69: Live Forward Shadow Paper-Trading for Wallet-Follow Strategy Baskets.

CREATE TABLE IF NOT EXISTS whale_shadow_strategy (
    id              BIGSERIAL PRIMARY KEY,
    owner           TEXT NOT NULL,
    name            TEXT NOT NULL,
    wallets         TEXT[] NOT NULL,
    mode            TEXT NOT NULL DEFAULT 'mirror',
    sizing          TEXT NOT NULL DEFAULT 'fixed_pct',
    size_value      DOUBLE PRECISION NOT NULL DEFAULT 20.0,
    leverage        DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    slippage_bps    DOUBLE PRECISION NOT NULL DEFAULT 5.0,
    fee_bps         DOUBLE PRECISION NOT NULL DEFAULT 4.5,
    stop_loss_pct   DOUBLE PRECISION,
    take_profit_pct DOUBLE PRECISION,
    coins           TEXT[] NOT NULL DEFAULT '{}',
    min_consensus   INTEGER NOT NULL DEFAULT 1,
    initial_capital DOUBLE PRECISION NOT NULL DEFAULT 10000.0,
    equity          DOUBLE PRECISION NOT NULL DEFAULT 10000.0,
    active          BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      BIGINT NOT NULL,
    updated_at      BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS whale_shadow_strategy_owner_idx
    ON whale_shadow_strategy (owner, active);

CREATE TABLE IF NOT EXISTS whale_shadow_trade (
    id              BIGSERIAL PRIMARY KEY,
    strategy_id     BIGINT NOT NULL REFERENCES whale_shadow_strategy(id) ON DELETE CASCADE,
    coin            TEXT NOT NULL,
    side            TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'open',
    opened_at       BIGINT NOT NULL,
    closed_at       BIGINT,
    entry_px        DOUBLE PRECISION NOT NULL,
    exit_px         DOUBLE PRECISION,
    notional_usd    DOUBLE PRECISION NOT NULL,
    margin_usd      DOUBLE PRECISION NOT NULL,
    fees_usd        DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    slippage_usd    DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    net_pnl_usd     DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    return_pct      DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    r_multiple      DOUBLE PRECISION,
    exit_reason     TEXT,
    source_wallets  TEXT[] NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS whale_shadow_trade_strat_idx
    ON whale_shadow_trade (strategy_id, opened_at DESC);

CREATE INDEX IF NOT EXISTS whale_shadow_trade_open_idx
    ON whale_shadow_trade (status)
    WHERE status = 'open';
