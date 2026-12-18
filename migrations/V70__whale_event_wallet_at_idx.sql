-- V70: Time-ordered partial index on wallet-attributed whale events for multi-venue leaderboard queries.

CREATE INDEX IF NOT EXISTS whale_event_wallet_at_idx
    ON whale_event (at DESC)
    WHERE wallet IS NOT NULL;
