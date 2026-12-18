//! Periodic PostgreSQL retention cleaner for high-volume telemetry tables.
//!
//! Keeps disk growth bounded on long-running VPS installs while guaranteeing:
//! - Open `whale_paper_trade` positions are NEVER deleted.
//! - Rows at or after active clean-slate epochs (`TRADOOR_PAPER_RISK_EPOCH_MS`,
//!   `TRADOOR_MM_EPOCH_MS`) are NEVER deleted.
//! - Retention windows are configurable via env vars with safe floors.

use std::time::Duration;

use tradoor_store::now_ms;

const DAY_MS: i64 = 86_400_000;
const STARTUP_DELAY: Duration = Duration::from_secs(10 * 60);
const RUN_EVERY: Duration = Duration::from_secs(6 * 3_600);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionConfig {
    /// Eval ledgers & closed paper trades (`whale_decision_eval`, `ai_trade_decision`,
    /// `news_event_eval`, `whale_alert`, closed `whale_paper_trade`).
    pub eval_days: i64,
    /// Raw news articles & unreferenced expired stories (`news_item`, `news_story`).
    pub news_days: i64,
    /// Paper market-making fill rows (`mm_fill`).
    pub mm_days: i64,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self { eval_days: 90, news_days: 30, mm_days: 60 }
    }
}

fn parse_days(var: &str, default: i64, min: i64, max: i64) -> i64 {
    std::env::var(var)
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .map(|v| v.clamp(min, max))
        .unwrap_or(default)
}

impl RetentionConfig {
    pub fn from_env() -> Self {
        let def = Self::default();
        Self {
            eval_days: parse_days("TRADOOR_DB_RETENTION_DAYS", def.eval_days, 7, 3650),
            news_days: parse_days("TRADOOR_NEWS_RETENTION_DAYS", def.news_days, 3, 3650),
            mm_days: parse_days("TRADOOR_MM_RETENTION_DAYS", def.mm_days, 7, 3650),
        }
    }
}

/// Compute the exclusive upper timestamp cutoff for pruning rows older than `days`,
/// clamped so rows at or after `epoch_ms` (when `> 0`) are never pruned.
pub fn effective_cutoff_ms(now: i64, days: i64, epoch_ms: i64) -> i64 {
    let age_cut = now.saturating_sub(days.max(1) * DAY_MS);
    if epoch_ms > 0 {
        age_cut.min(epoch_ms)
    } else {
        age_cut
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruneSummary {
    pub news_items: u64,
    pub news_stories: u64,
    pub news_evals: u64,
    pub decision_evals: u64,
    pub ai_decisions: u64,
    pub whale_alerts: u64,
    pub closed_paper_trades: u64,
    pub mm_fills: u64,
    pub position_snapshots: u64,
}

impl PruneSummary {
    pub fn total(&self) -> u64 {
        self.news_items
            + self.news_stories
            + self.news_evals
            + self.decision_evals
            + self.ai_decisions
            + self.whale_alerts
            + self.closed_paper_trades
            + self.mm_fills
            + self.position_snapshots
    }
}

/// Run one retention pass against `pool` using `cfg` and active strategy epochs.
pub async fn prune_once(
    pool: &deadpool_postgres::Pool,
    cfg: RetentionConfig,
    now: i64,
    paper_epoch_ms: i64,
    mm_epoch_ms: i64,
) -> anyhow::Result<PruneSummary> {
    let client = pool.get().await?;
    let eval_cut = effective_cutoff_ms(now, cfg.eval_days, paper_epoch_ms);
    let news_cut = effective_cutoff_ms(now, cfg.news_days, 0);
    let mm_cut = effective_cutoff_ms(now, cfg.mm_days, mm_epoch_ms);

    let mut s = PruneSummary::default();
    s.news_items = client
        .execute("DELETE FROM news_item WHERE fetched_at < $1", &[&news_cut])
        .await?;
    s.news_evals = client
        .execute("DELETE FROM news_event_eval WHERE at < $1", &[&eval_cut])
        .await?;
    s.news_stories = client
        .execute(
            "DELETE FROM news_story s
             WHERE s.last_seen_at < $1
               AND NOT EXISTS (SELECT 1 FROM news_item i WHERE i.story_id = s.id)
               AND NOT EXISTS (SELECT 1 FROM news_event_eval e WHERE e.story_id = s.id)",
            &[&news_cut],
        )
        .await?;
    s.decision_evals = client
        .execute("DELETE FROM whale_decision_eval WHERE at < $1", &[&eval_cut])
        .await?;
    s.ai_decisions = client
        .execute("DELETE FROM ai_trade_decision WHERE at < $1", &[&eval_cut])
        .await?;
    s.whale_alerts = client
        .execute("DELETE FROM whale_alert WHERE at < $1", &[&eval_cut])
        .await?;
    s.closed_paper_trades = client
        .execute(
            "DELETE FROM whale_paper_trade
             WHERE status <> 'open'
               AND COALESCE(exit_at, opened_at) < $1",
            &[&eval_cut],
        )
        .await?;
    s.mm_fills = client
        .execute("DELETE FROM mm_fill WHERE at < $1", &[&mm_cut])
        .await?;
    s.position_snapshots = client
        .execute("DELETE FROM whale_position_snapshot WHERE at < $1", &[&news_cut])
        .await?;
    Ok(s)
}

/// Spawn the background retention loop on the server's background DB pool.
pub fn spawn(pool: deadpool_postgres::Pool, mm_epoch_ms: i64) {
    let cfg = RetentionConfig::from_env();
    tracing::info!(
        eval_days = cfg.eval_days,
        news_days = cfg.news_days,
        mm_days = cfg.mm_days,
        "db retention cleaner scheduled"
    );
    tokio::spawn(async move {
        tokio::time::sleep(STARTUP_DELAY).await;
        let mut every = tokio::time::interval(RUN_EVERY);
        loop {
            every.tick().await;
            let paper_epoch = crate::paper_trades::paper_risk_epoch_ms();
            match prune_once(&pool, cfg, now_ms(), paper_epoch, mm_epoch_ms).await {
                Ok(summary) if summary.total() > 0 => {
                    tracing::info!(
                        news_items = summary.news_items,
                        news_stories = summary.news_stories,
                        news_evals = summary.news_evals,
                        decision_evals = summary.decision_evals,
                        ai_decisions = summary.ai_decisions,
                        whale_alerts = summary.whale_alerts,
                        closed_paper_trades = summary.closed_paper_trades,
                        mm_fills = summary.mm_fills,
                        position_snapshots = summary.position_snapshots,
                        "db retention pruned old rows"
                    );
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "db retention pass failed"),
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cutoff_respects_days_and_never_crosses_active_epoch() {
        let now = 2_000_000_000_000i64;
        // Without epoch: straightforward age cutoff.
        assert_eq!(effective_cutoff_ms(now, 30, 0), now - 30 * DAY_MS);
        // Active epoch newer than cutoff: age cutoff still wins (nothing post-epoch touched).
        let recent_epoch = now - 5 * DAY_MS;
        assert_eq!(effective_cutoff_ms(now, 30, recent_epoch), now - 30 * DAY_MS);
        // Active epoch older than age cutoff (e.g. long-running experiment > 30d): clamped to epoch so epoch rows stay intact.
        let old_epoch = now - 45 * DAY_MS;
        assert_eq!(effective_cutoff_ms(now, 30, old_epoch), old_epoch);
        // Minimum 1 day floor prevents deleting fresh data.
        assert_eq!(effective_cutoff_ms(now, 0, 0), now - DAY_MS);
    }

    #[test]
    fn default_config_has_sane_windows() {
        let cfg = RetentionConfig::default();
        assert_eq!(cfg.eval_days, 90);
        assert_eq!(cfg.news_days, 30);
        assert_eq!(cfg.mm_days, 60);
    }

    #[test]
    fn prune_summary_includes_position_snapshots() {
        let mut s = PruneSummary::default();
        s.position_snapshots = 42;
        assert_eq!(s.total(), 42);
    }
}
