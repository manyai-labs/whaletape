//! Deterministic Market Regime Classifier ("Scout + Strategist") and Offline Post-Trade
//! Diagnostic Review ("Night Shift").
//!
//! Architecture boundary:
//! - **Hot path (zero LLM calls):** `classify_market_regime` deterministically labels any coin
//!   `calm`, `ranging`, `nervous`, or `free_fall` from real timestamped candles, realized
//!   volatility/ATR, 1h/4h/24h drawdown, cross-exchange 8h funding, and 1h liquidations, then
//!   maps directly to the validated `RegimePlaybook` in `TradingPolicy`.
//! - **Offline diagnostics (`build_nightly_review`):** reviews closed `whale_shadow_trade`
//!   history (up to 500 most recent trades per window), identifies fee/slippage drag, HFT lag
//!   decay, losing coins, and stop-out clusters, and writes ready-to-review Markdown proposals to
//!   `<data_dir>/reports/improvements.md` with `autoApplied = false` (NEVER mutates live rules).

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_core::format::format_turnover;
use tradoor_store::now_ms;

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::decisions::{require_operator_auth, require_strict_admin_auth};
use crate::limits;
use crate::trading_policy::{RegimePlaybook, TradingPolicy};
use crate::whale_hyperliquid::canonical_coin;
use crate::whale_wallet_backtest::CandlePoint;
use crate::whales::valid_coin;

const REGIME_CACHE_TTL: Duration = Duration::from_secs(30);
const MAX_REGIME_CACHE: usize = 64;
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;
const MAJOR_COINS: [&str; 3] = ["BTC", "ETH", "SOL"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketRegimeKind {
    Calm,
    Ranging,
    Nervous,
    FreeFall,
}

impl MarketRegimeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Calm => "calm",
            Self::Ranging => "ranging",
            Self::Nervous => "nervous",
            Self::FreeFall => "free_fall",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Calm => "CALM",
            Self::Ranging => "RANGING",
            Self::Nervous => "NERVOUS",
            Self::FreeFall => "FREE FALL",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RegimeMetrics {
    pub price: Option<f64>,
    pub ret_1h_pct: Option<f64>,
    pub ret_4h_pct: Option<f64>,
    pub drawdown_24h_pct: Option<f64>,
    pub atr_15m_pct: Option<f64>,
    pub range_24h_pct: Option<f64>,
    pub efficiency_24h: Option<f64>,
    pub funding_rate_8h: Option<f64>,
    pub liq_1h_usd: f64,
    pub long_liq_1h_usd: f64,
    pub data_source: &'static str,
    pub as_of_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketRegimeAssessment {
    pub coin: String,
    pub regime: MarketRegimeKind,
    pub label: &'static str,
    pub confidence: f64,
    pub reasons: Vec<String>,
    pub playbook: RegimePlaybook,
    pub metrics: RegimeMetrics,
}

#[derive(Debug, Clone, Default)]
pub struct RegimeInputs {
    pub candles_15m: Vec<CandlePoint>,
    pub latest_price: Option<f64>,
    pub funding_rate_8h: Option<f64>,
    pub long_liq_1h_usd: f64,
    pub short_liq_1h_usd: f64,
    pub as_of_ms: i64,
}

/// Pure, deterministic market-regime classifier over real timestamped candles + funding + liquidations.
pub fn classify_market_regime(
    coin: &str,
    inputs: &RegimeInputs,
    policy: &TradingPolicy,
) -> MarketRegimeAssessment {
    let coin = canonical_coin(coin);
    let mut candles = inputs.candles_15m.clone();
    candles.sort_by_key(|c| c.t);

    let last_px = inputs
        .latest_price
        .filter(|p| p.is_finite() && *p > 0.0)
        .or_else(|| candles.last().map(|c| c.c).filter(|p| p.is_finite() && *p > 0.0));
    let last_t = candles.last().map(|c| c.t).unwrap_or(inputs.as_of_ms);

    let ret_over_ms = |lookback_ms: i64| -> Option<f64> {
        let cur = last_px?;
        if candles.len() < 2 {
            return None;
        }
        let target_t = last_t.saturating_sub(lookback_ms);
        let idx = candles.partition_point(|c| c.t <= target_t);
        let base_c = if idx > 0 { &candles[idx - 1] } else { return None };
        let base = base_c.c;
        (base.is_finite() && base > 0.0).then(|| ((cur - base) / base) * 100.0)
    };

    let ret_1h_pct = ret_over_ms(HOUR_MS);
    let ret_4h_pct = ret_over_ms(4 * HOUR_MS);

    // Last 24h window by timestamp (strictly bounded & NaN-safe).
    let win_cutoff = last_t.saturating_sub(DAY_MS);
    let win_start = candles.partition_point(|c| c.t < win_cutoff);
    let win = &candles[win_start..];
    let (drawdown_24h_pct, range_24h_pct, atr_15m_pct, efficiency_24h) = if win.len() >= 4 {
        let mut hi = f64::NEG_INFINITY;
        let mut lo = f64::INFINITY;
        let mut atr_sum = 0.0;
        let mut atr_n = 0usize;
        let mut abs_path = 0.0;
        for i in 0..win.len() {
            let c = &win[i];
            if c.h.is_finite() && c.h > hi {
                hi = c.h;
            }
            if c.l.is_finite() && c.l < lo {
                lo = c.l;
            }
            if i > 0 {
                let prev_c = win[i - 1].c;
                if prev_c.is_finite()
                    && prev_c > 0.0
                    && c.c.is_finite()
                    && c.c > 0.0
                    && c.h.is_finite()
                    && c.l.is_finite()
                {
                    let tr = (c.h - c.l)
                        .max((c.h - prev_c).abs())
                        .max((c.l - prev_c).abs());
                    atr_sum += (tr / prev_c) * 100.0;
                    atr_n += 1;
                    abs_path += (c.c - prev_c).abs();
                }
            }
        }
        let cur = last_px.unwrap_or(win[win.len() - 1].c);
        let dd = (hi.is_finite() && hi > 0.0 && cur.is_finite())
            .then(|| (((hi - cur).max(0.0)) / hi) * 100.0);
        let rng = (hi.is_finite() && lo.is_finite() && lo > 0.0).then(|| ((hi - lo) / lo) * 100.0);
        let atr = (atr_n > 0).then(|| atr_sum / (atr_n as f64));
        let eff = if abs_path.is_finite() && abs_path > 1e-12 && win[0].c.is_finite() && cur.is_finite() {
            Some(((cur - win[0].c).abs() / abs_path).clamp(0.0, 1.0))
        } else {
            None
        };
        (dd, rng, atr, eff)
    } else {
        (None, None, None, None)
    };

    let liq_1h = (inputs.long_liq_1h_usd.max(0.0)) + (inputs.short_liq_1h_usd.max(0.0));
    let long_liq_1h = inputs.long_liq_1h_usd.max(0.0);
    let liq_scale = match coin.as_str() {
        "BTC" => 1.0,
        "ETH" => 0.7,
        "SOL" => 0.45,
        _ => 0.25,
    };

    let mut reasons = Vec::new();
    let r1 = ret_1h_pct.unwrap_or(0.0);
    let r4 = ret_4h_pct.unwrap_or(0.0);
    let dd24 = drawdown_24h_pct.unwrap_or(0.0);
    let atr = atr_15m_pct.unwrap_or(0.0);
    let rng = range_24h_pct.unwrap_or(0.0);
    let eff = efficiency_24h.unwrap_or(0.5);
    let fund = inputs.funding_rate_8h.unwrap_or(0.0);

    // 1. FREE FALL: sharp crash / cascade conditions (triggers new-entry pause).
    let mut ff_hits = 0u8;
    if r1 <= -3.5 {
        ff_hits += 2;
        reasons.push(format!("1h drop {r1:+.2}% (<= -3.5%)"));
    }
    if r4 <= -6.0 {
        ff_hits += 2;
        reasons.push(format!("4h drop {r4:+.2}% (<= -6.0%)"));
    }
    if dd24 >= 8.0 && r1 <= -1.0 {
        ff_hits += 2;
        reasons.push(format!("24h drawdown -{dd24:.2}% with active downside pressure"));
    }
    if long_liq_1h >= 15_000_000.0 * liq_scale && r1 <= -1.5 {
        ff_hits += 2;
        reasons.push(format!(
            "1h long liquidation cascade (${})",
            format_turnover(long_liq_1h)
        ));
    }

    // 2. NERVOUS: elevated realized vol, wide swing, funding extreme, or active liquidation turbulence.
    let mut nervous_hits = 0u8;
    if ff_hits < 2 {
        if atr >= 0.85 {
            nervous_hits += 2;
            reasons.push(format!("elevated 15m ATR {atr:.2}% (>= 0.85%)"));
        } else if atr >= 0.55 {
            nervous_hits += 1;
            reasons.push(format!("rising 15m ATR {atr:.2}%"));
        }
        if r1.abs() >= 1.8 {
            nervous_hits += 1;
            reasons.push(format!("fast 1h move {r1:+.2}%"));
        }
        if r4.abs() >= 3.5 || dd24 >= 5.0 {
            nervous_hits += 1;
            reasons.push(format!("4h move {r4:+.2}% / 24h DD -{dd24:.2}%"));
        }
        if fund.abs() >= 0.00035 {
            nervous_hits += 1;
            reasons.push(format!("crowded 8h funding {:+.3}%", fund * 100.0));
        }
        if liq_1h >= 5_000_000.0 * liq_scale {
            nervous_hits += 1;
            reasons.push(format!("1h liquidations ${}", format_turnover(liq_1h)));
        }
    }

    let (regime, confidence) = if ff_hits >= 2 {
        (MarketRegimeKind::FreeFall, (0.70 + 0.07 * f64::from(ff_hits.min(4))).min(0.98))
    } else if nervous_hits >= 2 {
        (MarketRegimeKind::Nervous, (0.62 + 0.08 * f64::from(nervous_hits.min(4))).min(0.95))
    } else if win.len() >= 4 && (eff < 0.22 || (rng >= 1.5 && r4.abs() < 1.2 && atr >= 0.22)) {
        reasons.push(format!(
            "low directional efficiency {:.0}% across {:.2}% 24h range (chop/mean-reversion)",
            eff * 100.0,
            rng
        ));
        (MarketRegimeKind::Ranging, 0.72)
    } else {
        if reasons.is_empty() {
            if let Some(a) = atr_15m_pct {
                reasons.push(format!(
                    "contained 15m ATR {a:.2}%, 24h range {:.2}%, normal funding/liquidations",
                    rng
                ));
            } else {
                reasons.push("no volatility or liquidation stress detected (baseline calm)".into());
            }
        }
        (MarketRegimeKind::Calm, if win.len() >= 4 { 0.80 } else { 0.50 })
    };

    let playbook = policy.playbook_for(regime.as_str()).clone();
    let round2 = |v: Option<f64>| v.filter(|x| x.is_finite()).map(|x| (x * 100.0).round() / 100.0);
    MarketRegimeAssessment {
        coin,
        regime,
        label: regime.label(),
        confidence: (confidence * 100.0).round() / 100.0,
        reasons,
        playbook,
        metrics: RegimeMetrics {
            price: last_px,
            ret_1h_pct: round2(ret_1h_pct),
            ret_4h_pct: round2(ret_4h_pct),
            drawdown_24h_pct: round2(drawdown_24h_pct),
            atr_15m_pct: round2(atr_15m_pct),
            range_24h_pct: round2(range_24h_pct),
            efficiency_24h: round2(efficiency_24h),
            funding_rate_8h: inputs.funding_rate_8h,
            liq_1h_usd: (liq_1h * 100.0).round() / 100.0,
            long_liq_1h_usd: (long_liq_1h * 100.0).round() / 100.0,
            data_source: if win.is_empty() { "live_cache" } else { "hyperliquid_15m_candles+funding+liqs" },
            as_of_ms: if inputs.as_of_ms > 0 { inputs.as_of_ms } else { now_ms() },
        },
    }
}

/// Lightweight cached wrapper around deterministic regime classification.
pub struct MarketRegimeService {
    cache: Mutex<HashMap<String, (Instant, MarketRegimeAssessment)>>,
}

impl MarketRegimeService {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            cache: Mutex::new(HashMap::new()),
        })
    }

    /// Synchronous read of the freshest cached regime (used by Shield on the hot path with zero I/O).
    pub fn cached_regime(&self, coin: &str) -> Option<MarketRegimeAssessment> {
        let key = canonical_coin(coin);
        let guard = self.cache.lock().ok()?;
        let (at, val) = guard.get(&key)?;
        (at.elapsed() < Duration::from_secs(180)).then(|| val.clone())
    }

    /// Evaluates and caches deterministic market regime for `coin` using real timestamped market data.
    pub async fn assess_coin(&self, state: &AppState, raw_coin: &str) -> MarketRegimeAssessment {
        let coin = canonical_coin(raw_coin);
        if let Ok(guard) = self.cache.lock()
            && let Some((at, val)) = guard.get(&coin)
            && at.elapsed() < REGIME_CACHE_TTL
        {
            return val.clone();
        }

        let now = now_ms();
        // Use 30s TTL so regime classification never serves 5-minute stale candle data during fast crashes.
        let candles_res = state
            .wallet_backtest
            .fetch_candles_with_ttl(&coin, 2, REGIME_CACHE_TTL)
            .await;
        let candles_ok = candles_res.as_ref().is_ok_and(|c| c.len() >= 4);
        let candles = candles_res.unwrap_or_default();
        let data_ts = candles.last().map(|c| c.t).unwrap_or(now);
        let latest_price = state
            .whales
            .as_ref()
            .and_then(|w| w.latest_price(&coin, now));
        let funding_rate_8h = state
            .funding
            .cached_summary(&coin)
            .await
            .map(|f| f.rate8h);
        let (long_liq_1h_usd, short_liq_1h_usd) = query_1h_liquidations(&state.pool, &coin, now - HOUR_MS).await;

        let assessment = classify_market_regime(
            &coin,
            &RegimeInputs {
                candles_15m: candles,
                latest_price,
                funding_rate_8h,
                long_liq_1h_usd,
                short_liq_1h_usd,
                as_of_ms: if latest_price.is_some() { now } else { data_ts },
            },
            &state.trading_policy.policy,
        );

        // NEVER cache a fallback `Calm` classification when candle upstream failed/returned empty!
        if candles_ok
            && let Ok(mut guard) = self.cache.lock()
        {
            if guard.len() >= MAX_REGIME_CACHE {
                guard.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(180));
                if guard.len() >= MAX_REGIME_CACHE
                    && let Some(oldest) = guard.iter().min_by_key(|(_, (at, _))| *at).map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest);
                }
            }
            guard.insert(coin, (Instant::now(), assessment.clone()));
        }
        assessment
    }

    /// Background 60s warmer keeping BTC/ETH/SOL + active live-shadow coin regimes warm for Shield.
    pub fn spawn_refresher(self: Arc<Self>, state: AppState) {
        tokio::spawn(async move {
            let mut iv = tokio::time::interval(Duration::from_secs(60));
            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                iv.tick().await;
                let _ = self.assess_majors(&state).await;
                // Also warm any explicit coin allowlist from active live-enabled shadow strategies.
                if let Ok(client) = state.work.get().await
                    && let Ok(rows) = client
                        .query(
                            "SELECT DISTINCT unnest(coins) FROM whale_shadow_strategy WHERE active = TRUE AND live_enabled = TRUE LIMIT 12",
                            &[],
                        )
                        .await
                {
                    for r in rows {
                        let coin: String = r.get(0);
                        if !MAJOR_COINS.iter().any(|m| m.eq_ignore_ascii_case(&coin)) {
                            let _ = self.assess_coin(&state, &coin).await;
                        }
                    }
                }
            }
        });
    }

    /// Evaluates the BTC/ETH/SOL basket in parallel and returns each coin + dominant (most stressed) regime.
    pub async fn assess_majors(&self, state: &AppState) -> (MarketRegimeKind, Vec<MarketRegimeAssessment>) {
        let (btc, eth, sol) = tokio::join!(
            self.assess_coin(state, MAJOR_COINS[0]),
            self.assess_coin(state, MAJOR_COINS[1]),
            self.assess_coin(state, MAJOR_COINS[2]),
        );
        let list = vec![btc, eth, sol];
        let dominant = list
            .iter()
            .map(|a| a.regime)
            .max_by_key(|r| match r {
                MarketRegimeKind::Calm => 0u8,
                MarketRegimeKind::Ranging => 1,
                MarketRegimeKind::Nervous => 2,
                MarketRegimeKind::FreeFall => 3,
            })
            .unwrap_or(MarketRegimeKind::Calm);
        (dominant, list)
    }
}

async fn query_1h_liquidations(pool: &deadpool_postgres::Pool, coin: &str, since_ms: i64) -> (f64, f64) {
    let Ok(client) = pool.get().await else { return (0.0, 0.0) };
    let Ok(rows) = client
        .query(
            "SELECT side, COALESCE(SUM(usd), 0.0)::DOUBLE PRECISION
             FROM whale_event
             WHERE coin = $1 AND at >= $2 AND kind = 'liquidation'
             GROUP BY side",
            &[&coin, &since_ms],
        )
        .await
    else {
        return (0.0, 0.0);
    };
    let mut long_liq = 0.0;
    let mut short_liq = 0.0;
    for r in rows {
        let side: String = r.get(0);
        let usd: f64 = r.get(1);
        if side.eq_ignore_ascii_case("sell") || side.eq_ignore_ascii_case("long") {
            long_liq += usd.max(0.0);
        } else {
            short_liq += usd.max(0.0);
        }
    }
    (long_liq, short_liq)
}

#[derive(Deserialize)]
pub struct RegimeQuery {
    pub coin: Option<String>,
}

/// `GET /api/whales/regime?coin=BTC` — deterministic market regime & active playbook (zero LLM calls, rate-limited).
pub async fn get_regime(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<RegimeQuery>,
) -> ApiResult<Json<Value>> {
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(limits::LONG_SHORT, &client_key) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many market regime requests; wait a moment".into(),
        ));
    }
    if let Some(raw) = q.coin.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let coin = canonical_coin(raw);
        if !valid_coin(&coin) {
            return Err(ApiError::bad_request("invalid coin symbol"));
        }
        let assessment = state.market_regime.assess_coin(&state, &coin).await;
        return Ok(Json(json!({
            "coin": assessment.coin,
            "regime": assessment.regime,
            "label": assessment.label,
            "confidence": assessment.confidence,
            "reasons": assessment.reasons,
            "playbook": assessment.playbook,
            "metrics": assessment.metrics,
        })));
    }
    let (dominant, coins) = state.market_regime.assess_majors(&state).await;
    Ok(Json(json!({
        "dominantRegime": dominant,
        "dominantLabel": dominant.label(),
        "dominantPlaybook": state.trading_policy.policy.playbook_for(dominant.as_str()),
        "coins": coins,
        "now": now_ms(),
    })))
}

// ---------------------------------------------------------------- Offline Nightly Post-Trade Diagnostics

#[derive(Debug, Clone)]
pub struct ClosedDiagnosticTrade {
    pub coin: String,
    pub side: String,
    pub source: String,
    pub opened_at: i64,
    pub closed_at: i64,
    pub notional_usd: f64,
    pub fees_usd: f64,
    pub slippage_usd: f64,
    pub net_pnl_usd: f64,
    pub r_multiple: Option<f64>,
    pub exit_reason: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewProposal {
    pub id: &'static str,
    pub severity: &'static str,
    pub finding: String,
    pub proposal: String,
    pub evidence: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NightlyReviewReport {
    pub generated_at: i64,
    pub window_hours: i64,
    pub auto_applied: bool,
    pub trade_count: usize,
    pub win_rate: f64,
    pub net_pnl_usd: f64,
    pub gross_pnl_usd: f64,
    pub total_fees_usd: f64,
    pub total_slippage_usd: f64,
    pub avg_hold_min: f64,
    pub shield_blocks_24h: usize,
    pub worst_coin: Option<String>,
    pub worst_coin_pnl_usd: Option<f64>,
    pub proposals: Vec<ReviewProposal>,
    pub markdown: String,
}

/// Pure deterministic post-trade analyzer: inspects real closed trades and produces
/// strictly read-only improvement proposals (NEVER mutates config or live strategies).
pub fn analyze_post_trade_diagnostics(
    trades: &[ClosedDiagnosticTrade],
    shield_blocks_24h: usize,
    window_hours: i64,
    now: i64,
) -> NightlyReviewReport {
    let trade_count = trades.len();
    let wins = trades.iter().filter(|t| t.net_pnl_usd > 0.0).count();
    let win_rate = if trade_count > 0 {
        (wins as f64) / (trade_count as f64)
    } else {
        0.0
    };
    let net_pnl: f64 = trades.iter().map(|t| t.net_pnl_usd).sum();
    let total_fees: f64 = trades.iter().map(|t| t.fees_usd.max(0.0)).sum();
    let total_slip: f64 = trades.iter().map(|t| t.slippage_usd.max(0.0)).sum();
    let gross_pnl = net_pnl + total_fees + total_slip;
    let total_vol: f64 = trades.iter().map(|t| t.notional_usd.max(0.0)).sum();
    let long_n = trades.iter().filter(|t| t.side.eq_ignore_ascii_case("long")).count();
    let r_vals: Vec<f64> = trades.iter().filter_map(|t| t.r_multiple.filter(|v| v.is_finite())).collect();
    let total_r: f64 = r_vals.iter().sum();
    let distinct_sources: usize = trades
        .iter()
        .map(|t| t.source.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len();
    let avg_hold_min = if trade_count > 0 {
        let sum_ms: f64 = trades
            .iter()
            .map(|t| (t.closed_at - t.opened_at).max(0) as f64)
            .sum();
        (sum_ms / (trade_count as f64)) / 60_000.0
    } else {
        0.0
    };

    let mut by_coin: HashMap<&str, (usize, f64)> = HashMap::new();
    let mut stop_outs = 0usize;
    let mut liq_outs = 0usize;
    for t in trades {
        let e = by_coin.entry(t.coin.as_str()).or_insert((0, 0.0));
        e.0 += 1;
        e.1 += t.net_pnl_usd;
        if t.exit_reason.eq_ignore_ascii_case("stop_loss") {
            stop_outs += 1;
        }
        if t.exit_reason.eq_ignore_ascii_case("liquidation") {
            liq_outs += 1;
        }
    }
    let worst = by_coin
        .iter()
        .filter(|(_, (_, pnl))| *pnl < 0.0)
        .min_by(|a, b| a.1.1.total_cmp(&b.1.1));
    let worst_coin = worst.map(|(c, _)| (*c).to_string());
    let worst_coin_pnl = worst.map(|(_, (_, pnl))| (*pnl * 100.0).round() / 100.0);

    let mut proposals = Vec::new();
    let total_cost = total_fees + total_slip;
    if trade_count >= 4 && gross_pnl > 0.0 && total_cost > gross_pnl * 0.25 {
        proposals.push(ReviewProposal {
            id: "fee_slippage_drag",
            severity: "high",
            finding: format!(
                "Execution friction (${:.2} fees + ${:.2} slip = ${:.2}) consumed {:.0}% of gross profit (${:.2}).",
                total_fees,
                total_slip,
                total_cost,
                (total_cost / gross_pnl) * 100.0,
                gross_pnl
            ),
            proposal: "Raise min_consensus by +1 or drop sub-15m churn wallets to reduce turnover before scaling size.".into(),
            evidence: format!("{trade_count} closed trades over {window_hours}h"),
        });
    }
    if trade_count >= 4 && avg_hold_min > 0.0 && avg_hold_min < 15.0 {
        proposals.push(ReviewProposal {
            id: "hft_lag_decay_risk",
            severity: "high",
            finding: format!("Average hold duration is {:.1}m (< 15m), signaling high-frequency copy-lag decay.", avg_hold_min),
            proposal: "Filter Smart Money Leaderboard by Copyability Score (SWING badge) and re-run Walk-Forward Exam at +1m/+5m lag.".into(),
            evidence: format!("avg_hold_min={avg_hold_min:.1}m across {trade_count} trades"),
        });
    }
    if liq_outs > 0 {
        proposals.push(ReviewProposal {
            id: "liquidation_hit",
            severity: "critical",
            finding: format!("{liq_outs} trade(s) hit simulated liquidation."),
            proposal: "Lower leverage <= 2x and enforce mandatory exchange-side Stop-Loss (1%–3%) on all shadow baskets.".into(),
            evidence: format!("liquidation_exits={liq_outs}"),
        });
    }
    if trade_count >= 5 && (stop_outs as f64) / (trade_count as f64) >= 0.55 {
        proposals.push(ReviewProposal {
            id: "stop_cluster_whipsaw",
            severity: "medium",
            finding: format!("{stop_outs}/{trade_count} ({:.0}%) trades exited via Stop-Loss.", (stop_outs as f64 / trade_count as f64) * 100.0),
            proposal: "Inspect regime transitions during those stop-outs; enable tighter sizeMult (0.5x) and +1 consensus during NERVOUS regime.".into(),
            evidence: format!("stop_outs={stop_outs}/{trade_count}"),
        });
    }
    if let Some((coin, (cnt, pnl))) = worst
        && *cnt >= 2
        && *pnl < -25.0
    {
        proposals.push(ReviewProposal {
            id: "coin_drag_outlier",
            severity: "medium",
            finding: format!("{coin} was the largest performance drag ({cnt} trades, -${:.2} net).", pnl.abs()),
            proposal: format!("Re-test basket excluding {coin} in the Walk-Forward Exam before keeping {coin} in the coin allowlist."),
            evidence: format!("coin={coin}, trades={cnt}, net_pnl={pnl:.2}"),
        });
    }
    if shield_blocks_24h >= 3 {
        proposals.push(ReviewProposal {
            id: "shield_blocks_elevated",
            severity: "medium",
            finding: format!("Shield blocked {shield_blocks_24h} execution attempts in the last 24h."),
            proposal: "Audit GET /api/live-exec/status shieldBlocks to confirm whether limits, stale feeds, or free-fall pauses fired as intended.".into(),
            evidence: format!("shield_blocks_24h={shield_blocks_24h}"),
        });
    }
    if proposals.is_empty() {
        proposals.push(ReviewProposal {
            id: "no_urgent_mutations",
            severity: "info",
            finding: if trade_count == 0 {
                format!("No closed shadow/paper trades in the last {window_hours}h.")
            } else {
                format!(
                    "No urgent execution or cost anomalies detected across {trade_count} trades (win {:.0}%, net {:+.2} USD).",
                    win_rate * 100.0,
                    net_pnl
                )
            },
            proposal: "Keep current policy unchanged; avoid curve-fitting single-day noise.".into(),
            evidence: format!("trades={trade_count}, shield_blocks_24h={shield_blocks_24h}"),
        });
    }

    let mut md = Vec::new();
    md.push("# WhaleTape Night Shift — Post-Trade Diagnostic Review".to_string());
    md.push(String::new());
    md.push(format!("- **Generated (UTC ms):** `{now}` | **Window:** last `{window_hours}h`"));
    md.push("- **Auto-Applied:** `false` (strictly read-only proposals — human approval required)".into());
    md.push(format!(
        "- **Scorecard:** `{trade_count}` closed trades ({long_n}L/{}S across `{distinct_sources}` source(s), vol `${}`) · Win Rate `{:.1}%` · Net `{:+.2} USD` ({:+.2}R) · Gross `{:+.2} USD` · Costs `-${:.2}` (fees `${:.2}`, slip `${:.2}`) · Avg Hold `{:.1}m`",
        trade_count.saturating_sub(long_n),
        format_turnover(total_vol),
        win_rate * 100.0,
        net_pnl,
        total_r,
        gross_pnl,
        total_cost,
        total_fees,
        total_slip,
        avg_hold_min
    ));
    md.push(format!("- **Shield Blocks (24h):** `{shield_blocks_24h}`"));
    md.push(String::new());
    md.push("## Ready-to-Review Proposals (Apply Nothing Automatically)".into());
    for (i, p) in proposals.iter().enumerate() {
        md.push(format!(
            "{}. **[{} · {}]** {}  \n   - *Proposal:* {}  \n   - *Evidence:* `{}`",
            i + 1,
            p.severity.to_ascii_uppercase(),
            p.id,
            p.finding,
            p.proposal,
            p.evidence
        ));
    }
    md.push(String::new());

    NightlyReviewReport {
        generated_at: now,
        window_hours,
        auto_applied: false,
        trade_count,
        win_rate: (win_rate * 1000.0).round() / 1000.0,
        net_pnl_usd: (net_pnl * 100.0).round() / 100.0,
        gross_pnl_usd: (gross_pnl * 100.0).round() / 100.0,
        total_fees_usd: (total_fees * 100.0).round() / 100.0,
        total_slippage_usd: (total_slip * 100.0).round() / 100.0,
        avg_hold_min: (avg_hold_min * 10.0).round() / 10.0,
        shield_blocks_24h,
        worst_coin,
        worst_coin_pnl_usd: worst_coin_pnl,
        proposals,
        markdown: md.join("\n"),
    }
}

/// Builds the Night Shift diagnostic report from real Postgres closed trades (`whale_shadow_trade`
/// scoped by `owner_filter`, plus `whale_paper_trade` for global operator view).
pub async fn build_nightly_review(
    state: &AppState,
    owner_filter: Option<&str>,
    window_hours: i64,
) -> NightlyReviewReport {
    let now = now_ms();
    let hours = window_hours.clamp(1, 24 * 30);
    let since = now - hours * HOUR_MS;
    let mut trades = Vec::new();

    if let Ok(client) = state.pool.get().await {
        let shadow_rows = match owner_filter {
            Some(own) => {
                client
                    .query(
                        "SELECT t.coin, t.side, s.name, t.opened_at, COALESCE(t.closed_at, t.opened_at),
                                t.notional_usd, t.fees_usd, t.slippage_usd, t.net_pnl_usd, t.r_multiple,
                                COALESCE(t.exit_reason, 'closed')
                         FROM whale_shadow_trade t
                         JOIN whale_shadow_strategy s ON s.id = t.strategy_id
                         WHERE s.owner = $1 AND t.status = 'closed' AND COALESCE(t.closed_at, t.opened_at) >= $2
                         ORDER BY t.closed_at DESC LIMIT 500",
                        &[&own, &since],
                    )
                    .await
                    .unwrap_or_default()
            }
            None => {
                client
                    .query(
                        "SELECT t.coin, t.side, s.name, t.opened_at, COALESCE(t.closed_at, t.opened_at),
                                t.notional_usd, t.fees_usd, t.slippage_usd, t.net_pnl_usd, t.r_multiple,
                                COALESCE(t.exit_reason, 'closed')
                         FROM whale_shadow_trade t
                         JOIN whale_shadow_strategy s ON s.id = t.strategy_id
                         WHERE t.status = 'closed' AND COALESCE(t.closed_at, t.opened_at) >= $1
                         ORDER BY t.closed_at DESC LIMIT 500",
                        &[&since],
                    )
                    .await
                    .unwrap_or_default()
            }
        };
        for r in shadow_rows {
            trades.push(ClosedDiagnosticTrade {
                coin: r.get(0),
                side: r.get(1),
                source: format!("shadow:{}", r.get::<_, String>(2)),
                opened_at: r.get(3),
                closed_at: r.get(4),
                notional_usd: r.get(5),
                fees_usd: r.get(6),
                slippage_usd: r.get(7),
                net_pnl_usd: r.get(8),
                r_multiple: r.get(9),
                exit_reason: r.get(10),
            });
        }
    }

    // Strictly scope global Shield block telemetry to admin/global reports (`owner_filter.is_none()`).
    let blocks_24h = if owner_filter.is_none() {
        state.live_exec.shield_blocks_since(now - DAY_MS).len()
    } else {
        0
    };
    analyze_post_trade_diagnostics(&trades, blocks_24h, hours, now)
}

/// Atomically writes `reports/improvements.md` inside `data_dir` (never modifies any strategy or policy).
/// Uses a unique temp file (`create_new`), `sync_all()`, and symlink checks.
pub fn write_improvements_report(data_dir: &Path, report: &NightlyReviewReport) -> std::io::Result<std::path::PathBuf> {
    let dir = data_dir.join("reports");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("improvements.md");
    if let Ok(meta) = std::fs::symlink_metadata(&path)
        && meta.file_type().is_symlink()
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "refusing to overwrite symlinked reports/improvements.md",
        ));
    }
    let tmp = dir.join(format!(".improvements.{}.{}.tmp", std::process::id(), now_ms()));
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)?;
    f.write_all(report.markdown.as_bytes())?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, &path)?;
    Ok(path)
}

/// Spawns the scheduled Night Shift task (default 02:00 UTC when `nightly_review.enabled == true`).
pub fn spawn_nightly_review(state: AppState) {
    let cfg = &state.trading_policy.policy.nightly_review;
    if !cfg.enabled {
        return;
    }
    let hour_utc = cfg.hour_utc.min(23);
    let write_md = cfg.write_markdown_report;
    tracing::info!(hour_utc, write_md, "night shift diagnostic review scheduled (read-only, auto_apply=false)");
    tokio::spawn(async move {
        let mut last_day: Option<i64> = None;
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
            let now = now_ms();
            let day = now.div_euclid(DAY_MS);
            let hour_now = (now.rem_euclid(DAY_MS) / HOUR_MS) as u32;
            if hour_now != hour_utc || last_day == Some(day) {
                continue;
            }
            last_day = Some(day);
            let report = build_nightly_review(&state, None, 24).await;
            if write_md {
                let root = state.data.root().to_path_buf();
                let rep_clone = report.clone();
                match tokio::task::spawn_blocking(move || write_improvements_report(&root, &rep_clone)).await {
                    Ok(Ok(path)) => tracing::info!(path = %path.display(), trades = report.trade_count, proposals = report.proposals.len(), "night shift improvements.md written"),
                    Ok(Err(e)) => tracing::warn!(error = %e, "failed to write night shift improvements.md"),
                    Err(e) => tracing::warn!(error = %e, "night shift write task panicked"),
                }
            }
        }
    });
}

#[derive(Deserialize)]
pub struct NightlyReviewQuery {
    pub hours: Option<i64>,
}

/// `GET /api/whales/nightly-review?hours=168` — tenant-scoped for browser owners, global for strict admin.
pub async fn get_nightly_review(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<NightlyReviewQuery>,
) -> ApiResult<Json<Value>> {
    let is_admin = require_strict_admin_auth(&state, &headers, "read global nightly review").is_ok();
    let owner_filter = if is_admin {
        None
    } else {
        require_operator_auth(&state, &headers, "read nightly post-trade review").await?;
        Some(owner(&headers)?)
    };
    let hours = q.hours.unwrap_or(168).clamp(1, 24 * 30);
    let report = build_nightly_review(&state, owner_filter.as_deref(), hours).await;
    let val = serde_json::to_value(report)
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, format!("serialize nightly review: {e}")))?;
    Ok(Json(val))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flat_candles(n: usize, px: f64, step_ms: i64) -> Vec<CandlePoint> {
        (0..n)
            .map(|i| CandlePoint {
                t: 1_700_000_000_000 + (i as i64) * step_ms,
                o: px,
                h: px * 1.001,
                l: px * 0.999,
                c: px,
            })
            .collect()
    }

    #[test]
    fn regime_classifier_separates_calm_ranging_nervous_and_free_fall() {
        let policy = TradingPolicy::default();

        // 1. Calm trend
        let mut calm_c = Vec::new();
        for i in 0..40 {
            let p = 100.0 + (i as f64) * 0.04;
            calm_c.push(CandlePoint { t: i * 900_000, o: p, h: p * 1.001, l: p * 0.999, c: p });
        }
        let calm = classify_market_regime(
            "BTC",
            &RegimeInputs { candles_15m: calm_c, latest_price: Some(101.56), as_of_ms: 1000, ..Default::default() },
            &policy,
        );
        assert_eq!(calm.regime, MarketRegimeKind::Calm);
        assert!(!calm.playbook.block_new_entries);
        assert_eq!(calm.playbook.size_mult, 1.0);

        // 2. Ranging chop (alternating +/-0.25% back and forth, near zero net efficiency, mild ATR ~0.4%)
        let mut chop_c = Vec::new();
        for i in 0..48 {
            let p = if i % 2 == 0 { 100.0 } else { 100.25 };
            chop_c.push(CandlePoint { t: i * 900_000, o: 100.0, h: 100.32, l: 99.92, c: p });
        }
        let ranging = classify_market_regime(
            "ETH",
            &RegimeInputs { candles_15m: chop_c, latest_price: Some(100.05), as_of_ms: 1000, ..Default::default() },
            &policy,
        );
        assert_eq!(ranging.regime, MarketRegimeKind::Ranging);
        assert_eq!(ranging.playbook.size_mult, 0.75);

        // 3. Nervous (high ATR + crowded funding)
        let mut nerv_c = Vec::new();
        for i in 0..32 {
            let p = if i % 2 == 0 { 100.0 } else { 101.2 };
            nerv_c.push(CandlePoint { t: i * 900_000, o: 100.0, h: p * 1.008, l: p * 0.992, c: p });
        }
        let nervous = classify_market_regime(
            "SOL",
            &RegimeInputs {
                candles_15m: nerv_c,
                latest_price: Some(101.0),
                funding_rate_8h: Some(0.0005),
                as_of_ms: 1000,
                ..Default::default()
            },
            &policy,
        );
        assert_eq!(nervous.regime, MarketRegimeKind::Nervous);
        assert_eq!(nervous.playbook.size_mult, 0.5);
        assert_eq!(nervous.playbook.extra_consensus, 1);

        // 4. Free Fall (-5% 1h drop + long liquidation cascade)
        let mut crash_c = flat_candles(24, 100.0, 900_000);
        crash_c.last_mut().unwrap().c = 94.5;
        crash_c.last_mut().unwrap().l = 94.0;
        let ff = classify_market_regime(
            "BTC",
            &RegimeInputs {
                candles_15m: crash_c,
                latest_price: Some(94.5),
                long_liq_1h_usd: 25_000_000.0,
                as_of_ms: 1000,
                ..Default::default()
            },
            &policy,
        );
        assert_eq!(ff.regime, MarketRegimeKind::FreeFall);
        assert!(ff.playbook.block_new_entries);
        assert_eq!(ff.playbook.size_mult, 0.0);
    }

    #[test]
    fn nightly_review_detects_fee_drag_hft_and_stop_clusters_without_auto_applying() {
        let trades: Vec<ClosedDiagnosticTrade> = (0..6)
            .map(|i| ClosedDiagnosticTrade {
                coin: if i < 4 { "SOL".into() } else { "BTC".into() },
                side: "long".into(),
                source: "shadow:Top 5".into(),
                opened_at: 1_700_000_000_000 + i * 600_000,
                closed_at: 1_700_000_000_000 + i * 600_000 + 300_000, // 5m hold (HFT!)
                notional_usd: 2_000.0,
                fees_usd: 4.0,
                slippage_usd: 3.0,
                net_pnl_usd: if i < 4 { -12.0 } else { 30.0 },
                r_multiple: Some(if i < 4 { -1.0 } else { 2.0 }),
                exit_reason: if i < 4 { "stop_loss".into() } else { "take_profit".into() },
            })
            .collect();
        let rep = analyze_post_trade_diagnostics(&trades, 4, 24, 1_700_010_000_000);
        assert!(!rep.auto_applied);
        assert!(rep.proposals.iter().any(|p| p.id == "fee_slippage_drag"));
        assert!(rep.proposals.iter().any(|p| p.id == "hft_lag_decay_risk"));
        assert!(rep.proposals.iter().any(|p| p.id == "stop_cluster_whipsaw"));
        assert!(rep.proposals.iter().any(|p| p.id == "coin_drag_outlier"));
        assert!(rep.proposals.iter().any(|p| p.id == "shield_blocks_elevated"));
        assert!(rep.markdown.contains("Auto-Applied:** `false`"));
    }
}
