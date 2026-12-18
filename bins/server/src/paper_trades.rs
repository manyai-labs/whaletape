//! Phase 5.3 / Step 1: Directional & Event Shadow Paper-Trade Tracker with Honest Net-of-Cost R
//! and Global Cross-Track Risk Engine.
//!
//! Tracks all 4 directional paper strategies (`gate_alert`, `ai`, `news`, `news_only`) with:
//! - Binance VIP-0 cost-to-R deduction (`gross_r`, `fee_r`, `slippage_r`, `funding_r`, `net_r`)
//! - Global cross-track exposure & correlation caps (`gate_alert > news > ai`, `<= 1.0R`/coin,
//!   `1.0R / 0.50R / 0.25R` BTC+ETH+SOL correlated decay `<= 1.75R` net directional)
//! - AI shadow probation isolation (`TRADOOR_AI_LIVE_BUDGET`, default `false`): `ai` evaluates and grades
//!   paper trades with full VIP-0 costs at `risk_mult = 0.0` (`shadow_ai_probation`) without consuming
//!   `gate_alert`/`news` slots or portfolio daily/DD budgets; when promoted (`true`), enforces `0R`
//!   additive dedup vs `gate_alert` + rolling 30-trade calibration kill-switch + DD tiers
//! - `news_only` strict shadow isolation (`risk_mult = 0.0`, `shadow_do_not_deploy`)
//! - UTC daily loss stops + Grossman–Zhou stepped drawdown throttling with 50% recovery hysteresis
//! - Horizon & stop rules: `gate_alert`/`ai` `0.75%` (BTC/ETH) / `1.00%` (alts) min stop floor and
//!   `<= 1.50%` stop cap, `12h` expiry, pure `2R` limit TP; `news` `0.85%`/`1.20%` stop floor, `2h`
//!   expiry, 60% partial limit TP at `+1.0R` -> stop `+0.15R` -> remaining 40% at `+1.75R` or `2h` expiry.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use axum::extract::{Query, State};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_core::format::format_price;
use tradoor_store::now_ms;

use crate::api::{ApiError, ApiResult, AppState};
use crate::decisions::{humanize_archetype, DecisionBundle};
use crate::whale_brief::build_coin_brief;
use crate::whales::valid_coin;

pub const MIN_STOP_PCT_MAJOR: f64 = 0.0075; // 0.75% minimum stop distance for BTC/ETH
pub const MIN_STOP_PCT_ALT: f64 = 0.0100; // 1.00% minimum stop distance for alts (SOL, etc.)
pub const MAX_STOP_PCT: f64 = 0.0150; // 1.50% hard cap for gate_alert & ai (skip if > 1.50%)
const STRUCTURAL_SCAN_MAX_PCT: f64 = 0.0260; // inspect wider levels so >1.50% invalidations trigger skip
const DEFAULT_STOP_PCT: f64 = 0.0125; // 1.25% fallback when no structural level exists
const STOP_BUFFER_PCT: f64 = 0.0010; // 0.10% breathing buffer beyond structural level
pub const EXPIRY_MS: i64 = 12 * 3_600_000; // tightened 24h -> 12h for gate_alert & ai

/// Catalyst-tuned paper-trade defaults for `news` (2h horizon, raised stop floors) and `news_only`.
pub const NEWS_EXPIRY_MS: i64 = 2 * 3_600_000; // tightened 4h -> 2h
const NEWS_MIN_STOP_MAJOR: f64 = 0.0085; // 0.85% BTC/ETH floor (raised from 0.50%)
const NEWS_MAX_STOP_MAJOR: f64 = 0.0150; // 1.50%
const NEWS_DEFAULT_STOP_MAJOR: f64 = 0.0100; // 1.00%
const NEWS_MIN_STOP_ALT: f64 = 0.0120; // 1.20% alts (SOL, etc.) floor (raised from 0.80%)
const NEWS_MAX_STOP_ALT: f64 = 0.0180; // 1.80%
const NEWS_DEFAULT_STOP_ALT: f64 = 0.0140; // 1.40%

/// `news` 2-leg exit parameters: 60% passive limit TP at +1.0R -> move stop to +0.15R -> 40% at +1.75R / 2h.
pub const NEWS_PARTIAL_TP1_R: f64 = 1.0;
pub const NEWS_PARTIAL_FRAC: f64 = 0.60;
pub const NEWS_BE_STOP_R: f64 = 0.15;
pub const NEWS_RUNNER_TP2_R: f64 = 1.75;
/// Legacy/shadow `news_only` target multiples.
pub const NEWS_TP1_R: f64 = 1.5;
pub const NEWS_TP2_R: f64 = 2.5;

/// Binance VIP-0 cost model constants (expressed in percent, matching `risk_pct`).
pub const FEE_TAKER_PCT: f64 = 0.05; // 5 bp
pub const FEE_MAKER_PCT: f64 = 0.02; // 2 bp
pub const SLIP_NORMAL_PCT: f64 = 0.02; // 2 bp
pub const SLIP_NEWS_ONLY_ENTRY_PCT: f64 = 0.05; // 5 bp fast-tape entry slippage
pub const FUNDING_DEFAULT_8H_PCT: f64 = 0.01; // 1 bp per 8h slot when live funding unavailable
pub const EIGHT_H_MS: i64 = 8 * 3_600_000;
pub const DAY_MS: i64 = 24 * 3_600_000;

/// Global cross-track exposure & circuit-breaker constants.
pub const PER_COIN_CAP_R: f64 = 1.0;
pub const MAX_NET_DIR_R: f64 = 1.75; // 1.0 + 0.50 + 0.25 correlated major decay
pub const PORTFOLIO_DAILY_STOP_R: f64 = -2.0;
pub const GATE_DAILY_STOP_R: f64 = -2.0;
pub const AI_DAILY_STOP_R: f64 = -1.5;
pub const NEWS_DAILY_STOP_R: f64 = -1.5;
pub const NEWS_DAILY_MAX_LOSSES: usize = 2;
pub const AI_CALIBRATION_WINDOW: usize = 30;
pub const AI_CALIBRATION_MIN_SAMPLES: usize = 10;
pub const AI_CALIBRATION_MAX_GAP: f64 = 0.25;
pub const SHADOW_DO_NOT_DEPLOY: &str = "shadow_do_not_deploy";
pub const SHADOW_AI_PROBATION: &str = "shadow_ai_probation";
pub const SHADOW_PASSIVE_ABSORPTION: &str = "shadow_passive_absorption";
pub const SHADOW_MACRO_NEWS: &str = "shadow_macro_news";
/// Data-backed breakeven profit-lock on `gate_alert`/`ai`: once MFE hits +1.0R,
/// ratchet stop to +0.10R while keeping 100% size running to 2R limit TP.
pub const GATE_BE_TRIGGER_R: f64 = 1.0;
/// Lock stop at +0.20R (up from +0.10R) so VIP-0 taker entry + stop exit (~0.115R)
/// leaves every profit-locked reversal net-positive (~+0.08R).
pub const GATE_BE_LOCK_R: f64 = 0.20;
pub const DEFAULT_PAPER_EQUITY_USD: f64 = 10_000.0;

fn env_true(var: &str) -> bool {
    std::env::var(var)
        .ok()
        .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

/// Quarantine empirically negative-expectancy sub-regimes into shadow (`risk_mult = 0.0`)
/// unless explicitly opted back in via env override:
/// - `gate_alert` + `passive_absorption` (-18.70R net across 58 live trades; 25.9% WR)
/// - `news` + `macro` (26.8% unconfirmed / -0.83% 4h fade in live news eval)
pub fn shadow_quarantine_tag(source: &str, archetype_or_cat: Option<&str>, allow_override: bool) -> Option<&'static str> {
    if allow_override {
        return None;
    }
    let tag = archetype_or_cat.unwrap_or("").trim().to_ascii_lowercase();
    match (source, tag.as_str()) {
        ("gate_alert", "passive_absorption") => Some(SHADOW_PASSIVE_ABSORPTION),
        ("news", "macro") => Some(SHADOW_MACRO_NEWS),
        _ => None,
    }
}

pub fn paper_equity_usd() -> f64 {
    std::env::var("TRADOOR_PAPER_EQUITY_USD")
        .ok()
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(DEFAULT_PAPER_EQUITY_USD)
}

/// Stage-1 reference risk per 1R (in percent of starting equity) per directional track.
pub fn source_risk_per_r_pct(source: &str) -> f64 {
    match source {
        "gate_alert" => 0.40,
        "ai" => 0.25,
        "news" => 0.25,
        "news_only" => 0.20,
        _ => 0.40,
    }
}

const PORTFOLIO_DD_TIERS: &[(f64, f64)] = &[(4.0, 0.50), (8.0, 0.25), (12.0, 0.0)];
const GATE_DD_TIERS: &[(f64, f64)] = &[(4.0, 0.50), (8.0, 0.25), (12.0, 0.0)];
const AI_DD_TIERS: &[(f64, f64)] = &[(4.0, 0.50), (6.0, 0.0)];
const NEWS_DD_TIERS: &[(f64, f64)] = &[(3.5, 0.50), (6.0, 0.0)];
const HYSTERESIS_RECOVERY_FRAC: f64 = 0.50;

const EPS: f64 = 1e-9;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PaperTradeRow {
    pub id: i64,
    pub opened_at: i64,
    pub coin: String,
    pub side: String,
    pub source: String,
    pub entry_price: f64,
    pub stop_price: f64,
    pub target_2r: f64,
    pub target_3r: f64,
    pub risk_pct: f64,
    pub stop_reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archetype: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alert_p: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models_agreed: Option<bool>,
    pub status: String,
    pub high_price: f64,
    pub low_price: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_at: Option<i64>,
    /// Net-of-cost realized R (kept as `realizedR` for backwards-compatibility).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub realized_r: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gross_r: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub net_r: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_r: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_r: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slippage_r: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub funding_r: Option<f64>,
    pub risk_mult: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub risk_note: Option<String>,
    pub partial_tp_hit: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_tp_price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_tp_at: Option<i64>,
    pub partial_tp_frac: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_tp_r: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub story_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

impl PaperTradeRow {
    pub fn effective_net_r(&self) -> Option<f64> {
        self.net_r.or(self.realized_r)
    }

    pub fn effective_gross_r(&self) -> Option<f64> {
        self.gross_r.or(self.realized_r)
    }

    pub fn effective_cost_r(&self) -> Option<f64> {
        if let Some(c) = self.cost_r {
            return Some(c);
        }
        match (self.fee_r, self.slippage_r, self.funding_r) {
            (Some(f), Some(s), Some(fu)) => Some(f + s + fu),
            _ => match (self.gross_r, self.net_r) {
                (Some(g), Some(n)) => Some(g - n),
                _ => None,
            },
        }
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EquityPoint {
    pub at: i64,
    pub coin: String,
    pub side: String,
    pub status: String,
    pub realized_r: f64,
    pub gross_r: f64,
    pub net_r: f64,
    pub cum_r: f64,
    pub cum_gross_r: f64,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PaperReport {
    pub hours: i64,
    pub total_trades: usize,
    pub open_count: usize,
    pub closed_count: usize,
    pub wins: usize,
    pub losses: usize,
    pub tp2_hits: usize,
    pub tp3_hits: usize,
    pub tp1_be_hits: usize,
    pub stopped_hits: usize,
    pub expired_hits: usize,
    pub win_rate: Option<f64>,
    /// Honest net-of-cost total R (kept as `totalR` for backwards-compatibility).
    pub total_r: f64,
    pub expectancy_r: Option<f64>,
    pub profit_factor: Option<f64>,
    pub max_drawdown_r: f64,
    pub gross_total_r: f64,
    pub gross_expectancy_r: Option<f64>,
    pub gross_profit_factor: Option<f64>,
    pub gross_max_drawdown_r: f64,
    pub net_total_r: f64,
    pub net_expectancy_r: Option<f64>,
    pub avg_cost_r: Option<f64>,
    pub avg_fee_r: Option<f64>,
    pub avg_slippage_r: Option<f64>,
    pub avg_funding_r: Option<f64>,
    pub weighted_net_total_r: f64,
    pub starting_balance_usd: f64,
    pub ending_balance_usd: f64,
    pub pnl_usd: f64,
    pub return_pct: f64,
    pub risk_per_r_pct: f64,
    pub avg_risk_pct: Option<f64>,
    pub equity_curve: Vec<EquityPoint>,
}

// ---------------------------------------------------------------- Cost Model (Binance VIP-0)

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExitCostKind {
    /// Resting passive limit take-profit (`2 bp` maker fee, `0 bp` slippage).
    LimitTp,
    /// Stop-market, breakeven stop, or time-expiry market exit (`5 bp` taker fee, `2 bp` slippage).
    TakerExit,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TradeCostBreakdown {
    pub fee_pct: f64,
    pub slippage_pct: f64,
    pub funding_pct: f64,
    pub total_cost_pct: f64,
    pub fee_r: f64,
    pub slippage_r: f64,
    pub funding_r: f64,
    pub cost_r: f64,
    pub funding_slots: i64,
}

/// Count Binance 8h UTC funding settlements (`00:00`, `08:00`, `16:00 UTC`) crossed in `(opened_at, exit_at]`.
pub fn count_funding_slots(opened_at: i64, exit_at: i64) -> i64 {
    if exit_at <= opened_at {
        return 0;
    }
    (exit_at.div_euclid(EIGHT_H_MS) - opened_at.div_euclid(EIGHT_H_MS)).max(0)
}

/// Convert Binance VIP-0 fees, slippage, and 8h funding into R-multiples using the trade's `risk_pct`.
///
/// - Entry: taker `5 bp` (`0.05%`) + slippage (`5 bp` for fast-tape `news_only`, `2 bp` otherwise).
/// - Exit:
///   - `LimitTp`: maker `2 bp` (`0.02%`) + `0 bp` slippage.
///   - `TakerExit`: taker `5 bp` (`0.05%`) + `2 bp` (`0.02%`) slippage.
///   - If `partial_tp_frac > 0.0` (e.g. `0.60` on `news`), that fraction exited via `LimitTp`
///     and the remaining `1.0 - partial_tp_frac` exits via `exit_kind`.
/// - 8h funding: uses signed live `rate8h` (decimal, e.g. `0.0001` = `1 bp`, long pays positive / short
///   receives positive) when available, else conservative `1 bp` (`0.01%`) per 8h slot crossed.
#[allow(clippy::too_many_arguments)]
pub fn compute_trade_costs(
    source: &str,
    side: &str,
    risk_pct: f64,
    opened_at: i64,
    exit_at: i64,
    exit_kind: ExitCostKind,
    partial_tp_frac: f64,
    live_funding_rate8h: Option<f64>,
) -> TradeCostBreakdown {
    let entry_fee = FEE_TAKER_PCT;
    let entry_slip = if source == "news_only" { SLIP_NEWS_ONLY_ENTRY_PCT } else { SLIP_NORMAL_PCT };
    let p_frac = partial_tp_frac.clamp(0.0, 1.0);
    let rem_frac = 1.0 - p_frac;
    let (rem_fee, rem_slip) = match exit_kind {
        ExitCostKind::LimitTp => (FEE_MAKER_PCT, 0.0),
        ExitCostKind::TakerExit => (FEE_TAKER_PCT, SLIP_NORMAL_PCT),
    };
    let exit_fee = p_frac * FEE_MAKER_PCT + rem_frac * rem_fee;
    let exit_slip = rem_frac * rem_slip;

    let slots = count_funding_slots(opened_at, exit_at);
    let per_slot_pct = match live_funding_rate8h.filter(|r| r.is_finite()) {
        Some(rate8h) => {
            let pct = (rate8h * 100.0).clamp(-0.5, 0.5);
            if side == "short" { -pct } else { pct }
        }
        None => FUNDING_DEFAULT_8H_PCT,
    };
    let funding_pct = (slots as f64) * per_slot_pct;
    let fee_pct = entry_fee + exit_fee;
    let slippage_pct = entry_slip + exit_slip;
    let total_cost_pct = fee_pct + slippage_pct + funding_pct;

    let (fee_r, slippage_r, funding_r) = if risk_pct.is_finite() && risk_pct > 0.0 {
        (fee_pct / risk_pct, slippage_pct / risk_pct, funding_pct / risk_pct)
    } else {
        (0.0, 0.0, 0.0)
    };
    TradeCostBreakdown {
        fee_pct,
        slippage_pct,
        funding_pct,
        total_cost_pct,
        fee_r,
        slippage_r,
        funding_r,
        cost_r: fee_r + slippage_r + funding_r,
        funding_slots: slots,
    }
}

// ---------------------------------------------------------------- Cross-Track Risk Engine

pub fn is_major_coin(coin: &str) -> bool {
    let c = coin.trim();
    c.eq_ignore_ascii_case("BTC") || c.eq_ignore_ascii_case("ETH")
}

/// Minimum structural stop fraction for directional `gate_alert` / `ai` tracks:
/// `0.75%` for majors (`BTC`/`ETH`), `1.00%` for alts (`SOL`, etc.).
pub fn min_stop_pct_for_coin(coin: &str) -> f64 {
    if is_major_coin(coin) {
        MIN_STOP_PCT_MAJOR
    } else {
        MIN_STOP_PCT_ALT
    }
}

/// Priority ranking for live-eligible directional tracks: `gate_alert > news > ai`.
pub fn source_priority(source: &str) -> u8 {
    match source {
        "gate_alert" => 3,
        "news" => 2,
        "ai" => 1,
        _ => 0,
    }
}

pub fn is_live_eligible_for_budget(source: &str, ai_live_budget: bool) -> bool {
    match source {
        "gate_alert" | "news" => true,
        "ai" => ai_live_budget,
        _ => false,
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawdownState {
    pub current_dd_r: f64,
    pub max_dd_r: f64,
    pub trough_dd_r: f64,
    pub mult: f64,
    pub tier: String,
    pub tier_idx: usize,
}

fn tier_label(mult: f64) -> &'static str {
    if mult <= 0.0 {
        "killed"
    } else if mult <= 0.25 + EPS {
        "quartered"
    } else if mult <= 0.50 + EPS {
        "halved"
    } else {
        "normal"
    }
}

/// Replay chronological realized R values against Grossman–Zhou stepped drawdown tiers with
/// 50% recovery hysteresis (`current_dd <= 0.50 * trough_dd` required to step up a tier).
pub fn evaluate_drawdown_state(closed_rs: &[f64], tiers: &[(f64, f64)]) -> DrawdownState {
    let mut cum_r = 0.0_f64;
    let mut hwm_r = 0.0_f64;
    let mut max_dd_r = 0.0_f64;
    let mut tier_idx: usize = 0; // 0 = normal (1.0x), 1..=tiers.len() = throttled tiers
    let mut trough_dd_r = 0.0_f64;

    for &r in closed_rs {
        if !r.is_finite() {
            continue;
        }
        cum_r += r;
        if cum_r > hwm_r {
            hwm_r = cum_r;
        }
        let dd = (hwm_r - cum_r).max(0.0);
        if dd > max_dd_r {
            max_dd_r = dd;
        }

        // Step down into deeper throttle tier(s) immediately upon threshold breach.
        while tier_idx < tiers.len() && dd >= tiers[tier_idx].0 - EPS {
            tier_idx += 1;
            trough_dd_r = trough_dd_r.max(dd);
        }
        if tier_idx > 0 && dd > trough_dd_r {
            trough_dd_r = dd;
        }

        // Step up only after recovering at least 50% of the peak drawdown in the current tier.
        while tier_idx > 0 && dd <= trough_dd_r * HYSTERESIS_RECOVERY_FRAC + EPS {
            tier_idx -= 1;
            if tier_idx == 0 {
                trough_dd_r = 0.0;
            } else {
                trough_dd_r = dd;
            }
        }
    }

    let current_dd_r = (hwm_r - cum_r).max(0.0);
    let mult = if tier_idx == 0 { 1.0 } else { tiers[tier_idx - 1].1 };
    DrawdownState {
        current_dd_r,
        max_dd_r,
        trough_dd_r,
        mult,
        tier: tier_label(mult).to_string(),
        tier_idx,
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AiCalibrationStatus {
    pub window_size: usize,
    pub sample_count: usize,
    pub min_samples: usize,
    pub avg_action_p: Option<f64>,
    pub realized_win_rate: Option<f64>,
    pub overconfidence_gap: Option<f64>,
    pub threshold: f64,
    pub killed: bool,
}

/// Evaluate AI rolling 30-trade calibration kill-switch:
/// halts standalone `ai` when `avg(action_p) - realized_WR > 0.25` (25 pp) with at least 10 graded trades.
pub fn evaluate_ai_calibration(samples: &[(f64, bool)]) -> AiCalibrationStatus {
    let start = samples.len().saturating_sub(AI_CALIBRATION_WINDOW);
    let slice = &samples[start..];
    let n = slice.len();
    if n == 0 {
        return AiCalibrationStatus {
            window_size: AI_CALIBRATION_WINDOW,
            sample_count: 0,
            min_samples: AI_CALIBRATION_MIN_SAMPLES,
            avg_action_p: None,
            realized_win_rate: None,
            overconfidence_gap: None,
            threshold: AI_CALIBRATION_MAX_GAP,
            killed: false,
        };
    }
    let avg_p = slice.iter().map(|(p, _)| *p).sum::<f64>() / n as f64;
    let wr = slice.iter().filter(|(_, win)| *win).count() as f64 / n as f64;
    let gap = avg_p - wr;
    let killed = n >= AI_CALIBRATION_MIN_SAMPLES && gap > AI_CALIBRATION_MAX_GAP + EPS;
    AiCalibrationStatus {
        window_size: AI_CALIBRATION_WINDOW,
        sample_count: n,
        min_samples: AI_CALIBRATION_MIN_SAMPLES,
        avg_action_p: Some(avg_p),
        realized_win_rate: Some(wr),
        overconfidence_gap: Some(gap),
        threshold: AI_CALIBRATION_MAX_GAP,
        killed,
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenRiskPosition {
    pub id: i64,
    pub coin: String,
    pub side: String,
    pub source: String,
    pub risk_mult: f64,
    pub story_id: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClosedRiskTrade {
    pub id: i64,
    pub source: String,
    pub opened_at: i64,
    pub exit_at: i64,
    pub net_r: f64,
    pub risk_mult: f64,
    pub alert_p: Option<f64>,
}

/// Optional risk-epoch floor in epoch milliseconds (`TRADOOR_PAPER_RISK_EPOCH_MS`, default `0`).
/// Closed trades opened or exited before this timestamp remain in scorecards but do not
/// poison post-epoch DD/daily/calibration risk clocks; open positions always count.
pub fn paper_risk_epoch_ms() -> i64 {
    parse_risk_epoch_ms(std::env::var("TRADOOR_PAPER_RISK_EPOCH_MS").ok().as_deref())
}

fn parse_risk_epoch_ms(raw: Option<&str>) -> i64 {
    raw.and_then(|s| s.trim().parse::<i64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(0)
}

/// Whether `ai` participates in the live directional risk budget (`TRADOOR_AI_LIVE_BUDGET`, default `false`).
/// When `false`, `ai` runs in shadow probation (`risk_mult = 0.0`, `risk_note = "shadow_ai_probation"`):
/// it evaluates, logs decisions, opens/grades paper trades with full VIP-0 costs, and updates its own
/// per-track DD/daily/calibration telemetry, without consuming `gate_alert`/`news` slots or burning
/// portfolio daily/DD budgets.
pub fn ai_live_budget() -> bool {
    parse_bool_env(std::env::var("TRADOOR_AI_LIVE_BUDGET").ok().as_deref())
}

fn parse_bool_env(raw: Option<&str>) -> bool {
    matches!(
        raw.map(|s| s.trim().to_ascii_lowercase()).as_deref(),
        Some("1" | "true" | "yes" | "on")
    )
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CoinExposure {
    pub long_r: f64,
    pub short_r: f64,
    pub net_r: f64,
    pub sources: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackRiskStatus {
    pub source: String,
    pub live_eligible: bool,
    pub priority: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadow_label: Option<String>,
    pub daily_net_r: f64,
    pub daily_losses: usize,
    pub daily_stop_r: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daily_max_losses: Option<usize>,
    pub daily_halted: bool,
    pub current_drawdown_r: f64,
    pub max_drawdown_r: f64,
    pub trough_drawdown_r: f64,
    pub dd_mult: f64,
    pub dd_tier: String,
    pub effective_mult: f64,
    pub halted: bool,
    pub halt_reasons: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub calibration: Option<AiCalibrationStatus>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PortfolioRiskSnapshot {
    pub as_of: i64,
    pub utc_day_start: i64,
    pub risk_epoch_ms: i64,
    pub ai_live_budget: bool,
    pub open_live_count: usize,
    pub open_long_r: f64,
    pub open_short_r: f64,
    pub net_directional_r: f64,
    pub max_net_directional_r: f64,
    pub per_coin_cap_r: f64,
    pub open_by_coin: BTreeMap<String, CoinExposure>,
    pub daily_net_r: f64,
    pub daily_stop_r: f64,
    pub daily_halted: bool,
    pub current_drawdown_r: f64,
    pub max_drawdown_r: f64,
    pub trough_drawdown_r: f64,
    pub dd_mult: f64,
    pub dd_tier: String,
    pub halted: bool,
    pub halt_reasons: Vec<String>,
    pub tracks: BTreeMap<String, TrackRiskStatus>,
}

/// Compute portfolio + per-track live exposure, UTC daily stops, stepped DD throttle, and AI calibration state.
/// Defaults to `risk_epoch_ms = 0` and `ai_live_budget = false` (shadow probation).
#[cfg(test)]
pub fn compute_portfolio_risk_snapshot(
    open_positions: &[OpenRiskPosition],
    closed_trades: &[ClosedRiskTrade],
    now: i64,
) -> PortfolioRiskSnapshot {
    compute_portfolio_risk_snapshot_with_config(open_positions, closed_trades, now, 0, false)
}

/// Compute portfolio + per-track risk snapshot anchored to an optional `risk_epoch_ms` floor,
/// using the default `ai_live_budget = false` (shadow probation).
#[cfg(test)]
pub fn compute_portfolio_risk_snapshot_with_epoch(
    open_positions: &[OpenRiskPosition],
    closed_trades: &[ClosedRiskTrade],
    now: i64,
    risk_epoch_ms: i64,
) -> PortfolioRiskSnapshot {
    compute_portfolio_risk_snapshot_with_config(open_positions, closed_trades, now, risk_epoch_ms, false)
}

/// Compute portfolio + per-track risk snapshot anchored to `risk_epoch_ms` and `ai_live_budget`.
/// Closed trades opened or exited before `risk_epoch_ms` are excluded from DD/daily/calibration
/// replay, while open live-eligible positions count toward directional exposure caps.
/// When `ai_live_budget == false`, `ai` is strictly isolated in `shadow_ai_probation`: existing
/// and new `ai` positions do not consume live slots or burn portfolio daily/DD budgets, while
/// `ai`'s own unweighted per-track DD, daily net R, and rolling 30-trade calibration telemetry
/// continue updating normally.
pub fn compute_portfolio_risk_snapshot_with_config(
    open_positions: &[OpenRiskPosition],
    closed_trades: &[ClosedRiskTrade],
    now: i64,
    risk_epoch_ms: i64,
    ai_live_budget: bool,
) -> PortfolioRiskSnapshot {
    let utc_day_start = now.div_euclid(DAY_MS) * DAY_MS;
    let epoch = risk_epoch_ms.max(0);

    // 1. Live-eligible open exposure (`news_only`, shadow-probation `ai`, and `risk_mult <= 0` are strictly excluded).
    let mut open_live_count = 0usize;
    let mut open_long_r = 0.0;
    let mut open_short_r = 0.0;
    let mut open_by_coin: BTreeMap<String, CoinExposure> = BTreeMap::new();
    for p in open_positions {
        if !is_live_eligible_for_budget(&p.source, ai_live_budget) || p.risk_mult <= 0.0 {
            continue;
        }
        open_live_count += 1;
        let entry = open_by_coin.entry(p.coin.clone()).or_default();
        if p.side == "long" {
            open_long_r += p.risk_mult;
            entry.long_r += p.risk_mult;
        } else {
            open_short_r += p.risk_mult;
            entry.short_r += p.risk_mult;
        }
        entry.net_r = entry.long_r - entry.short_r;
        entry.sources.push(format!("{}:{}:{:.2}R", p.source, p.side, p.risk_mult));
    }
    let net_directional_r = open_long_r - open_short_r;

    // 2. Sort post-epoch closed trades chronologically for exact HWM DD replay.
    let mut chrono: Vec<&ClosedRiskTrade> = closed_trades
        .iter()
        .filter(|t| epoch == 0 || (t.exit_at >= epoch && t.opened_at >= epoch))
        .collect();
    chrono.sort_by_key(|t| (t.exit_at, t.id));

    // Portfolio equity curve uses risk-mult-weighted net R of live-eligible tracks only.
    let mut port_rs = Vec::new();
    let mut port_daily_net_r = 0.0;
    let mut by_track: HashMap<&str, Vec<&ClosedRiskTrade>> = HashMap::new();
    for t in &chrono {
        by_track.entry(t.source.as_str()).or_default().push(t);
        if is_live_eligible_for_budget(&t.source, ai_live_budget) && t.risk_mult > 0.0 {
            let wr = t.net_r * t.risk_mult;
            port_rs.push(wr);
            if t.exit_at >= utc_day_start {
                port_daily_net_r += wr;
            }
        }
    }
    let port_dd = evaluate_drawdown_state(&port_rs, PORTFOLIO_DD_TIERS);
    let port_daily_halted = port_daily_net_r <= PORTFOLIO_DAILY_STOP_R + EPS;
    let mut port_reasons = Vec::new();
    if port_daily_halted {
        port_reasons.push(format!("portfolio_daily_stop({port_daily_net_r:+.2}R<={PORTFOLIO_DAILY_STOP_R:.1}R)"));
    }
    if port_dd.mult <= 0.0 {
        port_reasons.push(format!("portfolio_dd_kill(-{:.2}R)", port_dd.current_dd_r));
    }
    let port_halted = !port_reasons.is_empty();

    // 3. Per-track daily stop, stepped DD, and AI calibration kill-switch.
    let mut tracks = BTreeMap::new();
    for src in ["gate_alert", "ai", "news", "news_only"] {
        let rows = by_track.get(src).map(Vec::as_slice).unwrap_or(&[]);
        let live_eligible = is_live_eligible_for_budget(src, ai_live_budget);
        let priority = if live_eligible { source_priority(src) } else { 0 };

        let mut daily_net_r = 0.0;
        let mut daily_losses = 0usize;
        let mut unit_rs = Vec::with_capacity(rows.len());
        let mut ai_cal_samples = Vec::new();
        for t in rows {
            let track_r = if live_eligible { t.net_r * t.risk_mult } else { t.net_r };
            unit_rs.push(track_r);
            if t.exit_at >= utc_day_start {
                daily_net_r += track_r;
                if t.net_r <= 0.0 {
                    daily_losses += 1;
                }
            }
            if src == "ai" {
                if let Some(p) = t.alert_p.filter(|v| v.is_finite()) {
                    ai_cal_samples.push((p, t.net_r > 0.0));
                }
            }
        }

        let (tiers, daily_stop_r, daily_max_losses): (&[(f64, f64)], f64, Option<usize>) = match src {
            "gate_alert" => (GATE_DD_TIERS, GATE_DAILY_STOP_R, None),
            "ai" => (AI_DD_TIERS, AI_DAILY_STOP_R, None),
            "news" => (NEWS_DD_TIERS, NEWS_DAILY_STOP_R, Some(NEWS_DAILY_MAX_LOSSES)),
            _ => (&[], 0.0, None),
        };
        let dd = if live_eligible {
            evaluate_drawdown_state(&unit_rs, tiers)
        } else {
            evaluate_drawdown_state(&unit_rs, &[])
        };
        let calibration = (src == "ai").then(|| evaluate_ai_calibration(&ai_cal_samples));

        if !live_eligible {
            let shadow_label = if src == "ai" { SHADOW_AI_PROBATION } else { SHADOW_DO_NOT_DEPLOY };
            tracks.insert(
                src.to_string(),
                TrackRiskStatus {
                    source: src.to_string(),
                    live_eligible: false,
                    priority: 0,
                    shadow_label: Some(shadow_label.to_string()),
                    daily_net_r,
                    daily_losses,
                    daily_stop_r: 0.0,
                    daily_max_losses: None,
                    daily_halted: false,
                    current_drawdown_r: dd.current_dd_r,
                    max_drawdown_r: dd.max_dd_r,
                    trough_drawdown_r: dd.trough_dd_r,
                    dd_mult: 0.0,
                    dd_tier: "shadow".to_string(),
                    effective_mult: 0.0,
                    halted: false,
                    halt_reasons: vec![shadow_label.to_string()],
                    calibration,
                },
            );
            continue;
        }

        let loss_count_halted = daily_max_losses.is_some_and(|max_l| daily_losses >= max_l);
        let daily_halted = daily_net_r <= daily_stop_r + EPS || loss_count_halted;
        let cal_killed = calibration.as_ref().is_some_and(|c| c.killed);

        let mut halt_reasons = Vec::new();
        if port_daily_halted {
            halt_reasons.push(format!("portfolio_daily_stop({port_daily_net_r:+.2}R)"));
        }
        if port_dd.mult <= 0.0 {
            halt_reasons.push(format!("portfolio_dd_kill(-{:.2}R)", port_dd.current_dd_r));
        }
        if daily_net_r <= daily_stop_r + EPS {
            halt_reasons.push(format!("{src}_daily_stop({daily_net_r:+.2}R<={daily_stop_r:.1}R)"));
        }
        if loss_count_halted {
            halt_reasons.push(format!("{src}_daily_max_losses({daily_losses})"));
        }
        if dd.mult <= 0.0 {
            halt_reasons.push(format!("{src}_dd_kill(-{:.2}R)", dd.current_dd_r));
        }
        if cal_killed {
            if let Some(c) = &calibration {
                halt_reasons.push(format!(
                    "ai_calibration_kill(gap={:+.1}pp>25pp,n={})",
                    c.overconfidence_gap.unwrap_or(0.0) * 100.0,
                    c.sample_count
                ));
            }
        }
        let halted = !halt_reasons.is_empty();
        let effective_mult = if halted { 0.0 } else { dd.mult.min(port_dd.mult) };

        tracks.insert(
            src.to_string(),
            TrackRiskStatus {
                source: src.to_string(),
                live_eligible: true,
                priority,
                shadow_label: None,
                daily_net_r,
                daily_losses,
                daily_stop_r,
                daily_max_losses,
                daily_halted,
                current_drawdown_r: dd.current_dd_r,
                max_drawdown_r: dd.max_dd_r,
                trough_drawdown_r: dd.trough_dd_r,
                dd_mult: dd.mult,
                dd_tier: dd.tier,
                effective_mult,
                halted,
                halt_reasons,
                calibration,
            },
        );
    }

    PortfolioRiskSnapshot {
        as_of: now,
        utc_day_start,
        risk_epoch_ms: epoch,
        ai_live_budget,
        open_live_count,
        open_long_r,
        open_short_r,
        net_directional_r,
        max_net_directional_r: MAX_NET_DIR_R,
        per_coin_cap_r: PER_COIN_CAP_R,
        open_by_coin,
        daily_net_r: port_daily_net_r,
        daily_stop_r: PORTFOLIO_DAILY_STOP_R,
        daily_halted: port_daily_halted,
        current_drawdown_r: port_dd.current_dd_r,
        max_drawdown_r: port_dd.max_dd_r,
        trough_drawdown_r: port_dd.trough_dd_r,
        dd_mult: port_dd.mult,
        dd_tier: port_dd.tier,
        halted: port_halted,
        halt_reasons: port_reasons,
        tracks,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum EntryRiskDecision {
    Allow {
        risk_mult: f64,
        risk_note: String,
        /// When `news` opens on a `story_id`, supersede any duplicate open `news_only` shadow trade on same story+coin.
        supersede_news_only_story: bool,
    },
    Skip {
        reason: String,
    },
}

/// Evaluate all cross-track exposure, priority, AI-decoupling, correlation, stop-cap, and DD rules
/// before opening a candidate directional paper trade.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_entry_risk(
    snapshot: &PortfolioRiskSnapshot,
    open_positions: &[OpenRiskPosition],
    source: &str,
    coin: &str,
    side: &str,
    risk_pct: f64,
    story_id: Option<i64>,
    existing_story_news: bool,
) -> EntryRiskDecision {
    // 1. Strict shadow isolation for `news_only`:
    //    `risk_mult = 0.0`, excluded from live budget, never blocks live tracks, never stacks with `news` on same story+coin.
    if source == "news_only" {
        if open_positions.iter().any(|p| p.source == "news_only" && p.coin == coin) {
            return EntryRiskDecision::Skip { reason: "already_open_same_source(news_only)".into() };
        }
        if existing_story_news {
            return EntryRiskDecision::Skip { reason: "news_already_on_story_coin".into() };
        }
        if let Some(sid) = story_id {
            if open_positions.iter().any(|p| p.source == "news" && p.coin == coin && p.story_id == Some(sid)) {
                return EntryRiskDecision::Skip { reason: "news_already_open_on_story_coin".into() };
            }
        }
        return EntryRiskDecision::Allow {
            risk_mult: 0.0,
            risk_note: SHADOW_DO_NOT_DEPLOY.to_string(),
            supersede_news_only_story: false,
        };
    }

    // 2. Structural stop bounds (`gate_alert` & `ai` enforce per-coin min stop floor and <= 1.50% cap
    //    even when `ai` is in shadow probation so probation scorecards match deployable trade geometry).
    if matches!(source, "gate_alert" | "ai") {
        let min_pct = min_stop_pct_for_coin(coin) * 100.0;
        if !risk_pct.is_finite() || risk_pct < min_pct - EPS {
            return EntryRiskDecision::Skip {
                reason: format!("stop_below_min_{min_pct:.2}pct({risk_pct:.2}%)"),
            };
        }
        if risk_pct > MAX_STOP_PCT * 100.0 + EPS {
            return EntryRiskDecision::Skip {
                reason: format!("stop_exceeds_1.50pct({risk_pct:.2}%)"),
            };
        }
    }

    // 2b. AI shadow probation (`TRADOOR_AI_LIVE_BUDGET = false`):
    //     evaluate/open/grade with full honest VIP-0 costs at `risk_mult = 0.0`, strictly isolated
    //     from live `gate_alert`/`news` slots and portfolio daily/DD budgets.
    if source == "ai" && !snapshot.ai_live_budget {
        if open_positions.iter().any(|p| p.source == "ai" && p.coin == coin) {
            return EntryRiskDecision::Skip { reason: "already_open_same_source(ai)".into() };
        }
        return EntryRiskDecision::Allow {
            risk_mult: 0.0,
            risk_note: SHADOW_AI_PROBATION.to_string(),
            supersede_news_only_story: false,
        };
    }

    // Other non-live shadow sources (e.g. legacy `consensus_shadow`).
    if !is_live_eligible_for_budget(source, snapshot.ai_live_budget) {
        if open_positions.iter().any(|p| p.source == source && p.coin == coin) {
            return EntryRiskDecision::Skip { reason: format!("already_open_same_source({source})") };
        }
        return EntryRiskDecision::Allow {
            risk_mult: 0.0,
            risk_note: "shadow_only".to_string(),
            supersede_news_only_story: false,
        };
    }

    // 3. `news` max 1 position per story (primary coin enforced by caller as well).
    if source == "news" && existing_story_news {
        return EntryRiskDecision::Skip { reason: "news_story_limit_1".into() };
    }

    // 4. Per-source per-coin mutex.
    if open_positions.iter().any(|p| p.source == source && p.coin == coin) {
        return EntryRiskDecision::Skip { reason: format!("already_open_same_source({source})") };
    }

    // 5. Live-eligible open positions only (strictly ignores `news_only` and shadow-probation `ai` rows).
    let live_open: Vec<&OpenRiskPosition> = open_positions
        .iter()
        .filter(|p| is_live_eligible_for_budget(&p.source, snapshot.ai_live_budget) && p.risk_mult > 0.0)
        .collect();

    // 6. AI decoupling: 0R additive whenever `gate_alert` holds an open position on the same coin/side.
    if source == "ai" && live_open.iter().any(|p| p.source == "gate_alert" && p.coin == coin && p.side == side) {
        return EntryRiskDecision::Skip {
            reason: "ai_decoupled_gate_alert_open (meta-filter agree; 0R additive)".into(),
        };
    }

    // 7. Daily loss stops, Grossman–Zhou stepped DD throttling, and AI calibration kill-switch.
    let dd_mult = match snapshot.tracks.get(source) {
        Some(ts) => {
            if ts.halted || ts.effective_mult <= 0.0 {
                let why = if ts.halt_reasons.is_empty() {
                    format!("{source}_risk_halted")
                } else {
                    ts.halt_reasons.join("; ")
                };
                return EntryRiskDecision::Skip { reason: why };
            }
            ts.effective_mult
        }
        None => {
            if snapshot.halted || snapshot.dd_mult <= 0.0 {
                return EntryRiskDecision::Skip { reason: snapshot.halt_reasons.join("; ") };
            }
            snapshot.dd_mult
        }
    };

    // 8. Per-coin cap (`<= 1.0R` same coin/side across live-eligible tracks) + priority (`gate_alert > news > ai`).
    let my_prio = source_priority(source);
    let mut coin_same_side_r = 0.0;
    for p in &live_open {
        if p.coin == coin && p.side == side {
            if source_priority(&p.source) > my_prio {
                return EntryRiskDecision::Skip {
                    reason: format!("higher_priority_track_open({} on {coin} {side})", p.source),
                };
            }
            coin_same_side_r += p.risk_mult;
        }
    }
    let coin_room = (PER_COIN_CAP_R - coin_same_side_r).max(0.0);
    if coin_room <= EPS {
        return EntryRiskDecision::Skip {
            reason: format!("per_coin_cap_1r({coin} {side} already {coin_same_side_r:.2}R)"),
        };
    }

    // 9. Correlated BTC+ETH+SOL portfolio cap:
    //    `1.0R` (1st coin) / `0.50R` (2nd coin) / `0.25R` (3rd coin) = `<= 1.75R` net directional cap.
    let mut other_same_side_coins: BTreeSet<&str> = BTreeSet::new();
    for p in &live_open {
        if p.side == side && p.coin != coin {
            other_same_side_coins.insert(p.coin.as_str());
        }
    }
    let corr_tier: f64 = match other_same_side_coins.len() {
        0 => 1.0,
        1 => 0.50,
        2 => 0.25,
        _ => 0.0,
    };
    let cur_net_same = if side == "long" { snapshot.net_directional_r } else { -snapshot.net_directional_r };
    let net_room = (MAX_NET_DIR_R - cur_net_same).max(0.0);
    let corr_mult = corr_tier.min(coin_room).min(net_room);
    if corr_mult <= EPS {
        return EntryRiskDecision::Skip {
            reason: format!(
                "correlated_portfolio_cap(net_same={cur_net_same:.2}R/{MAX_NET_DIR_R:.2}R,same_dir_coins={})",
                other_same_side_coins.len()
            ),
        };
    }

    // 10. Combine correlation & drawdown multipliers: `effective_mult = min(correlation_mult, dd_mult)`.
    let effective_mult = corr_mult.min(dd_mult);
    if effective_mult <= EPS {
        return EntryRiskDecision::Skip { reason: "effective_mult_zero".into() };
    }

    let mut notes = Vec::new();
    if corr_mult < 1.0 - EPS {
        notes.push(format!("corr({corr_mult:.2}x,slot={})", other_same_side_coins.len() + 1));
    }
    if dd_mult < 1.0 - EPS {
        notes.push(format!("dd({dd_mult:.2}x)"));
    }
    let risk_note = if notes.is_empty() { "ok".to_string() } else { notes.join("+") };

    EntryRiskDecision::Allow {
        risk_mult: effective_mult,
        risk_note,
        supersede_news_only_story: source == "news" && story_id.is_some(),
    }
}

// ---------------------------------------------------------------- Stop Selection

/// Choose a deterministic structural invalidation stop from `brief["confluence"]["keyLevels"]`.
/// Enforces per-coin minimum stop floors (`0.75%` BTC/ETH, `1.00%` alts) and prefers levels whose
/// buffered stop fits within `min_stop_pct..=1.50%`. Sub-noise levels below the floor are ignored;
/// if the only valid structural level on the invalidation side lies in `1.50%..=2.60%`, returns it
/// so the `> 1.50%` risk gate skips the setup cleanly. Falls back to `1.25%` only when no valid
/// structural level is present.
/// Returns `(stop_price, risk_pct_percent, stop_reason)`.
pub fn select_structural_stop(side: &str, coin: &str, entry_price: f64, brief: &Value) -> (f64, f64, String) {
    let is_long = side == "long";
    let min_stop_pct = min_stop_pct_for_coin(coin);
    let mut best_in_cap: Option<(i32, f64, f64, String)> = None;
    let mut best_over_cap: Option<(i32, f64, f64, String)> = None;

    if let Some(levels) = brief["confluence"]["keyLevels"].as_array() {
        for lvl in levels {
            let Some(px) = lvl["price"].as_f64().filter(|p| p.is_finite() && *p > 0.0) else { continue };
            let buffered = if is_long {
                px * (1.0 - STOP_BUFFER_PCT)
            } else {
                px * (1.0 + STOP_BUFFER_PCT)
            };
            let dist_frac = if is_long {
                (entry_price - buffered) / entry_price
            } else {
                (buffered - entry_price) / entry_price
            };
            if !(min_stop_pct..=STRUCTURAL_SCAN_MAX_PCT).contains(&dist_frac) {
                continue;
            }
            let kind = lvl["kind"].as_str().unwrap_or("");
            let lvl_side = lvl["side"].as_str().unwrap_or("");
            let priority = match (is_long, kind, lvl_side) {
                (true, "whale_buy_vwap", _) => 0,
                (false, "whale_sell_vwap", _) => 0,
                (true, "l2_wall" | "wall", "buy") => 1,
                (false, "l2_wall" | "wall", "sell") => 1,
                (true, "iceberg_absorption", "buy") => 2,
                (false, "iceberg_absorption", "sell") => 2,
                (_, "oi_buildup_zone", _) => 3,
                _ => continue,
            };
            let reason = match kind {
                "whale_buy_vwap" => "Whale Buy VWAP".to_string(),
                "whale_sell_vwap" => "Whale Sell VWAP".to_string(),
                "l2_wall" | "wall" => if is_long { "Bid Wall" } else { "Ask Wall" }.to_string(),
                "iceberg_absorption" => if is_long { "Bid Iceberg" } else { "Ask Iceberg" }.to_string(),
                "oi_buildup_zone" => "OI Buildup Zone".to_string(),
                _ => "Structural Level".to_string(),
            };
            let slot = if dist_frac <= MAX_STOP_PCT { &mut best_in_cap } else { &mut best_over_cap };
            let replace = match slot {
                None => true,
                Some((bp, bd, _, _)) => priority < *bp || (priority == *bp && dist_frac < *bd),
            };
            if replace {
                *slot = Some((priority, dist_frac, buffered, reason));
            }
        }
    }

    let (stop_price, stop_reason) = match best_in_cap.or(best_over_cap) {
        Some((_, _, sp, reason)) => (sp, reason),
        None => {
            let sp = if is_long {
                entry_price * (1.0 - DEFAULT_STOP_PCT)
            } else {
                entry_price * (1.0 + DEFAULT_STOP_PCT)
            };
            (sp, "Default 1.25% stop".to_string())
        }
    };
    let risk_pct = ((entry_price - stop_price).abs() / entry_price) * 100.0;
    (stop_price, risk_pct, stop_reason)
}

/// Choose a catalyst-tuned structural invalidation stop for breaking news trades (`news` / `news_only`).
/// Clamps final buffered risk distance to `0.85%–1.50%` (`1.00%` fallback) for BTC/ETH and
/// `1.20%–1.80%` (`1.40%` fallback) for alts (SOL, etc.).
pub fn select_catalyst_stop(side: &str, coin: &str, entry_price: f64, brief: &Value) -> (f64, f64, String) {
    let is_long = side == "long";
    let is_major = is_major_coin(coin);
    let (min_pct, max_pct, default_pct) = if is_major {
        (NEWS_MIN_STOP_MAJOR, NEWS_MAX_STOP_MAJOR, NEWS_DEFAULT_STOP_MAJOR)
    } else {
        (NEWS_MIN_STOP_ALT, NEWS_MAX_STOP_ALT, NEWS_DEFAULT_STOP_ALT)
    };
    let mut best: Option<(i32, f64, f64, String)> = None;

    if let Some(levels) = brief["confluence"]["keyLevels"].as_array() {
        for lvl in levels {
            let Some(px) = lvl["price"].as_f64().filter(|p| p.is_finite() && *p > 0.0) else { continue };
            let buffered = if is_long {
                px * (1.0 - STOP_BUFFER_PCT)
            } else {
                px * (1.0 + STOP_BUFFER_PCT)
            };
            let dist_frac = if is_long {
                (entry_price - buffered) / entry_price
            } else {
                (buffered - entry_price) / entry_price
            };
            if !(min_pct..=max_pct).contains(&dist_frac) {
                continue;
            }
            let kind = lvl["kind"].as_str().unwrap_or("");
            let lvl_side = lvl["side"].as_str().unwrap_or("");
            let priority = match (is_long, kind, lvl_side) {
                (true, "whale_buy_vwap", _) => 0,
                (false, "whale_sell_vwap", _) => 0,
                (true, "l2_wall" | "wall", "buy") => 1,
                (false, "l2_wall" | "wall", "sell") => 1,
                (true, "iceberg_absorption", "buy") => 2,
                (false, "iceberg_absorption", "sell") => 2,
                (_, "oi_buildup_zone", _) => 3,
                _ => continue,
            };
            let reason = match kind {
                "whale_buy_vwap" => "Whale Buy VWAP".to_string(),
                "whale_sell_vwap" => "Whale Sell VWAP".to_string(),
                "l2_wall" | "wall" => if is_long { "Bid Wall" } else { "Ask Wall" }.to_string(),
                "iceberg_absorption" => if is_long { "Bid Iceberg" } else { "Ask Iceberg" }.to_string(),
                "oi_buildup_zone" => "OI Buildup Zone".to_string(),
                _ => "Structural Level".to_string(),
            };
            let replace = match &best {
                None => true,
                Some((bp, bd, _, _)) => priority < *bp || (priority == *bp && dist_frac < *bd),
            };
            if replace {
                best = Some((priority, dist_frac, buffered, reason));
            }
        }
    }

    let (stop_price, stop_reason) = match best {
        Some((_, _, sp, reason)) => (sp, reason),
        None => {
            let sp = if is_long {
                entry_price * (1.0 - default_pct)
            } else {
                entry_price * (1.0 + default_pct)
            };
            (sp, format!("Default {:.2}% catalyst stop", default_pct * 100.0))
        }
    };
    let risk_pct = ((entry_price - stop_price).abs() / entry_price) * 100.0;
    (stop_price, risk_pct, stop_reason)
}

// ---------------------------------------------------------------- Exit State Machine

#[derive(Clone, Debug, PartialEq)]
pub enum TradeExitStep {
    /// `news` hit +1.0R partial TP1 (60% passive limit) -> move remaining 40% stop to +0.15R.
    PartialTp {
        partial_price: f64,
        partial_frac: f64,
        partial_r: f64,
        new_stop_price: f64,
    },
    /// Trade fully closed (single-leg or 2nd leg of partial-TP `news` trade).
    Closed {
        status: &'static str,
        exit_price: f64,
        gross_r: f64,
        pnl_pct: f64,
        exit_cost_kind: ExitCostKind,
        partial_tp_hit: bool,
        partial_tp_price: Option<f64>,
        partial_tp_frac: f64,
        partial_tp_r: Option<f64>,
    },
}

/// Evaluate a live mark price against an open trade for both standard binary exits (`gate_alert`,
/// `ai`, `news_only`) and `news` 2-leg partial TP (`60% @ +1.0R` -> stop `+0.15R` -> `40% @ +1.75R / 2h`).
///
/// Uses `initial_risk = entry * (risk_pct / 100.0)` so moving `stop_price` after partial TP never
/// distorts R-multiple scaling.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_open_trade_step(
    source: &str,
    side: &str,
    entry: f64,
    stop: f64,
    target_2r: f64,
    target_3r: f64,
    risk_pct: f64,
    opened_at: i64,
    expires_at: Option<i64>,
    partial_tp_hit: bool,
    partial_tp_price: Option<f64>,
    partial_tp_frac: f64,
    partial_tp_r: Option<f64>,
    mark_price: f64,
    now: i64,
) -> Option<TradeExitStep> {
    let initial_risk = if risk_pct.is_finite() && risk_pct > 0.0 {
        entry * (risk_pct / 100.0)
    } else {
        (entry - stop).abs()
    };
    if !mark_price.is_finite() || mark_price <= 0.0 || !initial_risk.is_finite() || initial_risk <= 0.0 {
        return None;
    }
    let is_long = side == "long";
    let default_exp = if matches!(source, "news" | "news_only") { NEWS_EXPIRY_MS } else { EXPIRY_MS };
    let deadline = expires_at.unwrap_or(opened_at + default_exp);

    // 2-leg partial TP state machine for `news` only (`gate_alert` & `ai` keep pure 2R passive limit TP).
    if source == "news" {
        if partial_tp_hit {
            let p_frac = if partial_tp_frac > 0.0 { partial_tp_frac } else { NEWS_PARTIAL_FRAC };
            let rem_frac = 1.0 - p_frac;
            let p_r = partial_tp_r.unwrap_or(NEWS_PARTIAL_TP1_R);

            // Conservative ordering: check moved stop (+0.15R) first.
            if (is_long && mark_price <= stop) || (!is_long && mark_price >= stop) {
                let signed = if is_long { stop - entry } else { entry - stop };
                let rem_r = signed / initial_risk;
                let gross_r = p_frac * p_r + rem_frac * rem_r;
                let pnl_pct = gross_r * (initial_risk / entry) * 100.0;
                return Some(TradeExitStep::Closed {
                    status: "tp1_be",
                    exit_price: stop,
                    gross_r,
                    pnl_pct,
                    exit_cost_kind: ExitCostKind::TakerExit,
                    partial_tp_hit: true,
                    partial_tp_price,
                    partial_tp_frac: p_frac,
                    partial_tp_r: Some(p_r),
                });
            }
            if (is_long && mark_price >= target_3r) || (!is_long && mark_price <= target_3r) {
                let signed = if is_long { target_3r - entry } else { entry - target_3r };
                let rem_r = signed / initial_risk;
                let gross_r = p_frac * p_r + rem_frac * rem_r;
                let pnl_pct = gross_r * (initial_risk / entry) * 100.0;
                return Some(TradeExitStep::Closed {
                    status: "tp3",
                    exit_price: target_3r,
                    gross_r,
                    pnl_pct,
                    exit_cost_kind: ExitCostKind::LimitTp,
                    partial_tp_hit: true,
                    partial_tp_price,
                    partial_tp_frac: p_frac,
                    partial_tp_r: Some(p_r),
                });
            }
            if now >= deadline {
                let signed = if is_long { mark_price - entry } else { entry - mark_price };
                let rem_r = signed / initial_risk;
                let gross_r = p_frac * p_r + rem_frac * rem_r;
                let pnl_pct = gross_r * (initial_risk / entry) * 100.0;
                return Some(TradeExitStep::Closed {
                    status: "expired",
                    exit_price: mark_price,
                    gross_r,
                    pnl_pct,
                    exit_cost_kind: ExitCostKind::TakerExit,
                    partial_tp_hit: true,
                    partial_tp_price,
                    partial_tp_frac: p_frac,
                    partial_tp_r: Some(p_r),
                });
            }
            return None;
        }

        // First leg of `news` (not yet partial-filled):
        if (is_long && mark_price <= stop) || (!is_long && mark_price >= stop) {
            let pnl_pct = -((initial_risk / entry) * 100.0);
            return Some(TradeExitStep::Closed {
                status: "stopped",
                exit_price: stop,
                gross_r: -1.0,
                pnl_pct,
                exit_cost_kind: ExitCostKind::TakerExit,
                partial_tp_hit: false,
                partial_tp_price: None,
                partial_tp_frac: 0.0,
                partial_tp_r: None,
            });
        }
        let tp1_signed = if is_long { target_2r - entry } else { entry - target_2r };
        let tp1_r = tp1_signed / initial_risk;
        // Gap straight through runner TP2 (+1.75R): both resting limit orders fill.
        if (is_long && mark_price >= target_3r) || (!is_long && mark_price <= target_3r) {
            let tp2_signed = if is_long { target_3r - entry } else { entry - target_3r };
            let tp2_r = tp2_signed / initial_risk;
            let gross_r = NEWS_PARTIAL_FRAC * tp1_r + (1.0 - NEWS_PARTIAL_FRAC) * tp2_r;
            let pnl_pct = gross_r * (initial_risk / entry) * 100.0;
            return Some(TradeExitStep::Closed {
                status: "tp3",
                exit_price: target_3r,
                gross_r,
                pnl_pct,
                exit_cost_kind: ExitCostKind::LimitTp,
                partial_tp_hit: true,
                partial_tp_price: Some(target_2r),
                partial_tp_frac: NEWS_PARTIAL_FRAC,
                partial_tp_r: Some(tp1_r),
            });
        }
        // Hit partial TP1 (+1.0R): take 60% limit TP and move stop to +0.15R (or close remainder if also expired).
        if (is_long && mark_price >= target_2r) || (!is_long && mark_price <= target_2r) {
            if now >= deadline {
                let rem_signed = if is_long { mark_price - entry } else { entry - mark_price };
                let rem_r = rem_signed / initial_risk;
                let gross_r = NEWS_PARTIAL_FRAC * tp1_r + (1.0 - NEWS_PARTIAL_FRAC) * rem_r;
                let pnl_pct = gross_r * (initial_risk / entry) * 100.0;
                return Some(TradeExitStep::Closed {
                    status: "expired",
                    exit_price: mark_price,
                    gross_r,
                    pnl_pct,
                    exit_cost_kind: ExitCostKind::TakerExit,
                    partial_tp_hit: true,
                    partial_tp_price: Some(target_2r),
                    partial_tp_frac: NEWS_PARTIAL_FRAC,
                    partial_tp_r: Some(tp1_r),
                });
            }
            let new_stop = if is_long {
                entry + NEWS_BE_STOP_R * initial_risk
            } else {
                entry - NEWS_BE_STOP_R * initial_risk
            };
            return Some(TradeExitStep::PartialTp {
                partial_price: target_2r,
                partial_frac: NEWS_PARTIAL_FRAC,
                partial_r: tp1_r,
                new_stop_price: new_stop,
            });
        }
        if now >= deadline {
            let signed = if is_long { mark_price - entry } else { entry - mark_price };
            let gross_r = signed / initial_risk;
            let pnl_pct = (signed / entry) * 100.0;
            return Some(TradeExitStep::Closed {
                status: "expired",
                exit_price: mark_price,
                gross_r,
                pnl_pct,
                exit_cost_kind: ExitCostKind::TakerExit,
                partial_tp_hit: false,
                partial_tp_price: None,
                partial_tp_frac: 0.0,
                partial_tp_r: None,
            });
        }
        return None;
    }

    // Standard single-leg exit (`gate_alert`, `ai`, `news_only`):
    // `gate_alert` & `ai` ratchet stop to `+0.10R` once MFE hits `+1.0R` while keeping 100% size to `2R` limit TP.
    if (is_long && mark_price <= stop) || (!is_long && mark_price >= stop) {
        let signed = if is_long { stop - entry } else { entry - stop };
        let gross_r = signed / initial_risk;
        let pnl_pct = (signed / entry) * 100.0;
        let status = if partial_tp_hit && gross_r >= 0.0 { "be_lock" } else { "stopped" };
        return Some(TradeExitStep::Closed {
            status,
            exit_price: stop,
            gross_r,
            pnl_pct,
            exit_cost_kind: ExitCostKind::TakerExit,
            partial_tp_hit,
            partial_tp_price,
            partial_tp_frac: 0.0,
            partial_tp_r,
        });
    }
    if (is_long && mark_price >= target_3r) || (!is_long && mark_price <= target_3r) {
        let signed = if is_long { target_3r - entry } else { entry - target_3r };
        let r = signed / initial_risk;
        let pnl_pct = (signed / entry) * 100.0;
        return Some(TradeExitStep::Closed {
            status: "tp3",
            exit_price: target_3r,
            gross_r: r,
            pnl_pct,
            exit_cost_kind: ExitCostKind::LimitTp,
            partial_tp_hit,
            partial_tp_price,
            partial_tp_frac: 0.0,
            partial_tp_r,
        });
    }
    if (is_long && mark_price >= target_2r) || (!is_long && mark_price <= target_2r) {
        let signed = if is_long { target_2r - entry } else { entry - target_2r };
        let r = signed / initial_risk;
        let pnl_pct = (signed / entry) * 100.0;
        return Some(TradeExitStep::Closed {
            status: "tp2",
            exit_price: target_2r,
            gross_r: r,
            pnl_pct,
            exit_cost_kind: ExitCostKind::LimitTp,
            partial_tp_hit,
            partial_tp_price,
            partial_tp_frac: 0.0,
            partial_tp_r,
        });
    }
    // Ratchet stop to +0.10R profit-lock once MFE crosses +1.0R on `gate_alert`/`ai` (100% runner kept).
    if matches!(source, "gate_alert" | "ai") && !partial_tp_hit {
        let trigger_px = if is_long {
            entry + GATE_BE_TRIGGER_R * initial_risk
        } else {
            entry - GATE_BE_TRIGGER_R * initial_risk
        };
        if (is_long && mark_price >= trigger_px) || (!is_long && mark_price <= trigger_px) {
            let new_stop = if is_long {
                entry + GATE_BE_LOCK_R * initial_risk
            } else {
                entry - GATE_BE_LOCK_R * initial_risk
            };
            return Some(TradeExitStep::PartialTp {
                partial_price: trigger_px,
                partial_frac: 0.0,
                partial_r: GATE_BE_TRIGGER_R,
                new_stop_price: new_stop,
            });
        }
    }
    if now >= deadline {
        let signed = if is_long { mark_price - entry } else { entry - mark_price };
        let r = signed / initial_risk;
        let pnl_pct = (signed / entry) * 100.0;
        return Some(TradeExitStep::Closed {
            status: "expired",
            exit_price: mark_price,
            gross_r: r,
            pnl_pct,
            exit_cost_kind: ExitCostKind::TakerExit,
            partial_tp_hit: false,
            partial_tp_price: None,
            partial_tp_frac: 0.0,
            partial_tp_r: None,
        });
    }
    None
}

/// Backwards-compatible single-leg exit evaluator (gross R, for standard 2R/3R tracks).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn evaluate_open_trade_exit(
    side: &str,
    entry: f64,
    stop: f64,
    target_2r: f64,
    target_3r: f64,
    opened_at: i64,
    expires_at: Option<i64>,
    mark_price: f64,
    now: i64,
) -> Option<(&'static str, f64, f64, f64)> {
    let risk_pct = if entry > 0.0 { ((entry - stop).abs() / entry) * 100.0 } else { 0.0 };
    match evaluate_open_trade_step(
        "gate_alert",
        side,
        entry,
        stop,
        target_2r,
        target_3r,
        risk_pct,
        opened_at,
        expires_at,
        false,
        None,
        0.0,
        None,
        mark_price,
        now,
    )? {
        TradeExitStep::Closed { status, exit_price, gross_r, pnl_pct, .. } => {
            Some((status, exit_price, gross_r, pnl_pct))
        }
        TradeExitStep::PartialTp { .. } => None,
    }
}

// ---------------------------------------------------------------- DB Risk State Loader

async fn load_risk_inputs(
    client: &tokio_postgres::Client,
    now: i64,
) -> anyhow::Result<(PortfolioRiskSnapshot, Vec<OpenRiskPosition>)> {
    let open_rows = client
        .query(
            "SELECT id, coin, side, source, COALESCE(risk_mult, 1.0), story_id
             FROM whale_paper_trade
             WHERE status = 'open'
             ORDER BY opened_at ASC",
            &[],
        )
        .await?;
    let open_positions: Vec<OpenRiskPosition> = open_rows
        .into_iter()
        .map(|r| OpenRiskPosition {
            id: r.get(0),
            coin: r.get(1),
            side: r.get(2),
            source: r.get(3),
            risk_mult: r.get(4),
            story_id: r.get(5),
        })
        .collect();

    let risk_epoch_ms = paper_risk_epoch_ms();
    let ai_live = ai_live_budget();
    let since = (now - 90 * DAY_MS).max(risk_epoch_ms);
    let closed_rows = client
        .query(
            "SELECT id, source, opened_at, COALESCE(exit_at, opened_at), COALESCE(net_r, realized_r, 0.0),
                    COALESCE(risk_mult, 1.0), alert_p
             FROM whale_paper_trade
             WHERE status NOT IN ('open', 'superseded')
               AND COALESCE(exit_at, opened_at) >= $1
               AND opened_at >= $2
             ORDER BY COALESCE(exit_at, opened_at) ASC, id ASC
             LIMIT 2000",
            &[&since, &risk_epoch_ms],
        )
        .await?;
    let closed_trades: Vec<ClosedRiskTrade> = closed_rows
        .into_iter()
        .map(|r| ClosedRiskTrade {
            id: r.get(0),
            source: r.get(1),
            opened_at: r.get(2),
            exit_at: r.get(3),
            net_r: r.get(4),
            risk_mult: r.get(5),
            alert_p: r.get(6),
        })
        .collect();

    let snap = compute_portfolio_risk_snapshot_with_config(&open_positions, &closed_trades, now, risk_epoch_ms, ai_live);
    Ok((snap, open_positions))
}

pub async fn load_portfolio_risk_snapshot(
    pool: &deadpool_postgres::Pool,
    now: i64,
) -> anyhow::Result<PortfolioRiskSnapshot> {
    let client = pool.get().await?;
    let (snap, _) = load_risk_inputs(&client, now).await?;
    Ok(snap)
}

async fn has_existing_news_for_story(
    client: &tokio_postgres::Client,
    story_id: Option<i64>,
    coin: Option<&str>,
) -> bool {
    let Some(sid) = story_id else { return false };
    let res = match coin {
        Some(c) => {
            client
                .query_one(
                    "SELECT COUNT(*) FROM whale_paper_trade WHERE source = 'news' AND story_id = $1 AND coin = $2",
                    &[&sid, &c],
                )
                .await
        }
        None => {
            client
                .query_one(
                    "SELECT COUNT(*) FROM whale_paper_trade WHERE source = 'news' AND story_id = $1",
                    &[&sid],
                )
                .await
        }
    };
    res.map(|r| r.get::<_, i64>(0) > 0).unwrap_or(false)
}

/// When a tape-confirmed `news` trade opens for `(story_id, coin)`, close any duplicate open
/// `news_only` shadow trade on the same `(story_id, coin)` at mark so they never stack.
async fn supersede_duplicate_news_only(
    client: &tokio_postgres::Client,
    story_id: i64,
    coin: &str,
    mark_price: f64,
    now: i64,
) {
    let Ok(rows) = client
        .query(
            "SELECT id, opened_at, side, entry_price, stop_price, risk_pct, high_price, low_price
             FROM whale_paper_trade
             WHERE status = 'open' AND source = 'news_only' AND story_id = $1 AND coin = $2",
            &[&story_id, &coin],
        )
        .await
    else {
        return;
    };
    for r in rows {
        let id: i64 = r.get(0);
        let opened_at: i64 = r.get(1);
        let side: String = r.get(2);
        let entry: f64 = r.get(3);
        let stop: f64 = r.get(4);
        let risk_pct: f64 = r.get(5);
        let high_prev: f64 = r.get(6);
        let low_prev: f64 = r.get(7);
        let initial_risk = if risk_pct > 0.0 { entry * (risk_pct / 100.0) } else { (entry - stop).abs() };
        if initial_risk <= 0.0 {
            continue;
        }
        let signed = if side == "long" { mark_price - entry } else { entry - mark_price };
        let gross_r = signed / initial_risk;
        let pnl_pct = (signed / entry) * 100.0;
        let costs = compute_trade_costs("news_only", &side, risk_pct, opened_at, now, ExitCostKind::TakerExit, 0.0, None);
        let net_r = gross_r - costs.cost_r;
        let new_high = high_prev.max(mark_price);
        let new_low = low_prev.min(mark_price);
        let note = format!("{SHADOW_DO_NOT_DEPLOY}; superseded_by_news");
        let _ = client
            .execute(
                "UPDATE whale_paper_trade
                 SET status = 'superseded', high_price = $2, low_price = $3,
                     exit_price = $4, exit_at = $5,
                     gross_r = $6, fee_r = $7, slippage_r = $8, funding_r = $9,
                     net_r = $10, realized_r = $10, pnl_pct = $11,
                     risk_mult = 0.0, risk_note = $12
                 WHERE id = $1 AND status = 'open'",
                &[
                    &id,
                    &new_high,
                    &new_low,
                    &mark_price,
                    &now,
                    &gross_r,
                    &costs.fee_r,
                    &costs.slippage_r,
                    &costs.funding_r,
                    &net_r,
                    &pnl_pct,
                    &note,
                ],
            )
            .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn insert_paper_trade(
    client: &tokio_postgres::Client,
    opened_at: i64,
    coin: &str,
    side: &str,
    source: &str,
    entry_price: f64,
    stop_price: f64,
    target_2r: f64,
    target_3r: f64,
    risk_pct: f64,
    stop_reason: &str,
    archetype: &str,
    alert_p: f64,
    models_agreed: Option<bool>,
    expires_at: i64,
    risk_mult: f64,
    risk_note: &str,
    story_id: Option<i64>,
) -> Result<PaperTradeRow, String> {
    let row = client
        .query_one(
            "INSERT INTO whale_paper_trade (
                opened_at, coin, side, source, entry_price, stop_price, target_2r, target_3r,
                risk_pct, stop_reason, archetype, alert_p, models_agreed, status, high_price, low_price,
                expires_at, risk_mult, risk_note, story_id
             ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8,
                $9, $10, $11, $12, $13, 'open', $5, $5,
                $14, $15, $16, $17
             ) RETURNING id",
            &[
                &opened_at,
                &coin,
                &side,
                &source,
                &entry_price,
                &stop_price,
                &target_2r,
                &target_3r,
                &risk_pct,
                &stop_reason,
                &archetype,
                &alert_p,
                &models_agreed,
                &expires_at,
                &risk_mult,
                &risk_note,
                &story_id,
            ],
        )
        .await
        .map_err(|e| {
            tracing::warn!(error = %e, source, coin, "could not insert paper trade");
            "database error".to_string()
        })?;
    let id: i64 = row.get(0);
    Ok(PaperTradeRow {
        id,
        opened_at,
        coin: coin.to_string(),
        side: side.to_string(),
        source: source.to_string(),
        entry_price,
        stop_price,
        target_2r,
        target_3r,
        risk_pct,
        stop_reason: stop_reason.to_string(),
        archetype: Some(archetype.to_string()),
        alert_p: Some(alert_p),
        models_agreed,
        status: "open".to_string(),
        high_price: entry_price,
        low_price: entry_price,
        exit_price: None,
        exit_at: None,
        realized_r: None,
        gross_r: None,
        net_r: None,
        cost_r: None,
        fee_r: None,
        slippage_r: None,
        funding_r: None,
        risk_mult,
        risk_note: Some(risk_note.to_string()),
        partial_tp_hit: false,
        partial_tp_price: None,
        partial_tp_at: None,
        partial_tp_frac: 0.0,
        partial_tp_r: None,
        story_id,
        pnl_pct: None,
        expires_at: Some(expires_at),
    })
}

// ---------------------------------------------------------------- Entry Points (All 4 Tracks)

/// Open a catalyst-tuned shadow paper trade (`news` 2h 60%@+1R/40%@+1.75R or shadow-only `news_only`),
/// gated by the global cross-track risk engine.
#[allow(clippy::too_many_arguments)]
pub async fn open_news_paper_trade(
    pool: &deadpool_postgres::Pool,
    source: &str,
    coin: &str,
    side: &str,
    entry_price: f64,
    brief: &Value,
    category: &str,
    relevance_p: f64,
    models_agreed: Option<bool>,
    story_id: Option<i64>,
    primary_coin: bool,
) -> Option<PaperTradeRow> {
    if !entry_price.is_finite() || entry_price <= 0.0 || !matches!(side, "long" | "short") {
        return None;
    }
    if source == "news" && !primary_coin {
        tracing::info!(source, coin, ?story_id, "skipped news paper trade: primary coin only");
        return None;
    }
    let Ok(client) = pool.get().await else { return None };
    let opened_at = now_ms();
    let Ok((snapshot, open_positions)) = load_risk_inputs(&client, opened_at).await else { return None };

    let (stop_price, risk_pct, stop_reason) = select_catalyst_stop(side, coin, entry_price, brief);
    let existing_story_news = match source {
        "news" => has_existing_news_for_story(&client, story_id, None).await,
        "news_only" => has_existing_news_for_story(&client, story_id, Some(coin)).await,
        _ => false,
    };

    let macro_quarantine = shadow_quarantine_tag(source, Some(category), env_true("TRADOOR_NEWS_ALLOW_MACRO"));
    let (risk_mult, risk_note, supersede_news_only) = if let Some(tag) = macro_quarantine {
        if open_positions.iter().any(|p| p.source == source && p.coin == coin) {
            return None;
        }
        (0.0, tag.to_string(), false)
    } else {
        match evaluate_entry_risk(
            &snapshot,
            &open_positions,
            source,
            coin,
            side,
            risk_pct,
            story_id,
            existing_story_news,
        ) {
            EntryRiskDecision::Allow { risk_mult, risk_note, supersede_news_only_story } => {
                (risk_mult, risk_note, supersede_news_only_story)
            }
            EntryRiskDecision::Skip { reason } => {
                tracing::info!(source, coin, side, ?story_id, reason = %reason, "skipped catalyst paper trade by risk engine");
                return None;
            }
        }
    };

    if supersede_news_only {
        if let Some(sid) = story_id {
            supersede_duplicate_news_only(&client, sid, coin, entry_price, opened_at).await;
        }
    }

    let risk = (entry_price - stop_price).abs();
    let (tp1_mult, tp2_mult) = if source == "news" {
        (NEWS_PARTIAL_TP1_R, NEWS_RUNNER_TP2_R)
    } else {
        (NEWS_TP1_R, NEWS_TP2_R)
    };
    let (target_2r, target_3r) = if side == "long" {
        (entry_price + tp1_mult * risk, entry_price + tp2_mult * risk)
    } else {
        (entry_price - tp1_mult * risk, entry_price - tp2_mult * risk)
    };
    let expires_at = opened_at + NEWS_EXPIRY_MS;
    let archetype = format!("{source}_{category}");

    let pt = insert_paper_trade(
        &client,
        opened_at,
        coin,
        side,
        source,
        entry_price,
        stop_price,
        target_2r,
        target_3r,
        risk_pct,
        &stop_reason,
        &archetype,
        relevance_p,
        models_agreed,
        expires_at,
        risk_mult,
        &risk_note,
        story_id,
    )
    .await
    .ok()?;

    tracing::info!(
        id = pt.id,
        source,
        coin,
        side,
        entry = entry_price,
        stop = stop_price,
        tp1 = target_2r,
        tp2 = target_3r,
        risk_pct = format!("{risk_pct:.2}%"),
        risk_mult = format!("{risk_mult:.2}x"),
        risk_note = %risk_note,
        stop_reason = %stop_reason,
        "opened catalyst news shadow paper trade (2h)"
    );
    Some(pt)
}

/// Open a `gate_alert` (or `consensus_shadow`) paper trade gated by the global cross-track risk engine:
/// `<= 1.50%` stop cap, `12h` expiry, pure `2R` passive limit TP.
pub async fn maybe_open_from_alert(
    pool: &deadpool_postgres::Pool,
    coin: &str,
    entry_price: f64,
    brief: &Value,
    bundle: &DecisionBundle,
    alert_min_p: f64,
) -> Option<PaperTradeRow> {
    if !entry_price.is_finite() || entry_price <= 0.0 {
        return None;
    }
    let c = &bundle.consensus;
    let side = match c.bias.as_str() {
        "bullish" => "long",
        "bearish" => "short",
        _ => return None,
    };
    if c.models_agreed == Some(false) || c.alert_worthy < alert_min_p {
        return None;
    }
    let source = if bundle.mode == "gate" { "gate_alert" } else { "consensus_shadow" };
    let Ok(client) = pool.get().await else { return None };
    let opened_at = bundle.evaluated_at;
    let Ok((snapshot, open_positions)) = load_risk_inputs(&client, opened_at).await else { return None };

    let (stop_price, risk_pct, stop_reason) = select_structural_stop(side, coin, entry_price, brief);
    let quarantine = shadow_quarantine_tag(source, Some(&c.archetype), env_true("TRADOOR_GATE_ALLOW_PASSIVE"));
    let (risk_mult, risk_note) = if let Some(tag) = quarantine {
        // Record & grade quarantined archetype honestly at 0.0x live budget without blocking live slots.
        let min_stop = if matches!(coin, "BTC" | "ETH") { MIN_STOP_PCT_MAJOR * 100.0 } else { MIN_STOP_PCT_ALT * 100.0 };
        if risk_pct < min_stop - EPS || risk_pct > MAX_STOP_PCT * 100.0 + EPS {
            return None;
        }
        if open_positions.iter().any(|p| p.source == source && p.coin == coin) {
            return None;
        }
        (0.0, tag.to_string())
    } else {
        match evaluate_entry_risk(
            &snapshot,
            &open_positions,
            source,
            coin,
            side,
            risk_pct,
            None,
            false,
        ) {
            EntryRiskDecision::Allow { risk_mult, risk_note, .. } => (risk_mult, risk_note),
            EntryRiskDecision::Skip { reason } => {
                tracing::info!(source, coin, side, risk_pct = format!("{risk_pct:.2}%"), reason = %reason, "skipped alert paper trade by risk engine");
                return None;
            }
        }
    };

    let risk = (entry_price - stop_price).abs();
    let (target_2r, target_3r) = if side == "long" {
        (entry_price + 2.0 * risk, entry_price + 3.0 * risk)
    } else {
        (entry_price - 2.0 * risk, entry_price - 3.0 * risk)
    };
    let expires_at = opened_at + EXPIRY_MS;

    let pt = insert_paper_trade(
        &client,
        opened_at,
        coin,
        side,
        source,
        entry_price,
        stop_price,
        target_2r,
        target_3r,
        risk_pct,
        &stop_reason,
        &c.archetype,
        c.alert_worthy,
        c.models_agreed,
        expires_at,
        risk_mult,
        &risk_note,
        None,
    )
    .await
    .ok()?;

    tracing::info!(
        id = pt.id,
        source,
        coin,
        side,
        entry = entry_price,
        stop = stop_price,
        target_2r,
        risk_pct = format!("{risk_pct:.2}%"),
        risk_mult = format!("{risk_mult:.2}x"),
        risk_note = %risk_note,
        stop_reason = %stop_reason,
        "opened shadow paper trade (12h)"
    );
    Some(pt)
}

/// Open a standalone `ai` paper trade gated by the global cross-track risk engine:
/// - `0R` additive when `gate_alert` already holds the same coin/side (decoupled meta-filter)
/// - `<= 1.50%` stop cap, `12h` expiry, pure `2R` passive limit TP
/// - Daily stop (`-1.5R`), DD throttling (`-4R -> 0.5x`, `-6R -> 0x`), and rolling 30-trade calibration kill-switch.
pub async fn open_ai_paper_trade(
    pool: &deadpool_postgres::Pool,
    coin: &str,
    side: &str,
    entry_price: f64,
    brief: &Value,
    action_p: f64,
    trigger: &str,
) -> Result<PaperTradeRow, String> {
    if !entry_price.is_finite() || entry_price <= 0.0 || !matches!(side, "long" | "short") {
        return Err("invalid entry or side".into());
    }
    let client = pool.get().await.map_err(|_| "database is busy".to_string())?;
    let opened_at = now_ms();
    let (snapshot, open_positions) = load_risk_inputs(&client, opened_at).await.map_err(|_| "database error".to_string())?;

    let (stop_price, risk_pct, stop_reason) = select_structural_stop(side, coin, entry_price, brief);
    let (risk_mult, risk_note) = match evaluate_entry_risk(
        &snapshot,
        &open_positions,
        "ai",
        coin,
        side,
        risk_pct,
        None,
        false,
    ) {
        EntryRiskDecision::Allow { risk_mult, risk_note, .. } => (risk_mult, risk_note),
        EntryRiskDecision::Skip { reason } => {
            tracing::info!(source = "ai", coin, side, trigger, risk_pct = format!("{risk_pct:.2}%"), reason = %reason, "ai trader skipped by risk engine");
            return Err(reason);
        }
    };

    let risk = (entry_price - stop_price).abs();
    let (target_2r, target_3r) = if side == "long" {
        (entry_price + 2.0 * risk, entry_price + 3.0 * risk)
    } else {
        (entry_price - 2.0 * risk, entry_price - 3.0 * risk)
    };
    let trigger_tag = trigger.split(':').next().unwrap_or(trigger);
    let archetype = format!("ai_{trigger_tag}");
    let expires_at = opened_at + EXPIRY_MS;

    let pt = insert_paper_trade(
        &client,
        opened_at,
        coin,
        side,
        "ai",
        entry_price,
        stop_price,
        target_2r,
        target_3r,
        risk_pct,
        &stop_reason,
        &archetype,
        action_p,
        Some(true),
        expires_at,
        risk_mult,
        &risk_note,
        None,
    )
    .await?;

    tracing::info!(
        id = pt.id,
        source = "ai",
        coin,
        side,
        trigger,
        entry = entry_price,
        stop = stop_price,
        target_2r,
        risk_pct = format!("{risk_pct:.2}%"),
        risk_mult = format!("{risk_mult:.2}x"),
        risk_note = %risk_note,
        "opened ai shadow paper trade (12h)"
    );
    Ok(pt)
}

// ---------------------------------------------------------------- Mark-to-Market Updater

/// Update live MFE/MAE highs/lows, handle `news` 60% partial TP + stop move to `+0.15R`,
/// and close exits with honest VIP-0 net-of-cost R (`gross_r`, `fee_r`, `slippage_r`, `funding_r`, `net_r`).
pub async fn update_open_paper_trades(state: &AppState) -> usize {
    let Ok(client) = state.work.get().await else { return 0 };
    let Ok(rows) = client
        .query(
            "SELECT id, opened_at, coin, side, source, entry_price, stop_price, target_2r, target_3r,
                    risk_pct, high_price, low_price, expires_at,
                    COALESCE(partial_tp_hit, FALSE), partial_tp_price, COALESCE(partial_tp_frac, 0.0), partial_tp_r
             FROM whale_paper_trade
             WHERE status = 'open'
             ORDER BY opened_at ASC",
            &[],
        )
        .await
    else {
        return 0;
    };
    if rows.is_empty() {
        return 0;
    }

    let now = now_ms();
    let mut prices: HashMap<String, f64> = HashMap::new();
    let mut funding_rates: HashMap<String, Option<f64>> = HashMap::new();
    let mut closed = 0usize;

    for r in rows {
        let id: i64 = r.get(0);
        let opened_at: i64 = r.get(1);
        let coin: String = r.get(2);
        let side: String = r.get(3);
        let source: String = r.get(4);
        let entry: f64 = r.get(5);
        let stop: f64 = r.get(6);
        let target_2r: f64 = r.get(7);
        let target_3r: f64 = r.get(8);
        let risk_pct: f64 = r.get(9);
        let high_prev: f64 = r.get(10);
        let low_prev: f64 = r.get(11);
        let expires_at: Option<i64> = r.get(12);
        let partial_hit: bool = r.get(13);
        let partial_px: Option<f64> = r.get(14);
        let partial_frac: f64 = r.get(15);
        let partial_r: Option<f64> = r.get(16);

        let mark = if let Some(&p) = prices.get(&coin) {
            p
        } else {
            let brief = build_coin_brief(state, &coin, 5, false).await;
            let Some(p) = brief["price"].as_f64().filter(|v| v.is_finite() && *v > 0.0) else {
                continue;
            };
            prices.insert(coin.clone(), p);
            p
        };

        let new_high = high_prev.max(mark);
        let new_low = low_prev.min(mark);
        match evaluate_open_trade_step(
            &source,
            &side,
            entry,
            stop,
            target_2r,
            target_3r,
            risk_pct,
            opened_at,
            expires_at,
            partial_hit,
            partial_px,
            partial_frac,
            partial_r,
            mark,
            now,
        ) {
            Some(TradeExitStep::PartialTp { partial_price, partial_frac: pf, partial_r: pr, new_stop_price }) => {
                if client
                    .execute(
                        "UPDATE whale_paper_trade
                         SET high_price = $2, low_price = $3,
                             partial_tp_hit = TRUE, partial_tp_price = $4, partial_tp_at = $5,
                             partial_tp_frac = $6, partial_tp_r = $7, stop_price = $8
                         WHERE id = $1 AND status = 'open'",
                        &[&id, &new_high, &new_low, &partial_price, &now, &pf, &pr, &new_stop_price],
                    )
                    .await
                    .is_ok()
                {
                    tracing::info!(
                        id,
                        source = %source,
                        coin = %coin,
                        side = %side,
                        partial_px = partial_price,
                        partial_frac = pf,
                        new_stop = new_stop_price,
                        "took partial limit TP1 and moved stop to +0.15R"
                    );
                }
            }
            Some(TradeExitStep::Closed {
                status,
                exit_price,
                gross_r,
                pnl_pct,
                exit_cost_kind,
                partial_tp_hit: out_partial_hit,
                partial_tp_price: out_partial_px,
                partial_tp_frac: out_partial_frac,
                partial_tp_r: out_partial_r,
            }) => {
                let live_rate8h = if let Some(&rate) = funding_rates.get(&coin) {
                    rate
                } else {
                    let rate = state.funding.cached_summary(&coin).await.map(|s| s.rate8h);
                    funding_rates.insert(coin.clone(), rate);
                    rate
                };
                let costs = compute_trade_costs(
                    &source,
                    &side,
                    risk_pct,
                    opened_at,
                    now,
                    exit_cost_kind,
                    if out_partial_hit { out_partial_frac } else { 0.0 },
                    live_rate8h,
                );
                let net_r = gross_r - costs.cost_r;
                let partial_at_opt = (out_partial_hit && !partial_hit).then_some(now);
                if client
                    .execute(
                        "UPDATE whale_paper_trade
                         SET status = $2, high_price = $3, low_price = $4,
                             exit_price = $5, exit_at = $6,
                             gross_r = $7, fee_r = $8, slippage_r = $9, funding_r = $10,
                             net_r = $11, realized_r = $11, pnl_pct = $12,
                             partial_tp_hit = $13,
                             partial_tp_price = COALESCE(partial_tp_price, $14),
                             partial_tp_at = COALESCE(partial_tp_at, $15),
                             partial_tp_frac = GREATEST(partial_tp_frac, $16),
                             partial_tp_r = COALESCE(partial_tp_r, $17)
                         WHERE id = $1 AND status = 'open'",
                        &[
                            &id,
                            &status,
                            &new_high,
                            &new_low,
                            &exit_price,
                            &now,
                            &gross_r,
                            &costs.fee_r,
                            &costs.slippage_r,
                            &costs.funding_r,
                            &net_r,
                            &pnl_pct,
                            &out_partial_hit,
                            &out_partial_px,
                            &partial_at_opt,
                            &out_partial_frac,
                            &out_partial_r,
                        ],
                    )
                    .await
                    .is_ok()
                {
                    tracing::info!(
                        id,
                        source = %source,
                        coin = %coin,
                        side = %side,
                        status,
                        gross_r = format!("{gross_r:+.2}R"),
                        cost_r = format!("-{:.3}R", costs.cost_r),
                        net_r = format!("{net_r:+.2}R"),
                        pnl_pct = format!("{pnl_pct:+.2}%"),
                        "closed shadow paper trade (net of VIP-0 costs)"
                    );
                    closed += 1;
                }
            }
            None => {
                if new_high > high_prev || new_low < low_prev {
                    let _ = client
                        .execute(
                            "UPDATE whale_paper_trade SET high_price = $2, low_price = $3 WHERE id = $1",
                            &[&id, &new_high, &new_low],
                        )
                        .await;
                }
            }
        }
    }
    closed
}

// ---------------------------------------------------------------- Reporting & Telemetry

pub fn compute_paper_report(rows: &[PaperTradeRow], hours: i64) -> PaperReport {
    let start_eq = paper_equity_usd();
    let single_source = rows
        .first()
        .map(|r| r.source.as_str())
        .filter(|s| rows.iter().all(|r| r.source == *s));
    let single_shadow = matches!(single_source, Some("news_only"))
        || (single_source == Some("ai") && !ai_live_budget());
    let mut rep = PaperReport {
        hours,
        total_trades: rows.len(),
        starting_balance_usd: start_eq,
        ending_balance_usd: start_eq,
        risk_per_r_pct: single_source.map(source_risk_per_r_pct).unwrap_or(0.40),
        ..Default::default()
    };
    let mut pnl_usd = 0.0;
    let mut risk_sum = 0.0;
    let mut pos_net_r = 0.0;
    let mut neg_net_r = 0.0;
    let mut pos_gross_r = 0.0;
    let mut neg_gross_r = 0.0;
    let mut cost_sum = 0.0;
    let mut cost_n = 0usize;
    let mut fee_sum = 0.0;
    let mut fee_n = 0usize;
    let mut slip_sum = 0.0;
    let mut slip_n = 0usize;
    let mut fund_sum = 0.0;
    let mut fund_n = 0usize;

    let mut closed_chrono: Vec<&PaperTradeRow> = Vec::new();
    for r in rows {
        risk_sum += r.risk_pct;
        if r.status == "open" {
            rep.open_count += 1;
        } else if r.status == "superseded" {
            // Superseded duplicate shadow rows are audited in DB but excluded from closed scorecard stats.
            continue;
        } else {
            rep.closed_count += 1;
            match r.status.as_str() {
                "tp2" => rep.tp2_hits += 1,
                "tp3" => rep.tp3_hits += 1,
                "tp1_be" => rep.tp1_be_hits += 1,
                "stopped" => rep.stopped_hits += 1,
                "expired" => rep.expired_hits += 1,
                _ => {}
            }
            if let Some(nr) = r.effective_net_r() {
                let gr = r.effective_gross_r().unwrap_or(nr);
                rep.net_total_r += nr;
                rep.total_r += nr;
                rep.gross_total_r += gr;
                rep.weighted_net_total_r += nr * r.risk_mult;
                let bal_mult = if single_shadow { 1.0 } else { r.risk_mult };
                pnl_usd += nr * bal_mult * start_eq * (source_risk_per_r_pct(&r.source) / 100.0);

                if nr > 0.0 {
                    rep.wins += 1;
                    pos_net_r += nr;
                } else {
                    rep.losses += 1;
                    neg_net_r += nr.abs();
                }
                if gr > 0.0 {
                    pos_gross_r += gr;
                } else {
                    neg_gross_r += gr.abs();
                }
                if let Some(c) = r.effective_cost_r() {
                    cost_sum += c;
                    cost_n += 1;
                }
                if let Some(f) = r.fee_r {
                    fee_sum += f;
                    fee_n += 1;
                }
                if let Some(s) = r.slippage_r {
                    slip_sum += s;
                    slip_n += 1;
                }
                if let Some(fu) = r.funding_r {
                    fund_sum += fu;
                    fund_n += 1;
                }
                closed_chrono.push(r);
            }
        }
    }
    closed_chrono.sort_by_key(|r| (r.exit_at.unwrap_or(r.opened_at), r.id));

    let mut cum_net = 0.0_f64;
    let mut peak_net = 0.0_f64;
    let mut max_dd_net = 0.0_f64;
    let mut cum_gross = 0.0_f64;
    let mut peak_gross = 0.0_f64;
    let mut max_dd_gross = 0.0_f64;
    for r in closed_chrono {
        let nr = r.effective_net_r().unwrap_or(0.0);
        let gr = r.effective_gross_r().unwrap_or(nr);
        cum_net += nr;
        if cum_net > peak_net {
            peak_net = cum_net;
        }
        max_dd_net = max_dd_net.max(peak_net - cum_net);

        cum_gross += gr;
        if cum_gross > peak_gross {
            peak_gross = cum_gross;
        }
        max_dd_gross = max_dd_gross.max(peak_gross - cum_gross);

        rep.equity_curve.push(EquityPoint {
            at: r.exit_at.unwrap_or(r.opened_at),
            coin: r.coin.clone(),
            side: r.side.clone(),
            status: r.status.clone(),
            realized_r: nr,
            gross_r: gr,
            net_r: nr,
            cum_r: cum_net,
            cum_gross_r: cum_gross,
        });
    }

    rep.max_drawdown_r = max_dd_net;
    rep.gross_max_drawdown_r = max_dd_gross;
    rep.pnl_usd = pnl_usd;
    rep.ending_balance_usd = start_eq + pnl_usd;
    rep.return_pct = if start_eq > 0.0 { pnl_usd / start_eq * 100.0 } else { 0.0 };
    if !rows.is_empty() {
        rep.avg_risk_pct = Some(risk_sum / rows.len() as f64);
    }
    if rep.closed_count > 0 {
        rep.win_rate = Some(rep.wins as f64 / rep.closed_count as f64);
        rep.expectancy_r = Some(rep.net_total_r / rep.closed_count as f64);
        rep.net_expectancy_r = rep.expectancy_r;
        rep.gross_expectancy_r = Some(rep.gross_total_r / rep.closed_count as f64);
    }
    if cost_n > 0 {
        rep.avg_cost_r = Some(cost_sum / cost_n as f64);
    }
    if fee_n > 0 {
        rep.avg_fee_r = Some(fee_sum / fee_n as f64);
    }
    if slip_n > 0 {
        rep.avg_slippage_r = Some(slip_sum / slip_n as f64);
    }
    if fund_n > 0 {
        rep.avg_funding_r = Some(fund_sum / fund_n as f64);
    }
    if neg_net_r > 0.0 {
        rep.profit_factor = Some(pos_net_r / neg_net_r);
    } else if pos_net_r > 0.0 {
        rep.profit_factor = Some(99.0);
    }
    if neg_gross_r > 0.0 {
        rep.gross_profit_factor = Some(pos_gross_r / neg_gross_r);
    } else if pos_gross_r > 0.0 {
        rep.gross_profit_factor = Some(99.0);
    }
    rep
}

pub async fn load_paper_trades(
    pool: &deadpool_postgres::Pool,
    hours: i64,
    coin: Option<&str>,
) -> anyhow::Result<Vec<PaperTradeRow>> {
    let client = pool.get().await?;
    let since = now_ms() - hours.clamp(1, 24 * 90) * 3_600_000;
    let sql_all = "SELECT id, opened_at, coin, side, source, entry_price, stop_price, target_2r, target_3r,
                          risk_pct, stop_reason, archetype, alert_p, models_agreed, status,
                          high_price, low_price, exit_price, exit_at, realized_r, pnl_pct, expires_at,
                          gross_r, net_r, fee_r, slippage_r, funding_r, COALESCE(risk_mult, 1.0), risk_note,
                          COALESCE(partial_tp_hit, FALSE), partial_tp_price, partial_tp_at,
                          COALESCE(partial_tp_frac, 0.0), partial_tp_r, story_id
                   FROM whale_paper_trade
                   WHERE opened_at >= $1 OR status = 'open'
                   ORDER BY opened_at DESC
                   LIMIT 500";
    let sql_coin = "SELECT id, opened_at, coin, side, source, entry_price, stop_price, target_2r, target_3r,
                           risk_pct, stop_reason, archetype, alert_p, models_agreed, status,
                           high_price, low_price, exit_price, exit_at, realized_r, pnl_pct, expires_at,
                           gross_r, net_r, fee_r, slippage_r, funding_r, COALESCE(risk_mult, 1.0), risk_note,
                           COALESCE(partial_tp_hit, FALSE), partial_tp_price, partial_tp_at,
                           COALESCE(partial_tp_frac, 0.0), partial_tp_r, story_id
                    FROM whale_paper_trade
                    WHERE (opened_at >= $1 OR status = 'open') AND coin = $2
                    ORDER BY opened_at DESC
                    LIMIT 500";
    let rows = match coin {
        Some(c) => client.query(sql_coin, &[&since, &c]).await?,
        None => client.query(sql_all, &[&since]).await?,
    };
    Ok(rows
        .into_iter()
        .map(|r| {
            let fee_r: Option<f64> = r.get(24);
            let slippage_r: Option<f64> = r.get(25);
            let funding_r: Option<f64> = r.get(26);
            let cost_r = match (fee_r, slippage_r, funding_r) {
                (Some(f), Some(s), Some(fu)) => Some(f + s + fu),
                _ => None,
            };
            PaperTradeRow {
                id: r.get(0),
                opened_at: r.get(1),
                coin: r.get(2),
                side: r.get(3),
                source: r.get(4),
                entry_price: r.get(5),
                stop_price: r.get(6),
                target_2r: r.get(7),
                target_3r: r.get(8),
                risk_pct: r.get(9),
                stop_reason: r.get(10),
                archetype: r.get(11),
                alert_p: r.get(12),
                models_agreed: r.get(13),
                status: r.get(14),
                high_price: r.get(15),
                low_price: r.get(16),
                exit_price: r.get(17),
                exit_at: r.get(18),
                realized_r: r.get(19),
                pnl_pct: r.get(20),
                expires_at: r.get(21),
                gross_r: r.get(22),
                net_r: r.get(23),
                cost_r,
                fee_r,
                slippage_r,
                funding_r,
                risk_mult: r.get(27),
                risk_note: r.get(28),
                partial_tp_hit: r.get(29),
                partial_tp_price: r.get(30),
                partial_tp_at: r.get(31),
                partial_tp_frac: r.get(32),
                partial_tp_r: r.get(33),
                story_id: r.get(34),
            }
        })
        .collect())
}

/// Group paper trades by `source` (`gate_alert`, `news_only`, `news`, `ai`, ...) and compute a report for each.
pub fn compute_reports_by_source(rows: &[PaperTradeRow], hours: i64) -> serde_json::Map<String, Value> {
    let mut grouped: BTreeMap<&str, Vec<PaperTradeRow>> = BTreeMap::new();
    for r in rows {
        grouped.entry(r.source.as_str()).or_default().push(r.clone());
    }
    grouped
        .into_iter()
        .map(|(src, group)| (src.to_string(), json!(compute_paper_report(&group, hours))))
        .collect()
}

fn source_label(src: &str, ai_live: bool) -> &str {
    match src {
        "gate_alert" => "Whale gate (12h)",
        "consensus_shadow" => "Whale consensus (12h)",
        "news_only" => "News only [shadow_do_not_deploy]",
        "news" => "News + tape (2h)",
        "ai" if !ai_live => "AI trader (12h) [shadow_ai_probation]",
        "ai" => "AI trader (12h)",
        other => other,
    }
}

fn fmt_px(p: f64) -> String {
    let a = p.abs();
    let d = if a >= 100.0 { 2 } else if a >= 1.0 { 4 } else { 5 };
    format_price(p, Some(d))
}

pub fn format_telegram_paper_report(report: &PaperReport, rows: &[PaperTradeRow]) -> String {
    let pct = |o: Option<f64>| o.map_or_else(|| "n/a".into(), |v| format!("{:.0}%", v * 100.0));
    let exp = report.expectancy_r.map_or_else(|| "n/a".into(), |v| format!("{v:+.2}R"));
    let pf = report.profit_factor.map_or_else(|| "n/a".into(), |v| format!("{v:.2}"));
    let cost_s = report.avg_cost_r.map_or_else(String::new, |c| format!(" · Avg Cost -{c:.2}R"));
    let mut lines = vec![
        format!("Shadow Paper-Trade R-Multiple Tracker ({}h)", report.hours),
        format!(
            "Trades: {} total ({} open · {} closed: {}W / {}L) · Win {}",
            report.total_trades,
            report.open_count,
            report.closed_count,
            report.wins,
            report.losses,
            pct(report.win_rate),
        ),
        format!(
            "Net R: {:+.2}R (Gross {:+.2}R{cost_s}) · Exp: {exp} · PF: {pf} · Max DD: -{:.2}R",
            report.net_total_r, report.gross_total_r, report.max_drawdown_r,
        ),
        format!(
            "Exits: TP2={} · TP3={} · TP1+BE={} · Stopped={} · Expired={}",
            report.tp2_hits, report.tp3_hits, report.tp1_be_hits, report.stopped_hits, report.expired_hits,
        ),
    ];

    let mut by_src: BTreeMap<&str, Vec<PaperTradeRow>> = BTreeMap::new();
    for r in rows {
        by_src.entry(r.source.as_str()).or_default().push(r.clone());
    }
    let ai_live = ai_live_budget();
    if !by_src.is_empty() {
        lines.push(String::new());
        lines.push("By Source:".into());
        for (src, group) in &by_src {
            let sr = compute_paper_report(group, report.hours);
            let sexp = sr.expectancy_r.map_or_else(|| "n/a".into(), |v| format!("{v:+.2}R"));
            lines.push(format!(
                "  {}: {} ({} open · {}W/{}L) · Win {} · Net {:+.2}R (Gross {:+.2}R) · Exp {}",
                source_label(src, ai_live),
                sr.total_trades,
                sr.open_count,
                sr.wins,
                sr.losses,
                pct(sr.win_rate),
                sr.net_total_r,
                sr.gross_total_r,
                sexp,
            ));
        }
    }

    let open: Vec<&PaperTradeRow> = rows.iter().filter(|r| r.status == "open").collect();
    if !open.is_empty() {
        lines.push(String::new());
        lines.push("Open Shadow Positions:".into());
        for t in open.iter().take(6) {
            let icon = if t.side == "long" { "🟢" } else { "🔴" };
            let arch = t
                .archetype
                .as_deref()
                .map(humanize_archetype)
                .unwrap_or_else(|| "Consensus".into());
            let risk = t.entry_price * (t.risk_pct / 100.0);
            let tp_r = if risk > 0.0 { (t.target_2r - t.entry_price).abs() / risk } else { 2.0 };
            let mult_tag = format!("{:.2}x", t.risk_mult);
            let part_tag = if t.partial_tp_hit { " · TP1 HIT" } else { "" };
            lines.push(format!(
                "{icon} [{} {mult_tag}] {} {} @ {} · Stop {} ({:.2}%, {}) · {:.1}R {}{part_tag}",
                t.source,
                t.coin,
                t.side.to_uppercase(),
                fmt_px(t.entry_price),
                fmt_px(t.stop_price),
                t.risk_pct,
                t.stop_reason,
                tp_r,
                fmt_px(t.target_2r),
            ));
            lines.push(format!("   └ {arch}"));
        }
    }

    let closed: Vec<&PaperTradeRow> = rows.iter().filter(|r| r.status != "open" && r.status != "superseded").take(5).collect();
    if !closed.is_empty() {
        lines.push(String::new());
        lines.push("Recent Closed:".into());
        for t in closed {
            let nr = t.effective_net_r().unwrap_or(0.0);
            let gr = t.effective_gross_r().unwrap_or(nr);
            let icon = if nr > 0.0 { "✅" } else { "❌" };
            lines.push(format!(
                "{icon} [{} {:.2}x] {} {} ({}) · Net {:+.2}R (Gross {:+.2}R) · stop {}",
                t.source,
                t.risk_mult,
                t.coin,
                t.side.to_uppercase(),
                t.status.to_uppercase(),
                nr,
                gr,
                t.stop_reason,
            ));
        }
    }
    if rows.is_empty() {
        lines.push(String::new());
        lines.push("No consensus paper trades opened yet — trades auto-open on 2/2 Consensus directional alerts with Whale VWAP / wall stops.".into());
    }
    lines.join("\n")
}

/// Compact summary JSON embedded inside `GET /api/whales/decisions/eval`.
pub async fn compact_summary_json(pool: &deadpool_postgres::Pool, hours: i64, coin: Option<&str>) -> Value {
    let Ok(rows) = load_paper_trades(pool, hours, coin).await else {
        return Value::Null;
    };
    let report = compute_paper_report(&rows, hours);
    let by_source = compute_reports_by_source(&rows, hours);
    let risk = load_portfolio_risk_snapshot(pool, now_ms()).await.ok();
    let open: Vec<&PaperTradeRow> = rows.iter().filter(|r| r.status == "open").take(5).collect();
    let recent_closed: Vec<&PaperTradeRow> = rows.iter().filter(|r| r.status != "open" && r.status != "superseded").take(5).collect();
    json!({
        "report": report,
        "bySource": by_source,
        "risk": risk,
        "open": open,
        "recentClosed": recent_closed,
    })
}

// ---------------------------------------------------------------- HTTP Handler

#[derive(Deserialize)]
pub struct PaperQuery {
    pub hours: Option<i64>,
    pub coin: Option<String>,
    pub source: Option<String>,
}

fn valid_source(s: &str) -> bool {
    (1..=32).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// `GET /api/whales/paper-trades?hours=168&coin=&source=`
pub async fn get_paper_trades(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Query(q): Query<PaperQuery>,
) -> ApiResult<Json<Value>> {
    crate::decisions::require_desk_read_auth(&state, &headers, "read paper trades").await?;
    let hours = q.hours.unwrap_or(168).clamp(1, 24 * 90);
    let coin = q
        .coin
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_uppercase);
    if let Some(c) = coin.as_deref() {
        if !valid_coin(c) {
            return Err(ApiError::bad_request("invalid coin"));
        }
    }
    let source = q
        .source
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    if let Some(s) = source.as_deref() {
        if !valid_source(s) {
            return Err(ApiError::bad_request("invalid source"));
        }
    }
    let now = now_ms();
    let all_rows = load_paper_trades(&state.pool, hours, coin.as_deref()).await?;
    let risk = load_portfolio_risk_snapshot(&state.pool, now).await.ok();
    let by_source = compute_reports_by_source(&all_rows, hours);
    let view_rows: Vec<PaperTradeRow> = match source.as_deref() {
        Some(src) => all_rows.into_iter().filter(|r| r.source == src).collect(),
        None => all_rows,
    };
    let report = compute_paper_report(&view_rows, hours);
    let open: Vec<&PaperTradeRow> = view_rows.iter().filter(|r| r.status == "open").collect();
    let closed: Vec<&PaperTradeRow> = view_rows.iter().filter(|r| r.status != "open").take(30).collect();
    Ok(Json(json!({
        "now": now,
        "report": report,
        "bySource": by_source,
        "risk": risk,
        "open": open,
        "closed": closed,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_row(id: i64, at: i64, source: &str, status: &str, gross_r: Option<f64>, net_r: Option<f64>, risk_mult: f64) -> PaperTradeRow {
        let cost = match (gross_r, net_r) {
            (Some(g), Some(n)) => Some(g - n),
            _ => None,
        };
        PaperTradeRow {
            id,
            opened_at: at,
            coin: "BTC".into(),
            side: "long".into(),
            source: source.into(),
            entry_price: 100.0,
            stop_price: 99.0,
            target_2r: 102.0,
            target_3r: 103.0,
            risk_pct: 1.0,
            stop_reason: "Whale Buy VWAP".into(),
            archetype: Some("spot_led_breakout".into()),
            alert_p: Some(0.8),
            models_agreed: Some(true),
            status: status.into(),
            high_price: 102.0,
            low_price: 99.0,
            exit_price: gross_r.map(|r| 100.0 + r),
            exit_at: gross_r.map(|_| at + 3_600_000),
            realized_r: net_r.or(gross_r),
            gross_r,
            net_r,
            cost_r: cost,
            fee_r: cost.map(|c| c * 0.7),
            slippage_r: cost.map(|c| c * 0.3),
            funding_r: cost.map(|_| 0.0),
            risk_mult,
            risk_note: Some("ok".into()),
            partial_tp_hit: false,
            partial_tp_price: None,
            partial_tp_at: None,
            partial_tp_frac: 0.0,
            partial_tp_r: None,
            story_id: None,
            pnl_pct: gross_r,
            expires_at: None,
        }
    }

    #[test]
    fn cost_to_r_math_matches_binance_vip0_spec() {
        // Normal gate_alert stop-out: 5bp entry + 5bp stop = 10bp fee, 2bp + 2bp = 4bp slip, 1 funding slot = 1bp.
        // At risk_pct = 1.0%: fee_r = 0.10, slip_r = 0.04, fund_r = 0.01 -> cost_r = 0.15.
        let t0 = 1_000; // 00:00:01 UTC
        let t1 = EIGHT_H_MS + 1_000; // 08:00:01 UTC (1 boundary crossed)
        let c = compute_trade_costs("gate_alert", "long", 1.0, t0, t1, ExitCostKind::TakerExit, 0.0, None);
        assert_eq!(c.funding_slots, 1);
        assert!((c.fee_r - 0.10).abs() < 1e-9);
        assert!((c.slippage_r - 0.04).abs() < 1e-9);
        assert!((c.funding_r - 0.01).abs() < 1e-9);
        assert!((c.cost_r - 0.15).abs() < 1e-9);

        // Passive limit TP exit on 1.0% stop (0 funding slots): 5bp + 2bp = 7bp fee, 2bp + 0bp = 2bp slip -> 0.09R.
        let tp = compute_trade_costs("gate_alert", "long", 1.0, t0, t0 + 3_600_000, ExitCostKind::LimitTp, 0.0, None);
        assert_eq!(tp.funding_slots, 0);
        assert!((tp.fee_r - 0.07).abs() < 1e-9);
        assert!((tp.slippage_r - 0.02).abs() < 1e-9);
        assert!((tp.cost_r - 0.09).abs() < 1e-9);

        // Tight-stop news_only (0.50% stop, 5bp fast-tape entry slip + 2bp stop slip = 7bp slip, 10bp fee):
        // fee_r = 0.10 / 0.50 = 0.20, slip_r = 0.07 / 0.50 = 0.14 -> cost_r = 0.34R!
        let no = compute_trade_costs("news_only", "short", 0.50, t0, t0 + 600_000, ExitCostKind::TakerExit, 0.0, None);
        assert!((no.fee_r - 0.20).abs() < 1e-9);
        assert!((no.slippage_r - 0.14).abs() < 1e-9);
        assert!((no.cost_r - 0.34).abs() < 1e-9);

        // News 60% partial TP + 40% BE stop (taker): exit fee = 0.6*0.02 + 0.4*0.05 = 0.032; exit slip = 0.4*0.02 = 0.008.
        let part = compute_trade_costs("news", "long", 1.0, t0, t0 + 3_600_000, ExitCostKind::TakerExit, 0.60, None);
        assert!((part.fee_r - 0.082).abs() < 1e-9);
        assert!((part.slippage_r - 0.028).abs() < 1e-9);
        assert!((part.cost_r - 0.110).abs() < 1e-9);

        // Live signed funding: positive +0.0002 (2bp/8h) -> long pays +0.02R, short receives -0.02R.
        let f_long = compute_trade_costs("ai", "long", 1.0, t0, t1, ExitCostKind::LimitTp, 0.0, Some(0.0002));
        let f_short = compute_trade_costs("ai", "short", 1.0, t0, t1, ExitCostKind::LimitTp, 0.0, Some(0.0002));
        assert!((f_long.funding_r - 0.02).abs() < 1e-9);
        assert!((f_short.funding_r + 0.02).abs() < 1e-9);
    }

    #[test]
    fn picks_whale_vwap_stop_within_150_cap_and_surfaces_overcap_for_skip() {
        // Whale Buy VWAP at 1.2% (buffered 1.3% <= 1.50%) is picked before L2 wall.
        let brief = json!({
            "confluence": {
                "keyLevels": [
                    { "kind": "l2_wall", "side": "buy", "price": 49_500.0 },
                    { "kind": "whale_buy_vwap", "side": "buy", "price": 49_400.0 },
                    { "kind": "whale_sell_vwap", "side": "sell", "price": 50_650.0 }
                ]
            }
        });
        let (stop, risk_pct, reason) = select_structural_stop("long", "BTC", 50_000.0, &brief);
        assert_eq!(reason, "Whale Buy VWAP");
        assert!((stop - 49_400.0 * 0.999).abs() < 1e-6);
        assert!(risk_pct > 1.2 && risk_pct <= 1.50);

        // Only structural level is at 2.0% -> surfaced > 1.50% so entry risk gate skips the trade!
        let wide = json!({
            "confluence": {
                "keyLevels": [
                    { "kind": "whale_buy_vwap", "side": "buy", "price": 49_000.0 }
                ]
            }
        });
        let (_, wide_risk, wide_reason) = select_structural_stop("long", "BTC", 50_000.0, &wide);
        assert_eq!(wide_reason, "Whale Buy VWAP");
        assert!(wide_risk > 1.50);

        let snap = compute_portfolio_risk_snapshot(&[], &[], 1_000_000);
        match evaluate_entry_risk(&snap, &[], "gate_alert", "BTC", "long", wide_risk, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("stop_exceeds_1.50pct"), "{reason}"),
            other => panic!("expected skip for >1.50% stop, got {other:?}"),
        }
        match evaluate_entry_risk(&snap, &[], "ai", "BTC", "long", 1.51, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("stop_exceeds_1.50pct"), "{reason}"),
            other => panic!("expected skip for ai >1.50% stop, got {other:?}"),
        }

        // Empty keyLevels -> Default 1.25% stop (inside 1.50% cap).
        let empty = json!({ "confluence": { "keyLevels": [] } });
        let (fb_stop, fb_risk, fb_reason) = select_structural_stop("short", "SOL", 100.0, &empty);
        assert_eq!(fb_reason, "Default 1.25% stop");
        assert!((fb_stop - 101.25).abs() < 1e-6);
        assert!((fb_risk - 1.25).abs() < 1e-6);
    }

    #[test]
    fn catalyst_stop_enforces_085_major_and_120_alt_floors() {
        // BTC major: 0.60% wall is below the new 0.85% floor, so ignored -> falls back to 1.00% default.
        let too_tight = json!({
            "confluence": { "keyLevels": [{ "kind": "l2_wall", "side": "buy", "price": 49_700.0 }] }
        });
        let (stop, risk, reason) = select_catalyst_stop("long", "BTC", 50_000.0, &too_tight);
        assert!((risk - 1.00).abs() < 1e-6);
        assert!((stop - 49_500.0).abs() < 1e-6);
        assert!(reason.contains("1.00%"));

        // BTC major: 0.90% wall (buffered ~1.00%) fits 0.85%..=1.50% -> picked.
        let valid_major = json!({
            "confluence": { "keyLevels": [{ "kind": "l2_wall", "side": "buy", "price": 49_550.0 }] }
        });
        let (_, risk2, reason2) = select_catalyst_stop("long", "BTC", 50_000.0, &valid_major);
        assert_eq!(reason2, "Bid Wall");
        assert!((0.85..=1.50).contains(&risk2));

        // SOL alt: 0.90% wall is below 1.20% alt floor -> falls back to 1.40% default.
        let tight_alt = json!({
            "confluence": { "keyLevels": [{ "kind": "l2_wall", "side": "sell", "price": 100.9 }] }
        });
        let (_, alt_risk, alt_reason) = select_catalyst_stop("short", "SOL", 100.0, &tight_alt);
        assert!((alt_risk - 1.40).abs() < 1e-6);
        assert!(alt_reason.contains("1.40%"));

        // SOL alt: 1.40% wall (buffered ~1.50%) fits 1.20%..=1.80% -> picked.
        let valid_alt = json!({
            "confluence": { "keyLevels": [{ "kind": "l2_wall", "side": "sell", "price": 101.4 }] }
        });
        let (_, alt_risk2, alt_reason2) = select_catalyst_stop("short", "SOL", 100.0, &valid_alt);
        assert_eq!(alt_reason2, "Ask Wall");
        assert!((1.20..=1.80).contains(&alt_risk2));
    }

    #[test]
    fn correlation_cap_priority_ai_dedup_and_news_only_isolation() {
        let now = 10 * DAY_MS;
        let mut open: Vec<OpenRiskPosition> = vec![
            // Shadow news_only open on BTC short MUST NOT count toward live budget or block gate_alert/news/ai!
            OpenRiskPosition { id: 1, coin: "BTC".into(), side: "short".into(), source: "news_only".into(), risk_mult: 0.0, story_id: Some(77) },
        ];
        let snap = compute_portfolio_risk_snapshot_with_config(&open, &[], now, 0, true);
        assert!(snap.ai_live_budget);
        assert_eq!(snap.open_live_count, 0);
        assert!((snap.net_directional_r).abs() < 1e-9);

        // 1st coin: gate_alert BTC short -> 1.00R!
        let d1 = evaluate_entry_risk(&snap, &open, "gate_alert", "BTC", "short", 1.0, None, false);
        assert_eq!(d1, EntryRiskDecision::Allow { risk_mult: 1.0, risk_note: "ok".into(), supersede_news_only_story: false });
        open.push(OpenRiskPosition { id: 2, coin: "BTC".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None });

        // AI decoupling: AI BTC short while gate_alert holds BTC short -> SKIPPED (0R additive)!
        let snap = compute_portfolio_risk_snapshot_with_config(&open, &[], now, 0, true);
        match evaluate_entry_risk(&snap, &open, "ai", "BTC", "short", 1.0, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("ai_decoupled_gate_alert_open"), "{reason}"),
            other => panic!("expected AI dedup skip, got {other:?}"),
        }

        // Priority: news BTC short while higher-priority gate_alert holds BTC short -> SKIPPED!
        match evaluate_entry_risk(&snap, &open, "news", "BTC", "short", 1.0, Some(88), false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("higher_priority_track_open"), "{reason}"),
            other => panic!("expected higher priority skip, got {other:?}"),
        }

        // 2nd correlated coin: news ETH short -> 0.50R (and supersedes any duplicate news_only on story 77)!
        let d2 = evaluate_entry_risk(&snap, &open, "news", "ETH", "short", 1.0, Some(77), false);
        assert_eq!(
            d2,
            EntryRiskDecision::Allow { risk_mult: 0.50, risk_note: "corr(0.50x,slot=2)".into(), supersede_news_only_story: true }
        );
        open.push(OpenRiskPosition { id: 3, coin: "ETH".into(), side: "short".into(), source: "news".into(), risk_mult: 0.50, story_id: Some(77) });

        // 3rd correlated coin: ai SOL short (orthogonal coin) -> 0.25R! Total net = -1.75R!
        let snap = compute_portfolio_risk_snapshot_with_config(&open, &[], now, 0, true);
        let d3 = evaluate_entry_risk(&snap, &open, "ai", "SOL", "short", 1.0, None, false);
        assert_eq!(
            d3,
            EntryRiskDecision::Allow { risk_mult: 0.25, risk_note: "corr(0.25x,slot=3)".into(), supersede_news_only_story: false }
        );
        open.push(OpenRiskPosition { id: 4, coin: "SOL".into(), side: "short".into(), source: "ai".into(), risk_mult: 0.25, story_id: None });

        // 4th same-direction trade (even on a 4th coin DOGE) -> BLOCKED at 1.75R net cap!
        let snap = compute_portfolio_risk_snapshot_with_config(&open, &[], now, 0, true);
        assert!((snap.net_directional_r + 1.75).abs() < 1e-9);
        match evaluate_entry_risk(&snap, &open, "gate_alert", "DOGE", "short", 1.0, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("correlated_portfolio_cap"), "{reason}"),
            other => panic!("expected 1.75R cap skip, got {other:?}"),
        }

        // news_only on a brand-new coin/story is still allowed strictly at risk_mult = 0.0 (shadow_do_not_deploy),
        // but blocked on ETH story 77 where `news` is already open!
        let d_no_ok = evaluate_entry_risk(&snap, &open, "news_only", "SOL", "short", 1.0, Some(99), false);
        assert_eq!(
            d_no_ok,
            EntryRiskDecision::Allow { risk_mult: 0.0, risk_note: SHADOW_DO_NOT_DEPLOY.into(), supersede_news_only_story: false }
        );
        match evaluate_entry_risk(&snap, &open, "news_only", "ETH", "short", 1.0, Some(77), false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("news_already_open_on_story_coin"), "{reason}"),
            other => panic!("expected news_only story dedup skip, got {other:?}"),
        }
    }

    #[test]
    fn drawdown_throttling_enforces_stepped_tiers_and_50pct_hysteresis() {
        // gate_alert / portfolio tiers: -4R -> 0.5x, -8R -> 0.25x, -12R -> 0.0x.
        // Drop to -4.4R -> enters 0.5x (trough_dd = 4.4R).
        let s1 = evaluate_drawdown_state(&[-2.0, -2.4], GATE_DD_TIERS);
        assert!((s1.mult - 0.50).abs() < 1e-9);
        assert_eq!(s1.tier, "halved");
        assert!((s1.trough_dd_r - 4.4).abs() < 1e-9);

        // Recover +1.4R -> dd = 3.0R (< 4.0R, but > 50% of 4.4R = 2.2R): MUST STAY 0.5x (hysteresis!).
        let s2 = evaluate_drawdown_state(&[-2.0, -2.4, 1.4], GATE_DD_TIERS);
        assert!((s2.mult - 0.50).abs() < 1e-9);
        assert!((s2.current_dd_r - 3.0).abs() < 1e-9);

        // Recover another +0.9R -> dd = 2.1R (<= 2.2R): recovers to 1.0x!
        let s3 = evaluate_drawdown_state(&[-2.0, -2.4, 1.4, 0.9], GATE_DD_TIERS);
        assert!((s3.mult - 1.0).abs() < 1e-9);
        assert_eq!(s3.tier, "normal");

        // Drop to -8.4R -> 0.25x (quartered); recover to -5.0R (still > 4.2R) -> stays 0.25x; recover to -4.2R -> steps up to 0.5x!
        let s4 = evaluate_drawdown_state(&[-4.4, -4.0], GATE_DD_TIERS);
        assert!((s4.mult - 0.25).abs() < 1e-9);
        assert_eq!(s4.tier, "quartered");
        let s5 = evaluate_drawdown_state(&[-4.4, -4.0, 3.4], GATE_DD_TIERS);
        assert!((s5.mult - 0.25).abs() < 1e-9);
        let s6 = evaluate_drawdown_state(&[-4.4, -4.0, 3.4, 0.8], GATE_DD_TIERS);
        assert!((s6.mult - 0.50).abs() < 1e-9);

        // Drop to -12.0R -> 0.0x killed.
        let s7 = evaluate_drawdown_state(&[-4.0, -4.0, -4.0], GATE_DD_TIERS);
        assert!((s7.mult - 0.0).abs() < 1e-9);
        assert_eq!(s7.tier, "killed");

        // news tiers: -3.5R -> 0.5x, -6.0R -> 0.0x.
        let n1 = evaluate_drawdown_state(&[-1.2, -1.2, -1.2], NEWS_DD_TIERS);
        assert!((n1.mult - 0.50).abs() < 1e-9);
        let n2 = evaluate_drawdown_state(&[-3.6, -2.5], NEWS_DD_TIERS);
        assert!((n2.mult - 0.0).abs() < 1e-9);
    }

    #[test]
    fn daily_stops_and_ai_calibration_kill_switch_halt_entries() {
        let day = 20 * DAY_MS;
        // 1. News max 2 losses/day halts news even if total daily R > -1.5R (e.g. -0.6R - 0.6R = -1.2R).
        let closed_news = vec![
            ClosedRiskTrade { id: 1, source: "news".into(), opened_at: day + 500, exit_at: day + 1_000, net_r: -0.6, risk_mult: 1.0, alert_p: Some(0.6) },
            ClosedRiskTrade { id: 2, source: "news".into(), opened_at: day + 1_500, exit_at: day + 2_000, net_r: -0.6, risk_mult: 1.0, alert_p: Some(0.6) },
        ];
        let snap = compute_portfolio_risk_snapshot(&[], &closed_news, day + 3_000);
        assert!(snap.tracks["news"].daily_halted);
        assert!(!snap.tracks["gate_alert"].daily_halted); // portfolio daily = -1.2R > -2.0R
        match evaluate_entry_risk(&snap, &[], "news", "BTC", "long", 1.0, Some(1), false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("news_daily_max_losses"), "{reason}"),
            other => panic!("expected news 2-loss daily stop, got {other:?}"),
        }

        // 2. Portfolio daily stop at -2.0R halts ALL live tracks (with ai_live_budget=true, includes ai).
        let closed_port = vec![
            ClosedRiskTrade { id: 1, source: "gate_alert".into(), opened_at: day + 500, exit_at: day + 1_000, net_r: -1.1, risk_mult: 1.0, alert_p: Some(0.6) },
            ClosedRiskTrade { id: 2, source: "gate_alert".into(), opened_at: day + 1_500, exit_at: day + 2_000, net_r: -1.0, risk_mult: 1.0, alert_p: Some(0.6) },
        ];
        let snap2 = compute_portfolio_risk_snapshot_with_config(&[], &closed_port, day + 3_000, 0, true);
        assert!(snap2.daily_halted);
        assert!(snap2.tracks["gate_alert"].halted);
        assert!(snap2.tracks["news"].halted);
        assert!(snap2.tracks["ai"].halted);

        // 3. AI rolling 30-trade calibration kill-switch (when ai_live_budget=true): avg(action_p)=0.75, WR=4/12=0.333 -> gap=0.417 > 0.25 -> KILLED!
        // Spread across previous days so daily stop & DD don't mask the calibration kill-switch.
        let mut closed_ai = Vec::new();
        for i in 0..12i64 {
            let win = i % 3 == 0; // 4 wins (+1.9R), 8 losses (-1.1R) -> net = -1.2R (DD < 4R!)
            let exit_at = day - (15 - i) * DAY_MS;
            closed_ai.push(ClosedRiskTrade {
                id: 10 + i,
                source: "ai".into(),
                opened_at: exit_at - 3_600_000,
                exit_at,
                net_r: if win { 1.9 } else { -1.1 },
                risk_mult: 1.0,
                alert_p: Some(0.75),
            });
        }
        let snap3 = compute_portfolio_risk_snapshot_with_config(&[], &closed_ai, day + 1000, 0, true);
        let cal = snap3.tracks["ai"].calibration.as_ref().unwrap();
        assert!(cal.killed, "expected calibration kill: {cal:?}");
        assert!(cal.overconfidence_gap.unwrap() > 0.40);
        match evaluate_entry_risk(&snap3, &[], "ai", "SOL", "long", 1.0, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("ai_calibration_kill"), "{reason}"),
            other => panic!("expected calibration kill skip, got {other:?}"),
        }

        // 4. Effective multiplier = min(correlation_mult, dd_mult).
        // Portfolio DD = -4.5R (previous days) -> dd_mult = 0.50x; 3rd correlated coin -> corr_mult = 0.25x -> min = 0.25x!
        let closed_dd = vec![
            ClosedRiskTrade { id: 1, source: "gate_alert".into(), opened_at: day - 3 * DAY_MS - 3_600_000, exit_at: day - 3 * DAY_MS, net_r: -2.5, risk_mult: 1.0, alert_p: None },
            ClosedRiskTrade { id: 2, source: "gate_alert".into(), opened_at: day - 2 * DAY_MS - 3_600_000, exit_at: day - 2 * DAY_MS, net_r: -2.0, risk_mult: 1.0, alert_p: None },
        ];
        let open_two = vec![
            OpenRiskPosition { id: 100, coin: "BTC".into(), side: "long".into(), source: "gate_alert".into(), risk_mult: 0.50, story_id: None },
            OpenRiskPosition { id: 101, coin: "ETH".into(), side: "long".into(), source: "gate_alert".into(), risk_mult: 0.50, story_id: None },
        ];
        let snap4 = compute_portfolio_risk_snapshot(&open_two, &closed_dd, day + 1000);
        assert!((snap4.dd_mult - 0.50).abs() < 1e-9);
        match evaluate_entry_risk(&snap4, &open_two, "gate_alert", "SOL", "long", 1.0, None, false) {
            EntryRiskDecision::Allow { risk_mult, risk_note, .. } => {
                assert!((risk_mult - 0.25).abs() < 1e-9, "expected min(0.25, 0.50) = 0.25, got {risk_mult}");
                assert!(risk_note.contains("corr(0.25x"), "{risk_note}");
                assert!(risk_note.contains("dd(0.50x)"), "{risk_note}");
            }
            other => panic!("expected throttled allow, got {other:?}"),
        }
    }

    #[test]
    fn news_2h_expiry_and_60pct_partial_tp_plus_015r_stop_move() {
        let t0 = 1_700_000_000_000;
        let exp_2h = Some(t0 + NEWS_EXPIRY_MS);
        // Entry 100, initial stop 99 (risk_pct = 1.0%), TP1 = 101 (+1.0R), TP2 = 101.75 (+1.75R).
        // Step 1: Mark hits 101.05 -> 60% partial TP1 taken, stop moves to 100.15 (+0.15R).
        let step1 = evaluate_open_trade_step(
            "news", "long", 100.0, 99.0, 101.0, 101.75, 1.0, t0, exp_2h,
            false, None, 0.0, None, 101.05, t0 + 15 * 60_000,
        );
        assert_eq!(
            step1,
            Some(TradeExitStep::PartialTp {
                partial_price: 101.0,
                partial_frac: 0.60,
                partial_r: 1.0,
                new_stop_price: 100.15,
            })
        );

        // Step 2a: Price retraces to moved stop 100.10 <= 100.15 -> closes as tp1_be at gross_r = 0.6*1.0 + 0.4*0.15 = +0.66R!
        let step2_be = evaluate_open_trade_step(
            "news", "long", 100.0, 100.15, 101.0, 101.75, 1.0, t0, exp_2h,
            true, Some(101.0), 0.60, Some(1.0), 100.10, t0 + 30 * 60_000,
        );
        match step2_be {
            Some(TradeExitStep::Closed { status, exit_price, gross_r, exit_cost_kind, .. }) => {
                assert_eq!(status, "tp1_be");
                assert!((exit_price - 100.15).abs() < 1e-9);
                assert!((gross_r - 0.66).abs() < 1e-9);
                assert_eq!(exit_cost_kind, ExitCostKind::TakerExit);
            }
            other => panic!("expected tp1_be close, got {other:?}"),
        }

        // Step 2b: Price continues to runner TP2 101.80 >= 101.75 -> closes as tp3 at gross_r = 0.6*1.0 + 0.4*1.75 = +1.30R!
        let step2_tp2 = evaluate_open_trade_step(
            "news", "long", 100.0, 100.15, 101.0, 101.75, 1.0, t0, exp_2h,
            true, Some(101.0), 0.60, Some(1.0), 101.80, t0 + 45 * 60_000,
        );
        match step2_tp2 {
            Some(TradeExitStep::Closed { status, gross_r, exit_cost_kind, .. }) => {
                assert_eq!(status, "tp3");
                assert!((gross_r - 1.30).abs() < 1e-9);
                assert_eq!(exit_cost_kind, ExitCostKind::LimitTp);
            }
            other => panic!("expected tp3 close, got {other:?}"),
        }

        // Step 2c: 2h expiry with partial already taken (mark 100.80 -> rem_r = 0.80 -> gross = 0.6*1.0 + 0.4*0.8 = +0.92R).
        assert_eq!(
            evaluate_open_trade_step(
                "news", "long", 100.0, 100.15, 101.0, 101.75, 1.0, t0, exp_2h,
                true, Some(101.0), 0.60, Some(1.0), 100.80, t0 + NEWS_EXPIRY_MS - 1_000,
            ),
            None
        );
        match evaluate_open_trade_step(
            "news", "long", 100.0, 100.15, 101.0, 101.75, 1.0, t0, exp_2h,
            true, Some(101.0), 0.60, Some(1.0), 100.80, t0 + NEWS_EXPIRY_MS,
        ) {
            Some(TradeExitStep::Closed { status, gross_r, .. }) => {
                assert_eq!(status, "expired");
                assert!((gross_r - 0.92).abs() < 1e-9);
            }
            other => panic!("expected 2h expiry close, got {other:?}"),
        }

        // Verify gate_alert stays open below +1.0R, ratchets stop to +0.20R (0% partial size) once +1.0R is reached,
        // keeps 100% size running to 2.0R limit TP, and expires at 12h.
        let ga_exp = Some(t0 + EXPIRY_MS);
        assert_eq!(EXPIRY_MS, 12 * 3_600_000);
        assert_eq!(
            evaluate_open_trade_step(
                "gate_alert", "long", 100.0, 99.0, 102.0, 103.0, 1.0, t0, ga_exp,
                false, None, 0.0, None, 100.8, t0 + 6 * 3_600_000,
            ),
            None
        );
        match evaluate_open_trade_step(
            "gate_alert", "long", 100.0, 99.0, 102.0, 103.0, 1.0, t0, ga_exp,
            false, None, 0.0, None, 101.5, t0 + 6 * 3_600_000,
        ) {
            Some(TradeExitStep::PartialTp { partial_frac, new_stop_price, .. }) => {
                assert_eq!(partial_frac, 0.0);
                assert!((new_stop_price - 100.20).abs() < 1e-9);
            }
            other => panic!("expected gate_alert 0%-partial stop-lock at +1.5R, got {other:?}"),
        }
        match evaluate_open_trade_step(
            "gate_alert", "long", 100.0, 100.20, 102.0, 103.0, 1.0, t0, ga_exp,
            true, Some(101.5), 0.0, Some(1.0), 102.1, t0 + 6 * 3_600_000,
        ) {
            Some(TradeExitStep::Closed { status, gross_r, exit_cost_kind, .. }) => {
                assert_eq!(status, "tp2");
                assert!((gross_r - 2.0).abs() < 1e-9);
                assert_eq!(exit_cost_kind, ExitCostKind::LimitTp);
            }
            other => panic!("expected pure 2R limit TP, got {other:?}"),
        }
        match evaluate_open_trade_step(
            "gate_alert", "long", 100.0, 99.0, 102.0, 103.0, 1.0, t0, ga_exp,
            false, None, 0.0, None, 100.4, t0 + EXPIRY_MS,
        ) {
            Some(TradeExitStep::Closed { status, gross_r, .. }) => {
                assert_eq!(status, "expired");
                assert!((gross_r - 0.4).abs() < 1e-9);
            }
            other => panic!("expected 12h expiry, got {other:?}"),
        }
    }

    #[test]
    fn evaluates_stop_tp2_tp3_expiry_and_aggregates_gross_and_net_expectancy() {
        let t0 = 1_700_000_000_000;
        assert_eq!(
            evaluate_open_trade_exit("long", 100.0, 99.0, 102.0, 103.0, t0, None, 98.5, t0 + 60_000),
            Some(("stopped", 99.0, -1.0, -1.0))
        );
        assert_eq!(
            evaluate_open_trade_exit("long", 100.0, 99.0, 102.0, 103.0, t0, None, 102.2, t0 + 60_000),
            Some(("tp2", 102.0, 2.0, 2.0))
        );
        assert_eq!(
            evaluate_open_trade_exit("long", 100.0, 99.0, 102.0, 103.0, t0, None, 103.5, t0 + 60_000),
            Some(("tp3", 103.0, 3.0, 3.0))
        );
        let exp = evaluate_open_trade_exit("short", 100.0, 101.0, 98.0, 97.0, t0, None, 99.2, t0 + EXPIRY_MS + 1000).unwrap();
        assert_eq!(exp.0, "expired");
        assert!((exp.2 - 0.8).abs() < 1e-6);

        let rows = vec![
            mk_row(1, 1000, "gate_alert", "tp2", Some(2.0), Some(1.91), 1.0),
            mk_row(2, 2000, "gate_alert", "stopped", Some(-1.0), Some(-1.14), 0.5),
            mk_row(3, 3000, "news_only", "stopped", Some(-1.0), Some(-1.20), 0.0),
            mk_row(4, 4000, "news_only", "tp2", Some(1.5), Some(1.36), 0.0),
            mk_row(5, 5000, "gate_alert", "open", None, None, 1.0),
        ];
        let rep = compute_paper_report(&rows, 168);
        assert_eq!(rep.open_count, 1);
        assert_eq!(rep.closed_count, 4);
        assert_eq!(rep.wins, 2);
        assert!((rep.gross_total_r - 1.5).abs() < 1e-6);
        assert!((rep.net_total_r - 0.93).abs() < 1e-6);
        assert!((rep.total_r - 0.93).abs() < 1e-6);
        assert!((rep.weighted_net_total_r - (1.91 * 1.0 - 1.14 * 0.5)).abs() < 1e-6);
        assert!((rep.avg_cost_r.unwrap() - (0.57 / 4.0)).abs() < 1e-6);
        assert_eq!(rep.equity_curve.len(), 4);

        let by_src = compute_reports_by_source(&rows, 168);
        assert_eq!(by_src.len(), 2);
        assert!((by_src["gate_alert"]["grossTotalR"].as_f64().unwrap() - 1.0).abs() < 1e-6);
        assert!((by_src["gate_alert"]["netTotalR"].as_f64().unwrap() - 0.77).abs() < 1e-6);
        assert!((by_src["news_only"]["grossTotalR"].as_f64().unwrap() - 0.5).abs() < 1e-6);
        assert!((by_src["news_only"]["netTotalR"].as_f64().unwrap() - 0.16).abs() < 1e-6);
        // Combined report uses live risk_mult (news_only=0 excluded); gate_alert uses 0.40%/R ($40/R).
        let expected_gate_pnl = (1.91 * 1.0 - 1.14 * 0.5) * 40.0;
        assert!((rep.starting_balance_usd - 10_000.0).abs() < 1e-6);
        assert!((rep.pnl_usd - expected_gate_pnl).abs() < 1e-6);
        assert!((rep.ending_balance_usd - (10_000.0 + expected_gate_pnl)).abs() < 1e-6);
        // Single-source shadow `news_only` simulates standalone $10k at 0.20%/R ($20/R) unweighted.
        assert!((by_src["news_only"]["pnlUsd"].as_f64().unwrap() - 0.16 * 20.0).abs() < 1e-6);
        assert!((by_src["news_only"]["endingBalanceUsd"].as_f64().unwrap() - (10_000.0 + 0.16 * 20.0)).abs() < 1e-6);

        let tg = format_telegram_paper_report(&rep, &rows);
        assert!(tg.contains("Net R:"));
        assert!(tg.contains("Whale gate (12h):"));
        assert!(tg.contains("News only [shadow_do_not_deploy]:"));
    }

    #[test]
    fn news_short_partial_tp_be_stop_and_gap_through_plus_live_9r_stack_block() {
        let t0 = 1_700_000_000_000;
        let exp_2h = Some(t0 + NEWS_EXPIRY_MS);

        // Short news: entry 100, stop 101 (risk_pct=1.0%), TP1=99 (+1.0R), TP2=98.25 (+1.75R).
        let p1 = evaluate_open_trade_step(
            "news", "short", 100.0, 101.0, 99.0, 98.25, 1.0, t0, exp_2h,
            false, None, 0.0, None, 98.95, t0 + 10 * 60_000,
        );
        assert_eq!(
            p1,
            Some(TradeExitStep::PartialTp {
                partial_price: 99.0,
                partial_frac: 0.60,
                partial_r: 1.0,
                new_stop_price: 99.85,
            })
        );
        // Retraces up to moved stop 99.85 -> closes tp1_be at +0.66R gross.
        match evaluate_open_trade_step(
            "news", "short", 100.0, 99.85, 99.0, 98.25, 1.0, t0, exp_2h,
            true, Some(99.0), 0.60, Some(1.0), 99.90, t0 + 20 * 60_000,
        ) {
            Some(TradeExitStep::Closed { status, exit_price, gross_r, .. }) => {
                assert_eq!(status, "tp1_be");
                assert!((exit_price - 99.85).abs() < 1e-9);
                assert!((gross_r - 0.66).abs() < 1e-9);
            }
            other => panic!("expected short tp1_be, got {other:?}"),
        }
        // Single-tick gap straight through TP2 (98.10 <= 98.25) -> fills both 60%@1R + 40%@1.75R = +1.30R!
        match evaluate_open_trade_step(
            "news", "short", 100.0, 101.0, 99.0, 98.25, 1.0, t0, exp_2h,
            false, None, 0.0, None, 98.10, t0 + 5 * 60_000,
        ) {
            Some(TradeExitStep::Closed { status, gross_r, partial_tp_hit, partial_tp_frac, exit_cost_kind, .. }) => {
                assert_eq!(status, "tp3");
                assert!(partial_tp_hit);
                assert!((partial_tp_frac - 0.60).abs() < 1e-9);
                assert!((gross_r - 1.30).abs() < 1e-9);
                assert_eq!(exit_cost_kind, ExitCostKind::LimitTp);
            }
            other => panic!("expected short gap-through tp3, got {other:?}"),
        }

        // Existing 9-trade correlated short stack (8 live + 1 shadow news_only) blocks any new short immediately,
        // without deleting existing open trades, while allowing a risk-reducing counter-direction long.
        let now = 30 * DAY_MS;
        let existing_stack = vec![
            OpenRiskPosition { id: 63, coin: "SOL".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 76, coin: "SOL".into(), side: "short".into(), source: "ai".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 77, coin: "ETH".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 78, coin: "BTC".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 79, coin: "SOL".into(), side: "short".into(), source: "news_only".into(), risk_mult: 0.0, story_id: Some(3775) },
            OpenRiskPosition { id: 80, coin: "SOL".into(), side: "short".into(), source: "news".into(), risk_mult: 1.0, story_id: Some(3775) },
            OpenRiskPosition { id: 82, coin: "BTC".into(), side: "short".into(), source: "ai".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 83, coin: "ETH".into(), side: "short".into(), source: "ai".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 84, coin: "BTC".into(), side: "short".into(), source: "news".into(), risk_mult: 1.0, story_id: Some(3859) },
        ];
        let snap = compute_portfolio_risk_snapshot_with_config(&existing_stack, &[], now, 0, true);
        assert_eq!(snap.open_live_count, 8);
        assert!((snap.net_directional_r + 8.0).abs() < 1e-9);
        match evaluate_entry_risk(&snap, &existing_stack, "news", "ETH", "short", 1.0, Some(9999), false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("higher_priority_track_open"), "{reason}"),
            other => panic!("expected short blocked on live stack, got {other:?}"),
        }
        match evaluate_entry_risk(&snap, &existing_stack, "gate_alert", "AVAX", "short", 1.0, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("correlated_portfolio_cap"), "{reason}"),
            other => panic!("expected 1.75R cap block on new short, got {other:?}"),
        }

        // Rolling 30-trade AI calibration window: old bad 15 trades roll off once 30 well-calibrated trades follow.
        let mut samples = vec![(0.85, false); 15];
        assert!(evaluate_ai_calibration(&samples).killed);
        for i in 0..30 {
            samples.push((0.60, i % 2 == 0)); // 50% WR vs 60% action_p -> gap = 10pp <= 25pp
        }
        let recovered = evaluate_ai_calibration(&samples);
        assert_eq!(recovered.sample_count, 30);
        assert!(!recovered.killed);
        assert!((recovered.overconfidence_gap.unwrap() - 0.10).abs() < 1e-9);
    }

    #[test]
    fn per_track_drawdown_and_daily_stop_scale_by_risk_mult() {
        let day = 40 * DAY_MS;
        // Two live-eligible gate_alert stop-outs sized at 0.50x and 0.25x:
        // unweighted would be -2.20R (breaching -2.0R daily stop!), weighted is -0.55R - 0.275R = -0.825R.
        // Plus shadow `news_only` with risk_mult=0.0 stays unweighted on its own telemetry and excluded from portfolio.
        let closed = vec![
            ClosedRiskTrade { id: 1, source: "gate_alert".into(), opened_at: day + 100, exit_at: day + 1_000, net_r: -1.10, risk_mult: 0.50, alert_p: None },
            ClosedRiskTrade { id: 2, source: "gate_alert".into(), opened_at: day + 200, exit_at: day + 2_000, net_r: -1.10, risk_mult: 0.25, alert_p: None },
            ClosedRiskTrade { id: 3, source: "news_only".into(), opened_at: day + 300, exit_at: day + 3_000, net_r: -1.20, risk_mult: 0.0, alert_p: None },
            // Prior-day 0.50x losses on ai: 6 * (-1.10 * 0.50) = -3.30R (< 3.5R AI DD throttle, whereas unweighted -6.6R would DD-kill!).
            ClosedRiskTrade { id: 4, source: "ai".into(), opened_at: day - 3 * DAY_MS, exit_at: day - 3 * DAY_MS + 1_000, net_r: -1.10, risk_mult: 0.50, alert_p: Some(0.55) },
            ClosedRiskTrade { id: 5, source: "ai".into(), opened_at: day - 2 * DAY_MS, exit_at: day - 2 * DAY_MS + 1_000, net_r: -1.10, risk_mult: 0.50, alert_p: Some(0.55) },
            ClosedRiskTrade { id: 6, source: "ai".into(), opened_at: day - DAY_MS, exit_at: day - DAY_MS + 1_000, net_r: -1.10, risk_mult: 0.50, alert_p: Some(0.55) },
            ClosedRiskTrade { id: 7, source: "ai".into(), opened_at: day - DAY_MS + 2_000, exit_at: day - DAY_MS + 3_000, net_r: -1.10, risk_mult: 0.50, alert_p: Some(0.55) },
            ClosedRiskTrade { id: 8, source: "ai".into(), opened_at: day - DAY_MS + 4_000, exit_at: day - DAY_MS + 5_000, net_r: -1.10, risk_mult: 0.50, alert_p: Some(0.55) },
            ClosedRiskTrade { id: 9, source: "ai".into(), opened_at: day - DAY_MS + 6_000, exit_at: day - DAY_MS + 7_000, net_r: -1.10, risk_mult: 0.50, alert_p: Some(0.55) },
        ];
        let snap = compute_portfolio_risk_snapshot_with_config(&[], &closed, day + 5_000, 0, true);

        let ga = &snap.tracks["gate_alert"];
        assert!((ga.daily_net_r + 0.825).abs() < 1e-9, "got {}", ga.daily_net_r);
        assert!((ga.current_drawdown_r - 0.825).abs() < 1e-9, "got {}", ga.current_drawdown_r);
        assert_eq!(ga.daily_losses, 2);
        assert!(!ga.daily_halted);
        assert!(!ga.halted);

        let ai = &snap.tracks["ai"];
        assert!((ai.current_drawdown_r - 3.30).abs() < 1e-9, "got {}", ai.current_drawdown_r);
        assert!((ai.dd_mult - 1.0).abs() < 1e-9, "0.50x scaled DD (-3.30R) should stay normal, got {}", ai.dd_mult);
        assert!(!ai.halted);

        let no = &snap.tracks["news_only"];
        assert!((no.daily_net_r + 1.20).abs() < 1e-9, "shadow track stays unweighted, got {}", no.daily_net_r);
        assert!((no.current_drawdown_r - 1.20).abs() < 1e-9);
        // Portfolio daily excludes shadow `news_only` and matches weighted `gate_alert` (-0.825R).
        assert!((snap.daily_net_r + 0.825).abs() < 1e-9, "got {}", snap.daily_net_r);
        assert!(!snap.daily_halted);
    }

    #[test]
    fn risk_epoch_ms_anchors_closed_dd_daily_calibration_while_keeping_open_exposure() {
        assert_eq!(parse_risk_epoch_ms(None), 0);
        assert_eq!(parse_risk_epoch_ms(Some("")), 0);
        assert_eq!(parse_risk_epoch_ms(Some("0")), 0);
        assert_eq!(parse_risk_epoch_ms(Some("-100")), 0);
        assert_eq!(parse_risk_epoch_ms(Some("bad")), 0);
        assert_eq!(parse_risk_epoch_ms(Some(" 1796751500000 ")), 1_796_751_500_000);

        let day = 50 * DAY_MS;
        let epoch = day + 10_000;
        let now = day + 60_000;

        // Pre-epoch legacy carnage (-14R portfolio DD kill + bad AI calibration) PLUS a legacy
        // position opened before `epoch` that closes AFTER `epoch` — none may poison the post-epoch clock.
        let mut closed = Vec::new();
        for i in 0..14i64 {
            closed.push(ClosedRiskTrade {
                id: 1 + i,
                source: "ai".into(),
                opened_at: day - 2 * DAY_MS + i * 1_000,
                exit_at: day - DAY_MS + i * 1_000,
                net_r: -1.10,
                risk_mult: 1.0,
                alert_p: Some(0.85),
            });
        }
        // Legacy open trade that closed after epoch (opened_at < epoch <= exit_at): excluded.
        closed.push(ClosedRiskTrade {
            id: 100,
            source: "gate_alert".into(),
            opened_at: epoch - 5_000,
            exit_at: epoch + 5_000,
            net_r: -2.50,
            risk_mult: 1.0,
            alert_p: Some(0.70),
        });
        // Post-epoch trade (opened_at >= epoch && exit_at >= epoch): included.
        closed.push(ClosedRiskTrade {
            id: 101,
            source: "gate_alert".into(),
            opened_at: epoch + 1_000,
            exit_at: epoch + 20_000,
            net_r: -0.50,
            risk_mult: 1.0,
            alert_p: Some(0.60),
        });

        // 4 legacy open shorts (-4.0R) stay live in `open_positions` so 1.75R cap still blocks new shorts.
        let open_legacy = vec![
            OpenRiskPosition { id: 63, coin: "SOL".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 77, coin: "ETH".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 78, coin: "BTC".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 83, coin: "ETH".into(), side: "short".into(), source: "ai".into(), risk_mult: 1.0, story_id: None },
        ];

        // Without epoch (and with ai_live_budget=true), portfolio is DD-killed (`dd_mult == 0.0`).
        let unanchored = compute_portfolio_risk_snapshot_with_config(&open_legacy, &closed, now, 0, true);
        assert!(unanchored.halted);
        assert_eq!(unanchored.dd_mult, 0.0);
        assert_eq!(unanchored.risk_epoch_ms, 0);

        // With epoch anchor, only trade #101 (-0.50R) enters closed DD/daily; open exposure remains -4.0R!
        let anchored = compute_portfolio_risk_snapshot_with_config(&open_legacy, &closed, now, epoch, true);
        assert_eq!(anchored.risk_epoch_ms, epoch);
        assert_eq!(serde_json::to_value(&anchored).unwrap()["riskEpochMs"].as_i64(), Some(epoch));
        assert!(!anchored.halted, "unexpected halt: {:?}", anchored.halt_reasons);
        assert_eq!(anchored.dd_tier, "normal");
        assert!((anchored.dd_mult - 1.0).abs() < 1e-9);
        assert!((anchored.daily_net_r + 0.50).abs() < 1e-9, "got {}", anchored.daily_net_r);
        assert!((anchored.current_drawdown_r - 0.50).abs() < 1e-9, "got {}", anchored.current_drawdown_r);
        assert_eq!(anchored.tracks["ai"].calibration.as_ref().unwrap().sample_count, 0);
        assert!(!anchored.tracks["ai"].halted);
        assert_eq!(anchored.open_live_count, 4);
        assert!((anchored.net_directional_r + 4.0).abs() < 1e-9);

        // New correlated short is still blocked by the -4.0R live exposure cap, while a risk-reducing long is allowed.
        match evaluate_entry_risk(&anchored, &open_legacy, "gate_alert", "AVAX", "short", 1.0, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("correlated_portfolio_cap"), "{reason}"),
            other => panic!("expected cap block on new short, got {other:?}"),
        }
        match evaluate_entry_risk(&anchored, &open_legacy, "gate_alert", "AVAX", "long", 1.0, None, false) {
            EntryRiskDecision::Allow { risk_mult, .. } => assert!((risk_mult - 1.0).abs() < 1e-9),
            other => panic!("expected risk-reducing long allow, got {other:?}"),
        }
    }

    #[test]
    fn ai_shadow_probation_isolates_slots_daily_stop_and_dd_while_tracking_telemetry() {
        // Env parser: defaults false; accepts 1/true/yes/on case-insensitively.
        assert!(!parse_bool_env(None));
        assert!(!parse_bool_env(Some("")));
        assert!(!parse_bool_env(Some("false")));
        assert!(!parse_bool_env(Some("0")));
        assert!(!parse_bool_env(Some("off")));
        assert!(!parse_bool_env(Some("no")));
        assert!(parse_bool_env(Some("1")));
        assert!(parse_bool_env(Some("true")));
        assert!(parse_bool_env(Some("TRUE")));
        assert!(parse_bool_env(Some(" Yes ")));
        assert!(parse_bool_env(Some("On")));

        let day = 60 * DAY_MS;
        let now = day + 60_000;

        // Reproduce live bug from trades #85-#88:
        // - Existing open `ai` rows (EVEN with legacy risk_mult=1.0 on BTC/ETH!) plus a probation row (risk_mult=0.0).
        // - Closed `ai` losses burning -2.30R today (exceeding -2.0R portfolio daily stop) and -6.60R prior DD,
        //   with severe overconfidence (avg action_p = 0.80, WR = 25% -> gap = +55pp).
        let mut open = vec![
            OpenRiskPosition { id: 85, coin: "BTC".into(), side: "short".into(), source: "ai".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 86, coin: "ETH".into(), side: "short".into(), source: "ai".into(), risk_mult: 1.0, story_id: None },
            OpenRiskPosition { id: 89, coin: "DOGE".into(), side: "short".into(), source: "ai".into(), risk_mult: 0.0, story_id: None },
        ];
        let mut closed = Vec::new();
        for i in 0..10i64 {
            let win = i < 3; // 3 wins (+1.8R), 7 losses (-1.1R) across prior days -> peak +5.4R, trough -2.3R -> DD = 7.7R!
            let exit_at = day - (12 - i) * DAY_MS;
            closed.push(ClosedRiskTrade {
                id: 1 + i,
                source: "ai".into(),
                opened_at: exit_at - 3_600_000,
                exit_at,
                net_r: if win { 1.8 } else { -1.1 },
                risk_mult: 0.0, // shadow probation rows have risk_mult = 0.0
                alert_p: Some(0.80),
            });
        }
        // Today's `ai` stop-outs (including legacy risk_mult=1.0 like #87/#88): -1.28R + -1.10R = -2.38R!
        closed.push(ClosedRiskTrade {
            id: 87,
            source: "ai".into(),
            opened_at: day + 1_000,
            exit_at: day + 10_000,
            net_r: -1.28,
            risk_mult: 1.0,
            alert_p: Some(0.80),
        });
        closed.push(ClosedRiskTrade {
            id: 88,
            source: "ai".into(),
            opened_at: day + 12_000,
            exit_at: day + 20_000,
            net_r: -1.10,
            risk_mult: 0.0,
            alert_p: Some(0.80),
        });

        // Default snapshot has `ai_live_budget = false` (exposed as `aiLiveBudget: false`).
        let snap = compute_portfolio_risk_snapshot_with_epoch(&open, &closed, now, 0);
        assert!(!snap.ai_live_budget);
        assert_eq!(serde_json::to_value(&snap).unwrap()["aiLiveBudget"], json!(false));

        // 1. Existing & probation `ai` open rows MUST NOT consume live exposure or count toward netDirectionalR / openLiveCount.
        assert_eq!(snap.open_live_count, 0);
        assert!((snap.net_directional_r).abs() < 1e-9);
        assert!(snap.open_by_coin.is_empty());

        // 2. Closed `ai` losses (even legacy risk_mult=1.0!) MUST NOT burn portfolio daily stop or portfolio DD!
        assert!((snap.daily_net_r).abs() < 1e-9);
        assert!(!snap.daily_halted);
        assert!((snap.current_drawdown_r).abs() < 1e-9);
        assert!((snap.dd_mult - 1.0).abs() < 1e-9);
        assert!(!snap.halted);
        assert!(!snap.tracks["gate_alert"].halted);
        assert!(!snap.tracks["news"].halted);

        // 3. `ai`'s own TrackRiskStatus is clearly tagged `shadow_ai_probation` and still tracks unweighted
        //    daily_net_r, track DD, and rolling 30-trade calibration telemetry accurately!
        let ai_tr = &snap.tracks["ai"];
        assert!(!ai_tr.live_eligible);
        assert_eq!(ai_tr.priority, 0);
        assert_eq!(ai_tr.shadow_label.as_deref(), Some(SHADOW_AI_PROBATION));
        assert_eq!(ai_tr.dd_tier, "shadow");
        assert_eq!(ai_tr.dd_mult, 0.0);
        assert_eq!(ai_tr.effective_mult, 0.0);
        assert!(!ai_tr.halted);
        assert!((ai_tr.daily_net_r + 2.38).abs() < 1e-9, "unweighted ai daily_net_r, got {}", ai_tr.daily_net_r);
        assert_eq!(ai_tr.daily_losses, 2);
        // Peak after 3 wins = +5.40R; 7 prior losses (-7.70R) + 2 today (-2.38R) = -10.08R DD from peak!
        assert!((ai_tr.current_drawdown_r - 10.08).abs() < 1e-9, "got {}", ai_tr.current_drawdown_r);
        assert!((ai_tr.max_drawdown_r - 10.08).abs() < 1e-9, "got {}", ai_tr.max_drawdown_r);
        let cal = ai_tr.calibration.as_ref().expect("ai calibration telemetry must remain active in probation");
        assert_eq!(cal.sample_count, 12);
        assert!((cal.avg_action_p.unwrap() - 0.80).abs() < 1e-9);
        assert!((cal.realized_win_rate.unwrap() - 0.25).abs() < 1e-9);
        assert!((cal.overconfidence_gap.unwrap() - 0.55).abs() < 1e-9);
        assert!(cal.killed);

        // 4. `gate_alert` BTC/ETH/SOL correlation slots are 100% protected: 1.0x / 0.50x / 0.25x despite open `ai` rows!
        let g1 = evaluate_entry_risk(&snap, &open, "gate_alert", "BTC", "short", 1.0, None, false);
        assert_eq!(g1, EntryRiskDecision::Allow { risk_mult: 1.0, risk_note: "ok".into(), supersede_news_only_story: false });
        open.push(OpenRiskPosition { id: 90, coin: "BTC".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 1.0, story_id: None });

        let snap = compute_portfolio_risk_snapshot(&open, &closed, now);
        assert_eq!(snap.open_live_count, 1);
        let g2 = evaluate_entry_risk(&snap, &open, "gate_alert", "ETH", "short", 1.0, None, false);
        assert_eq!(g2, EntryRiskDecision::Allow { risk_mult: 0.50, risk_note: "corr(0.50x,slot=2)".into(), supersede_news_only_story: false });
        open.push(OpenRiskPosition { id: 91, coin: "ETH".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 0.50, story_id: None });

        let snap = compute_portfolio_risk_snapshot(&open, &closed, now);
        assert_eq!(snap.open_live_count, 2);
        let g3 = evaluate_entry_risk(&snap, &open, "gate_alert", "SOL", "short", 1.0, None, false);
        assert_eq!(g3, EntryRiskDecision::Allow { risk_mult: 0.25, risk_note: "corr(0.25x,slot=3)".into(), supersede_news_only_story: false });
        open.push(OpenRiskPosition { id: 92, coin: "SOL".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 0.25, story_id: None });

        // 5. New `ai` trade on SOL opens at `risk_mult = 0.0` / `shadow_ai_probation` even with 1.75R full & gate_alert on SOL,
        //    while still honoring per-source mutex on BTC (already open) and stop floors/caps.
        let snap = compute_portfolio_risk_snapshot(&open, &closed, now);
        assert_eq!(snap.open_live_count, 3);
        assert!((snap.net_directional_r + 1.75).abs() < 1e-9);
        let ai_sol = evaluate_entry_risk(&snap, &open, "ai", "SOL", "short", 1.10, None, false);
        assert_eq!(
            ai_sol,
            EntryRiskDecision::Allow {
                risk_mult: 0.0,
                risk_note: SHADOW_AI_PROBATION.into(),
                supersede_news_only_story: false,
            }
        );
        match evaluate_entry_risk(&snap, &open, "ai", "BTC", "short", 1.0, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("already_open_same_source(ai)"), "{reason}"),
            other => panic!("expected ai per-coin mutex skip, got {other:?}"),
        }
    }

    #[test]
    fn ai_live_budget_true_preserves_live_caps_dedup_and_portfolio_accounting() {
        let day = 70 * DAY_MS;
        let now = day + 60_000;
        let mut open = vec![
            OpenRiskPosition { id: 1, coin: "BTC".into(), side: "short".into(), source: "ai".into(), risk_mult: 1.0, story_id: None },
        ];
        let snap = compute_portfolio_risk_snapshot_with_config(&open, &[], now, 0, true);
        assert!(snap.ai_live_budget);
        assert_eq!(serde_json::to_value(&snap).unwrap()["aiLiveBudget"], json!(true));
        assert!(snap.tracks["ai"].live_eligible);
        assert_eq!(snap.tracks["ai"].shadow_label, None);
        assert_eq!(snap.open_live_count, 1);
        assert!((snap.net_directional_r + 1.0).abs() < 1e-9);

        // With ai_live_budget=true, open `ai` BTC short consumes Slot 1 -> gate_alert ETH short gets Slot 2 (0.50x).
        let g_eth = evaluate_entry_risk(&snap, &open, "gate_alert", "ETH", "short", 1.0, None, false);
        assert_eq!(
            g_eth,
            EntryRiskDecision::Allow {
                risk_mult: 0.50,
                risk_note: "corr(0.50x,slot=2)".into(),
                supersede_news_only_story: false,
            }
        );
        open.push(OpenRiskPosition { id: 2, coin: "ETH".into(), side: "short".into(), source: "gate_alert".into(), risk_mult: 0.50, story_id: None });

        // `gate_alert` open on ETH short deduplicates `ai` ETH short (0R additive).
        let snap2 = compute_portfolio_risk_snapshot_with_config(&open, &[], now, 0, true);
        match evaluate_entry_risk(&snap2, &open, "ai", "ETH", "short", 1.0, None, false) {
            EntryRiskDecision::Skip { reason } => assert!(reason.contains("ai_decoupled_gate_alert_open"), "{reason}"),
            other => panic!("expected ai_decoupled_gate_alert_open skip, got {other:?}"),
        }

        // Closed `ai` losses with risk_mult > 0 burn portfolio daily stop when ai_live_budget=true.
        let closed = vec![
            ClosedRiskTrade { id: 10, source: "ai".into(), opened_at: day + 1_000, exit_at: day + 2_000, net_r: -2.10, risk_mult: 1.0, alert_p: Some(0.55) },
        ];
        let snap3 = compute_portfolio_risk_snapshot_with_config(&[], &closed, now, 0, true);
        assert!(snap3.daily_halted);
        assert!(snap3.tracks["gate_alert"].halted);
        assert!(snap3.tracks["ai"].halted);
    }

    #[test]
    fn min_stop_floor_enforces_075_major_and_100_alt_while_preserving_150_cap() {
        assert!((min_stop_pct_for_coin("BTC") - 0.0075).abs() < 1e-12);
        assert!((min_stop_pct_for_coin("eth") - 0.0075).abs() < 1e-12);
        assert!((min_stop_pct_for_coin("SOL") - 0.0100).abs() < 1e-12);
        assert!((min_stop_pct_for_coin("DOGE") - 0.0100).abs() < 1e-12);

        // 1. BTC/ETH major: 0.55% wall (buffered ~0.65% < 0.75% floor) is ignored -> falls back to Default 1.25% stop.
        let btc_too_tight = json!({
            "confluence": { "keyLevels": [{ "kind": "l2_wall", "side": "buy", "price": 49_725.0 }] }
        });
        let (stop, risk, reason) = select_structural_stop("long", "BTC", 50_000.0, &btc_too_tight);
        assert_eq!(reason, "Default 1.25% stop");
        assert!((risk - 1.25).abs() < 1e-6);
        assert!((stop - 49_375.0).abs() < 1e-6);

        // BTC major: 0.70% wall (buffered ~0.80%, inside 0.75%..=1.50%) IS picked.
        let btc_valid = json!({
            "confluence": { "keyLevels": [{ "kind": "l2_wall", "side": "buy", "price": 49_650.0 }] }
        });
        let (_, risk_ok, reason_ok) = select_structural_stop("long", "BTC", 50_000.0, &btc_valid);
        assert_eq!(reason_ok, "Bid Wall");
        assert!((0.75..=1.50).contains(&risk_ok), "got {risk_ok}");

        // 2. SOL alt (reproducing trade #87 0.49% sub-noise stop):
        //    0.39% wall (buffered 0.49%) AND 0.80% wall (buffered 0.90% < 1.00% alt floor) are BOTH ignored!
        let sol_sub_noise = json!({
            "confluence": {
                "keyLevels": [
                    { "kind": "whale_sell_vwap", "side": "sell", "price": 100.39 },
                    { "kind": "l2_wall", "side": "sell", "price": 100.80 }
                ]
            }
        });
        let (sol_stop, sol_risk, sol_reason) = select_structural_stop("short", "SOL", 100.0, &sol_sub_noise);
        assert_eq!(sol_reason, "Default 1.25% stop");
        assert!((sol_risk - 1.25).abs() < 1e-6);
        assert!((sol_stop - 101.25).abs() < 1e-6);

        // SOL alt: when a sub-noise 0.39% wall AND a valid 1.10% wall (buffered ~1.20%) coexist, picks the 1.20% wall.
        let sol_mixed = json!({
            "confluence": {
                "keyLevels": [
                    { "kind": "whale_sell_vwap", "side": "sell", "price": 100.39 },
                    { "kind": "l2_wall", "side": "sell", "price": 101.10 }
                ]
            }
        });
        let (_, sol_mix_risk, sol_mix_reason) = select_structural_stop("short", "SOL", 100.0, &sol_mixed);
        assert_eq!(sol_mix_reason, "Ask Wall");
        assert!((1.00..=1.50).contains(&sol_mix_risk), "got {sol_mix_risk}");

        // SOL alt: when only a sub-noise 0.39% wall AND an over-cap 1.80% wall exist, ignores 0.39% and surfaces >1.50% for skip!
        let sol_over = json!({
            "confluence": {
                "keyLevels": [
                    { "kind": "l2_wall", "side": "sell", "price": 100.39 },
                    { "kind": "whale_sell_vwap", "side": "sell", "price": 101.80 }
                ]
            }
        });
        let (_, sol_over_risk, sol_over_reason) = select_structural_stop("short", "SOL", 100.0, &sol_over);
        assert_eq!(sol_over_reason, "Whale Sell VWAP");
        assert!(sol_over_risk > 1.50);

        // 3. Direct entry risk guard enforces BOTH floor and <= 1.50% cap for `gate_alert` and `ai`
        //    (in both shadow probation and live-budget modes).
        let snap_shadow = compute_portfolio_risk_snapshot(&[], &[], 1_000_000);
        let snap_live = compute_portfolio_risk_snapshot_with_config(&[], &[], 1_000_000, 0, true);
        for snap in [&snap_shadow, &snap_live] {
            for src in ["gate_alert", "ai"] {
                // BTC/ETH: < 0.75% skipped, 0.75%..=1.50% allowed, > 1.50% skipped.
                match evaluate_entry_risk(snap, &[], src, "BTC", "long", 0.74, None, false) {
                    EntryRiskDecision::Skip { reason } => assert!(reason.contains("stop_below_min_0.75pct"), "{reason}"),
                    other => panic!("expected BTC <0.75% skip for {src}, got {other:?}"),
                }
                match evaluate_entry_risk(snap, &[], src, "ETH", "short", 0.75, None, false) {
                    EntryRiskDecision::Allow { .. } => {}
                    other => panic!("expected ETH 0.75% allow for {src}, got {other:?}"),
                }
                match evaluate_entry_risk(snap, &[], src, "BTC", "long", 1.50, None, false) {
                    EntryRiskDecision::Allow { .. } => {}
                    other => panic!("expected BTC 1.50% allow for {src}, got {other:?}"),
                }
                match evaluate_entry_risk(snap, &[], src, "BTC", "long", 1.51, None, false) {
                    EntryRiskDecision::Skip { reason } => assert!(reason.contains("stop_exceeds_1.50pct"), "{reason}"),
                    other => panic!("expected BTC >1.50% skip for {src}, got {other:?}"),
                }

                // SOL alt: 0.49% and 0.99% skipped, 1.00%..=1.50% allowed, 1.51% skipped.
                match evaluate_entry_risk(snap, &[], src, "SOL", "short", 0.49, None, false) {
                    EntryRiskDecision::Skip { reason } => assert!(reason.contains("stop_below_min_1.00pct"), "{reason}"),
                    other => panic!("expected SOL 0.49% skip for {src}, got {other:?}"),
                }
                match evaluate_entry_risk(snap, &[], src, "SOL", "short", 0.99, None, false) {
                    EntryRiskDecision::Skip { reason } => assert!(reason.contains("stop_below_min_1.00pct"), "{reason}"),
                    other => panic!("expected SOL 0.99% skip for {src}, got {other:?}"),
                }
                match evaluate_entry_risk(snap, &[], src, "SOL", "short", 1.00, None, false) {
                    EntryRiskDecision::Allow { .. } => {}
                    other => panic!("expected SOL 1.00% allow for {src}, got {other:?}"),
                }
                match evaluate_entry_risk(snap, &[], src, "SOL", "short", 1.51, None, false) {
                    EntryRiskDecision::Skip { reason } => assert!(reason.contains("stop_exceeds_1.50pct"), "{reason}"),
                    other => panic!("expected SOL >1.50% skip for {src}, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn passive_absorption_and_macro_news_quarantine_to_shadow_while_edge_archetypes_stay_live() {
        assert_eq!(shadow_quarantine_tag("gate_alert", Some("passive_absorption"), false), Some(SHADOW_PASSIVE_ABSORPTION));
        assert_eq!(shadow_quarantine_tag("gate_alert", Some("passive_absorption"), true), None);
        assert_eq!(shadow_quarantine_tag("gate_alert", Some("spot_led_breakout"), false), None);
        assert_eq!(shadow_quarantine_tag("gate_alert", Some("distribution_top"), false), None);
        assert_eq!(shadow_quarantine_tag("news", Some("macro"), false), Some(SHADOW_MACRO_NEWS));
        assert_eq!(shadow_quarantine_tag("news", Some("security"), false), None);
        assert_eq!(shadow_quarantine_tag("news", Some("geopolitical"), false), None);
    }

    #[test]
    fn gate_alert_locks_profit_stop_at_1r_and_exits_at_be_lock_or_full_2r() {
        let entry = 100.0;
        let stop = 99.0; // 1.0% risk = $1.00
        let tp2 = 102.0;
        let tp3 = 103.0;
        let t0 = 1_000_000i64;

        // 1. Price rallies to +1.05R -> triggers +0.20R stop profit-lock with 0% partial close.
        match evaluate_open_trade_step(
            "gate_alert", "long", entry, stop, tp2, tp3, 1.0, t0, None, false, None, 0.0, None, 101.05, t0 + 60_000,
        ) {
            Some(TradeExitStep::PartialTp { partial_frac, new_stop_price, .. }) => {
                assert_eq!(partial_frac, 0.0, "gate_alert keeps 100% size running to 2R");
                assert!((new_stop_price - 100.20).abs() < 1e-6, "stop moved to +0.20R: {new_stop_price}");
            }
            other => panic!("expected +1R profit-lock step, got {other:?}"),
        }

        // 2. Price reverses to hit the ratcheted stop at 100.20 -> closes as `be_lock` at +0.20R gross (>0R net after VIP-0 fees!).
        match evaluate_open_trade_step(
            "gate_alert", "long", entry, 100.20, tp2, tp3, 1.0, t0, None, true, Some(101.0), 0.0, Some(1.0), 100.15, t0 + 120_000,
        ) {
            Some(TradeExitStep::Closed { status, gross_r, exit_price, exit_cost_kind, .. }) => {
                assert_eq!(status, "be_lock");
                assert!((exit_price - 100.20).abs() < 1e-6);
                assert!((gross_r - 0.20).abs() < 1e-6, "expected +0.20R, got {gross_r}");
                let costs = compute_trade_costs("gate_alert", "long", 1.0, t0, t0 + 120_000, exit_cost_kind, 0.0, None);
                assert!(gross_r - costs.cost_r > 0.05, "be_lock must be strictly net-positive after VIP-0 fees, got {}", gross_r - costs.cost_r);
            }
            other => panic!("expected be_lock close, got {other:?}"),
        }

        // 3. Price continues from locked state to 102.0 -> closes full 2.0R passive limit TP!
        match evaluate_open_trade_step(
            "gate_alert", "long", entry, 100.20, tp2, tp3, 1.0, t0, None, true, Some(101.0), 0.0, Some(1.0), 102.05, t0 + 180_000,
        ) {
            Some(TradeExitStep::Closed { status, gross_r, .. }) => {
                assert_eq!(status, "tp2");
                assert!((gross_r - 2.0).abs() < 1e-6);
            }
            other => panic!("expected full tp2 close, got {other:?}"),
        }
    }
}
