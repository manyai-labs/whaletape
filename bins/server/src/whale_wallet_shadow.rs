//! Live Forward Shadow Paper-Trading for Wallet-Follow Strategy Baskets (`V69`).
//!
//! Lets any trader save a backtested 1–5 wallet basket (mirror or inverse, sizing, leverage,
//! slippage/fees, optional SL/TP, coin allowlist, multi-wallet consensus) as a live forward
//! shadow strategy. A polite 30-second background loop mirrors live Hyperliquid position changes
//! with honest entry/exit slippage + taker fees and grades realized & unrealized PnL / R-multiples.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_core::format::{format_price, format_turnover};
use tradoor_store::now_ms;

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::decisions;
use crate::live_exec::{ExecMode, ExecOutcomeKind, LiveExecutor, SignalOrderRequest, LIVE_CONFIRM_PHRASE};
use crate::telegram;
use crate::whale_hyperliquid::{canonical_cohort_id, canonical_coin, normalize_wallet};
use crate::whale_wallet_watch::sanitize_watch_label;

pub const MAX_SHADOW_STRATEGIES_PER_OWNER: i64 = 5;
pub const MAX_SHADOW_WALLETS: usize = 5;
pub const LIVE_SHADOW_SOURCE: &str = "wallet_shadow";
pub const PROMO_MIN_CLOSED_TRADES: usize = 10;
pub const PROMO_MIN_TOTAL_R: f64 = 1.5;
pub const PROMO_MIN_WIN_RATE: f64 = 0.40;
pub const PROMO_MAX_DRAWDOWN_PCT: f64 = 20.0;
pub const PROMO_MIN_SL_PCT: f64 = 0.2;
pub const PROMO_MAX_SL_PCT: f64 = 5.0;
const DAY_MS: i64 = 86_400_000;
const MAX_GLOBAL_SHADOW_WALLETS: usize = 24;
const MAX_GLOBAL_ACTIVE_STRATEGIES: i64 = 150;
const SHADOW_GLOBAL_LOCK_KEY: i64 = 7_100_001;
const MAX_OPEN_SHADOW_TRADES: usize = 6;
const TICK_INTERVAL: Duration = Duration::from_secs(30);
const INITIAL_DELAY: Duration = Duration::from_secs(15);
const MARK_MAX_AGE_MS: i64 = 5 * 60_000;

static PIN_SYNC_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();

fn pin_sync_lock() -> &'static tokio::sync::Mutex<()> {
    PIN_SYNC_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ClosedTradeStats {
    pub closed_n: usize,
    pub wins: usize,
    pub realized_pnl: f64,
    pub total_r: f64,
    /// True historical peak-to-trough max drawdown percentage across closed equity curve (0..=100).
    pub max_drawdown_pct: f64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShadowStrategyRow {
    pub id: i64,
    pub owner: String,
    pub name: String,
    pub wallets: Vec<String>,
    pub mode: String,
    pub sizing: String,
    pub size_value: f64,
    pub leverage: f64,
    pub slippage_bps: f64,
    pub fee_bps: f64,
    pub stop_loss_pct: Option<f64>,
    pub take_profit_pct: Option<f64>,
    pub coins: Vec<String>,
    pub min_consensus: i32,
    pub initial_capital: f64,
    pub equity: f64,
    pub active: bool,
    pub notify_telegram: bool,
    pub cohort: Option<String>,
    pub cohort_coin: Option<String>,
    pub rebalance_hours: i32,
    pub last_rebalanced_at: i64,
    pub live_enabled: bool,
    pub live_mode: Option<String>,
    pub live_max_notional_usd: f64,
    pub live_daily_loss_cap_usd: f64,
    pub promoted_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PromotionGate {
    pub id: &'static str,
    pub label: &'static str,
    pub passed: bool,
    pub detail: String,
}

#[derive(Clone, Debug)]
pub struct LiveExecSnapshot {
    pub mode: ExecMode,
    pub venue: &'static str,
    pub armed: bool,
    pub killed: bool,
    pub allows_wallet_shadow: bool,
    pub max_order_usd: f64,
    pub arm_block_reason: Option<&'static str>,
}

impl LiveExecSnapshot {
    pub fn from_executor(exec: &LiveExecutor) -> Self {
        Self {
            mode: exec.mode(),
            venue: exec.venue().as_str(),
            armed: exec.is_armed(),
            killed: exec.is_killed(),
            allows_wallet_shadow: exec.allows_strategy(LIVE_SHADOW_SOURCE),
            max_order_usd: exec.max_order_usd(),
            arm_block_reason: exec.arm_block_reason(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PromotionReadiness {
    pub strategy_id: i64,
    pub eligible: bool,
    pub strategy_gates_passed: bool,
    pub live_enabled: bool,
    pub live_max_notional_usd: f64,
    pub live_daily_loss_cap_usd: f64,
    pub promoted_at: Option<i64>,
    pub server_live_mode: &'static str,
    pub server_live_venue: &'static str,
    pub server_armed: bool,
    pub server_killed: bool,
    pub server_max_order_usd: f64,
    pub requires_confirm_phrase: bool,
    pub gates: Vec<PromotionGate>,
}

/// Pure graduation-gate evaluator determining whether a shadow strategy qualifies for opt-in
/// micro-capital execution through `live_exec`.
pub fn evaluate_promotion_readiness(
    strat: &ShadowStrategyRow,
    closed: ClosedTradeStats,
    live: &LiveExecSnapshot,
) -> PromotionReadiness {
    let win_rate = if closed.closed_n > 0 {
        (closed.wins as f64) / (closed.closed_n as f64)
    } else {
        0.0
    };
    let eq_dd_pct = if strat.initial_capital.is_finite()
        && strat.initial_capital > 0.0
        && strat.equity.is_finite()
        && strat.equity < strat.initial_capital
    {
        ((strat.initial_capital - strat.equity) / strat.initial_capital) * 100.0
    } else {
        0.0
    };
    let drawdown_pct = if closed.max_drawdown_pct.is_finite() {
        closed.max_drawdown_pct.max(eq_dd_pct).clamp(0.0, 100.0)
    } else {
        100.0
    };

    let trades_ok = closed.closed_n >= PROMO_MIN_CLOSED_TRADES;
    let r_ok = closed.total_r.is_finite() && closed.total_r >= PROMO_MIN_TOTAL_R;
    let wr_ok = closed.closed_n > 0 && win_rate >= PROMO_MIN_WIN_RATE;
    let pnl_dd_ok = closed.realized_pnl.is_finite()
        && strat.equity.is_finite()
        && closed.realized_pnl > 0.0
        && drawdown_pct <= PROMO_MAX_DRAWDOWN_PCT;
    let sl_ok = strat
        .stop_loss_pct
        .is_some_and(|sl| sl.is_finite() && (PROMO_MIN_SL_PCT..=PROMO_MAX_SL_PCT).contains(&sl));
    let server_ok = live.armed && !live.killed && live.allows_wallet_shadow;

    let sl_detail = match strat.stop_loss_pct {
        Some(sl) if sl_ok => format!("SL {sl:.2}% within exchange STOP_MARKET bounds (0.2%–5.0%)"),
        Some(sl) => format!("SL {sl:.2}% outside safe bounds (must be 0.2%–5.0%)"),
        None => "Missing mandatory Stop-Loss (must be 0.2%–5.0% for exchange STOP_MARKET)".into(),
    };
    let server_detail = if live.killed {
        "Global live_exec kill-switch is ENGAGED".into()
    } else if !live.armed {
        format!(
            "Server TRADOOR_LIVE_EXEC={} ({})",
            live.mode.as_str(),
            live.arm_block_reason.unwrap_or("not armed")
        )
    } else if !live.allows_wallet_shadow {
        format!(
            "Add '{}' to TRADOOR_LIVE_STRATEGIES allowlist (mode={})",
            LIVE_SHADOW_SOURCE,
            live.mode.as_str()
        )
    } else {
        format!(
            "Server armed in {} mode (max ${:.0}/order)",
            live.mode.as_str(),
            live.max_order_usd
        )
    };

    let gates = vec![
        PromotionGate {
            id: "closed_trades",
            label: "Sample size",
            passed: trades_ok,
            detail: format!("{}/{PROMO_MIN_CLOSED_TRADES} closed shadow trades", closed.closed_n),
        },
        PromotionGate {
            id: "positive_r",
            label: "Net R-multiple",
            passed: r_ok,
            detail: format!("{:+.2}R (min +{PROMO_MIN_TOTAL_R:.2}R)", closed.total_r),
        },
        PromotionGate {
            id: "win_rate",
            label: "Win rate",
            passed: wr_ok,
            detail: format!("{:.1}% (min {:.0}%)", win_rate * 100.0, PROMO_MIN_WIN_RATE * 100.0),
        },
        PromotionGate {
            id: "pnl_drawdown",
            label: "Profit & DD",
            passed: pnl_dd_ok,
            detail: format!(
                "Realized {}${}, DD {:.1}% (max {PROMO_MAX_DRAWDOWN_PCT:.0}%)",
                if closed.realized_pnl >= 0.0 { "+" } else { "-" },
                format_turnover(closed.realized_pnl.abs()),
                drawdown_pct
            ),
        },
        PromotionGate {
            id: "mandatory_sl",
            label: "Hard Stop-Loss",
            passed: sl_ok,
            detail: sl_detail,
        },
        PromotionGate {
            id: "server_live_exec",
            label: "Server live_exec",
            passed: server_ok,
            detail: server_detail,
        },
    ];

    let strategy_gates_passed = trades_ok && r_ok && wr_ok && pnl_dd_ok && sl_ok;
    let eligible = strategy_gates_passed && server_ok && strat.active;

    PromotionReadiness {
        strategy_id: strat.id,
        eligible,
        strategy_gates_passed,
        live_enabled: strat.live_enabled,
        live_max_notional_usd: strat.live_max_notional_usd,
        live_daily_loss_cap_usd: strat.live_daily_loss_cap_usd,
        promoted_at: strat.promoted_at,
        server_live_mode: live.mode.as_str(),
        server_live_venue: live.venue,
        server_armed: live.armed,
        server_killed: live.killed,
        server_max_order_usd: live.max_order_usd,
        requires_confirm_phrase: live.mode == ExecMode::Live,
        gates,
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShadowTradeRow {
    pub id: i64,
    pub strategy_id: i64,
    pub coin: String,
    pub side: String,
    pub status: String,
    pub opened_at: i64,
    pub closed_at: Option<i64>,
    pub entry_px: f64,
    pub exit_px: Option<f64>,
    pub notional_usd: f64,
    pub margin_usd: f64,
    pub fees_usd: f64,
    pub slippage_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub r_multiple: Option<f64>,
    pub exit_reason: Option<String>,
    pub source_wallets: Vec<String>,
    pub live_submitted: bool,
    pub live_notional_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_qty: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_stop_order_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ShadowCloseOutcome {
    pub exit_px: f64,
    pub fees_usd: f64,
    pub slippage_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub r_multiple: f64,
    pub exit_reason: &'static str,
}

/// Evaluate multi-wallet directional consensus from live Hyperliquid positions.
/// Input map: `wallet -> coin -> (dir: +1|-1, mark_px, notional_usd)`.
/// Output map: `coin -> (target_dir: +1|-1, mark_px, agreeing_wallets)`.
pub fn evaluate_basket_consensus(
    positions_by_wallet: &HashMap<String, HashMap<String, (i8, f64, f64)>>,
    wallets: &[String],
    mode: &str,
    min_consensus: usize,
    coin_allowlist: &[String],
) -> HashMap<String, (i8, f64, Vec<String>)> {
    let filter: HashSet<String> = coin_allowlist
        .iter()
        .map(|c| canonical_coin(c))
        .filter(|c| !c.is_empty())
        .collect();
    let req = min_consensus.clamp(1, wallets.len().max(1));
    let inverse = mode.eq_ignore_ascii_case("inverse");

    let mut per_coin: HashMap<String, (Vec<String>, Vec<String>, f64)> = HashMap::new();
    for w in wallets {
        let Some(pos_map) = positions_by_wallet.get(w) else { continue };
        for (coin, &(dir, mark_px, _ntl)) in pos_map {
            if !filter.is_empty() && !filter.contains(coin) {
                continue;
            }
            if !(mark_px.is_finite() && mark_px > 0.0) {
                continue;
            }
            let entry = per_coin
                .entry(coin.clone())
                .or_insert_with(|| (Vec::new(), Vec::new(), mark_px));
            entry.2 = mark_px;
            if dir > 0 {
                entry.0.push(w.clone());
            } else if dir < 0 {
                entry.1.push(w.clone());
            }
        }
    }

    let mut out = HashMap::new();
    for (coin, (longs, shorts, mark_px)) in per_coin {
        let (raw_dir, agreeing) = if longs.len() >= req && longs.len() > shorts.len() {
            (1i8, longs)
        } else if shorts.len() >= req && shorts.len() > longs.len() {
            (-1i8, shorts)
        } else {
            continue;
        };
        let target_dir = if inverse { -raw_dir } else { raw_dir };
        out.insert(coin, (target_dir, mark_px, agreeing));
    }
    out
}

/// Evaluate whether an open shadow trade should close on current mark price & basket consensus.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_open_trade_exit(
    trade: &ShadowTradeRow,
    mark_px: f64,
    target_dir: i8,
    sl_pct: Option<f64>,
    tp_pct: Option<f64>,
    leverage: f64,
    slip_bps: f64,
    fee_bps: f64,
) -> Option<ShadowCloseOutcome> {
    if !(mark_px.is_finite() && mark_px > 0.0 && trade.entry_px.is_finite() && trade.entry_px > 0.0) {
        return None;
    }
    let dir: f64 = if trade.side == "long" { 1.0 } else { -1.0 };
    let cur_dir: i8 = if trade.side == "long" { 1 } else { -1 };
    let lev = if leverage.is_finite() { leverage.clamp(1.0, 20.0) } else { 2.0 };
    let slip = if slip_bps.is_finite() { slip_bps.clamp(0.0, 200.0) } else { 5.0 } / 10_000.0;
    let fee_rate = if fee_bps.is_finite() { fee_bps.clamp(0.0, 100.0) } else { 4.5 } / 10_000.0;

    let liq_px = if cur_dir > 0 {
        trade.entry_px * (1.0 - 0.9 / lev)
    } else {
        trade.entry_px * (1.0 + 0.9 / lev)
    };
    let sl_px = sl_pct
        .filter(|v| v.is_finite() && *v > 0.0 && *v < 95.0)
        .map(|pct| {
            if cur_dir > 0 {
                trade.entry_px * (1.0 - pct / 100.0)
            } else {
                trade.entry_px * (1.0 + pct / 100.0)
            }
        });
    let tp_px = tp_pct
        .filter(|v| v.is_finite() && *v > 0.0 && *v < 10_000.0)
        .map(|pct| {
            if cur_dir > 0 {
                trade.entry_px * (1.0 + pct / 100.0)
            } else {
                // Shorts cannot profit more than ~95% move toward 0; keep TP strictly positive.
                trade.entry_px * (1.0 - (pct / 100.0).min(0.95))
            }
        });

    let (raw_exit, apply_slip, reason): (f64, bool, &'static str) =
        if (cur_dir > 0 && mark_px <= liq_px) || (cur_dir < 0 && mark_px >= liq_px) {
            (liq_px.max(1e-9), false, "liquidation")
        } else if let Some(sl) = sl_px.filter(|&s| (cur_dir > 0 && mark_px <= s) || (cur_dir < 0 && mark_px >= s)) {
            // Honest live gap-through SL fill: execute at the worse of sl_px and observed mark_px.
            let fill = if cur_dir > 0 { sl.min(mark_px) } else { sl.max(mark_px) };
            (fill.max(1e-9), true, "stop_loss")
        } else if let Some(tp) = tp_px.filter(|&t| (cur_dir > 0 && mark_px >= t) || (cur_dir < 0 && mark_px <= t)) {
            (tp, false, "take_profit")
        } else if target_dir != cur_dir {
            (mark_px, true, if target_dir == 0 { "signal_close" } else { "signal_flip" })
        } else {
            return None;
        };

    let exec_exit = if apply_slip {
        if cur_dir > 0 {
            raw_exit * (1.0 - slip)
        } else {
            raw_exit * (1.0 + slip)
        }
    } else {
        raw_exit
    };
    let qty = trade.notional_usd / trade.entry_px;
    let gross_pnl = (exec_exit - trade.entry_px) * qty * dir;
    let exit_fee = (exec_exit * qty) * fee_rate;
    let exit_slip = (exec_exit - raw_exit).abs() * qty;
    let total_fees = trade.fees_usd + exit_fee;
    let total_slip = trade.slippage_usd + exit_slip;
    // Note: entry slippage is already baked into `trade.entry_px` on open; deduct entry+exit fees now.
    let net_pnl = (gross_pnl - total_fees).max(-trade.margin_usd);
    let return_pct = if trade.margin_usd > 0.0 {
        (net_pnl / trade.margin_usd) * 100.0
    } else {
        0.0
    };
    let risk_usd = sl_pct
        .filter(|v| v.is_finite() && *v > 0.0)
        .map(|pct| (trade.notional_usd * pct / 100.0).max(1.0))
        .unwrap_or_else(|| (trade.margin_usd * 0.05).max(1.0));
    let r_multiple = (net_pnl / risk_usd).clamp(-50.0, 50.0);

    Some(ShadowCloseOutcome {
        exit_px: exec_exit,
        fees_usd: total_fees,
        slippage_usd: total_slip,
        net_pnl_usd: net_pnl,
        return_pct,
        r_multiple,
        exit_reason: reason,
    })
}

fn unrealized_pnl_of(trade: &ShadowTradeRow, mark_px: f64) -> f64 {
    if !(mark_px.is_finite() && mark_px > 0.0 && trade.entry_px > 0.0) {
        return 0.0;
    }
    let dir = if trade.side == "long" { 1.0 } else { -1.0 };
    let qty = trade.notional_usd / trade.entry_px;
    ((mark_px - trade.entry_px) * qty * dir - trade.fees_usd).max(-trade.margin_usd)
}

/// Release `stopped_dir` suppression once a baselined basket flattens or flips away from the stopped direction.
fn reconcile_stopped_dirs(
    stopped_dir: &mut HashMap<(i64, String), i8>,
    strat_id: i64,
    consensus: &HashMap<String, (i8, f64, Vec<String>)>,
) {
    stopped_dir.retain(|(sid, coin), &mut blocked_dir| {
        if *sid != strat_id {
            return true;
        }
        consensus.get(coin).is_some_and(|&(dir, _, _)| dir == blocked_dir)
    });
}

fn is_reentry_suppressed(
    stopped_dir: &HashMap<(i64, String), i8>,
    strat_id: i64,
    coin: &str,
    dir: i8,
) -> bool {
    stopped_dir
        .get(&(strat_id, coin.to_string()))
        .is_some_and(|&blocked| blocked == dir)
}

fn suppresses_same_dir_reentry(exit_reason: &str) -> bool {
    matches!(exit_reason, "stop_loss" | "take_profit" | "liquidation")
}

/// Returns true when a cohort-backed shadow strategy is due for periodic wallet re-resolution.
pub fn should_rebalance_cohort(
    cohort: Option<&str>,
    rebalance_hours: i32,
    last_rebalanced_at: i64,
    now: i64,
) -> bool {
    let Some(cid) = cohort.and_then(canonical_cohort_id) else {
        return false;
    };
    let _ = cid;
    let interval_ms = i64::from(rebalance_hours.clamp(1, 168)) * 3_600_000;
    last_rebalanced_at <= 0 || now.saturating_sub(last_rebalanced_at) >= interval_ms
}

#[allow(clippy::too_many_arguments)]
pub fn format_shadow_open_alert(
    strat_name: &str,
    mode: &str,
    coin: &str,
    side: &str,
    entry_px: f64,
    notional_usd: f64,
    sl_pct: Option<f64>,
    tp_pct: Option<f64>,
    agreeing_n: usize,
    at: i64,
    utc_offset: i32,
) -> String {
    let icon = if side == "long" { "🟢" } else { "🔴" };
    let side_up = side.to_ascii_uppercase();
    let mode_tag = if mode.eq_ignore_ascii_case("inverse") { "INVERSE" } else { "MIRROR" };
    let mut guards = Vec::new();
    if let Some(sl) = sl_pct.filter(|v| v.is_finite() && *v > 0.0) {
        guards.push(format!("SL {sl:.1}%"));
    }
    if let Some(tp) = tp_pct.filter(|v| v.is_finite() && *v > 0.0) {
        guards.push(format!("TP {tp:.1}%"));
    }
    let guard_str = if guards.is_empty() {
        String::new()
    } else {
        format!(" · {}", guards.join(" / "))
    };
    format!(
        "{icon} Shadow Trade Opened · {strat_name} ({mode_tag})\n\
         {coin} {side_up} ${} @ {}{guard_str}\n\
         Signal: {agreeing_n} wallet{} agreed · {}",
        format_turnover(notional_usd),
        format_price(entry_px, None),
        if agreeing_n == 1 { "" } else { "s" },
        telegram::stamp(at, utc_offset),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn format_shadow_close_alert(
    strat_name: &str,
    coin: &str,
    side: &str,
    entry_px: f64,
    exit_px: f64,
    net_pnl_usd: f64,
    return_pct: f64,
    r_multiple: f64,
    exit_reason: &str,
    new_equity: f64,
    at: i64,
    utc_offset: i32,
) -> String {
    let icon = if net_pnl_usd >= 0.0 { "✅" } else { "❌" };
    let pnl_str = if net_pnl_usd >= 0.0 {
        format!("+${}", format_turnover(net_pnl_usd))
    } else {
        format!("-${}", format_turnover(net_pnl_usd.abs()))
    };
    format!(
        "{icon} Shadow Trade Closed · {strat_name}\n\
         {coin} {} {} → {} ({})\n\
         Net: {pnl_str} ({return_pct:+.1}%, {r_multiple:+.2}R) · Equity ${} · {}",
        side.to_ascii_uppercase(),
        format_price(entry_px, None),
        format_price(exit_px, None),
        exit_reason.replace('_', " "),
        format_turnover(new_equity),
        telegram::stamp(at, utc_offset),
    )
}

// ---------------------------------------------------------------- Background Forward Evaluator

pub fn spawn(state: AppState) {
    tokio::spawn(async move {
        let mut shutdown = state.shutdown.clone();
        tokio::select! {
            () = tokio::time::sleep(INITIAL_DELAY) => {}
            _ = shutdown.changed() => return,
        }
        let mut ticker = tokio::time::interval(TICK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stopped_dir: HashMap<(i64, String), i8> = HashMap::new();
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(e) = evaluate_once(&state, &mut stopped_dir).await {
                        tracing::debug!(error = %e, "wallet shadow strategy tick");
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    });
}

async fn load_strategies_sql(
    pool: &deadpool_postgres::Pool,
    owner_filter: Option<&str>,
    active_only: bool,
) -> anyhow::Result<Vec<ShadowStrategyRow>> {
    let client = pool.get().await?;
    let rows = match (owner_filter, active_only) {
        (Some(own), true) => {
            client
                .query(
                    "SELECT id, owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                            stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, notify_telegram,
                            cohort, cohort_coin, rebalance_hours, last_rebalanced_at,
                            live_enabled, live_mode, live_max_notional_usd, live_daily_loss_cap_usd, promoted_at, created_at, updated_at
                     FROM whale_shadow_strategy
                     WHERE owner = $1 AND active = TRUE
                     ORDER BY live_enabled DESC, updated_at DESC",
                    &[&own],
                )
                .await?
        }
        (Some(own), false) => {
            client
                .query(
                    "SELECT id, owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                            stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, notify_telegram,
                            cohort, cohort_coin, rebalance_hours, last_rebalanced_at,
                            live_enabled, live_mode, live_max_notional_usd, live_daily_loss_cap_usd, promoted_at, created_at, updated_at
                     FROM whale_shadow_strategy
                     WHERE owner = $1
                     ORDER BY updated_at DESC",
                    &[&own],
                )
                .await?
        }
        (None, true) => {
            client
                .query(
                    "SELECT id, owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                            stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, notify_telegram,
                            cohort, cohort_coin, rebalance_hours, last_rebalanced_at,
                            live_enabled, live_mode, live_max_notional_usd, live_daily_loss_cap_usd, promoted_at, created_at, updated_at
                     FROM whale_shadow_strategy
                     WHERE active = TRUE
                     ORDER BY live_enabled DESC, updated_at DESC
                     LIMIT 200",
                    &[],
                )
                .await?
        }
        _ => {
            client
                .query(
                    "SELECT id, owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                            stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, notify_telegram,
                            cohort, cohort_coin, rebalance_hours, last_rebalanced_at,
                            live_enabled, live_mode, live_max_notional_usd, live_daily_loss_cap_usd, promoted_at, created_at, updated_at
                     FROM whale_shadow_strategy
                     ORDER BY live_enabled DESC, updated_at DESC
                     LIMIT 200",
                    &[],
                )
                .await?
        }
    };
    Ok(rows
        .into_iter()
        .map(|r| ShadowStrategyRow {
            id: r.get(0),
            owner: r.get(1),
            name: r.get(2),
            wallets: r.get(3),
            mode: r.get(4),
            sizing: r.get(5),
            size_value: r.get(6),
            leverage: r.get(7),
            slippage_bps: r.get(8),
            fee_bps: r.get(9),
            stop_loss_pct: r.get(10),
            take_profit_pct: r.get(11),
            coins: r.get(12),
            min_consensus: r.get(13),
            initial_capital: r.get(14),
            equity: r.get(15),
            active: r.get(16),
            notify_telegram: r.get(17),
            cohort: r.get(18),
            cohort_coin: r.get(19),
            rebalance_hours: r.get(20),
            last_rebalanced_at: r.get(21),
            live_enabled: r.get(22),
            live_mode: r.get(23),
            live_max_notional_usd: r.get(24),
            live_daily_loss_cap_usd: r.get(25),
            promoted_at: r.get(26),
            created_at: r.get(27),
            updated_at: r.get(28),
        })
        .collect())
}

async fn load_trades_for_strategies(
    pool: &deadpool_postgres::Pool,
    strat_ids: &[i64],
    open_only: bool,
) -> anyhow::Result<Vec<ShadowTradeRow>> {
    if strat_ids.is_empty() {
        return Ok(Vec::new());
    }
    let client = pool.get().await?;
    let sql = if open_only {
        "SELECT id, strategy_id, coin, side, status, opened_at, closed_at, entry_px, exit_px,
                notional_usd, margin_usd, fees_usd, slippage_usd, net_pnl_usd, return_pct, r_multiple, exit_reason, source_wallets,
                live_submitted, live_notional_usd, live_qty, live_stop_order_id
         FROM whale_shadow_trade
         WHERE strategy_id = ANY($1) AND status = 'open'
         ORDER BY opened_at DESC"
    } else {
        "SELECT id, strategy_id, coin, side, status, opened_at, closed_at, entry_px, exit_px,
                notional_usd, margin_usd, fees_usd, slippage_usd, net_pnl_usd, return_pct, r_multiple, exit_reason, source_wallets,
                live_submitted, live_notional_usd, live_qty, live_stop_order_id
         FROM whale_shadow_trade
         WHERE strategy_id = ANY($1)
         ORDER BY opened_at DESC
         LIMIT 500"
    };
    let rows = client.query(sql, &[&strat_ids]).await?;
    Ok(rows
        .into_iter()
        .map(|r| ShadowTradeRow {
            id: r.get(0),
            strategy_id: r.get(1),
            coin: r.get(2),
            side: r.get(3),
            status: r.get(4),
            opened_at: r.get(5),
            closed_at: r.get(6),
            entry_px: r.get(7),
            exit_px: r.get(8),
            notional_usd: r.get(9),
            margin_usd: r.get(10),
            fees_usd: r.get(11),
            slippage_usd: r.get(12),
            net_pnl_usd: r.get(13),
            return_pct: r.get(14),
            r_multiple: r.get(15),
            exit_reason: r.get(16),
            source_wallets: r.get(17),
            live_submitted: r.get(18),
            live_notional_usd: r.get(19),
            live_qty: r.get(20),
            live_stop_order_id: r.get(21),
        })
        .collect())
}

async fn load_closed_stats_sql(
    pool: &deadpool_postgres::Pool,
    strat_ids: &[i64],
) -> anyhow::Result<HashMap<i64, ClosedTradeStats>> {
    if strat_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let client = pool.get().await?;
    let rows = client
        .query(
            "WITH ordered AS (
                 SELECT t.strategy_id,
                        t.net_pnl_usd,
                        COALESCE(t.r_multiple, 0)::double precision AS r_mult,
                        s.initial_capital + SUM(t.net_pnl_usd) OVER (
                            PARTITION BY t.strategy_id ORDER BY COALESCE(t.closed_at, t.opened_at), t.id
                        ) AS eq_after,
                        s.initial_capital
                 FROM whale_shadow_trade t
                 JOIN whale_shadow_strategy s ON s.id = t.strategy_id
                 WHERE t.strategy_id = ANY($1) AND t.status <> 'open'
             ),
             peaks AS (
                 SELECT strategy_id,
                        net_pnl_usd,
                        r_mult,
                        eq_after,
                        GREATEST(
                            initial_capital,
                            MAX(eq_after) OVER (
                                PARTITION BY strategy_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                            )
                        ) AS peak_eq
                 FROM ordered
             )
             SELECT strategy_id,
                    COUNT(*)::bigint AS closed_n,
                    COALESCE(SUM(CASE WHEN net_pnl_usd > 0 THEN 1 ELSE 0 END), 0)::bigint AS wins,
                    COALESCE(SUM(net_pnl_usd), 0)::double precision AS realized_pnl,
                    COALESCE(SUM(r_mult), 0)::double precision AS total_r,
                    COALESCE(MAX(CASE WHEN peak_eq > 0 THEN GREATEST(0.0, (peak_eq - eq_after) / peak_eq * 100.0) ELSE 0.0 END), 0.0)::double precision AS max_dd_pct
             FROM peaks
             GROUP BY strategy_id",
            &[&strat_ids],
        )
        .await?;
    let mut out = HashMap::with_capacity(rows.len());
    for r in rows {
        let sid: i64 = r.get(0);
        out.insert(
            sid,
            ClosedTradeStats {
                closed_n: r.get::<_, i64>(1).max(0) as usize,
                wins: r.get::<_, i64>(2).max(0) as usize,
                realized_pnl: r.get(3),
                total_r: r.get(4),
                max_drawdown_pct: r.get::<_, f64>(5).clamp(0.0, 100.0),
            },
        );
    }
    Ok(out)
}

async fn collect_prioritized_shadow_wallets(
    pool: &deadpool_postgres::Pool,
    strategies: &[ShadowStrategyRow],
) -> Vec<String> {
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let open_strat_ids: HashSet<i64> = if ids.is_empty() {
        HashSet::new()
    } else if let Ok(client) = pool.get().await {
        client
            .query(
                "SELECT DISTINCT strategy_id FROM whale_shadow_trade WHERE strategy_id = ANY($1) AND status = 'open'",
                &[&ids],
            )
            .await
            .map(|rows| rows.into_iter().map(|r| r.get::<_, i64>(0)).collect())
            .unwrap_or_default()
    } else {
        HashSet::new()
    };

    // Prioritize strategies holding open trades so active positions are never starved by the HL pin cap.
    let mut all_wallets: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for pass_open_first in [true, false] {
        for s in strategies {
            if open_strat_ids.contains(&s.id) != pass_open_first {
                continue;
            }
            for w in &s.wallets {
                if seen.insert(w.clone()) {
                    all_wallets.push(w.clone());
                }
            }
        }
    }
    all_wallets
}

async fn evaluate_once(
    state: &AppState,
    stopped_dir: &mut HashMap<(i64, String), i8>,
) -> anyhow::Result<()> {
    let Some(hl) = state.hl_whales.as_ref() else {
        return Ok(());
    };
    let now = now_ms();
    let cur_live_mode = state.live_exec.mode().as_str();
    let (strategies, all_wallets) = {
        let _guard = pin_sync_lock().lock().await;
        let mut strategies = load_strategies_sql(&state.work, None, true).await?;
        // Auto-demote any promoted strategy whose approved `live_mode` does not match the running
        // server `TRADOOR_LIVE_EXEC` mode (prevents dry_run/testnet promotions escalating into live mainnet!).
        if let Ok(mut rebal_client) = state.work.get().await {
            for s in &mut strategies {
                if s.live_enabled && s.live_mode.as_deref() != Some(cur_live_mode) {
                    let _ = rebal_client
                        .execute(
                            "UPDATE whale_shadow_strategy
                             SET live_enabled = FALSE, live_mode = NULL, updated_at = $2
                             WHERE id = $1",
                            &[&s.id, &now],
                        )
                        .await;
                    tracing::warn!(
                        strategy_id = s.id,
                        approved_mode = ?s.live_mode,
                        current_mode = cur_live_mode,
                        "auto-demoted shadow strategy on live_exec mode mismatch"
                    );
                    s.live_enabled = false;
                    s.live_mode = None;
                }
            }
            // Auto-rebalance dynamic Smart Money cohort baskets under the global advisory lock so
            // concurrent `create_shadow_strategy` / `update_shadow_strategy` requests cannot overshoot `MAX_GLOBAL_SHADOW_WALLETS`.
            for s in &mut strategies {
                if !should_rebalance_cohort(s.cohort.as_deref(), s.rebalance_hours, s.last_rebalanced_at, now) {
                    continue;
                }
                let Some(cid) = s.cohort.as_deref() else { continue };
                let Some(def) = hl.resolve_cohort(cid, s.cohort_coin.as_deref()) else { continue };
                let next_wallets: Vec<String> = def
                    .wallets
                    .into_iter()
                    .take(MAX_SHADOW_WALLETS)
                    .map(|w| w.wallet)
                    .collect();
                if next_wallets.is_empty() {
                    continue;
                }
                let Ok(tx) = rebal_client.transaction().await else { continue };
                if tx
                    .execute("SELECT pg_advisory_xact_lock($1)", &[&SHADOW_GLOBAL_LOCK_KEY])
                    .await
                    .is_err()
                {
                    continue;
                }
                let Ok(other_rows) = tx
                    .query(
                        "SELECT wallets FROM whale_shadow_strategy WHERE active = TRUE AND id <> $1",
                        &[&s.id],
                    )
                    .await
                else {
                    continue;
                };
                let mut projected: HashSet<String> = HashSet::new();
                for row in other_rows {
                    let ws: Vec<String> = row.get(0);
                    for w in ws {
                        projected.insert(w);
                    }
                }
                for w in &next_wallets {
                    projected.insert(w.clone());
                }
                if projected.len() > MAX_GLOBAL_SHADOW_WALLETS {
                    tracing::debug!(strategy_id = s.id, cohort = %cid, "skipping cohort rebalance: global wallet pool full");
                    continue;
                }
                if tx
                    .execute(
                        "UPDATE whale_shadow_strategy
                         SET wallets = $2, last_rebalanced_at = $3, updated_at = $3
                         WHERE id = $1 AND active = TRUE",
                        &[&s.id, &next_wallets, &now],
                    )
                    .await
                    .is_ok()
                    && tx.commit().await.is_ok()
                {
                    if s.wallets != next_wallets {
                        tracing::info!(
                            strategy_id = s.id,
                            cohort = %cid,
                            wallets = next_wallets.len(),
                            "rebalanced dynamic Smart Money cohort shadow basket"
                        );
                    }
                    s.wallets = next_wallets;
                    s.last_rebalanced_at = now;
                }
            }
        }
        let all_wallets = collect_prioritized_shadow_wallets(&state.work, &strategies).await;
        hl.set_shadow_wallets(all_wallets.clone());
        (strategies, all_wallets)
    };
    let active_ids: HashSet<i64> = strategies.iter().map(|s| s.id).collect();
    stopped_dir.retain(|(sid, _), _| active_ids.contains(sid));
    if strategies.is_empty() {
        return Ok(());
    }

    let pos_by_wallet = hl.active_positions_by_wallet(&all_wallets);
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let open_trades = load_trades_for_strategies(&state.work, &ids, true).await?;
    let mut open_by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in open_trades {
        open_by_strat.entry(t.strategy_id).or_default().push(t);
    }
    // On-demand `allMids` fallback fetched at most once per tick if any open shadow trade lacks a fresh HL mark.
    let needs_mids = open_by_strat
        .values()
        .flatten()
        .any(|t| hl.latest_mark_px(&t.coin, MARK_MAX_AGE_MS).is_none());
    let all_mids: HashMap<String, f64> = if needs_mids {
        hl.fetch_all_mids().await
    } else {
        HashMap::new()
    };

    let mut client = state.work.get().await?;

    for mut strat in strategies {
        let all_baselined = strat
            .wallets
            .iter()
            .all(|w| pos_by_wallet.contains_key(w));
        let consensus = if all_baselined {
            evaluate_basket_consensus(
                &pos_by_wallet,
                &strat.wallets,
                &strat.mode,
                strat.min_consensus.max(1) as usize,
                &strat.coins,
            )
        } else {
            HashMap::new()
        };
        if all_baselined {
            reconcile_stopped_dirs(stopped_dir, strat.id, &consensus);
        }
        let mut opens = open_by_strat.remove(&strat.id).unwrap_or_default();
        let mut equity = if strat.equity.is_finite() { strat.equity.max(0.0) } else { 0.0 };
        let mut changed = false;

        // 1. Evaluate exits on existing open trades.
        // While waiting for basket wallets to complete their initial Hyperliquid baseline poll
        // (e.g. immediately after server restart), preserve signal continuity and still enforce SL/TP/liq.
        let mut still_open: Vec<ShadowTradeRow> = Vec::new();
        for trade in opens.drain(..) {
            let cur_dir: i8 = if trade.side == "long" { 1 } else { -1 };
            let target_dir = if all_baselined {
                consensus.get(&trade.coin).map_or(0, |(d, _, _)| *d)
            } else {
                cur_dir
            };
            // Prefer fresh Hyperliquid mark price (`consensus` -> recent `last_mark_px` -> `allMids` -> multi-venue `whales`).
            // Never close at `trade.entry_px` when no live price exists; wait for the next tick instead.
            let mark_px_opt = consensus
                .get(&trade.coin)
                .map(|(_, px, _)| *px)
                .filter(|px| px.is_finite() && *px > 0.0)
                .or_else(|| hl.latest_mark_px(&trade.coin, MARK_MAX_AGE_MS))
                .or_else(|| all_mids.get(&trade.coin).copied().filter(|px| px.is_finite() && *px > 0.0))
                .or_else(|| state.whales.as_ref().and_then(|w| w.latest_price(&trade.coin, now)));

            let Some(mark_px) = mark_px_opt else {
                still_open.push(trade);
                continue;
            };

            if let Some(out) = evaluate_open_trade_exit(
                &trade,
                mark_px,
                target_dir,
                strat.stop_loss_pct,
                strat.take_profit_pct,
                strat.leverage,
                strat.slippage_bps,
                strat.fee_bps,
            ) {
                let close_res: anyhow::Result<u64> = async {
                    let tx = client.transaction().await?;
                    let updated = tx
                        .execute(
                            "UPDATE whale_shadow_trade
                             SET status = 'closed', closed_at = $2, exit_px = $3, fees_usd = $4, slippage_usd = $5,
                                 net_pnl_usd = $6, return_pct = $7, r_multiple = $8, exit_reason = $9
                             WHERE id = $1 AND status = 'open'",
                            &[
                                &trade.id,
                                &now,
                                &out.exit_px,
                                &out.fees_usd,
                                &out.slippage_usd,
                                &out.net_pnl_usd,
                                &out.return_pct,
                                &out.r_multiple,
                                &out.exit_reason,
                            ],
                        )
                        .await?;
                    if updated == 1 {
                        let next_eq = (equity + out.net_pnl_usd).max(0.0);
                        tx.execute(
                            "UPDATE whale_shadow_strategy SET equity = $2, updated_at = $3 WHERE id = $1",
                            &[&strat.id, &next_eq, &now],
                        )
                        .await?;
                    }
                    tx.commit().await?;
                    Ok(updated)
                }
                .await;
                match close_res {
                    Ok(1) => {
                        equity = (equity + out.net_pnl_usd).max(0.0);
                        changed = true;
                        if suppresses_same_dir_reentry(out.exit_reason) {
                            stopped_dir.insert((strat.id, trade.coin.clone()), cur_dir);
                        }
                        if trade.live_submitted {
                            let close_rec = state
                                .live_exec
                                .close_signal_position(
                                    LIVE_SHADOW_SOURCE,
                                    &trade.coin,
                                    &trade.side,
                                    trade.live_notional_usd,
                                    trade.live_qty.as_deref(),
                                    trade.live_stop_order_id.as_deref(),
                                )
                                .await;
                            tracing::info!(
                                strategy_id = strat.id,
                                trade_id = trade.id,
                                coin = %trade.coin,
                                kind = ?close_rec.kind,
                                detail = %close_rec.detail,
                                "closed live_exec position for shadow trade exit"
                            );
                            let live_scale = if trade.notional_usd > 0.0 && trade.live_notional_usd > 0.0 {
                                (trade.live_notional_usd / trade.notional_usd).max(0.0)
                            } else {
                                0.0
                            };
                            let scaled_pnl = out.net_pnl_usd * live_scale;
                            // Only feed simulated scaled PnL into `live_exec` in DryRun; Testnet/Live rely on exchange REALIZED_PNL.
                            let global_breached = if state.live_exec.mode() == ExecMode::DryRun {
                                state.live_exec.note_realized_pnl(scaled_pnl, now)
                            } else {
                                false
                            };
                            let day_start = now - now.rem_euclid(DAY_MS);
                            let pnl_since = strat.promoted_at.map_or(day_start, |p| p.max(day_start));
                            let strat_day_live_pnl: f64 = client
                                .query_one(
                                    "SELECT COALESCE(SUM(
                                         CASE WHEN notional_usd > 0 AND live_notional_usd > 0
                                              THEN net_pnl_usd * GREATEST(0.0, live_notional_usd / notional_usd)
                                              ELSE 0.0 END
                                     ), 0.0)::double precision
                                     FROM whale_shadow_trade
                                     WHERE strategy_id = $1 AND status <> 'open' AND live_submitted = TRUE AND closed_at >= $2",
                                    &[&strat.id, &pnl_since],
                                )
                                .await
                                .map(|r| r.get(0))
                                .unwrap_or(0.0);
                            if strat.live_enabled
                                && (global_breached
                                    || state.live_exec.is_killed()
                                    || strat_day_live_pnl <= -strat.live_daily_loss_cap_usd)
                            {
                                strat.live_enabled = false;
                                strat.live_mode = None;
                                let _ = client
                                    .execute(
                                        "UPDATE whale_shadow_strategy SET live_enabled = FALSE, live_mode = NULL, updated_at = $2 WHERE id = $1",
                                        &[&strat.id, &now],
                                    )
                                    .await;
                                tracing::warn!(
                                    strategy_id = strat.id,
                                    strat_day_live_pnl,
                                    daily_cap = strat.live_daily_loss_cap_usd,
                                    "auto-demoted live shadow strategy due to daily loss cap or kill switch"
                                );
                                if strat.notify_telegram
                                    && let Some(notify) = state.notify.as_ref()
                                {
                                    let s_name = strat.name.clone();
                                    let cap = strat.live_daily_loss_cap_usd;
                                    notify
                                        .send_to_owner(&strat.owner, move |offset| {
                                            format!(
                                                "🛑 Live Shadow Auto-Demoted · {s_name}\n\
                                                 Micro-capital live execution halted (daily loss cap ${cap:.0} or kill-switch triggered) · {}",
                                                telegram::stamp(now, offset)
                                            )
                                        })
                                        .await;
                                }
                            }
                        }
                        if strat.notify_telegram && let Some(notify) = state.notify.as_ref() {
                            let s_name = strat.name.clone();
                            let c_name = trade.coin.clone();
                            let s_side = trade.side.clone();
                            let e_px = trade.entry_px;
                            let out_c = out.clone();
                            let eq_now = equity;
                            notify
                                .send_to_owner(&strat.owner, move |offset| {
                                    format_shadow_close_alert(
                                        &s_name,
                                        &c_name,
                                        &s_side,
                                        e_px,
                                        out_c.exit_px,
                                        out_c.net_pnl_usd,
                                        out_c.return_pct,
                                        out_c.r_multiple,
                                        out_c.exit_reason,
                                        eq_now,
                                        now,
                                        offset,
                                    )
                                })
                                .await;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::debug!(error = %e, strategy_id = strat.id, trade_id = trade.id, "shadow trade close failed");
                        still_open.push(trade);
                    }
                }
            } else {
                still_open.push(trade);
            }
        }

        if !all_baselined {
            continue;
        }

        // 2. Open new shadow trades deterministically where basket consensus is active and coin isn't open/stopped.
        let open_coins: HashSet<String> = still_open.iter().map(|t| t.coin.clone()).collect();
        let mut locked_margin: f64 = still_open
            .iter()
            .map(|t| if t.margin_usd.is_finite() { t.margin_usd.max(0.0) } else { 0.0 })
            .sum();
        let mut open_count = still_open.len();
        let slip = if strat.slippage_bps.is_finite() { strat.slippage_bps.clamp(0.0, 200.0) } else { 5.0 } / 10_000.0;
        let fee_rate = if strat.fee_bps.is_finite() { strat.fee_bps.clamp(0.0, 100.0) } else { 4.5 } / 10_000.0;
        let lev = if strat.leverage.is_finite() { strat.leverage.clamp(1.0, 20.0) } else { 2.0 };
        let size_val = if strat.size_value.is_finite() { strat.size_value } else { 20.0 };

        let mut ordered_consensus: Vec<(String, i8, f64, Vec<String>)> = consensus
            .into_iter()
            .map(|(coin, (dir, px, wallets))| (coin, dir, px, wallets))
            .collect();
        ordered_consensus.sort_by(|a, b| b.3.len().cmp(&a.3.len()).then_with(|| a.0.cmp(&b.0)));

        for (coin, dir, mark_px, agreeing) in ordered_consensus {
            if open_count >= MAX_OPEN_SHADOW_TRADES
                || open_coins.contains(&coin)
                || is_reentry_suppressed(stopped_dir, strat.id, &coin, dir)
            {
                continue;
            }
            let free_equity = (equity - locked_margin).max(0.0);
            if !(free_equity.is_finite() && free_equity > 10.0) {
                break;
            }
            let (margin_usd, notional_usd) = if strat.sizing == "fixed_usd" {
                let max_ntl = free_equity * lev;
                if !(max_ntl.is_finite() && max_ntl >= 10.0) {
                    continue;
                }
                let ntl = size_val.clamp(10.0, max_ntl);
                (ntl / lev, ntl)
            } else {
                let pct = size_val.clamp(1.0, 100.0) / 100.0;
                let margin = free_equity * pct;
                (margin, margin * lev)
            };
            if !(notional_usd.is_finite() && notional_usd >= 10.0 && mark_px.is_finite() && mark_px > 0.0) {
                continue;
            }
            // Prefer live Hyperliquid mark price (`mark_px` from consensus) to stay consistent with HL position marks.
            let raw_px = mark_px;
            let exec_entry = if dir > 0 { raw_px * (1.0 + slip) } else { raw_px * (1.0 - slip) };
            let qty = notional_usd / exec_entry;
            let entry_fee = notional_usd * fee_rate;
            let entry_slip = (exec_entry - raw_px).abs() * qty;
            let side = if dir > 0 { "long" } else { "short" };
            match client
                .query_opt(
                    "INSERT INTO whale_shadow_trade
                     (strategy_id, coin, side, status, opened_at, entry_px, notional_usd, margin_usd, fees_usd, slippage_usd, source_wallets)
                     SELECT $1, $2, $3, 'open', $4, $5, $6, $7, $8, $9, $10
                     WHERE EXISTS (SELECT 1 FROM whale_shadow_strategy WHERE id = $1 AND active = TRUE)
                     RETURNING id",
                    &[
                        &strat.id,
                        &coin,
                        &side,
                        &now,
                        &exec_entry,
                        &notional_usd,
                        &margin_usd,
                        &entry_fee,
                        &entry_slip,
                        &agreeing,
                    ],
                )
                .await
            {
                Ok(Some(inserted_row)) => {
                    let trade_id: i64 = inserted_row.get(0);
                    locked_margin += margin_usd;
                    open_count += 1;
                    changed = true;
                    if strat.live_enabled {
                        // Re-verify live_enabled + live_mode + daily loss cap immediately before submitting to close TOCTOU vs /demote.
                        let live_check = client
                            .query_opt(
                                "SELECT live_enabled, live_mode, live_max_notional_usd, live_daily_loss_cap_usd, promoted_at
                                 FROM whale_shadow_strategy
                                 WHERE id = $1 AND active = TRUE",
                                &[&strat.id],
                            )
                            .await
                            .ok()
                            .flatten();
                        let still_live = live_check.as_ref().is_some_and(|r| {
                            r.get::<_, bool>(0) && r.get::<_, Option<String>>(1).as_deref() == Some(cur_live_mode)
                        });
                        if !still_live || !state.live_exec.is_armed() || state.live_exec.is_killed() {
                            strat.live_enabled = false;
                            if still_live {
                                let _ = client
                                    .execute(
                                        "UPDATE whale_shadow_strategy SET live_enabled = FALSE, live_mode = NULL, updated_at = $2 WHERE id = $1",
                                        &[&strat.id, &now],
                                    )
                                    .await;
                            }
                        } else if let Some(r) = live_check
                            && let Some(sl_pct) = strat
                                .stop_loss_pct
                                .filter(|v| v.is_finite() && (PROMO_MIN_SL_PCT..=PROMO_MAX_SL_PCT).contains(v))
                        {
                            let fresh_max_ntl: f64 = r.get(2);
                            let fresh_daily_cap: f64 = r.get(3);
                            let fresh_promoted_at: Option<i64> = r.get(4);
                            let day_start = now - now.rem_euclid(DAY_MS);
                            let pnl_since = fresh_promoted_at.map_or(day_start, |p| p.max(day_start));
                            let strat_day_live_pnl: f64 = client
                                .query_one(
                                    "SELECT COALESCE(SUM(
                                         CASE WHEN notional_usd > 0 AND live_notional_usd > 0
                                              THEN net_pnl_usd * GREATEST(0.0, live_notional_usd / notional_usd)
                                              ELSE 0.0 END
                                     ), 0.0)::double precision
                                     FROM whale_shadow_trade
                                     WHERE strategy_id = $1 AND status <> 'open' AND live_submitted = TRUE AND closed_at >= $2",
                                    &[&strat.id, &pnl_since],
                                )
                                .await
                                .map(|row| row.get(0))
                                .unwrap_or(0.0);
                            if strat_day_live_pnl <= -fresh_daily_cap {
                                strat.live_enabled = false;
                                let _ = client
                                    .execute(
                                        "UPDATE whale_shadow_strategy SET live_enabled = FALSE, live_mode = NULL, updated_at = $2 WHERE id = $1",
                                        &[&strat.id, &now],
                                    )
                                    .await;
                            } else {
                                let regime_snap = match state.market_regime.cached_regime(&coin) {
                                    Some(r) => r,
                                    None => state.market_regime.assess_coin(&state, &coin).await,
                                };
                                let req_consensus_with_regime =
                                    (strat.min_consensus.max(1) as usize).saturating_add(regime_snap.playbook.extra_consensus);
                                let effective_sl_pct = sl_pct.min(regime_snap.playbook.max_stop_pct);
                                let stop_price = if dir > 0 {
                                    exec_entry * (1.0 - effective_sl_pct / 100.0)
                                } else {
                                    exec_entry * (1.0 + effective_sl_pct / 100.0)
                                };
                                let regime_size_mult = if agreeing.len() < req_consensus_with_regime {
                                    0.0
                                } else {
                                    regime_snap.playbook.size_mult.clamp(0.0, 1.0)
                                };
                                let quote_ts_ms = hl.latest_mark_ts(&coin);
                                let req = SignalOrderRequest {
                                    source: LIVE_SHADOW_SOURCE.to_string(),
                                    coin: coin.clone(),
                                    side: side.to_string(),
                                    entry_price: exec_entry,
                                    stop_price,
                                    risk_mult: regime_size_mult,
                                    paper_trade_id: Some(trade_id),
                                    max_notional_override_usd: Some(fresh_max_ntl),
                                    quote_ts_ms,
                                    idempotency_key: Some(format!("shadow:{}:{trade_id}", strat.id)),
                                    regime: Some(regime_snap.regime.as_str().to_string()),
                                };
                                let rec = state.live_exec.submit_signal(&req).await;
                                tracing::info!(
                                    strategy_id = strat.id,
                                    trade_id,
                                    coin = %coin,
                                    side = %side,
                                    kind = ?rec.kind,
                                    notional_usd = rec.notional_usd,
                                    detail = %rec.detail,
                                    "promoted shadow strategy live_exec dispatch"
                                );
                                if matches!(rec.kind, ExecOutcomeKind::Submitted | ExecOutcomeKind::DryRunSimulated) {
                                    if let Err(e) = client
                                        .execute(
                                            "UPDATE whale_shadow_trade
                                             SET live_submitted = TRUE, live_notional_usd = $2, live_qty = $3, live_stop_order_id = $4
                                             WHERE id = $1",
                                            &[&trade_id, &rec.notional_usd, &rec.quantity, &rec.stop_client_order_id],
                                        )
                                        .await
                                    {
                                        tracing::error!(
                                            strategy_id = strat.id,
                                            trade_id,
                                            coin = %coin,
                                            error = %e,
                                            "CRITICAL: failed to persist live_submitted attribution on whale_shadow_trade"
                                        );
                                    }
                                } else if rec.kind == ExecOutcomeKind::Killed {
                                    strat.live_enabled = false;
                                    let _ = client
                                        .execute(
                                            "UPDATE whale_shadow_strategy SET live_enabled = FALSE, live_mode = NULL, updated_at = $2 WHERE id = $1",
                                            &[&strat.id, &now],
                                        )
                                        .await;
                                }
                            }
                        }
                    }
                    if strat.notify_telegram
                        && let Some(notify) = state.notify.as_ref()
                    {
                        let s_name = strat.name.clone();
                        let s_mode = strat.mode.clone();
                        let c_name = coin.clone();
                        let s_side = side.to_string();
                        let sl_opt = strat.stop_loss_pct;
                        let tp_opt = strat.take_profit_pct;
                        let agree_n = agreeing.len();
                        notify
                            .send_to_owner(&strat.owner, move |offset| {
                                format_shadow_open_alert(
                                    &s_name,
                                    &s_mode,
                                    &c_name,
                                    &s_side,
                                    exec_entry,
                                    notional_usd,
                                    sl_opt,
                                    tp_opt,
                                    agree_n,
                                    now,
                                    offset,
                                )
                            })
                            .await;
                    }
                }
                Ok(None) => {
                    // Strategy was paused or deleted mid-tick; stop opening for this strategy.
                    break;
                }
                Err(e) => {
                    tracing::debug!(error = %e, strategy_id = strat.id, coin = %coin, "shadow trade open failed");
                    break;
                }
            }
        }
        if changed
            && let Err(e) = client
                .execute(
                    "UPDATE whale_shadow_strategy SET updated_at = $2 WHERE id = $1",
                    &[&strat.id, &now],
                )
                .await
        {
            tracing::debug!(error = %e, strategy_id = strat.id, "shadow strategy updated_at bump failed");
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- Summary & HTTP Handlers

fn build_strategy_summary(
    strat: &ShadowStrategyRow,
    open_trades: &[ShadowTradeRow],
    closed: ClosedTradeStats,
    state: &AppState,
    now: i64,
) -> Value {
    let open_n = open_trades.len();
    let mut unrealized_pnl = 0.0f64;
    for t in open_trades {
        let mark = state
            .hl_whales
            .as_ref()
            .and_then(|h| h.latest_mark_px(&t.coin, MARK_MAX_AGE_MS))
            .or_else(|| state.whales.as_ref().and_then(|w| w.latest_price(&t.coin, now)))
            .unwrap_or(t.entry_px);
        unrealized_pnl += unrealized_pnl_of(t, mark);
    }
    let mtm_equity = (strat.equity + unrealized_pnl).max(0.0);
    let return_pct = if strat.initial_capital > 0.0 {
        ((mtm_equity - strat.initial_capital) / strat.initial_capital) * 100.0
    } else {
        0.0
    };
    let win_rate = if closed.closed_n > 0 {
        (closed.wins as f64) / (closed.closed_n as f64)
    } else {
        0.0
    };
    json!({
        "id": strat.id,
        "name": strat.name,
        "wallets": strat.wallets,
        "mode": strat.mode,
        "sizing": strat.sizing,
        "sizeValue": strat.size_value,
        "leverage": strat.leverage,
        "slippageBps": strat.slippage_bps,
        "feeBps": strat.fee_bps,
        "stopLossPct": strat.stop_loss_pct,
        "takeProfitPct": strat.take_profit_pct,
        "coins": strat.coins,
        "minConsensus": strat.min_consensus,
        "initialCapital": strat.initial_capital,
        "equity": strat.equity,
        "mtmEquity": mtm_equity,
        "realizedPnlUsd": closed.realized_pnl,
        "unrealizedPnlUsd": unrealized_pnl,
        "returnPct": return_pct,
        "totalR": closed.total_r,
        "openTrades": open_n,
        "closedTrades": closed.closed_n,
        "winRate": win_rate,
        "maxDrawdownPct": closed.max_drawdown_pct,
        "active": strat.active,
        "notifyTelegram": strat.notify_telegram,
        "cohort": strat.cohort,
        "cohortCoin": strat.cohort_coin,
        "rebalanceHours": strat.rebalance_hours,
        "lastRebalancedAt": strat.last_rebalanced_at,
        "liveEnabled": strat.live_enabled,
        "liveMode": strat.live_mode,
        "liveMaxNotionalUsd": strat.live_max_notional_usd,
        "liveDailyLossCapUsd": strat.live_daily_loss_cap_usd,
        "promotedAt": strat.promoted_at,
        "createdAt": strat.created_at,
        "updatedAt": strat.updated_at,
    })
}

/// Read-only aggregate scorecard for MCP `get_wallet_shadow_strategies`.
/// Scoped to `owner_filter` for non-admin callers to prevent cross-tenant leakage.
pub async fn mcp_shadow_summary(state: &AppState, owner_filter: Option<&str>) -> Value {
    let now = now_ms();
    let strategies = load_strategies_sql(&state.pool, owner_filter, false)
        .await
        .unwrap_or_default();
    let ids: Vec<i64> = strategies.iter().take(25).map(|s| s.id).collect();
    let open_trades = load_trades_for_strategies(&state.pool, &ids, true)
        .await
        .unwrap_or_default();
    let closed_stats = load_closed_stats_sql(&state.pool, &ids).await.unwrap_or_default();
    let mut open_by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in open_trades {
        open_by_strat.entry(t.strategy_id).or_default().push(t);
    }
    let items: Vec<Value> = strategies
        .iter()
        .take(25)
        .map(|s| {
            let opens = open_by_strat.get(&s.id).map(Vec::as_slice).unwrap_or(&[]);
            let closed = closed_stats.get(&s.id).copied().unwrap_or_default();
            build_strategy_summary(s, opens, closed, state, now)
        })
        .collect();
    json!({
        "now": now,
        "count": items.len(),
        "strategies": items,
    })
}

/// `GET /api/whales/shadow-strategies`
pub async fn list_shadow_strategies(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let now = now_ms();
    let strategies = load_strategies_sql(&state.pool, Some(&own), false).await?;
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let open_trades = load_trades_for_strategies(&state.pool, &ids, true).await?;
    let closed_stats = load_closed_stats_sql(&state.pool, &ids).await?;
    let mut open_by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in open_trades {
        open_by_strat.entry(t.strategy_id).or_default().push(t);
    }
    let items: Vec<Value> = strategies
        .iter()
        .map(|s| {
            let opens = open_by_strat.get(&s.id).map(Vec::as_slice).unwrap_or(&[]);
            let closed = closed_stats.get(&s.id).copied().unwrap_or_default();
            build_strategy_summary(s, opens, closed, &state, now)
        })
        .collect();
    Ok(Json(json!({
        "maxStrategies": MAX_SHADOW_STRATEGIES_PER_OWNER,
        "strategies": items,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateShadowRequest {
    pub name: Option<String>,
    #[serde(default)]
    pub wallets: Vec<String>,
    pub mode: Option<String>,
    pub sizing: Option<String>,
    pub size_value: Option<f64>,
    pub leverage: Option<f64>,
    pub slippage_bps: Option<f64>,
    pub fee_bps: Option<f64>,
    pub stop_loss_pct: Option<f64>,
    pub take_profit_pct: Option<f64>,
    #[serde(default)]
    pub coins: Vec<String>,
    pub min_consensus: Option<i32>,
    pub initial_capital: Option<f64>,
    pub notify_telegram: Option<bool>,
    pub cohort: Option<String>,
    pub cohort_coin: Option<String>,
    pub rebalance_hours: Option<i32>,
}

/// `POST /api/whales/shadow-strategies`
pub async fn create_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateShadowRequest>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let client_key = crate::limits::client(&headers).unwrap_or_else(|| own.clone());
    if !state.limits.take(crate::limits::LONG_SHORT, &client_key) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many shadow strategy requests; wait a moment".into(),
        ));
    }
    let cohort: Option<String> = match req.cohort.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => {
            let Some(cid) = canonical_cohort_id(raw) else {
                return Err(ApiError::bad_request(format!(
                    "unknown cohort '{raw}' (expected top_score_5, top_pnl_5, top_roi_5, top_coin_5, or inverse_crowded_5)"
                )));
            };
            Some(cid.to_string())
        }
        None => None,
    };
    let cohort_coin: Option<String> = req
        .cohort_coin
        .as_deref()
        .map(canonical_coin)
        .filter(|c| !c.is_empty());
    let rebalance_hours: i32 = req.rebalance_hours.unwrap_or(24).clamp(1, 168);

    let mut raw_wallets = req.wallets.clone();
    let mut default_cohort_name: Option<String> = None;
    if let Some(cid) = cohort.as_deref() && raw_wallets.is_empty() {
        let Some(hl) = state.hl_whales.as_ref() else {
            return Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, "Hyperliquid whale service unavailable".into()));
        };
        let Some(def) = hl.resolve_cohort(cid, cohort_coin.as_deref()) else {
            return Err(ApiError::bad_request("cohort could not be resolved"));
        };
        default_cohort_name = Some(def.name);
        raw_wallets = def
            .wallets
            .into_iter()
            .take(MAX_SHADOW_WALLETS)
            .map(|w| w.wallet)
            .collect();
        if raw_wallets.is_empty() {
            return Err(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "Smart Money leaderboard is still warming up; try again in a moment".into(),
            ));
        }
    }
    if raw_wallets.is_empty() || raw_wallets.len() > MAX_SHADOW_WALLETS {
        return Err(ApiError::bad_request(format!(
            "provide between 1 and {MAX_SHADOW_WALLETS} 0x wallet addresses (or a dynamic cohort preset)"
        )));
    }
    let mut wallets: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for raw in &raw_wallets {
        let Some(addr) = normalize_wallet(raw) else {
            return Err(ApiError::bad_request(format!("invalid 0x wallet: {raw}")));
        };
        if seen.insert(addr.clone()) {
            wallets.push(addr);
        }
    }
    let name = req
        .name
        .as_deref()
        .and_then(sanitize_watch_label)
        .or(default_cohort_name)
        .unwrap_or_else(|| format!("Wallet Basket ({})", wallets.len()));
    let mode = match req.mode.as_deref().map(str::trim) {
        None | Some("") | Some("mirror") | Some("MIRROR") => "mirror".to_string(),
        Some("inverse") | Some("INVERSE") => "inverse".to_string(),
        Some(other) => return Err(ApiError::bad_request(format!("mode must be mirror or inverse, got {other}"))),
    };
    let sizing = match req.sizing.as_deref().map(str::trim) {
        None | Some("") | Some("fixed_pct") => "fixed_pct".to_string(),
        Some("fixed_usd") => "fixed_usd".to_string(),
        Some(other) => return Err(ApiError::bad_request(format!("sizing must be fixed_pct or fixed_usd, got {other}"))),
    };
    let initial_capital = match req.initial_capital {
        None => 10_000.0,
        Some(v) if v.is_finite() && (100.0..=1e8).contains(&v) => v,
        Some(_) => return Err(ApiError::bad_request("initialCapital must be between 100 and 1e8")),
    };
    let size_value = match (sizing.as_str(), req.size_value) {
        ("fixed_pct", None) => 20.0,
        ("fixed_pct", Some(v)) if v.is_finite() && (1.0..=100.0).contains(&v) => v,
        ("fixed_pct", Some(_)) => return Err(ApiError::bad_request("sizeValue for fixed_pct must be between 1 and 100")),
        ("fixed_usd", None) => 1_000.0,
        ("fixed_usd", Some(v)) if v.is_finite() && (10.0..=1e7).contains(&v) => v,
        ("fixed_usd", Some(_)) => return Err(ApiError::bad_request("sizeValue for fixed_usd must be between 10 and 1e7")),
        _ => unreachable!(),
    };
    let leverage = match req.leverage {
        None => 2.0,
        Some(v) if v.is_finite() && (1.0..=20.0).contains(&v) => v,
        Some(_) => return Err(ApiError::bad_request("leverage must be between 1 and 20")),
    };
    let slippage_bps = match req.slippage_bps {
        None => 5.0,
        Some(v) if v.is_finite() && (0.0..=200.0).contains(&v) => v,
        Some(_) => return Err(ApiError::bad_request("slippageBps must be between 0 and 200")),
    };
    let fee_bps = match req.fee_bps {
        None => 4.5,
        Some(v) if v.is_finite() && (0.0..=100.0).contains(&v) => v,
        Some(_) => return Err(ApiError::bad_request("feeBps must be between 0 and 100")),
    };
    let sl_pct = match req.stop_loss_pct {
        None => None,
        Some(v) if v.is_finite() && v > 0.0 && v < 95.0 => Some(v),
        Some(_) => return Err(ApiError::bad_request("stopLossPct must be > 0 and < 95")),
    };
    let tp_pct = match req.take_profit_pct {
        None => None,
        Some(v) if v.is_finite() && v > 0.0 && v < 10_000.0 => Some(v),
        Some(_) => return Err(ApiError::bad_request("takeProfitPct must be > 0 and < 10000")),
    };
    let coins: Vec<String> = req
        .coins
        .iter()
        .map(|c| canonical_coin(c))
        .filter(|c| !c.is_empty())
        .take(20)
        .collect();
    let min_consensus = req.min_consensus.unwrap_or(1).clamp(1, wallets.len() as i32);
    let notify_telegram = req.notify_telegram.unwrap_or(true);
    let now = now_ms();

    let mut client = state.pool.get().await?;
    let tx = client.transaction().await?;
    // Serialize global active-strategy & wallet-pin pool checks across all owners.
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SHADOW_GLOBAL_LOCK_KEY])
        .await?;
    let count_row = tx
        .query_one(
            "SELECT COUNT(*) FROM whale_shadow_strategy WHERE owner = $1",
            &[&own],
        )
        .await?;
    let existing: i64 = count_row.get(0);
    if existing == 0 && !crate::limits::new_owner(&state, &headers) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many new shadow strategy owners; wait a moment".into(),
        ));
    }
    if existing >= MAX_SHADOW_STRATEGIES_PER_OWNER {
        return Err(ApiError::bad_request(format!(
            "at most {MAX_SHADOW_STRATEGIES_PER_OWNER} live shadow strategies per owner"
        )));
    }
    let active_strats: i64 = tx
        .query_one("SELECT COUNT(*) FROM whale_shadow_strategy WHERE active = TRUE", &[])
        .await?
        .get(0);
    if active_strats >= MAX_GLOBAL_ACTIVE_STRATEGIES {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            format!("live shadow strategy capacity reached ({MAX_GLOBAL_ACTIVE_STRATEGIES} max active)"),
        ));
    }
    // Check global active Hyperliquid shadow pin pool capacity so strategies don't silently starve.
    let active_wallets_row = tx
        .query_one(
            "SELECT COUNT(DISTINCT w) FROM (
                 SELECT unnest(wallets) AS w FROM whale_shadow_strategy WHERE active = TRUE
                 UNION
                 SELECT unnest($1::text[]) AS w
             ) t",
            &[&wallets],
        )
        .await?;
    let projected_global_wallets: i64 = active_wallets_row.get(0);
    if projected_global_wallets as usize > MAX_GLOBAL_SHADOW_WALLETS {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            format!("live shadow wallet polling pool is full ({MAX_GLOBAL_SHADOW_WALLETS} max active unique wallets)"),
        ));
    }
    let last_rebalanced_at = if cohort.is_some() { now } else { 0 };
    let row = tx
        .query_one(
            "INSERT INTO whale_shadow_strategy
             (owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
              stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, notify_telegram,
              cohort, cohort_coin, rebalance_hours, last_rebalanced_at, created_at, updated_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$14,TRUE,$15,$16,$17,$18,$19,$20,$20)
             RETURNING id",
            &[
                &own,
                &name,
                &wallets,
                &mode,
                &sizing,
                &size_value,
                &leverage,
                &slippage_bps,
                &fee_bps,
                &sl_pct,
                &tp_pct,
                &coins,
                &min_consensus,
                &initial_capital,
                &notify_telegram,
                &cohort,
                &cohort_coin,
                &rebalance_hours,
                &last_rebalanced_at,
                &now,
            ],
        )
        .await?;
    let id: i64 = row.get(0);
    tx.commit().await?;
    sync_shadow_pins(&state).await;

    let created = ShadowStrategyRow {
        id,
        owner: own,
        name,
        wallets,
        mode,
        sizing,
        size_value,
        leverage,
        slippage_bps,
        fee_bps,
        stop_loss_pct: sl_pct,
        take_profit_pct: tp_pct,
        coins,
        min_consensus,
        initial_capital,
        equity: initial_capital,
        active: true,
        notify_telegram,
        cohort,
        cohort_coin,
        rebalance_hours,
        last_rebalanced_at,
        live_enabled: false,
        live_mode: None,
        live_max_notional_usd: 100.0,
        live_daily_loss_cap_usd: 50.0,
        promoted_at: None,
        created_at: now,
        updated_at: now,
    };
    Ok(Json(build_strategy_summary(&created, &[], ClosedTradeStats::default(), &state, now)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchShadowRequest {
    pub active: Option<bool>,
    pub name: Option<String>,
    pub notify_telegram: Option<bool>,
}

/// `PATCH /api/whales/shadow-strategies/{id}`
pub async fn patch_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Json(req): Json<PatchShadowRequest>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let now = now_ms();
    let name_opt = req.name.as_deref().and_then(sanitize_watch_label);
    let mut client = state.pool.get().await?;
    let tx = client.transaction().await?;
    if req.active == Some(true) {
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SHADOW_GLOBAL_LOCK_KEY])
            .await?;
        if let Some(target_row) = tx
            .query_opt(
                "SELECT active, wallets FROM whale_shadow_strategy WHERE id = $1 AND owner = $2",
                &[&id, &own],
            )
            .await?
        {
            let was_active: bool = target_row.get(0);
            if !was_active {
                let target_wallets: Vec<String> = target_row.get(1);
                let active_strats: i64 = tx
                    .query_one("SELECT COUNT(*) FROM whale_shadow_strategy WHERE active = TRUE", &[])
                    .await?
                    .get(0);
                if active_strats >= MAX_GLOBAL_ACTIVE_STRATEGIES {
                    return Err(ApiError(
                        StatusCode::TOO_MANY_REQUESTS,
                        format!("live shadow strategy capacity reached ({MAX_GLOBAL_ACTIVE_STRATEGIES} max active)"),
                    ));
                }
                let projected: i64 = tx
                    .query_one(
                        "SELECT COUNT(DISTINCT w) FROM (
                             SELECT unnest(wallets) AS w FROM whale_shadow_strategy WHERE active = TRUE
                             UNION
                             SELECT unnest($1::text[]) AS w
                         ) t",
                        &[&target_wallets],
                    )
                    .await?
                    .get(0);
                if projected as usize > MAX_GLOBAL_SHADOW_WALLETS {
                    return Err(ApiError(
                        StatusCode::TOO_MANY_REQUESTS,
                        format!("live shadow wallet polling pool is full ({MAX_GLOBAL_SHADOW_WALLETS} max active unique wallets)"),
                    ));
                }
            }
        }
    }
    // Pausing a shadow strategy automatically demotes live execution to prevent surprise orders on resume.
    let updated = tx
        .execute(
            "UPDATE whale_shadow_strategy
             SET active = COALESCE($3, active),
                 live_enabled = CASE WHEN $3 = FALSE THEN FALSE ELSE live_enabled END,
                 live_mode = CASE WHEN $3 = FALSE THEN NULL ELSE live_mode END,
                 name = COALESCE($4, name),
                 notify_telegram = COALESCE($5, notify_telegram),
                 updated_at = $6
             WHERE id = $1 AND owner = $2",
            &[&id, &own, &req.active, &name_opt, &req.notify_telegram, &now],
        )
        .await?;
    if updated == 0 {
        return Err(ApiError::not_found("shadow strategy not found"));
    }
    tx.commit().await?;
    if req.active.is_some() {
        sync_shadow_pins(&state).await;
    }
    Ok(Json(json!({ "id": id, "updated": true })))
}

async fn sync_shadow_pins(state: &AppState) {
    let Some(hl) = state.hl_whales.as_ref() else { return };
    let _guard = pin_sync_lock().lock().await;
    if let Ok(strategies) = load_strategies_sql(&state.pool, None, true).await {
        let all_wallets = collect_prioritized_shadow_wallets(&state.pool, &strategies).await;
        hl.set_shadow_wallets(all_wallets);
    }
}

/// `DELETE /api/whales/shadow-strategies/{id}`
pub async fn delete_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let client = state.pool.get().await?;
    let deleted = client
        .execute(
            "DELETE FROM whale_shadow_strategy WHERE id = $1 AND owner = $2",
            &[&id, &own],
        )
        .await?;
    if deleted == 0 {
        return Err(ApiError::not_found("shadow strategy not found"));
    }
    sync_shadow_pins(&state).await;
    Ok(Json(json!({ "id": id, "removed": true })))
}

/// `GET /api/whales/shadow-strategies/{id}/trades`
pub async fn list_shadow_trades(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let client = state.pool.get().await?;
    let exists = client
        .query_opt(
            "SELECT id FROM whale_shadow_strategy WHERE id = $1 AND owner = $2",
            &[&id, &own],
        )
        .await?;
    if exists.is_none() {
        return Err(ApiError::not_found("shadow strategy not found"));
    }
    let trades = load_trades_for_strategies(&state.pool, &[id], false).await?;
    Ok(Json(json!({ "strategyId": id, "trades": trades })))
}

async fn load_single_owned_strategy(
    pool: &deadpool_postgres::Pool,
    id: i64,
    own: &str,
) -> ApiResult<ShadowStrategyRow> {
    let all = load_strategies_sql(pool, Some(own), false).await?;
    all.into_iter()
        .find(|s| s.id == id)
        .ok_or_else(|| ApiError::not_found("shadow strategy not found"))
}

/// `GET /api/whales/shadow-strategies/{id}/promotion` — graduation-gate readiness scorecard.
/// Redacts global `live_exec` server config details for unauthenticated proxied callers.
pub async fn get_shadow_promotion(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let strat = load_single_owned_strategy(&state.pool, id, &own).await?;
    let closed_map = load_closed_stats_sql(&state.pool, &[id]).await?;
    let closed = closed_map.get(&id).copied().unwrap_or_default();
    let is_operator = decisions::require_operator_auth(&state, &headers, "read live execution status")
        .await
        .is_ok();
    let live_snap = if is_operator {
        LiveExecSnapshot::from_executor(&state.live_exec)
    } else {
        LiveExecSnapshot {
            mode: ExecMode::Off,
            venue: "redacted",
            armed: false,
            killed: false,
            allows_wallet_shadow: false,
            max_order_usd: 0.0,
            arm_block_reason: Some("operator authorization required to inspect server live_exec"),
        }
    };
    let readiness = evaluate_promotion_readiness(&strat, closed, &live_snap);
    Ok(Json(serde_json::to_value(readiness).unwrap_or_else(|_| json!({}))))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromoteShadowRequest {
    pub live_max_notional_usd: Option<f64>,
    pub live_daily_loss_cap_usd: Option<f64>,
    pub confirm: Option<String>,
    /// Allowed ONLY when `TRADOOR_LIVE_EXEC=dry_run` to test the dry-run bridge prior to 10 closed trades.
    #[serde(default)]
    pub allow_dry_run_preview: bool,
}

/// `POST /api/whales/shadow-strategies/{id}/promote` — strict admin-gated opt-in promotion to micro-capital `live_exec`.
pub async fn promote_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Json(req): Json<PromoteShadowRequest>,
) -> ApiResult<Json<Value>> {
    decisions::require_strict_admin_auth(&state, &headers, "promote shadow strategy to live execution")?;
    let own = owner(&headers)?;
    let mut strat = load_single_owned_strategy(&state.pool, id, &own).await?;
    if !strat.active {
        return Err(ApiError::bad_request("resume shadow strategy before promoting to live execution"));
    }
    let closed_map = load_closed_stats_sql(&state.pool, &[id]).await?;
    let closed = closed_map.get(&id).copied().unwrap_or_default();
    let live_snap = LiveExecSnapshot::from_executor(&state.live_exec);
    let readiness = evaluate_promotion_readiness(&strat, closed, &live_snap);

    if live_snap.killed {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "cannot promote while global live_exec kill-switch is engaged".into(),
        ));
    }
    if !live_snap.armed || !live_snap.allows_wallet_shadow {
        return Err(ApiError::bad_request(format!(
            "server live_exec is not armed for '{LIVE_SHADOW_SOURCE}' (mode={})",
            live_snap.mode.as_str()
        )));
    }
    let sl_ok = strat
        .stop_loss_pct
        .is_some_and(|sl| sl.is_finite() && (PROMO_MIN_SL_PCT..=PROMO_MAX_SL_PCT).contains(&sl));
    if !sl_ok {
        return Err(ApiError::bad_request(
            "mandatory stopLossPct between 0.2% and 5.0% is required for exchange STOP_MARKET protection",
        ));
    }
    let dry_run_bypass = live_snap.mode == ExecMode::DryRun && req.allow_dry_run_preview;
    if !readiness.strategy_gates_passed && !dry_run_bypass {
        let failing: Vec<String> = readiness
            .gates
            .iter()
            .filter(|g| !g.passed)
            .map(|g| format!("{}: {}", g.label, g.detail))
            .collect();
        return Err(ApiError::bad_request(format!(
            "graduation gates not met: {}",
            failing.join("; ")
        )));
    }
    if live_snap.mode == ExecMode::Live
        && req.confirm.as_deref().map(str::trim) != Some(LIVE_CONFIRM_PHRASE)
    {
        return Err(ApiError::bad_request(format!(
            "live mode requires confirm=\"{LIVE_CONFIRM_PHRASE}\""
        )));
    }

    let max_notional = req
        .live_max_notional_usd
        .filter(|v| v.is_finite())
        .unwrap_or(strat.live_max_notional_usd)
        .clamp(10.0, 500.0)
        .min(live_snap.max_order_usd.max(10.0));
    let daily_loss_cap = req
        .live_daily_loss_cap_usd
        .filter(|v| v.is_finite())
        .unwrap_or(strat.live_daily_loss_cap_usd)
        .clamp(10.0, 250.0);
    let now = now_ms();

    let approved_mode = live_snap.mode.as_str();
    let client = state.pool.get().await?;
    let updated = client
        .execute(
            "UPDATE whale_shadow_strategy
             SET live_enabled = TRUE, live_mode = $3, live_max_notional_usd = $4, live_daily_loss_cap_usd = $5,
                 promoted_at = $6, updated_at = $6
             WHERE id = $1 AND owner = $2 AND active = TRUE",
            &[&id, &own, &approved_mode, &max_notional, &daily_loss_cap, &now],
        )
        .await?;
    if updated == 0 {
        return Err(ApiError::not_found("active shadow strategy not found"));
    }
    strat.live_enabled = true;
    strat.live_mode = Some(approved_mode.to_string());
    strat.live_max_notional_usd = max_notional;
    strat.live_daily_loss_cap_usd = daily_loss_cap;
    strat.promoted_at = Some(now);
    tracing::warn!(
        strategy_id = id,
        mode = live_snap.mode.as_str(),
        max_notional,
        daily_loss_cap,
        "shadow strategy PROMOTED to opt-in live_exec"
    );
    let next_readiness = evaluate_promotion_readiness(&strat, closed, &live_snap);
    Ok(Json(serde_json::to_value(next_readiness).unwrap_or_else(|_| json!({}))))
}

/// `POST /api/whales/shadow-strategies/{id}/demote` — immediately disable live execution for a shadow strategy.
/// Permits either the strategy owner OR a strict admin so emergency demotion is always frictionless.
pub async fn demote_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    let is_admin = decisions::require_strict_admin_auth(&state, &headers, "demote shadow strategy").is_ok();
    let now = now_ms();
    let client = state.pool.get().await?;
    let updated = if is_admin {
        client
            .execute(
                "UPDATE whale_shadow_strategy SET live_enabled = FALSE, live_mode = NULL, updated_at = $2 WHERE id = $1",
                &[&id, &now],
            )
            .await?
    } else {
        let own = owner(&headers)?;
        client
            .execute(
                "UPDATE whale_shadow_strategy SET live_enabled = FALSE, live_mode = NULL, updated_at = $3 WHERE id = $1 AND owner = $2",
                &[&id, &own, &now],
            )
            .await?
    };
    if updated == 0 {
        return Err(ApiError::not_found("shadow strategy not found"));
    }
    tracing::info!(strategy_id = id, is_admin, "shadow strategy demoted from live_exec");
    Ok(Json(json!({ "id": id, "liveEnabled": false, "demoted": true })))
}

/// Telegram `/shadow [id]` — inspect the caller's Live Forward Shadow strategies and graduation gates.
pub async fn handle_telegram_shadow(state: &AppState, owner_id: &str, args: &str) -> String {
    let now = now_ms();
    let strategies = match load_strategies_sql(&state.pool, Some(owner_id), false).await {
        Ok(s) => s,
        Err(_) => return "Could not load shadow strategies from Postgres right now.".to_string(),
    };
    if strategies.is_empty() {
        return "No Live Forward Shadow strategies yet.\nSave one from Strategy Tester → Save Live Shadow.".to_string();
    }
    let live_snap = LiveExecSnapshot::from_executor(&state.live_exec);
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let open_trades = load_trades_for_strategies(&state.pool, &ids, true)
        .await
        .unwrap_or_default();
    let closed_stats = load_closed_stats_sql(&state.pool, &ids)
        .await
        .unwrap_or_default();
    let mut open_by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in open_trades {
        open_by_strat.entry(t.strategy_id).or_default().push(t);
    }

    // Detail mode when `/shadow <id>` is requested
    if let Some(target_id) = args.split_whitespace().next().and_then(|s| s.parse::<i64>().ok()) {
        let Some(strat) = strategies.iter().find(|s| s.id == target_id) else {
            return format!("Shadow strategy #{target_id} not found for this account.");
        };
        let opens = open_by_strat.get(&strat.id).map(Vec::as_slice).unwrap_or(&[]);
        let closed = closed_stats.get(&strat.id).copied().unwrap_or_default();
        let summary = build_strategy_summary(strat, opens, closed, state, now);
        let readiness = evaluate_promotion_readiness(strat, closed, &live_snap);
        let mut lines = vec![format!(
            "🪞 Shadow #{} · {} [{}]{}",
            strat.id,
            strat.name,
            if strat.active { "LIVE" } else { "PAUSED" },
            if strat.live_enabled {
                format!(
                    " ⚡ EXEC({})",
                    strat.live_mode.as_deref().unwrap_or("armed").to_ascii_uppercase()
                )
            } else {
                String::new()
            }
        )];
        lines.push(format!(
            "MTM: ${:.0} ({:+.2}%) · Real: {:+.0} · Unrl: {:+.0} · Total R: {:+.2}R",
            summary["mtmEquity"].as_f64().unwrap_or(strat.equity),
            summary["returnPct"].as_f64().unwrap_or(0.0),
            summary["realizedPnlUsd"].as_f64().unwrap_or(0.0),
            summary["unrealizedPnlUsd"].as_f64().unwrap_or(0.0),
            closed.total_r,
        ));
        lines.push(format!(
            "Trades: {} open, {} closed ({:.0}% WR) · Max DD: {:.1}% · Mode: {} {}x{}",
            opens.len(),
            closed.closed_n,
            if closed.closed_n > 0 {
                (closed.wins as f64 / closed.closed_n as f64) * 100.0
            } else {
                0.0
            },
            closed.max_drawdown_pct,
            strat.mode.to_ascii_uppercase(),
            strat.leverage,
            strat.cohort.as_deref().map(|c| format!(" · cohort {c}")).unwrap_or_default(),
        ));
        lines.push(format!(
            "Graduation ({}/{} · {}):",
            readiness.gates.iter().filter(|g| g.passed).count(),
            readiness.gates.len(),
            if readiness.eligible { "READY" } else { "NOT READY" }
        ));
        for g in &readiness.gates {
            lines.push(format!("  {} {} — {}", if g.passed { "✓" } else { "○" }, g.label, g.detail));
        }
        if strat.live_enabled {
            lines.push(format!(
                "Live caps: ${:.0}/order · -${:.0}/day · Send /demote {} to disable live execution.",
                strat.live_max_notional_usd, strat.live_daily_loss_cap_usd, strat.id
            ));
        }
        return lines.join("\n");
    }

    let mut lines = vec![format!(
        "🪞 Live Forward Shadow Strategies ({} · server live_exec: {} / {})",
        strategies.len(),
        live_snap.mode.as_str().to_ascii_uppercase(),
        live_snap.venue.to_ascii_uppercase()
    )];
    for strat in strategies.iter().take(12) {
        let opens = open_by_strat.get(&strat.id).map(Vec::as_slice).unwrap_or(&[]);
        let closed = closed_stats.get(&strat.id).copied().unwrap_or_default();
        let summary = build_strategy_summary(strat, opens, closed, state, now);
        let readiness = evaluate_promotion_readiness(strat, closed, &live_snap);
        let passed = readiness.gates.iter().filter(|g| g.passed).count();
        let exec_tag = if strat.live_enabled { " ⚡EXEC" } else { "" };
        lines.push(format!(
            "#{} {} [{}{}] · {:+.2}% · {:+.2}R · {}op/{}cl · gates {}/{}",
            strat.id,
            strat.name,
            if strat.active { "LIVE" } else { "PAUSED" },
            exec_tag,
            summary["returnPct"].as_f64().unwrap_or(0.0),
            closed.total_r,
            opens.len(),
            closed.closed_n,
            passed,
            readiness.gates.len(),
        ));
    }
    lines.push("Details: /shadow <id> · Emergency demote: /demote <id|all>".into());
    lines.join("\n")
}

/// Telegram `/demote <id|all>` — immediately disables `live_enabled` on the owner's shadow strategy(s).
pub async fn handle_telegram_demote(state: &AppState, owner_id: &str, args: &str) -> String {
    let tok = args.split_whitespace().next().unwrap_or("").trim();
    if tok.is_empty() {
        return "Usage: /demote <strategy_id> or /demote all".to_string();
    }
    let Ok(client) = state.work.get().await else {
        return "Could not reach Postgres to demote strategy — use /kill for immediate server-wide halt.".to_string();
    };
    let now = now_ms();
    if tok.eq_ignore_ascii_case("all") {
        return match client
            .execute(
                "UPDATE whale_shadow_strategy
                 SET live_enabled = FALSE, live_mode = NULL, updated_at = $2
                 WHERE owner = $1 AND live_enabled = TRUE",
                &[&owner_id, &now],
            )
            .await
        {
            Ok(0) => "No live-promoted shadow strategies were active for your account.".to_string(),
            Ok(n) => format!("🛑 Demoted {n} promoted shadow strateg{} back to paper-only mode.", if n == 1 { "y" } else { "ies" }),
            Err(_) => "Database error while demoting strategies — use /kill if urgent.".to_string(),
        };
    }
    let Ok(id) = tok.parse::<i64>() else {
        return format!("Invalid strategy id '{tok}'. Usage: /demote <id> or /demote all");
    };
    match client
        .execute(
            "UPDATE whale_shadow_strategy
             SET live_enabled = FALSE, live_mode = NULL, updated_at = $3
             WHERE id = $1 AND owner = $2",
            &[&id, &owner_id, &now],
        )
        .await
    {
        Ok(0) => format!("Shadow strategy #{id} not found for your account."),
        Ok(_) => format!("🛑 Shadow strategy #{id} demoted to paper-only mode (live_enabled = false)."),
        Err(_) => "Database error while demoting strategy — use /kill if urgent.".to_string(),
    }
}

/// Summary lines for `daily_report`: active shadow strategies (scoped to `owner_filter` for tenant isolation),
/// promoted count, and top R basket.
pub async fn daily_digest_summary(state: &AppState, owner_filter: Option<&str>) -> Vec<String> {
    let Ok(strategies) = load_strategies_sql(&state.pool, owner_filter, true).await else {
        return Vec::new();
    };
    if strategies.is_empty() {
        return vec!["🪞 Wallet Shadow: no active strategies yet.".into()];
    }
    let now = now_ms();
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let open_trades = load_trades_for_strategies(&state.pool, &ids, true)
        .await
        .unwrap_or_default();
    let closed_stats = load_closed_stats_sql(&state.pool, &ids)
        .await
        .unwrap_or_default();
    let mut open_by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in open_trades {
        open_by_strat.entry(t.strategy_id).or_default().push(t);
    }
    let promoted = strategies.iter().filter(|s| s.live_enabled).count();
    let mut tot_real = 0.0f64;
    let mut tot_unrl = 0.0f64;
    let mut tot_r = 0.0f64;
    let mut tot_closed = 0usize;
    let mut best: Option<(&str, f64, f64)> = None;
    for s in &strategies {
        let opens = open_by_strat.get(&s.id).map(Vec::as_slice).unwrap_or(&[]);
        let closed = closed_stats.get(&s.id).copied().unwrap_or_default();
        let sum = build_strategy_summary(s, opens, closed, state, now);
        let real = sum["realizedPnlUsd"].as_f64().unwrap_or(0.0);
        let unrl = sum["unrealizedPnlUsd"].as_f64().unwrap_or(0.0);
        let ret = sum["returnPct"].as_f64().unwrap_or(0.0);
        tot_real += real;
        tot_unrl += unrl;
        tot_r += closed.total_r;
        tot_closed += closed.closed_n as usize;
        if best.is_none_or(|(_, br, _)| closed.total_r > br) {
            best = Some((s.name.as_str(), closed.total_r, ret));
        }
    }
    let mut out = vec![format!(
        "🪞 Wallet Shadow: {} active ({} live-promoted) · {} closed · {:+.2}R · Real {:+.0} / Unrl {:+.0}",
        strategies.len(),
        promoted,
        tot_closed,
        tot_r,
        tot_real,
        tot_unrl,
    )];
    if let Some((bname, br, bret)) = best {
        out.push(format!("  Top basket: {bname} ({br:+.2}R · {bret:+.2}%)"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_open_trade(side: &str, entry_px: f64, notional_usd: f64, margin_usd: f64) -> ShadowTradeRow {
        ShadowTradeRow {
            id: 1,
            strategy_id: 1,
            coin: "BTC".into(),
            side: side.into(),
            status: "open".into(),
            opened_at: 1_000,
            closed_at: None,
            entry_px,
            exit_px: None,
            notional_usd,
            margin_usd,
            fees_usd: 0.0,
            slippage_usd: 0.0,
            net_pnl_usd: 0.0,
            return_pct: 0.0,
            r_multiple: None,
            exit_reason: None,
            source_wallets: vec!["0x1111111111111111111111111111111111111111".into()],
            live_submitted: false,
            live_notional_usd: 0.0,
            live_qty: None,
            live_stop_order_id: None,
        }
    }

    #[test]
    fn evaluates_basket_consensus_for_mirror_and_inverse_modes() {
        let w1 = "0x1111111111111111111111111111111111111111".to_string();
        let w2 = "0x2222222222222222222222222222222222222222".to_string();
        let mut map: HashMap<String, HashMap<String, (i8, f64, f64)>> = HashMap::new();
        map.insert(
            w1.clone(),
            HashMap::from([
                ("BTC".into(), (1, 100_000.0, 2_000_000.0)),
                ("ETH".into(), (-1, 3_000.0, 500_000.0)),
            ]),
        );
        map.insert(
            w2.clone(),
            HashMap::from([("BTC".into(), (1, 100_000.0, 1_000_000.0))]),
        );

        let wallets = vec![w1, w2];
        let mirror = evaluate_basket_consensus(&map, &wallets, "mirror", 2, &[]);
        assert_eq!(mirror.len(), 1);
        assert_eq!(mirror["BTC"].0, 1);
        assert_eq!(mirror["BTC"].2.len(), 2);

        let inv = evaluate_basket_consensus(&map, &wallets, "inverse", 2, &[]);
        assert_eq!(inv["BTC"].0, -1);

        let filtered = evaluate_basket_consensus(&map, &wallets, "mirror", 1, &["ETH".into()]);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered["ETH"].0, -1);
    }

    #[test]
    fn evaluates_stop_loss_take_profit_liquidation_and_signal_close_honestly() {
        let trade = sample_open_trade("long", 100.0, 2_000.0, 1_000.0);

        // No exit while target_dir stays +1 and price is between SL (95) and TP (110).
        assert!(evaluate_open_trade_exit(&trade, 102.0, 1, Some(5.0), Some(10.0), 2.0, 5.0, 4.5).is_none());

        // Stop-loss fills at worse of SL (95) and observed mark (94 -> gap-through fills honestly at 94!)
        let sl = evaluate_open_trade_exit(&trade, 94.0, 1, Some(5.0), Some(10.0), 2.0, 0.0, 0.0).unwrap();
        assert_eq!(sl.exit_reason, "stop_loss");
        assert!((sl.exit_px - 94.0).abs() < 1e-6);
        assert!((sl.net_pnl_usd - (-120.0)).abs() < 1e-6);

        // Exact SL touch at 95 fills at 95 (-1.0R)
        let sl_exact = evaluate_open_trade_exit(&trade, 95.0, 1, Some(5.0), Some(10.0), 2.0, 0.0, 0.0).unwrap();
        assert!((sl_exact.exit_px - 95.0).abs() < 1e-6);
        assert!((sl_exact.r_multiple - (-1.0)).abs() < 1e-6);

        // Take-profit at 110 (+10% -> +$200 -> +2.0R)
        let tp = evaluate_open_trade_exit(&trade, 112.0, 1, Some(5.0), Some(10.0), 2.0, 0.0, 0.0).unwrap();
        assert_eq!(tp.exit_reason, "take_profit");
        assert!((tp.r_multiple - 2.0).abs() < 1e-6);

        // Short with large TP% (>100%) still clamps TP strictly positive instead of <= 0
        let short_t = sample_open_trade("short", 100.0, 2_000.0, 1_000.0);
        let short_tp = evaluate_open_trade_exit(&short_t, 4.0, -1, None, Some(150.0), 2.0, 0.0, 0.0).unwrap();
        assert_eq!(short_tp.exit_reason, "take_profit");
        assert!(short_tp.exit_px > 0.0);

        // Signal flip closes at mark with slippage & fees
        let flip = evaluate_open_trade_exit(&trade, 105.0, -1, Some(5.0), Some(10.0), 2.0, 10.0, 5.0).unwrap();
        assert_eq!(flip.exit_reason, "signal_flip");
        assert!(flip.fees_usd > 0.0 && flip.slippage_usd > 0.0);

        // Liquidation caps loss to isolated margin
        let liq = evaluate_open_trade_exit(&trade, 40.0, 1, None, None, 2.0, 0.0, 0.0).unwrap();
        assert_eq!(liq.exit_reason, "liquidation");
        assert!(liq.net_pnl_usd >= -trade.margin_usd);
    }

    #[test]
    fn suppresses_same_direction_reentry_after_sl_tp_liq_until_consensus_changes() {
        let mut stopped = HashMap::new();
        assert!(suppresses_same_dir_reentry("stop_loss"));
        assert!(suppresses_same_dir_reentry("take_profit"));
        assert!(suppresses_same_dir_reentry("liquidation"));
        assert!(!suppresses_same_dir_reentry("signal_close"));

        stopped.insert((7i64, "BTC".to_string()), 1i8);
        let same_dir = HashMap::from([("BTC".to_string(), (1i8, 100_000.0, vec!["0x1".into()]))]);
        reconcile_stopped_dirs(&mut stopped, 7, &same_dir);
        assert!(is_reentry_suppressed(&stopped, 7, "BTC", 1), "must block immediate same-dir re-entry");
        assert!(!is_reentry_suppressed(&stopped, 7, "BTC", -1), "must allow opposite-dir entry");

        // Once basket flips or flattens, suppression clears cleanly.
        let flipped = HashMap::from([("BTC".to_string(), (-1i8, 100_000.0, vec!["0x1".into()]))]);
        reconcile_stopped_dirs(&mut stopped, 7, &flipped);
        assert!(!is_reentry_suppressed(&stopped, 7, "BTC", 1));
    }

    #[test]
    fn formats_shadow_open_and_close_telegram_alerts() {
        let open_txt = format_shadow_open_alert(
            "Top 5 Smart",
            "mirror",
            "BTC",
            "long",
            96_500.0,
            4_000.0,
            Some(5.0),
            Some(12.0),
            3,
            1_700_000_000_000,
            0,
        );
        assert!(open_txt.contains("Shadow Trade Opened · Top 5 Smart (MIRROR)"), "{open_txt}");
        assert!(open_txt.contains("BTC LONG $4K @ 96,500.00 · SL 5.0% / TP 12.0%"), "{open_txt}");
        assert!(open_txt.contains("3 wallets agreed"), "{open_txt}");

        let close_txt = format_shadow_close_alert(
            "Top 5 Smart",
            "BTC",
            "long",
            96_500.0,
            101_000.0,
            186.5,
            9.3,
            1.86,
            "take_profit",
            10_186.5,
            1_700_003_600_000,
            0,
        );
        assert!(close_txt.contains("✅ Shadow Trade Closed · Top 5 Smart"), "{close_txt}");
        assert!(close_txt.contains("(take profit)"), "{close_txt}");
        assert!(close_txt.contains("+1.86R"), "{close_txt}");
    }

    #[test]
    fn cohort_rebalance_schedule_respects_interval_and_custom_baskets() {
        let now = 1_700_000_000_000i64;
        assert!(!should_rebalance_cohort(None, 24, 0, now));
        assert!(!should_rebalance_cohort(Some("invalid_cohort"), 24, 0, now));
        assert!(should_rebalance_cohort(Some("top_score_5"), 24, 0, now));
        assert!(!should_rebalance_cohort(Some("top_score_5"), 24, now - 12 * 3_600_000, now));
        assert!(should_rebalance_cohort(Some("top_score_5"), 24, now - 24 * 3_600_000, now));
    }

    fn sample_strategy(sl_pct: Option<f64>, equity: f64) -> ShadowStrategyRow {
        ShadowStrategyRow {
            id: 42,
            owner: "own1".into(),
            name: "Top 5 Smart Score".into(),
            wallets: vec!["0x1111111111111111111111111111111111111111".into()],
            mode: "mirror".into(),
            sizing: "fixed_pct".into(),
            size_value: 20.0,
            leverage: 2.0,
            slippage_bps: 5.0,
            fee_bps: 4.5,
            stop_loss_pct: sl_pct,
            take_profit_pct: Some(10.0),
            coins: Vec::new(),
            min_consensus: 1,
            initial_capital: 10_000.0,
            equity,
            active: true,
            notify_telegram: true,
            cohort: Some("top_score_5".into()),
            cohort_coin: None,
            rebalance_hours: 24,
            last_rebalanced_at: 1_000,
            live_enabled: false,
            live_mode: None,
            live_max_notional_usd: 100.0,
            live_daily_loss_cap_usd: 50.0,
            promoted_at: None,
            created_at: 1_000,
            updated_at: 2_000,
        }
    }

    #[test]
    fn promotion_readiness_enforces_all_six_safety_gates() {
        let armed_dry = LiveExecSnapshot {
            mode: ExecMode::DryRun,
            venue: "hyperliquid",
            armed: true,
            killed: false,
            allows_wallet_shadow: true,
            max_order_usd: 100.0,
            arm_block_reason: None,
        };
        let passing_stats = ClosedTradeStats {
            closed_n: 12,
            wins: 7,
            realized_pnl: 850.0,
            total_r: 3.4,
            max_drawdown_pct: 6.5,
        };
        let good = evaluate_promotion_readiness(&sample_strategy(Some(3.0), 10_850.0), passing_stats, &armed_dry);
        assert!(good.eligible);
        assert!(good.strategy_gates_passed);
        assert!(good.gates.iter().all(|g| g.passed));

        // Historical peak-to-trough drawdown > 20% must fail even if net realized PnL ended positive!
        let deep_dd = ClosedTradeStats { max_drawdown_pct: 26.0, ..passing_stats };
        let r_dd = evaluate_promotion_readiness(&sample_strategy(Some(3.0), 10_850.0), deep_dd, &armed_dry);
        assert!(!r_dd.eligible);
        assert!(!r_dd.strategy_gates_passed);

        // Too few closed trades -> blocked
        let few = ClosedTradeStats { closed_n: 5, wins: 4, realized_pnl: 400.0, total_r: 2.0, max_drawdown_pct: 2.0 };
        let r_few = evaluate_promotion_readiness(&sample_strategy(Some(3.0), 10_400.0), few, &armed_dry);
        assert!(!r_few.eligible);
        assert!(!r_few.strategy_gates_passed);

        // Missing stop loss or stop loss > 5.0% -> blocked
        let r_no_sl = evaluate_promotion_readiness(&sample_strategy(None, 10_850.0), passing_stats, &armed_dry);
        assert!(!r_no_sl.eligible);
        let r_wide_sl = evaluate_promotion_readiness(&sample_strategy(Some(8.0), 10_850.0), passing_stats, &armed_dry);
        assert!(!r_wide_sl.eligible);

        // Killed or unarmed server -> strategy gates pass, but overall eligible is false
        let killed = LiveExecSnapshot { killed: true, armed: false, ..armed_dry.clone() };
        let r_killed = evaluate_promotion_readiness(&sample_strategy(Some(3.0), 10_850.0), passing_stats, &killed);
        assert!(r_killed.strategy_gates_passed);
        assert!(!r_killed.eligible);

        // Missing allowlist entry -> blocked
        let no_allow = LiveExecSnapshot { allows_wallet_shadow: false, ..armed_dry };
        let r_no_allow = evaluate_promotion_readiness(&sample_strategy(Some(3.0), 10_850.0), passing_stats, &no_allow);
        assert!(!r_no_allow.eligible);
    }

    #[tokio::test]
    #[ignore = "needs a Postgres at DATABASE_URL"]
    async fn whale_intel_v68_to_v71_postgres_integration_passes() {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let mut db = tradoor_store::Db::connect(&url).await.expect("connect db");
        db.migrate().await.expect("apply all migrations V1..V71");

        let pool = deadpool_postgres::Config { url: Some(url), ..Default::default() }
            .create_pool(Some(deadpool_postgres::Runtime::Tokio1), tokio_postgres::NoTls)
            .expect("create pool");
        let client = pool.get().await.expect("pg client");
        let owner_id = "00000000-0000-4000-8000-00000000feed";
        let wallet = "0x111111111111111111111111111111111111feed";
        let now = now_ms();

        // Clean any leftover rows from an interrupted prior run.
        let _ = client.execute("DELETE FROM whale_shadow_strategy WHERE owner = $1", &[&owner_id]).await;
        let _ = client.execute("DELETE FROM whale_wallet_watch WHERE owner = $1", &[&owner_id]).await;
        let _ = client.execute("DELETE FROM whale_position_snapshot WHERE wallet = $1", &[&wallet]).await;
        let _ = client.execute("DELETE FROM whale_consensus_flip WHERE coin = 'ZZFLIP'", &[]).await;

        // 1. V68 whale_wallet_watch & whale_position_snapshot
        client
            .execute(
                "INSERT INTO whale_wallet_watch (owner, wallet, label, min_usd, notify, updated_at)
                 VALUES ($1, $2, 'PG Test Whale', 50000.0, TRUE, $3)",
                &[&owner_id, &wallet, &now],
            )
            .await
            .expect("insert whale_wallet_watch");
        client
            .execute(
                "INSERT INTO whale_position_snapshot (wallet, coin, at, szi, notional_usd, entry_px, mark_px, liquidation_px, leverage, unrealized_pnl, account_value)
                 VALUES ($1, 'BTC', $2, 15.0, 1500000.0, 95000.0, 100000.0, 82000.0, 5.0, 75000.0, 1200000.0)",
                &[&wallet, &now],
            )
            .await
            .expect("insert whale_position_snapshot");

        // 2. V69..V71 whale_shadow_strategy + CHECK constraints
        let sid: i64 = client
            .query_one(
                "INSERT INTO whale_shadow_strategy
                    (owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                     stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity,
                     active, notify_telegram, cohort, cohort_coin, rebalance_hours, last_rebalanced_at,
                     live_enabled, live_mode, live_max_notional_usd, live_daily_loss_cap_usd, created_at, updated_at)
                 VALUES ($1, 'PG Peak DD Test', $2, 'mirror', 'fixed_pct', 20.0, 2.0, 5.0, 4.5,
                         3.0, 9.0, $3, 1, 10000.0, 10500.0,
                         TRUE, TRUE, 'top_score_5', 'BTC', 24, $4,
                         FALSE, NULL, 100.0, 50.0, $4, $4)
                 RETURNING id",
                &[&owner_id, &vec![wallet.to_string()], &Vec::<String>::new(), &now],
            )
            .await
            .expect("insert whale_shadow_strategy")
            .get(0);

        // V71 CHECK constraints MUST reject non-positive caps, out-of-range rebalance_hours,
        // and invalid consensus flip direction/wallet_count.
        assert!(
            client
                .execute(
                    "UPDATE whale_shadow_strategy SET live_max_notional_usd = 0.0 WHERE id = $1",
                    &[&sid],
                )
                .await
                .is_err(),
            "live_max_notional_usd <= 0 must fail CHECK"
        );
        assert!(
            client
                .execute(
                    "UPDATE whale_shadow_strategy SET live_daily_loss_cap_usd = -10.0 WHERE id = $1",
                    &[&sid],
                )
                .await
                .is_err(),
            "live_daily_loss_cap_usd <= 0 must fail CHECK"
        );
        assert!(
            client
                .execute(
                    "UPDATE whale_shadow_strategy SET rebalance_hours = 0 WHERE id = $1",
                    &[&sid],
                )
                .await
                .is_err(),
            "rebalance_hours = 0 must fail CHECK"
        );
        assert!(
            client
                .execute(
                    "INSERT INTO whale_consensus_flip (at, coin, direction, wallet_count, total_usd, avg_smart_score)
                     VALUES ($1, 'ZZFLIP', 'sideways', 2, 100000.0, 80.0)",
                    &[&now],
                )
                .await
                .is_err(),
            "invalid consensus flip direction must fail CHECK"
        );
        assert!(
            client
                .execute(
                    "INSERT INTO whale_consensus_flip (at, coin, direction, wallet_count, total_usd, avg_smart_score)
                     VALUES ($1, 'ZZFLIP', 'long', 1, 100000.0, 80.0)",
                    &[&now],
                )
                .await
                .is_err(),
            "consensus flip wallet_count < 2 must fail CHECK"
        );

        // 3. Insert 3 closed trades: +2000 (peak 12000), -3000 (trough 9000 -> 25.0% peak-to-trough DD), +1500 (final 10500)
        //    plus 1 open trade with V71 live_exec attribution columns.
        let closed_fixtures = [
            (now - 30_000, now - 25_000, 2_000.0_f64, 2.0_f64, "take_profit"),
            (now - 20_000, now - 15_000, -3_000.0_f64, -1.5_f64, "stop_loss"),
            (now - 10_000, now - 5_000, 1_500.0_f64, 1.0_f64, "signal_close"),
        ];
        for (op, cl, pnl, r, reason) in closed_fixtures {
            client
                .execute(
                    "INSERT INTO whale_shadow_trade
                        (strategy_id, coin, side, status, opened_at, closed_at, entry_px, exit_px,
                         notional_usd, margin_usd, fees_usd, slippage_usd, net_pnl_usd, return_pct,
                         r_multiple, exit_reason, source_wallets, live_submitted, live_notional_usd)
                     VALUES ($1, 'BTC', 'long', 'closed', $2, $3, 90000.0, 91000.0,
                             2000.0, 1000.0, 1.0, 0.5, $4, 1.0, $5, $6, $7, FALSE, 0.0)",
                    &[&sid, &op, &cl, &pnl, &r, &reason, &vec![wallet.to_string()]],
                )
                .await
                .expect("insert closed shadow trade");
        }
        client
            .execute(
                "INSERT INTO whale_shadow_trade
                    (strategy_id, coin, side, status, opened_at, entry_px, notional_usd, margin_usd,
                     source_wallets, live_submitted, live_notional_usd, live_qty, live_stop_order_id)
                 VALUES ($1, 'ETH', 'short', 'open', $2, 3200.0, 2000.0, 1000.0,
                         $3, TRUE, 75.0, '0.023', 'sl-pg-001')",
                &[&sid, &now, &vec![wallet.to_string()]],
            )
            .await
            .expect("insert open live-submitted shadow trade");

        let stats_map = load_closed_stats_sql(&pool, &[sid]).await.expect("load_closed_stats_sql");
        let st = stats_map.get(&sid).expect("stats row");
        assert_eq!(st.closed_n, 3);
        assert_eq!(st.wins, 2);
        assert!((st.realized_pnl - 500.0).abs() < 1e-6);
        assert!((st.total_r - 1.5).abs() < 1e-6);
        assert!(
            (st.max_drawdown_pct - 25.0).abs() < 0.01,
            "SQL peak-to-trough DD must be 25.0%, got {}",
            st.max_drawdown_pct
        );

        let open_rows = load_trades_for_strategies(&pool, &[sid], true)
            .await
            .expect("load open shadow trades");
        assert_eq!(open_rows.len(), 1);
        assert!(open_rows[0].live_submitted);
        assert!((open_rows[0].live_notional_usd - 75.0).abs() < 1e-6);
        assert_eq!(open_rows[0].live_qty.as_deref(), Some("0.023"));
        assert_eq!(open_rows[0].live_stop_order_id.as_deref(), Some("sl-pg-001"));

        // 4. V71 whale_consensus_flip insert & query_consensus_flips readback
        client
            .execute(
                "INSERT INTO whale_consensus_flip (at, coin, direction, wallet_count, total_usd, avg_smart_score, wallets)
                 VALUES ($1, 'ZZFLIP', 'long', 3, 4500000.0, 82.5, $2)",
                &[&now, &vec![wallet.to_string()]],
            )
            .await
            .expect("insert whale_consensus_flip");
        let flips = crate::whale_alerts::query_consensus_flips(&pool, now - 60_000, Some("ZZFLIP"), 5)
            .await
            .expect("query_consensus_flips");
        assert_eq!(flips.len(), 1);
        assert_eq!(flips[0]["coin"].as_str(), Some("ZZFLIP"));
        assert_eq!(flips[0]["walletCount"].as_i64(), Some(3));

        // Cleanup
        let _ = client.execute("DELETE FROM whale_shadow_strategy WHERE owner = $1", &[&owner_id]).await;
        let _ = client.execute("DELETE FROM whale_wallet_watch WHERE owner = $1", &[&owner_id]).await;
        let _ = client.execute("DELETE FROM whale_position_snapshot WHERE wallet = $1", &[&wallet]).await;
        let _ = client.execute("DELETE FROM whale_consensus_flip WHERE coin = 'ZZFLIP'", &[]).await;
    }
}
