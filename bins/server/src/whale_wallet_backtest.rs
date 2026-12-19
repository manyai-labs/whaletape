//! Wallet-Follow Strategy Tester backend:
//! - Polite, cached historical Hyperliquid `userFillsByTime` + `candleSnapshot` fetcher.
//! - Deterministic copy-trade simulator supporting 1–5 wallets, mirror/inverse, execution lag,
//!   fees & slippage, leverage, SL/TP, liquidation floor, and multi-wallet consensus.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::sleep;
use tradoor_store::now_ms;

use crate::api::{ApiError, ApiResult, AppState};
use crate::dns::Doh;
use crate::limits;
use crate::whale_dex_intel::{
    decode_json_bytes, eip55_checksum, gmx_known_pool, parse_f64 as dex_parse_f64, parse_scaled_f64,
    valid_solana_pubkey, DRIFT_REST, GMX_ARB_URL, GMX_AVAX_URL,
};
use crate::whale_hyperliquid::{canonical_cohort_id, canonical_coin, normalize_wallet};

const HL_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
const HTTP_TIMEOUT: Duration = Duration::from_secs(12);
const CACHE_TTL: Duration = Duration::from_secs(300);
const MAX_CACHE_ENTRIES: usize = 64;
const MAX_FILL_PAGES: usize = 3;
const MAX_FILLS_PER_WALLET: usize = 5_000;
const MAX_WALLETS_PER_BACKTEST: usize = 5;
const MAX_CANDLE_COINS: usize = 6;
const MAX_EQUITY_POINTS: usize = 300;
const MAX_RETURNED_TRADES: usize = 500;
const DAY_MS: i64 = 86_400_000;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WalletFill {
    pub time: i64,
    pub coin: String,
    pub side: String,
    pub dir: String,
    pub px: f64,
    pub sz: f64,
    pub usd: f64,
    pub start_position: f64,
    pub end_position: f64,
    pub closed_pnl: f64,
    pub fee: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tid: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CandlePoint {
    pub t: i64,
    pub o: f64,
    pub h: f64,
    pub l: f64,
    pub c: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletFillSeries {
    pub wallet: String,
    pub label: Option<String>,
    pub account_value: f64,
    pub fills: Vec<WalletFill>,
}

fn default_initial_capital() -> f64 { 10_000.0 }
fn default_mode() -> String { "mirror".into() }
fn default_sizing() -> String { "fixed_pct".into() }
fn default_size_value() -> f64 { 20.0 }
fn default_leverage() -> f64 { 2.0 }
fn default_slippage_bps() -> f64 { 5.0 }
fn default_fee_bps() -> f64 { 4.5 }
fn default_funding_bps_8h() -> f64 { crate::trading_policy::DEFAULT_FUNDING_BPS_8H }
fn default_min_consensus() -> usize { 1 }
fn default_max_positions() -> usize { 6 }

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacktestConfig {
    #[serde(default = "default_initial_capital")]
    pub initial_capital: f64,
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(default = "default_sizing")]
    pub sizing: String,
    #[serde(default = "default_size_value")]
    pub size_value: f64,
    #[serde(default = "default_leverage")]
    pub leverage: f64,
    #[serde(default)]
    pub lag_ms: i64,
    #[serde(default = "default_slippage_bps")]
    pub slippage_bps: f64,
    #[serde(default = "default_fee_bps")]
    pub fee_bps: f64,
    /// Perpetual funding cost drag in basis points per 8 hours (default 1.0 bps/8h; 0 disables).
    #[serde(default = "default_funding_bps_8h")]
    pub funding_bps_8h: f64,
    #[serde(default)]
    pub stop_loss_pct: Option<f64>,
    #[serde(default)]
    pub take_profit_pct: Option<f64>,
    #[serde(default)]
    pub coins: Vec<String>,
    #[serde(default = "default_min_consensus")]
    pub min_consensus: usize,
    #[serde(default = "default_max_positions")]
    pub max_open_positions: usize,
}

impl Default for BacktestConfig {
    fn default() -> Self {
        Self {
            initial_capital: default_initial_capital(),
            mode: default_mode(),
            sizing: default_sizing(),
            size_value: default_size_value(),
            leverage: default_leverage(),
            lag_ms: 0,
            slippage_bps: default_slippage_bps(),
            fee_bps: default_fee_bps(),
            funding_bps_8h: default_funding_bps_8h(),
            stop_loss_pct: None,
            take_profit_pct: None,
            coins: Vec::new(),
            min_consensus: default_min_consensus(),
            max_open_positions: default_max_positions(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletCopyTrade {
    pub id: usize,
    pub coin: String,
    pub side: String,
    pub entry_time: i64,
    pub exit_time: i64,
    pub entry_px: f64,
    pub exit_px: f64,
    pub notional_usd: f64,
    pub gross_pnl_usd: f64,
    pub fees_usd: f64,
    pub slippage_usd: f64,
    #[serde(default)]
    pub funding_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub exit_reason: String,
    pub source_wallet: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EquityPoint {
    pub t: i64,
    pub equity: f64,
    pub drawdown_pct: f64,
    pub benchmark_equity: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoinBreakdown {
    pub coin: String,
    pub trades: usize,
    pub win_rate: f64,
    pub net_pnl_usd: f64,
    pub gross_volume_usd: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacktestSummary {
    pub initial_capital: f64,
    pub final_equity: f64,
    pub net_profit_usd: f64,
    pub net_profit_pct: f64,
    pub max_drawdown_usd: f64,
    pub max_drawdown_pct: f64,
    pub total_trades: usize,
    pub winning_trades: usize,
    pub losing_trades: usize,
    pub long_trades: usize,
    pub short_trades: usize,
    pub win_rate: f64,
    pub profit_factor: f64,
    pub expectancy_usd: f64,
    pub avg_win_usd: f64,
    pub avg_loss_usd: f64,
    pub sharpe: f64,
    pub sortino: f64,
    pub calmar: f64,
    pub total_fees_usd: f64,
    pub total_slippage_usd: f64,
    pub total_funding_usd: f64,
    pub avg_hold_ms: i64,
    pub benchmark_coin: Option<String>,
    pub benchmark_return_pct: Option<f64>,
    pub benchmark_max_drawdown_pct: Option<f64>,
    pub benchmark_sharpe: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletBacktestResult {
    pub summary: BacktestSummary,
    pub equity_curve: Vec<EquityPoint>,
    pub by_coin: Vec<CoinBreakdown>,
    pub trades: Vec<WalletCopyTrade>,
}

fn val_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        _ => None,
    }
}

fn val_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn finite(v: f64) -> f64 {
    if v.is_finite() { v } else { 0.0 }
}

/// Map canonical coin (`1000PEPE`) back to Hyperliquid's `candleSnapshot` name (`kPEPE`).
fn hl_coin_name(canonical: &str) -> String {
    if let Some(rest) = canonical.strip_prefix("1000") {
        if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_alphabetic()) {
            return format!("k{rest}");
        }
    }
    canonical.to_string()
}

/// Parse Hyperliquid `userFillsByTime` JSON array into chronologically sorted perpetual fills.
pub fn parse_hl_user_fills(v: &Value, from_ms: i64, to_ms: i64) -> Vec<WalletFill> {
    let Some(arr) = v.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(raw_coin) = item.get("coin").and_then(Value::as_str).map(str::trim) else {
            continue;
        };
        if raw_coin.is_empty() || raw_coin.starts_with('@') || raw_coin.contains('/') {
            continue;
        }
        let Some(time) = item.get("time").and_then(val_i64) else { continue };
        if time < from_ms || time > to_ms {
            continue;
        }
        let Some(px) = item.get("px").and_then(val_f64).filter(|p| *p > 0.0) else { continue };
        let Some(sz) = item.get("sz").and_then(val_f64).filter(|s| *s > 0.0) else { continue };
        let raw_side = item.get("side").and_then(Value::as_str).unwrap_or("");
        let (side, is_buy) = match raw_side {
            "B" | "b" | "buy" | "BUY" => ("buy", true),
            "A" | "a" | "sell" | "SELL" => ("sell", false),
            _ => continue,
        };
        let start_position = item.get("startPosition").and_then(val_f64).unwrap_or(0.0);
        let signed = if is_buy { sz } else { -sz };
        let end_raw = start_position + signed;
        let end_position = if end_raw.abs() < 1e-10 { 0.0 } else { end_raw };
        let dir = item
            .get("dir")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let closed_pnl = item.get("closedPnl").and_then(val_f64).unwrap_or(0.0);
        let fee = item.get("fee").and_then(val_f64).unwrap_or(0.0);
        let tid = item.get("tid").and_then(|v| match v {
            Value::Number(n) => n.as_u64(),
            Value::String(s) => s.trim().parse::<u64>().ok(),
            _ => None,
        });
        out.push(WalletFill {
            time,
            coin: canonical_coin(raw_coin),
            side: side.to_string(),
            dir,
            px,
            sz,
            usd: px * sz,
            start_position,
            end_position,
            closed_pnl,
            fee,
            tid,
        });
    }
    sort_and_dedup_fills(&mut out);
    out
}

/// Sort fills chronologically while preserving true multi-fill sweep order within the same ms:
/// uses Hyperliquid's monotonic `tid` when present, otherwise walks bids descending for sells
/// and asks ascending for buys (matching actual orderbook sweep execution), and deduplicates
/// including `tid` & `start_position` so distinct same-ms fills are never dropped.
fn sort_and_dedup_fills(out: &mut Vec<WalletFill>) {
    out.sort_by(|a, b| {
        a.time
            .cmp(&b.time)
            .then_with(|| a.tid.unwrap_or(u64::MAX).cmp(&b.tid.unwrap_or(u64::MAX)))
            .then_with(|| a.coin.cmp(&b.coin))
            .then_with(|| a.side.cmp(&b.side))
            .then_with(|| {
                if a.side == "sell" {
                    b.px.total_cmp(&a.px)
                } else {
                    a.px.total_cmp(&b.px)
                }
            })
            .then_with(|| a.start_position.abs().total_cmp(&b.start_position.abs()).reverse())
    });
    out.dedup_by(|a, b| {
        if let (Some(ta), Some(tb)) = (a.tid, b.tid) {
            return ta == tb && a.coin == b.coin;
        }
        a.time == b.time
            && a.coin == b.coin
            && a.side == b.side
            && (a.px - b.px).abs() < 1e-12
            && (a.sz - b.sz).abs() < 1e-12
            && (a.start_position - b.start_position).abs() < 1e-10
    });
}

pub fn parse_hl_candles(v: &Value) -> Vec<CandlePoint> {
    let Some(arr) = v.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(t) = item.get("t").and_then(val_i64) else { continue };
        let Some(o) = item.get("o").and_then(val_f64).filter(|x| *x > 0.0) else { continue };
        let Some(h) = item.get("h").and_then(val_f64).filter(|x| *x > 0.0) else { continue };
        let Some(l) = item.get("l").and_then(val_f64).filter(|x| *x > 0.0) else { continue };
        let Some(c) = item.get("c").and_then(val_f64).filter(|x| *x > 0.0) else { continue };
        out.push(CandlePoint { t, o, h, l, c });
    }
    out.sort_by_key(|c| c.t);
    out.dedup_by_key(|c| c.t);
    out
}

// ---------------------------------------------------------------- Copy-Trade Simulator

#[derive(Clone, Debug)]
struct OpenPos {
    coin: String,
    dir: i8, // +1 long, -1 short
    entry_time: i64,
    last_checked_ms: i64,
    raw_entry_px: f64,
    exec_entry_px: f64,
    qty: f64,
    notional_usd: f64,
    margin_usd: f64,
    entry_fee: f64,
    entry_slip_usd: f64,
    source_wallet: String,
}

fn infer_bar_ms(series: &[CandlePoint]) -> i64 {
    if series.len() < 2 {
        return 900_000;
    }
    let mut best = i64::MAX;
    for w in series.windows(2).take(16) {
        let d = w[1].t.saturating_sub(w[0].t);
        if d > 0 && d < best {
            best = d;
        }
    }
    if best == i64::MAX {
        900_000
    } else {
        best.clamp(60_000, 3_600_000)
    }
}

fn resolve_price(
    candles: &HashMap<String, Vec<CandlePoint>>,
    coin: &str,
    at_ms: i64,
    lag_ms: i64,
    fallback_px: f64,
) -> f64 {
    if lag_ms <= 0 {
        return fallback_px;
    }
    let Some(series) = candles.get(coin).filter(|s| !s.is_empty()) else {
        return fallback_px;
    };
    let idx = series.partition_point(|c| c.t < at_ms);
    if idx < series.len() && series[idx].t == at_ms {
        return series[idx].o;
    }
    if idx == 0 {
        return series[0].o;
    }
    let c = &series[idx - 1];
    let bar_ms = infer_bar_ms(series);
    let bar_end = if idx < series.len() {
        series[idx].t
    } else {
        c.t.saturating_add(bar_ms)
    };
    if at_ms >= bar_end {
        return c.c;
    }
    let end_px = if idx < series.len() { series[idx].o } else { c.c };
    let fill_t = at_ms.saturating_sub(lag_ms);
    // If fill occurred inside the same enclosing candle, interpolate forward from `fallback_px`
    // toward `end_px` so +1m/+5m lag never steps backward in time to an earlier candle open.
    if fill_t >= c.t && fill_t < bar_end {
        let span = (bar_end - fill_t).max(1) as f64;
        let frac = ((at_ms - fill_t) as f64 / span).clamp(0.0, 1.0);
        return fallback_px + frac * (end_px - fallback_px);
    }
    let span = (bar_end - c.t).max(1) as f64;
    let frac = ((at_ms - c.t) as f64 / span).clamp(0.0, 1.0);
    c.o + frac * (end_px - c.o)
}

fn resolve_benchmark_price(series: &[CandlePoint], at_ms: i64) -> Option<f64> {
    if series.is_empty() {
        return None;
    }
    let idx = series.partition_point(|c| c.t <= at_ms);
    if idx == 0 {
        Some(series[0].o)
    } else {
        Some(series[idx - 1].c)
    }
}

fn stance_from_fill(f: &WalletFill) -> i8 {
    let dir_low = f.dir.to_ascii_lowercase();
    if dir_low.starts_with("close") && f.end_position.abs() <= f.sz * 1e-4 {
        return 0;
    }
    if f.end_position > 1e-9 {
        1
    } else if f.end_position < -1e-9 {
        -1
    } else {
        0
    }
}

fn downsample_equity(points: Vec<EquityPoint>, max_points: usize) -> Vec<EquityPoint> {
    if points.len() <= max_points || max_points < 4 {
        return points;
    }
    let last_idx = points.len() - 1;
    let step = (last_idx as f64) / ((max_points - 1) as f64);
    let mut out = Vec::with_capacity(max_points);
    for i in 0..max_points {
        let idx = if i == max_points - 1 {
            last_idx
        } else {
            ((i as f64) * step).round() as usize
        };
        out.push(points[idx.min(last_idx)].clone());
    }
    out
}

pub fn simulate_wallet_copy(
    wallets: &[WalletFillSeries],
    candles: &HashMap<String, Vec<CandlePoint>>,
    cfg: &BacktestConfig,
) -> WalletBacktestResult {
    let initial_capital = if cfg.initial_capital.is_finite() {
        cfg.initial_capital.clamp(100.0, 1e8)
    } else {
        10_000.0
    };
    let leverage = if cfg.leverage.is_finite() {
        cfg.leverage.clamp(1.0, 20.0)
    } else {
        2.0
    };
    let lag_ms = cfg.lag_ms.clamp(0, 3_600_000);
    let slip = if cfg.slippage_bps.is_finite() {
        cfg.slippage_bps.clamp(0.0, 200.0) / 10_000.0
    } else {
        0.0
    };
    let fee_rate = if cfg.fee_bps.is_finite() {
        cfg.fee_bps.clamp(0.0, 100.0) / 10_000.0
    } else {
        0.0
    };
    let funding_rate_8h = if cfg.funding_bps_8h.is_finite() {
        cfg.funding_bps_8h.clamp(0.0, 50.0) / 10_000.0
    } else {
        0.0
    };
    let sl_pct = cfg
        .stop_loss_pct
        .filter(|v| v.is_finite() && *v > 0.0 && *v < 95.0);
    let tp_pct = cfg
        .take_profit_pct
        .filter(|v| v.is_finite() && *v > 0.0 && *v < 10_000.0);
    let inverse = cfg.mode.eq_ignore_ascii_case("inverse");
    let req_consensus = cfg.min_consensus.clamp(1, wallets.len().max(1));
    let max_positions = cfg.max_open_positions.clamp(1, 20);
    let coin_filter: HashSet<String> = cfg
        .coins
        .iter()
        .map(|c| canonical_coin(c))
        .filter(|c| !c.is_empty())
        .collect();

    // Flatten and sort all fills chronologically.
    let mut events: Vec<(i64, usize, &WalletFill)> = Vec::new();
    for (wi, ws) in wallets.iter().enumerate() {
        for f in &ws.fills {
            if !coin_filter.is_empty() && !coin_filter.contains(&f.coin) {
                continue;
            }
            if f.px.is_finite() && f.px > 0.0 && f.sz.is_finite() && f.sz > 0.0 {
                events.push((f.time, wi, f));
            }
        }
    }
    events.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    // Benchmark series: prefer BTC, else lexicographically first coin with >= 2 candles.
    let benchmark_coin: Option<String> = if candles.get("BTC").is_some_and(|v| v.len() >= 2) {
        Some("BTC".to_string())
    } else {
        let mut keys: Vec<&String> = candles
            .iter()
            .filter(|(_, v)| v.len() >= 2)
            .map(|(k, _)| k)
            .collect();
        keys.sort();
        keys.first().map(|k| (*k).clone())
    };
    let bench_series: Option<&[CandlePoint]> = benchmark_coin
        .as_deref()
        .and_then(|c| candles.get(c))
        .map(Vec::as_slice);
    let start_t = events
        .first()
        .map(|e| e.0)
        .or_else(|| bench_series.and_then(|s| s.first().map(|c| c.t)))
        .unwrap_or(0);
    let bench_start_px = bench_series.and_then(|s| resolve_benchmark_price(s, start_t));

    let bench_eq_at = |t: i64| -> Option<f64> {
        let base = bench_start_px?;
        let px = resolve_benchmark_price(bench_series?, t)?;
        if base > 0.0 && px.is_finite() {
            Some(initial_capital * (px / base))
        } else {
            None
        }
    };

    let mut equity = initial_capital;
    let mut peak_equity = initial_capital;
    let mut max_dd_usd = 0.0f64;
    let mut max_dd_pct = 0.0f64;
    let mut equity_curve: Vec<EquityPoint> = vec![EquityPoint {
        t: start_t,
        equity,
        drawdown_pct: 0.0,
        benchmark_equity: bench_eq_at(start_t),
    }];

    let mut trades: Vec<WalletCopyTrade> = Vec::new();
    let mut trade_returns: Vec<f64> = Vec::new();
    let mut open_positions: HashMap<String, OpenPos> = HashMap::new();
    let mut wallet_stance: HashMap<(usize, String), i8> = HashMap::new();
    let mut stopped_dir: HashMap<String, i8> = HashMap::new();
    let mut last_known_px: HashMap<String, f64> = HashMap::new();

    let record_close = |pos: OpenPos,
                        exit_time: i64,
                        raw_exit_px: f64,
                        apply_slip: bool,
                        exit_reason: &str,
                        equity: &mut f64,
                        peak_equity: &mut f64,
                        max_dd_usd: &mut f64,
                        max_dd_pct: &mut f64,
                        equity_curve: &mut Vec<EquityPoint>,
                        trades: &mut Vec<WalletCopyTrade>,
                        trade_returns: &mut Vec<f64>| {
        let exec_exit_px = if apply_slip {
            if pos.dir > 0 {
                raw_exit_px * (1.0 - slip)
            } else {
                raw_exit_px * (1.0 + slip)
            }
        } else {
            raw_exit_px
        };
        let exit_slip_usd = (exec_exit_px - raw_exit_px).abs() * pos.qty;
        let gross_pnl = (raw_exit_px - pos.raw_entry_px) * pos.qty * f64::from(pos.dir);
        let exit_fee = (exec_exit_px * pos.qty) * fee_rate;
        let total_fees = pos.entry_fee + exit_fee;
        let total_slip = pos.entry_slip_usd + exit_slip_usd;
        let clamped_exit_t = exit_time.max(pos.entry_time);
        let hold_ms = (clamped_exit_t - pos.entry_time).max(0) as f64;
        let funding_usd = if funding_rate_8h > 0.0 && hold_ms > 0.0 {
            pos.notional_usd * funding_rate_8h * (hold_ms / (8.0 * 3_600_000.0))
        } else {
            0.0
        };
        let eq_before = *equity;
        let raw_net = gross_pnl - total_slip - total_fees - funding_usd;
        let net_pnl = raw_net.max(-pos.margin_usd.min(eq_before));
        *equity = (*equity + net_pnl).max(0.0);
        if *equity > *peak_equity {
            *peak_equity = *equity;
        }
        let dd_usd = (*peak_equity - *equity).max(0.0);
        let dd_pct = if *peak_equity > 0.0 {
            (dd_usd / *peak_equity) * 100.0
        } else {
            0.0
        };
        if dd_usd > *max_dd_usd {
            *max_dd_usd = dd_usd;
        }
        if dd_pct > *max_dd_pct {
            *max_dd_pct = dd_pct;
        }
        if eq_before > 0.0 {
            trade_returns.push(net_pnl / eq_before);
        }
        let return_pct = if pos.margin_usd > 0.0 {
            (net_pnl / pos.margin_usd) * 100.0
        } else {
            0.0
        };
        let id = trades.len() + 1;
        trades.push(WalletCopyTrade {
            id,
            coin: pos.coin,
            side: if pos.dir > 0 { "long".into() } else { "short".into() },
            entry_time: pos.entry_time,
            exit_time: clamped_exit_t,
            entry_px: finite(pos.exec_entry_px),
            exit_px: finite(exec_exit_px),
            notional_usd: finite(pos.notional_usd),
            gross_pnl_usd: finite(gross_pnl),
            fees_usd: finite(total_fees),
            slippage_usd: finite(total_slip),
            funding_usd: finite(funding_usd),
            net_pnl_usd: finite(net_pnl),
            return_pct: finite(return_pct),
            exit_reason: exit_reason.to_string(),
            source_wallet: pos.source_wallet,
        });
        equity_curve.push(EquityPoint {
            t: clamped_exit_t,
            equity: finite(*equity),
            drawdown_pct: finite(dd_pct),
            benchmark_equity: bench_eq_at(clamped_exit_t),
        });
    };

    // Helper: advance all open positions over candles up to `up_to_ms` checking Liq -> SL -> TP.
    let advance_positions = |up_to_ms: i64,
                             open_positions: &mut HashMap<String, OpenPos>,
                             stopped_dir: &mut HashMap<String, i8>,
                             equity: &mut f64,
                             peak_equity: &mut f64,
                             max_dd_usd: &mut f64,
                             max_dd_pct: &mut f64,
                             equity_curve: &mut Vec<EquityPoint>,
                             trades: &mut Vec<WalletCopyTrade>,
                             trade_returns: &mut Vec<f64>| {
        let mut triggers: Vec<(i64, String, f64, bool, &'static str)> = Vec::new();
        for (coin, pos) in open_positions.iter_mut() {
            let Some(series) = candles.get(coin) else {
                continue;
            };
            let bar_ms = infer_bar_ms(series);
            let start_idx = series.partition_point(|c| c.t <= pos.last_checked_ms);
            // Only scan completed candles whose close time `c.t + bar_ms <= up_to_ms` so a
            // mid-candle signal exit never looks ahead into future post-exit high/low wicks.
            let end_idx = series.partition_point(|c| c.t.saturating_add(bar_ms) <= up_to_ms);
            if start_idx >= end_idx {
                continue;
            }
            let liq_px = if pos.dir > 0 {
                pos.exec_entry_px * (1.0 - 0.9 / leverage)
            } else {
                pos.exec_entry_px * (1.0 + 0.9 / leverage)
            };
            let sl_px = sl_pct.map(|pct| {
                if pos.dir > 0 {
                    pos.exec_entry_px * (1.0 - pct / 100.0)
                } else {
                    pos.exec_entry_px * (1.0 + pct / 100.0)
                }
            });
            let tp_px = tp_pct.map(|pct| {
                if pos.dir > 0 {
                    pos.exec_entry_px * (1.0 + pct / 100.0)
                } else {
                    pos.exec_entry_px * (1.0 - pct / 100.0)
                }
            });
            for c in &series[start_idx..end_idx] {
                pos.last_checked_ms = c.t;
                let liq_hit = if pos.dir > 0 { c.l <= liq_px } else { c.h >= liq_px };
                if liq_hit {
                    triggers.push((c.t, coin.clone(), liq_px.max(1e-9), false, "liquidation"));
                    break;
                }
                if let Some(sl) = sl_px {
                    let hit = if pos.dir > 0 { c.l <= sl } else { c.h >= sl };
                    if hit {
                        triggers.push((c.t, coin.clone(), sl, true, "stop_loss"));
                        break;
                    }
                }
                if let Some(tp) = tp_px {
                    let hit = if pos.dir > 0 { c.h >= tp } else { c.l <= tp };
                    if hit {
                        triggers.push((c.t, coin.clone(), tp, false, "take_profit"));
                        break;
                    }
                }
            }
        }
        triggers.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        for (t, coin, raw_px, apply_slip, reason) in triggers {
            if let Some(pos) = open_positions.remove(&coin) {
                stopped_dir.insert(coin, pos.dir);
                record_close(
                    pos,
                    t,
                    raw_px,
                    apply_slip,
                    reason,
                    equity,
                    peak_equity,
                    max_dd_usd,
                    max_dd_pct,
                    equity_curve,
                    trades,
                    trade_returns,
                );
            }
        }
    };

    for (_fill_t, wi, fill) in &events {
        let exec_t = fill.time.saturating_add(lag_ms);
        last_known_px.insert(fill.coin.clone(), fill.px);

        advance_positions(
            exec_t,
            &mut open_positions,
            &mut stopped_dir,
            &mut equity,
            &mut peak_equity,
            &mut max_dd_usd,
            &mut max_dd_pct,
            &mut equity_curve,
            &mut trades,
            &mut trade_returns,
        );

        let new_stance = stance_from_fill(fill);
        wallet_stance.insert((*wi, fill.coin.clone()), new_stance);

        // Compute multi-wallet consensus on `fill.coin`.
        let mut long_cnt = 0usize;
        let mut short_cnt = 0usize;
        for w_idx in 0..wallets.len() {
            match wallet_stance.get(&(w_idx, fill.coin.clone())).copied().unwrap_or(0) {
                1 => long_cnt += 1,
                -1 => short_cnt += 1,
                _ => {}
            }
        }
        let raw_dir: i8 = if long_cnt >= req_consensus && long_cnt > short_cnt {
            1
        } else if short_cnt >= req_consensus && short_cnt > long_cnt {
            -1
        } else {
            0
        };
        let target_dir = if inverse { -raw_dir } else { raw_dir };

        // Clear stop-out lock once target direction changes away from the stopped direction.
        if stopped_dir.get(&fill.coin).copied() != Some(target_dir) {
            stopped_dir.remove(&fill.coin);
        }

        let exec_raw_px = resolve_price(candles, &fill.coin, exec_t, lag_ms, fill.px);

        // Close existing position if direction changed or flattened.
        if let Some(cur_dir) = open_positions.get(&fill.coin).map(|p| p.dir) {
            if cur_dir != target_dir {
                if let Some(pos) = open_positions.remove(&fill.coin) {
                    let reason = if target_dir == 0 { "signal_close" } else { "signal_flip" };
                    record_close(
                        pos,
                        exec_t,
                        exec_raw_px,
                        true,
                        reason,
                        &mut equity,
                        &mut peak_equity,
                        &mut max_dd_usd,
                        &mut max_dd_pct,
                        &mut equity_curve,
                        &mut trades,
                        &mut trade_returns,
                    );
                }
            }
        }

        // Open new position if target_dir != 0, not already open, not stop-locked, and free margin remains.
        let locked_margin: f64 = open_positions.values().map(|p| p.margin_usd).sum();
        let free_equity = (equity - locked_margin).max(0.0);
        if target_dir != 0
            && !open_positions.contains_key(&fill.coin)
            && stopped_dir.get(&fill.coin).copied() != Some(target_dir)
            && open_positions.len() < max_positions
            && free_equity > 1.0
        {
            let size_val = if cfg.size_value.is_finite() { cfg.size_value } else { 20.0 };
            let (margin_usd, notional_usd) = match cfg.sizing.as_str() {
                "fixed_usd" => {
                    let max_ntl = free_equity * leverage;
                    if max_ntl < 10.0 {
                        (0.0, 0.0)
                    } else {
                        let ntl = size_val.clamp(10.0, max_ntl);
                        (ntl / leverage, ntl)
                    }
                }
                "proportional" => {
                    let whale_av = wallets[*wi]
                        .account_value
                        .max(fill.usd * 2.0)
                        .max(10_000.0);
                    let whale_pct = (fill.usd / whale_av).clamp(0.01, 1.0);
                    let mult = size_val.clamp(0.05, 10.0);
                    let margin = (free_equity * whale_pct * mult).clamp(1.0, free_equity);
                    (margin, margin * leverage)
                }
                _ => {
                    // fixed_pct (default)
                    let pct = size_val.clamp(1.0, 100.0) / 100.0;
                    let margin = free_equity * pct;
                    (margin, margin * leverage)
                }
            };
            if notional_usd > 0.0 && exec_raw_px > 0.0 {
                let exec_entry_px = if target_dir > 0 {
                    exec_raw_px * (1.0 + slip)
                } else {
                    exec_raw_px * (1.0 - slip)
                };
                let qty = notional_usd / exec_entry_px;
                let entry_slip_usd = (exec_entry_px - exec_raw_px).abs() * qty;
                let entry_fee = notional_usd * fee_rate;
                open_positions.insert(
                    fill.coin.clone(),
                    OpenPos {
                        coin: fill.coin.clone(),
                        dir: target_dir,
                        entry_time: exec_t,
                        last_checked_ms: exec_t,
                        raw_entry_px: exec_raw_px,
                        exec_entry_px,
                        qty,
                        notional_usd,
                        margin_usd,
                        entry_fee,
                        entry_slip_usd,
                        source_wallet: wallets[*wi].wallet.clone(),
                    },
                );
            }
        }
    }

    // End of window: advance open positions through final candles, then mark-to-market close.
    let end_t = events
        .last()
        .map(|e| e.0.saturating_add(lag_ms))
        .into_iter()
        .chain(candles.values().filter_map(|s| s.last().map(|c| c.t)))
        .max()
        .unwrap_or(start_t);

    advance_positions(
        end_t,
        &mut open_positions,
        &mut stopped_dir,
        &mut equity,
        &mut peak_equity,
        &mut max_dd_usd,
        &mut max_dd_pct,
        &mut equity_curve,
        &mut trades,
        &mut trade_returns,
    );

    let mut remaining: Vec<OpenPos> = open_positions.into_values().collect();
    remaining.sort_by(|a, b| a.entry_time.cmp(&b.entry_time).then_with(|| a.coin.cmp(&b.coin)));
    for pos in remaining {
        let mark_px = candles
            .get(&pos.coin)
            .and_then(|s| s.last().map(|c| c.c))
            .or_else(|| last_known_px.get(&pos.coin).copied())
            .unwrap_or(pos.raw_entry_px);
        record_close(
            pos,
            end_t,
            mark_px,
            true,
            "end_of_window",
            &mut equity,
            &mut peak_equity,
            &mut max_dd_usd,
            &mut max_dd_pct,
            &mut equity_curve,
            &mut trades,
            &mut trade_returns,
        );
    }

    // Aggregate summary statistics.
    let total_trades = trades.len();
    let mut winning_trades = 0usize;
    let mut losing_trades = 0usize;
    let mut long_trades = 0usize;
    let mut short_trades = 0usize;
    let mut gross_win = 0.0f64;
    let mut gross_loss = 0.0f64;
    let mut total_fees = 0.0f64;
    let mut total_slip = 0.0f64;
    let mut total_funding = 0.0f64;
    let mut total_hold_ms: i128 = 0;

    let mut coin_map: HashMap<String, (usize, usize, f64, f64)> = HashMap::new();
    for t in &trades {
        if t.side == "long" {
            long_trades += 1;
        } else {
            short_trades += 1;
        }
        if t.net_pnl_usd > 0.0 {
            winning_trades += 1;
            gross_win += t.net_pnl_usd;
        } else if t.net_pnl_usd < 0.0 {
            losing_trades += 1;
            gross_loss += t.net_pnl_usd.abs();
        }
        total_fees += t.fees_usd;
        total_slip += t.slippage_usd;
        total_funding += t.funding_usd;
        total_hold_ms += i128::from(t.exit_time.saturating_sub(t.entry_time).max(0));
        let entry = coin_map.entry(t.coin.clone()).or_insert((0, 0, 0.0, 0.0));
        entry.0 += 1;
        if t.net_pnl_usd > 0.0 {
            entry.1 += 1;
        }
        entry.2 += t.net_pnl_usd;
        entry.3 += t.notional_usd;
    }

    let net_profit_usd = equity - initial_capital;
    let net_profit_pct = if initial_capital > 0.0 {
        (net_profit_usd / initial_capital) * 100.0
    } else {
        0.0
    };
    let win_rate = if total_trades > 0 {
        (winning_trades as f64) / (total_trades as f64)
    } else {
        0.0
    };
    let profit_factor = if gross_loss > 1e-9 {
        (gross_win / gross_loss).min(99.99)
    } else if gross_win > 0.0 {
        99.99
    } else {
        0.0
    };
    let expectancy_usd = if total_trades > 0 {
        net_profit_usd / (total_trades as f64)
    } else {
        0.0
    };
    let avg_win_usd = if winning_trades > 0 {
        gross_win / (winning_trades as f64)
    } else {
        0.0
    };
    let avg_loss_usd = if losing_trades > 0 {
        -(gross_loss / (losing_trades as f64))
    } else {
        0.0
    };
    let avg_hold_ms = if total_trades > 0 {
        (total_hold_ms / (total_trades as i128)) as i64
    } else {
        0
    };

    let (sharpe, sortino) = if trade_returns.len() >= 2 {
        let n = trade_returns.len() as f64;
        let mean = trade_returns.iter().sum::<f64>() / n;
        let var = trade_returns
            .iter()
            .map(|r| (r - mean).powi(2))
            .sum::<f64>()
            / (n - 1.0);
        let std = var.sqrt();
        let down_var = trade_returns
            .iter()
            .filter(|r| **r < 0.0)
            .map(|r| r.powi(2))
            .sum::<f64>()
            / n;
        let down_std = down_var.sqrt();
        let span_days = (end_t.saturating_sub(start_t).max(DAY_MS) as f64) / (DAY_MS as f64);
        let ann = (n * (365.0 / span_days)).sqrt();
        let sh = if std > 1e-12 {
            ((mean / std) * ann).clamp(-20.0, 20.0)
        } else {
            0.0
        };
        let so = if down_std > 1e-12 {
            ((mean / down_std) * ann).clamp(-20.0, 20.0)
        } else if mean > 0.0 {
            20.0
        } else {
            0.0
        };
        (sh, so)
    } else {
        (0.0, 0.0)
    };

    let span_days_all = (end_t.saturating_sub(start_t).max(DAY_MS) as f64) / (DAY_MS as f64);
    let calmar = if total_trades > 0 {
        let ann_ret = net_profit_pct * (365.0 / span_days_all);
        (ann_ret / max_dd_pct.max(0.5)).clamp(-50.0, 50.0)
    } else {
        0.0
    };

    let benchmark_return_pct = match (bench_start_px, bench_series.and_then(|s| resolve_benchmark_price(s, end_t))) {
        (Some(s), Some(e)) if s > 0.0 && e.is_finite() => Some(finite(((e - s) / s) * 100.0)),
        _ => None,
    };
    let (benchmark_max_drawdown_pct, benchmark_sharpe) = bench_series
        .map(|s| compute_benchmark_risk(s, start_t, end_t))
        .unwrap_or((None, None));

    let mut by_coin: Vec<CoinBreakdown> = coin_map
        .into_iter()
        .map(|(coin, (cnt, wins, pnl, vol))| CoinBreakdown {
            coin,
            trades: cnt,
            win_rate: if cnt > 0 { finite((wins as f64) / (cnt as f64)) } else { 0.0 },
            net_pnl_usd: finite(pnl),
            gross_volume_usd: finite(vol),
        })
        .collect();
    by_coin.sort_by(|a, b| {
        b.net_pnl_usd
            .abs()
            .total_cmp(&a.net_pnl_usd.abs())
            .then_with(|| a.coin.cmp(&b.coin))
    });

    if trades.len() > MAX_RETURNED_TRADES {
        let drop_n = trades.len() - MAX_RETURNED_TRADES;
        trades.drain(0..drop_n);
    }

    WalletBacktestResult {
        summary: BacktestSummary {
            initial_capital: finite(initial_capital),
            final_equity: finite(equity),
            net_profit_usd: finite(net_profit_usd),
            net_profit_pct: finite(net_profit_pct),
            max_drawdown_usd: finite(max_dd_usd),
            max_drawdown_pct: finite(max_dd_pct),
            total_trades,
            winning_trades,
            losing_trades,
            long_trades,
            short_trades,
            win_rate: finite(win_rate),
            profit_factor: finite(profit_factor),
            expectancy_usd: finite(expectancy_usd),
            avg_win_usd: finite(avg_win_usd),
            avg_loss_usd: finite(avg_loss_usd),
            sharpe: finite(sharpe),
            sortino: finite(sortino),
            calmar: finite(calmar),
            total_fees_usd: finite(total_fees),
            total_slippage_usd: finite(total_slip),
            total_funding_usd: finite(total_funding),
            avg_hold_ms,
            benchmark_coin,
            benchmark_return_pct,
            benchmark_max_drawdown_pct,
            benchmark_sharpe,
        },
        equity_curve: downsample_equity(equity_curve, MAX_EQUITY_POINTS),
        by_coin,
        trades,
    }
}

/// Computes buy-and-hold max drawdown % and annualized Sharpe over `[start_t, end_t]`.
fn compute_benchmark_risk(series: &[CandlePoint], start_t: i64, end_t: i64) -> (Option<f64>, Option<f64>) {
    let pts: Vec<f64> = series
        .iter()
        .filter(|c| c.t >= start_t && c.t <= end_t && c.c.is_finite() && c.c > 0.0)
        .map(|c| c.c)
        .collect();
    if pts.len() < 2 {
        return (None, None);
    }
    let mut peak = pts[0];
    let mut max_dd = 0.0f64;
    let mut rets = Vec::with_capacity(pts.len() - 1);
    for w in pts.windows(2) {
        let prev = w[0];
        let cur = w[1];
        if cur > peak {
            peak = cur;
        }
        let dd = ((peak - cur).max(0.0) / peak) * 100.0;
        if dd > max_dd {
            max_dd = dd;
        }
        rets.push((cur - prev) / prev);
    }
    let span_days = (end_t.saturating_sub(start_t).max(DAY_MS) as f64) / (DAY_MS as f64);
    let n = rets.len() as f64;
    let mean = rets.iter().sum::<f64>() / n;
    let var = if rets.len() >= 2 {
        rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0)
    } else {
        0.0
    };
    let std = var.sqrt();
    let sharpe = if std > 1e-12 {
        Some(((mean / std) * (n * (365.0 / span_days)).sqrt()).clamp(-20.0, 20.0))
    } else {
        Some(0.0)
    };
    (Some(finite(max_dd)), sharpe.map(finite))
}

// ---------------------------------------------------------------- Cached Fetcher Service

type TimedCache<T> = Mutex<HashMap<(String, u32), (Instant, Vec<T>)>>;
type InflightMap = Mutex<HashMap<(String, u32), Arc<tokio::sync::Mutex<()>>>>;

pub struct WalletBacktestService {
    http: reqwest::Client,
    fills_cache: TimedCache<WalletFill>,
    candles_cache: TimedCache<CandlePoint>,
    fills_inflight: InflightMap,
    candles_inflight: InflightMap,
}

impl WalletBacktestService {
    pub fn new(doh: &Arc<Doh>) -> Arc<Self> {
        let http = reqwest::Client::builder()
            .dns_resolver(doh.resolver())
            .timeout(HTTP_TIMEOUT)
            .user_agent("tradoor-terminal/1.0")
            .build()
            .unwrap_or_default();
        Arc::new(Self {
            http,
            fills_cache: Mutex::new(HashMap::new()),
            candles_cache: Mutex::new(HashMap::new()),
            fills_inflight: Mutex::new(HashMap::new()),
            candles_inflight: Mutex::new(HashMap::new()),
        })
    }

    fn inflight_lock(map: &InflightMap, key: &(String, u32)) -> Arc<tokio::sync::Mutex<()>> {
        let Ok(mut guard) = map.lock() else {
            return Arc::new(tokio::sync::Mutex::new(()));
        };
        if guard.len() > MAX_CACHE_ENTRIES * 2 {
            guard.retain(|_, v| Arc::strong_count(v) > 1);
        }
        guard
            .entry(key.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub async fn fetch_wallet_fills(&self, raw_addr: &str, days: u32) -> anyhow::Result<Vec<WalletFill>> {
        let addr = normalize_wallet(raw_addr)
            .ok_or_else(|| anyhow::anyhow!("invalid Hyperliquid 0x wallet address"))?;
        let days = days.clamp(1, 90);
        let key = (addr.clone(), days);
        if let Ok(cache) = self.fills_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < CACHE_TTL
        {
            return Ok(rows.clone());
        }
        let gate = Self::inflight_lock(&self.fills_inflight, &key);
        let _singleflight = gate.lock().await;
        if let Ok(cache) = self.fills_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < CACHE_TTL
        {
            return Ok(rows.clone());
        }

        let to_ms = now_ms();
        let from_ms = to_ms - i64::from(days) * DAY_MS;
        let mut cursor_start = from_ms;
        let mut collected: Vec<WalletFill> = Vec::new();

        for page in 0..MAX_FILL_PAGES {
            if page > 0 {
                sleep(Duration::from_millis(250)).await;
            }
            let body = json!({
                "type": "userFillsByTime",
                "user": addr,
                "startTime": cursor_start,
                "endTime": to_ms,
                "aggregateByTime": true,
            });
            let resp = self
                .http
                .post(HL_INFO_URL)
                .header("content-type", "application/json")
                .body(body.to_string())
                .send()
                .await?;
            let status = resp.status();
            if !status.is_success() {
                anyhow::bail!("Hyperliquid fills request returned HTTP {status}");
            }
            let bytes = resp.bytes().await?;
            let val: Value = serde_json::from_slice(&bytes)?;
            let raw_len = val.as_array().map_or(0, Vec::len);
            let parsed = parse_hl_user_fills(&val, cursor_start, to_ms);
            let last_t = parsed.last().map(|f| f.time);
            collected.extend(parsed);
            if collected.len() >= MAX_FILLS_PER_WALLET || raw_len < 1_900 {
                break;
            }
            match last_t {
                Some(t) if t > cursor_start && t < to_ms => cursor_start = t + 1,
                _ => break,
            }
        }

        sort_and_dedup_fills(&mut collected);
        if collected.len() > MAX_FILLS_PER_WALLET {
            let drop_n = collected.len() - MAX_FILLS_PER_WALLET;
            collected.drain(0..drop_n);
        }

        if let Ok(mut cache) = self.fills_cache.lock() {
            if cache.len() >= MAX_CACHE_ENTRIES {
                cache.retain(|_, (at, _)| at.elapsed() < CACHE_TTL);
                if cache.len() >= MAX_CACHE_ENTRIES
                    && let Some(oldest) = cache.iter().min_by_key(|(_, (at, _))| *at).map(|(k, _)| k.clone())
                {
                    cache.remove(&oldest);
                }
            }
            cache.insert(key, (Instant::now(), collected.clone()));
        }
        Ok(collected)
    }

    fn insert_fills_cache(&self, key: (String, u32), collected: Vec<WalletFill>) {
        if let Ok(mut cache) = self.fills_cache.lock() {
            if cache.len() >= MAX_CACHE_ENTRIES {
                cache.retain(|_, (at, _)| at.elapsed() < CACHE_TTL);
                if cache.len() >= MAX_CACHE_ENTRIES
                    && let Some(oldest) = cache
                        .iter()
                        .min_by_key(|(_, (at, _))| *at)
                        .map(|(k, _)| k.clone())
                {
                    cache.remove(&oldest);
                }
            }
            cache.insert(key, (Instant::now(), collected));
        }
    }

    /// Fetch historical GMX v2 Arbitrum + Avalanche `tradeActions` (`PositionIncrease` / `PositionDecrease`)
    /// and normalize them into chronological `WalletFill` entries for the Strategy Tester.
    pub async fn fetch_gmx_wallet_fills(&self, raw_addr: &str, days: u32) -> anyhow::Result<Vec<WalletFill>> {
        let addr = normalize_wallet(raw_addr).ok_or_else(|| anyhow::anyhow!("invalid 0x wallet address"))?;
        let days = days.clamp(1, 90);
        let key = (format!("gmx:{addr}"), days);
        if let Ok(cache) = self.fills_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < CACHE_TTL
        {
            return Ok(rows.clone());
        }
        let gate = Self::inflight_lock(&self.fills_inflight, &key);
        let _singleflight = gate.lock().await;
        if let Ok(cache) = self.fills_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < CACHE_TTL
        {
            return Ok(rows.clone());
        }
        let to_ms = now_ms();
        let from_ms = to_ms - i64::from(days) * DAY_MS;
        let from_sec = (from_ms / 1_000).max(0);
        let checksummed = eip55_checksum(&addr);
        let q = format!(
            "{{ tradeActions(limit: 400, orderBy: timestamp_DESC, where: {{ account_in: [\"{checksummed}\", \"{addr}\"], timestamp_gte: {from_sec}, eventName_in: [\"PositionIncrease\", \"PositionDecrease\"] }}) {{ eventName marketAddress isLong sizeDeltaUsd executionPrice basePnlUsd timestamp }} }}"
        );
        let body = json!({ "query": q }).to_string();
        let post_gql = |url: &'static str, payload: String| async move {
            let resp = self
                .http
                .post(url)
                .header("content-type", "application/json")
                .header("accept-encoding", "gzip")
                .body(payload)
                .send()
                .await?;
            if !resp.status().is_success() {
                anyhow::bail!("GMX Subsquid HTTP {}", resp.status());
            }
            if resp.content_length().is_some_and(|n| n > 4 * 1024 * 1024) {
                anyhow::bail!("GMX Subsquid payload exceeds 4 MiB cap");
            }
            let bytes = resp.bytes().await?;
            decode_json_bytes(&bytes)
        };
        let (arb, avax) = tokio::join!(post_gql(GMX_ARB_URL, body.clone()), post_gql(GMX_AVAX_URL, body));
        if arb.is_err() && avax.is_err() {
            let err_msg = arb.err().map(|e| e.to_string()).unwrap_or_else(|| "upstream failed".into());
            anyhow::bail!("GMX Subsquid unavailable on both Arbitrum and Avalanche: {err_msg}");
        }
        let mut collected = Vec::new();
        if let Ok(res) = arb {
            collected.extend(parse_gmx_trade_actions(&res, from_ms, 0));
        }
        if let Ok(res) = avax {
            collected.extend(parse_gmx_trade_actions(&res, from_ms, 500_000));
        }
        sort_and_dedup_fills(&mut collected);
        self.insert_fills_cache(key, collected.clone());
        Ok(collected)
    }

    /// Fetch historical Drift perpetual trades (`/user/{pubkey}/trades`) and normalize them into
    /// chronological `WalletFill` entries for the Strategy Tester.
    pub async fn fetch_drift_wallet_fills(&self, raw_pubkey: &str, days: u32) -> anyhow::Result<Vec<WalletFill>> {
        let pubkey = raw_pubkey.trim();
        if !valid_solana_pubkey(pubkey) {
            anyhow::bail!("invalid Solana base58 pubkey for Drift");
        }
        let days = days.clamp(1, 90);
        let key = (format!("drift:{pubkey}"), days);
        if let Ok(cache) = self.fills_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < CACHE_TTL
        {
            return Ok(rows.clone());
        }
        let gate = Self::inflight_lock(&self.fills_inflight, &key);
        let _singleflight = gate.lock().await;
        if let Ok(cache) = self.fills_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < CACHE_TTL
        {
            return Ok(rows.clone());
        }
        let to_ms = now_ms();
        let from_ms = to_ms - i64::from(days) * DAY_MS;
        let url = format!("{DRIFT_REST}/user/{pubkey}/trades?limit=200");
        let resp = self
            .http
            .get(&url)
            .header("accept-encoding", "gzip")
            .send()
            .await?;
        if !resp.status().is_success() {
            anyhow::bail!("Drift trades HTTP {}", resp.status());
        }
        if resp.content_length().is_some_and(|n| n > 4 * 1024 * 1024) {
            anyhow::bail!("Drift trades payload exceeds 4 MiB cap");
        }
        let bytes = resp.bytes().await?;
        let val = decode_json_bytes(&bytes)?;
        let mut collected = parse_drift_user_trades_to_fills(&val, pubkey, from_ms);
        sort_and_dedup_fills(&mut collected);
        self.insert_fills_cache(key, collected.clone());
        Ok(collected)
    }

    pub async fn fetch_candles(&self, coin: &str, days: u32) -> anyhow::Result<Vec<CandlePoint>> {
        self.fetch_candles_with_ttl(coin, days, CACHE_TTL).await
    }

    pub async fn fetch_candles_with_ttl(
        &self,
        coin: &str,
        days: u32,
        ttl: Duration,
    ) -> anyhow::Result<Vec<CandlePoint>> {
        let canon = canonical_coin(coin);
        let days = days.clamp(1, 90);
        let key = (canon.clone(), days);
        if let Ok(cache) = self.candles_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < ttl
        {
            return Ok(rows.clone());
        }
        let gate = Self::inflight_lock(&self.candles_inflight, &key);
        let _singleflight = gate.lock().await;
        if let Ok(cache) = self.candles_cache.lock()
            && let Some((at, rows)) = cache.get(&key)
            && at.elapsed() < ttl
        {
            return Ok(rows.clone());
        }

        let to_ms = now_ms();
        let from_ms = to_ms - i64::from(days) * DAY_MS;
        let interval = if days <= 14 { "15m" } else { "1h" };
        let body = json!({
            "type": "candleSnapshot",
            "req": {
                "coin": hl_coin_name(&canon),
                "interval": interval,
                "startTime": from_ms,
                "endTime": to_ms,
            }
        });
        let resp = self
            .http
            .post(HL_INFO_URL)
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            anyhow::bail!("Hyperliquid candleSnapshot({canon}) returned HTTP {status}");
        }
        let bytes = resp.bytes().await?;
        let val: Value = serde_json::from_slice(&bytes)?;
        let parsed = parse_hl_candles(&val);
        if let Ok(mut cache) = self.candles_cache.lock() {
            if cache.len() >= MAX_CACHE_ENTRIES {
                cache.retain(|_, (at, _)| at.elapsed() < CACHE_TTL);
                if cache.len() >= MAX_CACHE_ENTRIES {
                    if let Some(oldest) = cache.iter().min_by_key(|(_, (at, _))| *at).map(|(k, _)| k.clone()) {
                        cache.remove(&oldest);
                    }
                }
            }
            cache.insert(key, (Instant::now(), parsed.clone()));
        }
        Ok(parsed)
    }
}

// ---------------------------------------------------------------- HTTP Handlers

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletFillsQuery {
    pub days: Option<u32>,
    pub coin: Option<String>,
}

/// `GET /api/whales/wallets/{address}/fills?days=30&coin=`
pub async fn get_wallet_fills(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(raw_addr): Path<String>,
    Query(q): Query<WalletFillsQuery>,
) -> ApiResult<Json<Value>> {
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(limits::WALLET_BACKTEST, &client_key)
        || !state.limits.take(limits::WALLET_BACKTEST_GLOBAL, "global")
    {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many wallet fill requests; wait a moment".into(),
        ));
    }
    let Some(wallet) = normalize_wallet(&raw_addr) else {
        return Err(ApiError::bad_request("wallet must be a valid 0x EVM address"));
    };
    let days = q.days.unwrap_or(30).clamp(1, 90);
    let to_ms = now_ms();
    let from_ms = to_ms - i64::from(days) * DAY_MS;
    let mut fills = state.wallet_backtest.fetch_wallet_fills(&wallet, days).await?;
    if let Some(c) = q.coin.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let canon = canonical_coin(c);
        fills.retain(|f| f.coin == canon);
    }
    Ok(Json(json!({
        "wallet": wallet,
        "days": days,
        "fromMs": from_ms,
        "toMs": to_ms,
        "count": fills.len(),
        "fills": fills,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacktestRequest {
    #[serde(default)]
    pub wallets: Vec<String>,
    /// Execution venue for fill retrieval: `"hyperliquid-perp"` (default), `"gmx-perp"`, or `"drift-perp"`.
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub cohort: Option<String>,
    #[serde(default)]
    pub cohort_coin: Option<String>,
    pub days: Option<u32>,
    #[serde(default)]
    pub config: BacktestConfig,
    /// When true (default), includes raw fills & compact candles so the browser can
    /// tweak SL/TP/lag/leverage/consensus instantaneously without re-hitting Hyperliquid.
    #[serde(default = "default_include_raw")]
    pub include_raw: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LeadLagCopyability {
    pub score: f64,
    pub label: &'static str,
    pub net_pct_0m: f64,
    pub net_pct_1m: f64,
    pub net_pct_5m: f64,
    pub retention_5m_pct: f64,
    pub avg_hold_ms: i64,
    pub hft_warning: bool,
}

/// Evaluates how well a basket's historical edge survives +1m and +5m execution lag using the
/// already-fetched candle series (zero extra network requests).
pub fn evaluate_lead_lag_copyability(
    series: &[WalletFillSeries],
    candles: &HashMap<String, Vec<CandlePoint>>,
    base_cfg: &BacktestConfig,
) -> LeadLagCopyability {
    let run_at_lag = |lag_ms: i64| -> WalletBacktestResult {
        let mut c = base_cfg.clone();
        c.lag_ms = lag_ms;
        simulate_wallet_copy(series, candles, &c)
    };
    let r0 = run_at_lag(0);
    let r1 = run_at_lag(60_000);
    let r5 = run_at_lag(300_000);
    let p0 = r0.summary.net_profit_pct;
    let p1 = r1.summary.net_profit_pct;
    let p5 = r5.summary.net_profit_pct;
    let avg_hold_ms = r0.summary.avg_hold_ms;

    if r0.summary.total_trades == 0 {
        return LeadLagCopyability {
            score: 0.0,
            label: "No trades",
            net_pct_0m: 0.0,
            net_pct_1m: 0.0,
            net_pct_5m: 0.0,
            retention_5m_pct: 0.0,
            avg_hold_ms: 0,
            hft_warning: false,
        };
    }

    let retention = if p0 > 0.5 && p5 > 0.0 {
        ((p5 / p0) * 100.0).clamp(0.0, 150.0)
    } else if p0 > 0.5 {
        0.0
    } else if p5 > 0.5 {
        100.0
    } else {
        0.0
    };
    let hold_min = (avg_hold_ms as f64) / 60_000.0;
    let hft_warning = hold_min < 15.0 || (p0 > 1.0 && retention < 35.0);

    // Score: blend of 5m edge retention (55%), hold duration comfort (25%), and positive 5m return (20%).
    let ret_pts = (retention.clamp(0.0, 100.0) / 100.0) * 55.0;
    let hold_pts = ((hold_min / 120.0).clamp(0.0, 1.0)) * 25.0;
    let prof_pts = if p5 > 0.0 {
        ((p5 / (p5 + 5.0)) * 20.0).clamp(0.0, 20.0)
    } else {
        0.0
    };
    let score = ((ret_pts + hold_pts + prof_pts).clamp(0.0, 100.0) * 10.0).round() / 10.0;
    let label = if hft_warning || score < 40.0 {
        "Low (Lag-Sensitive)"
    } else if score >= 70.0 && p5 > 0.5 {
        "High (Copyable)"
    } else {
        "Moderate"
    };
    LeadLagCopyability {
        score,
        label,
        net_pct_0m: finite(p0),
        net_pct_1m: finite(p1),
        net_pct_5m: finite(p5),
        retention_5m_pct: (retention * 10.0).round() / 10.0,
        avg_hold_ms,
        hft_warning,
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WalkForwardPeriod {
    pub index: usize,
    pub from_ms: i64,
    pub to_ms: i64,
    pub trades: usize,
    pub net_profit_pct: f64,
    pub max_drawdown_pct: f64,
    pub sharpe: f64,
    pub calmar: f64,
    pub total_costs_usd: f64,
    pub benchmark_return_pct: Option<f64>,
    pub benchmark_max_drawdown_pct: Option<f64>,
    pub beat_benchmark_risk_adj: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WalkForwardGate {
    pub id: &'static str,
    pub label: &'static str,
    pub passed: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WalkForwardExam {
    pub passed: bool,
    /// `"PASS" | "WARN" | "REFUSE"`
    pub verdict: &'static str,
    pub active_periods: usize,
    pub positive_periods: usize,
    pub total_periods: usize,
    pub gates: Vec<WalkForwardGate>,
    pub refuse_reasons: Vec<String>,
    pub periods: Vec<WalkForwardPeriod>,
}

/// Evaluates realistic out-of-sample Walk-Forward Quant Exam gates across rolling non-overlapping
/// chronological windows (zero future peeking, deducting fees + slippage + funding).
/// Replaces unrealistic "beat buy-and-hold in every period" with positive out-of-sample expectancy,
/// sample size, window consistency, risk-adjusted benchmark outperformance (lower DD OR higher Sharpe/Calmar),
/// and +1m lag survival.
pub fn evaluate_walk_forward_exam(
    series: &[WalletFillSeries],
    candles: &HashMap<String, Vec<CandlePoint>>,
    base_cfg: &BacktestConfig,
    full_result: &WalletBacktestResult,
    copyability: &LeadLagCopyability,
    gates_cfg: &crate::trading_policy::QuantExamGates,
) -> WalkForwardExam {
    let coin_filter: HashSet<String> = base_cfg
        .coins
        .iter()
        .map(|c| canonical_coin(c))
        .filter(|c| !c.is_empty())
        .collect();
    let lag_ms = base_cfg.lag_ms.clamp(0, 3_600_000);

    let mut min_t = i64::MAX;
    let mut max_t = i64::MIN;
    for s in series {
        for f in &s.fills {
            if !coin_filter.is_empty() && !coin_filter.contains(&f.coin) {
                continue;
            }
            if f.time < min_t {
                min_t = f.time;
            }
            if f.time > max_t {
                max_t = f.time;
            }
        }
    }
    if min_t == i64::MAX || max_t <= min_t {
        for (coin, pts) in candles {
            if !coin_filter.is_empty() && !coin_filter.contains(coin) {
                continue;
            }
            if let Some(first) = pts.first() {
                min_t = min_t.min(first.t);
            }
            if let Some(last) = pts.last() {
                max_t = max_t.max(last.t);
            }
        }
    }
    let span_ms = if max_t > min_t { max_t - min_t } else { 0 };
    let num_periods: usize = if span_ms >= 20 * DAY_MS {
        4
    } else if span_ms >= 6 * DAY_MS {
        3
    } else if span_ms > 0 {
        2
    } else {
        0
    };

    let mut periods = Vec::with_capacity(num_periods);
    if num_periods > 0 {
        let step = (span_ms / (num_periods as i64)).max(1);
        for i in 0..num_periods {
            let p_start = min_t.saturating_add((i as i64).saturating_mul(step));
            let p_end = if i + 1 == num_periods {
                max_t.saturating_add(1)
            } else {
                min_t.saturating_add(((i + 1) as i64).saturating_mul(step))
            };
            let win_series: Vec<WalletFillSeries> = series
                .iter()
                .map(|ws| {
                    // Strip leading orphan `Close *` fills per coin so closing a prior-window position
                    // never invents a phantom new entry inside this rolling window.
                    let mut opened_coins: HashSet<String> = HashSet::new();
                    let mut fills = Vec::new();
                    for f in &ws.fills {
                        if f.time < p_start || f.time.saturating_add(lag_ms) >= p_end {
                            continue;
                        }
                        if !coin_filter.is_empty() && !coin_filter.contains(&f.coin) {
                            continue;
                        }
                        let is_close = f.dir.to_ascii_lowercase().starts_with("close");
                        if is_close && !opened_coins.contains(&f.coin) {
                            continue;
                        }
                        if !is_close {
                            opened_coins.insert(f.coin.clone());
                        }
                        fills.push(f.clone());
                    }
                    WalletFillSeries {
                        wallet: ws.wallet.clone(),
                        label: ws.label.clone(),
                        account_value: ws.account_value,
                        fills,
                    }
                })
                .collect();
            // Strictly slice candles whose close (`c.t + bar_ms`) occurs at or before `p_end` (zero future lookahead).
            let mut win_candles: HashMap<String, Vec<CandlePoint>> = HashMap::new();
            for (coin, pts) in candles {
                let bar_ms = infer_bar_ms(pts);
                let sliced: Vec<CandlePoint> = pts
                    .iter()
                    .filter(|c| c.t >= p_start.saturating_sub(3_600_000) && c.t.saturating_add(bar_ms) <= p_end)
                    .cloned()
                    .collect();
                if !sliced.is_empty() {
                    win_candles.insert(coin.clone(), sliced);
                }
            }
            let r = simulate_wallet_copy(&win_series, &win_candles, base_cfg);
            let s = &r.summary;
            let beat_risk_adj = match (s.benchmark_return_pct, s.benchmark_max_drawdown_pct, s.benchmark_sharpe) {
                (Some(bret), Some(bdd), Some(bsh)) => {
                    s.total_trades > 0
                        && s.net_profit_pct > 0.0
                        && ((s.max_drawdown_pct < bdd && (s.net_profit_pct >= 0.5 || s.net_profit_pct >= bret))
                            || s.sharpe > bsh
                            || s.net_profit_pct >= bret)
                }
                (Some(bret), _, _) => s.total_trades > 0 && s.net_profit_pct > 0.0 && s.net_profit_pct >= bret,
                _ => s.total_trades > 0 && s.net_profit_pct > 0.0,
            };
            periods.push(WalkForwardPeriod {
                index: i + 1,
                from_ms: p_start,
                to_ms: p_end.saturating_sub(1),
                trades: s.total_trades,
                net_profit_pct: finite(s.net_profit_pct),
                max_drawdown_pct: finite(s.max_drawdown_pct),
                sharpe: finite(s.sharpe),
                calmar: finite(s.calmar),
                total_costs_usd: finite(s.total_fees_usd + s.total_slippage_usd + s.total_funding_usd),
                benchmark_return_pct: s.benchmark_return_pct,
                benchmark_max_drawdown_pct: s.benchmark_max_drawdown_pct,
                beat_benchmark_risk_adj: beat_risk_adj,
            });
        }
    }

    let active_periods = periods.iter().filter(|p| p.trades > 0).count();
    let positive_periods = periods
        .iter()
        .filter(|p| p.trades > 0 && p.net_profit_pct > 0.0)
        .count();
    let pos_ratio = if active_periods > 0 {
        (positive_periods as f64) / (active_periods as f64)
    } else {
        0.0
    };

    let sum = &full_result.summary;
    let total_costs = sum.total_fees_usd + sum.total_slippage_usd + sum.total_funding_usd;
    let sample_ok = sum.total_trades >= gates_cfg.min_total_trades && active_periods >= gates_cfg.min_active_periods;
    let expectancy_ok = sum.total_trades > 0 && sum.net_profit_pct > 0.0 && sum.expectancy_usd > 0.0;
    let consistency_ok = active_periods >= gates_cfg.min_active_periods && pos_ratio >= gates_cfg.min_positive_period_ratio;
    let dd_ok = sum.max_drawdown_pct <= gates_cfg.max_drawdown_pct;
    let bench_edge_ok = if !gates_cfg.require_benchmark_risk_edge {
        dd_ok
    } else if !dd_ok || sum.net_profit_pct <= 0.0 {
        false
    } else {
        match (sum.benchmark_return_pct, sum.benchmark_max_drawdown_pct, sum.benchmark_sharpe) {
            (Some(bret), Some(bdd), Some(bsh)) => {
                (sum.max_drawdown_pct < bdd && (sum.net_profit_pct >= 0.5 || sum.net_profit_pct >= bret))
                    || sum.sharpe > bsh
                    || (sum.net_profit_pct > bret && sum.max_drawdown_pct <= bdd + 2.0)
            }
            (Some(bret), _, _) => sum.net_profit_pct >= bret || (sum.net_profit_pct >= 0.5 && sum.max_drawdown_pct <= gates_cfg.max_drawdown_pct * 0.5),
            _ => dd_ok,
        }
    };
    let lag_ok = sum.total_trades > 0
        && !copyability.hft_warning
        && copyability.net_pct_1m >= gates_cfg.min_lag_1m_net_pct;

    let bench_detail = match (sum.benchmark_return_pct, sum.benchmark_max_drawdown_pct, sum.benchmark_sharpe) {
        (Some(bret), Some(bdd), Some(bsh)) => format!(
            "Strat {:+.1}% / DD {:.1}% / Sh {:.2} vs B&H {:+.1}% / DD {:.1}% / Sh {:.2}",
            sum.net_profit_pct, sum.max_drawdown_pct, sum.sharpe, bret, bdd, bsh
        ),
        (Some(bret), _, _) => format!(
            "Strat {:+.1}% / DD {:.1}% vs B&H {:+.1}% (max DD cap {:.0}%)",
            sum.net_profit_pct, sum.max_drawdown_pct, bret, gates_cfg.max_drawdown_pct
        ),
        _ => format!(
            "DD {:.1}% (max {:.0}%), Calmar {:.2}",
            sum.max_drawdown_pct, gates_cfg.max_drawdown_pct, sum.calmar
        ),
    };

    let gates = vec![
        WalkForwardGate {
            id: "sample_size",
            label: "Sample & Windows",
            passed: sample_ok,
            detail: format!(
                "{}/{} trades across {}/{} active windows",
                sum.total_trades, gates_cfg.min_total_trades, active_periods, gates_cfg.min_active_periods
            ),
        },
        WalkForwardGate {
            id: "positive_expectancy",
            label: "Net Expectancy (Post-Cost)",
            passed: expectancy_ok,
            detail: format!(
                "{:+.2}% net (${:+.2}/trade after ${:.2} fees+slip+funding)",
                sum.net_profit_pct, sum.expectancy_usd, total_costs
            ),
        },
        WalkForwardGate {
            id: "period_consistency",
            label: "Rolling Window Consistency",
            passed: consistency_ok,
            detail: format!(
                "{positive_periods}/{active_periods} active windows positive ({:.0}% vs {:.0}% min)",
                pos_ratio * 100.0,
                gates_cfg.min_positive_period_ratio * 100.0
            ),
        },
        WalkForwardGate {
            id: "benchmark_risk_edge",
            label: "Risk-Adjusted vs Benchmark",
            passed: bench_edge_ok,
            detail: bench_detail,
        },
        WalkForwardGate {
            id: "copyability_lag",
            label: "+1m Lag Survival",
            passed: lag_ok,
            detail: format!(
                "+1m {:+.2}%, +5m {:+.2}% ({})",
                copyability.net_pct_1m, copyability.net_pct_5m, copyability.label
            ),
        },
    ];

    let refuse_reasons: Vec<String> = gates
        .iter()
        .filter(|g| !g.passed)
        .map(|g| format!("{}: {}", g.label, g.detail))
        .collect();

    let critical_ok = sample_ok && expectancy_ok && dd_ok && bench_edge_ok && lag_ok;
    let all_passed = critical_ok && consistency_ok;
    let verdict = if all_passed {
        "PASS"
    } else if critical_ok && refuse_reasons.len() <= 1 {
        "WARN"
    } else {
        "REFUSE"
    };

    WalkForwardExam {
        passed: all_passed,
        verdict,
        active_periods,
        positive_periods,
        total_periods: periods.len(),
        gates,
        refuse_reasons,
        periods,
    }
}

/// Parse GMX v2 Subsquid `tradeActions` JSON into chronological `WalletFill` entries.
pub fn parse_gmx_trade_actions(body: &Value, from_ms: i64, chain_offset: u64) -> Vec<WalletFill> {
    let Some(actions) = body.pointer("/data/tradeActions").and_then(Value::as_array) else {
        return Vec::new();
    };
    // Subsquid returns `timestamp_DESC`, so reverse before stable sorting to preserve within-second execution order.
    let mut ordered: Vec<&Value> = actions.iter().rev().collect();
    ordered.sort_by_key(|a| a.get("timestamp").and_then(val_i64).unwrap_or(0));

    // GMX v2 tracks position size in constant entry-basis USD (`sizeInUsd`), so opening $500K and
    // later closing $500K at a higher/lower execution price closes 100% of the position cleanly.
    let mut pos_usd_by_coin: HashMap<String, f64> = HashMap::new();
    let mut out = Vec::new();
    for (idx, a) in ordered.into_iter().enumerate() {
        let ts_sec = a.get("timestamp").and_then(val_i64).unwrap_or(0);
        let time = ts_sec.saturating_mul(1_000);
        if time < from_ms {
            continue;
        }
        let Some(market) = a.get("marketAddress").and_then(Value::as_str) else { continue };
        // Skip pools with unknown token decimals so executionPrice is never mis-scaled by 10^10+.
        let Some((coin, tok_dec)) = gmx_known_pool(market) else { continue };
        let is_long = a.get("isLong").and_then(Value::as_bool).unwrap_or(true);
        let ev_name = a.get("eventName").and_then(Value::as_str).unwrap_or("");
        let is_inc = ev_name == "PositionIncrease";
        let is_dec = ev_name == "PositionDecrease";
        if !is_inc && !is_dec {
            continue;
        }
        let usd = a.get("sizeDeltaUsd").and_then(|v| parse_scaled_f64(v, 30)).map(f64::abs).unwrap_or(0.0);
        let px = a
            .get("executionPrice")
            .and_then(|v| parse_scaled_f64(v, 30 - tok_dec))
            .unwrap_or(0.0);
        if !(usd > 10.0 && px > 0.0 && px.is_finite()) {
            continue;
        }
        let start_usd = *pos_usd_by_coin.get(&coin).unwrap_or(&0.0);
        let delta_usd = match (is_long, is_inc) {
            (true, true) => usd,
            (true, false) => -usd,
            (false, true) => -usd,
            (false, false) => usd,
        };
        let end_usd_raw = start_usd + delta_usd;
        // A PositionDecrease closing a pre-window open (start_usd == 0.0) or crossing zero clamps to 0.0 (flat),
        // never inventing a phantom opposite-side position.
        let end_usd = if end_usd_raw.abs() < 10.0
            || (is_dec && (start_usd == 0.0 || end_usd_raw.signum() != start_usd.signum()))
        {
            0.0
        } else {
            end_usd_raw
        };
        pos_usd_by_coin.insert(coin.clone(), end_usd);
        let sz = usd / px;
        let start_pos = start_usd / px;
        let end_pos = end_usd / px;
        let side = if delta_usd >= 0.0 { "buy" } else { "sell" };
        let dir = match (is_long, is_inc) {
            (true, true) => "Open Long",
            (true, false) => "Close Long",
            (false, true) => "Open Short",
            (false, false) => "Close Short",
        };
        let closed_pnl = a.get("basePnlUsd").and_then(|v| parse_scaled_f64(v, 30)).unwrap_or(0.0);
        out.push(WalletFill {
            time,
            coin,
            side: side.to_string(),
            dir: dir.to_string(),
            px,
            sz,
            usd,
            start_position: start_pos,
            end_position: end_pos,
            closed_pnl,
            fee: usd * 0.0007,
            tid: Some((ts_sec.max(0) as u64).saturating_mul(1_000_000) + chain_offset + idx as u64),
        });
    }
    out
}

/// Parse Drift Velocity `/user/{pubkey}/trades` response into chronological `WalletFill` entries.
pub fn parse_drift_user_trades_to_fills(body: &Value, wallet: &str, from_ms: i64) -> Vec<WalletFill> {
    let Some(records) = body.get("records").and_then(Value::as_array) else {
        return Vec::new();
    };
    // Drift returns newest-first records; reverse before stable sorting so same-second fills stay chronological.
    let mut ordered: Vec<&Value> = records.iter().rev().collect();
    ordered.sort_by_key(|r| r.get("ts").and_then(val_i64).unwrap_or(0));

    let mut out = Vec::new();
    for (idx, r) in ordered.into_iter().enumerate() {
        let ts_sec = r.get("ts").and_then(val_i64).unwrap_or(0);
        let time = ts_sec.saturating_mul(1_000);
        if time < from_ms {
            continue;
        }
        let Some(sym) = r.get("symbol").and_then(Value::as_str) else { continue };
        let coin_raw = sym.trim().to_ascii_uppercase();
        let coin = coin_raw.strip_suffix("-PERP").unwrap_or(&coin_raw).to_string();
        let is_taker = r.get("taker").and_then(Value::as_str) == Some(wallet);
        let is_maker = r.get("maker").and_then(Value::as_str) == Some(wallet);
        let (start_pos, dir_str) = if is_taker {
            (
                r.get("takerExistingBaseAssetAmount").and_then(dex_parse_f64).unwrap_or(0.0),
                r.get("takerOrderDirection").and_then(Value::as_str).unwrap_or(""),
            )
        } else if is_maker {
            (
                r.get("makerExistingBaseAssetAmount").and_then(dex_parse_f64).unwrap_or(0.0),
                r.get("makerOrderDirection").and_then(Value::as_str).unwrap_or(""),
            )
        } else {
            continue;
        };
        let is_buy = if dir_str.eq_ignore_ascii_case("long") {
            true
        } else if dir_str.eq_ignore_ascii_case("short") {
            false
        } else {
            continue;
        };
        let sz = r.get("baseAssetAmountFilled").and_then(dex_parse_f64).map(f64::abs).unwrap_or(0.0);
        let usd = r.get("quoteAssetAmountFilled").and_then(dex_parse_f64).map(f64::abs).unwrap_or(0.0);
        let oracle = r.get("oraclePrice").and_then(dex_parse_f64).unwrap_or(0.0);
        let px = if sz > 1e-10 && usd > 0.0 { usd / sz } else { oracle };
        if !(sz > 1e-10 && px > 0.0 && px.is_finite()) {
            continue;
        }
        let eff_usd = if usd > 0.0 { usd } else { sz * px };
        let signed = if is_buy { sz } else { -sz };
        let end_raw = start_pos + signed;
        let end_pos = if end_raw.abs() < 1e-8 { 0.0 } else { end_raw };
        let dir = if is_buy {
            if start_pos < -1e-8 { "Close Short" } else { "Open Long" }
        } else if start_pos > 1e-8 {
            "Close Long"
        } else {
            "Open Short"
        };
        out.push(WalletFill {
            time,
            coin,
            side: if is_buy { "buy" } else { "sell" }.to_string(),
            dir: dir.to_string(),
            px,
            sz,
            usd: eff_usd,
            start_position: start_pos,
            end_position: end_pos,
            closed_pnl: 0.0,
            fee: eff_usd * 0.0005,
            tid: Some((ts_sec.max(0) as u64).saturating_mul(1_000_000) + idx as u64),
        });
    }
    out
}

fn default_include_raw() -> bool { true }

/// `POST /api/whales/backtest`
pub async fn post_wallet_backtest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<BacktestRequest>,
) -> ApiResult<Json<Value>> {
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(limits::WALLET_BACKTEST, &client_key)
        || !state.limits.take(limits::WALLET_BACKTEST_GLOBAL, "global")
    {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many backtest requests; wait a moment".into(),
        ));
    }
    let mut resolved_cohort_id: Option<String> = None;
    let mut resolved_cohort_name: Option<String> = None;
    let mut raw_wallets = req.wallets.clone();
    if let Some(raw_cid) = req.cohort.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let Some(cid) = canonical_cohort_id(raw_cid) else {
            return Err(ApiError::bad_request(format!(
                "unknown cohort '{raw_cid}' (expected top_score_5, top_pnl_5, top_roi_5, top_coin_5, or inverse_crowded_5)"
            )));
        };
        resolved_cohort_id = Some(cid.to_string());
        if raw_wallets.is_empty() {
            let Some(hl) = state.hl_whales.as_ref() else {
                return Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, "Hyperliquid whale service unavailable".into()));
            };
            let Some(def) = hl.resolve_cohort(cid, req.cohort_coin.as_deref()) else {
                return Err(ApiError::bad_request("cohort could not be resolved"));
            };
            resolved_cohort_name = Some(def.name);
            raw_wallets = def
                .wallets
                .into_iter()
                .take(MAX_WALLETS_PER_BACKTEST)
                .map(|w| w.wallet)
                .collect();
            if raw_wallets.is_empty() {
                return Err(ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Smart Money leaderboard is still warming up; try again in a moment".into(),
                ));
            }
        }
    }
    if raw_wallets.is_empty() || raw_wallets.len() > MAX_WALLETS_PER_BACKTEST {
        return Err(ApiError::bad_request(format!(
            "provide between 1 and {MAX_WALLETS_PER_BACKTEST} wallet addresses (or a valid cohort preset)"
        )));
    }
    let venue = match req
        .venue
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
        .unwrap_or("hyperliquid-perp")
    {
        "hyperliquid" | "hyperliquid-perp" | "hl" => "hyperliquid-perp",
        "gmx" | "gmx-perp" => "gmx-perp",
        "drift" | "drift-perp" => "drift-perp",
        other => {
            return Err(ApiError::bad_request(format!(
                "unsupported backtest venue '{other}' (expected hyperliquid-perp, gmx-perp, or drift-perp)"
            )));
        }
    };
    let mut normalized: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for raw in &raw_wallets {
        let addr = if venue == "drift-perp" {
            let trimmed = raw.trim();
            if !valid_solana_pubkey(trimmed) {
                return Err(ApiError::bad_request(format!("invalid Solana pubkey for Drift: {raw}")));
            }
            trimmed.to_string()
        } else {
            let Some(a) = normalize_wallet(raw) else {
                return Err(ApiError::bad_request(format!("invalid 0x wallet address: {raw}")));
            };
            a
        };
        if seen.insert(addr.clone()) {
            normalized.push(addr);
        }
    }
    let days = req.days.unwrap_or(30).clamp(1, 90);
    let to_ms = now_ms();
    let from_ms = to_ms - i64::from(days) * DAY_MS;

    let mut series: Vec<WalletFillSeries> = Vec::with_capacity(normalized.len());
    let mut coin_volumes: HashMap<String, f64> = HashMap::new();
    for (idx, addr) in normalized.iter().enumerate() {
        if idx > 0 {
            sleep(Duration::from_millis(120)).await;
        }
        let fills = match venue {
            "gmx-perp" => state.wallet_backtest.fetch_gmx_wallet_fills(addr, days).await?,
            "drift-perp" => state.wallet_backtest.fetch_drift_wallet_fills(addr, days).await?,
            _ => state.wallet_backtest.fetch_wallet_fills(addr, days).await?,
        };
        for f in &fills {
            *coin_volumes.entry(f.coin.clone()).or_insert(0.0) += f.usd;
        }
        let label = if venue == "hyperliquid-perp" {
            state.hl_whales.as_ref().and_then(|hl| hl.display_name_for(addr))
        } else {
            None
        };
        let account_value = if venue == "hyperliquid-perp" {
            state
                .hl_whales
                .as_ref()
                .and_then(|hl| {
                    let lb = hl.leaderboard_snapshot("month", "score", 0.0, 1, Some(addr));
                    lb["rows"]
                        .as_array()
                        .and_then(|r| r.first())
                        .and_then(|row| row["accountValue"].as_f64())
                })
                .unwrap_or(0.0)
        } else {
            0.0
        };
        series.push(WalletFillSeries {
            wallet: addr.clone(),
            label,
            account_value,
            fills,
        });
    }

    // Fetch candles for BTC (benchmark) + top traded coins (up to MAX_CANDLE_COINS).
    let mut ranked_coins: Vec<(String, f64)> = coin_volumes.into_iter().collect();
    ranked_coins.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let mut candle_coins: Vec<String> = vec!["BTC".to_string()];
    for (coin, _) in ranked_coins {
        if candle_coins.len() >= MAX_CANDLE_COINS {
            break;
        }
        if !candle_coins.iter().any(|c| c == &coin) {
            candle_coins.push(coin);
        }
    }

    let mut candles: HashMap<String, Vec<CandlePoint>> = HashMap::new();
    for (idx, coin) in candle_coins.iter().enumerate() {
        if idx > 0 {
            sleep(Duration::from_millis(80)).await;
        }
        match state.wallet_backtest.fetch_candles(coin, days).await {
            Ok(pts) if !pts.is_empty() => {
                candles.insert(coin.clone(), pts);
            }
            Ok(_) => {}
            Err(e) => {
                tracing::debug!(coin = %coin, error = %e, "wallet backtest candle fetch skipped");
            }
        }
    }

    let result = simulate_wallet_copy(&series, &candles, &req.config);
    let copyability = evaluate_lead_lag_copyability(&series, &candles, &req.config);
    let walk_forward_exam = evaluate_walk_forward_exam(
        &series,
        &candles,
        &req.config,
        &result,
        &copyability,
        &state.trading_policy.policy.quant_gates,
    );
    let total_fills: usize = series.iter().map(|s| s.fills.len()).sum();

    let mut payload = json!({
        "venue": venue,
        "wallets": normalized,
        "cohort": resolved_cohort_id,
        "cohortName": resolved_cohort_name,
        "days": days,
        "fromMs": from_ms,
        "toMs": to_ms,
        "totalFills": total_fills,
        "config": req.config,
        "quantGates": state.trading_policy.policy.quant_gates,
        "result": result,
        "copyability": copyability,
        "walkForwardExam": walk_forward_exam,
    });
    if req.include_raw {
        // Compact candle tuples [t, o, h, l, c] keep JSON payload small for instant browser re-sims.
        let compact_candles: HashMap<String, Vec<[f64; 5]>> = candles
            .into_iter()
            .map(|(k, v)| (k, v.into_iter().map(|c| [c.t as f64, c.o, c.h, c.l, c.c]).collect()))
            .collect();
        payload["series"] = serde_json::to_value(&series).unwrap_or(Value::Null);
        payload["candles"] = serde_json::to_value(&compact_candles).unwrap_or(Value::Null);
    }
    Ok(Json(payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fill(time: i64, coin: &str, side: &str, dir: &str, px: f64, sz: f64, start_pos: f64) -> WalletFill {
        let signed = if side == "buy" { sz } else { -sz };
        let end_raw = start_pos + signed;
        let end_position = if end_raw.abs() < 1e-10 { 0.0 } else { end_raw };
        WalletFill {
            time,
            coin: coin.into(),
            side: side.into(),
            dir: dir.into(),
            px,
            sz,
            usd: px * sz,
            start_position: start_pos,
            end_position,
            closed_pnl: 0.0,
            fee: 0.0,
            tid: None,
        }
    }

    #[test]
    fn parses_hl_user_fills_chronologically_and_normalizes_coins() {
        let raw = json!([
            {
                "coin": "kPEPE",
                "px": "0.02",
                "sz": "100000",
                "side": "B",
                "time": 2_000,
                "startPosition": "0",
                "dir": "Open Long",
                "closedPnl": "0",
                "fee": "0.9"
            },
            {
                "coin": "BTC",
                "px": "100000",
                "sz": "1.5",
                "side": "A",
                "time": 1_000,
                "startPosition": "0",
                "dir": "Open Short",
                "closedPnl": "0",
                "fee": "67.5"
            },
            {
                "coin": "@107",
                "px": "1.2",
                "sz": "500",
                "side": "B",
                "time": 1_500,
                "startPosition": "0",
                "dir": "Buy",
                "closedPnl": "0",
                "fee": "0.1"
            },
            {
                "coin": "ETH",
                "px": "3000",
                "sz": "10",
                "side": "B",
                "time": 500,
                "startPosition": "0",
                "dir": "Open Long",
                "closedPnl": "0",
                "fee": "1"
            }
        ]);
        let fills = parse_hl_user_fills(&raw, 1_000, 3_000);
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].coin, "BTC");
        assert_eq!(fills[0].side, "sell");
        assert!((fills[0].end_position - (-1.5)).abs() < 1e-9);
        assert_eq!(fills[1].coin, "1000PEPE");
        assert_eq!(fills[1].side, "buy");
        assert!((fills[1].usd - 2_000.0).abs() < 1e-6);
    }

    #[test]
    fn simulates_mirror_and_inverse_wallet_copy_with_fees_and_slippage() {
        let series = vec![WalletFillSeries {
            wallet: "0x1111111111111111111111111111111111111111".into(),
            label: Some("Smart1".into()),
            account_value: 1_000_000.0,
            fills: vec![
                fill(10_000, "BTC", "buy", "Open Long", 100_000.0, 1.0, 0.0),
                fill(20_000, "BTC", "sell", "Close Long", 110_000.0, 1.0, 1.0),
            ],
        }];
        let candles = HashMap::new();
        let cfg_mirror = BacktestConfig {
            initial_capital: 10_000.0,
            mode: "mirror".into(),
            sizing: "fixed_usd".into(),
            size_value: 10_000.0,
            leverage: 1.0,
            lag_ms: 0,
            slippage_bps: 10.0,
            fee_bps: 5.0,
            ..Default::default()
        };
        let res_mirror = simulate_wallet_copy(&series, &candles, &cfg_mirror);
        assert_eq!(res_mirror.summary.total_trades, 1);
        assert_eq!(res_mirror.summary.winning_trades, 1);
        assert_eq!(res_mirror.summary.long_trades, 1);
        assert!((res_mirror.summary.win_rate - 1.0).abs() < 1e-9);
        assert!(
            res_mirror.summary.net_profit_usd > 950.0
                && res_mirror.summary.net_profit_usd < 985.0
        );
        assert!(res_mirror.summary.total_fees_usd > 9.0);
        assert!(res_mirror.summary.total_slippage_usd > 18.0);

        let mut cfg_inv = cfg_mirror.clone();
        cfg_inv.mode = "inverse".into();
        let res_inv = simulate_wallet_copy(&series, &candles, &cfg_inv);
        assert_eq!(res_inv.summary.total_trades, 1);
        assert_eq!(res_inv.summary.short_trades, 1);
        assert_eq!(res_inv.summary.losing_trades, 1);
        assert!(res_inv.summary.net_profit_usd < -1_000.0);
    }

    #[test]
    fn applies_execution_lag_and_sl_tp_using_historical_candles() {
        let series = vec![WalletFillSeries {
            wallet: "0x1111111111111111111111111111111111111111".into(),
            label: None,
            account_value: 500_000.0,
            fills: vec![
                fill(1_000_000, "BTC", "buy", "Open Long", 100.0, 10.0, 0.0),
                fill(4_000_000, "BTC", "sell", "Close Long", 105.0, 10.0, 10.0),
            ],
        }];
        let mut candles = HashMap::new();
        candles.insert(
            "BTC".to_string(),
            vec![
                CandlePoint { t: 1_000_000, o: 100.0, h: 101.0, l: 99.0, c: 100.5 },
                CandlePoint { t: 1_300_000, o: 102.0, h: 103.0, l: 101.0, c: 102.0 },
                CandlePoint { t: 2_000_000, o: 102.0, h: 102.5, l: 95.0, c: 96.0 },
                CandlePoint { t: 3_000_000, o: 96.0, h: 108.0, l: 95.5, c: 105.0 },
            ],
        );
        let cfg = BacktestConfig {
            initial_capital: 10_000.0,
            mode: "mirror".into(),
            sizing: "fixed_pct".into(),
            size_value: 50.0,
            leverage: 2.0,
            lag_ms: 300_000,
            slippage_bps: 0.0,
            fee_bps: 0.0,
            stop_loss_pct: Some(5.0),
            take_profit_pct: Some(15.0),
            ..Default::default()
        };
        let res = simulate_wallet_copy(&series, &candles, &cfg);
        assert_eq!(res.trades.len(), 1);
        assert!((res.trades[0].entry_px - 102.0).abs() < 1e-6);
        assert_eq!(res.trades[0].exit_reason, "stop_loss");
        assert!((res.trades[0].exit_px - 96.9).abs() < 1e-6);
        assert!(res.summary.final_equity >= 0.0);
        assert!(res.summary.final_equity.is_finite());
    }

    #[test]
    fn simulates_multi_wallet_consensus_and_empty_inputs_safely() {
        let empty = simulate_wallet_copy(&[], &HashMap::new(), &BacktestConfig::default());
        assert_eq!(empty.summary.total_trades, 0);
        assert!((empty.summary.final_equity - 10_000.0).abs() < 1e-6);
        assert!(empty.summary.sharpe.is_finite() && empty.summary.profit_factor.is_finite());

        let series = vec![
            WalletFillSeries {
                wallet: "0x1111111111111111111111111111111111111111".into(),
                label: Some("W1".into()),
                account_value: 1_000_000.0,
                fills: vec![
                    fill(1_000, "SOL", "buy", "Open Long", 100.0, 50.0, 0.0),
                    fill(3_000, "SOL", "sell", "Close Long", 120.0, 50.0, 50.0),
                ],
            },
            WalletFillSeries {
                wallet: "0x2222222222222222222222222222222222222222".into(),
                label: Some("W2".into()),
                account_value: 1_000_000.0,
                fills: vec![
                    fill(2_000, "SOL", "buy", "Open Long", 105.0, 50.0, 0.0),
                    fill(4_000, "SOL", "sell", "Close Long", 115.0, 50.0, 50.0),
                ],
            },
        ];
        let cfg = BacktestConfig {
            initial_capital: 10_000.0,
            mode: "mirror".into(),
            sizing: "fixed_usd".into(),
            size_value: 5_000.0,
            leverage: 1.0,
            lag_ms: 0,
            slippage_bps: 0.0,
            fee_bps: 0.0,
            min_consensus: 2,
            ..Default::default()
        };
        let res = simulate_wallet_copy(&series, &HashMap::new(), &cfg);
        assert_eq!(res.trades.len(), 1);
        assert!((res.trades[0].entry_px - 105.0).abs() < 1e-6);
        assert!((res.trades[0].exit_px - 120.0).abs() < 1e-6);
        assert!(res.summary.net_profit_usd > 700.0);
    }

    #[test]
    fn same_ms_sell_sweep_preserves_order_and_closes_flat() {
        let raw = json!([
            {
                "coin": "BTC",
                "px": "100000",
                "sz": "10",
                "side": "B",
                "time": 1_000,
                "startPosition": "0",
                "dir": "Open Long",
                "closedPnl": "0",
                "fee": "0"
            },
            {
                "coin": "BTC",
                "px": "99950",
                "sz": "4",
                "side": "A",
                "time": 2_000,
                "startPosition": "4",
                "dir": "Close Long",
                "closedPnl": "0",
                "fee": "0"
            },
            {
                "coin": "BTC",
                "px": "100000",
                "sz": "6",
                "side": "A",
                "time": 2_000,
                "startPosition": "10",
                "dir": "Close Long",
                "closedPnl": "0",
                "fee": "0"
            }
        ]);
        let fills = parse_hl_user_fills(&raw, 0, 5_000);
        assert_eq!(fills.len(), 3);
        // First sell fill at t=2000 must be the higher-price 10->4 fill, then 4->0 fill!
        assert!((fills[1].px - 100_000.0).abs() < 1e-6);
        assert!((fills[2].end_position).abs() < 1e-9);
        let series = vec![WalletFillSeries {
            wallet: "0x1111111111111111111111111111111111111111".into(),
            label: None,
            account_value: 1_000_000.0,
            fills,
        }];
        let res = simulate_wallet_copy(&series, &HashMap::new(), &BacktestConfig::default());
        assert_eq!(res.trades.len(), 1, "must close flat without opening phantom long");
        assert_eq!(res.trades[0].exit_reason, "signal_close");
    }

    #[test]
    fn low_equity_fixed_usd_never_panics_and_reserves_concurrent_margin() {
        // After a severe loss bringing equity to $5 (max_ntl = $5 < $10), fixed_usd must skip cleanly without panicking.
        let series = vec![WalletFillSeries {
            wallet: "0x1111111111111111111111111111111111111111".into(),
            label: None,
            account_value: 100_000.0,
            fills: vec![
                fill(1_000, "BTC", "buy", "Open Long", 100.0, 1.0, 0.0),
                fill(2_000, "BTC", "sell", "Close Long", 5.0, 1.0, 1.0), // -95% loss -> equity = $5
                fill(3_000, "ETH", "buy", "Open Long", 100.0, 1.0, 0.0), // max_ntl = $5 < $10 -> must NOT panic
                fill(4_000, "ETH", "sell", "Close Long", 110.0, 1.0, 1.0),
            ],
        }];
        let cfg = BacktestConfig {
            initial_capital: 100.0,
            sizing: "fixed_usd".into(),
            size_value: 100.0,
            leverage: 1.0,
            slippage_bps: 0.0,
            fee_bps: 0.0,
            ..Default::default()
        };
        let res = simulate_wallet_copy(&series, &HashMap::new(), &cfg);
        assert_eq!(res.trades.len(), 1);
        assert!((res.summary.final_equity - 5.0).abs() < 1e-6);

        // Concurrent positions reserve margin so 2 concurrent 100% positions cannot stack 200% equity!
        let conc = vec![WalletFillSeries {
            wallet: "0x1111111111111111111111111111111111111111".into(),
            label: None,
            account_value: 100_000.0,
            fills: vec![
                fill(1_000, "BTC", "buy", "Open Long", 100.0, 1.0, 0.0),
                fill(1_500, "ETH", "buy", "Open Long", 100.0, 1.0, 0.0), // free_equity == 0 -> skipped!
                fill(2_000, "BTC", "sell", "Close Long", 110.0, 1.0, 1.0),
                fill(2_500, "ETH", "sell", "Close Long", 110.0, 1.0, 1.0),
            ],
        }];
        let cfg2 = BacktestConfig {
            initial_capital: 10_000.0,
            sizing: "fixed_pct".into(),
            size_value: 100.0,
            leverage: 1.0,
            slippage_bps: 0.0,
            fee_bps: 0.0,
            ..Default::default()
        };
        let res2 = simulate_wallet_copy(&conc, &HashMap::new(), &cfg2);
        assert_eq!(res2.trades.len(), 1, "second concurrent 100% position must wait for free margin");
    }

    #[test]
    fn mid_candle_fill_never_panics_when_start_idx_exceeds_closed_candle_end_idx() {
        // Position opens mid-candle at t=1_200_000 (inside 15m bar starting at 900_000, ending at 1_800_000),
        // and another event arrives at t=1_300_000 before that candle closes -> start_idx > end_idx!
        let series = vec![WalletFillSeries {
            wallet: "0x1111111111111111111111111111111111111111".into(),
            label: None,
            account_value: 100_000.0,
            fills: vec![
                fill(1_200_000, "BTC", "buy", "Open Long", 100_000.0, 1.0, 0.0),
                fill(1_300_000, "ETH", "buy", "Open Long", 3_000.0, 1.0, 0.0),
                fill(2_000_000, "BTC", "sell", "Close Long", 102_000.0, 1.0, 1.0),
            ],
        }];
        let candles = HashMap::from([(
            "BTC".to_string(),
            vec![
                CandlePoint { t: 0, o: 99_000.0, h: 100_000.0, l: 98_500.0, c: 99_500.0 },
                CandlePoint { t: 900_000, o: 99_500.0, h: 101_000.0, l: 99_000.0, c: 100_500.0 },
                CandlePoint { t: 1_800_000, o: 100_500.0, h: 103_000.0, l: 100_000.0, c: 102_000.0 },
            ],
        )]);
        let res = simulate_wallet_copy(&series, &candles, &BacktestConfig::default());
        assert_eq!(res.trades.len(), 2);
    }

    #[test]
    fn parses_gmx_trade_actions_and_drift_trades_for_cross_dex_backtesting() {
        let gmx_json = json!({
            "data": {
                "tradeActions": [
                    {
                        "eventName": "PositionIncrease",
                        "marketAddress": "0x47c031236e19d024b42f8AE6780E44A573170703",
                        "isLong": true,
                        "sizeDeltaUsd": "500000000000000000000000000000000000",
                        "executionPrice": "1000000000000000000000000000",
                        "basePnlUsd": "0",
                        "timestamp": 1_750_000_000
                    },
                    {
                        "eventName": "PositionDecrease",
                        "marketAddress": "0x47c031236e19d024b42f8AE6780E44A573170703",
                        "isLong": true,
                        "sizeDeltaUsd": "500000000000000000000000000000000000",
                        "executionPrice": "1050000000000000000000000000",
                        "basePnlUsd": "25000000000000000000000000000000000",
                        "timestamp": 1_750_010_000
                    }
                ]
            }
        });
        let gmx_fills = parse_gmx_trade_actions(&gmx_json, 1_749_990_000_000, 0);
        assert_eq!(gmx_fills.len(), 2);
        assert_eq!(gmx_fills[0].coin, "BTC");
        assert_eq!(gmx_fills[0].dir, "Open Long");
        assert!((gmx_fills[0].px - 100_000.0).abs() < 1.0);
        assert_eq!(gmx_fills[1].dir, "Close Long");
        assert_eq!(gmx_fills[1].end_position, 0.0);

        // Pre-window open followed by in-window PositionDecrease MUST clamp to 0.0 (never invent a short!).
        // Unknown pool addresses MUST be skipped.
        let gmx_edge = json!({
            "data": {
                "tradeActions": [
                    {
                        "eventName": "PositionDecrease",
                        "marketAddress": "0x47c031236e19d024b42f8AE6780E44A573170703",
                        "isLong": true,
                        "sizeDeltaUsd": "200000000000000000000000000000000000",
                        "executionPrice": "1010000000000000000000000000",
                        "basePnlUsd": "0",
                        "timestamp": 1_750_000_100
                    },
                    {
                        "eventName": "PositionIncrease",
                        "marketAddress": "0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
                        "isLong": true,
                        "sizeDeltaUsd": "200000000000000000000000000000000000",
                        "executionPrice": "1000000000000000000000000000",
                        "basePnlUsd": "0",
                        "timestamp": 1_750_000_200
                    }
                ]
            }
        });
        let gmx_edge_fills = parse_gmx_trade_actions(&gmx_edge, 1_749_990_000_000, 500_000);
        assert_eq!(gmx_edge_fills.len(), 1, "unknown GMX pool must be skipped");
        assert_eq!(gmx_edge_fills[0].end_position, 0.0, "pre-window close must stay flat");

        let w = "FMwsA6peMyCjngxFHDDjxWT1k4SkqCkCWcEttgn5M9MC";
        // Drift Velocity API returns records newest-first; verify same-second reversal & string ts support.
        let drift_json = json!({
            "records": [
                {
                    "ts": "1750020000",
                    "symbol": "SOL-PERP",
                    "taker": w,
                    "takerExistingBaseAssetAmount": "100",
                    "takerOrderDirection": "short",
                    "baseAssetAmountFilled": "100",
                    "quoteAssetAmountFilled": "16500",
                    "oraclePrice": "165"
                },
                {
                    "ts": 1_750_000_000,
                    "symbol": "SOL-PERP",
                    "taker": w,
                    "takerExistingBaseAssetAmount": "0",
                    "takerOrderDirection": "long",
                    "baseAssetAmountFilled": "100",
                    "quoteAssetAmountFilled": "15000",
                    "oraclePrice": "150"
                }
            ]
        });
        let drift_fills = parse_drift_user_trades_to_fills(&drift_json, w, 1_749_990_000_000);
        assert_eq!(drift_fills.len(), 2);
        assert_eq!(drift_fills[0].coin, "SOL");
        assert_eq!(drift_fills[0].dir, "Open Long");
        assert_eq!(drift_fills[1].dir, "Close Long");
        assert_eq!(drift_fills[1].end_position, 0.0);

        // Lead-lag copyability evaluator measures 0m/1m/5m return retention cleanly on swing trades.
        let series = vec![WalletFillSeries {
            wallet: w.into(),
            label: Some("Drift Swing".into()),
            account_value: 50_000.0,
            fills: drift_fills,
        }];
        let copy = evaluate_lead_lag_copyability(&series, &HashMap::new(), &BacktestConfig::default());
        assert!(copy.net_pct_0m > 0.0);
        assert!(copy.score >= 70.0, "swing trade should be highly copyable, got {}", copy.score);
        assert_eq!(copy.label, "High (Copyable)");
        assert!(!copy.hft_warning);

        // Losing strategy (0m = -4%, 5m = -4%) must NOT get High copyability!
        let losing_series = vec![WalletFillSeries {
            wallet: w.into(),
            label: None,
            account_value: 50_000.0,
            fills: vec![
                fill(1_750_000_000_000, "SOL", "buy", "Open Long", 150.0, 100.0, 0.0),
                fill(1_750_020_000_000, "SOL", "sell", "Close Long", 135.0, 100.0, 100.0),
            ],
        }];
        let losing_copy = evaluate_lead_lag_copyability(&losing_series, &HashMap::new(), &BacktestConfig::default());
        assert_eq!(losing_copy.retention_5m_pct, 0.0);
        assert_ne!(losing_copy.label, "High (Copyable)");
    }

    #[test]
    fn funding_cost_calmar_and_walk_forward_exam_pass_vs_refuse() {
        let base_t = 1_750_000_000_000i64;
        // 24 days of hourly BTC candles with a realistic -12% mid-period pullback & recovery.
        let mut btc_candles = Vec::new();
        for h in 0..(24 * 24) {
            let t = base_t + h * 3_600_000;
            let px = if h < 200 {
                100_000.0 + (h as f64) * 20.0
            } else if h < 340 {
                104_000.0 - ((h - 200) as f64) * 90.0 // pullback down to ~91,400 (-12.1% DD)
            } else {
                91_400.0 + ((h - 340) as f64) * 50.0
            };
            btc_candles.push(CandlePoint { t, o: px, h: px * 1.003, l: px * 0.997, c: px });
        }
        let mut candles = HashMap::new();
        candles.insert("BTC".to_string(), btc_candles.clone());

        // Strong multi-window swing wallet: 10 trades spread evenly across 23 days (all 4 periods), ~12h hold each.
        let mut good_fills = Vec::new();
        for i in 0..10i64 {
            let open_t = base_t + i * (2 * DAY_MS + 10 * 3_600_000);
            let close_t = open_t + 12 * 3_600_000;
            let entry_px = 100_000.0;
            let exit_px = if i % 4 == 3 { 98_500.0 } else { 103_500.0 }; // 75% win rate, small controlled losses
            good_fills.push(fill(open_t, "BTC", "buy", "Open Long", entry_px, 1.0, 0.0));
            good_fills.push(fill(close_t, "BTC", "sell", "Close Long", exit_px, 1.0, 1.0));
        }
        let good_series = vec![WalletFillSeries {
            wallet: "0x1111111111111111111111111111111111111111".into(),
            label: Some("Consistent Swing".into()),
            account_value: 200_000.0,
            fills: good_fills,
        }];
        let cfg = BacktestConfig {
            funding_bps_8h: 2.0, // explicit 2 bps / 8h funding drag
            ..Default::default()
        };
        let res = simulate_wallet_copy(&good_series, &candles, &cfg);
        assert!(res.summary.total_funding_usd > 0.0, "funding must be charged on multi-hour holds");
        assert!(res.summary.calmar > 0.0);
        assert!(res.summary.benchmark_max_drawdown_pct.unwrap_or(0.0) > 10.0);
        let copy = evaluate_lead_lag_copyability(&good_series, &candles, &cfg);
        let exam = evaluate_walk_forward_exam(
            &good_series,
            &candles,
            &cfg,
            &res,
            &copy,
            &crate::trading_policy::QuantExamGates::default(),
        );
        assert_eq!(exam.total_periods, 4);
        assert!(exam.active_periods >= 3);
        assert_eq!(exam.verdict, "PASS", "consistent low-DD basket must pass exam: {:?}", exam.refuse_reasons);
        assert!(exam.passed);

        // Losing / under-sampled basket MUST be REFUSED with explicit reasons!
        let bad_series = vec![WalletFillSeries {
            wallet: "0x2222222222222222222222222222222222222222".into(),
            label: Some("Loser".into()),
            account_value: 50_000.0,
            fills: vec![
                fill(base_t + DAY_MS, "BTC", "buy", "Open Long", 100_000.0, 1.0, 0.0),
                fill(base_t + DAY_MS + 3_600_000, "BTC", "sell", "Close Long", 94_000.0, 1.0, 1.0),
            ],
        }];
        let bad_res = simulate_wallet_copy(&bad_series, &candles, &cfg);
        let bad_copy = evaluate_lead_lag_copyability(&bad_series, &candles, &cfg);
        let bad_exam = evaluate_walk_forward_exam(
            &bad_series,
            &candles,
            &cfg,
            &bad_res,
            &bad_copy,
            &crate::trading_policy::QuantExamGates::default(),
        );
        assert_eq!(bad_exam.verdict, "REFUSE");
        assert!(!bad_exam.passed);
        assert!(!bad_exam.refuse_reasons.is_empty());
    }
}
