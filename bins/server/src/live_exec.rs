//! Opt-in micro-capital live execution adapter for Binance USD-M Futures.
//!
//! Strictly disabled by default (`TRADOOR_LIVE_EXEC=off`). Designed as a hard
//! safety shell around validated paper strategies:
//! - Modes: `off` (default) | `dry_run` | `testnet` | `live`
//! - `live` refuses to arm unless `TRADOOR_LIVE_CONFIRM=I_ACCEPT_REAL_LOSSES`,
//!   API key + secret are set, and `TRADOOR_LIVE_STRATEGIES` is non-empty.
//! - Hard notional & daily-loss caps (`TRADOOR_LIVE_MAX_ORDER_USD`,
//!   `TRADOOR_LIVE_MAX_TOTAL_USD`, `TRADOOR_LIVE_MAX_DAILY_LOSS_USD`).
//! - Every entry MUST pair with a validated exchange-side `STOP_MARKET`
//!   (`reduceOnly=true`) protective stop. If the stop order fails after an entry
//!   fill, the adapter immediately attempts to flatten and engages the kill switch.
//! - Position reconciliation compares local tracked positions against exchange
//!   positions and auto-kills on unexpected drift or side mismatch.
//! - Emergency kill switch exposed via `POST /api/live-exec/kill` (strict admin
//!   auth) and Telegram `/kill`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::api::{ApiResult, AppState};
use crate::decisions::{require_operator_auth, require_strict_admin_auth};
use crate::paper_trades::PaperTradeRow;

pub const LIVE_CONFIRM_PHRASE: &str = "I_ACCEPT_REAL_LOSSES";
pub const BINANCE_FUTURES_MAINNET: &str = "https://fapi.binance.com";
pub const BINANCE_FUTURES_TESTNET: &str = "https://testnet.binancefuture.com";

const DEFAULT_MAX_ORDER_USD: f64 = 100.0;
const DEFAULT_MAX_TOTAL_USD: f64 = 300.0;
const DEFAULT_MAX_DAILY_LOSS_USD: f64 = 50.0;
const MAX_STOP_DIST_PCT: f64 = 0.05;
const MIN_STOP_DIST_PCT: f64 = 0.001;
const DAY_MS: i64 = 86_400_000;
const MAX_RECENT_ACTIONS: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecMode {
    Off,
    DryRun,
    Testnet,
    Live,
}

impl ExecMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "dry_run" | "dry-run" | "dry" => Self::DryRun,
            "testnet" | "test" => Self::Testnet,
            "live" | "mainnet" => Self::Live,
            _ => Self::Off,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::DryRun => "dry_run",
            Self::Testnet => "testnet",
            Self::Live => "live",
        }
    }

    pub fn base_url(self) -> Option<&'static str> {
        match self {
            Self::Testnet => Some(BINANCE_FUTURES_TESTNET),
            Self::Live => Some(BINANCE_FUTURES_MAINNET),
            Self::Off | Self::DryRun => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LiveExecConfig {
    pub mode: ExecMode,
    pub confirm: String,
    pub allowlist: HashSet<String>,
    pub max_order_usd: f64,
    pub max_total_usd: f64,
    pub max_daily_loss_usd: f64,
    pub api_key: String,
    pub api_secret: String,
}

impl Default for LiveExecConfig {
    fn default() -> Self {
        Self {
            mode: ExecMode::Off,
            confirm: String::new(),
            allowlist: HashSet::new(),
            max_order_usd: DEFAULT_MAX_ORDER_USD,
            max_total_usd: DEFAULT_MAX_TOTAL_USD,
            max_daily_loss_usd: DEFAULT_MAX_DAILY_LOSS_USD,
            api_key: String::new(),
            api_secret: String::new(),
        }
    }
}

impl LiveExecConfig {
    pub fn from_env() -> Self {
        let mode = std::env::var("TRADOOR_LIVE_EXEC")
            .ok()
            .map(|v| ExecMode::parse(&v))
            .unwrap_or(ExecMode::Off);
        let confirm = std::env::var("TRADOOR_LIVE_CONFIRM").unwrap_or_default();
        let allowlist: HashSet<String> = std::env::var("TRADOOR_LIVE_STRATEGIES")
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        let env_f64 = |k: &str, def: f64| -> f64 {
            std::env::var(k)
                .ok()
                .and_then(|s| s.trim().parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(def)
        };
        let max_order_usd = env_f64("TRADOOR_LIVE_MAX_ORDER_USD", DEFAULT_MAX_ORDER_USD);
        let max_total_usd = env_f64("TRADOOR_LIVE_MAX_TOTAL_USD", DEFAULT_MAX_TOTAL_USD).max(max_order_usd);
        let max_daily_loss_usd = env_f64("TRADOOR_LIVE_MAX_DAILY_LOSS_USD", DEFAULT_MAX_DAILY_LOSS_USD);
        let api_key = std::env::var("TRADOOR_LIVE_BINANCE_KEY")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| std::env::var("TRADOOR_LIVE_API_KEY").ok())
            .unwrap_or_default()
            .trim()
            .to_string();
        let api_secret = std::env::var("TRADOOR_LIVE_BINANCE_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| std::env::var("TRADOOR_LIVE_API_SECRET").ok())
            .unwrap_or_default()
            .trim()
            .to_string();
        Self {
            mode,
            confirm,
            allowlist,
            max_order_usd,
            max_total_usd,
            max_daily_loss_usd,
            api_key,
            api_secret,
        }
    }

    /// Returns `None` iff the configuration satisfies all safety gates for its mode.
    pub fn arm_block_reason(&self) -> Option<&'static str> {
        match self.mode {
            ExecMode::Off => Some("TRADOOR_LIVE_EXEC is off"),
            ExecMode::DryRun => {
                if self.allowlist.is_empty() {
                    Some("TRADOOR_LIVE_STRATEGIES allowlist is empty")
                } else {
                    None
                }
            }
            ExecMode::Testnet => {
                if self.allowlist.is_empty() {
                    Some("TRADOOR_LIVE_STRATEGIES allowlist is empty")
                } else if self.api_key.is_empty() || self.api_secret.is_empty() {
                    Some("missing TRADOOR_LIVE_API_KEY or TRADOOR_LIVE_API_SECRET")
                } else {
                    None
                }
            }
            ExecMode::Live => {
                if self.confirm.trim() != LIVE_CONFIRM_PHRASE {
                    Some("TRADOOR_LIVE_CONFIRM must equal I_ACCEPT_REAL_LOSSES")
                } else if self.allowlist.is_empty() {
                    Some("TRADOOR_LIVE_STRATEGIES allowlist is empty")
                } else if self.api_key.is_empty() || self.api_secret.is_empty() {
                    Some("missing TRADOOR_LIVE_API_KEY or TRADOOR_LIVE_API_SECRET")
                } else {
                    None
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct SignalOrderRequest {
    pub source: String,
    pub coin: String,
    pub side: String, // "long" | "short"
    pub entry_price: f64,
    pub stop_price: f64,
    pub risk_mult: f64,
    pub paper_trade_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderPlan {
    pub symbol: String,
    pub entry_side: &'static str,
    pub stop_side: &'static str,
    pub quantity: String,
    pub stop_price: String,
    pub notional_usd: f64,
    pub client_order_id: String,
    pub stop_client_order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecOutcomeKind {
    Disabled,
    Killed,
    Blocked,
    DryRunSimulated,
    Submitted,
    Failed,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecActionRecord {
    pub at: i64,
    pub kind: ExecOutcomeKind,
    pub source: String,
    pub symbol: String,
    pub side: String,
    pub notional_usd: f64,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PositionSnapshot {
    pub symbol: String,
    /// Signed USD notional (`>0` long, `<0` short).
    pub signed_notional_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconcileReport {
    pub ok: bool,
    pub checked_at: i64,
    pub mismatches: Vec<String>,
}

/// Computes lowercase hex HMAC-SHA256 using `ring::hmac`.
pub fn sign_hmac_sha256(secret: &str, payload: &str) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let tag = hmac::sign(&key, payload.as_bytes());
    let mut out = String::with_capacity(tag.as_ref().len() * 2);
    for b in tag.as_ref() {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn build_signed_query(params: &[(&str, String)], secret: &str) -> String {
    let query = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let sig = sign_hmac_sha256(secret, &query);
    format!("{query}&signature={sig}")
}

fn symbol_for_coin(coin: &str) -> String {
    let c = coin.trim().to_ascii_uppercase();
    if c.ends_with("USDT") {
        c
    } else {
        format!("{c}USDT")
    }
}

fn qty_decimals(symbol: &str) -> usize {
    match symbol {
        "BTCUSDT" | "ETHUSDT" => 3,
        "SOLUSDT" | "BNBUSDT" => 1,
        _ => 2,
    }
}

fn price_decimals(px: f64) -> usize {
    if px >= 10_000.0 {
        1
    } else if px >= 100.0 {
        2
    } else if px >= 1.0 {
        4
    } else {
        6
    }
}

/// Validates risk & stop invariants and produces a paired entry + exchange-side `STOP_MARKET` plan.
pub fn build_entry_and_stop_orders(
    req: &SignalOrderRequest,
    max_order_usd: f64,
    now_ms: i64,
) -> Result<OrderPlan, String> {
    if !req.entry_price.is_finite() || req.entry_price <= 0.0 {
        return Err("invalid entry_price".into());
    }
    if !req.stop_price.is_finite() || req.stop_price <= 0.0 {
        return Err("invalid stop_price".into());
    }
    if !req.risk_mult.is_finite() || req.risk_mult <= 0.0 {
        return Err("shadow or zero-risk_mult signal refused".into());
    }
    let (entry_side, stop_side, stop_ok) = match req.side.trim().to_ascii_lowercase().as_str() {
        "long" | "buy" => ("BUY", "SELL", req.stop_price < req.entry_price),
        "short" | "sell" => ("SELL", "BUY", req.stop_price > req.entry_price),
        other => return Err(format!("invalid side '{other}'")),
    };
    if !stop_ok {
        return Err("stop_price is on wrong side of entry_price".into());
    }
    let dist_pct = (req.entry_price - req.stop_price).abs() / req.entry_price;
    if !(MIN_STOP_DIST_PCT..=MAX_STOP_DIST_PCT).contains(&dist_pct) {
        return Err(format!(
            "stop distance {:.2}% outside safe bounds ({:.1}%..{:.1}%)",
            dist_pct * 100.0,
            MIN_STOP_DIST_PCT * 100.0,
            MAX_STOP_DIST_PCT * 100.0,
        ));
    }
    let notional_usd = (max_order_usd * req.risk_mult.min(1.0)).min(max_order_usd);
    if notional_usd < 5.0 {
        return Err(format!("notional ${notional_usd:.2} below $5 exchange minimum"));
    }
    let symbol = symbol_for_coin(&req.coin);
    let qdec = qty_decimals(&symbol);
    let scale = 10_f64.powi(qdec as i32);
    let raw_qty = ((notional_usd / req.entry_price) * scale).floor() / scale;
    if raw_qty <= 0.0 {
        return Err(format!("rounded quantity for {symbol} at ${notional_usd:.2} is zero"));
    }
    let eff_notional = raw_qty * req.entry_price;
    let pdec = price_decimals(req.stop_price);
    let tag = req.paper_trade_id.unwrap_or(now_ms % 1_000_000);
    Ok(OrderPlan {
        symbol,
        entry_side,
        stop_side,
        quantity: format!("{raw_qty:.qdec$}"),
        stop_price: format!("{:.pdec$}", req.stop_price),
        notional_usd: eff_notional,
        client_order_id: format!("wt_e_{tag}_{}", now_ms % 100_000),
        stop_client_order_id: format!("wt_s_{tag}_{}", now_ms % 100_000),
    })
}

/// Compares expected local open positions against exchange positions.
/// Flags unexpected exchange exposure, side flips, or >35% (& >$25) notional drift.
pub fn reconcile_positions(
    expected: &[PositionSnapshot],
    exchange: &[PositionSnapshot],
    now_ms: i64,
) -> ReconcileReport {
    let mut exp_map: HashMap<String, f64> = HashMap::new();
    for p in expected {
        if p.signed_notional_usd.abs() >= 1.0 {
            *exp_map.entry(p.symbol.to_ascii_uppercase()).or_insert(0.0) += p.signed_notional_usd;
        }
    }
    let mut ex_map: HashMap<String, f64> = HashMap::new();
    for p in exchange {
        if p.signed_notional_usd.abs() >= 1.0 {
            *ex_map.entry(p.symbol.to_ascii_uppercase()).or_insert(0.0) += p.signed_notional_usd;
        }
    }

    let mut all_syms: HashSet<String> = exp_map.keys().cloned().collect();
    all_syms.extend(ex_map.keys().cloned());
    let mut syms: Vec<String> = all_syms.into_iter().collect();
    syms.sort();

    let mut mismatches = Vec::new();
    for sym in syms {
        let exp = exp_map.get(&sym).copied().unwrap_or(0.0);
        let ex = ex_map.get(&sym).copied().unwrap_or(0.0);
        if exp.abs() < 1.0 && ex.abs() > 10.0 {
            mismatches.push(format!("{sym}: unexpected exchange position ${ex:+.2}"));
            continue;
        }
        if ex.abs() < 1.0 && exp.abs() > 10.0 {
            mismatches.push(format!("{sym}: expected ${exp:+.2} missing on exchange"));
            continue;
        }
        if exp * ex < 0.0 {
            mismatches.push(format!("{sym}: side mismatch expected ${exp:+.2} vs exchange ${ex:+.2}"));
            continue;
        }
        let diff = (exp - ex).abs();
        let base = exp.abs().max(ex.abs()).max(1.0);
        if diff > 25.0 && (diff / base) > 0.35 {
            mismatches.push(format!("{sym}: notional drift expected ${exp:+.2} vs exchange ${ex:+.2}"));
        }
    }

    ReconcileReport {
        ok: mismatches.is_empty(),
        checked_at: now_ms,
        mismatches,
    }
}

struct LiveExecRuntime {
    kill_reason: Option<String>,
    day_bucket: i64,
    daily_realized_pnl_usd: f64,
    tracked_positions: HashMap<String, f64>,
    recent_actions: VecDeque<ExecActionRecord>,
    last_reconcile: Option<ReconcileReport>,
}

pub struct LiveExecutor {
    cfg: LiveExecConfig,
    killed: AtomicBool,
    killed_at: AtomicI64,
    rt: Mutex<LiveExecRuntime>,
    http: reqwest::Client,
}

impl LiveExecutor {
    pub fn from_env() -> Arc<Self> {
        Self::new(LiveExecConfig::from_env())
    }

    pub fn new(cfg: LiveExecConfig) -> Arc<Self> {
        let now = now_ms();
        if cfg.mode != ExecMode::Off {
            if let Some(reason) = cfg.arm_block_reason() {
                tracing::warn!(mode = cfg.mode.as_str(), reason, "live_exec configured but NOT armed");
            } else {
                tracing::warn!(
                    mode = cfg.mode.as_str(),
                    max_order_usd = cfg.max_order_usd,
                    max_total_usd = cfg.max_total_usd,
                    max_daily_loss_usd = cfg.max_daily_loss_usd,
                    strategies = ?cfg.allowlist,
                    "live_exec ARMED"
                );
            }
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Arc::new(Self {
            cfg,
            killed: AtomicBool::new(false),
            killed_at: AtomicI64::new(0),
            rt: Mutex::new(LiveExecRuntime {
                kill_reason: None,
                day_bucket: now.div_euclid(DAY_MS),
                daily_realized_pnl_usd: 0.0,
                tracked_positions: HashMap::new(),
                recent_actions: VecDeque::new(),
                last_reconcile: None,
            }),
            http,
        })
    }

    pub fn is_killed(&self) -> bool {
        self.killed.load(Ordering::SeqCst)
    }

    pub fn is_armed(&self) -> bool {
        !self.is_killed() && self.cfg.arm_block_reason().is_none()
    }

    pub fn mode(&self) -> ExecMode {
        self.cfg.mode
    }

    pub fn max_order_usd(&self) -> f64 {
        self.cfg.max_order_usd
    }

    pub fn allows_strategy(&self, source: &str) -> bool {
        self.cfg.allowlist.contains(&source.trim().to_ascii_lowercase())
    }

    pub fn arm_block_reason(&self) -> Option<&'static str> {
        self.cfg.arm_block_reason()
    }

    /// Release dry-run simulated exposure when a shadow trade closes so dry-run caps stay accurate.
    /// Strictly a no-op in `Off`, `Testnet`, and `Live` modes.
    pub fn release_dry_run_position(&self, coin: &str, side: &str, notional_usd: f64) {
        if self.cfg.mode != ExecMode::DryRun || !notional_usd.is_finite() || notional_usd <= 0.0 {
            return;
        }
        let sym = symbol_for_coin(coin);
        let delta = if side.eq_ignore_ascii_case("long") || side.eq_ignore_ascii_case("buy") {
            -notional_usd
        } else {
            notional_usd
        };
        if let Ok(mut rt) = self.rt.lock() {
            if let Some(cur) = rt.tracked_positions.get_mut(&sym) {
                *cur += delta;
                if cur.abs() < 1.0 {
                    rt.tracked_positions.remove(&sym);
                }
            }
        }
    }

    /// Immediately engages the emergency kill switch, halting all future order submissions.
    pub fn engage_kill_switch(&self, reason: &str) -> Value {
        let now = now_ms();
        self.killed.store(true, Ordering::SeqCst);
        self.killed_at.store(now, Ordering::SeqCst);
        let clean_reason = reason.trim();
        let final_reason = if clean_reason.is_empty() {
            "manual_kill".to_string()
        } else {
            clean_reason.chars().take(120).collect()
        };
        if let Ok(mut rt) = self.rt.lock() {
            rt.kill_reason = Some(final_reason.clone());
            push_action(
                &mut rt,
                ExecActionRecord {
                    at: now,
                    kind: ExecOutcomeKind::Killed,
                    source: "kill_switch".into(),
                    symbol: "*".into(),
                    side: "flat".into(),
                    notional_usd: 0.0,
                    detail: final_reason.clone(),
                },
            );
        }
        tracing::error!(reason = %final_reason, mode = self.cfg.mode.as_str(), "LIVE EXEC KILL SWITCH ENGAGED");
        json!({
            "killed": true,
            "killedAt": now,
            "reason": final_reason,
            "mode": self.cfg.mode.as_str(),
        })
    }

    /// Records realized PnL for the current UTC day and auto-kills if the daily loss ceiling is hit.
    pub fn note_realized_pnl(&self, delta_usd: f64, now: i64) -> bool {
        if !delta_usd.is_finite() {
            return false;
        }
        let breached = {
            let Ok(mut rt) = self.rt.lock() else { return false };
            let day = now.div_euclid(DAY_MS);
            if rt.day_bucket != day {
                rt.day_bucket = day;
                rt.daily_realized_pnl_usd = 0.0;
            }
            rt.daily_realized_pnl_usd += delta_usd;
            rt.daily_realized_pnl_usd <= -self.cfg.max_daily_loss_usd
        };
        if breached {
            let _ = self.engage_kill_switch("daily_loss_cap_reached");
        }
        breached
    }

    /// Runs position reconciliation against an exchange snapshot and auto-kills on mismatch.
    pub fn apply_reconcile_snapshot(&self, exchange: &[PositionSnapshot], now: i64) -> ReconcileReport {
        let expected: Vec<PositionSnapshot> = self
            .rt
            .lock()
            .map(|rt| {
                rt.tracked_positions
                    .iter()
                    .map(|(sym, &usd)| PositionSnapshot {
                        symbol: sym.clone(),
                        signed_notional_usd: usd,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let report = reconcile_positions(&expected, exchange, now);
        if let Ok(mut rt) = self.rt.lock() {
            rt.last_reconcile = Some(report.clone());
        }
        if !report.ok {
            let _ = self.engage_kill_switch(&format!(
                "position_reconcile_mismatch: {}",
                report.mismatches.join("; ")
            ));
        }
        report
    }

    /// Evaluates and (when armed) executes or simulates a paper-trade signal.
    pub async fn submit_paper_trade(&self, pt: &PaperTradeRow) -> ExecActionRecord {
        let req = SignalOrderRequest {
            source: pt.source.clone(),
            coin: pt.coin.clone(),
            side: pt.side.clone(),
            entry_price: pt.entry_price,
            stop_price: pt.stop_price,
            risk_mult: pt.risk_mult,
            paper_trade_id: Some(pt.id),
        };
        self.submit_signal(&req).await
    }

    pub async fn submit_signal(&self, req: &SignalOrderRequest) -> ExecActionRecord {
        let now = now_ms();
        let sym = symbol_for_coin(&req.coin);
        if self.cfg.mode == ExecMode::Off {
            return ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::Disabled,
                source: req.source.clone(),
                symbol: sym,
                side: req.side.clone(),
                notional_usd: 0.0,
                detail: "mode is off".into(),
            };
        }
        if self.is_killed() {
            let rec = ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::Killed,
                source: req.source.clone(),
                symbol: sym,
                side: req.side.clone(),
                notional_usd: 0.0,
                detail: "kill switch is engaged".into(),
            };
            self.record_action(rec.clone());
            return rec;
        }
        if let Some(reason) = self.cfg.arm_block_reason() {
            let rec = ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::Blocked,
                source: req.source.clone(),
                symbol: sym,
                side: req.side.clone(),
                notional_usd: 0.0,
                detail: reason.into(),
            };
            self.record_action(rec.clone());
            return rec;
        }
        if !self.cfg.allowlist.contains(&req.source.trim().to_ascii_lowercase()) {
            let rec = ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::Blocked,
                source: req.source.clone(),
                symbol: sym,
                side: req.side.clone(),
                notional_usd: 0.0,
                detail: format!("strategy '{}' not in TRADOOR_LIVE_STRATEGIES", req.source),
            };
            self.record_action(rec.clone());
            return rec;
        }

        let plan = match build_entry_and_stop_orders(req, self.cfg.max_order_usd, now) {
            Ok(p) => p,
            Err(reason) => {
                let rec = ExecActionRecord {
                    at: now,
                    kind: ExecOutcomeKind::Blocked,
                    source: req.source.clone(),
                    symbol: sym,
                    side: req.side.clone(),
                    notional_usd: 0.0,
                    detail: reason,
                };
                self.record_action(rec.clone());
                return rec;
            }
        };

        // Check total live notional & daily loss ceiling atomically before sending.
        {
            let Ok(mut rt) = self.rt.lock() else {
                return ExecActionRecord {
                    at: now,
                    kind: ExecOutcomeKind::Failed,
                    source: req.source.clone(),
                    symbol: plan.symbol,
                    side: req.side.clone(),
                    notional_usd: plan.notional_usd,
                    detail: "runtime lock poisoned".into(),
                };
            };
            let day = now.div_euclid(DAY_MS);
            if rt.day_bucket != day {
                rt.day_bucket = day;
                rt.daily_realized_pnl_usd = 0.0;
            }
            if rt.daily_realized_pnl_usd <= -self.cfg.max_daily_loss_usd {
                let rec = ExecActionRecord {
                    at: now,
                    kind: ExecOutcomeKind::Killed,
                    source: req.source.clone(),
                    symbol: plan.symbol,
                    side: req.side.clone(),
                    notional_usd: plan.notional_usd,
                    detail: "daily loss limit reached".into(),
                };
                push_action(&mut rt, rec.clone());
                drop(rt);
                let _ = self.engage_kill_switch("daily_loss_cap_reached");
                return rec;
            }
            let current_gross: f64 = rt.tracked_positions.values().map(|v| v.abs()).sum();
            if current_gross + plan.notional_usd > self.cfg.max_total_usd + 1e-6 {
                let rec = ExecActionRecord {
                    at: now,
                    kind: ExecOutcomeKind::Blocked,
                    source: req.source.clone(),
                    symbol: plan.symbol,
                    side: req.side.clone(),
                    notional_usd: plan.notional_usd,
                    detail: format!(
                        "total live notional cap exceeded (${:.2} + ${:.2} > ${:.2})",
                        current_gross, plan.notional_usd, self.cfg.max_total_usd
                    ),
                };
                push_action(&mut rt, rec.clone());
                return rec;
            }
        }

        if self.cfg.mode == ExecMode::DryRun {
            let signed = if plan.entry_side == "BUY" {
                plan.notional_usd
            } else {
                -plan.notional_usd
            };
            if let Ok(mut rt) = self.rt.lock() {
                *rt.tracked_positions.entry(plan.symbol.clone()).or_insert(0.0) += signed;
            }
            let rec = ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::DryRunSimulated,
                source: req.source.clone(),
                symbol: plan.symbol.clone(),
                side: req.side.clone(),
                notional_usd: plan.notional_usd,
                detail: format!(
                    "DRY_RUN {} {} qty={} + STOP_MARKET {} @ {}",
                    plan.entry_side, plan.symbol, plan.quantity, plan.stop_side, plan.stop_price
                ),
            };
            tracing::info!(
                source = %req.source,
                symbol = %plan.symbol,
                side = %plan.entry_side,
                qty = %plan.quantity,
                stop = %plan.stop_price,
                notional_usd = plan.notional_usd,
                "live_exec dry-run order simulated"
            );
            self.record_action(rec.clone());
            return rec;
        }

        // Testnet / Live execution against Binance USD-M Futures REST API.
        let Some(base_url) = self.cfg.mode.base_url() else {
            return ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::Disabled,
                source: req.source.clone(),
                symbol: plan.symbol,
                side: req.side.clone(),
                notional_usd: plan.notional_usd,
                detail: "no base_url for mode".into(),
            };
        };

        let entry_params = vec![
            ("symbol", plan.symbol.clone()),
            ("side", plan.entry_side.to_string()),
            ("type", "MARKET".to_string()),
            ("quantity", plan.quantity.clone()),
            ("newClientOrderId", plan.client_order_id.clone()),
            ("timestamp", now.to_string()),
        ];
        if let Err(err) = self.post_signed(base_url, "/fapi/v1/order", &entry_params).await {
            let rec = ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::Failed,
                source: req.source.clone(),
                symbol: plan.symbol,
                side: req.side.clone(),
                notional_usd: plan.notional_usd,
                detail: format!("entry order failed: {err}"),
            };
            self.record_action(rec.clone());
            return rec;
        }

        // Mandatory exchange-side STOP_MARKET protection immediately after entry fill.
        let stop_params = vec![
            ("symbol", plan.symbol.clone()),
            ("side", plan.stop_side.to_string()),
            ("type", "STOP_MARKET".to_string()),
            ("stopPrice", plan.stop_price.clone()),
            ("quantity", plan.quantity.clone()),
            ("reduceOnly", "true".to_string()),
            ("newClientOrderId", plan.stop_client_order_id.clone()),
            ("timestamp", now_ms().to_string()),
        ];
        if let Err(err) = self.post_signed(base_url, "/fapi/v1/order", &stop_params).await {
            // Emergency flatten + engage kill switch so no unprotected position remains open!
            let flatten_params = vec![
                ("symbol", plan.symbol.clone()),
                ("side", plan.stop_side.to_string()),
                ("type", "MARKET".to_string()),
                ("quantity", plan.quantity.clone()),
                ("reduceOnly", "true".to_string()),
                ("timestamp", now_ms().to_string()),
            ];
            let _ = self.post_signed(base_url, "/fapi/v1/order", &flatten_params).await;
            let _ = self.engage_kill_switch(&format!("stop_order_failed_flattened_{}: {err}", plan.symbol));
            let rec = ExecActionRecord {
                at: now,
                kind: ExecOutcomeKind::Failed,
                source: req.source.clone(),
                symbol: plan.symbol,
                side: req.side.clone(),
                notional_usd: plan.notional_usd,
                detail: format!("protective stop failed; emergency flatten attempted & kill switch engaged: {err}"),
            };
            self.record_action(rec.clone());
            return rec;
        }

        let signed = if plan.entry_side == "BUY" {
            plan.notional_usd
        } else {
            -plan.notional_usd
        };
        if let Ok(mut rt) = self.rt.lock() {
            *rt.tracked_positions.entry(plan.symbol.clone()).or_insert(0.0) += signed;
        }
        let rec = ExecActionRecord {
            at: now,
            kind: ExecOutcomeKind::Submitted,
            source: req.source.clone(),
            symbol: plan.symbol,
            side: req.side.clone(),
            notional_usd: plan.notional_usd,
            detail: format!("submitted entry + STOP_MARKET @ {}", plan.stop_price),
        };
        self.record_action(rec.clone());
        rec
    }

    async fn post_signed(&self, base_url: &str, path: &str, params: &[(&str, String)]) -> Result<Value, String> {
        let qs = build_signed_query(params, &self.cfg.api_secret);
        let url = format!("{base_url}{path}?{qs}");
        let res = self
            .http
            .post(&url)
            .header("X-MBX-APIKEY", &self.cfg.api_key)
            .send()
            .await
            .map_err(|e| format!("http error: {e}"))?;
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!("HTTP {}: {}", status.as_u16(), text.chars().take(180).collect::<String>()));
        }
        serde_json::from_str(&text).map_err(|e| format!("json parse error: {e}"))
    }

    /// Best-effort cancels open orders across tracked symbols on exchange after kill switch.
    pub async fn cancel_open_orders_best_effort(&self) {
        let Some(base_url) = self.cfg.mode.base_url() else { return };
        if self.cfg.api_key.is_empty() || self.cfg.api_secret.is_empty() {
            return;
        }
        let syms: Vec<String> = self
            .rt
            .lock()
            .map(|rt| rt.tracked_positions.keys().cloned().collect())
            .unwrap_or_default();
        for sym in syms {
            let qs = build_signed_query(
                &[("symbol", sym.clone()), ("timestamp", now_ms().to_string())],
                &self.cfg.api_secret,
            );
            let url = format!("{base_url}/fapi/v1/allOpenOrders?{qs}");
            let _ = self
                .http
                .delete(&url)
                .header("X-MBX-APIKEY", &self.cfg.api_key)
                .send()
                .await;
        }
    }

    /// Spawns a 60s background reconciliation & daily realized-PnL monitor.
    /// Strictly a no-op unless mode is `testnet` or `live` and armed.
    pub fn spawn_reconcile_loop(self: Arc<Self>) {
        let Some(base_url) = self.cfg.mode.base_url() else { return };
        if self.cfg.arm_block_reason().is_some() {
            return;
        }
        tokio::spawn(async move {
            let mut iv = tokio::time::interval(Duration::from_secs(60));
            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            iv.tick().await; // skip immediate boot tick
            loop {
                iv.tick().await;
                if self.is_killed() {
                    break;
                }
                if let Ok(snaps) = self.fetch_exchange_positions(base_url).await {
                    let _ = self.apply_reconcile_snapshot(&snaps, now_ms());
                }
                if let Ok(day_pnl) = self.fetch_utc_day_realized_pnl(base_url).await {
                    self.sync_utc_day_realized_pnl(day_pnl, now_ms());
                }
            }
        });
    }

    async fn fetch_exchange_positions(&self, base_url: &str) -> Result<Vec<PositionSnapshot>, String> {
        let qs = build_signed_query(&[("timestamp", now_ms().to_string())], &self.cfg.api_secret);
        let url = format!("{base_url}/fapi/v2/positionRisk?{qs}");
        let res = self
            .http
            .get(&url)
            .header("X-MBX-APIKEY", &self.cfg.api_key)
            .send()
            .await
            .map_err(|e| format!("positionRisk http error: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("positionRisk HTTP {}", res.status().as_u16()));
        }
        let text = res.text().await.map_err(|e| format!("positionRisk body: {e}"))?;
        let rows: Vec<Value> = serde_json::from_str(&text).map_err(|e| format!("positionRisk json: {e}"))?;
        let mut out = Vec::new();
        for r in rows {
            let Some(sym) = r["symbol"].as_str() else { continue };
            let amt: f64 = r["positionAmt"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let mark: f64 = r["markPrice"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let signed_usd = amt * mark;
            if signed_usd.abs() >= 1.0 {
                out.push(PositionSnapshot {
                    symbol: sym.to_string(),
                    signed_notional_usd: signed_usd,
                });
            }
        }
        Ok(out)
    }

    async fn fetch_utc_day_realized_pnl(&self, base_url: &str) -> Result<f64, String> {
        let now = now_ms();
        let day_start = now - now.rem_euclid(DAY_MS);
        let qs = build_signed_query(
            &[
                ("incomeType", "REALIZED_PNL".into()),
                ("startTime", day_start.to_string()),
                ("limit", "1000".into()),
                ("timestamp", now.to_string()),
            ],
            &self.cfg.api_secret,
        );
        let url = format!("{base_url}/fapi/v1/income?{qs}");
        let res = self
            .http
            .get(&url)
            .header("X-MBX-APIKEY", &self.cfg.api_key)
            .send()
            .await
            .map_err(|e| format!("income http error: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("income HTTP {}", res.status().as_u16()));
        }
        let text = res.text().await.map_err(|e| format!("income body: {e}"))?;
        let rows: Vec<Value> = serde_json::from_str(&text).map_err(|e| format!("income json: {e}"))?;
        let sum: f64 = rows
            .iter()
            .filter_map(|r| r["income"].as_str().and_then(|s| s.parse::<f64>().ok()))
            .filter(|v| v.is_finite())
            .sum();
        Ok(sum)
    }

    fn sync_utc_day_realized_pnl(&self, total_day_pnl_usd: f64, now: i64) {
        let delta = {
            let Ok(mut rt) = self.rt.lock() else { return };
            let day = now.div_euclid(DAY_MS);
            if rt.day_bucket != day {
                rt.day_bucket = day;
                rt.daily_realized_pnl_usd = 0.0;
            }
            total_day_pnl_usd - rt.daily_realized_pnl_usd
        };
        if delta.abs() > 1e-6 {
            let _ = self.note_realized_pnl(delta, now);
        }
    }

    fn record_action(&self, rec: ExecActionRecord) {
        if let Ok(mut rt) = self.rt.lock() {
            push_action(&mut rt, rec);
        }
    }

    /// Compact desk health summary for `/api/admin/status` (zero secrets).
    pub fn health_summary(&self) -> Value {
        let killed = self.is_killed();
        let armed = self.is_armed();
        let (daily_pnl, tracked_gross) = self
            .rt
            .lock()
            .map(|rt| {
                let g: f64 = rt.tracked_positions.values().map(|v| v.abs()).sum();
                (rt.daily_realized_pnl_usd, g)
            })
            .unwrap_or((0.0, 0.0));
        json!({
            "mode": self.cfg.mode.as_str(),
            "armed": armed,
            "killed": killed,
            "dailyPnlUsd": (daily_pnl * 100.0).round() / 100.0,
            "trackedGrossUsd": (tracked_gross * 100.0).round() / 100.0,
        })
    }

    /// Full operator status JSON for `GET /api/live-exec/status` (never exposes keys/secrets).
    pub fn status_json(&self) -> Value {
        let mut allowlist: Vec<String> = self.cfg.allowlist.iter().cloned().collect();
        allowlist.sort();
        let killed = self.is_killed();
        let killed_at = self.killed_at.load(Ordering::SeqCst);
        let block = self.cfg.arm_block_reason();
        let (kill_reason, daily_pnl, positions, recent, last_reconcile) = self
            .rt
            .lock()
            .map(|rt| {
                let pos: Vec<Value> = rt
                    .tracked_positions
                    .iter()
                    .map(|(s, &u)| json!({ "symbol": s, "signedNotionalUsd": (u * 100.0).round() / 100.0 }))
                    .collect();
                (
                    rt.kill_reason.clone(),
                    rt.daily_realized_pnl_usd,
                    pos,
                    rt.recent_actions.iter().cloned().collect::<Vec<_>>(),
                    rt.last_reconcile.clone(),
                )
            })
            .unwrap_or_else(|_| (None, 0.0, Vec::new(), Vec::new(), None));
        json!({
            "mode": self.cfg.mode.as_str(),
            "armed": !killed && block.is_none(),
            "armBlockReason": block,
            "killed": killed,
            "killedAt": (killed_at > 0).then_some(killed_at),
            "killReason": kill_reason,
            "apiKeysConfigured": !self.cfg.api_key.is_empty() && !self.cfg.api_secret.is_empty(),
            "allowlist": allowlist,
            "caps": {
                "maxOrderUsd": self.cfg.max_order_usd,
                "maxTotalUsd": self.cfg.max_total_usd,
                "maxDailyLossUsd": self.cfg.max_daily_loss_usd,
            },
            "dailyRealizedPnlUsd": (daily_pnl * 100.0).round() / 100.0,
            "trackedPositions": positions,
            "lastReconcile": last_reconcile,
            "recentActions": recent,
            "now": now_ms(),
        })
    }
}

fn push_action(rt: &mut LiveExecRuntime, rec: ExecActionRecord) {
    rt.recent_actions.push_front(rec);
    while rt.recent_actions.len() > MAX_RECENT_ACTIONS {
        rt.recent_actions.pop_back();
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Deserialize)]
pub struct KillBody {
    pub reason: Option<String>,
}

/// `GET /api/live-exec/status` — guarded by operator auth on proxied hosts.
pub async fn get_status(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    require_operator_auth(&state, &headers, "read live execution status").await?;
    Ok(Json(state.live_exec.status_json()))
}

/// `POST /api/live-exec/kill` — strictly admin-guarded emergency kill switch.
pub async fn post_kill(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<KillBody>>,
) -> ApiResult<Json<Value>> {
    require_strict_admin_auth(&state, &headers, "engage live execution kill switch")?;
    let reason = body
        .and_then(|Json(b)| b.reason)
        .unwrap_or_else(|| "api_kill_switch".into());
    let resp = state.live_exec.engage_kill_switch(&reason);
    let exec = state.live_exec.clone();
    tokio::spawn(async move {
        exec.cancel_open_orders_best_effort().await;
    });
    Ok(Json(resp))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_req(source: &str, risk_mult: f64) -> SignalOrderRequest {
        SignalOrderRequest {
            source: source.into(),
            coin: "BTC".into(),
            side: "long".into(),
            entry_price: 90_000.0,
            stop_price: 89_100.0, // 1.0% stop
            risk_mult,
            paper_trade_id: Some(42),
        }
    }

    #[test]
    fn default_mode_is_off_and_live_requires_explicit_confirmation_and_keys() {
        let off = LiveExecConfig::default();
        assert_eq!(off.mode, ExecMode::Off);
        assert!(off.arm_block_reason().is_some());

        let mut live = LiveExecConfig {
            mode: ExecMode::Live,
            confirm: "yes".into(),
            allowlist: ["gate_alert".into()].into_iter().collect(),
            api_key: "k".into(),
            api_secret: "s".into(),
            ..Default::default()
        };
        assert_eq!(
            live.arm_block_reason(),
            Some("TRADOOR_LIVE_CONFIRM must equal I_ACCEPT_REAL_LOSSES")
        );
        live.confirm = LIVE_CONFIRM_PHRASE.into();
        assert_eq!(live.arm_block_reason(), None);

        live.allowlist.clear();
        assert_eq!(live.arm_block_reason(), Some("TRADOOR_LIVE_STRATEGIES allowlist is empty"));
    }

    #[test]
    fn hmac_sha256_matches_binance_futures_signing_vector() {
        // Official Binance API docs HMAC-SHA256 example vector:
        let secret = "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j";
        let payload = "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559";
        assert_eq!(
            sign_hmac_sha256(secret, payload),
            "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    #[test]
    fn order_plan_validates_stop_side_distance_and_pairs_mandatory_stop_market() {
        let plan = build_entry_and_stop_orders(&sample_req("gate_alert", 1.0), 100.0, 1_770_000_000_000).unwrap();
        assert_eq!(plan.symbol, "BTCUSDT");
        assert_eq!(plan.entry_side, "BUY");
        assert_eq!(plan.stop_side, "SELL");
        assert_eq!(plan.quantity, "0.001"); // floor(100/90000 to 3 dec) = 0.001 BTC (~$90)
        assert_eq!(plan.stop_price, "89100.0");
        assert!(plan.client_order_id.starts_with("wt_e_"));
        assert!(plan.stop_client_order_id.starts_with("wt_s_"));

        // Shadow trade (risk_mult = 0.0) must be refused.
        assert!(build_entry_and_stop_orders(&sample_req("gate_alert", 0.0), 100.0, 1).is_err());

        // Stop on wrong side of entry must be refused.
        let mut bad_stop = sample_req("gate_alert", 1.0);
        bad_stop.stop_price = 91_000.0;
        assert!(build_entry_and_stop_orders(&bad_stop, 100.0, 1).is_err());

        // Stop > 5% away must be refused.
        let mut wide_stop = sample_req("gate_alert", 1.0);
        wide_stop.stop_price = 80_000.0;
        assert!(build_entry_and_stop_orders(&wide_stop, 100.0, 1).is_err());
    }

    #[tokio::test]
    async fn dry_run_enforces_allowlist_notional_caps_daily_loss_and_kill_switch() {
        let cfg = LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["gate_alert".into()].into_iter().collect(),
            max_order_usd: 100.0,
            max_total_usd: 150.0,
            max_daily_loss_usd: 50.0,
            ..Default::default()
        };
        let exec = LiveExecutor::new(cfg);
        assert!(exec.is_armed());

        // Strategy outside allowlist is blocked.
        let r0 = exec.submit_signal(&sample_req("ai", 1.0)).await;
        assert_eq!(r0.kind, ExecOutcomeKind::Blocked);

        // First allowed order (~$90) simulates cleanly.
        let r1 = exec.submit_signal(&sample_req("gate_alert", 1.0)).await;
        assert_eq!(r1.kind, ExecOutcomeKind::DryRunSimulated);
        assert!(r1.detail.contains("STOP_MARKET"));

        // Second order would exceed $150 total cap ($90 + $90 > $150) -> blocked!
        let r2 = exec.submit_signal(&sample_req("gate_alert", 1.0)).await;
        assert_eq!(r2.kind, ExecOutcomeKind::Blocked);
        assert!(r2.detail.contains("total live notional cap"));

        // Daily loss reaching -$50 auto-engages kill switch.
        assert!(exec.note_realized_pnl(-55.0, now_ms()));
        assert!(exec.is_killed());
        assert!(!exec.is_armed());

        // Status JSON never exposes secrets.
        let st = exec.status_json();
        assert_eq!(st["killed"], true);
        assert!(st.get("apiSecret").is_none());
    }

    #[test]
    fn reconcile_positions_detects_unexpected_exposure_and_auto_kills() {
        let cfg = LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["gate_alert".into()].into_iter().collect(),
            ..Default::default()
        };
        let exec = LiveExecutor::new(cfg);

        // Clean empty reconciliation passes.
        let ok = exec.apply_reconcile_snapshot(&[], 1000);
        assert!(ok.ok);
        assert!(!exec.is_killed());

        // Unexpected exchange position triggers mismatch & engages kill switch!
        let bad = exec.apply_reconcile_snapshot(
            &[PositionSnapshot { symbol: "ETHUSDT".into(), signed_notional_usd: 250.0 }],
            2000,
        );
        assert!(!bad.ok);
        assert!(bad.mismatches[0].contains("unexpected exchange position"));
        assert!(exec.is_killed());
    }
}
