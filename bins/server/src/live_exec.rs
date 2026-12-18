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
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_trade::hyperliquid::{self as hl_sign, MsgPack};

use crate::api::{ApiResult, AppState};
use crate::decisions::{require_operator_auth, require_strict_admin_auth};
use crate::paper_trades::PaperTradeRow;

pub const LIVE_CONFIRM_PHRASE: &str = "I_ACCEPT_REAL_LOSSES";
pub const BINANCE_FUTURES_MAINNET: &str = "https://fapi.binance.com";
pub const BINANCE_FUTURES_TESTNET: &str = "https://testnet.binancefuture.com";
pub const HYPERLIQUID_MAINNET: &str = "https://api.hyperliquid.xyz";
pub const HYPERLIQUID_TESTNET: &str = "https://api.hyperliquid-testnet.xyz";

const HL_META_TTL_MS: i64 = 10 * 60_000;
const HL_IOC_SLIPPAGE_PCT: f64 = 0.015;
const HL_CLOSE_SLIPPAGE_PCT: f64 = 0.025;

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

    pub fn hl_base_url(self) -> Option<&'static str> {
        match self {
            Self::Testnet => Some(HYPERLIQUID_TESTNET),
            Self::Live => Some(HYPERLIQUID_MAINNET),
            Self::Off | Self::DryRun => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecVenue {
    #[default]
    Binance,
    Hyperliquid,
}

impl ExecVenue {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "hyperliquid" | "hyperliquid-perp" | "hl" => Self::Hyperliquid,
            _ => Self::Binance,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Hyperliquid => "hyperliquid",
        }
    }
}

pub fn parse_hex_key_32(raw: &str) -> Option<[u8; 32]> {
    let hex = raw.trim().strip_prefix("0x").or_else(|| raw.trim().strip_prefix("0X")).unwrap_or(raw.trim());
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    tradoor_trade::address(&out)?;
    Some(out)
}

pub fn parse_hex_addr_20(raw: &str) -> Option<[u8; 20]> {
    let hex = raw.trim().strip_prefix("0x").or_else(|| raw.trim().strip_prefix("0X")).unwrap_or(raw.trim());
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

fn fmt_addr_20(addr: &[u8; 20]) -> String {
    let mut s = String::with_capacity(42);
    s.push_str("0x");
    for b in addr {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

/// Deterministic 16-byte Hyperliquid `cloid` prefixed with Tradoor's `0x7d0a` tag.
pub fn hl_cloid(seed: u64, is_stop: bool) -> String {
    let tag: u8 = if is_stop { 0x51 } else { 0x01 };
    format!("0x7d0a{tag:02x}0000000000{seed:016x}")
}

#[derive(Clone)]
pub struct LiveExecConfig {
    pub mode: ExecMode,
    pub venue: ExecVenue,
    pub confirm: String,
    pub allowlist: HashSet<String>,
    pub max_order_usd: f64,
    pub max_total_usd: f64,
    pub max_daily_loss_usd: f64,
    pub api_key: String,
    pub api_secret: String,
    /// Optional Hyperliquid agent private key (`TRADOOR_LIVE_HL_PRIVATE_KEY`, 64 hex chars; never logged).
    pub hl_private_key: String,
    /// Optional Hyperliquid master account address for position/PnL reads (`TRADOOR_LIVE_HL_ACCOUNT`).
    pub hl_account_address: String,
    /// Optional Hyperliquid vault address (`TRADOOR_LIVE_HL_VAULT`).
    pub hl_vault_address: Option<String>,
}

impl std::fmt::Debug for LiveExecConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveExecConfig")
            .field("mode", &self.mode)
            .field("venue", &self.venue)
            .field("allowlist", &self.allowlist)
            .field("max_order_usd", &self.max_order_usd)
            .field("max_total_usd", &self.max_total_usd)
            .field("max_daily_loss_usd", &self.max_daily_loss_usd)
            .field("api_key", &if self.api_key.is_empty() { "<empty>" } else { "<redacted>" })
            .field("api_secret", &if self.api_secret.is_empty() { "<empty>" } else { "<redacted>" })
            .field("hl_private_key", &if self.hl_private_key.is_empty() { "<empty>" } else { "<redacted>" })
            .field("hl_account_address", &self.hl_account_address)
            .field("hl_vault_address", &self.hl_vault_address)
            .finish()
    }
}

impl Default for LiveExecConfig {
    fn default() -> Self {
        Self {
            mode: ExecMode::Off,
            venue: ExecVenue::Binance,
            confirm: String::new(),
            allowlist: HashSet::new(),
            max_order_usd: DEFAULT_MAX_ORDER_USD,
            max_total_usd: DEFAULT_MAX_TOTAL_USD,
            max_daily_loss_usd: DEFAULT_MAX_DAILY_LOSS_USD,
            api_key: String::new(),
            api_secret: String::new(),
            hl_private_key: String::new(),
            hl_account_address: String::new(),
            hl_vault_address: None,
        }
    }
}

impl LiveExecConfig {
    pub fn from_env() -> Self {
        let mode = std::env::var("TRADOOR_LIVE_EXEC")
            .ok()
            .map(|v| ExecMode::parse(&v))
            .unwrap_or(ExecMode::Off);
        let venue = std::env::var("TRADOOR_LIVE_VENUE")
            .ok()
            .map(|v| ExecVenue::parse(&v))
            .unwrap_or(ExecVenue::Binance);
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
        let hl_private_key = std::env::var("TRADOOR_LIVE_HL_PRIVATE_KEY")
            .unwrap_or_default()
            .trim()
            .to_string();
        let hl_account_address = std::env::var("TRADOOR_LIVE_HL_ACCOUNT")
            .unwrap_or_default()
            .trim()
            .to_string();
        let hl_vault_address = std::env::var("TRADOOR_LIVE_HL_VAULT")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            mode,
            venue,
            confirm,
            allowlist,
            max_order_usd,
            max_total_usd,
            max_daily_loss_usd,
            api_key,
            api_secret,
            hl_private_key,
            hl_account_address,
            hl_vault_address,
        }
    }

    pub fn credentials_configured(&self) -> bool {
        match self.venue {
            ExecVenue::Binance => !self.api_key.is_empty() && !self.api_secret.is_empty(),
            ExecVenue::Hyperliquid => parse_hex_key_32(&self.hl_private_key).is_some(),
        }
    }

    /// Returns `None` iff the configuration satisfies all safety gates for its mode.
    pub fn arm_block_reason(&self) -> Option<&'static str> {
        let creds_err = match self.venue {
            ExecVenue::Binance => {
                if self.api_key.is_empty() || self.api_secret.is_empty() {
                    Some("missing TRADOOR_LIVE_API_KEY or TRADOOR_LIVE_API_SECRET")
                } else {
                    None
                }
            }
            ExecVenue::Hyperliquid => {
                if parse_hex_key_32(&self.hl_private_key).is_none() {
                    Some("missing or invalid TRADOOR_LIVE_HL_PRIVATE_KEY (64-char hex agent key)")
                } else if self.hl_vault_address.as_deref().is_some_and(|v| parse_hex_addr_20(v).is_none()) {
                    Some("invalid TRADOOR_LIVE_HL_VAULT address")
                } else if !self.hl_account_address.is_empty() && parse_hex_addr_20(&self.hl_account_address).is_none() {
                    Some("invalid TRADOOR_LIVE_HL_ACCOUNT address")
                } else if self.hl_account_address.is_empty() && self.hl_vault_address.is_none() {
                    Some("missing TRADOOR_LIVE_HL_ACCOUNT (or TRADOOR_LIVE_HL_VAULT) for Hyperliquid position/PnL reconciliation")
                } else {
                    None
                }
            }
        };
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
                } else {
                    creds_err
                }
            }
            ExecMode::Live => {
                if self.confirm.trim() != LIVE_CONFIRM_PHRASE {
                    Some("TRADOOR_LIVE_CONFIRM must equal I_ACCEPT_REAL_LOSSES")
                } else if self.allowlist.is_empty() {
                    Some("TRADOOR_LIVE_STRATEGIES allowlist is empty")
                } else {
                    creds_err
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
    /// Optional per-strategy notional ceiling (always clamped to `<= max_order_usd`).
    pub max_notional_override_usd: Option<f64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_client_order_id: Option<String>,
}

impl ExecActionRecord {
    fn simple(
        at: i64,
        kind: ExecOutcomeKind,
        source: String,
        symbol: String,
        side: String,
        notional_usd: f64,
        detail: String,
    ) -> Self {
        Self {
            at,
            kind,
            source,
            symbol,
            side,
            notional_usd,
            detail,
            quantity: None,
            stop_client_order_id: None,
        }
    }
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

/// Hyperliquid perpetual coin naming preserves `k`-prefixed coins (`kPEPE`, `kSHIB`, `kBONK`)
/// including mapping Binance/canonical `1000PEPE` -> `kPEPE`, and native symbols (`HYPE`, `BTC`).
pub fn hl_coin_name(coin: &str) -> String {
    let t = coin.trim();
    let stripped = t
        .strip_suffix("USDT")
        .or_else(|| t.strip_suffix("usdt"))
        .filter(|s| !s.is_empty())
        .unwrap_or(t);
    let up = stripped.to_ascii_uppercase();
    if let Some(rest) = up.strip_prefix("1000").or_else(|| up.strip_prefix('K'))
        && matches!(rest, "PEPE" | "SHIB" | "BONK" | "FLOKI" | "LUNC" | "NEIRO" | "DOGS")
    {
        return format!("k{rest}");
    }
    up
}

fn venue_symbol_for_coin(venue: ExecVenue, coin: &str) -> String {
    match venue {
        ExecVenue::Binance => symbol_for_coin(coin),
        ExecVenue::Hyperliquid => hl_coin_name(coin),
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
#[allow(dead_code)]
pub fn build_entry_and_stop_orders(
    req: &SignalOrderRequest,
    max_order_usd: f64,
    now_ms: i64,
) -> Result<OrderPlan, String> {
    build_entry_and_stop_orders_for_venue(req, max_order_usd, now_ms, ExecVenue::Binance)
}

/// Venue-aware order planner: Binance USD-M enforces `$5` minimum and Binance lot decimals;
/// Hyperliquid enforces `$10` minimum and 5-decimal BTC-compatible micro-capital pre-planning
/// (exact `szDecimals` from `/info` `meta` is enforced again before signing).
pub fn build_entry_and_stop_orders_for_venue(
    req: &SignalOrderRequest,
    max_order_usd: f64,
    now_ms: i64,
    venue: ExecVenue,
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
    if !(MIN_STOP_DIST_PCT - 1e-9..=MAX_STOP_DIST_PCT + 1e-9).contains(&dist_pct) {
        return Err(format!(
            "stop distance {:.2}% outside safe bounds ({:.1}%..{:.1}%)",
            dist_pct * 100.0,
            MIN_STOP_DIST_PCT * 100.0,
            MAX_STOP_DIST_PCT * 100.0,
        ));
    }
    let effective_cap = req
        .max_notional_override_usd
        .filter(|v| v.is_finite() && *v > 0.0)
        .map_or(max_order_usd, |ov| ov.min(max_order_usd));
    let notional_usd = (effective_cap * req.risk_mult.min(1.0)).min(effective_cap);
    let min_notional = match venue {
        ExecVenue::Binance => 5.0,
        ExecVenue::Hyperliquid => 10.0,
    };
    if notional_usd < min_notional {
        return Err(format!(
            "notional ${notional_usd:.2} below ${min_notional:.0} {} minimum",
            venue.as_str()
        ));
    }
    let symbol = venue_symbol_for_coin(venue, &req.coin);
    let qdec = match venue {
        ExecVenue::Binance => qty_decimals(&symbol),
        ExecVenue::Hyperliquid => 5,
    };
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

type HlMetaCache = (i64, HashMap<String, (u32, u32)>);

pub struct LiveExecutor {
    cfg: LiveExecConfig,
    killed: AtomicBool,
    killed_at: AtomicI64,
    hl_nonce: AtomicU64,
    hl_meta: tokio::sync::RwLock<HlMetaCache>,
    submit_lock: tokio::sync::Mutex<()>,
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
                tracing::warn!(mode = cfg.mode.as_str(), venue = cfg.venue.as_str(), reason, "live_exec configured but NOT armed");
            } else {
                tracing::warn!(
                    mode = cfg.mode.as_str(),
                    venue = cfg.venue.as_str(),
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
            hl_nonce: AtomicU64::new(now.max(0) as u64),
            hl_meta: tokio::sync::RwLock::new((0, HashMap::new())),
            submit_lock: tokio::sync::Mutex::new(()),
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

    pub fn venue(&self) -> ExecVenue {
        self.cfg.venue
    }

    /// Derived EVM address of the configured Hyperliquid trading key (safe to expose in status; never logs key).
    pub fn hl_signer_address(&self) -> Option<String> {
        let key = parse_hex_key_32(&self.cfg.hl_private_key)?;
        let addr = tradoor_trade::address(&key)?;
        Some(fmt_addr_20(&addr))
    }

    fn hl_query_user(&self) -> Option<String> {
        if let Some(vault) = self.cfg.hl_vault_address.as_deref()
            && parse_hex_addr_20(vault).is_some()
        {
            return Some(vault.to_ascii_lowercase());
        }
        if !self.cfg.hl_account_address.is_empty() && parse_hex_addr_20(&self.cfg.hl_account_address).is_some() {
            return Some(self.cfg.hl_account_address.to_ascii_lowercase());
        }
        self.hl_signer_address()
    }

    fn hl_next_nonce(&self) -> u64 {
        let now = now_ms().max(1) as u64;
        loop {
            let prev = self.hl_nonce.load(Ordering::SeqCst);
            let next = now.max(prev.saturating_add(1));
            if self
                .hl_nonce
                .compare_exchange(prev, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return next;
            }
        }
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

    /// Close a previously submitted live/dry-run signal position when its parent strategy exits:
    /// - In `DryRun`: subtracts the exact recorded `live_notional_usd` from `tracked_positions`.
    /// - In `Testnet`/`Live`: cancels the paired `STOP_MARKET` order by `origClientOrderId` (best-effort),
    ///   submits a `reduceOnly=true` MARKET close for `live_qty`, and updates `tracked_positions`.
    pub async fn close_signal_position(
        &self,
        source: &str,
        coin: &str,
        entry_side: &str,
        live_notional_usd: f64,
        live_qty: Option<&str>,
        stop_client_order_id: Option<&str>,
    ) -> ExecActionRecord {
        let now = now_ms();
        let sym = venue_symbol_for_coin(self.cfg.venue, coin);
        let is_long = entry_side.eq_ignore_ascii_case("long") || entry_side.eq_ignore_ascii_case("buy");
        let close_side = if is_long { "SELL" } else { "BUY" };
        let delta = if is_long { -live_notional_usd } else { live_notional_usd };

        if self.cfg.mode == ExecMode::Off {
            return ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Disabled,
                source.into(),
                sym,
                close_side.into(),
                0.0,
                "mode is off".into(),
            );
        }

        if self.cfg.mode == ExecMode::DryRun {
            if live_notional_usd.is_finite() && live_notional_usd > 0.0
                && let Ok(mut rt) = self.rt.lock()
                && let Some(cur) = rt.tracked_positions.get_mut(&sym)
            {
                *cur += delta;
                if cur.abs() < 1.0 {
                    rt.tracked_positions.remove(&sym);
                }
            }
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::DryRunSimulated,
                source.into(),
                sym.clone(),
                close_side.into(),
                live_notional_usd.max(0.0),
                format!("DRY_RUN [{}] CLOSE {close_side} {sym} ${live_notional_usd:.2}", self.cfg.venue.as_str()),
            );
            self.record_action(rec.clone());
            return rec;
        }

        if self.cfg.venue == ExecVenue::Hyperliquid {
            return self
                .close_signal_position_hyperliquid(
                    now,
                    source,
                    &sym,
                    is_long,
                    close_side,
                    live_notional_usd,
                    delta,
                    live_qty,
                    stop_client_order_id,
                )
                .await;
        }

        let Some(base_url) = self.cfg.mode.base_url() else {
            return ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Disabled,
                source.into(),
                sym,
                close_side.into(),
                0.0,
                "no base_url for mode".into(),
            );
        };

        // 1. Best-effort cancel of paired exchange-side STOP_MARKET order (may already be filled/cancelled).
        if let Some(cid) = stop_client_order_id.filter(|s| !s.trim().is_empty()) {
            let qs = build_signed_query(
                &[
                    ("symbol", sym.clone()),
                    ("origClientOrderId", cid.to_string()),
                    ("timestamp", now.to_string()),
                ],
                &self.cfg.api_secret,
            );
            let url = format!("{base_url}/fapi/v1/order?{qs}");
            let _ = self
                .http
                .delete(&url)
                .header("X-MBX-APIKEY", &self.cfg.api_key)
                .send()
                .await;
        }

        // 2. Submit reduceOnly MARKET close for the exact recorded quantity.
        let Some(qty) = live_qty.map(str::trim).filter(|s| !s.is_empty()) else {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Failed,
                source.into(),
                sym,
                close_side.into(),
                live_notional_usd.max(0.0),
                "missing live_qty for reduceOnly close".into(),
            );
            self.record_action(rec.clone());
            return rec;
        };
        let close_params = vec![
            ("symbol", sym.clone()),
            ("side", close_side.to_string()),
            ("type", "MARKET".to_string()),
            ("quantity", qty.to_string()),
            ("reduceOnly", "true".to_string()),
            ("timestamp", now_ms().to_string()),
        ];
        match self.post_signed(base_url, "/fapi/v1/order", &close_params).await {
            Ok(_) => {
                if live_notional_usd.is_finite() && live_notional_usd > 0.0
                    && let Ok(mut rt) = self.rt.lock()
                    && let Some(cur) = rt.tracked_positions.get_mut(&sym)
                {
                    *cur += delta;
                    if cur.abs() < 1.0 {
                        rt.tracked_positions.remove(&sym);
                    }
                }
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Submitted,
                    source.into(),
                    sym,
                    close_side.into(),
                    live_notional_usd.max(0.0),
                    format!("submitted reduceOnly MARKET close qty={qty}"),
                );
                self.record_action(rec.clone());
                rec
            }
            Err(err) => {
                // If Binance reports ReduceOnly Order is rejected (-2022), position was already flat (e.g. stop filled).
                if err.contains("-2022")
                    && live_notional_usd.is_finite()
                    && live_notional_usd > 0.0
                    && let Ok(mut rt) = self.rt.lock()
                    && let Some(cur) = rt.tracked_positions.get_mut(&sym)
                {
                    *cur += delta;
                    if cur.abs() < 1.0 {
                        rt.tracked_positions.remove(&sym);
                    }
                }
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Failed,
                    source.into(),
                    sym,
                    close_side.into(),
                    live_notional_usd.max(0.0),
                    format!("reduceOnly close failed: {err}"),
                );
                self.record_action(rec.clone());
                rec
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
                ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Killed,
                    "kill_switch".into(),
                    "*".into(),
                    "flat".into(),
                    0.0,
                    final_reason.clone(),
                ),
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
            max_notional_override_usd: None,
        };
        self.submit_signal(&req).await
    }

    pub async fn submit_signal(&self, req: &SignalOrderRequest) -> ExecActionRecord {
        let now = now_ms();
        let sym = venue_symbol_for_coin(self.cfg.venue, &req.coin);
        if self.cfg.mode == ExecMode::Off {
            return ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Disabled,
                req.source.clone(),
                sym,
                req.side.clone(),
                0.0,
                "mode is off".into(),
            );
        }
        if self.is_killed() {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Killed,
                req.source.clone(),
                sym,
                req.side.clone(),
                0.0,
                "kill switch is engaged".into(),
            );
            self.record_action(rec.clone());
            return rec;
        }
        if let Some(reason) = self.cfg.arm_block_reason() {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Blocked,
                req.source.clone(),
                sym,
                req.side.clone(),
                0.0,
                reason.into(),
            );
            self.record_action(rec.clone());
            return rec;
        }
        if !self.cfg.allowlist.contains(&req.source.trim().to_ascii_lowercase()) {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Blocked,
                req.source.clone(),
                sym,
                req.side.clone(),
                0.0,
                format!("strategy '{}' not in TRADOOR_LIVE_STRATEGIES", req.source),
            );
            self.record_action(rec.clone());
            return rec;
        }

        let mut plan = match build_entry_and_stop_orders_for_venue(req, self.cfg.max_order_usd, now, self.cfg.venue) {
            Ok(p) => p,
            Err(reason) => {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Blocked,
                    req.source.clone(),
                    sym,
                    req.side.clone(),
                    0.0,
                    reason,
                );
                self.record_action(rec.clone());
                return rec;
            }
        };
        if self.cfg.venue == ExecVenue::Hyperliquid {
            plan.symbol = sym.clone();
            let seed = self.hl_next_nonce();
            plan.client_order_id = hl_cloid(seed, false);
            plan.stop_client_order_id = hl_cloid(seed, true);
        }

        // Serialize order admission & exchange submission so concurrent signals cannot breach `max_total_usd`.
        let _submit_guard = self.submit_lock.lock().await;
        if self.is_killed() {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Killed,
                req.source.clone(),
                plan.symbol,
                req.side.clone(),
                0.0,
                "kill switch is engaged".into(),
            );
            self.record_action(rec.clone());
            return rec;
        }

        // Check total live notional & daily loss ceiling atomically before sending.
        {
            let Ok(mut rt) = self.rt.lock() else {
                return ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Failed,
                    req.source.clone(),
                    plan.symbol,
                    req.side.clone(),
                    plan.notional_usd,
                    "runtime lock poisoned".into(),
                );
            };
            let day = now.div_euclid(DAY_MS);
            if rt.day_bucket != day {
                rt.day_bucket = day;
                rt.daily_realized_pnl_usd = 0.0;
            }
            if rt.daily_realized_pnl_usd <= -self.cfg.max_daily_loss_usd {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Killed,
                    req.source.clone(),
                    plan.symbol,
                    req.side.clone(),
                    plan.notional_usd,
                    "daily loss limit reached".into(),
                );
                push_action(&mut rt, rec.clone());
                drop(rt);
                let _ = self.engage_kill_switch("daily_loss_cap_reached");
                return rec;
            }
            let current_gross: f64 = rt.tracked_positions.values().map(|v| v.abs()).sum();
            if current_gross + plan.notional_usd > self.cfg.max_total_usd + 1e-6 {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Blocked,
                    req.source.clone(),
                    plan.symbol,
                    req.side.clone(),
                    plan.notional_usd,
                    format!(
                        "total live notional cap exceeded (${:.2} + ${:.2} > ${:.2})",
                        current_gross, plan.notional_usd, self.cfg.max_total_usd
                    ),
                );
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
                    "DRY_RUN [{}] {} {} qty={} + STOP_MARKET {} @ {}",
                    self.cfg.venue.as_str(),
                    plan.entry_side,
                    plan.symbol,
                    plan.quantity,
                    plan.stop_side,
                    plan.stop_price
                ),
                quantity: Some(plan.quantity.clone()),
                stop_client_order_id: Some(plan.stop_client_order_id.clone()),
            };
            tracing::info!(
                source = %req.source,
                venue = self.cfg.venue.as_str(),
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

        if self.cfg.venue == ExecVenue::Hyperliquid {
            return self.submit_signal_hyperliquid(req, &plan, now).await;
        }

        // Testnet / Live execution against Binance USD-M Futures REST API.
        let Some(base_url) = self.cfg.mode.base_url() else {
            return ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Disabled,
                req.source.clone(),
                plan.symbol,
                req.side.clone(),
                plan.notional_usd,
                "no base_url for mode".into(),
            );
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
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Failed,
                req.source.clone(),
                plan.symbol,
                req.side.clone(),
                plan.notional_usd,
                format!("entry order failed: {err}"),
            );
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
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Failed,
                req.source.clone(),
                plan.symbol,
                req.side.clone(),
                plan.notional_usd,
                format!("protective stop failed; emergency flatten attempted & kill switch engaged: {err}"),
            );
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
            quantity: Some(plan.quantity),
            stop_client_order_id: Some(plan.stop_client_order_id),
        };
        self.record_action(rec.clone());
        rec
    }

    async fn hl_post_json(&self, url: &str, body: &Value) -> Result<Value, String> {
        let payload = serde_json::to_string(body).map_err(|e| format!("HL json encode: {e}"))?;
        let res = self
            .http
            .post(url)
            .header("content-type", "application/json")
            .body(payload)
            .send()
            .await
            .map_err(|e| format!("HL http error: {e}"))?;
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!("HL HTTP {}: {}", status.as_u16(), text.chars().take(180).collect::<String>()));
        }
        serde_json::from_str(&text).map_err(|e| format!("HL json parse: {e}"))
    }

    async fn hl_resolve_asset(&self, base_url: &str, coin: &str) -> Result<(u32, u32), String> {
        let now = now_ms();
        {
            let guard = self.hl_meta.read().await;
            if now - guard.0 < HL_META_TTL_MS
                && let Some(&pair) = guard.1.get(coin)
            {
                return Ok(pair);
            }
        }
        let url = format!("{base_url}/info");
        let body = self.hl_post_json(&url, &json!({ "type": "meta" })).await?;
        let mut map = HashMap::new();
        if let Some(univ) = body["universe"].as_array() {
            for (idx, u) in univ.iter().enumerate() {
                if u["isDelisted"].as_bool() == Some(true) {
                    continue;
                }
                if let Some(name) = u["name"].as_str() {
                    let sz_dec = u["szDecimals"].as_u64().unwrap_or(2) as u32;
                    map.insert(name.to_string(), (idx as u32, sz_dec));
                }
            }
        }
        let found = map.get(coin).copied();
        {
            let mut guard = self.hl_meta.write().await;
            *guard = (now, map);
        }
        found.ok_or_else(|| format!("coin '{coin}' not listed on Hyperliquid perps"))
    }

    async fn hl_post_signed(
        &self,
        base_url: &str,
        action_pack: &MsgPack<'_>,
        action_json: Value,
    ) -> Result<Value, String> {
        let key = parse_hex_key_32(&self.cfg.hl_private_key)
            .ok_or_else(|| "invalid TRADOOR_LIVE_HL_PRIVATE_KEY".to_string())?;
        let vault_bytes = match self.cfg.hl_vault_address.as_deref() {
            Some(v) => Some(parse_hex_addr_20(v).ok_or_else(|| "invalid TRADOOR_LIVE_HL_VAULT".to_string())?),
            None => None,
        };
        let nonce = self.hl_next_nonce();
        let mainnet = self.cfg.mode == ExecMode::Live;
        let packed = hl_sign::pack(action_pack);
        let digest = hl_sign::l1_digest(&packed, nonce, vault_bytes.as_ref(), None, mainnet);
        let sig = tradoor_trade::sign(&digest, &key).ok_or_else(|| "secp256k1 sign failed".to_string())?;
        let payload = json!({
            "action": action_json,
            "nonce": nonce,
            "signature": {
                "r": hl_sign::hex_word(&sig[..32]),
                "s": hl_sign::hex_word(&sig[32..64]),
                "v": sig[64],
            },
            "vaultAddress": vault_bytes.as_ref().map(fmt_addr_20),
        });
        let url = format!("{base_url}/exchange");
        self.hl_post_json(&url, &payload).await
    }

    async fn submit_signal_hyperliquid(
        &self,
        req: &SignalOrderRequest,
        plan: &OrderPlan,
        now: i64,
    ) -> ExecActionRecord {
        let Some(base_url) = self.cfg.mode.hl_base_url() else {
            return ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Disabled,
                req.source.clone(),
                plan.symbol.clone(),
                req.side.clone(),
                plan.notional_usd,
                "no Hyperliquid base_url for mode".into(),
            );
        };
        let (asset_id, sz_dec) = match self.hl_resolve_asset(base_url, &plan.symbol).await {
            Ok(v) => v,
            Err(err) => {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Blocked,
                    req.source.clone(),
                    plan.symbol.clone(),
                    req.side.clone(),
                    0.0,
                    err,
                );
                self.record_action(rec.clone());
                return rec;
            }
        };
        let is_buy = plan.entry_side == "BUY";
        let raw_sz = hl_sign::round_size(plan.notional_usd / req.entry_price, sz_dec);
        if raw_sz <= 0.0 {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Blocked,
                req.source.clone(),
                plan.symbol.clone(),
                req.side.clone(),
                0.0,
                format!("Hyperliquid size for {} at ${:.2} rounded to 0 (szDecimals={sz_dec})", plan.symbol, plan.notional_usd),
            );
            self.record_action(rec.clone());
            return rec;
        }
        let eff_notional = raw_sz * req.entry_price;
        let slip_px = if is_buy {
            req.entry_price * (1.0 + HL_IOC_SLIPPAGE_PCT)
        } else {
            req.entry_price * (1.0 - HL_IOC_SLIPPAGE_PCT)
        };
        let entry_px_w = hl_sign::to_wire(hl_sign::round_price(slip_px, sz_dec));
        let stop_trig_w = hl_sign::to_wire(hl_sign::round_price(req.stop_price, sz_dec));
        let stop_lim_px = if is_buy {
            req.stop_price * (1.0 - HL_CLOSE_SLIPPAGE_PCT)
        } else {
            req.stop_price * (1.0 + HL_CLOSE_SLIPPAGE_PCT)
        };
        let stop_lim_w = hl_sign::to_wire(hl_sign::round_price(stop_lim_px, sz_dec));
        let qty_w = hl_sign::to_wire(raw_sz);

        // Atomic `normalTpsl` action: IOC entry order + exchange-side reduce-only market stop-loss!
        let (action_pack, action_json) = build_hl_entry_and_stop_action(
            asset_id,
            is_buy,
            &entry_px_w,
            &qty_w,
            &plan.client_order_id,
            &stop_lim_w,
            &stop_trig_w,
            &plan.stop_client_order_id,
        );
        match self.hl_post_signed(base_url, &action_pack, action_json).await {
            Ok(resp) => {
                if resp["status"].as_str() != Some("ok") {
                    let rec = ExecActionRecord::simple(
                        now,
                        ExecOutcomeKind::Failed,
                        req.source.clone(),
                        plan.symbol.clone(),
                        req.side.clone(),
                        eff_notional,
                        format!("HL rejected order: {}", resp.to_string().chars().take(180).collect::<String>()),
                    );
                    self.record_action(rec.clone());
                    return rec;
                }
                let statuses = resp["response"]["data"]["statuses"].as_array();
                let entry_st = statuses.and_then(|a| a.first());
                let stop_st = statuses.and_then(|a| a.get(1));
                let entry_err = entry_st.and_then(|s| s["error"].as_str());
                let entry_filled = entry_st.and_then(|s| s.get("filled"));
                if let Some(e) = entry_err {
                    let rec = ExecActionRecord::simple(
                        now,
                        ExecOutcomeKind::Failed,
                        req.source.clone(),
                        plan.symbol.clone(),
                        req.side.clone(),
                        eff_notional,
                        format!("HL entry rejected: {e}"),
                    );
                    self.record_action(rec.clone());
                    return rec;
                }
                let Some(filled_obj) = entry_filled else {
                    let rec = ExecActionRecord::simple(
                        now,
                        ExecOutcomeKind::Failed,
                        req.source.clone(),
                        plan.symbol.clone(),
                        req.side.clone(),
                        eff_notional,
                        "HL IOC entry did not fill".into(),
                    );
                    self.record_action(rec.clone());
                    return rec;
                };
                // Parse actual filled quantity & average fill price (handles partial IOC fills accurately).
                let filled_sz = filled_obj["totalSz"]
                    .as_str()
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .unwrap_or(raw_sz);
                let filled_avg_px = filled_obj["avgPx"]
                    .as_str()
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .unwrap_or(req.entry_price);
                let filled_notional = filled_sz * filled_avg_px;
                let filled_qty_w = hl_sign::to_wire(hl_sign::round_size(filled_sz, sz_dec).max(filled_sz));

                // Require explicit confirmation that the paired stop-loss order is resting or waitingForTrigger.
                let stop_ok = stop_st.is_some_and(|s| {
                    s.get("error").is_none()
                        && (s.get("resting").is_some() || s.get("waitingForTrigger").is_some())
                });
                if !stop_ok {
                    let stop_detail = stop_st
                        .and_then(|s| s["error"].as_str().map(str::to_string).or_else(|| Some(s.to_string())))
                        .unwrap_or_else(|| "missing stop status in HL response".to_string());
                    let flat_px = if is_buy {
                        filled_avg_px * (1.0 - HL_CLOSE_SLIPPAGE_PCT)
                    } else {
                        filled_avg_px * (1.0 + HL_CLOSE_SLIPPAGE_PCT)
                    };
                    let flat_px_w = hl_sign::to_wire(hl_sign::round_price(flat_px, sz_dec));
                    let (fp, fj) = build_hl_reduce_close_action(asset_id, !is_buy, &flat_px_w, &filled_qty_w);
                    let flat_outcome = match self.hl_post_signed(base_url, &fp, fj).await {
                        Ok(fresp) => {
                            let ok = fresp["status"].as_str() == Some("ok")
                                && fresp["response"]["data"]["statuses"]
                                    .as_array()
                                    .and_then(|a| a.first())
                                    .is_some_and(|s| s.get("filled").is_some());
                            if ok {
                                "emergency flatten FILLED".to_string()
                            } else {
                                let msg = format!("emergency flatten UNCONFIRMED: {}", fresp.to_string().chars().take(120).collect::<String>());
                                tracing::error!(symbol = %plan.symbol, qty = %filled_qty_w, detail = %msg, "CRITICAL: HL emergency flatten did not confirm fill");
                                msg
                            }
                        }
                        Err(ferr) => {
                            tracing::error!(symbol = %plan.symbol, qty = %filled_qty_w, error = %ferr, "CRITICAL: HL emergency flatten transport error");
                            format!("emergency flatten FAILED: {ferr}")
                        }
                    };
                    let _ = self.engage_kill_switch(&format!("hl_stop_unconfirmed_{}: {stop_detail}", plan.symbol));
                    let rec = ExecActionRecord::simple(
                        now,
                        ExecOutcomeKind::Failed,
                        req.source.clone(),
                        plan.symbol.clone(),
                        req.side.clone(),
                        filled_notional,
                        format!("HL stop unconfirmed after fill ({stop_detail}); {flat_outcome} & kill switch engaged"),
                    );
                    self.record_action(rec.clone());
                    return rec;
                }
                let signed = if is_buy { filled_notional } else { -filled_notional };
                if let Ok(mut rt) = self.rt.lock() {
                    *rt.tracked_positions.entry(plan.symbol.clone()).or_insert(0.0) += signed;
                }
                let rec = ExecActionRecord {
                    at: now,
                    kind: ExecOutcomeKind::Submitted,
                    source: req.source.clone(),
                    symbol: plan.symbol.clone(),
                    side: req.side.clone(),
                    notional_usd: filled_notional,
                    detail: format!("HL submitted IOC entry @ {filled_avg_px:.4} + normalTpsl SL @ {stop_trig_w}"),
                    quantity: Some(filled_qty_w),
                    stop_client_order_id: Some(plan.stop_client_order_id.clone()),
                };
                self.record_action(rec.clone());
                rec
            }
            Err(err) => {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Failed,
                    req.source.clone(),
                    plan.symbol.clone(),
                    req.side.clone(),
                    eff_notional,
                    format!("HL submit failed: {err}"),
                );
                self.record_action(rec.clone());
                rec
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn close_signal_position_hyperliquid(
        &self,
        now: i64,
        source: &str,
        coin: &str,
        was_long: bool,
        close_side: &str,
        live_notional_usd: f64,
        delta: f64,
        live_qty: Option<&str>,
        stop_cloid: Option<&str>,
    ) -> ExecActionRecord {
        let Some(base_url) = self.cfg.mode.hl_base_url() else {
            return ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Disabled,
                source.into(),
                coin.into(),
                close_side.into(),
                0.0,
                "no Hyperliquid base_url for mode".into(),
            );
        };
        let (asset_id, sz_dec) = match self.hl_resolve_asset(base_url, coin).await {
            Ok(v) => v,
            Err(err) => {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Failed,
                    source.into(),
                    coin.into(),
                    close_side.into(),
                    live_notional_usd.max(0.0),
                    err,
                );
                self.record_action(rec.clone());
                return rec;
            }
        };
        // 1. Validate live_qty and fetch fresh Hyperliquid mid price BEFORE touching the protective SL.
        let Some(qty_str) = live_qty.map(str::trim).filter(|s| !s.is_empty()) else {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Failed,
                source.into(),
                coin.into(),
                close_side.into(),
                live_notional_usd.max(0.0),
                "missing live_qty for HL reduceOnly close".into(),
            );
            self.record_action(rec.clone());
            return rec;
        };
        let qty_f = qty_str.parse::<f64>().unwrap_or(0.0);
        let fallback_px = if qty_f > 0.0 && live_notional_usd > 0.0 {
            live_notional_usd / qty_f
        } else {
            1.0
        };
        let live_mid = self
            .hl_post_json(&format!("{base_url}/info"), &json!({ "type": "allMids" }))
            .await
            .ok()
            .and_then(|v| v.get(coin).and_then(|p| p.as_str()).and_then(|s| s.parse::<f64>().ok()))
            .filter(|p| p.is_finite() && *p > 0.0)
            .unwrap_or(fallback_px);
        let close_is_buy = !was_long;
        let close_px = if close_is_buy {
            live_mid * (1.0 + HL_CLOSE_SLIPPAGE_PCT)
        } else {
            live_mid * (1.0 - HL_CLOSE_SLIPPAGE_PCT)
        };
        let close_px_w = hl_sign::to_wire(hl_sign::round_price(close_px, sz_dec));
        let (ap, aj) = build_hl_reduce_close_action(asset_id, close_is_buy, &close_px_w, qty_str);
        match self.hl_post_signed(base_url, &ap, aj).await {
            Ok(resp) => {
                let first_st = resp["response"]["data"]["statuses"]
                    .as_array()
                    .and_then(|a| a.first());
                let err_msg = first_st.and_then(|s| s["error"].as_str());
                let filled = first_st.is_some_and(|s| s.get("filled").is_some());
                let already_flat = err_msg.is_some_and(|e| {
                    let low = e.to_ascii_lowercase();
                    low.contains("reduce only") || low.contains("zero position")
                });
                if resp["status"].as_str() == Some("ok") && (filled || already_flat) {
                    // 2. Only cancel paired SL AFTER reduce-only close is confirmed filled (or already flat).
                    if let Some(cid) = stop_cloid.filter(|s| s.starts_with("0x")) {
                        let cp = MsgPack::Map(vec![
                            ("type", MsgPack::Str("cancelByCloid")),
                            (
                                "cancels",
                                MsgPack::Arr(vec![MsgPack::Map(vec![
                                    ("asset", MsgPack::Uint(asset_id as u64)),
                                    ("cloid", MsgPack::Str(cid)),
                                ])]),
                            ),
                        ]);
                        let cj = json!({
                            "type": "cancelByCloid",
                            "cancels": [{ "asset": asset_id, "cloid": cid }]
                        });
                        let _ = self.hl_post_signed(base_url, &cp, cj).await;
                    }
                    if live_notional_usd.is_finite()
                        && live_notional_usd > 0.0
                        && let Ok(mut rt) = self.rt.lock()
                        && let Some(cur) = rt.tracked_positions.get_mut(coin)
                    {
                        *cur += delta;
                        if cur.abs() < 1.0 {
                            rt.tracked_positions.remove(coin);
                        }
                    }
                    let rec = ExecActionRecord::simple(
                        now,
                        ExecOutcomeKind::Submitted,
                        source.into(),
                        coin.into(),
                        close_side.into(),
                        live_notional_usd.max(0.0),
                        format!("HL reduceOnly IOC close qty={qty_str} @ mid~{live_mid:.4}"),
                    );
                    self.record_action(rec.clone());
                    rec
                } else {
                    let rec = ExecActionRecord::simple(
                        now,
                        ExecOutcomeKind::Failed,
                        source.into(),
                        coin.into(),
                        close_side.into(),
                        live_notional_usd.max(0.0),
                        format!(
                            "HL close did not fill (SL preserved): {}",
                            err_msg.unwrap_or("unfilled IOC")
                        ),
                    );
                    self.record_action(rec.clone());
                    rec
                }
            }
            Err(err) => {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Failed,
                    source.into(),
                    coin.into(),
                    close_side.into(),
                    live_notional_usd.max(0.0),
                    format!("HL reduceOnly close failed: {err}"),
                );
                self.record_action(rec.clone());
                rec
            }
        }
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
        if self.cfg.venue == ExecVenue::Hyperliquid {
            let Some(base_url) = self.cfg.mode.hl_base_url() else { return };
            let Some(user) = self.hl_query_user() else { return };
            let url = format!("{base_url}/info");
            let Ok(val) = self.hl_post_json(&url, &json!({ "type": "openOrders", "user": user })).await else {
                return;
            };
            let Some(orders) = val.as_array() else { return };
            let mut cancels_pack = Vec::new();
            let mut cancels_json = Vec::new();
            for o in orders {
                let Some(coin) = o["coin"].as_str() else { continue };
                let Some(oid) = o["oid"].as_u64() else { continue };
                if let Ok((asset_id, _)) = self.hl_resolve_asset(base_url, coin).await {
                    cancels_pack.push(MsgPack::Map(vec![
                        ("a", MsgPack::Uint(asset_id as u64)),
                        ("o", MsgPack::Uint(oid)),
                    ]));
                    cancels_json.push(json!({ "a": asset_id, "o": oid }));
                }
            }
            if !cancels_pack.is_empty() {
                let ap = MsgPack::Map(vec![
                    ("type", MsgPack::Str("cancel")),
                    ("cancels", MsgPack::Arr(cancels_pack)),
                ]);
                let aj = json!({ "type": "cancel", "cancels": cancels_json });
                let _ = self.hl_post_signed(base_url, &ap, aj).await;
            }
            return;
        }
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
        let base_url = match self.cfg.venue {
            ExecVenue::Binance => self.cfg.mode.base_url(),
            ExecVenue::Hyperliquid => self.cfg.mode.hl_base_url(),
        };
        let Some(base_url) = base_url else { return };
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
        if self.cfg.venue == ExecVenue::Hyperliquid {
            let user = self.hl_query_user().ok_or_else(|| "missing HL user address".to_string())?;
            let url = format!("{base_url}/info");
            let body = self
                .hl_post_json(&url, &json!({ "type": "clearinghouseState", "user": user }))
                .await?;
            let mut out = Vec::new();
            if let Some(arr) = body["assetPositions"].as_array() {
                for item in arr {
                    let p = &item["position"];
                    let Some(coin) = p["coin"].as_str() else { continue };
                    let szi: f64 = p["szi"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                    let pv: f64 = p["positionValue"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                    let signed_usd = if szi >= 0.0 { pv.abs() } else { -pv.abs() };
                    if signed_usd.abs() >= 1.0 {
                        out.push(PositionSnapshot {
                            symbol: coin.to_string(),
                            signed_notional_usd: signed_usd,
                        });
                    }
                }
            }
            return Ok(out);
        }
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
        if self.cfg.venue == ExecVenue::Hyperliquid {
            let user = self.hl_query_user().ok_or_else(|| "missing HL user address".to_string())?;
            let url = format!("{base_url}/info");
            let val = self
                .hl_post_json(&url, &json!({ "type": "userFillsByTime", "user": user, "startTime": day_start }))
                .await?;
            let sum: f64 = val
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|r| r["closedPnl"].as_str().and_then(|s| s.parse::<f64>().ok()))
                .filter(|v| v.is_finite())
                .sum();
            return Ok(sum);
        }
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
            "venue": self.cfg.venue.as_str(),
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
            "venue": self.cfg.venue.as_str(),
            "hlSignerAddress": self.hl_signer_address(),
            "armed": !killed && block.is_none(),
            "armBlockReason": block,
            "killed": killed,
            "killedAt": (killed_at > 0).then_some(killed_at),
            "killReason": kill_reason,
            "apiKeysConfigured": self.cfg.credentials_configured(),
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

/// Build an atomic Hyperliquid `normalTpsl` action (IOC entry + exchange-side reduce-only market SL)
/// in exact `hyperliquid-python-sdk` MessagePack & JSON key order.
#[allow(clippy::too_many_arguments)]
pub fn build_hl_entry_and_stop_action<'a>(
    asset_id: u32,
    is_buy: bool,
    entry_px: &'a str,
    qty: &'a str,
    entry_cloid: &'a str,
    stop_lim_px: &'a str,
    stop_trigger_px: &'a str,
    stop_cloid: &'a str,
) -> (MsgPack<'a>, Value) {
    let entry_pack = MsgPack::Map(vec![
        ("a", MsgPack::Uint(asset_id as u64)),
        ("b", MsgPack::Bool(is_buy)),
        ("p", MsgPack::Str(entry_px)),
        ("s", MsgPack::Str(qty)),
        ("r", MsgPack::Bool(false)),
        ("t", MsgPack::Map(vec![("limit", MsgPack::Map(vec![("tif", MsgPack::Str("Ioc"))]))])),
        ("c", MsgPack::Str(entry_cloid)),
    ]);
    let stop_pack = MsgPack::Map(vec![
        ("a", MsgPack::Uint(asset_id as u64)),
        ("b", MsgPack::Bool(!is_buy)),
        ("p", MsgPack::Str(stop_lim_px)),
        ("s", MsgPack::Str(qty)),
        ("r", MsgPack::Bool(true)),
        (
            "t",
            MsgPack::Map(vec![(
                "trigger",
                MsgPack::Map(vec![
                    ("isMarket", MsgPack::Bool(true)),
                    ("triggerPx", MsgPack::Str(stop_trigger_px)),
                    ("tpsl", MsgPack::Str("sl")),
                ]),
            )]),
        ),
        ("c", MsgPack::Str(stop_cloid)),
    ]);
    let action_pack = MsgPack::Map(vec![
        ("type", MsgPack::Str("order")),
        ("orders", MsgPack::Arr(vec![entry_pack, stop_pack])),
        ("grouping", MsgPack::Str("normalTpsl")),
    ]);
    let action_json = json!({
        "type": "order",
        "orders": [
            {
                "a": asset_id,
                "b": is_buy,
                "p": entry_px,
                "s": qty,
                "r": false,
                "t": { "limit": { "tif": "Ioc" } },
                "c": entry_cloid,
            },
            {
                "a": asset_id,
                "b": !is_buy,
                "p": stop_lim_px,
                "s": qty,
                "r": true,
                "t": { "trigger": { "isMarket": true, "triggerPx": stop_trigger_px, "tpsl": "sl" } },
                "c": stop_cloid,
            }
        ],
        "grouping": "normalTpsl",
    });
    (action_pack, action_json)
}

/// Build a reduce-only IOC market close order on Hyperliquid.
pub fn build_hl_reduce_close_action<'a>(
    asset_id: u32,
    is_buy: bool,
    limit_px: &'a str,
    qty: &'a str,
) -> (MsgPack<'a>, Value) {
    let order_pack = MsgPack::Map(vec![
        ("a", MsgPack::Uint(asset_id as u64)),
        ("b", MsgPack::Bool(is_buy)),
        ("p", MsgPack::Str(limit_px)),
        ("s", MsgPack::Str(qty)),
        ("r", MsgPack::Bool(true)),
        ("t", MsgPack::Map(vec![("limit", MsgPack::Map(vec![("tif", MsgPack::Str("Ioc"))]))])),
    ]);
    let action_pack = MsgPack::Map(vec![
        ("type", MsgPack::Str("order")),
        ("orders", MsgPack::Arr(vec![order_pack])),
        ("grouping", MsgPack::Str("na")),
    ]);
    let action_json = json!({
        "type": "order",
        "orders": [{
            "a": asset_id,
            "b": is_buy,
            "p": limit_px,
            "s": qty,
            "r": true,
            "t": { "limit": { "tif": "Ioc" } },
        }],
        "grouping": "na",
    });
    (action_pack, action_json)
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
            max_notional_override_usd: None,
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

        // Exact 5.0% short stop (with IEEE-754 rounding) & per-strategy notional override must succeed and respect override!
        let short_5pct = SignalOrderRequest {
            source: "wallet_shadow".into(),
            coin: "ETH".into(),
            side: "short".into(),
            entry_price: 2_500.0,
            stop_price: 2_500.0 * (1.0 + 5.0 / 100.0),
            risk_mult: 1.0,
            paper_trade_id: Some(7),
            max_notional_override_usd: Some(50.0),
        };
        let p_short = build_entry_and_stop_orders(&short_5pct, 10_000.0, 1).unwrap();
        assert!(p_short.notional_usd <= 50.0 + 1e-6);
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
        assert!(r1.quantity.is_some() && r1.stop_client_order_id.is_some());

        // Second order would exceed $150 total cap ($90 + $90 > $150) -> blocked!
        let r2 = exec.submit_signal(&sample_req("gate_alert", 1.0)).await;
        assert_eq!(r2.kind, ExecOutcomeKind::Blocked);
        assert!(r2.detail.contains("total live notional cap"));

        // Closing the first order releases exact floored notional so a new order fits cleanly!
        let rc = exec
            .close_signal_position("gate_alert", "BTC", "long", r1.notional_usd, r1.quantity.as_deref(), r1.stop_client_order_id.as_deref())
            .await;
        assert_eq!(rc.kind, ExecOutcomeKind::DryRunSimulated);
        let r3 = exec.submit_signal(&sample_req("gate_alert", 1.0)).await;
        assert_eq!(r3.kind, ExecOutcomeKind::DryRunSimulated);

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

    #[tokio::test]
    async fn hyperliquid_venue_gates_keys_signs_normal_tpsl_and_simulates_hl_native_coins() {
        assert_eq!(ExecVenue::parse("hyperliquid"), ExecVenue::Hyperliquid);
        assert_eq!(ExecVenue::parse("hl"), ExecVenue::Hyperliquid);
        assert_eq!(ExecVenue::parse("binance"), ExecVenue::Binance);
        assert_eq!(hl_coin_name("HYPE"), "HYPE");
        assert_eq!(hl_coin_name("kpepe"), "kPEPE");
        assert_eq!(hl_coin_name("1000PEPE"), "kPEPE");
        assert_eq!(hl_coin_name("1000SHIBUSDT"), "kSHIB");
        assert_eq!(hl_coin_name("BTCUSDT"), "BTC");

        // Testnet with missing/bad private key MUST refuse to arm.
        let bad_cfg = LiveExecConfig {
            mode: ExecMode::Testnet,
            venue: ExecVenue::Hyperliquid,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            hl_private_key: "0xdeadbeef".into(),
            ..Default::default()
        };
        assert!(bad_cfg.arm_block_reason().is_some());

        // Valid Anvil dev key without TRADOOR_LIVE_HL_ACCOUNT/VAULT MUST refuse to arm on Testnet/Live.
        let dev_key = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let missing_acct_cfg = LiveExecConfig {
            mode: ExecMode::Testnet,
            venue: ExecVenue::Hyperliquid,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            hl_private_key: dev_key.into(),
            ..Default::default()
        };
        assert!(missing_acct_cfg.arm_block_reason().is_some());

        // Debug output MUST redact private keys and API secrets.
        let dbg = format!("{missing_acct_cfg:?}");
        assert!(!dbg.contains("ac0974bec39a"), "Debug leaked hl_private_key: {dbg}");
        assert!(dbg.contains("<redacted>"));

        // With explicit master account address, Testnet arms cleanly and derives known signer address.
        let good_cfg = LiveExecConfig {
            mode: ExecMode::Testnet,
            venue: ExecVenue::Hyperliquid,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            hl_private_key: dev_key.into(),
            hl_account_address: "0x70997970C51812dc3A010C7d01b50e0d17dc79C8".into(),
            ..Default::default()
        };
        assert_eq!(good_cfg.arm_block_reason(), None);
        let exec_test = LiveExecutor::new(good_cfg);
        assert_eq!(
            exec_test.hl_signer_address().as_deref(),
            Some("0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266")
        );
        assert_eq!(
            exec_test.hl_query_user().as_deref(),
            Some("0x70997970c51812dc3a010c7d01b50e0d17dc79c8")
        );
        let st = exec_test.status_json();
        assert_eq!(st["venue"], "hyperliquid");
        assert_eq!(st["apiKeysConfigured"], true);
        assert!(st.get("hlPrivateKey").is_none());

        // Atomic normalTpsl MessagePack + EIP-712 signature produces valid 65-byte deterministic signature.
        let cl_e = hl_cloid(42, false);
        let cl_s = hl_cloid(42, true);
        let (pack_act, json_act) = build_hl_entry_and_stop_action(159, true, "24.5", "3.0", &cl_e, "23.0", "23.5", &cl_s);
        assert_eq!(json_act["grouping"], "normalTpsl");
        let packed = hl_sign::pack(&pack_act);
        let digest = hl_sign::l1_digest(&packed, 1_750_000_000_000, None, None, false);
        let key_bytes = parse_hex_key_32(dev_key).unwrap();
        let sig = tradoor_trade::sign(&digest, &key_bytes).unwrap();
        assert!(sig[64] == 27 || sig[64] == 28);

        // DryRun on Hyperliquid venue executes HL-native coin HYPE AND $50 micro-capital BTC cleanly!
        let dry_hl = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            venue: ExecVenue::Hyperliquid,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            max_order_usd: 100.0,
            max_total_usd: 200.0,
            ..Default::default()
        });
        let btc_micro = SignalOrderRequest {
            source: "wallet_shadow".into(),
            coin: "BTC".into(),
            side: "long".into(),
            entry_price: 90_000.0,
            stop_price: 88_200.0,
            risk_mult: 1.0,
            paper_trade_id: Some(8),
            max_notional_override_usd: Some(50.0),
        };
        let r_btc = dry_hl.submit_signal(&btc_micro).await;
        assert_eq!(r_btc.kind, ExecOutcomeKind::DryRunSimulated, "$50 BTC must work on HL 5-decimal sizing");
        assert_eq!(r_btc.symbol, "BTC");
        let _ = dry_hl
            .close_signal_position("wallet_shadow", "BTC", "long", r_btc.notional_usd, r_btc.quantity.as_deref(), r_btc.stop_client_order_id.as_deref())
            .await;

        let hype_req = SignalOrderRequest {
            source: "wallet_shadow".into(),
            coin: "HYPE".into(),
            side: "long".into(),
            entry_price: 25.0,
            stop_price: 24.0,
            risk_mult: 1.0,
            paper_trade_id: Some(7),
            max_notional_override_usd: Some(80.0),
        };
        let r1 = dry_hl.submit_signal(&hype_req).await;
        assert_eq!(r1.kind, ExecOutcomeKind::DryRunSimulated);
        assert_eq!(r1.symbol, "HYPE");
        assert!(r1.stop_client_order_id.as_deref().is_some_and(|c| c.starts_with("0x7d0a51")));
        let rc = dry_hl
            .close_signal_position("wallet_shadow", "HYPE", "long", r1.notional_usd, r1.quantity.as_deref(), r1.stop_client_order_id.as_deref())
            .await;
        assert_eq!(rc.kind, ExecOutcomeKind::DryRunSimulated);
        assert_eq!(rc.symbol, "HYPE");
    }
}
