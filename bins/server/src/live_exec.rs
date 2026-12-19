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
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_trade::hyperliquid::{self as hl_sign, MsgPack};

use crate::api::{ApiError, ApiResult, AppState};
use crate::decisions::require_strict_admin_auth;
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
const DEFAULT_MAX_DRAWDOWN_PCT: f64 = 15.0;
const DEFAULT_MAX_QUOTE_AGE_MS: i64 = 30_000;
const MAX_STOP_DIST_PCT: f64 = 0.05;
const MIN_STOP_DIST_PCT: f64 = 0.001;
const DAY_MS: i64 = 86_400_000;
const MAX_RECENT_ACTIONS: usize = 40;
const MAX_SHIELD_BLOCKS: usize = 60;
const MAX_IDEMPOTENCY_KEYS: usize = 4_096;

static SHARED_LIVE_HTTP: OnceLock<reqwest::Client> = OnceLock::new();

fn shared_http_client() -> reqwest::Client {
    SHARED_LIVE_HTTP
        .get_or_init(|| {
            reqwest::Client::builder()
                .timeout(Duration::from_secs(8))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new())
        })
        .clone()
}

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

/// Cryptographic 64-bit SHA-256 truncation for idempotent `clientOrderId` / Hyperliquid `cloid` derivation.
pub fn deterministic_idempotency_hash(key: &str) -> u64 {
    let digest = ring::digest::digest(&ring::digest::SHA256, key.as_bytes());
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&digest.as_ref()[..8]);
    u64::from_be_bytes(buf)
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
    /// Peak-to-trough account drawdown % threshold that permanently engages kill switch (default 15%).
    pub max_drawdown_pct: f64,
    /// Minimum/maximum stop distance fraction from entry price (synced from TradingPolicy).
    pub min_stop_dist_pct: f64,
    pub max_stop_dist_pct: f64,
    /// Optional starting equity anchor (`TRADOOR_LIVE_EQUITY_USD`) for HWM drawdown tracking.
    pub initial_equity_usd: f64,
    /// Maximum entry quote staleness before Shield blocks entry (default 30s).
    pub max_quote_age_ms: i64,
    /// Require startup position + protective-stop reconciliation before live/testnet entries.
    pub require_startup_reconcile: bool,
    /// Block new entries during `free_fall` regime while permitting protective stops/closes.
    pub block_entries_in_free_fall: bool,
    /// Fail-closed flag set when an explicit `TRADOOR_POLICY_FILE` failed to read or validate.
    pub explicit_policy_failed: bool,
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
            .field("max_drawdown_pct", &self.max_drawdown_pct)
            .field("min_stop_dist_pct", &self.min_stop_dist_pct)
            .field("max_stop_dist_pct", &self.max_stop_dist_pct)
            .field("max_quote_age_ms", &self.max_quote_age_ms)
            .field("require_startup_reconcile", &self.require_startup_reconcile)
            .field("block_entries_in_free_fall", &self.block_entries_in_free_fall)
            .field("explicit_policy_failed", &self.explicit_policy_failed)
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
            max_drawdown_pct: DEFAULT_MAX_DRAWDOWN_PCT,
            min_stop_dist_pct: MIN_STOP_DIST_PCT,
            max_stop_dist_pct: MAX_STOP_DIST_PCT,
            initial_equity_usd: 0.0,
            max_quote_age_ms: DEFAULT_MAX_QUOTE_AGE_MS,
            require_startup_reconcile: true,
            block_entries_in_free_fall: true,
            explicit_policy_failed: false,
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
        let loaded = crate::trading_policy::LoadedTradingPolicy {
            policy: crate::trading_policy::TradingPolicy::default(),
            source: "defaults".into(),
            validation_warnings: Vec::new(),
            explicit_policy_failed: false,
        };
        Self::from_env_with_policy(&loaded)
    }

    /// Single-source-of-truth constructor: inherits all clamped risk caps directly from the validated
    /// `LoadedTradingPolicy` (which already merged `TRADOOR_LIVE_*` overrides under schema bounds).
    pub fn from_env_with_policy(loaded: &crate::trading_policy::LoadedTradingPolicy) -> Self {
        let policy = &loaded.policy;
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
        let initial_equity_usd = std::env::var("TRADOOR_LIVE_EQUITY_USD")
            .ok()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(0.0);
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
            max_order_usd: policy.risk.max_order_usd,
            max_total_usd: policy.risk.max_total_usd.max(policy.risk.max_order_usd),
            max_daily_loss_usd: policy.risk.max_daily_loss_usd,
            max_drawdown_pct: policy.risk.max_drawdown_pct,
            min_stop_dist_pct: (policy.risk.min_stop_dist_pct / 100.0).clamp(0.0005, 0.02),
            max_stop_dist_pct: (policy.risk.max_stop_dist_pct / 100.0).clamp(0.005, 0.10),
            initial_equity_usd,
            max_quote_age_ms: policy.risk.max_quote_age_ms,
            require_startup_reconcile: policy.risk.require_startup_reconcile,
            block_entries_in_free_fall: policy.risk.block_entries_in_free_fall,
            explicit_policy_failed: loaded.explicit_policy_failed,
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
                if self.explicit_policy_failed {
                    Some("explicit TRADOOR_POLICY_FILE failed to load or validate (fail-closed)")
                } else if self.allowlist.is_empty() {
                    Some("TRADOOR_LIVE_STRATEGIES allowlist is empty")
                } else {
                    creds_err
                }
            }
            ExecMode::Live => {
                if self.explicit_policy_failed {
                    Some("explicit TRADOOR_POLICY_FILE failed to load or validate (fail-closed)")
                } else if self.confirm.trim() != LIVE_CONFIRM_PHRASE {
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
    /// Optional timestamp (UTC ms) of the quote used to price this signal; stale quotes are blocked.
    pub quote_ts_ms: Option<i64>,
    /// Optional explicit idempotency key; defaults deterministically from `(source, paper_trade_id)`.
    pub idempotency_key: Option<String>,
    /// Optional deterministic market regime label (`calm` | `ranging` | `nervous` | `free_fall`).
    pub regime: Option<String>,
}

impl SignalOrderRequest {
    /// Stable idempotency key for duplicate-order suppression & deterministic `clientOrderId`.
    pub fn effective_idempotency_key(&self) -> Option<String> {
        if let Some(k) = self.idempotency_key.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(k.to_string());
        }
        self.paper_trade_id.map(|id| {
            format!(
                "{}:{}:{}:{}",
                self.source.trim().to_ascii_lowercase(),
                self.coin.trim().to_ascii_uppercase(),
                self.side.trim().to_ascii_lowercase(),
                id
            )
        })
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShieldBlockRecord {
    pub at: i64,
    pub rule: String,
    pub source: String,
    pub symbol: String,
    pub side: String,
    pub notional_usd: f64,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenOrderSnapshot {
    pub symbol: String,
    /// `"BUY"` or `"SELL"`
    pub side: String,
    pub reduce_only: bool,
    pub is_stop: bool,
    #[serde(default)]
    pub quantity: f64,
    #[serde(default)]
    pub close_position: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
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
    /// Optional absolute base-asset quantity (used to verify protective stop quantity coverage).
    #[serde(default)]
    pub quantity: f64,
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
    build_entry_and_stop_orders_with_bounds(
        req,
        max_order_usd,
        now_ms,
        venue,
        MIN_STOP_DIST_PCT,
        MAX_STOP_DIST_PCT,
    )
}

/// Venue- and policy-aware order planner honoring explicit `min_stop_dist_pct..=max_stop_dist_pct`.
pub fn build_entry_and_stop_orders_with_bounds(
    req: &SignalOrderRequest,
    max_order_usd: f64,
    now_ms: i64,
    venue: ExecVenue,
    min_stop_dist_pct: f64,
    max_stop_dist_pct: f64,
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
    if !(min_stop_dist_pct - 1e-9..=max_stop_dist_pct + 1e-9).contains(&dist_pct) {
        return Err(format!(
            "stop distance {:.2}% outside safe bounds ({:.2}%..{:.2}%)",
            dist_pct * 100.0,
            min_stop_dist_pct * 100.0,
            max_stop_dist_pct * 100.0,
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
    let (client_order_id, stop_client_order_id) = if let Some(idem) = req.effective_idempotency_key() {
        let h = deterministic_idempotency_hash(&idem);
        match venue {
            ExecVenue::Binance => (format!("wt_e_{h:016x}"), format!("wt_s_{h:016x}")),
            ExecVenue::Hyperliquid => (hl_cloid(h, false), hl_cloid(h, true)),
        }
    } else {
        let seed = (now_ms.max(0) as u64) ^ deterministic_idempotency_hash(&format!("{}:{}:{}", req.source, symbol, entry_side));
        match venue {
            ExecVenue::Binance => (format!("wt_e_{seed:016x}"), format!("wt_s_{seed:016x}")),
            ExecVenue::Hyperliquid => (hl_cloid(seed, false), hl_cloid(seed, true)),
        }
    };
    Ok(OrderPlan {
        symbol,
        entry_side,
        stop_side,
        quantity: format!("{raw_qty:.qdec$}"),
        stop_price: format!("{:.pdec$}", req.stop_price),
        notional_usd: eff_notional,
        client_order_id,
        stop_client_order_id,
    })
}

/// Verifies every non-trivial open exchange position (`|notional| > $5`) has resting opposite-side
/// reduce-only protective stop coverage (`close_position == true` OR summed stop qty `>= 95%` of position qty).
pub fn reconcile_protective_stops(
    exchange_positions: &[PositionSnapshot],
    exchange_open_orders: &[OpenOrderSnapshot],
) -> Vec<String> {
    let mut missing = Vec::new();
    for pos in exchange_positions {
        if pos.signed_notional_usd.abs() <= 5.0 {
            continue;
        }
        let needed_side = if pos.signed_notional_usd > 0.0 { "SELL" } else { "BUY" };
        let sym_up = pos.symbol.to_ascii_uppercase();
        let matching: Vec<&OpenOrderSnapshot> = exchange_open_orders
            .iter()
            .filter(|o| {
                o.symbol.eq_ignore_ascii_case(&sym_up)
                    && o.reduce_only
                    && o.is_stop
                    && o.side.eq_ignore_ascii_case(needed_side)
            })
            .collect();
        if matching.is_empty() {
            missing.push(format!(
                "{sym_up}: open exchange position ${:+.2} has NO resting reduce-only {needed_side} stop order",
                pos.signed_notional_usd
            ));
            continue;
        }
        let has_close_all = matching.iter().any(|o| o.close_position);
        if !has_close_all && pos.quantity.is_finite() && pos.quantity > 0.0 {
            let stop_qty: f64 = matching
                .iter()
                .map(|o| if o.quantity.is_finite() { o.quantity.max(0.0) } else { 0.0 })
                .sum();
            if stop_qty < pos.quantity * 0.95 {
                missing.push(format!(
                    "{sym_up}: protective {needed_side} stop qty {stop_qty:.6} covers <95% of open qty {:.6}",
                    pos.quantity
                ));
            }
        }
    }
    missing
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
    peak_equity_usd: f64,
    current_equity_usd: f64,
    max_drawdown_pct_seen: f64,
    equity_synced_from_exchange: bool,
    tracked_positions: HashMap<String, f64>,
    recent_actions: VecDeque<ExecActionRecord>,
    shield_blocks: VecDeque<ShieldBlockRecord>,
    seen_idempotency_order: VecDeque<String>,
    seen_idempotency_set: HashSet<String>,
    last_reconcile: Option<ReconcileReport>,
}

type HlMetaCache = (i64, HashMap<String, (u32, u32)>);

pub struct LiveExecutor {
    cfg: LiveExecConfig,
    killed: AtomicBool,
    killed_at: AtomicI64,
    startup_reconciled: AtomicBool,
    hl_nonce: AtomicU64,
    hl_meta: tokio::sync::RwLock<HlMetaCache>,
    submit_lock: tokio::sync::Mutex<()>,
    rt: Mutex<LiveExecRuntime>,
    http: reqwest::Client,
}

impl LiveExecutor {
    #[allow(dead_code)]
    pub fn from_env() -> Arc<Self> {
        Self::new(LiveExecConfig::from_env())
    }

    pub fn from_env_with_policy(loaded: &crate::trading_policy::LoadedTradingPolicy) -> Arc<Self> {
        Self::new(LiveExecConfig::from_env_with_policy(loaded))
    }

    pub fn new(cfg: LiveExecConfig) -> Arc<Self> {
        let now = now_ms();
        let needs_startup_recon = matches!(cfg.mode, ExecMode::Testnet | ExecMode::Live) && cfg.require_startup_reconcile;
        let init_eq = if cfg.initial_equity_usd.is_finite() && cfg.initial_equity_usd > 0.0 {
            cfg.initial_equity_usd
        } else {
            0.0
        };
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
                    max_drawdown_pct = cfg.max_drawdown_pct,
                    require_startup_reconcile = needs_startup_recon,
                    strategies = ?cfg.allowlist,
                    "live_exec ARMED"
                );
            }
        }
        let http = shared_http_client();
        Arc::new(Self {
            cfg,
            killed: AtomicBool::new(false),
            killed_at: AtomicI64::new(0),
            startup_reconciled: AtomicBool::new(!needs_startup_recon),
            hl_nonce: AtomicU64::new(now.max(0) as u64),
            hl_meta: tokio::sync::RwLock::new((0, HashMap::new())),
            submit_lock: tokio::sync::Mutex::new(()),
            rt: Mutex::new(LiveExecRuntime {
                kill_reason: None,
                day_bucket: now.div_euclid(DAY_MS),
                daily_realized_pnl_usd: 0.0,
                peak_equity_usd: init_eq,
                current_equity_usd: init_eq,
                max_drawdown_pct_seen: 0.0,
                equity_synced_from_exchange: false,
                tracked_positions: HashMap::new(),
                recent_actions: VecDeque::new(),
                shield_blocks: VecDeque::new(),
                seen_idempotency_order: VecDeque::new(),
                seen_idempotency_set: HashSet::new(),
                last_reconcile: None,
            }),
            http,
        })
    }

    pub fn is_startup_reconciled(&self) -> bool {
        self.startup_reconciled.load(Ordering::SeqCst)
    }

    pub fn shield_blocks_since(&self, since_ms: i64) -> Vec<ShieldBlockRecord> {
        self.rt
            .lock()
            .map(|rt| {
                rt.shield_blocks
                    .iter()
                    .filter(|b| b.at >= since_ms)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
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

    /// Updates high-water-mark equity from authoritative exchange account balance and permanently
    /// engages the kill switch if peak-to-trough drawdown meets or exceeds `max_drawdown_pct`.
    pub fn sync_account_equity(&self, equity_usd: f64, _now: i64) -> bool {
        if !equity_usd.is_finite() || equity_usd < 0.0 {
            return false;
        }
        let breached = {
            let Ok(mut rt) = self.rt.lock() else { return false };
            rt.equity_synced_from_exchange = true;
            if rt.peak_equity_usd <= 0.0 {
                if equity_usd > 0.0 {
                    rt.peak_equity_usd = equity_usd;
                    rt.current_equity_usd = equity_usd;
                }
                false
            } else {
                if equity_usd > rt.peak_equity_usd {
                    rt.peak_equity_usd = equity_usd;
                }
                rt.current_equity_usd = equity_usd;
                let dd_pct = (((rt.peak_equity_usd - equity_usd).max(0.0)) / rt.peak_equity_usd) * 100.0;
                if dd_pct > rt.max_drawdown_pct_seen {
                    rt.max_drawdown_pct_seen = dd_pct;
                }
                dd_pct >= self.cfg.max_drawdown_pct
            }
        };
        if breached {
            let _ = self.engage_kill_switch("max_drawdown_hwm_killed");
        }
        breached
    }

    /// Records realized PnL for the current UTC day (for DryRun/simulated accounting).
    /// When exchange account equity is live-synced (`equity_synced_from_exchange`), HWM equity is
    /// strictly owned by `sync_account_equity` so realized PnL is NEVER double-counted into equity.
    pub fn note_realized_pnl(&self, delta_usd: f64, now: i64) -> bool {
        if !delta_usd.is_finite() {
            return false;
        }
        let (daily_breached, hwm_breached) = {
            let Ok(mut rt) = self.rt.lock() else { return false };
            let day = now.div_euclid(DAY_MS);
            if rt.day_bucket != day {
                rt.day_bucket = day;
                rt.daily_realized_pnl_usd = 0.0;
            }
            rt.daily_realized_pnl_usd += delta_usd;
            let daily_hit = rt.daily_realized_pnl_usd <= -self.cfg.max_daily_loss_usd;
            let mut hwm_hit = false;
            if !rt.equity_synced_from_exchange && rt.peak_equity_usd > 0.0 {
                let next_eq = (rt.current_equity_usd + delta_usd).max(0.0);
                if next_eq > rt.peak_equity_usd {
                    rt.peak_equity_usd = next_eq;
                }
                rt.current_equity_usd = next_eq;
                let dd_pct = (((rt.peak_equity_usd - next_eq).max(0.0)) / rt.peak_equity_usd) * 100.0;
                if dd_pct > rt.max_drawdown_pct_seen {
                    rt.max_drawdown_pct_seen = dd_pct;
                }
                hwm_hit = dd_pct >= self.cfg.max_drawdown_pct;
            }
            (daily_hit, hwm_hit)
        };
        if hwm_breached {
            let _ = self.engage_kill_switch("max_drawdown_hwm_killed");
        } else if daily_breached {
            let _ = self.engage_kill_switch("daily_loss_cap_reached");
        }
        daily_breached || hwm_breached
    }

    /// Runs position reconciliation against an exchange snapshot and auto-kills on mismatch.
    pub fn apply_reconcile_snapshot(&self, exchange: &[PositionSnapshot], now: i64) -> ReconcileReport {
        self.apply_reconcile_with_stops(exchange, None, now)
    }

    /// Reconciles local tracked positions AND (when provided) verifies every open exchange position
    /// has a resting reduce-only protective stop order. Marks startup reconciliation complete when clean.
    pub fn apply_reconcile_with_stops(
        &self,
        exchange: &[PositionSnapshot],
        open_orders: Option<&[OpenOrderSnapshot]>,
        now: i64,
    ) -> ReconcileReport {
        let expected: Vec<PositionSnapshot> = self
            .rt
            .lock()
            .map(|rt| {
                rt.tracked_positions
                    .iter()
                    .map(|(sym, &usd)| PositionSnapshot {
                        symbol: sym.clone(),
                        signed_notional_usd: usd,
                        quantity: 0.0,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut report = reconcile_positions(&expected, exchange, now);
        if let Some(orders) = open_orders {
            let stop_gaps = reconcile_protective_stops(exchange, orders);
            if !stop_gaps.is_empty() {
                report.mismatches.extend(stop_gaps);
                report.ok = false;
            }
        }
        if let Ok(mut rt) = self.rt.lock() {
            rt.last_reconcile = Some(report.clone());
        }
        if report.ok {
            if open_orders.is_some() || !self.cfg.require_startup_reconcile || !matches!(self.cfg.mode, ExecMode::Testnet | ExecMode::Live) {
                self.startup_reconciled.store(true, Ordering::SeqCst);
            }
        } else {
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
            quote_ts_ms: Some(pt.opened_at),
            idempotency_key: Some(format!("paper:{}:{}", pt.source, pt.id)),
            regime: None,
        };
        self.submit_signal(&req).await
    }

    fn record_shield_block(&self, rule: &str, rec: &ExecActionRecord) {
        if let Ok(mut rt) = self.rt.lock() {
            push_shield_block(
                &mut rt,
                ShieldBlockRecord {
                    at: rec.at,
                    rule: rule.to_string(),
                    source: rec.source.clone(),
                    symbol: rec.symbol.clone(),
                    side: rec.side.clone(),
                    notional_usd: rec.notional_usd,
                    detail: rec.detail.clone(),
                },
            );
        }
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
            self.record_shield_block("kill_switch_engaged", &rec);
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
            self.record_shield_block("not_armed", &rec);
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
            self.record_shield_block("strategy_not_allowlisted", &rec);
            return rec;
        }
        // Autonomous 24/7 startup reconciliation gate: never open live entries before exchange state is reconciled.
        if matches!(self.cfg.mode, ExecMode::Testnet | ExecMode::Live)
            && self.cfg.require_startup_reconcile
            && !self.is_startup_reconciled()
        {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Blocked,
                req.source.clone(),
                sym,
                req.side.clone(),
                0.0,
                "awaiting startup exchange position & protective-stop reconciliation".into(),
            );
            self.record_action(rec.clone());
            self.record_shield_block("awaiting_startup_reconcile", &rec);
            return rec;
        }
        // Autonomous 24/7 Free-Fall regime pause: blocks new entries (protective closes remain allowed).
        if self.cfg.block_entries_in_free_fall
            && req
                .regime
                .as_deref()
                .is_some_and(|r| r.trim().eq_ignore_ascii_case("free_fall"))
        {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Blocked,
                req.source.clone(),
                sym,
                req.side.clone(),
                0.0,
                "new entry paused by Shield during FREE FALL market regime".into(),
            );
            self.record_action(rec.clone());
            self.record_shield_block("regime_free_fall_pause", &rec);
            return rec;
        }
        // Stale price feed guard: refuse entries priced off outdated ticks (and require quote_ts_ms in Testnet/Live).
        if matches!(self.cfg.mode, ExecMode::Testnet | ExecMode::Live) && req.quote_ts_ms.is_none() {
            let rec = ExecActionRecord::simple(
                now,
                ExecOutcomeKind::Blocked,
                req.source.clone(),
                sym,
                req.side.clone(),
                0.0,
                "missing quote_ts_ms timestamp for live/testnet entry".into(),
            );
            self.record_action(rec.clone());
            self.record_shield_block("missing_quote_timestamp", &rec);
            return rec;
        }
        if let Some(qts) = req.quote_ts_ms {
            let age_ms = now.saturating_sub(qts);
            if age_ms > self.cfg.max_quote_age_ms || qts > now + 15_000 {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Blocked,
                    req.source.clone(),
                    sym,
                    req.side.clone(),
                    0.0,
                    format!(
                        "stale price feed rejected (quote age {}ms > max {}ms)",
                        age_ms, self.cfg.max_quote_age_ms
                    ),
                );
                self.record_action(rec.clone());
                self.record_shield_block("stale_price_feed", &rec);
                return rec;
            }
        }

        let mut plan = match build_entry_and_stop_orders_with_bounds(
            req,
            self.cfg.max_order_usd,
            now,
            self.cfg.venue,
            self.cfg.min_stop_dist_pct,
            self.cfg.max_stop_dist_pct,
        ) {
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
                self.record_shield_block("order_plan_invalid", &rec);
                return rec;
            }
        };
        let idem_key = req.effective_idempotency_key();
        if idem_key.is_none() {
            // Monotonic sequence avoids same-millisecond clientOrderId collisions on both Binance & Hyperliquid.
            let seed = self.hl_next_nonce();
            match self.cfg.venue {
                ExecVenue::Binance => {
                    plan.client_order_id = format!("wt_e_{seed:016x}");
                    plan.stop_client_order_id = format!("wt_s_{seed:016x}");
                }
                ExecVenue::Hyperliquid => {
                    plan.symbol = sym.clone();
                    plan.client_order_id = hl_cloid(seed, false);
                    plan.stop_client_order_id = hl_cloid(seed, true);
                }
            }
        } else if self.cfg.venue == ExecVenue::Hyperliquid {
            plan.symbol = sym.clone();
        }

        // Serialize order admission & exchange submission so concurrent signals cannot breach caps or duplicate.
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
            self.record_shield_block("kill_switch_engaged", &rec);
            return rec;
        }

        // Check idempotency key, total live notional, daily loss, & HWM drawdown ceiling atomically before sending.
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
            if let Some(ref k) = idem_key
                && rt.seen_idempotency_set.contains(k)
            {
                let rec = ExecActionRecord::simple(
                    now,
                    ExecOutcomeKind::Blocked,
                    req.source.clone(),
                    plan.symbol,
                    req.side.clone(),
                    plan.notional_usd,
                    format!("duplicate order suppressed by idempotency key '{k}' (clientOrderId={})", plan.client_order_id),
                );
                push_action(&mut rt, rec.clone());
                push_shield_block(
                    &mut rt,
                    ShieldBlockRecord {
                        at: rec.at,
                        rule: "duplicate_idempotency_key".into(),
                        source: rec.source.clone(),
                        symbol: rec.symbol.clone(),
                        side: rec.side.clone(),
                        notional_usd: rec.notional_usd,
                        detail: rec.detail.clone(),
                    },
                );
                return rec;
            }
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
                push_shield_block(
                    &mut rt,
                    ShieldBlockRecord {
                        at: rec.at,
                        rule: "daily_loss_cap_reached".into(),
                        source: rec.source.clone(),
                        symbol: rec.symbol.clone(),
                        side: rec.side.clone(),
                        notional_usd: rec.notional_usd,
                        detail: rec.detail.clone(),
                    },
                );
                drop(rt);
                let _ = self.engage_kill_switch("daily_loss_cap_reached");
                return rec;
            }
            if rt.peak_equity_usd > 0.0 {
                let dd_pct = (((rt.peak_equity_usd - rt.current_equity_usd).max(0.0)) / rt.peak_equity_usd) * 100.0;
                if dd_pct >= self.cfg.max_drawdown_pct {
                    let rec = ExecActionRecord::simple(
                        now,
                        ExecOutcomeKind::Killed,
                        req.source.clone(),
                        plan.symbol,
                        req.side.clone(),
                        plan.notional_usd,
                        format!("max drawdown ceiling reached (-{dd_pct:.2}% >= -{:.1}%)", self.cfg.max_drawdown_pct),
                    );
                    push_action(&mut rt, rec.clone());
                    push_shield_block(
                        &mut rt,
                        ShieldBlockRecord {
                            at: rec.at,
                            rule: "max_drawdown_hwm_killed".into(),
                            source: rec.source.clone(),
                            symbol: rec.symbol.clone(),
                            side: rec.side.clone(),
                            notional_usd: rec.notional_usd,
                            detail: rec.detail.clone(),
                        },
                    );
                    drop(rt);
                    let _ = self.engage_kill_switch("max_drawdown_hwm_killed");
                    return rec;
                }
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
                push_shield_block(
                    &mut rt,
                    ShieldBlockRecord {
                        at: rec.at,
                        rule: "max_total_notional_cap".into(),
                        source: rec.source.clone(),
                        symbol: rec.symbol.clone(),
                        side: rec.side.clone(),
                        notional_usd: rec.notional_usd,
                        detail: rec.detail.clone(),
                    },
                );
                return rec;
            }
            if let Some(ref k) = idem_key {
                record_idempotency_key(&mut rt, k.clone());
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
            return self
                .submit_signal_hyperliquid(req, &plan, now, idem_key.as_deref())
                .await;
        }

        // Testnet / Live execution against Binance USD-M Futures REST API.
        let Some(base_url) = self.cfg.mode.base_url() else {
            self.release_idempotency_key(idem_key.as_deref());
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
            // Only release idempotency key on provably pre-fill HTTP 4xx rejections (never on timeout/5xx ambiguity).
            if err.starts_with("HTTP 4") {
                self.release_idempotency_key(idem_key.as_deref());
            }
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

    fn release_idempotency_key(&self, key: Option<&str>) {
        let Some(k) = key else { return };
        if let Ok(mut rt) = self.rt.lock() {
            rt.seen_idempotency_set.remove(k);
        }
    }

    async fn submit_signal_hyperliquid(
        &self,
        req: &SignalOrderRequest,
        plan: &OrderPlan,
        now: i64,
        idem_key: Option<&str>,
    ) -> ExecActionRecord {
        let Some(base_url) = self.cfg.mode.hl_base_url() else {
            self.release_idempotency_key(idem_key);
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
                self.release_idempotency_key(idem_key);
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
            self.release_idempotency_key(idem_key);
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
                    self.release_idempotency_key(idem_key);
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
                    self.release_idempotency_key(idem_key);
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
                    self.release_idempotency_key(idem_key);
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

    /// Best-effort cancels open orders on exchange after kill switch.
    /// When `preserve_protective_stops == true` (standard `/kill` without flatten), strictly cancels
    /// only non-stop / non-reduce-only entry orders so open positions NEVER lose their exchange SL!
    /// When `preserve_protective_stops == false` (invoked AFTER `/kill flatten`), cancels all open
    /// orders including Hyperliquid `frontendOpenOrders` triggers.
    pub async fn cancel_open_orders_best_effort(&self, preserve_protective_stops: bool) {
        if self.cfg.venue == ExecVenue::Hyperliquid {
            let Some(base_url) = self.cfg.mode.hl_base_url() else { return };
            let Some(user) = self.hl_query_user() else { return };
            let url = format!("{base_url}/info");
            let Ok(val) = self
                .hl_post_json(&url, &json!({ "type": "frontendOpenOrders", "user": user }))
                .await
            else {
                return;
            };
            let Some(orders) = val.as_array() else { return };
            let mut cancels_pack = Vec::new();
            let mut cancels_json = Vec::new();
            for o in orders {
                let Some(coin) = o["coin"].as_str() else { continue };
                let Some(oid) = o["oid"].as_u64() else { continue };
                let is_reduce = o["reduceOnly"].as_bool().unwrap_or(false);
                let is_trigger = o["isTrigger"].as_bool().unwrap_or(false);
                if preserve_protective_stops && (is_reduce || is_trigger) {
                    continue;
                }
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
                if let Err(e) = self.hl_post_signed(base_url, &ap, aj).await {
                    tracing::error!(error = %e, preserve_protective_stops, "HL cancel_open_orders failed");
                }
            }
            return;
        }
        let Some(base_url) = self.cfg.mode.base_url() else { return };
        if self.cfg.api_key.is_empty() || self.cfg.api_secret.is_empty() {
            return;
        }
        if preserve_protective_stops {
            // Cancel ONLY non-reduceOnly, non-stop entry orders so resting STOP_MARKET protection remains intact.
            let qs = build_signed_query(&[("timestamp", now_ms().to_string())], &self.cfg.api_secret);
            let url = format!("{base_url}/fapi/v1/openOrders?{qs}");
            let Ok(res) = self.http.get(&url).header("X-MBX-APIKEY", &self.cfg.api_key).send().await else {
                return;
            };
            if !res.status().is_success() {
                return;
            }
            let Ok(text) = res.text().await else { return };
            let Ok(rows) = serde_json::from_str::<Vec<Value>>(&text) else { return };
            for r in rows {
                let Some(sym) = r["symbol"].as_str() else { continue };
                let Some(order_id) = r["orderId"].as_i64() else { continue };
                let reduce_only = r["reduceOnly"].as_bool().unwrap_or(false) || r["closePosition"].as_bool().unwrap_or(false);
                let otype = r["type"].as_str().unwrap_or("").to_ascii_uppercase();
                if reduce_only || otype.contains("STOP") || otype.contains("TAKE_PROFIT") {
                    continue;
                }
                let cqs = build_signed_query(
                    &[
                        ("symbol", sym.to_string()),
                        ("orderId", order_id.to_string()),
                        ("timestamp", now_ms().to_string()),
                    ],
                    &self.cfg.api_secret,
                );
                let _ = self
                    .http
                    .delete(format!("{base_url}/fapi/v1/order?{cqs}"))
                    .header("X-MBX-APIKEY", &self.cfg.api_key)
                    .send()
                    .await;
            }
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

    /// Spawns immediate startup reconciliation followed by a 60s background reconciliation,
    /// protective-stop audit, account equity HWM drawdown monitor, and UTC realized-PnL sync.
    /// Strictly fails closed: BOTH positions and open protective-stop orders must succeed before
    /// `startup_reconciled` transitions to `true`.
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
            // Run immediate startup reconciliation BEFORE accepting any live entries.
            loop {
                iv.tick().await;
                if self.is_killed() {
                    break;
                }
                match (
                    self.fetch_exchange_positions_and_equity(base_url).await,
                    self.fetch_exchange_open_orders(base_url).await,
                ) {
                    (Ok((snaps, equity_opt)), Ok(open_orders)) => {
                        let _ = self.apply_reconcile_with_stops(&snaps, Some(&open_orders), now_ms());
                        if let Some(eq) = equity_opt {
                            let _ = self.sync_account_equity(eq, now_ms());
                        }
                    }
                    (pos_res, ord_res) => {
                        tracing::warn!(
                            pos_err = ?pos_res.err(),
                            ord_err = ?ord_res.err(),
                            startup_reconciled = self.is_startup_reconciled(),
                            "live_exec reconcile skipped (both positions and openOrders must succeed)"
                        );
                    }
                }
                if let Ok(day_pnl) = self.fetch_utc_day_realized_pnl(base_url).await {
                    self.sync_utc_day_realized_pnl(day_pnl, now_ms());
                }
            }
        });
    }

    /// Best-effort emergency flatten of tracked open positions after kill switch (only when explicitly requested).
    /// Scopes to `tracked_positions` when non-empty (protecting manual trades), rounds strictly to venue lot size,
    /// requires fresh `allMids` on Hyperliquid, logs all unconfirmed fills, and clears `tracked_positions` only on
    /// confirmed closes.
    pub async fn flatten_tracked_positions_best_effort(&self) {
        let base_url = match self.cfg.venue {
            ExecVenue::Binance => self.cfg.mode.base_url(),
            ExecVenue::Hyperliquid => self.cfg.mode.hl_base_url(),
        };
        let Some(base_url) = base_url else {
            if self.cfg.mode == ExecMode::DryRun
                && let Ok(mut rt) = self.rt.lock()
            {
                rt.tracked_positions.clear();
            }
            return;
        };
        let tracked_syms: HashSet<String> = self
            .rt
            .lock()
            .map(|rt| rt.tracked_positions.keys().map(|s| s.to_ascii_uppercase()).collect())
            .unwrap_or_default();

        if self.cfg.venue == ExecVenue::Hyperliquid {
            let Some(user) = self.hl_query_user() else { return };
            let Ok(body) = self
                .hl_post_json(&format!("{base_url}/info"), &json!({ "type": "clearinghouseState", "user": user }))
                .await
            else {
                tracing::error!("CRITICAL: HL emergency flatten could not fetch clearinghouseState");
                return;
            };
            let Ok(mids) = self
                .hl_post_json(&format!("{base_url}/info"), &json!({ "type": "allMids" }))
                .await
            else {
                tracing::error!("CRITICAL: HL emergency flatten refused because live allMids unavailable");
                return;
            };
            if let Some(arr) = body["assetPositions"].as_array() {
                for item in arr {
                    let p = &item["position"];
                    let Some(coin) = p["coin"].as_str() else { continue };
                    if !tracked_syms.is_empty() && !tracked_syms.contains(&coin.to_ascii_uppercase()) {
                        continue;
                    }
                    let szi: f64 = p["szi"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                    if szi.abs() <= 1e-9 {
                        continue;
                    }
                    let Ok((asset_id, sz_dec)) = self.hl_resolve_asset(base_url, coin).await else { continue };
                    let Some(mid) = mids
                        .get(coin)
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .filter(|v| v.is_finite() && *v > 0.0)
                    else {
                        tracing::error!(coin, "CRITICAL: HL emergency flatten missing live mid price");
                        continue;
                    };
                    let rounded_sz = hl_sign::round_size(szi.abs(), sz_dec);
                    if rounded_sz <= 0.0 {
                        continue;
                    }
                    let close_is_buy = szi < 0.0;
                    let limit_px = if close_is_buy {
                        mid * (1.0 + HL_CLOSE_SLIPPAGE_PCT)
                    } else {
                        mid * (1.0 - HL_CLOSE_SLIPPAGE_PCT)
                    };
                    let px_w = hl_sign::to_wire(hl_sign::round_price(limit_px, sz_dec));
                    let qty_w = hl_sign::to_wire(rounded_sz);
                    let (ap, aj) = build_hl_reduce_close_action(asset_id, close_is_buy, &px_w, &qty_w);
                    match self.hl_post_signed(base_url, &ap, aj).await {
                        Ok(resp) => {
                            let filled = resp["status"].as_str() == Some("ok")
                                && resp["response"]["data"]["statuses"]
                                    .as_array()
                                    .and_then(|a| a.first())
                                    .is_some_and(|s| s.get("filled").is_some());
                            if filled {
                                if let Ok(mut rt) = self.rt.lock() {
                                    rt.tracked_positions.remove(coin);
                                }
                            } else {
                                tracing::error!(coin, qty = %qty_w, resp = %resp, "CRITICAL: HL emergency flatten did not confirm fill");
                            }
                        }
                        Err(err) => {
                            tracing::error!(coin, qty = %qty_w, error = %err, "CRITICAL: HL emergency flatten failed");
                        }
                    }
                }
            }
            return;
        }

        if self.cfg.api_key.is_empty() || self.cfg.api_secret.is_empty() {
            return;
        }
        let qs = build_signed_query(&[("timestamp", now_ms().to_string())], &self.cfg.api_secret);
        let url = format!("{base_url}/fapi/v2/positionRisk?{qs}");
        let Ok(res) = self
            .http
            .get(&url)
            .header("X-MBX-APIKEY", &self.cfg.api_key)
            .send()
            .await
        else {
            tracing::error!("CRITICAL: Binance emergency flatten could not fetch positionRisk");
            return;
        };
        if !res.status().is_success() {
            tracing::error!(status = res.status().as_u16(), "CRITICAL: Binance emergency flatten positionRisk HTTP error");
            return;
        }
        let Ok(text) = res.text().await else { return };
        let Ok(rows) = serde_json::from_str::<Vec<Value>>(&text) else { return };
        for r in rows {
            let Some(sym) = r["symbol"].as_str() else { continue };
            if !tracked_syms.is_empty() && !tracked_syms.contains(&sym.to_ascii_uppercase()) {
                continue;
            }
            let amt: f64 = r["positionAmt"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
            if amt.abs() <= 1e-9 {
                continue;
            }
            let qdec = qty_decimals(sym);
            let scale = 10_f64.powi(qdec as i32);
            let rounded_qty = (amt.abs() * scale).floor() / scale;
            if rounded_qty <= 0.0 {
                continue;
            }
            let close_side = if amt > 0.0 { "SELL" } else { "BUY" };
            let params = vec![
                ("symbol", sym.to_string()),
                ("side", close_side.to_string()),
                ("type", "MARKET".to_string()),
                ("quantity", format!("{rounded_qty:.qdec$}")),
                ("reduceOnly", "true".to_string()),
                ("timestamp", now_ms().to_string()),
            ];
            match self.post_signed(base_url, "/fapi/v1/order", &params).await {
                Ok(_) => {
                    if let Ok(mut rt) = self.rt.lock() {
                        rt.tracked_positions.remove(sym);
                    }
                }
                Err(err) => {
                    if err.contains("-2022") {
                        if let Ok(mut rt) = self.rt.lock() {
                            rt.tracked_positions.remove(sym);
                        }
                    } else {
                        tracing::error!(symbol = sym, qty = rounded_qty, error = %err, "CRITICAL: Binance emergency flatten failed");
                    }
                }
            }
        }
    }

    async fn fetch_exchange_open_orders(&self, base_url: &str) -> Result<Vec<OpenOrderSnapshot>, String> {
        if self.cfg.venue == ExecVenue::Hyperliquid {
            let user = self.hl_query_user().ok_or_else(|| "missing HL user address".to_string())?;
            let url = format!("{base_url}/info");
            let val = self
                .hl_post_json(&url, &json!({ "type": "frontendOpenOrders", "user": user }))
                .await?;
            let mut out = Vec::new();
            if let Some(arr) = val.as_array() {
                for o in arr {
                    let Some(coin) = o["coin"].as_str() else { continue };
                    let side = match o["side"].as_str() {
                        Some("B") | Some("buy") | Some("BUY") => "BUY",
                        Some("A") | Some("S") | Some("sell") | Some("SELL") => "SELL",
                        _ => continue, // Never guess side on malformed payload
                    };
                    let reduce_only = o["reduceOnly"].as_bool().unwrap_or(false);
                    let is_trigger = o["isTrigger"].as_bool().unwrap_or(false);
                    let otype = o["orderType"].as_str().unwrap_or("").to_ascii_lowercase();
                    let is_stop = is_trigger && (otype.contains("stop") || otype.contains("sl"));
                    let quantity = o["sz"]
                        .as_str()
                        .and_then(|s| s.parse::<f64>().ok())
                        .or_else(|| o["origSz"].as_str().and_then(|s| s.parse::<f64>().ok()))
                        .filter(|v| v.is_finite() && *v >= 0.0)
                        .unwrap_or(0.0);
                    let close_position = is_stop && reduce_only && quantity <= 0.0;
                    out.push(OpenOrderSnapshot {
                        symbol: coin.to_string(),
                        side: side.to_string(),
                        reduce_only,
                        is_stop,
                        quantity,
                        close_position,
                        client_order_id: o["cloid"].as_str().map(str::to_string),
                    });
                }
            }
            return Ok(out);
        }
        let qs = build_signed_query(&[("timestamp", now_ms().to_string())], &self.cfg.api_secret);
        let url = format!("{base_url}/fapi/v1/openOrders?{qs}");
        let res = self
            .http
            .get(&url)
            .header("X-MBX-APIKEY", &self.cfg.api_key)
            .send()
            .await
            .map_err(|e| format!("openOrders http error: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("openOrders HTTP {}", res.status().as_u16()));
        }
        let text = res.text().await.map_err(|e| format!("openOrders body: {e}"))?;
        let rows: Vec<Value> = serde_json::from_str(&text).map_err(|e| format!("openOrders json: {e}"))?;
        let mut out = Vec::new();
        for r in rows {
            let Some(sym) = r["symbol"].as_str() else { continue };
            let side = r["side"].as_str().unwrap_or("").to_ascii_uppercase();
            if side != "BUY" && side != "SELL" {
                continue;
            }
            let close_position = r["closePosition"].as_bool().unwrap_or(false);
            let reduce_only = r["reduceOnly"].as_bool().unwrap_or(false) || close_position;
            let otype = r["type"].as_str().unwrap_or("").to_ascii_uppercase();
            let is_stop = otype.contains("STOP");
            let quantity = r["origQty"]
                .as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v >= 0.0)
                .unwrap_or(0.0);
            out.push(OpenOrderSnapshot {
                symbol: sym.to_string(),
                side,
                reduce_only,
                is_stop,
                quantity,
                close_position,
                client_order_id: r["clientOrderId"].as_str().map(str::to_string),
            });
        }
        Ok(out)
    }

    async fn fetch_exchange_positions_and_equity(&self, base_url: &str) -> Result<(Vec<PositionSnapshot>, Option<f64>), String> {
        if self.cfg.venue == ExecVenue::Hyperliquid {
            let user = self.hl_query_user().ok_or_else(|| "missing HL user address".to_string())?;
            let url = format!("{base_url}/info");
            let body = self
                .hl_post_json(&url, &json!({ "type": "clearinghouseState", "user": user }))
                .await?;
            // Include `>= 0.0` so a liquidated $0.00 account still trips the 100% HWM drawdown kill switch.
            let equity = body["marginSummary"]["accountValue"]
                .as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v >= 0.0);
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
                            quantity: szi.abs(),
                        });
                    }
                }
            }
            return Ok((out, equity));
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
                    quantity: amt.abs(),
                });
            }
        }
        // Best-effort account equity fetch for HWM drawdown monitoring (includes >= 0.0 for wiped accounts).
        let acct_qs = build_signed_query(&[("timestamp", now_ms().to_string())], &self.cfg.api_secret);
        let acct_url = format!("{base_url}/fapi/v2/account?{acct_qs}");
        let equity = match self
            .http
            .get(&acct_url)
            .header("X-MBX-APIKEY", &self.cfg.api_key)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => resp
                .text()
                .await
                .ok()
                .and_then(|t| serde_json::from_str::<Value>(&t).ok())
                .and_then(|v| v["totalMarginBalance"].as_str().and_then(|s| s.parse::<f64>().ok()))
                .filter(|v| v.is_finite() && *v >= 0.0),
            _ => None,
        };
        Ok((out, equity))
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

    /// Syncs authoritative exchange UTC daily realized PnL and enforces ONLY the daily loss cap
    /// (never mutates HWM equity, which is strictly owned by `sync_account_equity` to prevent double-counting).
    fn sync_utc_day_realized_pnl(&self, total_day_pnl_usd: f64, now: i64) {
        if !total_day_pnl_usd.is_finite() {
            return;
        }
        let daily_breached = {
            let Ok(mut rt) = self.rt.lock() else { return };
            let day = now.div_euclid(DAY_MS);
            if rt.day_bucket != day {
                rt.day_bucket = day;
            }
            rt.daily_realized_pnl_usd = total_day_pnl_usd;
            rt.daily_realized_pnl_usd <= -self.cfg.max_daily_loss_usd
        };
        if daily_breached {
            let _ = self.engage_kill_switch("daily_loss_cap_reached");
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
        let now = now_ms();
        let killed = self.is_killed();
        let killed_at = self.killed_at.load(Ordering::SeqCst);
        let startup_reconciled = self.is_startup_reconciled();
        let block = self.cfg.arm_block_reason();
        let (kill_reason, daily_pnl, peak_eq, cur_eq, max_dd_seen, positions, recent, shield_blocks, last_reconcile) =
            self.rt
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
                        rt.peak_equity_usd,
                        rt.current_equity_usd,
                        rt.max_drawdown_pct_seen,
                        pos,
                        rt.recent_actions.iter().cloned().collect::<Vec<_>>(),
                        rt.shield_blocks.iter().cloned().collect::<Vec<_>>(),
                        rt.last_reconcile.clone(),
                    )
                })
                .unwrap_or_else(|_| (None, 0.0, 0.0, 0.0, 0.0, Vec::new(), Vec::new(), Vec::new(), None));
        let cur_dd_pct = if peak_eq > 0.0 {
            (((peak_eq - cur_eq).max(0.0)) / peak_eq) * 100.0
        } else {
            0.0
        };
        let blocks_24h = shield_blocks.iter().filter(|b| b.at >= now - DAY_MS).count();
        json!({
            "mode": self.cfg.mode.as_str(),
            "venue": self.cfg.venue.as_str(),
            "hlSignerAddress": self.hl_signer_address(),
            "armed": !killed && block.is_none(),
            "armBlockReason": block,
            "startupReconciled": startup_reconciled,
            "killed": killed,
            "killedAt": (killed_at > 0).then_some(killed_at),
            "killReason": kill_reason,
            "apiKeysConfigured": self.cfg.credentials_configured(),
            "allowlist": allowlist,
            "caps": {
                "maxOrderUsd": self.cfg.max_order_usd,
                "maxTotalUsd": self.cfg.max_total_usd,
                "maxDailyLossUsd": self.cfg.max_daily_loss_usd,
                "maxDrawdownPct": self.cfg.max_drawdown_pct,
                "maxQuoteAgeMs": self.cfg.max_quote_age_ms,
                "blockEntriesInFreeFall": self.cfg.block_entries_in_free_fall,
            },
            "drawdown": {
                "peakEquityUsd": (peak_eq * 100.0).round() / 100.0,
                "currentEquityUsd": (cur_eq * 100.0).round() / 100.0,
                "currentDrawdownPct": (cur_dd_pct * 100.0).round() / 100.0,
                "maxDrawdownSeenPct": (max_dd_seen * 100.0).round() / 100.0,
                "maxDrawdownCapPct": self.cfg.max_drawdown_pct,
            },
            "permissionBoundary": {
                "humanApprovalRequired": ["promote_strategy", "change_risk_caps", "enable_live_mode", "apply_nightly_proposals"],
                "autonomous247Protection": ["exchange_side_stop_loss", "daily_loss_kill", "hwm_drawdown_kill", "reconcile_drift_kill", "free_fall_entry_pause"],
            },
            "dailyRealizedPnlUsd": (daily_pnl * 100.0).round() / 100.0,
            "trackedPositions": positions,
            "lastReconcile": last_reconcile,
            "shieldBlockCount24h": blocks_24h,
            "shieldBlocks": shield_blocks,
            "recentActions": recent,
            "now": now,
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

fn push_shield_block(rt: &mut LiveExecRuntime, rec: ShieldBlockRecord) {
    rt.shield_blocks.push_front(rec);
    while rt.shield_blocks.len() > MAX_SHIELD_BLOCKS {
        rt.shield_blocks.pop_back();
    }
}

fn record_idempotency_key(rt: &mut LiveExecRuntime, key: String) {
    if rt.seen_idempotency_set.insert(key.clone()) {
        rt.seen_idempotency_order.push_back(key);
        while rt.seen_idempotency_order.len() > MAX_IDEMPOTENCY_KEYS {
            if let Some(old) = rt.seen_idempotency_order.pop_front() {
                rt.seen_idempotency_set.remove(&old);
            }
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StressTestScenario {
    pub id: &'static str,
    pub name: &'static str,
    pub passed: bool,
    pub what_happened: String,
    pub safeguard: &'static str,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StressTestSuiteReport {
    pub all_passed: bool,
    pub passed_count: usize,
    pub total_count: usize,
    pub ran_at: i64,
    pub scenarios: Vec<StressTestScenario>,
}

/// Deterministic 7-scenario Failure-Mode Stress Test Suite executed in complete isolation
/// (zero network I/O, zero mutation of production executor state).
pub async fn run_failure_mode_stress_tests() -> StressTestSuiteReport {
    let now = now_ms();
    let mut scenarios = Vec::with_capacity(7);

    let make_req = |id: i64, quote_ts: Option<i64>, regime: Option<&str>| SignalOrderRequest {
        source: "wallet_shadow".into(),
        coin: "BTC".into(),
        side: "long".into(),
        entry_price: 90_000.0,
        stop_price: 89_100.0,
        risk_mult: 1.0,
        paper_trade_id: Some(id),
        max_notional_override_usd: Some(90.0),
        quote_ts_ms: quote_ts,
        idempotency_key: None,
        regime: regime.map(str::to_string),
    };

    // 1. Flash Crash (-18% HWM equity shock + free-fall regime pause)
    {
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            initial_equity_usd: 1_000.0,
            max_drawdown_pct: 15.0,
            ..Default::default()
        });
        let paused = exec.submit_signal(&make_req(101, Some(now), Some("free_fall"))).await;
        let killed = exec.sync_account_equity(820.0, now); // -18% crash
        let blocked_after = exec.submit_signal(&make_req(102, Some(now), Some("calm"))).await;
        let close_ok = exec
            .close_signal_position("wallet_shadow", "BTC", "long", 90.0, Some("0.001"), Some("wt_s_1"))
            .await;
        let ok = paused.kind == ExecOutcomeKind::Blocked
            && killed
            && exec.is_killed()
            && blocked_after.kind == ExecOutcomeKind::Killed
            && close_ok.kind == ExecOutcomeKind::DryRunSimulated;
        scenarios.push(StressTestScenario {
            id: "flash_crash_drawdown_kill",
            name: "Flash Crash & -15% HWM Drawdown Kill",
            passed: ok,
            what_happened: format!(
                "FREE FALL entry={:?}; -18% equity shock engaged kill_switch={}; post-kill entry={:?}; protective close={:?}",
                paused.kind, exec.is_killed(), blocked_after.kind, close_ok.kind
            ),
            safeguard: "Shield blocks new entries in FREE FALL, permanently trips kill switch at -15% HWM drawdown, and keeps protective closes allowed 24/7.",
        });
    }

    // 2. Duplicate Order / Retry Storm
    {
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            max_total_usd: 500.0,
            ..Default::default()
        });
        let req = make_req(202, Some(now), Some("calm"));
        let p1 = build_entry_and_stop_orders_for_venue(&req, 100.0, now, ExecVenue::Binance).unwrap();
        let p2 = build_entry_and_stop_orders_for_venue(&req, 100.0, now + 9_500, ExecVenue::Binance).unwrap();
        let first = exec.submit_signal(&req).await;
        let dup = exec.submit_signal(&req).await;
        let ok = p1.client_order_id == p2.client_order_id
            && first.kind == ExecOutcomeKind::DryRunSimulated
            && dup.kind == ExecOutcomeKind::Blocked
            && dup.detail.contains("duplicate order suppressed");
        scenarios.push(StressTestScenario {
            id: "duplicate_order_idempotency",
            name: "Duplicate Order / Retry Storm",
            passed: ok,
            what_happened: format!(
                "Retry generated identical clientOrderId={}; 1st={:?}, 2nd={:?} ({})",
                p1.client_order_id, first.kind, dup.kind, dup.detail
            ),
            safeguard: "Deterministic SHA-256 clientOrderId/cloid + submit_lock idempotency cache blocks double fills.",
        });
    }

    // 3. Missed / Missing Protective Stop Order
    {
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            ..Default::default()
        });
        let _ = exec.submit_signal(&make_req(303, Some(now), Some("calm"))).await;
        let rep = exec.apply_reconcile_with_stops(
            &[PositionSnapshot { symbol: "BTCUSDT".into(), signed_notional_usd: 90.0, quantity: 0.001 }],
            Some(&[]), // Zero resting reduce-only stop orders!
            now,
        );
        let ok = !rep.ok
            && rep.mismatches.iter().any(|m| m.contains("NO resting reduce-only SELL stop"))
            && exec.is_killed();
        scenarios.push(StressTestScenario {
            id: "missed_protective_stop",
            name: "Missed Exchange-Side Protective Stop",
            passed: ok,
            what_happened: format!(
                "Reconcile ok={} (mismatches={}); kill_switch={}",
                rep.ok,
                rep.mismatches.join("; "),
                exec.is_killed()
            ),
            safeguard: "Startup & periodic reconciliation audits open reduce-only stop orders for every position and trips kill switch if unprotected.",
        });
    }

    // 4. Stale Price Feed
    {
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            max_quote_age_ms: 30_000,
            ..Default::default()
        });
        let stale_req = make_req(404, Some(now - 90_000), Some("calm"));
        let res = exec.submit_signal(&stale_req).await;
        let ok = res.kind == ExecOutcomeKind::Blocked && res.detail.contains("stale price feed");
        scenarios.push(StressTestScenario {
            id: "stale_price_feed",
            name: "Stale Price Feed (>30s Quote Age)",
            passed: ok,
            what_happened: format!("90s-old quote outcome={:?} ({})", res.kind, res.detail),
            safeguard: "Shield validates quote_ts_ms age against maxQuoteAgeMs before planning any order.",
        });
    }

    // 5. API Timeout / Unknown Fill State & Startup Gate
    {
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::Testnet,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            api_key: "test_k".into(),
            api_secret: "test_s".into(),
            require_startup_reconcile: true,
            ..Default::default()
        });
        let pre_boot = exec.submit_signal(&make_req(505, Some(now), Some("calm"))).await;
        // Exchange actually filled a $120 position during an earlier API timeout, unknown locally:
        let drift = exec.apply_reconcile_with_stops(
            &[PositionSnapshot { symbol: "ETHUSDT".into(), signed_notional_usd: 120.0, quantity: 0.05 }],
            Some(&[OpenOrderSnapshot {
                symbol: "ETHUSDT".into(),
                side: "SELL".into(),
                reduce_only: true,
                is_stop: true,
                quantity: 0.05,
                close_position: false,
                client_order_id: None,
            }]),
            now,
        );
        let ok = pre_boot.kind == ExecOutcomeKind::Blocked
            && pre_boot.detail.contains("startup exchange")
            && !drift.ok
            && exec.is_killed();
        scenarios.push(StressTestScenario {
            id: "api_timeout_reconcile_drift",
            name: "API Timeout / Unknown Fill & Startup Gate",
            passed: ok,
            what_happened: format!(
                "Pre-reconcile live entry={:?}; phantom $120 ETH fill caught by reconcile (ok={}) -> kill_switch={}",
                pre_boot.kind, drift.ok, exec.is_killed()
            ),
            safeguard: "Live entries stay blocked until startup reconciliation succeeds; any phantom exchange position trips kill switch.",
        });
    }

    // 6. UTC Midnight Timezone Rollover (resets daily PnL, preserves HWM drawdown!)
    {
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            initial_equity_usd: 1_000.0,
            max_daily_loss_usd: 100.0,
            max_drawdown_pct: 15.0,
            ..Default::default()
        });
        let day1_end = 1_700_006_399_000; // 23:59:59 UTC
        let day2_start = day1_end + 2_000; // 00:00:01 UTC next day
        let hit1 = exec.note_realized_pnl(-80.0, day1_end); // -8% HWM, daily -$80 (< -$100 cap)
        let hit2 = exec.note_realized_pnl(-80.0, day2_start); // daily resets to -$80, BUT HWM is now -$160 (-16% >= 15%!)
        let ok = !hit1 && hit2 && exec.is_killed();
        scenarios.push(StressTestScenario {
            id: "utc_midnight_timezone_rollover",
            name: "UTC Midnight Rollover vs Cumulative Drawdown",
            passed: ok,
            what_happened: format!(
                "Day1 -$80 killed={hit1}; Day2 00:00:01 UTC -$80 reset daily bucket but breached -16% HWM -> killed={hit2}"
            ),
            safeguard: "UTC day_bucket resets daily PnL cleanly at 00:00 UTC without ever erasing peak-to-trough HWM drawdown.",
        });
    }

    // 7. Partial Fill Accounting
    {
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            venue: ExecVenue::Hyperliquid,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            max_order_usd: 100.0,
            max_total_usd: 200.0,
            ..Default::default()
        });
        let r_open = exec.submit_signal(&make_req(707, Some(now), Some("calm"))).await;
        // Simulate partial fill close (50% closed, 50% remaining) and verify exact remaining notional matches exchange!
        let half = r_open.notional_usd * 0.5;
        let _ = exec.close_signal_position("wallet_shadow", "BTC", "long", half, Some("0.0005"), None).await;
        let recon_mid = exec.apply_reconcile_with_stops(
            &[PositionSnapshot { symbol: "BTC".into(), signed_notional_usd: half, quantity: 0.0005 }],
            Some(&[OpenOrderSnapshot {
                symbol: "BTC".into(),
                side: "SELL".into(),
                reduce_only: true,
                is_stop: true,
                quantity: 0.0005,
                close_position: false,
                client_order_id: r_open.stop_client_order_id.clone(),
            }]),
            now,
        );
        let _ = exec.close_signal_position("wallet_shadow", "BTC", "long", half, Some("0.0005"), None).await;
        let recon_flat = exec.apply_reconcile_snapshot(&[], now);
        let ok = r_open.kind == ExecOutcomeKind::DryRunSimulated && recon_mid.ok && recon_flat.ok && !exec.is_killed();
        scenarios.push(StressTestScenario {
            id: "partial_fill_accounting",
            name: "Partial Fill Notional & Reconciliation Accounting",
            passed: ok,
            what_happened: format!(
                "Opened ${:.2}, closed half (${:.2}), mid-reconcile ok={}, final flat-reconcile ok={}",
                r_open.notional_usd, half, recon_mid.ok, recon_flat.ok
            ),
            safeguard: "Tracks exact filled totalSz * avgPx and fractional closes so partial fills reconcile with zero phantom drift.",
        });
    }

    let passed_count = scenarios.iter().filter(|s| s.passed).count();
    let total_count = scenarios.len();
    StressTestSuiteReport {
        all_passed: passed_count == total_count,
        passed_count,
        total_count,
        ran_at: now,
        scenarios,
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KillBody {
    pub reason: Option<String>,
    #[serde(default)]
    pub flatten_positions: bool,
}

/// `GET /api/live-exec/status` — strictly admin-guarded on proxied hosts (prevents cross-tenant exposure).
pub async fn get_status(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    require_strict_admin_auth(&state, &headers, "read live execution status")?;
    Ok(Json(state.live_exec.status_json()))
}

/// `GET /api/live-exec/stress-test` — runs isolated deterministic 7-scenario failure-mode stress suite.
pub async fn get_stress_test(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    require_strict_admin_auth(&state, &headers, "run execution stress-test diagnostics")?;
    let report = run_failure_mode_stress_tests().await;
    let val = serde_json::to_value(report)
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, format!("serialize stress test: {e}")))?;
    Ok(Json(val))
}

/// `POST /api/live-exec/kill` — strictly admin-guarded emergency kill switch (optional `flattenPositions: true`).
/// When `flattenPositions == false`, preserves resting protective stops while cancelling entry orders.
/// When `flattenPositions == true`, flattens tracked positions FIRST and then cancels all remaining orders.
pub async fn post_kill(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<KillBody>>,
) -> ApiResult<Json<Value>> {
    require_strict_admin_auth(&state, &headers, "engage live execution kill switch")?;
    let (reason, flatten) = match body {
        Some(Json(b)) => (
            b.reason.unwrap_or_else(|| "api_kill_switch".into()),
            b.flatten_positions,
        ),
        None => ("api_kill_switch".into(), false),
    };
    let mut resp = state.live_exec.engage_kill_switch(&reason);
    if let Some(obj) = resp.as_object_mut() {
        obj.insert("flattenRequested".into(), json!(flatten));
        obj.insert("protectiveStopsPreserved".into(), json!(!flatten));
    }
    let exec = state.live_exec.clone();
    tokio::spawn(async move {
        if flatten {
            exec.flatten_tracked_positions_best_effort().await;
            exec.cancel_open_orders_best_effort(false).await;
        } else {
            exec.cancel_open_orders_best_effort(true).await;
        }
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
            quote_ts_ms: None,
            idempotency_key: None,
            regime: None,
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
            quote_ts_ms: None,
            idempotency_key: None,
            regime: None,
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

        // Second order (distinct id) would exceed $150 total cap ($90 + $90 > $150) -> blocked!
        let mut req2 = sample_req("gate_alert", 1.0);
        req2.paper_trade_id = Some(43);
        let r2 = exec.submit_signal(&req2).await;
        assert_eq!(r2.kind, ExecOutcomeKind::Blocked);
        assert!(r2.detail.contains("total live notional cap"));

        // Closing the first order releases exact floored notional so a new order fits cleanly!
        let rc = exec
            .close_signal_position("gate_alert", "BTC", "long", r1.notional_usd, r1.quantity.as_deref(), r1.stop_client_order_id.as_deref())
            .await;
        assert_eq!(rc.kind, ExecOutcomeKind::DryRunSimulated);
        let mut req3 = sample_req("gate_alert", 1.0);
        req3.paper_trade_id = Some(44);
        let r3 = exec.submit_signal(&req3).await;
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
            &[PositionSnapshot { symbol: "ETHUSDT".into(), signed_notional_usd: 250.0, quantity: 0.1 }],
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
            quote_ts_ms: None,
            idempotency_key: None,
            regime: None,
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
            quote_ts_ms: None,
            idempotency_key: None,
            regime: None,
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

    #[tokio::test]
    async fn all_seven_failure_mode_stress_tests_pass() {
        let report = run_failure_mode_stress_tests().await;
        assert_eq!(report.total_count, 7);
        for s in &report.scenarios {
            assert!(s.passed, "stress test {} failed: {}", s.id, s.what_happened);
        }
        assert!(report.all_passed);
    }

    #[test]
    fn exchange_equity_sync_never_double_counts_realized_pnl_and_handles_zero_equity_and_dust_stops() {
        // 1. Winning day must NOT double-count +$250 into peak_equity and falsely kill on next 60s tick!
        let exec = LiveExecutor::new(LiveExecConfig {
            mode: ExecMode::DryRun,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            max_daily_loss_usd: 100.0,
            max_drawdown_pct: 15.0,
            ..Default::default()
        });
        assert!(!exec.sync_account_equity(1_000.0, 1_000));
        assert!(!exec.sync_account_equity(1_250.0, 2_000)); // +$250 winning day
        exec.sync_utc_day_realized_pnl(250.0, 2_000);
        // Next tick reads same $1,250 equity -> MUST NOT falsely trip kill switch!
        assert!(!exec.sync_account_equity(1_250.0, 3_000));
        assert!(!exec.is_killed());

        // 2. Wiped $0.00 equity MUST trip 100% HWM drawdown kill switch!
        assert!(exec.sync_account_equity(0.0, 4_000));
        assert!(exec.is_killed());

        // 3. Dust protective stop covering <95% of open position quantity MUST fail stop audit!
        let gaps = reconcile_protective_stops(
            &[PositionSnapshot { symbol: "BTCUSDT".into(), signed_notional_usd: 1_000.0, quantity: 0.01 }],
            &[OpenOrderSnapshot {
                symbol: "BTCUSDT".into(),
                side: "SELL".into(),
                reduce_only: true,
                is_stop: true,
                quantity: 0.001, // only 10% covered!
                close_position: false,
                client_order_id: None,
            }],
        );
        assert_eq!(gaps.len(), 1);
        assert!(gaps[0].contains("<95%"));

        // 4. Explicit policy file failure MUST fail closed on Testnet/Live!
        let bad_pol = LiveExecConfig {
            mode: ExecMode::Testnet,
            allowlist: ["wallet_shadow".into()].into_iter().collect(),
            api_key: "k".into(),
            api_secret: "s".into(),
            explicit_policy_failed: true,
            ..Default::default()
        };
        assert!(bad_pol.arm_block_reason().is_some_and(|r| r.contains("TRADOOR_POLICY_FILE")));
    }
}
