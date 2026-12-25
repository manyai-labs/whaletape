//! Phase 4 — Dedicated `POST_ONLY`/`GTX` + Private Stream Live Maker Execution Adapter.
//!
//! Strictly disabled by default (`TRADOOR_MM_EXEC=off`). Separate from directional `live_exec.rs`
//! (`MARKET + STOP_MARKET`), this adapter manages passive two-sided maker quotes with:
//! - Strict `POST_ONLY` enforcement: Binance USD-M Futures `timeInForce=GTX` (VIP-0 + BNB `1.80 bp`),
//!   or **Lighter Advanced** (`+0.40 bp` maker, `0 ms` cancel latency) via the native Go signer sidecar
//!   (`signers/lighter`, built without `js` tag).
//! - Deterministic `newClientOrderId` / Lighter `client_order_index` order state machine
//!   (`PendingNew -> Open -> PendingCancel -> Filled / Canceled / RejectedPostOnly`), live User Data
//!   Stream / Lighter private WebSocket listeners, startup stale-order cleanup, and 30s REST reconciliation.
//! - Multi-layer hard safety shell:
//!   - `TRADOOR_MM_EXEC=off|dry_run|testnet|live`
//!   - `live` refuses to arm without `TRADOOR_MM_EXEC_CONFIRM=I_ACCEPT_REAL_MM_LOSSES` and credentials.
//!   - Hard per-order notional cap, multi-symbol per-coin `last_mid` gross position cap, live
//!     realized + unrealized `max_daily_loss_usd` auto-kill, per-side REST rate-limit cooldown
//!     (always exempting Hawkes emergency pulls and cancels), and atomic kill switch
//!     (`POST /api/market-maker/exec/kill` + Telegram `/mm_kill`) sending cancel-all on Binance or Lighter.

pub mod binance;
pub mod lighter;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tradoor_store::now_ms;

use crate::api::{ApiResult, AppState};
use crate::decisions::{require_desk_read_auth, require_strict_admin_auth};
use crate::dns::Doh;

#[cfg(test)]
pub use binance::{build_binance_gtx_query, parse_binance_mm_open_orders, parse_binance_position_risk};
pub use lighter::{LighterMarketSpec, LIGHTER_MM_CLOID_BASE};
#[cfg(test)]
pub use lighter::{
    advance_nonce_after_send, build_lighter_cancel_all_sign_req, build_lighter_post_only_sign_req,
    client_order_index_from_id, is_lighter_mm_cloid, parse_lighter_mm_active_orders,
    LIGHTER_CANCEL_ALL_MARKETS,
};

pub const MM_LIVE_CONFIRM_PHRASE: &str = "I_ACCEPT_REAL_MM_LOSSES";
pub const BINANCE_FAPI_MAINNET: &str = "https://fapi.binance.com";
pub const BINANCE_FAPI_TESTNET: &str = "https://testnet.binancefuture.com";
pub const BINANCE_FWS_MAINNET: &str = "wss://fstream.binance.com/ws";
pub const BINANCE_FWS_TESTNET: &str = "wss://stream.binancefuture.com/ws";
pub const LIGHTER_MAINNET_API: &str = "https://mainnet.zklighter.elliot.ai";
pub const LIGHTER_TESTNET_API: &str = "https://testnet.zklighter.elliot.ai";
pub const LIGHTER_MAINNET_WS: &str = "wss://mainnet.zklighter.elliot.ai/stream";
pub const LIGHTER_TESTNET_WS: &str = "wss://testnet.zklighter.elliot.ai/stream";
pub const MM_CLIENT_ID_PREFIX: &str = "tdmm_";

const DEFAULT_MAX_ORDER_USD: f64 = 100.0;
const DEFAULT_MAX_GROSS_USD: f64 = 500.0;
const DEFAULT_MAX_DAILY_LOSS_USD: f64 = 50.0;
const DEFAULT_MIN_REQUOTE_MS: i64 = 350;
const DEFAULT_RECONCILE_SECS: u64 = 30;
pub(crate) const RECONCILE_STALE_GRACE_MS: i64 = 5_000;
const MAX_RECENT_EVENTS: usize = 40;
const MAX_SEEN_TRADE_IDS: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MmExecMode {
    Off,
    DryRun,
    Testnet,
    Live,
}

impl MmExecMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "dry_run" | "dry-run" | "dry" | "shadow" => Self::DryRun,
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MmExecVenue {
    Binance,
    Lighter,
}

impl MmExecVenue {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "lighter" | "lighter-perp" | "lighter_advanced" => Self::Lighter,
            _ => Self::Binance,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Lighter => "lighter",
        }
    }
}

#[derive(Debug, Clone)]
pub struct MmExecConfig {
    pub mode: MmExecMode,
    pub venue: MmExecVenue,
    pub strategy: String,
    pub symbols: HashSet<String>,
    pub confirm: String,
    pub max_order_usd: f64,
    pub max_gross_usd: f64,
    pub max_daily_loss_usd: f64,
    /// Minimum per-(symbol, side) non-urgent replace cadence (ms) to protect exchange REST rate limits.
    pub min_requote_ms: i64,
    /// Periodic REST reconciliation interval (seconds) for orphan orders & position/uPnL drift.
    pub reconcile_secs: u64,
    /// Binance Futures credentials (never logged or returned to browsers).
    pub binance_key: String,
    pub binance_secret: String,
    /// Lighter Advanced native Go signer sidecar URL (`http://127.0.0.1:18499/sign`) & account params.
    pub lighter_signer_url: String,
    pub lighter_api_key_priv: String,
    pub lighter_account_index: i64,
    pub lighter_api_key_index: u8,
    pub lighter_chain_id: u32,
}

impl Default for MmExecConfig {
    fn default() -> Self {
        Self {
            mode: MmExecMode::Off,
            venue: MmExecVenue::Binance,
            strategy: "glft".to_string(),
            symbols: ["BTCUSDT", "ETHUSDT", "SOLUSDT"].into_iter().map(String::from).collect(),
            confirm: String::new(),
            max_order_usd: DEFAULT_MAX_ORDER_USD,
            max_gross_usd: DEFAULT_MAX_GROSS_USD,
            max_daily_loss_usd: DEFAULT_MAX_DAILY_LOSS_USD,
            min_requote_ms: DEFAULT_MIN_REQUOTE_MS,
            reconcile_secs: DEFAULT_RECONCILE_SECS,
            binance_key: String::new(),
            binance_secret: String::new(),
            lighter_signer_url: "http://127.0.0.1:18499/sign".to_string(),
            lighter_api_key_priv: String::new(),
            lighter_account_index: 0,
            lighter_api_key_index: 0,
            lighter_chain_id: 304,
        }
    }
}

impl MmExecConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(v) = std::env::var("TRADOOR_MM_EXEC") {
            cfg.mode = MmExecMode::parse(&v);
        }
        if let Ok(v) = std::env::var("TRADOOR_MM_EXEC_VENUE") {
            cfg.venue = MmExecVenue::parse(&v);
        }
        if let Ok(v) = std::env::var("TRADOOR_MM_EXEC_STRATEGY") {
            let s = v.trim().to_ascii_lowercase();
            if !s.is_empty() {
                cfg.strategy = s;
            }
        }
        if let Ok(v) = std::env::var("TRADOOR_MM_EXEC_SYMBOLS") {
            let set: HashSet<String> = v
                .split(',')
                .map(|s| s.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty())
                .collect();
            if !set.is_empty() {
                cfg.symbols = set;
            }
        }
        cfg.confirm = std::env::var("TRADOOR_MM_EXEC_CONFIRM").unwrap_or_default();
        let env_f64 = |k: &str, def: f64| -> f64 {
            std::env::var(k)
                .ok()
                .and_then(|s| s.trim().parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(def)
        };
        cfg.max_order_usd = env_f64("TRADOOR_MM_EXEC_MAX_ORDER_USD", DEFAULT_MAX_ORDER_USD);
        cfg.max_gross_usd =
            env_f64("TRADOOR_MM_EXEC_MAX_GROSS_USD", DEFAULT_MAX_GROSS_USD).max(cfg.max_order_usd);
        cfg.max_daily_loss_usd =
            env_f64("TRADOOR_MM_EXEC_MAX_DAILY_LOSS_USD", DEFAULT_MAX_DAILY_LOSS_USD);
        if let Ok(v) = std::env::var("TRADOOR_MM_EXEC_MIN_REQUOTE_MS")
            && let Ok(ms) = v.trim().parse::<i64>()
        {
            cfg.min_requote_ms = ms.max(0);
        }
        if let Ok(v) = std::env::var("TRADOOR_MM_EXEC_RECONCILE_SECS")
            && let Ok(secs) = v.trim().parse::<u64>()
        {
            cfg.reconcile_secs = secs.max(5);
        }
        cfg.binance_key = std::env::var("TRADOOR_MM_BINANCE_KEY")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| std::env::var("TRADOOR_LIVE_BINANCE_KEY").ok())
            .unwrap_or_default()
            .trim()
            .to_string();
        cfg.binance_secret = std::env::var("TRADOOR_MM_BINANCE_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| std::env::var("TRADOOR_LIVE_BINANCE_SECRET").ok())
            .unwrap_or_default()
            .trim()
            .to_string();
        if let Ok(v) = std::env::var("TRADOOR_LIGHTER_SIGNER_URL")
            && !v.trim().is_empty()
        {
            cfg.lighter_signer_url = v.trim().to_string();
        }
        cfg.lighter_api_key_priv = std::env::var("TRADOOR_LIGHTER_API_KEY_PRIV")
            .unwrap_or_default()
            .trim()
            .to_string();
        cfg.lighter_account_index = std::env::var("TRADOOR_LIGHTER_ACCOUNT_INDEX")
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok())
            .unwrap_or(0);
        cfg.lighter_api_key_index = std::env::var("TRADOOR_LIGHTER_API_KEY_INDEX")
            .ok()
            .and_then(|s| s.trim().parse::<u8>().ok())
            .unwrap_or(0);
        let default_chain = if cfg.mode == MmExecMode::Testnet { 300 } else { 304 };
        cfg.lighter_chain_id = std::env::var("TRADOOR_LIGHTER_CHAIN_ID")
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(default_chain);
        cfg
    }

    /// Returns `None` iff every hard safety gate for the configured mode & venue is satisfied.
    pub fn arm_block_reason(&self) -> Option<&'static str> {
        match self.mode {
            MmExecMode::Off => Some("TRADOOR_MM_EXEC is off"),
            MmExecMode::DryRun => None,
            MmExecMode::Testnet => self.credential_block_reason(),
            MmExecMode::Live => {
                if self.confirm.trim() != MM_LIVE_CONFIRM_PHRASE {
                    Some("TRADOOR_MM_EXEC_CONFIRM must equal I_ACCEPT_REAL_MM_LOSSES")
                } else {
                    self.credential_block_reason()
                }
            }
        }
    }

    fn credential_block_reason(&self) -> Option<&'static str> {
        match self.venue {
            MmExecVenue::Binance => {
                if self.binance_key.is_empty() || self.binance_secret.is_empty() {
                    Some("missing TRADOOR_MM_BINANCE_KEY or TRADOOR_MM_BINANCE_SECRET")
                } else {
                    None
                }
            }
            MmExecVenue::Lighter => {
                if self.lighter_api_key_priv.is_empty() || self.lighter_account_index <= 0 {
                    Some("missing TRADOOR_LIGHTER_API_KEY_PRIV or TRADOOR_LIGHTER_ACCOUNT_INDEX")
                } else {
                    None
                }
            }
        }
    }

    pub fn binance_rest_base(&self) -> Option<&'static str> {
        binance::rest_base_for_mode(self.mode)
    }

    pub fn binance_ws_base(&self) -> Option<&'static str> {
        binance::ws_base_for_mode(self.mode)
    }

    pub fn lighter_rest_base(&self) -> Option<&'static str> {
        lighter::rest_base_for_mode(self.mode)
    }

    pub fn lighter_ws_url(&self) -> Option<&'static str> {
        lighter::ws_url_for_mode(self.mode)
    }
}

/// Desired passive maker quote on one side of one symbol.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TargetQuote {
    pub price: f64,
    pub qty: f64,
}

/// Snapshot emitted by `MarketMaker` whenever a target strategy updates its resting quotes.
#[derive(Clone, Debug)]
pub struct QuoteIntent {
    pub strategy: &'static str,
    pub symbol: &'static str,
    pub bid: Option<TargetQuote>,
    pub ask: Option<TargetQuote>,
    pub mid: f64,
    pub reduce_only: bool,
    /// `true` on Hawkes emergency adverse-selection pulls so per-side REST rate limits are bypassed.
    pub urgent: bool,
    pub at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[allow(dead_code)]
pub enum OrderStatus {
    PendingNew,
    Open,
    PendingCancel,
    Filled,
    Canceled,
    RejectedPostOnly,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackedOrder {
    pub client_order_id: String,
    pub symbol: String,
    pub buy: bool,
    pub price: f64,
    pub qty: f64,
    pub filled_qty: f64,
    pub status: OrderStatus,
    pub updated_at: i64,
}

/// Wire action generated by the deterministic quote-diff engine.
#[derive(Clone, Debug, PartialEq)]
pub enum MakerWireAction {
    Cancel { symbol: String, client_order_id: String },
    PlacePostOnly {
        symbol: String,
        client_order_id: String,
        buy: bool,
        price: f64,
        qty: f64,
        reduce_only: bool,
    },
}

/// Binance Futures / Lighter fallback precision (`tick`, `price_dec`, `qty_step`, `qty_dec`, `lighter_market_id`).
pub fn symbol_spec(symbol: &str) -> (f64, usize, f64, usize, i64) {
    match symbol {
        "BTCUSDT" => (0.1, 1, 0.001, 3, 1),
        "ETHUSDT" => (0.01, 2, 0.001, 3, 0),
        "SOLUSDT" => (0.01, 2, 0.01, 2, 2),
        _ => (0.01, 2, 0.001, 3, 0),
    }
}

/// Rounds price conservatively away from crossing the book (`floor` for bids, `ceil` for asks)
/// and truncates quantity to exchange lot step.
pub fn round_order(symbol: &str, buy: bool, price: f64, qty: f64, max_order_usd: f64) -> Option<(f64, f64)> {
    if !(price.is_finite() && price > 0.0 && qty.is_finite() && qty > 0.0) {
        return None;
    }
    let (tick, _, step, _, _) = symbol_spec(symbol);
    let px = if buy { (price / tick).floor() * tick } else { (price / tick).ceil() * tick };
    let capped_qty = qty.min(max_order_usd / px);
    let q = (capped_qty / step).floor() * step;
    if q < step * 0.5 || px <= 0.0 {
        return None;
    }
    Some((px, q))
}

pub(crate) fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 16);
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExecEventLog {
    at: i64,
    symbol: String,
    action: String,
    detail: String,
}

#[derive(Default)]
pub(crate) struct DailyPnlState {
    pub day_utc: i64,
    pub realized_usd: f64,
    pub unrealized_by_sym: HashMap<String, f64>,
    seen_trade_ids: HashSet<i64>,
    seen_trade_order: VecDeque<i64>,
}

impl DailyPnlState {
    fn utc_day(now: i64) -> i64 {
        now.div_euclid(86_400_000)
    }

    pub fn rollover_if_needed(&mut self, now: i64) {
        let day = Self::utc_day(now);
        if self.day_utc == 0 {
            self.day_utc = day;
        } else if day != self.day_utc {
            self.day_utc = day;
            self.realized_usd = 0.0;
        }
    }

    pub fn add_realized(&mut self, delta_usd: f64, now: i64) {
        if !delta_usd.is_finite() {
            return;
        }
        self.rollover_if_needed(now);
        self.realized_usd += delta_usd;
    }

    pub fn add_realized_once(&mut self, trade_id: i64, delta_usd: f64, now: i64) -> bool {
        if !self.seen_trade_ids.insert(trade_id) {
            return false;
        }
        self.seen_trade_order.push_back(trade_id);
        while self.seen_trade_order.len() > MAX_SEEN_TRADE_IDS {
            if let Some(old) = self.seen_trade_order.pop_front() {
                self.seen_trade_ids.remove(&old);
            }
        }
        self.add_realized(delta_usd, now);
        true
    }

    pub fn set_unrealized(&mut self, symbol: &str, upnl_usd: f64, now: i64) {
        if !upnl_usd.is_finite() {
            return;
        }
        self.rollover_if_needed(now);
        self.unrealized_by_sym.insert(symbol.to_string(), upnl_usd);
    }

    pub fn unrealized_usd(&self) -> f64 {
        let sum: f64 = self.unrealized_by_sym.values().copied().filter(|x| x.is_finite()).sum();
        sum + 0.0
    }

    pub fn total_usd(&self) -> f64 {
        self.realized_usd + self.unrealized_usd()
    }
}

#[derive(Default)]
pub(crate) struct BookState {
    /// Active resting orders keyed by `(symbol, is_buy)`.
    pub resting: HashMap<(String, bool), TrackedOrder>,
    /// Live reconciled exchange positions (`symbol -> signed_qty`).
    pub exchange_pos: HashMap<String, f64>,
    /// Latest per-symbol mid/mark price so multi-symbol `gross_usd` never misprices one coin by another's mid.
    pub last_mid: HashMap<String, f64>,
    /// Last non-emergency wire action timestamp per `(symbol, is_buy)` for REST rate-limit protection.
    pub last_action_at: HashMap<(String, bool), i64>,
    /// Live exchange realized + unrealized UTC daily PnL tracker enforcing `max_daily_loss_usd`.
    pub daily_pnl: DailyPnlState,
    /// Dynamic Lighter market specs loaded from `/api/v1/orderBookDetails?filter=perp`.
    pub lighter_specs: HashMap<String, LighterMarketSpec>,
    pub recent: VecDeque<ExecEventLog>,
    pub placed_count: u64,
    pub canceled_count: u64,
    pub rejected_post_only: u64,
    pub fills_count: u64,
    pub orphans_canceled: u64,
    pub throttled_count: u64,
    pub reconcile_runs: u64,
    pub last_reconcile_at: i64,
    pub uds_connected: bool,
    pub kill_reason: Option<String>,
}

impl BookState {
    pub(crate) fn gross_exposure_usd(&self) -> f64 {
        let sum: f64 = self
            .exchange_pos
            .iter()
            .map(|(sym, qty)| {
                let px = self.last_mid.get(sym).copied().filter(|p| p.is_finite() && *p > 0.0).unwrap_or(0.0);
                qty.abs() * px
            })
            .sum();
        sum + 0.0
    }

    pub(crate) fn push_event(&mut self, sym: &str, action: &str, detail: &str) {
        self.recent.push_front(ExecEventLog {
            at: now_ms(),
            symbol: sym.to_string(),
            action: action.to_string(),
            detail: detail.to_string(),
        });
        while self.recent.len() > MAX_RECENT_EVENTS {
            self.recent.pop_back();
        }
    }
}

/// Thread-safe Phase 4 live maker execution controller (strictly `off` by default).
pub struct MakerExecutor {
    pub(crate) cfg: MmExecConfig,
    pub(crate) killed: AtomicBool,
    seq: AtomicU64,
    cloid_boot_offset: i64,
    pub(crate) state: Mutex<BookState>,
    pub(crate) lighter_nonce: tokio::sync::Mutex<Option<i64>>,
    pub(crate) lighter_auth: tokio::sync::Mutex<Option<(String, i64)>>,
    tx: Option<mpsc::Sender<QuoteIntent>>,
    pub(crate) http: reqwest::Client,
}

impl MakerExecutor {
    pub fn from_env(doh: Arc<Doh>) -> Arc<Self> {
        Self::new(MmExecConfig::from_env(), doh)
    }

    pub fn new(cfg: MmExecConfig, doh: Arc<Doh>) -> Arc<Self> {
        let http = reqwest::Client::builder()
            .dns_resolver(doh.resolver())
            .timeout(Duration::from_secs(8))
            .build()
            .unwrap_or_default();
        let armed = cfg.arm_block_reason().is_none();
        let (tx, rx_opt) = if armed {
            let (tx, rx) = mpsc::channel::<QuoteIntent>(512);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        // Partition the 1e12 Lighter MM client_order_index space by boot second so restarts never collide.
        let boot_sec = (now_ms().div_euclid(1_000).rem_euclid(1_000_000)) * 1_000_000;
        let exec = Arc::new(Self {
            cfg,
            killed: AtomicBool::new(false),
            seq: AtomicU64::new(1),
            cloid_boot_offset: LIGHTER_MM_CLOID_BASE + boot_sec,
            state: Mutex::new(BookState::default()),
            lighter_nonce: tokio::sync::Mutex::new(None),
            lighter_auth: tokio::sync::Mutex::new(None),
            tx,
            http,
        });
        if let Some(rx) = rx_opt {
            tracing::info!(
                mode = exec.cfg.mode.as_str(),
                venue = exec.cfg.venue.as_str(),
                strategy = %exec.cfg.strategy,
                max_order_usd = exec.cfg.max_order_usd,
                max_gross_usd = exec.cfg.max_gross_usd,
                max_daily_loss_usd = exec.cfg.max_daily_loss_usd,
                min_requote_ms = exec.cfg.min_requote_ms,
                reconcile_secs = exec.cfg.reconcile_secs,
                "phase 4 live maker executor armed"
            );
            let runner = exec.clone();
            tokio::spawn(async move {
                runner.run_loop(rx, doh).await;
            });
        }
        exec
    }

    pub fn is_armed(&self) -> bool {
        self.tx.is_some() && !self.killed.load(Ordering::Relaxed)
    }

    /// Non-blocking submission hook called from `MarketMaker` on quote changes or Hawkes emergency pulls.
    pub fn submit_intent(&self, intent: QuoteIntent) {
        if !self.is_armed() {
            return;
        }
        if intent.strategy != self.cfg.strategy || !self.cfg.symbols.contains(intent.symbol) {
            return;
        }
        if let Some(ref tx) = self.tx {
            let _ = tx.try_send(intent);
        }
    }

    /// Checks live realized + unrealized UTC daily PnL against `-max_daily_loss_usd`.
    /// Synchronously engages `self.killed` the instant the cap is breached so zero further orders can slip out.
    pub fn check_and_trip_daily_loss(&self, now: i64) -> Option<String> {
        if self.killed.load(Ordering::Relaxed) {
            return None;
        }
        let breached = {
            let Ok(mut st) = self.state.lock() else {
                return None;
            };
            st.daily_pnl.rollover_if_needed(now);
            let total = st.daily_pnl.total_usd();
            if total <= -self.cfg.max_daily_loss_usd {
                Some(format!(
                    "daily_loss_cap_breached: {:.2} <= -{:.2} (realized={:.2}, unrealized={:.2})",
                    total,
                    self.cfg.max_daily_loss_usd,
                    st.daily_pnl.realized_usd,
                    st.daily_pnl.unrealized_usd(),
                ))
            } else {
                None
            }
        }?;
        if !self.killed.swap(true, Ordering::SeqCst) {
            if let Ok(mut st) = self.state.lock() {
                st.kill_reason = Some(breached.clone());
                st.resting.clear();
                st.push_event("ALL", "daily_loss_auto_kill", &breached);
            }
            tracing::error!(reason = %breached, venue = self.cfg.venue.as_str(), "PHASE 4 AUTO-KILL: DAILY LOSS CAP BREACHED");
            Some(breached)
        } else {
            None
        }
    }

    /// Reconciles local `resting` orders against exchange open orders owned by Tradoor MM.
    /// Returns orphan `(symbol, client_order_id)` pairs that must be canceled on the exchange,
    /// and prunes local orders older than `stale_grace_ms` that are no longer open on the exchange.
    pub(crate) fn reconcile_open_orders_state(
        &self,
        exchange_open: &[(String, String, bool)],
        now: i64,
        stale_grace_ms: i64,
    ) -> Vec<(String, String)> {
        let Ok(mut st) = self.state.lock() else {
            return Vec::new();
        };
        let mut live_cids: HashSet<&str> = HashSet::new();
        let mut orphans = Vec::new();
        for (sym, cid, buy) in exchange_open {
            live_cids.insert(cid.as_str());
            let matches = st
                .resting
                .get(&(sym.clone(), *buy))
                .is_some_and(|r| r.client_order_id == *cid);
            if !matches {
                orphans.push((sym.clone(), cid.clone()));
            }
        }
        let stale_keys: Vec<(String, bool)> = st
            .resting
            .iter()
            .filter(|(_, r)| {
                !live_cids.contains(r.client_order_id.as_str())
                    && now.saturating_sub(r.updated_at) > stale_grace_ms
            })
            .map(|(k, _)| k.clone())
            .collect();
        for key in stale_keys {
            if let Some(removed) = st.resting.remove(&key) {
                st.push_event(&removed.symbol, "reconcile_prune_stale", &removed.client_order_id);
            }
        }
        orphans
    }

    /// Computes minimal deterministic cancel/place actions for one `QuoteIntent` against current resting state.
    pub fn diff_intent(&self, intent: &QuoteIntent) -> Vec<MakerWireAction> {
        if self.killed.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let Ok(mut st) = self.state.lock() else {
            return Vec::new();
        };
        if intent.mid.is_finite() && intent.mid > 0.0 {
            st.last_mid.insert(intent.symbol.to_string(), intent.mid);
        }
        // Per-symbol mark/mid gross exposure cap across ALL tracked exchange positions.
        let gross_usd = st.gross_exposure_usd();
        let at_gross_cap = gross_usd >= self.cfg.max_gross_usd;
        let sym_pos = st.exchange_pos.get(intent.symbol).copied().unwrap_or(0.0);

        let mut actions = Vec::new();
        for (buy, want_opt) in [(true, intent.bid), (false, intent.ask)] {
            let key = (intent.symbol.to_string(), buy);
            let rounded = want_opt.and_then(|w| {
                // If at hard gross cap, allow ONLY position-reducing orders.
                let reducing = (buy && sym_pos < 0.0) || (!buy && sym_pos > 0.0);
                if at_gross_cap && !reducing {
                    return None;
                }
                round_order(intent.symbol, buy, w.price, w.qty, self.cfg.max_order_usd)
            });

            let need_replace = match (st.resting.get(&key), rounded) {
                (Some(cur), Some((px, qty))) => {
                    let px_bps = (cur.price - px).abs() / px * 1e4;
                    let qty_diff = (cur.qty - qty).abs() > cur.qty.max(1e-9) * 0.15;
                    px_bps >= 0.5 || qty_diff
                }
                (Some(_), None) => true,
                (None, Some(_)) => true,
                (None, None) => false,
            };
            if !need_replace {
                continue;
            }

            // Per-side REST rate-limit cooldown: ALWAYS exempt Hawkes urgent pulls and pure cancels (`rounded.is_none()`).
            let bypass_cooldown = intent.urgent || rounded.is_none() || self.cfg.min_requote_ms <= 0;
            if !bypass_cooldown
                && let Some(&prev_at) = st.last_action_at.get(&key)
                && intent.at.saturating_sub(prev_at) < self.cfg.min_requote_ms
            {
                st.throttled_count += 1;
                continue;
            }

            if let Some(mut cur) = st.resting.remove(&key) {
                cur.status = OrderStatus::PendingCancel;
                actions.push(MakerWireAction::Cancel {
                    symbol: cur.symbol,
                    client_order_id: cur.client_order_id,
                });
            }
            if let Some((px, qty)) = rounded {
                let seq = self.seq.fetch_add(1, Ordering::Relaxed);
                let side_tag = if buy { "b" } else { "a" };
                let cloid_num = self.cloid_boot_offset + (seq as i64 % 999_999);
                let cid = format!(
                    "{MM_CLIENT_ID_PREFIX}{}_{side_tag}_{cloid_num}",
                    intent.symbol.to_ascii_lowercase()
                );
                st.resting.insert(
                    key.clone(),
                    TrackedOrder {
                        client_order_id: cid.clone(),
                        symbol: intent.symbol.to_string(),
                        buy,
                        price: px,
                        qty,
                        filled_qty: 0.0,
                        status: OrderStatus::PendingNew,
                        updated_at: intent.at,
                    },
                );
                actions.push(MakerWireAction::PlacePostOnly {
                    symbol: intent.symbol.to_string(),
                    client_order_id: cid,
                    buy,
                    price: px,
                    qty,
                    reduce_only: intent.reduce_only,
                });
            }
            st.last_action_at.insert(key, intent.at);
        }
        actions
    }

    /// Dispatches exchange cancel-all for the configured venue (called by manual `kill()` and auto-kill).
    pub(crate) async fn cancel_all_on_exchange(&self, reason: &str) -> (usize, bool) {
        tracing::error!(reason, venue = self.cfg.venue.as_str(), "PHASE 4 MAKER KILL SWITCH DISPATCHING CANCEL-ALL");
        match self.cfg.venue {
            MmExecVenue::Binance => (self.cancel_all_binance().await, false),
            MmExecVenue::Lighter => (0, self.cancel_all_lighter().await),
        }
    }

    /// Emergency kill switch: halts all further quoting and cancels all open exchange orders on Binance or Lighter.
    pub async fn kill(&self, reason: &str) -> Value {
        self.killed.store(true, Ordering::SeqCst);
        if let Ok(mut st) = self.state.lock() {
            st.kill_reason = Some(reason.to_string());
            st.resting.clear();
            st.push_event("ALL", "kill_switch", reason);
        }
        let (canceled_symbols, lighter_cancel_all_sent) = self.cancel_all_on_exchange(reason).await;
        json!({
            "killed": true,
            "mode": self.cfg.mode.as_str(),
            "venue": self.cfg.venue.as_str(),
            "reason": reason,
            "canceledSymbols": canceled_symbols,
            "lighterCancelAllSent": lighter_cancel_all_sent,
            "at": now_ms(),
        })
    }

    async fn run_loop(self: Arc<Self>, mut rx: mpsc::Receiver<QuoteIntent>, doh: Arc<Doh>) {
        if matches!(self.cfg.mode, MmExecMode::Testnet | MmExecMode::Live) {
            match self.cfg.venue {
                MmExecVenue::Binance => {
                    self.startup_cleanup_binance().await;
                    if let (Some(rest), Some(ws_base)) =
                        (self.cfg.binance_rest_base(), self.cfg.binance_ws_base())
                    {
                        let uds_exec = self.clone();
                        tokio::spawn(async move {
                            uds_exec.run_binance_uds(rest, ws_base, doh).await;
                        });
                    }
                    let rec_exec = self.clone();
                    tokio::spawn(async move {
                        rec_exec.run_binance_reconcile_loop().await;
                    });
                }
                MmExecVenue::Lighter => {
                    self.startup_cleanup_lighter().await;
                    if let Some(ws_url) = self.cfg.lighter_ws_url() {
                        let ws_exec = self.clone();
                        tokio::spawn(async move {
                            ws_exec.run_lighter_ws(ws_url, doh).await;
                        });
                    }
                    let rec_exec = self.clone();
                    tokio::spawn(async move {
                        rec_exec.run_lighter_reconcile_loop().await;
                    });
                }
            }
        }
        while let Some(intent) = rx.recv().await {
            if self.killed.load(Ordering::Relaxed) {
                continue;
            }
            if let Some(reason) = self.check_and_trip_daily_loss(intent.at) {
                self.cancel_all_on_exchange(&reason).await;
                continue;
            }
            let actions = self.diff_intent(&intent);
            for act in actions {
                self.dispatch_action(act).await;
            }
        }
    }

    async fn dispatch_action(&self, action: MakerWireAction) {
        if self.cfg.mode == MmExecMode::DryRun {
            if let Ok(mut st) = self.state.lock() {
                match action {
                    MakerWireAction::Cancel { symbol, client_order_id } => {
                        st.canceled_count += 1;
                        st.push_event(&symbol, "dry_cancel", &client_order_id);
                    }
                    MakerWireAction::PlacePostOnly { symbol, client_order_id, buy, price, qty, .. } => {
                        st.placed_count += 1;
                        if let Some(o) = st.resting.get_mut(&(symbol.clone(), buy))
                            && o.client_order_id == client_order_id
                        {
                            o.status = OrderStatus::Open;
                        }
                        st.push_event(
                            &symbol,
                            "dry_place_post_only",
                            &format!(
                                "{} {} @ {:.2} qty={:.4}",
                                if buy { "BUY" } else { "SELL" },
                                client_order_id,
                                price,
                                qty
                            ),
                        );
                    }
                }
            }
            return;
        }

        match self.cfg.venue {
            MmExecVenue::Binance => self.dispatch_binance(action).await,
            MmExecVenue::Lighter => self.dispatch_lighter(action).await,
        }
    }

    pub fn status_json(&self) -> Value {
        #[derive(Default)]
        struct ExecStatusSnapshot {
            resting: Vec<TrackedOrder>,
            pos: HashMap<String, f64>,
            gross_usd: f64,
            day_utc: i64,
            realized_usd: f64,
            unrealized_usd: f64,
            total_daily_usd: f64,
            recent: Vec<ExecEventLog>,
            placed: u64,
            canceled: u64,
            rej: u64,
            fills: u64,
            orphans: u64,
            throttled: u64,
            reconcile_runs: u64,
            last_reconcile_at: i64,
            uds: bool,
            kill_reason: Option<String>,
        }
        let killed = self.killed.load(Ordering::Relaxed);
        let block_reason = if killed {
            Some("kill_switch_engaged")
        } else {
            self.cfg.arm_block_reason()
        };
        let s = self
            .state
            .lock()
            .map(|st| ExecStatusSnapshot {
                resting: st.resting.values().cloned().collect(),
                pos: st.exchange_pos.clone(),
                gross_usd: st.gross_exposure_usd(),
                day_utc: st.daily_pnl.day_utc,
                realized_usd: st.daily_pnl.realized_usd,
                unrealized_usd: st.daily_pnl.unrealized_usd(),
                total_daily_usd: st.daily_pnl.total_usd(),
                recent: st.recent.iter().cloned().collect(),
                placed: st.placed_count,
                canceled: st.canceled_count,
                rej: st.rejected_post_only,
                fills: st.fills_count,
                orphans: st.orphans_canceled,
                throttled: st.throttled_count,
                reconcile_runs: st.reconcile_runs,
                last_reconcile_at: st.last_reconcile_at,
                uds: st.uds_connected,
                kill_reason: st.kill_reason.clone(),
            })
            .unwrap_or_default();

        json!({
            "mode": self.cfg.mode.as_str(),
            "venue": self.cfg.venue.as_str(),
            "strategy": self.cfg.strategy,
            "armed": self.is_armed(),
            "killed": killed,
            "killReason": s.kill_reason,
            "blockReason": block_reason,
            "postOnlyEnforced": true,
            "udsConnected": s.uds,
            "grossExposureUsd": s.gross_usd,
            "lastReconcileAt": s.last_reconcile_at,
            "dailyPnl": {
                "dayUtc": s.day_utc,
                "realizedUsd": s.realized_usd,
                "unrealizedUsd": s.unrealized_usd,
                "totalUsd": s.total_daily_usd,
                "limitUsd": self.cfg.max_daily_loss_usd,
            },
            "limits": {
                "maxOrderUsd": self.cfg.max_order_usd,
                "maxGrossUsd": self.cfg.max_gross_usd,
                "maxDailyLossUsd": self.cfg.max_daily_loss_usd,
                "minRequoteMs": self.cfg.min_requote_ms,
                "reconcileSecs": self.cfg.reconcile_secs,
            },
            "stats": {
                "placed": s.placed,
                "canceled": s.canceled,
                "rejectedPostOnly": s.rej,
                "fills": s.fills,
                "orphansCanceled": s.orphans,
                "throttled": s.throttled,
                "reconcileRuns": s.reconcile_runs,
            },
            "restingOrders": s.resting,
            "exchangePositions": s.pos,
            "recentEvents": s.recent,
        })
    }
}

/// `GET /api/market-maker/exec` — inspect Phase 4 maker execution adapter status (never returns secrets).
pub async fn get_mm_exec_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_desk_read_auth(&state, &headers, "read maker execution status").await?;
    Ok(Json(state.mm_exec.status_json()))
}

#[derive(Deserialize)]
pub struct KillBody {
    pub reason: Option<String>,
}

/// `POST /api/market-maker/exec/kill` — strict admin emergency kill switch & exchange cancel-all.
pub async fn post_mm_exec_kill(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<KillBody>>,
) -> ApiResult<Json<Value>> {
    require_strict_admin_auth(&state, &headers, "trigger maker execution kill switch")?;
    let reason = body
        .and_then(|Json(b)| b.reason)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "manual admin kill".to_string());
    Ok(Json(state.mm_exec.kill(&reason).await))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phase4_safety_gates_block_live_without_confirm_and_creds() {
        let off = MmExecConfig::default();
        assert!(off.arm_block_reason().is_some());

        let dry = MmExecConfig { mode: MmExecMode::DryRun, ..Default::default() };
        assert_eq!(dry.arm_block_reason(), None);

        let live_no_confirm = MmExecConfig {
            mode: MmExecMode::Live,
            binance_key: "k".into(),
            binance_secret: "s".into(),
            ..Default::default()
        };
        assert_eq!(
            live_no_confirm.arm_block_reason(),
            Some("TRADOOR_MM_EXEC_CONFIRM must equal I_ACCEPT_REAL_MM_LOSSES")
        );

        let live_ok = MmExecConfig {
            mode: MmExecMode::Live,
            confirm: MM_LIVE_CONFIRM_PHRASE.into(),
            binance_key: "k".into(),
            binance_secret: "s".into(),
            ..Default::default()
        };
        assert_eq!(live_ok.arm_block_reason(), None);

        let lighter_no_key = MmExecConfig {
            mode: MmExecMode::Live,
            venue: MmExecVenue::Lighter,
            confirm: MM_LIVE_CONFIRM_PHRASE.into(),
            ..Default::default()
        };
        assert!(lighter_no_key.arm_block_reason().is_some());

        let lighter_testnet = MmExecConfig {
            mode: MmExecMode::Testnet,
            venue: MmExecVenue::Lighter,
            lighter_api_key_priv: "0x1234".into(),
            lighter_account_index: 7,
            ..Default::default()
        };
        assert_eq!(lighter_testnet.arm_block_reason(), None);
        assert_eq!(lighter_testnet.lighter_rest_base(), Some(LIGHTER_TESTNET_API));
        assert_eq!(lighter_testnet.lighter_ws_url(), Some(LIGHTER_TESTNET_WS));
    }

    #[test]
    fn binance_gtx_and_lighter_wire_payloads_enforce_post_only_and_cancel_all() {
        let qs = build_binance_gtx_query(
            "BTCUSDT",
            "tdmm_btcusdt_b_1",
            true,
            100_000.1,
            0.002,
            false,
            1_700_000_000_000,
            "secret",
        );
        assert!(qs.contains("type=LIMIT"));
        assert!(qs.contains("timeInForce=GTX"), "must enforce POST_ONLY GTX");
        assert!(qs.contains("newClientOrderId=tdmm_btcusdt_b_1"));
        assert!(qs.contains("&signature="));

        let cfg = MmExecConfig {
            venue: MmExecVenue::Lighter,
            lighter_api_key_priv: "0xdeadbeef".into(),
            lighter_account_index: 42,
            lighter_api_key_index: 1,
            lighter_chain_id: 304,
            ..Default::default()
        };
        let req = build_lighter_post_only_sign_req(&cfg, "ETHUSDT", 99, false, 2_500.05, 0.04, true, 777);
        assert_eq!(req["op"], "order");
        assert_eq!(req["order"]["tif"], 2, "Lighter tif=2 enforces POST_ONLY");
        assert_eq!(req["order"]["ask"], 1);
        assert_eq!(req["order"]["reduce"], 1);

        let ca = build_lighter_cancel_all_sign_req(&cfg, 778, LIGHTER_CANCEL_ALL_MARKETS);
        assert_eq!(ca["op"], "cancelAll");
        assert_eq!(ca["nonce"], 778);
        assert_eq!(ca["cancelTif"], 0);
        assert_eq!(ca["cancelTime"], 0);
        assert_eq!(ca["cancelMarket"], LIGHTER_CANCEL_ALL_MARKETS);

        // Nonce state transitions: advance on accept, reset to None on reject.
        assert_eq!(advance_nonce_after_send(Some(10), 10, true), Some(11));
        assert_eq!(advance_nonce_after_send(Some(11), 11, false), None);
        assert_eq!(advance_nonce_after_send(None, 25, true), Some(26));
    }

    #[tokio::test]
    async fn multi_symbol_gross_cap_uses_per_symbol_last_mid() {
        let doh = Doh::new().unwrap();
        let exec = MakerExecutor::new(
            MmExecConfig {
                mode: MmExecMode::DryRun,
                max_order_usd: 150.0,
                max_gross_usd: 400.0,
                min_requote_ms: 0,
                ..Default::default()
            },
            doh,
        );

        // Hold +1.0 SOL ($150) + +0.001 BTC ($100) -> true gross is $250 (< $400 cap).
        // Old single-mid bug multiplied 1.0 SOL by BTC's $100k -> falsely computed $100,100!
        exec.on_binance_uds_frame(
            r#"{"e":"ACCOUNT_UPDATE","E":1000,"a":{"P":[{"s":"SOLUSDT","pa":"1.0","ep":"150.0","up":"0"},{"s":"BTCUSDT","pa":"0.001","ep":"100000.0","up":"0"}]}}"#,
        );
        let btc_intent = QuoteIntent {
            strategy: "glft",
            symbol: "BTCUSDT",
            bid: Some(TargetQuote { price: 99_900.0, qty: 0.001 }),
            ask: Some(TargetQuote { price: 100_100.0, qty: 0.001 }),
            mid: 100_000.0,
            reduce_only: false,
            urgent: false,
            at: 2_000,
        };
        let acts = exec.diff_intent(&btc_intent);
        assert_eq!(acts.len(), 2, "gross=$250 < $400 must allow BOTH bid & ask on BTC");
        assert!((exec.status_json()["grossExposureUsd"].as_f64().unwrap() - 250.0).abs() < 1e-6);

        // Now SOL grows to +2.0 SOL ($300) + 0.001 BTC ($100) = $400 >= $400 cap -> risk-increasing BTC BUY blocked!
        exec.on_binance_uds_frame(
            r#"{"e":"ACCOUNT_UPDATE","E":2500,"a":{"P":[{"s":"SOLUSDT","pa":"2.0","ep":"150.0","up":"0"}]}}"#,
        );
        let btc_intent2 = QuoteIntent {
            bid: Some(TargetQuote { price: 99_800.0, qty: 0.001 }),
            ask: Some(TargetQuote { price: 100_200.0, qty: 0.001 }),
            at: 3_000,
            ..btc_intent
        };
        let acts2 = exec.diff_intent(&btc_intent2);
        assert!(acts2.iter().all(|a| !matches!(a, MakerWireAction::PlacePostOnly { buy: true, .. })));
        assert!(acts2.iter().any(|a| matches!(a, MakerWireAction::PlacePostOnly { buy: false, .. })));
    }

    #[tokio::test]
    async fn daily_loss_cap_auto_kills_on_realized_plus_unrealized_breach_and_rolls_utc_day() {
        let doh = Doh::new().unwrap();
        let exec = MakerExecutor::new(
            MmExecConfig {
                mode: MmExecMode::DryRun,
                max_daily_loss_usd: 50.0,
                min_requote_ms: 0,
                ..Default::default()
            },
            doh,
        );
        let day1 = 1_700_000_000_000_i64;

        // Realized -$30 on trade #101 -> still alive.
        let r1 = exec.on_binance_uds_frame(&format!(
            r#"{{"e":"ORDER_TRADE_UPDATE","E":{day1},"o":{{"s":"BTCUSDT","S":"BUY","x":"TRADE","X":"FILLED","c":"tdmm_btcusdt_b_1","t":101,"rp":"-29.0","n":"1.0","N":"USDT","L":"100000.0"}}}}"#
        ));
        assert!(r1.is_none());
        assert!(exec.is_armed());
        assert!((exec.status_json()["dailyPnl"]["realizedUsd"].as_f64().unwrap() + 30.0).abs() < 1e-6);

        // Unrealized drops to -$22 -> total -$52 <= -$50 -> immediate auto-kill!
        let r2 = exec.on_binance_uds_frame(&format!(
            r#"{{"e":"ACCOUNT_UPDATE","E":{},"a":{{"P":[{{"s":"BTCUSDT","pa":"0.002","ep":"100000.0","up":"-22.0"}}]}}}}"#,
            day1 + 5_000
        ));
        assert!(r2.as_deref().unwrap_or("").contains("daily_loss_cap_breached"));
        assert!(!exec.is_armed());
        assert_eq!(exec.status_json()["killed"], true);

        // Verify UTC midnight rollover resets realized PnL in DailyPnlState.
        let mut dp = DailyPnlState::default();
        dp.add_realized(-40.0, day1);
        assert_eq!(dp.realized_usd, -40.0);
        dp.rollover_if_needed(day1 + 86_400_000);
        assert_eq!(dp.realized_usd, 0.0);
    }

    #[tokio::test]
    async fn rate_limit_cooldown_throttles_churn_but_never_blocks_hawkes_urgent_pulls() {
        let doh = Doh::new().unwrap();
        let exec = MakerExecutor::new(
            MmExecConfig {
                mode: MmExecMode::DryRun,
                max_order_usd: 150.0,
                min_requote_ms: 350,
                ..Default::default()
            },
            doh,
        );
        let base_intent = QuoteIntent {
            strategy: "glft",
            symbol: "BTCUSDT",
            bid: Some(TargetQuote { price: 99_900.0, qty: 0.001 }),
            ask: Some(TargetQuote { price: 100_100.0, qty: 0.001 }),
            mid: 100_000.0,
            reduce_only: false,
            urgent: false,
            at: 10_000,
        };
        assert_eq!(exec.diff_intent(&base_intent).len(), 2);

        // Non-urgent move 50ms later -> throttled!
        let fast_move = QuoteIntent {
            bid: Some(TargetQuote { price: 99_800.0, qty: 0.001 }),
            ask: Some(TargetQuote { price: 100_200.0, qty: 0.001 }),
            at: 10_050,
            ..base_intent
        };
        assert!(exec.diff_intent(&fast_move).is_empty());
        assert_eq!(exec.status_json()["stats"]["throttled"], 2);

        // Hawkes emergency pull 10ms later (`bid: None`, `urgent: true`) -> NEVER throttled!
        let hawkes_pull = QuoteIntent {
            bid: None,
            ask: Some(TargetQuote { price: 100_250.0, qty: 0.001 }),
            urgent: true,
            at: 10_060,
            ..base_intent
        };
        let pull_acts = exec.diff_intent(&hawkes_pull);
        assert!(pull_acts.iter().any(|a| matches!(a, MakerWireAction::Cancel { .. })));
        assert_eq!(pull_acts.len(), 3, "cancel bid + cancel/replace ask immediately on urgent pull");

        // After cooldown elapses (+400ms), normal non-urgent replace works again.
        let later = QuoteIntent {
            bid: Some(TargetQuote { price: 99_850.0, qty: 0.001 }),
            ask: Some(TargetQuote { price: 100_300.0, qty: 0.001 }),
            urgent: false,
            at: 10_500,
            ..base_intent
        };
        assert!(!exec.diff_intent(&later).is_empty());
    }

    #[tokio::test]
    async fn reconciler_cancels_mm_orphans_ignores_manual_orders_and_prunes_stale_ghosts() {
        let doh = Doh::new().unwrap();
        let exec = MakerExecutor::new(
            MmExecConfig { mode: MmExecMode::DryRun, min_requote_ms: 0, ..Default::default() },
            doh,
        );
        let intent = QuoteIntent {
            strategy: "glft",
            symbol: "BTCUSDT",
            bid: Some(TargetQuote { price: 99_900.0, qty: 0.001 }),
            ask: Some(TargetQuote { price: 100_100.0, qty: 0.001 }),
            mid: 100_000.0,
            reduce_only: false,
            urgent: false,
            at: 1_000,
        };
        let acts = exec.diff_intent(&intent);
        let bid_cid = match &acts[0] {
            MakerWireAction::PlacePostOnly { client_order_id, .. } => client_order_id.clone(),
            _ => panic!("expected bid"),
        };

        // Parse Binance openOrders: contains our live bid, one orphan `tdmm_*`, and one manual order (ignored).
        let raw_open = json!([
            {"symbol": "BTCUSDT", "side": "BUY", "clientOrderId": bid_cid},
            {"symbol": "BTCUSDT", "side": "SELL", "clientOrderId": "tdmm_btcusdt_a_999999"},
            {"symbol": "BTCUSDT", "side": "SELL", "clientOrderId": "manual_user_stop_1"}
        ]);
        let syms: HashSet<String> = ["BTCUSDT".into()].into_iter().collect();
        let parsed = parse_binance_mm_open_orders(&raw_open, &syms);
        assert_eq!(parsed.len(), 2, "manual non-tdmm order must never be touched");

        // Reconcile at t=10_000 (>5s grace): orphan ask returned for cancel, missing local ask pruned, live bid kept.
        let orphans = exec.reconcile_open_orders_state(&parsed, 10_000, RECONCILE_STALE_GRACE_MS);
        assert_eq!(orphans, vec![("BTCUSDT".to_string(), "tdmm_btcusdt_a_999999".to_string())]);
        let st_json = exec.status_json();
        let resting = st_json["restingOrders"].as_array().unwrap();
        assert_eq!(resting.len(), 1);
        assert_eq!(resting[0]["clientOrderId"], bid_cid);

        // Verify Binance positionRisk and Lighter activeOrders parsers filter strictly to configured/MM scope.
        let pos_raw = json!([
            {"symbol": "BTCUSDT", "positionAmt": "-0.004", "markPrice": "95000.5", "unRealizedProfit": "-12.3"},
            {"symbol": "DOGEUSDT", "positionAmt": "100", "markPrice": "0.2", "unRealizedProfit": "1.0"}
        ]);
        let pos_rows = parse_binance_position_risk(&pos_raw, &syms);
        assert_eq!(pos_rows.len(), 1);
        assert_eq!(pos_rows[0].0, "BTCUSDT");
        assert!((pos_rows[0].1 + 0.004).abs() < 1e-9);
        assert!((pos_rows[0].3 + 12.3).abs() < 1e-9);

        let lighter_raw = json!({
            "orders": [
                {"market_symbol": "ETH", "client_order_index": LIGHTER_MM_CLOID_BASE + 7, "order_index": 888, "is_ask": true},
                {"market_symbol": "ETH", "client_order_index": 12345, "order_index": 889, "is_ask": false}
            ]
        });
        let lighter_mm = parse_lighter_mm_active_orders(&lighter_raw, "ETHUSDT");
        assert_eq!(lighter_mm.len(), 1, "non-MM Lighter orders must be ignored");
        assert_eq!(lighter_mm[0].0, "ETHUSDT");
        assert_eq!(lighter_mm[0].3, 888);
    }

    #[tokio::test]
    async fn lighter_ws_frame_updates_positions_orders_dedups_trades_and_trips_daily_loss() {
        let doh = Doh::new().unwrap();
        let exec = MakerExecutor::new(
            MmExecConfig {
                mode: MmExecMode::DryRun,
                venue: MmExecVenue::Lighter,
                max_daily_loss_usd: 40.0,
                lighter_account_index: 42,
                min_requote_ms: 0,
                ..Default::default()
            },
            doh,
        );

        let intent = QuoteIntent {
            strategy: "glft",
            symbol: "ETHUSDT",
            bid: Some(TargetQuote { price: 2_500.0, qty: 0.02 }),
            ask: None,
            mid: 2_505.0,
            reduce_only: false,
            urgent: false,
            at: 1_000,
        };
        let acts = exec.diff_intent(&intent);
        let cloid = match &acts[0] {
            MakerWireAction::PlacePostOnly { client_order_id, .. } => {
                client_order_index_from_id(client_order_id).unwrap()
            }
            _ => panic!("expected PlacePostOnly"),
        };
        assert!(is_lighter_mm_cloid(cloid));

        // Lighter cancels bid as post-only -> rejected_post_only++ and removed from resting.
        let ord_frame = json!({
            "type": "update/account_all_orders",
            "channel": "account_all_orders:42",
            "orders": {
                "0": [{
                    "market_symbol": "ETH",
                    "client_order_index": cloid,
                    "is_ask": false,
                    "status": "canceled-post-only",
                    "initial_base_amount": "0.02",
                    "remaining_base_amount": "0.02"
                }]
            }
        });
        assert!(exec.on_lighter_ws_frame(&ord_frame.to_string()).is_none());
        assert_eq!(exec.status_json()["stats"]["rejectedPostOnly"], 1);
        assert!(exec.status_json()["restingOrders"].as_array().unwrap().is_empty());

        // Lighter account_all delivers position + trade loss (-$25, deduped on replay) + uPnL (-$20) -> trips -$40 cap!
        let acc_frame = json!({
            "type": "update/account_all",
            "channel": "account_all:42",
            "positions": {
                "0": {
                    "symbol": "ETH",
                    "position": "0.1",
                    "sign": -1,
                    "avg_entry_price": "2500.0",
                    "unrealized_pnl": "-20.0"
                }
            },
            "trades": {
                "0": [{
                    "trade_id": 555,
                    "market_id": 0,
                    "market_symbol": "ETH",
                    "price": "2510.0",
                    "bid_account_id": 99,
                    "ask_account_id": 42,
                    "bid_account_pnl": "25.0",
                    "ask_account_pnl": "-25.0"
                }]
            }
        });
        let breach = exec.on_lighter_ws_frame(&acc_frame.to_string());
        assert!(breach.as_deref().unwrap_or("").contains("daily_loss_cap_breached"));
        assert!(!exec.is_armed());
        assert_eq!(exec.status_json()["exchangePositions"]["ETHUSDT"], -0.1);
        // Replay same trade_id 555 -> must NOT double-count realized PnL!
        let _ = exec.on_lighter_ws_frame(&acc_frame.to_string());
        assert!((exec.status_json()["dailyPnl"]["realizedUsd"].as_f64().unwrap() + 25.0).abs() < 1e-6);
    }
}
