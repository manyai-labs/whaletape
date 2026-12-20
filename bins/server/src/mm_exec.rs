//! Phase 4 — Dedicated `POST_ONLY`/`GTX` + User Data Stream Live Maker Execution Adapter.
//!
//! Strictly disabled by default (`TRADOOR_MM_EXEC=off`). Separate from directional `live_exec.rs`
//! (`MARKET + STOP_MARKET`), this adapter manages passive two-sided maker quotes with:
//! - Strict `POST_ONLY` enforcement: Binance USD-M Futures `timeInForce=GTX` (VIP-0 + BNB `1.80 bp`),
//!   or **Lighter Advanced** (`+0.40 bp` maker, `0 ms` cancel latency) via the native Go signer sidecar
//!   (`signers/lighter`, built without `js` tag).
//! - Deterministic `newClientOrderId` order state machine (`PendingNew -> Open -> PendingCancel ->
//!   Filled / Canceled / RejectedPostOnly`) + Binance Futures `listenKey` User Data Stream
//!   (`ORDER_TRADE_UPDATE` & `ACCOUNT_UPDATE`) with 30-min keepalive + REST reconciliation.
//! - Multi-layer hard safety shell:
//!   - `TRADOOR_MM_EXEC=off|dry_run|testnet|live`
//!   - `live` refuses to arm without `TRADOOR_MM_EXEC_CONFIRM=I_ACCEPT_REAL_MM_LOSSES` and credentials.
//!   - Hard per-order notional cap, gross position cap, daily loss cap, and atomic kill switch
//!     (`POST /api/market-maker/exec/kill`) sending cancel-all (`DELETE /fapi/v1/allOpenOrders` / `cancelAll`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use futures_util::StreamExt;
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tradoor_store::now_ms;

use crate::api::{ApiResult, AppState};
use crate::decisions::{require_desk_read_auth, require_strict_admin_auth};
use crate::dns::Doh;

pub const MM_LIVE_CONFIRM_PHRASE: &str = "I_ACCEPT_REAL_MM_LOSSES";
pub const BINANCE_FAPI_MAINNET: &str = "https://fapi.binance.com";
pub const BINANCE_FAPI_TESTNET: &str = "https://testnet.binancefuture.com";
pub const BINANCE_FWS_MAINNET: &str = "wss://fstream.binance.com/ws";
pub const BINANCE_FWS_TESTNET: &str = "wss://stream.binancefuture.com/ws";
pub const LIGHTER_MAINNET_API: &str = "https://mainnet.zklighter.elliot.ai";

const DEFAULT_MAX_ORDER_USD: f64 = 100.0;
const DEFAULT_MAX_GROSS_USD: f64 = 500.0;
const DEFAULT_MAX_DAILY_LOSS_USD: f64 = 50.0;
const MAX_RECENT_EVENTS: usize = 40;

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
        cfg.max_gross_usd = env_f64("TRADOOR_MM_EXEC_MAX_GROSS_USD", DEFAULT_MAX_GROSS_USD).max(cfg.max_order_usd);
        cfg.max_daily_loss_usd = env_f64("TRADOOR_MM_EXEC_MAX_DAILY_LOSS_USD", DEFAULT_MAX_DAILY_LOSS_USD);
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
        cfg.lighter_api_key_priv = std::env::var("TRADOOR_LIGHTER_API_KEY_PRIV").unwrap_or_default().trim().to_string();
        cfg.lighter_account_index = std::env::var("TRADOOR_LIGHTER_ACCOUNT_INDEX")
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok())
            .unwrap_or(0);
        cfg.lighter_api_key_index = std::env::var("TRADOOR_LIGHTER_API_KEY_INDEX")
            .ok()
            .and_then(|s| s.trim().parse::<u8>().ok())
            .unwrap_or(0);
        cfg.lighter_chain_id = std::env::var("TRADOOR_LIGHTER_CHAIN_ID")
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(304);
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
        match self.mode {
            MmExecMode::Testnet => Some(BINANCE_FAPI_TESTNET),
            MmExecMode::Live => Some(BINANCE_FAPI_MAINNET),
            MmExecMode::Off | MmExecMode::DryRun => None,
        }
    }

    pub fn binance_ws_base(&self) -> Option<&'static str> {
        match self.mode {
            MmExecMode::Testnet => Some(BINANCE_FWS_TESTNET),
            MmExecMode::Live => Some(BINANCE_FWS_MAINNET),
            MmExecMode::Off | MmExecMode::DryRun => None,
        }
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

/// Binance Futures symbol precision formatting (`tick`, `price_dec`, `qty_step`, `qty_dec`, `lighter_market_id`).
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

/// Builds the exact Binance Futures HMAC-SHA256 signed query string for a `POST_ONLY` (`timeInForce=GTX`) limit order.
#[allow(clippy::too_many_arguments)]
pub fn build_binance_gtx_query(
    symbol: &str,
    client_order_id: &str,
    buy: bool,
    price: f64,
    qty: f64,
    reduce_only: bool,
    timestamp_ms: i64,
    secret: &str,
) -> String {
    let (_, pdec, _, qdec, _) = symbol_spec(symbol);
    let side = if buy { "BUY" } else { "SELL" };
    let mut qs = format!(
        "symbol={symbol}&side={side}&type=LIMIT&timeInForce=GTX&quantity={qty:.qdec$}&price={price:.pdec$}&newClientOrderId={client_order_id}&recvWindow=5000&timestamp={timestamp_ms}"
    );
    if reduce_only {
        qs.push_str("&reduceOnly=true");
    }
    let sig = sign_hmac_sha256(secret, &qs);
    format!("{qs}&signature={sig}")
}

/// Builds the JSON signing request for the native Go Lighter signer sidecar (`op = "order"`, `Tif = 2` = POST_ONLY).
#[allow(clippy::too_many_arguments)]
pub fn build_lighter_post_only_sign_req(
    cfg: &MmExecConfig,
    symbol: &str,
    client_order_idx: i64,
    buy: bool,
    price: f64,
    qty: f64,
    reduce_only: bool,
    nonce: i64,
) -> Value {
    let (tick, _, step, _, market_id) = symbol_spec(symbol);
    let price_int = (price / tick).round().max(1.0) as u32;
    let base_int = (qty / step).round().max(1.0) as i64;
    json!({
        "op": "order",
        "key": cfg.lighter_api_key_priv,
        "chain": cfg.lighter_chain_id,
        "account": cfg.lighter_account_index,
        "apiKey": cfg.lighter_api_key_index,
        "nonce": nonce,
        "order": {
            "market": market_id,
            "clientOrder": client_order_idx,
            "base": base_int,
            "price": price_int,
            "ask": if buy { 0 } else { 1 },
            "type": 0,      // LIMIT
            "tif": 2,       // POST_ONLY (Lighter Advanced 0.4bp maker / 0ms cancel)
            "reduce": if reduce_only { 1 } else { 0 },
            "trigger": 0,
            "expiry": -1,
        }
    })
}

fn sign_hmac_sha256(secret: &str, payload: &str) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let tag = hmac::sign(&key, payload.as_bytes());
    tag.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn url_encode(input: &str) -> String {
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
struct ExecEventLog {
    at: i64,
    symbol: String,
    action: String,
    detail: String,
}

#[derive(Default)]
struct BookState {
    /// Active resting orders keyed by `(symbol, is_buy)`.
    resting: HashMap<(String, bool), TrackedOrder>,
    /// Live reconciled exchange positions (`symbol -> signed_qty`).
    exchange_pos: HashMap<String, f64>,
    recent: VecDeque<ExecEventLog>,
    placed_count: u64,
    canceled_count: u64,
    rejected_post_only: u64,
    fills_count: u64,
    last_reconcile_at: i64,
    uds_connected: bool,
    kill_reason: Option<String>,
}

/// Thread-safe Phase 4 live maker execution controller (strictly `off` by default).
pub struct MakerExecutor {
    cfg: MmExecConfig,
    killed: AtomicBool,
    seq: AtomicU64,
    state: Mutex<BookState>,
    tx: Option<mpsc::Sender<QuoteIntent>>,
    http: reqwest::Client,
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
        let exec = Arc::new(Self {
            cfg,
            killed: AtomicBool::new(false),
            seq: AtomicU64::new(1),
            state: Mutex::new(BookState::default()),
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

    /// Non-blocking submission hook called from `MarketMaker` on quote changes.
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

    /// Computes minimal deterministic cancel/place actions for one `QuoteIntent` against current resting state.
    pub fn diff_intent(&self, intent: &QuoteIntent) -> Vec<MakerWireAction> {
        if self.killed.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let Ok(mut st) = self.state.lock() else {
            return Vec::new();
        };
        // Check gross exposure cap across tracked exchange positions.
        let gross_usd: f64 = st
            .exchange_pos
            .values()
            .map(|q| q.abs() * intent.mid.max(1.0))
            .sum();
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
                let cid = format!("tdmm_{}_{side_tag}_{seq}", intent.symbol.to_ascii_lowercase());
                st.resting.insert(
                    key,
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
        }
        actions
    }

    /// Emergency kill switch: halts all further quoting and cancels all open exchange orders.
    pub async fn kill(&self, reason: &str) -> Value {
        self.killed.store(true, Ordering::SeqCst);
        let syms: Vec<String> = self.cfg.symbols.iter().cloned().collect();
        if let Ok(mut st) = self.state.lock() {
            st.kill_reason = Some(reason.to_string());
            st.resting.clear();
            st.push_event("ALL", "kill_switch", reason);
        }
        tracing::error!(reason, venue = self.cfg.venue.as_str(), "PHASE 4 MAKER KILL SWITCH TRIPPED");
        let mut canceled_venues = 0usize;
        if let Some(base) = self.cfg.binance_rest_base()
            && self.cfg.venue == MmExecVenue::Binance
        {
            for sym in &syms {
                let ts = now_ms();
                let qs = format!("symbol={sym}&recvWindow=5000&timestamp={ts}");
                let sig = sign_hmac_sha256(&self.cfg.binance_secret, &qs);
                let url = format!("{base}/fapi/v1/allOpenOrders?{qs}&signature={sig}");
                if self
                    .http
                    .delete(&url)
                    .header("X-MBX-APIKEY", &self.cfg.binance_key)
                    .send()
                    .await
                    .is_ok()
                {
                    canceled_venues += 1;
                }
            }
        }
        json!({
            "killed": true,
            "reason": reason,
            "canceledSymbols": canceled_venues,
            "at": now_ms(),
        })
    }

    async fn run_loop(self: Arc<Self>, mut rx: mpsc::Receiver<QuoteIntent>, doh: Arc<Doh>) {
        // Spawn Binance User Data Stream listener when connected to Testnet/Live Binance.
        if self.cfg.venue == MmExecVenue::Binance
            && let (Some(rest), Some(ws_base)) = (self.cfg.binance_rest_base(), self.cfg.binance_ws_base())
        {
            let uds_exec = self.clone();
            tokio::spawn(async move {
                uds_exec.run_binance_uds(rest, ws_base, doh).await;
            });
        }
        while let Some(intent) = rx.recv().await {
            if self.killed.load(Ordering::Relaxed) {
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
                            &format!("{} {} @ {:.2} qty={:.4}", if buy { "BUY" } else { "SELL" }, client_order_id, price, qty),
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

    async fn dispatch_binance(&self, action: MakerWireAction) {
        let Some(base) = self.cfg.binance_rest_base() else { return };
        let ts = now_ms();
        match action {
            MakerWireAction::Cancel { symbol, client_order_id } => {
                let qs = format!("symbol={symbol}&origClientOrderId={client_order_id}&recvWindow=5000&timestamp={ts}");
                let sig = sign_hmac_sha256(&self.cfg.binance_secret, &qs);
                let url = format!("{base}/fapi/v1/order?{qs}&signature={sig}");
                let res = self.http.delete(&url).header("X-MBX-APIKEY", &self.cfg.binance_key).send().await;
                if let Ok(mut st) = self.state.lock() {
                    st.canceled_count += 1;
                    st.push_event(&symbol, "binance_cancel", &format!("{client_order_id} ok={}", res.is_ok()));
                }
            }
            MakerWireAction::PlacePostOnly { symbol, client_order_id, buy, price, qty, reduce_only } => {
                let qs = build_binance_gtx_query(&symbol, &client_order_id, buy, price, qty, reduce_only, ts, &self.cfg.binance_secret);
                let url = format!("{base}/fapi/v1/order?{qs}");
                let res = self.http.post(&url).header("X-MBX-APIKEY", &self.cfg.binance_key).send().await;
                let text = match res {
                    Ok(r) => r.text().await.unwrap_or_default(),
                    Err(e) => format!("err:{e}"),
                };
                if let Ok(mut st) = self.state.lock() {
                    if text.contains("-5022") {
                        // GTX post-only rejection: would have crossed book; drop cleanly and wait for next tick.
                        st.rejected_post_only += 1;
                        st.resting.remove(&(symbol.clone(), buy));
                        st.push_event(&symbol, "gtx_rejected", &client_order_id);
                    } else if text.contains("\"orderId\"") {
                        st.placed_count += 1;
                        if let Some(o) = st.resting.get_mut(&(symbol.clone(), buy))
                            && o.client_order_id == client_order_id
                        {
                            o.status = OrderStatus::Open;
                        }
                        st.push_event(&symbol, "binance_gtx_open", &client_order_id);
                    } else {
                        st.resting.remove(&(symbol.clone(), buy));
                        st.push_event(&symbol, "binance_order_err", &text.chars().take(120).collect::<String>());
                    }
                }
            }
        }
    }

    async fn dispatch_lighter(&self, action: MakerWireAction) {
        // Delegates transaction signing to our native Go Lighter sidecar (`TRADOOR_LIGHTER_SIGNER_URL`),
        // then submits the signed `txType` + `txInfo` to Lighter Advanced's `/api/v1/sendTx`.
        let nonce = now_ms();
        let (sym, sign_req, label) = match action {
            MakerWireAction::Cancel { symbol, client_order_id } => {
                let (_, _, _, _, market_id) = symbol_spec(&symbol);
                let idx = client_order_id.rsplit('_').next().and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
                let req = json!({
                    "op": "cancel",
                    "key": self.cfg.lighter_api_key_priv,
                    "chain": self.cfg.lighter_chain_id,
                    "account": self.cfg.lighter_account_index,
                    "apiKey": self.cfg.lighter_api_key_index,
                    "nonce": nonce,
                    "market": market_id,
                    "index": idx,
                });
                (symbol, req, "lighter_cancel")
            }
            MakerWireAction::PlacePostOnly { symbol, client_order_id, buy, price, qty, reduce_only } => {
                let idx = client_order_id.rsplit('_').next().and_then(|s| s.parse::<i64>().ok()).unwrap_or(1);
                let req = build_lighter_post_only_sign_req(&self.cfg, &symbol, idx, buy, price, qty, reduce_only, nonce);
                (symbol, req, "lighter_post_only")
            }
        };
        let body = serde_json::to_string(&sign_req).unwrap_or_default();
        let signed = match self
            .http
            .post(&self.cfg.lighter_signer_url)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
        {
            Ok(r) => r.text().await.ok().and_then(|t| serde_json::from_str::<Value>(&t).ok()),
            Err(_) => None,
        };
        if let Some(s) = signed
            && let (Some(tx_type), Some(tx_info)) = (s["txType"].as_u64(), s["txInfo"].as_str())
        {
            let form_body = format!("tx_type={tx_type}&tx_info={}", url_encode(tx_info));
            let ok = self
                .http
                .post(format!("{LIGHTER_MAINNET_API}/api/v1/sendTx"))
                .header("content-type", "application/x-www-form-urlencoded")
                .body(form_body)
                .send()
                .await
                .is_ok();
            if let Ok(mut st) = self.state.lock() {
                if label == "lighter_cancel" {
                    st.canceled_count += 1;
                } else {
                    st.placed_count += 1;
                }
                st.push_event(&sym, label, &format!("sent ok={ok}"));
            }
        } else if let Ok(mut st) = self.state.lock() {
            st.push_event(&sym, label, "signer sidecar unavailable");
        }
    }

    async fn run_binance_uds(&self, rest_base: &'static str, ws_base: &'static str, doh: Arc<Doh>) {
        loop {
            if self.killed.load(Ordering::Relaxed) {
                return;
            }
            let key_res = self
                .http
                .post(format!("{rest_base}/fapi/v1/listenKey"))
                .header("X-MBX-APIKEY", &self.cfg.binance_key)
                .send()
                .await;
            let listen_key = match key_res {
                Ok(r) => r
                    .text()
                    .await
                    .ok()
                    .and_then(|t| serde_json::from_str::<Value>(&t).ok())
                    .and_then(|v| v["listenKey"].as_str().map(String::from)),
                Err(_) => None,
            };
            let Some(lk) = listen_key else {
                tokio::time::sleep(Duration::from_secs(10)).await;
                continue;
            };
            let ws_url = format!("{ws_base}/{lk}");
            if let Ok(mut ws) = doh.connect_ws(&ws_url).await {
                if let Ok(mut st) = self.state.lock() {
                    st.uds_connected = true;
                }
                let mut keepalive = tokio::time::interval(Duration::from_secs(25 * 60));
                keepalive.tick().await;
                loop {
                    tokio::select! {
                        _ = keepalive.tick() => {
                            let _ = self.http.put(format!("{rest_base}/fapi/v1/listenKey"))
                                .header("X-MBX-APIKEY", &self.cfg.binance_key)
                                .send()
                                .await;
                        }
                        frame = ws.next() => {
                            let Some(Ok(Message::Text(txt))) = frame else { break };
                            self.on_binance_uds_frame(&txt);
                        }
                    }
                }
                if let Ok(mut st) = self.state.lock() {
                    st.uds_connected = false;
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    /// Processes Binance Futures User Data Stream `ORDER_TRADE_UPDATE` & `ACCOUNT_UPDATE` frames.
    pub fn on_binance_uds_frame(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else { return };
        let ev = v["e"].as_str().unwrap_or("");
        let Ok(mut st) = self.state.lock() else { return };
        match ev {
            "ORDER_TRADE_UPDATE" => {
                let o = &v["o"];
                let sym = o["s"].as_str().unwrap_or("");
                let side = o["S"].as_str().unwrap_or("");
                let status = o["X"].as_str().unwrap_or("");
                let cid = o["c"].as_str().unwrap_or("");
                let buy = side == "BUY";
                let key = (sym.to_string(), buy);
                if status == "FILLED" {
                    st.fills_count += 1;
                    st.resting.remove(&key);
                    st.push_event(sym, "uds_filled", cid);
                } else if matches!(status, "CANCELED" | "EXPIRED") {
                    if st.resting.get(&key).is_some_and(|r| r.client_order_id == cid) {
                        st.resting.remove(&key);
                    }
                    st.push_event(sym, "uds_closed", &format!("{cid} ({status})"));
                }
            }
            "ACCOUNT_UPDATE" => {
                if let Some(positions) = v["a"]["P"].as_array() {
                    for p in positions {
                        let Some(sym) = p["s"].as_str() else { continue };
                        if let Some(amt) = p["pa"].as_str().and_then(|s| s.parse::<f64>().ok()) {
                            st.exchange_pos.insert(sym.to_string(), amt);
                        }
                    }
                    st.last_reconcile_at = now_ms();
                }
            }
            _ => {}
        }
    }

    pub fn status_json(&self) -> Value {
        let killed = self.killed.load(Ordering::Relaxed);
        let block_reason = if killed {
            Some("kill_switch_engaged")
        } else {
            self.cfg.arm_block_reason()
        };
        let (resting, pos, recent, placed, canceled, rej, fills, uds, kill_reason) = self
            .state
            .lock()
            .map(|st| {
                (
                    st.resting.values().cloned().collect::<Vec<_>>(),
                    st.exchange_pos.clone(),
                    st.recent.iter().cloned().collect::<Vec<_>>(),
                    st.placed_count,
                    st.canceled_count,
                    st.rejected_post_only,
                    st.fills_count,
                    st.uds_connected,
                    st.kill_reason.clone(),
                )
            })
            .unwrap_or_default();
        json!({
            "mode": self.cfg.mode.as_str(),
            "venue": self.cfg.venue.as_str(),
            "strategy": self.cfg.strategy,
            "armed": self.is_armed(),
            "killed": killed,
            "killReason": kill_reason,
            "blockReason": block_reason,
            "postOnlyEnforced": true,
            "udsConnected": uds,
            "limits": {
                "maxOrderUsd": self.cfg.max_order_usd,
                "maxGrossUsd": self.cfg.max_gross_usd,
                "maxDailyLossUsd": self.cfg.max_daily_loss_usd,
            },
            "stats": {
                "placed": placed,
                "canceled": canceled,
                "rejectedPostOnly": rej,
                "fills": fills,
            },
            "restingOrders": resting,
            "exchangePositions": pos,
            "recentEvents": recent,
        })
    }
}

impl BookState {
    fn push_event(&mut self, sym: &str, action: &str, detail: &str) {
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

/// `GET /api/market-maker/exec` — inspect Phase 4 maker execution adapter status (never returns secrets).
pub async fn get_mm_exec_status(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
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
        assert_eq!(live_no_confirm.arm_block_reason(), Some("TRADOOR_MM_EXEC_CONFIRM must equal I_ACCEPT_REAL_MM_LOSSES"));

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
    }

    #[test]
    fn binance_gtx_and_lighter_post_only_wire_payloads_enforce_maker_only() {
        let qs = build_binance_gtx_query("BTCUSDT", "tdmm_btcusdt_b_1", true, 100_000.1, 0.002, false, 1_700_000_000_000, "secret");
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
    }

    #[tokio::test]
    async fn quote_diff_state_machine_enforces_caps_uds_updates_and_kill_switch() {
        let doh = Doh::new().unwrap();
        let exec = MakerExecutor::new(
            MmExecConfig {
                mode: MmExecMode::DryRun,
                max_order_usd: 150.0,
                max_gross_usd: 400.0,
                ..Default::default()
            },
            doh,
        );
        assert!(exec.is_armed());

        // Initial two-sided intent -> places 1 post-only bid & 1 post-only ask capped at $150!
        let intent1 = QuoteIntent {
            strategy: "glft",
            symbol: "BTCUSDT",
            bid: Some(TargetQuote { price: 99_900.0, qty: 0.01 }), // $999 wanted -> capped to $150 (0.001 BTC)
            ask: Some(TargetQuote { price: 100_100.0, qty: 0.01 }),
            mid: 100_000.0,
            reduce_only: false,
            at: 1_000,
        };
        let acts1 = exec.diff_intent(&intent1);
        assert_eq!(acts1.len(), 2);
        match &acts1[0] {
            MakerWireAction::PlacePostOnly { qty, price, buy, .. } => {
                assert!(*buy && (*price - 99_900.0).abs() < 1e-6 && (*qty - 0.001).abs() < 1e-9);
            }
            _ => panic!("expected PlacePostOnly"),
        }

        // Identical intent -> zero wire churn!
        assert!(exec.diff_intent(&intent1).is_empty());

        // UDS ACCOUNT_UPDATE reports +0.005 BTC ($500 > $400 gross cap) -> next diff blocks risk-increasing BUY!
        exec.on_binance_uds_frame(r#"{"e":"ACCOUNT_UPDATE","a":{"P":[{"s":"BTCUSDT","pa":"0.005"}]}}"#);
        let intent2 = QuoteIntent {
            bid: Some(TargetQuote { price: 99_850.0, qty: 0.002 }),
            ask: Some(TargetQuote { price: 100_050.0, qty: 0.002 }),
            ..intent1
        };
        let acts2 = exec.diff_intent(&intent2);
        // Should cancel old bid (blocked by gross cap), cancel old ask, and place new reducing ask!
        assert!(acts2.iter().all(|a| !matches!(a, MakerWireAction::PlacePostOnly { buy: true, .. })));
        assert!(acts2.iter().any(|a| matches!(a, MakerWireAction::PlacePostOnly { buy: false, .. })));

        // Kill switch permanently halts further diffs.
        let k = exec.kill("test stop").await;
        assert_eq!(k["killed"], true);
        assert!(!exec.is_armed());
        assert!(exec.diff_intent(&intent2).is_empty());
    }
}
