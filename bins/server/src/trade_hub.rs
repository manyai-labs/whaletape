//! Shared per-venue multiplexed public trade hub (at most one WebSocket per venue).
//!
//! Replaces separate per-market WebSocket loops in `flow.rs` and `footprint.rs`
//! and feeds server-side `whales.rs` from the same normalized trade stream.
//! Contract-quoted perpetual venues (OKX, Gate, BloFin) fail closed when
//! contract multipliers cannot be fetched, preventing 100× notional inflation.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::{sleep, sleep_until, Instant};
use tokio_tungstenite::tungstenite::Message;
use tradoor_store::now_ms;
use tradoor_venues::{MarketRef, Venue};

use crate::catalog::Catalog;
use crate::dns::Doh;
use crate::trades::{self, Channels};

const RETRY_SECS: [u64; 5] = [1, 3, 5, 10, 30];
const RETRY_4XX_SECS: [u64; 5] = [60, 180, 300, 600, 900];
const SILENCE: Duration = Duration::from_secs(90);
const NO_TRADES: Duration = Duration::from_secs(900);

/// Whether a WebSocket handshake error is an HTTP 4xx client/geo rejection
/// that should back off aggressively rather than hammering every 30s.
pub fn is_http_4xx_error(err: &str) -> bool {
    let low = err.to_ascii_lowercase();
    low.contains("http error: 400")
        || low.contains("http error: 401")
        || low.contains("http error: 403")
        || low.contains("http error: 404")
        || low.contains("http error: 451")
}

/// Reconnect backoff: fast for transient drops, escalating up to 15m for HTTP 4xx rejections.
pub fn retry_wait(attempt: usize, err: &str) -> Duration {
    let table = if is_http_4xx_error(err) { &RETRY_4XX_SECS } else { &RETRY_SECS };
    Duration::from_secs(table[attempt.min(table.len() - 1)])
}
const PING: Duration = Duration::from_secs(15);
const RELOAD_DEBOUNCE: Duration = Duration::from_millis(350);
const CONTRACT_CACHE_TTL: Duration = Duration::from_secs(6 * 3_600);
const CONTRACT_MISSING_RETRY: Duration = Duration::from_secs(5 * 60);

/// One coin-normalized public trade fanned out to every registered consumer.
#[derive(Clone, Debug)]
pub struct NormalizedTrade {
    pub market: String,
    pub venue: Venue,
    pub native: String,
    pub price: f64,
    /// Always in base coins (contract multipliers & inverse USD already applied).
    pub qty: f64,
    /// `price * qty`, finite and > 0.
    pub usd: f64,
    pub buy: bool,
    /// Exchange trade timestamp in ms when available, else server `now_ms()`.
    pub at: i64,
    /// Lighter trade id when `venue == Venue::LighterPerp` (for footprint backfill).
    pub lighter_id: Option<i64>,
    /// Aggressor (taker) wallet address when provided by the venue (e.g. Hyperliquid).
    pub taker_wallet: Option<String>,
    /// Passive (maker) wallet address when provided by the venue (e.g. Hyperliquid).
    pub maker_wallet: Option<String>,
    /// Venue-specific aggressor order/tx/seq key for exact multi-fill reconstruction.
    pub order_key: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HubVenueState {
    pub venue: &'static str,
    pub state: &'static str,
    pub symbols: usize,
    pub since: i64,
    pub error: Option<String>,
}

type TradeCallback = Arc<dyn Fn(&NormalizedTrade) + Send + Sync>;

pub struct TradeHub {
    doh: Arc<Doh>,
    catalog: Arc<Catalog>,
    http: reqwest::Client,
    /// Requested canonical markets per consumer (`"flow"`, `"footprint"`, `"whales"`).
    wanted: Mutex<HashMap<&'static str, Vec<String>>>,
    /// Per-venue watch senders carrying sorted deduplicated canonical symbols.
    senders: HashMap<Venue, watch::Sender<Arc<Vec<String>>>>,
    /// Registered synchronous consumers receiving every normalized trade.
    callbacks: Mutex<Vec<(&'static str, TradeCallback)>>,
    /// Contract multipliers by venue -> (native symbol -> base coins per contract, fetched_at).
    contracts: Mutex<HashMap<Venue, (HashMap<String, f64>, Instant)>>,
    /// Live connection status per venue.
    states: Mutex<HashMap<Venue, HubVenueState>>,
}

impl TradeHub {
    pub fn start(doh: Arc<Doh>, catalog: Arc<Catalog>) -> Arc<Self> {
        let http = reqwest::Client::builder()
            .dns_resolver(doh.resolver())
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_default();
        let mut senders = HashMap::new();
        let mut receivers = Vec::new();
        let mut states = HashMap::new();
        let started = now_ms();
        for venue in Venue::ALL.into_iter().filter(|v| !trades::stream_urls(*v).is_empty()) {
            let (tx, rx) = watch::channel(Arc::new(Vec::<String>::new()));
            senders.insert(venue, tx);
            receivers.push((venue, rx));
            states.insert(
                venue,
                HubVenueState { venue: venue.id(), state: "idle", symbols: 0, since: started, error: None },
            );
        }
        let hub = Arc::new(Self {
            doh,
            catalog,
            http,
            wanted: Mutex::new(HashMap::new()),
            senders,
            callbacks: Mutex::new(Vec::new()),
            contracts: Mutex::new(HashMap::new()),
            states: Mutex::new(states),
        });
        for (venue, rx) in receivers {
            tokio::spawn(follow_venue(venue, hub.clone(), rx));
        }
        tracing::info!(venues = hub.senders.len(), "multiplexed trade hub started");
        hub
    }

    #[cfg(test)]
    pub fn inert(doh: Arc<Doh>, catalog: Arc<Catalog>) -> Arc<Self> {
        Arc::new(Self {
            doh,
            catalog,
            http: reqwest::Client::new(),
            wanted: Mutex::new(HashMap::new()),
            senders: HashMap::new(),
            callbacks: Mutex::new(Vec::new()),
            contracts: Mutex::new(HashMap::new()),
            states: Mutex::new(HashMap::new()),
        })
    }

    pub fn register(&self, name: &'static str, cb: TradeCallback) {
        if let Ok(mut list) = self.callbacks.lock() {
            list.push((name, cb));
        }
    }

    /// Update the canonical markets wanted by `consumer` and notify affected venues.
    /// Holds `self.wanted` across the synchronous `send_if_modified` notifications so
    /// concurrent callers cannot overwrite a newer market list with a stale snapshot.
    pub fn set_markets(&self, consumer: &'static str, markets: Vec<String>) {
        let Ok(mut wanted) = self.wanted.lock() else { return };
        wanted.insert(consumer, markets);
        let mut by_venue: HashMap<Venue, HashSet<String>> = HashMap::new();
        for list in wanted.values() {
            for m in list {
                if let Some(mr) = MarketRef::parse(m) {
                    if !trades::stream_urls(mr.venue).is_empty() {
                        by_venue.entry(mr.venue).or_default().insert(mr.symbol);
                    }
                }
            }
        }
        let per_venue: HashMap<Venue, Vec<String>> = by_venue
            .into_iter()
            .map(|(v, set)| {
                let mut syms: Vec<String> = set.into_iter().collect();
                syms.sort_unstable();
                syms.truncate(trades::most_symbols(v));
                (v, syms)
            })
            .collect();
        for (&venue, tx) in &self.senders {
            let next = per_venue.get(&venue).cloned().unwrap_or_default();
            tx.send_if_modified(|cur| {
                let changed = cur.as_slice() != next.as_slice();
                if changed {
                    *cur = Arc::new(next);
                }
                changed
            });
        }
    }

    pub fn venue_states(&self) -> Vec<HubVenueState> {
        let Ok(map) = self.states.lock() else { return Vec::new() };
        let mut out: Vec<HubVenueState> = map.values().filter(|s| s.symbols > 0).cloned().collect();
        out.sort_by_key(|s| s.venue);
        out
    }

    fn set_state(&self, venue: Venue, state: &'static str, symbols: usize, error: Option<String>) {
        let Ok(mut map) = self.states.lock() else { return };
        if let Some(entry) = map.get_mut(&venue) {
            if entry.state != state {
                entry.since = now_ms();
            }
            entry.state = state;
            entry.symbols = symbols;
            entry.error = error;
        }
    }

    fn dispatch(&self, trade: &NormalizedTrade) {
        let callbacks: Vec<TradeCallback> = match self.callbacks.lock() {
            Ok(list) => list.iter().map(|(_, cb)| cb.clone()).collect(),
            Err(_) => return,
        };
        for cb in callbacks {
            cb(trade);
        }
    }

    /// Fetch and cache contract multipliers for contract-quoted perp venues.
    /// Refreshes when the cache is older than 6 hours, or when any requested native symbol
    /// is missing from the cache and the last fetch was at least 5 minutes ago.
    /// Returns an empty map on cold-start failure so callers fail closed rather than defaulting to `1.0`.
    async fn contract_sizes(&self, venue: Venue, needed_natives: &[String]) -> HashMap<String, f64> {
        if !trades::needs_contract_size(venue) {
            return HashMap::new();
        }
        let now = Instant::now();
        let cached_fallback = if let Ok(held) = self.contracts.lock() {
            let entry = held.get(&venue);
            if !should_refresh_contracts(entry, needed_natives, now) {
                return entry.map(|(m, _)| m.clone()).unwrap_or_default();
            }
            entry.filter(|(m, _)| !m.is_empty()).map(|(m, _)| m.clone())
        } else {
            None
        };
        let fetched: HashMap<String, f64> = match venue {
            Venue::OkxPerp => self
                .fetch_json("https://www.okx.com/api/v5/public/instruments?instType=SWAP")
                .await
                .map(|v| crate::liquidations::parse_okx_sizes(&v))
                .unwrap_or_default(),
            Venue::GatePerp => self
                .fetch_json("https://api.gateio.ws/api/v4/futures/usdt/contracts")
                .await
                .map(|v| crate::liquidations::parse_gate_sizes(&v))
                .unwrap_or_default(),
            Venue::BlofinPerp => self
                .fetch_json("https://openapi.blofin.com/api/v1/market/instruments?instType=SWAP")
                .await
                .map(|v| parse_blofin_sizes(&v))
                .unwrap_or_default(),
            _ => HashMap::new(),
        };
        if !fetched.is_empty() {
            if let Ok(mut held) = self.contracts.lock() {
                held.insert(venue, (fetched.clone(), Instant::now()));
            }
            return fetched;
        }
        cached_fallback.unwrap_or_default()
    }

    async fn fetch_json(&self, url: &str) -> Option<Value> {
        let body = self.http.get(url).send().await.ok()?.error_for_status().ok()?.text().await.ok()?;
        serde_json::from_str(&body).ok()
    }
}

fn should_refresh_contracts(
    cached: Option<&(HashMap<String, f64>, Instant)>,
    needed_natives: &[String],
    now: Instant,
) -> bool {
    let Some((map, fetched_at)) = cached else {
        return true;
    };
    if map.is_empty() {
        return true;
    }
    let age = now.saturating_duration_since(*fetched_at);
    if age >= CONTRACT_CACHE_TTL {
        return true;
    }
    age >= CONTRACT_MISSING_RETRY && needed_natives.iter().any(|sym| !map.contains_key(sym))
}

/// BloFin perpetual swaps' `contractValue`, in base coins per contract.
pub fn parse_blofin_sizes(v: &Value) -> HashMap<String, f64> {
    v["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|i| {
            let inst = i["instId"].as_str()?;
            let raw = &i["contractValue"];
            let val = raw.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| raw.as_f64())?;
            (val.is_finite() && val > 0.0).then(|| (inst.to_string(), val))
        })
        .collect()
}

/// Drain rapid back-to-back symbol list updates over `window` so startup bursts
/// or multi-consumer updates coalesce into a single subscribe/reconnect pass.
async fn coalesce_symbol_changes(rx: &mut watch::Receiver<Arc<Vec<String>>>, window: Duration) -> Result<(), watch::error::RecvError> {
    let deadline = Instant::now() + window;
    loop {
        match tokio::time::timeout_at(deadline, rx.changed()).await {
            Ok(Ok(())) => continue,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Ok(()),
        }
    }
}

async fn follow_venue(venue: Venue, hub: Arc<TradeHub>, mut rx: watch::Receiver<Arc<Vec<String>>>) {
    let urls = trades::stream_urls(venue);
    if urls.is_empty() {
        return;
    }
    let (mut attempt, mut at) = (0usize, 0usize);
    loop {
        let symbols = rx.borrow_and_update().clone();
        if symbols.is_empty() {
            hub.set_state(venue, "idle", 0, None);
            if rx.changed().await.is_err() {
                return;
            }
            if coalesce_symbol_changes(&mut rx, RELOAD_DEBOUNCE).await.is_err() {
                return;
            }
            continue;
        }
        let url = urls[at % urls.len()];
        hub.set_state(venue, "connecting", symbols.len(), None);
        match session_venue(venue, url, &symbols, &hub, &mut rx).await {
            Ok(SessionExit::Reload) => {
                attempt = 0;
            }
            Ok(SessionExit::Closed) => {
                attempt = 0;
                hub.set_state(venue, "retrying", symbols.len(), Some("connection closed".into()));
                sleep(Duration::from_secs(1)).await;
            }
            Err(e) => {
                let err = e.to_string();
                let wait = retry_wait(attempt, &err);
                tracing::warn!(venue = venue.id(), url, symbols = symbols.len(), retry_s = wait.as_secs(), error = %err, "trade hub stream lost");
                hub.set_state(venue, "retrying", symbols.len(), Some(err));
                tokio::select! {
                    () = sleep(wait) => {}
                    changed = rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        attempt = 0;
                        continue;
                    }
                }
                attempt += 1;
                at += 1;
            }
        }
    }
}

enum SessionExit {
    Reload,
    Closed,
}

async fn session_venue(
    venue: Venue,
    url: &str,
    symbols: &[String],
    hub: &TradeHub,
    rx: &mut watch::Receiver<Arc<Vec<String>>>,
) -> anyhow::Result<SessionExit> {
    // Translate canonical symbols -> exchange native symbols.
    let mut native_to_market: HashMap<String, String> = HashMap::with_capacity(symbols.len());
    let mut native_lower_to_market: HashMap<String, String> = HashMap::with_capacity(symbols.len());
    let mut native_list: Vec<String> = Vec::with_capacity(symbols.len());
    let translated = if trades::renames(venue) {
        hub.catalog.native_names(venue, symbols).await
    } else {
        HashMap::new()
    };
    for sym in symbols {
        let native = translated.get(sym).cloned().unwrap_or_else(|| sym.clone());
        let market = format!("{}:{sym}", venue.id());
        native_lower_to_market.insert(native.to_ascii_lowercase(), market.clone());
        native_to_market.insert(native.clone(), market);
        native_list.push(native);
    }

    // Fail-closed contract size lookup for contract-quoted perpetual venues.
    let contracts = hub.contract_sizes(venue, &native_list).await;
    if trades::needs_contract_size(venue) && contracts.is_empty() {
        anyhow::bail!("contract sizes unavailable for {} (failing closed)", venue.id());
    }

    let mut ws = tokio::time::timeout(Duration::from_secs(15), hub.doh.connect_ws(url))
        .await
        .map_err(|_| anyhow::anyhow!("connecting timed out"))??;

    // Subscribe: Lighter uses `trade/{id}` so every consumer gets real coin-sized trades;
    // Bybit limits spot subscriptions to 10 args per frame.
    let sub_frames: Vec<String> = if venue == Venue::LighterPerp {
        native_list.iter().map(|n| crate::footprint_lighter::subscribe(n)).collect()
    } else if matches!(venue, Venue::BybitSpot | Venue::BybitPerp) {
        native_list.chunks(10).flat_map(|chunk| trades::subscribe(venue, chunk)).collect()
    } else {
        trades::subscribe(venue, &native_list)
    };
    for frame in sub_frames {
        ws.send(Message::text(frame)).await?;
    }
    hub.set_state(venue, "connected", symbols.len(), None);
    tracing::info!(venue = venue.id(), symbols = symbols.len(), "trade hub connected");

    let mut channels = Channels::default();
    let (mut heard, mut traded) = (Instant::now(), Instant::now());
    let mut ping = tokio::time::interval(PING);

    loop {
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    return Ok(SessionExit::Closed);
                }
                if coalesce_symbol_changes(rx, RELOAD_DEBOUNCE).await.is_err() {
                    return Ok(SessionExit::Closed);
                }
                if rx.borrow_and_update().as_slice() == symbols {
                    continue;
                }
                return Ok(SessionExit::Reload);
            }
            frame = ws.next() => {
                let Some(frame) = frame else { return Ok(SessionExit::Closed) };
                heard = Instant::now();
                let raw_text = match frame? {
                    Message::Text(text) => text.to_string(),
                    Message::Binary(bytes) if trades::gzipped(venue) => match tradoor_codec::partition::gunzip(&bytes) {
                        Ok(raw) => String::from_utf8_lossy(&raw).into_owned(),
                        Err(_) => continue,
                    },
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                        continue;
                    }
                    Message::Close(_) => return Ok(SessionExit::Closed),
                    _ => continue,
                };
                if let Some(pong) = trades::reply(venue, &raw_text) {
                    ws.send(Message::text(pong)).await?;
                    continue;
                }
                let text = channels.named(venue, raw_text);
                if text.is_empty() {
                    continue;
                }
                let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
                let now = now_ms();

                if venue == Venue::LighterPerp {
                    let Some(chan) = value["channel"].as_str().and_then(|c| c.strip_prefix("trade:")) else { continue };
                    let Some(market) = native_to_market.get(chan) else { continue };
                    for t in crate::footprint_lighter::live(&value) {
                        traded = Instant::now();
                        let usd = t.price * t.qty;
                        if !(usd.is_finite() && usd > 0.0) {
                            continue;
                        }
                        hub.dispatch(&NormalizedTrade {
                            market: market.clone(),
                            venue,
                            native: chan.to_string(),
                            price: t.price,
                            qty: t.qty,
                            usd,
                            buy: t.buy,
                            at: if t.at > 0 { t.at } else { now },
                            lighter_id: Some(t.id),
                            taker_wallet: None,
                            maker_wallet: None,
                            order_key: None,
                        });
                    }
                    continue;
                }

                let mut prints_buf = Vec::new();
                trades::read_prints(venue, &value, &mut prints_buf);
                for p in &prints_buf {
                    let market = native_to_market
                        .get(p.symbol)
                        .or_else(|| native_lower_to_market.get(&p.symbol.to_ascii_lowercase()));
                    let Some(market) = market else { continue };
                    let contract = contracts.get(p.symbol).copied();
                    let Some(qty) = trades::normalized_coins(venue, p.symbol, p.price, p.qty, contract) else {
                        continue;
                    };
                    let usd = p.price * qty;
                    if !(usd.is_finite() && usd > 0.0) {
                        continue;
                    }
                    traded = Instant::now();
                    hub.dispatch(&NormalizedTrade {
                        market: market.clone(),
                        venue,
                        native: p.symbol.to_string(),
                        price: p.price,
                        qty,
                        usd,
                        buy: p.buy,
                        at: if p.at > 0 { p.at } else { now },
                        lighter_id: None,
                        taker_wallet: p.taker.map(|s| s.to_ascii_lowercase()),
                        maker_wallet: p.maker.map(|s| s.to_ascii_lowercase()),
                        order_key: p.order_key.map(trades::OrderKey::into_owned_string),
                    });
                }
            }
            _ = ping.tick() => {
                if let Some(frame) = trades::ping(venue) {
                    ws.send(Message::text(frame)).await?;
                }
            }
            () = sleep_until(heard + SILENCE) => anyhow::bail!("nothing heard for {} seconds", SILENCE.as_secs()),
            () = sleep_until(traded + NO_TRADES) => anyhow::bail!("no trade in {} seconds", NO_TRADES.as_secs()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blofin_contract_sizes_parse_valid_entries_only() {
        let v: Value = serde_json::from_str(
            r#"{"code":"0","data":[{"instId":"BTC-USDT","contractValue":"0.001"},{"instId":"ETH-USDT","contractValue":"0.01"},{"instId":"BAD","contractValue":"0"}]}"#,
        )
        .unwrap();
        let map = parse_blofin_sizes(&v);
        assert_eq!(map.get("BTC-USDT"), Some(&0.001));
        assert_eq!(map.get("ETH-USDT"), Some(&0.01));
        assert_eq!(map.get("BAD"), None);
    }

    #[tokio::test]
    async fn coalesces_rapid_symbol_updates_and_skips_noop_reload() {
        let (tx, mut rx) = watch::channel(Arc::new(vec!["BTCUSDT".to_string()]));
        let current = rx.borrow_and_update().clone();

        // Rapid burst: add ETHUSDT then revert back to BTCUSDT within the debounce window.
        let sender = tx.clone();
        tokio::spawn(async move {
            let _ = sender.send(Arc::new(vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]));
            sleep(Duration::from_millis(20)).await;
            let _ = sender.send(Arc::new(vec!["BTCUSDT".to_string()]));
        });

        rx.changed().await.unwrap();
        coalesce_symbol_changes(&mut rx, Duration::from_millis(80)).await.unwrap();
        assert_eq!(rx.borrow_and_update().as_slice(), current.as_slice(), "add+revert should be a no-op reload");

        // Rapid multi-consumer startup burst coalesces into the final list in one pass.
        let sender2 = tx.clone();
        tokio::spawn(async move {
            let _ = sender2.send(Arc::new(vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]));
            sleep(Duration::from_millis(15)).await;
            let _ = sender2.send(Arc::new(vec!["BTCUSDT".to_string(), "ETHUSDT".to_string(), "SOLUSDT".to_string()]));
        });
        rx.changed().await.unwrap();
        coalesce_symbol_changes(&mut rx, Duration::from_millis(80)).await.unwrap();
        assert_eq!(rx.borrow_and_update().as_slice(), &["BTCUSDT", "ETHUSDT", "SOLUSDT"]);
        drop(tx);
    }

    #[test]
    fn contract_cache_refreshes_after_ttl_or_missing_symbol_cooldown() {
        let t0 = Instant::now();
        let needed = vec!["BTC-USDT-SWAP".to_string()];
        let needed_with_new = vec!["BTC-USDT-SWAP".to_string(), "NEW-USDT-SWAP".to_string()];

        // Cold cache or empty map always refreshes.
        assert!(should_refresh_contracts(None, &needed, t0));
        assert!(should_refresh_contracts(Some(&(HashMap::new(), t0)), &needed, t0));

        let cached = (HashMap::from([("BTC-USDT-SWAP".to_string(), 0.01)]), t0);

        // Fresh cache containing every needed symbol does not refresh.
        assert!(!should_refresh_contracts(Some(&cached), &needed, t0 + Duration::from_secs(60)));
        // Missing symbol inside the 5m retry window does not hammer upstream.
        assert!(!should_refresh_contracts(Some(&cached), &needed_with_new, t0 + Duration::from_secs(299)));
        // Missing symbol at >= 5m triggers a refresh.
        assert!(should_refresh_contracts(Some(&cached), &needed_with_new, t0 + Duration::from_secs(300)));
        // Even with all symbols present, cache older than 6h refreshes.
        assert!(!should_refresh_contracts(Some(&cached), &needed, t0 + Duration::from_secs(6 * 3_600 - 1)));
        assert!(should_refresh_contracts(Some(&cached), &needed, t0 + Duration::from_secs(6 * 3_600)));
    }

    #[test]
    fn http_4xx_handshake_errors_escalate_backoff_and_lighter_uses_readonly() {
        assert!(trades::stream_urls(Venue::LighterPerp)[0].contains("readonly=true"));
        assert_eq!(retry_wait(0, "Connection reset by peer"), Duration::from_secs(1));
        assert_eq!(retry_wait(10, "Connection reset by peer"), Duration::from_secs(30));
        assert_eq!(retry_wait(0, "HTTP error: 400 Bad Request"), Duration::from_secs(60));
        assert_eq!(retry_wait(1, "HTTP error: 403 Forbidden"), Duration::from_secs(180));
        assert_eq!(retry_wait(5, "HTTP error: 400 Bad Request"), Duration::from_secs(900));
        assert!(NO_TRADES >= Duration::from_secs(900), "quiet venues should not churn every 180s");
    }
}
