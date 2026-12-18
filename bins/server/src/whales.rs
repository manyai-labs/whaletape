//! Server-side Whale Watcher (Track 1 · Phase 1B):
//! - Consumes normalized public trades from the shared multiplexed `TradeHub` across
//!   all reachable spot & perpetual venues for BTC, ETH, SOL, flow-followed coins, and
//!   user Telegram-watched coins.
//! - Aggregates aggressive prints & multi-level sweeps (220ms window) in memory.
//! - Ingests large cross-exchange liquidations from `liquidations::Collector::live`.
//! - Monitors Binance Perp L2 order books for BTC/ETH/SOL on one multiplexed WebSocket
//!   to detect resting whale walls, absorption, and spoof pulls.
//! - Persists events via a 1-second batched `UNNEST` writer with 48h rolling retention.
//! - Serves cached pre-compressed `GET /api/whales`, rate-limited SSE `GET /api/whales/live`,
//!   and per-owner Telegram whale alerts (`GET/PUT /api/whales/watch`) with a $100K floor
//!   and 60s per-(owner, coin) cooldown.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc};
use tokio::time::{sleep, sleep_until, Instant};
use tokio_tungstenite::tungstenite::Message;
use tradoor_core::format::{format_price, format_turnover};
use tradoor_store::now_ms;
#[cfg(test)]
use tradoor_venues::Kind;
use tradoor_venues::{MarketRef, Venue};

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::catalog::Catalog;
use crate::dns::Doh;
use crate::flow::Flow;
use crate::heatmap::Book;
use crate::liquidations::{self, Answer};
use crate::telegram::{self, Telegram};
use crate::trade_hub::{NormalizedTrade, TradeHub};
use crate::whale_context::{
    load_heatmap_seed, query_liq_levels, query_nlns, query_nlns_series, query_price_profiles,
    query_session_whale_vwap_seed, StandingLiqInput,
    DepthContextTracker, SizeFlowTracker,
};
use crate::whale_signals::{
    market_order_to_event, CrossVenueCoincidenceTracker, MarketOrder, OrderBuilder, PassiveAbsorptionDetector,
    RepeatBurstTracker, SlicerDetector, ABSORB_LATE_MS,
};

const DEFAULT_COINS: [&str; 3] = ["BTC", "ETH", "SOL"];
/// Minimum notional USD captured on the server so clients can filter freely from $50K upward.
pub const CAPTURE_MIN_USD: f64 = 50_000.0;
const SWEEP_WINDOW_MS: i64 = 220;
const SWEEP_MAX_WINDOW_MS: i64 = 1_500;
/// Rolling history retention: 7 days.
const KEPT_MS: i64 = 7 * 24 * 3_600_000;
/// Batched DB write cadence: at most one `UNNEST` insert per second.
const WRITE_FLUSH: Duration = Duration::from_secs(1);
const SWEEP_TICK: Duration = Duration::from_millis(150);
const SYNC_INTERVAL: Duration = Duration::from_secs(30);
const TRIM_INTERVAL: Duration = Duration::from_secs(3_600);
/// Local cache TTL for liquidation `(venue, coin) -> canonical market` resolution.
const LIQ_MARKET_CACHE_TTL: Duration = Duration::from_secs(30 * 60);
/// Pre-compressed query cache TTL for `GET /api/whales`.
const QUERY_FRESH: Duration = Duration::from_secs(2);
const BUCKET_QUERY_FRESH: Duration = Duration::from_secs(8);
const MAX_CACHE_KEYS: usize = 64;
const MAX_QUERY_LIMIT: i64 = 2_000;
const DEFAULT_QUERY_LIMIT: i64 = 300;
const MIN_BUCKET_MS: i64 = 60_000;
const MAX_BUCKET_MS: i64 = 86_400_000;
const MAX_PENDING_ROWS: usize = 4_096;

/// Hard server-side Telegram whale alert safeguards.
pub const TELEGRAM_MIN_THRESHOLD: f64 = 100_000.0;
pub const TELEGRAM_MAX_THRESHOLD: f64 = 1e10;
pub const TELEGRAM_COOLDOWN_MS: i64 = 60_000;
const MAX_WATCHED_COINS: usize = 12;
pub const MAX_WATCHES_PER_OWNER: i64 = 10;

/// Server-side Binance Perp L2 depth tracking — strictly capped to BTC, ETH, SOL.
struct BookSpec {
    coin: &'static str,
    symbol: &'static str,
    market: &'static str,
    min_wall_usd: f64,
    bucket_step: f64,
}

const BOOK_SPECS: [BookSpec; 3] = [
    BookSpec { coin: "BTC", symbol: "BTCUSDT", market: "binance-perp:BTCUSDT", min_wall_usd: 500_000.0, bucket_step: 10.0 },
    BookSpec { coin: "ETH", symbol: "ETHUSDT", market: "binance-perp:ETHUSDT", min_wall_usd: 250_000.0, bucket_step: 1.0 },
    BookSpec { coin: "SOL", symbol: "SOLUSDT", market: "binance-perp:SOLUSDT", min_wall_usd: 150_000.0, bucket_step: 0.1 },
];

const BINANCE_DEPTH_URLS: [&str; 2] = ["wss://fstream.binance.com/public/ws", "wss://fstream.binance.com/ws"];
const RETRY_SECS: [u64; 5] = [1, 3, 5, 10, 30];
const BOOK_SILENCE: Duration = Duration::from_secs(30);

/// Normalized whale event matching frontend `WhaleEvent` JSON schema 1:1.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WhaleEventRow {
    pub id: String,
    pub at: i64,
    pub coin: String,
    pub market: String,
    pub venue: String,
    pub market_kind: String,
    pub kind: String,
    pub side: String,
    pub price: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_price: Option<f64>,
    pub qty: f64,
    pub usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prints: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wallet: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct WhaleWatch {
    owner: String,
    coin: String,
    threshold_usd: f64,
    notify: bool,
}

pub fn valid_coin(coin: &str) -> bool {
    (1..=20).contains(&coin.len()) && coin.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

pub fn coin_of_symbol(symbol: &str) -> String {
    let s = symbol.trim().to_ascii_uppercase();
    for suffix in ["-USDT-SWAP", "-USD-SWAP", "-USDT", "-USDC", "-USD", "-PERP", "USDT", "USDC", "FDUSD", "BUSD", "USD", "PERP"] {
        if let Some(base) = s.strip_suffix(suffix) {
            if !base.is_empty() {
                return if base == "XBT" { "BTC".to_string() } else { base.to_string() };
            }
        }
    }
    if s == "XBT" { "BTC".to_string() } else { s }
}

#[cfg(test)]
fn market_kind_str(kind: Kind) -> &'static str {
    match kind {
        Kind::Spot => "spot",
        Kind::Perp => "perp",
    }
}

// ---------------------------------------------------------------- Sweep Aggregator

#[derive(Clone, Debug)]
struct SweepWindow {
    market: String,
    coin: String,
    venue: String,
    market_kind: &'static str,
    buy: bool,
    start_at: i64,
    last_at: i64,
    start_price: f64,
    end_price: f64,
    qty: f64,
    usd: f64,
    prints: i32,
    wallet: Option<String>,
}

impl SweepWindow {
    fn into_event(self, min_usd: f64) -> Option<WhaleEventRow> {
        if !(self.usd.is_finite() && self.usd >= min_usd && self.start_price > 0.0) {
            return None;
        }
        let price_moved = (self.end_price - self.start_price).abs() > self.start_price * 1e-6;
        let is_sweep = self.prints > 1 && price_moved;
        let side = if self.buy { "buy" } else { "sell" };
        let id = format!(
            "sw:{}:{}:{}:{}:{}",
            self.market,
            if self.buy { 'b' } else { 's' },
            self.start_at,
            self.prints,
            self.usd.round() as i64
        );
        let label = if is_sweep {
            let delta = (self.end_price - self.start_price).abs();
            Some(format!("{} fills across {}", self.prints, format_price(delta, None)))
        } else if self.prints > 1 {
            Some(format!("{} prints merged", self.prints))
        } else {
            None
        };
        Some(WhaleEventRow {
            id,
            at: self.last_at,
            coin: self.coin,
            market: self.market,
            venue: self.venue,
            market_kind: self.market_kind.to_string(),
            kind: if is_sweep { "sweep".to_string() } else { "print".to_string() },
            side: side.to_string(),
            price: self.start_price,
            end_price: is_sweep.then_some(self.end_price),
            qty: self.qty,
            usd: self.usd,
            prints: (self.prints > 1).then_some(self.prints),
            label,
            wallet: self.wallet,
        })
    }
}

pub(crate) struct SweepAggregator {
    min_usd: f64,
    open: HashMap<(String, bool), SweepWindow>,
}

impl SweepAggregator {
    pub(crate) fn new(min_usd: f64) -> Self {
        Self { min_usd, open: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn push(&mut self, trade: &NormalizedTrade) -> Option<WhaleEventRow> {
        if !(trade.price.is_finite() && trade.price > 0.0 && trade.qty.is_finite() && trade.qty > 0.0 && trade.usd.is_finite() && trade.usd > 0.0) {
            return None;
        }
        let key = (trade.market.clone(), trade.buy);
        if let Some(cur) = self.open.get_mut(&key) {
            let within_gap = trade.at - cur.last_at <= SWEEP_WINDOW_MS;
            let within_max = trade.at - cur.start_at <= SWEEP_MAX_WINDOW_MS;
            if within_gap && within_max && trade.at >= cur.start_at - 50 {
                cur.last_at = cur.last_at.max(trade.at);
                cur.end_price = trade.price;
                cur.qty += trade.qty;
                cur.usd += trade.usd;
                cur.prints = cur.prints.saturating_add(1);
                if cur.wallet.is_none() {
                    cur.wallet = trade.taker_wallet.clone();
                }
                return None;
            }
        }
        let flushed = self.open.remove(&key).and_then(|w| w.into_event(self.min_usd));
        let coin = MarketRef::parse(&trade.market).map_or_else(|| coin_of_symbol(&trade.native), |m| coin_of_symbol(&m.symbol));
        self.open.insert(
            key,
            SweepWindow {
                market: trade.market.clone(),
                coin,
                venue: trade.venue.id().to_string(),
                market_kind: market_kind_str(trade.venue.kind()),
                buy: trade.buy,
                start_at: trade.at,
                last_at: trade.at,
                start_price: trade.price,
                end_price: trade.price,
                qty: trade.qty,
                usd: trade.usd,
                prints: 1,
                wallet: trade.taker_wallet.clone(),
            },
        );
        flushed
    }

    pub(crate) fn push_order(&mut self, order: &MarketOrder) -> Option<WhaleEventRow> {
        if !(order.vwap.is_finite() && order.vwap > 0.0 && order.qty.is_finite() && order.qty > 0.0 && order.usd.is_finite() && order.usd > 0.0) {
            return None;
        }
        let key = (order.market.clone(), order.buy);
        if let Some(cur) = self.open.get_mut(&key) {
            let within_gap = order.start_at - cur.last_at <= SWEEP_WINDOW_MS;
            let within_max = order.last_at - cur.start_at <= SWEEP_MAX_WINDOW_MS;
            if within_gap && within_max && order.start_at >= cur.start_at - 50 {
                cur.last_at = cur.last_at.max(order.last_at);
                cur.end_price = order.end_price;
                cur.qty += order.qty;
                cur.usd += order.usd;
                cur.prints = cur.prints.saturating_add(order.fills.max(1));
                if cur.wallet.is_none() {
                    cur.wallet = order.wallet.clone();
                }
                return None;
            }
        }
        let flushed = self.open.remove(&key).and_then(|w| w.into_event(self.min_usd));
        self.open.insert(
            key,
            SweepWindow {
                market: order.market.clone(),
                coin: order.coin.clone(),
                venue: order.venue.clone(),
                market_kind: order.market_kind,
                buy: order.buy,
                start_at: order.start_at,
                last_at: order.last_at,
                start_price: order.start_price,
                end_price: order.end_price,
                qty: order.qty,
                usd: order.usd,
                prints: order.fills.max(1),
                wallet: order.wallet.clone(),
            },
        );
        flushed
    }

    pub(crate) fn flush_expired(&mut self, now: i64) -> Vec<WhaleEventRow> {
        let expired_keys: Vec<(String, bool)> = self
            .open
            .iter()
            .filter_map(|(k, w)| ((now - w.last_at) > SWEEP_WINDOW_MS || (now - w.start_at) > SWEEP_MAX_WINDOW_MS).then(|| k.clone()))
            .collect();
        let mut out = Vec::new();
        for k in expired_keys {
            if let Some(ev) = self.open.remove(&k).and_then(|w| w.into_event(self.min_usd)) {
                out.push(ev);
            }
        }
        out
    }

    pub(crate) fn flush_all(&mut self) -> Vec<WhaleEventRow> {
        self.open.drain().filter_map(|(_, w)| w.into_event(self.min_usd)).collect()
    }
}

// ---------------------------------------------------------------- Server-side L2 Book Wall / Absorption / Spoof Tracker

const WALL_COALESCE_TOL: f64 = 0.15;
const WALL_MOVE_BINS: i64 = 3;
const WALL_SPOOF_MIN_MS: i64 = 3_000;
const WALL_SPOOF_MAX_MS: i64 = 30_000;
const WALL_SPOOF_CLEAR_BP: f64 = 0.0004;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveWallSnapshot {
    pub coin: &'static str,
    pub market: &'static str,
    pub side: &'static str,
    pub price: f64,
    pub usd: f64,
    pub peak_usd: f64,
    pub filled_usd: f64,
    pub dwell_s: i64,
    pub moved_bins: i64,
    pub status: &'static str,
}

#[derive(Clone, Debug)]
struct TrackedWall {
    is_bid: bool,
    price: f64,
    qty: f64,
    peak_usd: f64,
    last_usd: f64,
    coalesced_usd: f64,
    filled_usd: f64,
    first_seen: i64,
    last_seen: i64,
    mid_lo: f64,
    mid_hi: f64,
    moved_bins: i64,
    status: &'static str,
    emitted_wall: bool,
    emitted_absorb: bool,
}

pub(crate) struct BookWallTracker {
    coin: &'static str,
    market: &'static str,
    min_wall_usd: f64,
    bucket_step: f64,
    tracked: HashMap<(bool, i64), TrackedWall>,
    prev_buckets: HashMap<(bool, i64), f64>,
    cooldown: HashMap<(bool, i64), i64>,
}

impl BookWallTracker {
    pub(crate) fn new(coin: &'static str, market: &'static str, min_wall_usd: f64, bucket_step: f64) -> Self {
        Self {
            coin,
            market,
            min_wall_usd,
            bucket_step,
            tracked: HashMap::new(),
            prev_buckets: HashMap::new(),
            cooldown: HashMap::new(),
        }
    }

    pub(crate) fn reset(&mut self) {
        self.tracked.clear();
        self.prev_buckets.clear();
    }

    pub(crate) fn active_walls(&self, now: i64) -> Vec<ActiveWallSnapshot> {
        let mut out: Vec<ActiveWallSnapshot> = self
            .tracked
            .values()
            .filter(|w| w.last_usd >= self.min_wall_usd * 0.5 && now - w.first_seen >= 3_000)
            .map(|w| ActiveWallSnapshot {
                coin: self.coin,
                market: self.market,
                side: if w.is_bid { "buy" } else { "sell" },
                price: w.price,
                usd: w.last_usd,
                peak_usd: w.peak_usd,
                filled_usd: w.filled_usd,
                dwell_s: ((now - w.first_seen) / 1_000).max(0),
                moved_bins: w.moved_bins,
                status: w.status,
            })
            .collect();
        out.sort_by(|a, b| b.usd.total_cmp(&a.usd));
        out.truncate(12);
        out
    }

    pub(crate) fn note_trade(&mut self, price: f64, usd: f64, buy: bool) {
        if !(price.is_finite() && price > 0.0 && usd.is_finite() && usd > 0.0) {
            return;
        }
        // Taker sell hits resting bids; taker buy hits resting asks.
        let target_is_bid = !buy;
        let step = self.bucket_step;
        let nearest = self
            .tracked
            .iter()
            .filter_map(|(&key, w)| {
                if w.is_bid != target_is_bid {
                    return None;
                }
                let touches = if target_is_bid {
                    price <= w.price + step * 0.5 && price >= w.price - step * 1.5
                } else {
                    price >= w.price - step * 0.5 && price <= w.price + step * 1.5
                };
                touches.then(|| (key, (w.price - price).abs()))
            })
            .min_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        if let Some((key, _)) = nearest {
            if let Some(w) = self.tracked.get_mut(&key) {
                w.filled_usd += usd;
            }
        }
    }

    pub(crate) fn sample(&mut self, bids: &BTreeMap<i64, f64>, asks: &BTreeMap<i64, f64>, mid: f64, now: i64) -> Vec<WhaleEventRow> {
        if !(mid.is_finite() && mid > 0.0) {
            return Vec::new();
        }
        let lo = mid * 0.985;
        let hi = mid * 1.015;
        let mut buckets: HashMap<(bool, i64), (f64, f64, f64)> = HashMap::new(); // (usd, qty, weighted_price_num)
        for (is_bid, side) in [(true, bids), (false, asks)] {
            for (&cents, &qty) in side {
                let price = cents as f64 / 100.0;
                if price < lo || price > hi || qty <= 0.0 {
                    continue;
                }
                let usd = price * qty;
                let bucket = (price / self.bucket_step).round() as i64;
                let entry = buckets.entry((is_bid, bucket)).or_insert((0.0, 0.0, 0.0));
                entry.0 += usd;
                entry.1 += qty;
                entry.2 += price * usd;
            }
        }
        if buckets.is_empty() {
            return Vec::new();
        }
        let mut sizes: Vec<f64> = buckets.values().map(|(usd, _, _)| *usd).collect();
        sizes.sort_by(|a, b| a.total_cmp(b));
        let median = sizes[sizes.len() / 2];
        let wall_cutoff = self.min_wall_usd.max(median * 5.0);

        let mut events = Vec::new();
        let mut active_keys: HashSet<(bool, i64)> = HashSet::new();
        let (coin, market, bucket_step) = (self.coin, self.market, self.bucket_step);

        // Update mark excursion bounds on every existing wall so move/spoof checks know
        // whether price ever approached or crossed the wall.
        for w in self.tracked.values_mut() {
            w.mid_lo = w.mid_lo.min(mid);
            w.mid_hi = w.mid_hi.max(mid);
        }

        for (&(is_bid, bucket), &(usd, qty, wp)) in &buckets {
            let price = if usd > 0.0 { wp / usd } else { bucket as f64 * bucket_step };
            if usd >= wall_cutoff {
                active_keys.insert((is_bid, bucket));
                let entry = self.tracked.entry((is_bid, bucket)).or_insert(TrackedWall {
                    is_bid,
                    price,
                    qty,
                    peak_usd: usd,
                    last_usd: usd,
                    coalesced_usd: usd,
                    filled_usd: 0.0,
                    first_seen: now,
                    last_seen: now,
                    mid_lo: mid,
                    mid_hi: mid,
                    moved_bins: 0,
                    status: "standing",
                    emitted_wall: false,
                    emitted_absorb: false,
                });
                entry.price = price;
                entry.qty = qty;
                // RLE ±15% similarity coalescing smooths HFT size flicker without losing peak tracking.
                let rel = ((usd - entry.coalesced_usd) / entry.coalesced_usd.max(1.0)).abs();
                entry.coalesced_usd = if rel <= WALL_COALESCE_TOL {
                    entry.coalesced_usd * 0.75 + usd * 0.25
                } else {
                    usd
                };
                entry.last_usd = usd;
                entry.last_seen = now;
                // Step-down guard: peak only increases while standing above cutoff so gradual dismantling still registers.
                if usd > entry.peak_usd {
                    entry.peak_usd = usd;
                }
                if !entry.emitted_wall && now - entry.first_seen >= 5_000 {
                    let cooled = self.cooldown.get(&(is_bid, bucket)).is_none_or(|&t| now - t >= 90_000);
                    if cooled {
                        entry.emitted_wall = true;
                        self.cooldown.insert((is_bid, bucket), now);
                        let secs = ((now - entry.first_seen) / 1000).max(5);
                        events.push(build_book_event(
                            coin,
                            market,
                            bucket_step,
                            "wall",
                            is_bid,
                            entry.price,
                            entry.qty,
                            entry.last_usd,
                            now,
                            format!("Resting {} wall (${}, {}s)", if is_bid { "bid" } else { "ask" }, format_turnover(entry.last_usd), secs),
                        ));
                    }
                }
                if !entry.emitted_absorb && entry.peak_usd >= self.min_wall_usd && entry.filled_usd >= entry.peak_usd * 0.60 {
                    entry.emitted_absorb = true;
                    let pct = ((entry.filled_usd / entry.peak_usd) * 100.0).min(100.0).round() as i32;
                    events.push(build_book_event(
                        coin,
                        market,
                        bucket_step,
                        "absorption",
                        is_bid,
                        entry.price,
                        entry.filled_usd / entry.price.max(1e-9),
                        entry.filled_usd,
                        now,
                        format!("Absorbed {}% of ${} {} wall", pct, format_turnover(entry.peak_usd), if is_bid { "bid" } else { "ask" }),
                    ));
                }
            } else if let Some(existing) = self.tracked.get_mut(&(is_bid, bucket)) {
                if usd >= existing.peak_usd * 0.30 {
                    existing.last_usd = usd;
                    existing.last_seen = now;
                    active_keys.insert((is_bid, bucket));
                }
            }
        }

        // Resolve disappeared walls: disambiguate Moved (adjacent ±3 bins) vs Absorbed vs Spoof (>4 bp clearance).
        let gone_keys: Vec<(bool, i64)> = self
            .tracked
            .keys()
            .copied()
            .filter(|k| !active_keys.contains(k))
            .collect();
        let mut claimed_move_dst: HashSet<(bool, i64)> = HashSet::new();
        for key in gone_keys {
            let Some(w) = self.tracked.remove(&key) else { continue };
            let (is_bid, old_bucket) = key;

            // 1. Check adjacent ±3 bins for a matching fresh size gain (WallWatch move disambiguation).
            let mut moved_to: Option<(i64, f64)> = None;
            for delta in -WALL_MOVE_BINS..=WALL_MOVE_BINS {
                if delta == 0 {
                    continue;
                }
                let dst_key = (is_bid, old_bucket + delta);
                if !active_keys.contains(&dst_key) || claimed_move_dst.contains(&dst_key) {
                    continue;
                }
                let Some(&(dst_usd, _, _)) = buckets.get(&dst_key) else { continue };
                let prev_dst = self.prev_buckets.get(&dst_key).copied().unwrap_or(0.0);
                let fresh_gain = dst_usd - prev_dst;
                if dst_usd >= w.peak_usd * 0.30 && fresh_gain >= w.last_usd * 0.60 {
                    if moved_to.is_none_or(|(best_d, best_g)| delta.abs() < best_d.abs() || (delta.abs() == best_d.abs() && fresh_gain > best_g)) {
                        moved_to = Some((delta, fresh_gain));
                    }
                }
            }
            if let Some((delta, _)) = moved_to {
                let dst_key = (is_bid, old_bucket + delta);
                claimed_move_dst.insert(dst_key);
                if let Some(dst) = self.tracked.get_mut(&dst_key) {
                    dst.first_seen = dst.first_seen.min(w.first_seen);
                    dst.filled_usd += w.filled_usd;
                    dst.peak_usd = dst.peak_usd.max(w.peak_usd);
                    dst.mid_lo = dst.mid_lo.min(w.mid_lo);
                    dst.mid_hi = dst.mid_hi.max(w.mid_hi);
                    dst.moved_bins = w.moved_bins + delta;
                    dst.status = if delta > 0 { "moved_up" } else { "moved_down" };
                    dst.emitted_absorb = dst.emitted_absorb || w.emitted_absorb;
                    let cooled = self.cooldown.get(&dst_key).is_none_or(|&t| now - t >= 90_000);
                    if cooled && dst.last_usd >= self.min_wall_usd {
                        dst.emitted_wall = true;
                        self.cooldown.insert(dst_key, now);
                        let secs = ((now - dst.first_seen) / 1000).max(1);
                        let shift = delta as f64 * bucket_step;
                        events.push(build_book_event(
                            coin,
                            market,
                            bucket_step,
                            "wall",
                            is_bid,
                            dst.price,
                            dst.qty,
                            dst.last_usd,
                            now,
                            format!(
                                "Moved {}{} {} wall (${}, {}s)",
                                if shift > 0.0 { "+" } else { "-" },
                                format_price(shift.abs(), None),
                                if is_bid { "bid" } else { "ask" },
                                format_turnover(dst.last_usd),
                                secs,
                            ),
                        ));
                    } else {
                        dst.emitted_wall = dst.emitted_wall || w.emitted_wall;
                    }
                }
                continue;
            }

            let lived_ms = (now - w.first_seen).max(1);
            let fill_ratio = w.filled_usd / w.peak_usd.max(1.0);
            if !w.emitted_absorb && w.peak_usd >= self.min_wall_usd && fill_ratio >= 0.45 {
                let pct = (fill_ratio * 100.0).min(100.0).round() as i32;
                events.push(build_book_event(
                    coin,
                    market,
                    bucket_step,
                    "absorption",
                    w.is_bid,
                    w.price,
                    w.filled_usd / w.price.max(1e-9),
                    w.filled_usd.max(w.peak_usd * fill_ratio),
                    now,
                    format!("Absorbed {}% of ${} {} wall", pct, format_turnover(w.peak_usd), if w.is_bid { "bid" } else { "ask" }),
                ));
            } else if (WALL_SPOOF_MIN_MS..=WALL_SPOOF_MAX_MS).contains(&lived_ms)
                && fill_ratio < 0.15
                && w.peak_usd >= self.min_wall_usd
            {
                // Require mark price to have stayed at least 4 bp clear of the wall's bin edges
                // so late trade-delivery fills never misclassify as spoofs.
                let bin_center = old_bucket as f64 * bucket_step;
                let bin_lo = bin_center - bucket_step * 0.5;
                let bin_hi = bin_center + bucket_step * 0.5;
                let margin = w.price * WALL_SPOOF_CLEAR_BP;
                let stayed_clear = w.mid_hi < bin_lo - margin || w.mid_lo > bin_hi + margin;
                if stayed_clear {
                    let secs = (lived_ms as f64 / 1000.0).max(0.5);
                    events.push(build_book_event(
                        coin,
                        market,
                        bucket_step,
                        "spoof",
                        w.is_bid,
                        w.price,
                        w.qty,
                        w.peak_usd,
                        now,
                        format!(
                            "Pulled ${} {} wall in {:.1}s ({}% filled)",
                            format_turnover(w.peak_usd),
                            if w.is_bid { "bid" } else { "ask" },
                            secs,
                            (fill_ratio * 100.0).round() as i32
                        ),
                    ));
                }
            }
        }

        // Snapshot current bucket USD values for next tick's fresh-gain move detection.
        self.prev_buckets.clear();
        for (&k, &(usd, _, _)) in &buckets {
            self.prev_buckets.insert(k, usd);
        }

        // Bound cooldown map.
        if self.cooldown.len() > 256 {
            self.cooldown.retain(|_, t| now - *t < 300_000);
        }
        events
    }
}

#[allow(clippy::too_many_arguments)]
fn build_book_event(
    coin: &'static str,
    market: &'static str,
    bucket_step: f64,
    kind: &str,
    is_bid: bool,
    price: f64,
    qty: f64,
    usd: f64,
    at: i64,
    label: String,
) -> WhaleEventRow {
    let side = if is_bid { "buy" } else { "sell" };
    let id = format!("bk:{}:{}:{}:{}:{}", kind, market, side, (price / bucket_step).round() as i64, at / 1000);
    WhaleEventRow {
        id,
        at,
        coin: coin.to_string(),
        market: market.to_string(),
        venue: "binance-perp".to_string(),
        market_kind: "perp".to_string(),
        kind: kind.to_string(),
        side: side.to_string(),
        price,
        end_price: None,
        qty,
        usd,
        prints: None,
        label: Some(label),
        wallet: None,
    }
}

// ---------------------------------------------------------------- Telegram Cooldown Gate

#[derive(Default)]
pub(crate) struct TelegramGate {
    last_sent: HashMap<(String, String), i64>,
}

impl TelegramGate {
    pub(crate) fn recipients(&mut self, watches: &[WhaleWatch], ev: &WhaleEventRow, now: i64) -> Vec<String> {
        let mut out = Vec::new();
        for w in watches {
            if !w.notify || w.coin != ev.coin {
                continue;
            }
            let effective_floor = w.threshold_usd.max(TELEGRAM_MIN_THRESHOLD);
            if ev.usd < effective_floor {
                continue;
            }
            let key = (w.owner.clone(), w.coin.clone());
            if self.last_sent.get(&key).is_some_and(|&t| now - t < TELEGRAM_COOLDOWN_MS) {
                continue;
            }
            self.last_sent.insert(key, now);
            out.push(w.owner.clone());
        }
        if self.last_sent.len() > 2_048 {
            self.last_sent.retain(|_, t| now - *t < TELEGRAM_COOLDOWN_MS * 4);
        }
        out
    }
}

pub fn whale_telegram_text(ev: &WhaleEventRow, offset: i32) -> String {
    let icon = if ev.side == "buy" { "🟢" } else { "🔴" };
    let side = if ev.side == "buy" { "BUY" } else { "SELL" };
    let kind = ev.kind.to_ascii_uppercase();
    let detail = ev.label.as_deref().map(|l| format!("\n{l}")).unwrap_or_default();
    format!(
        "{icon} Whale {kind} · {} ${} {side}\n{} @ {} — {}{detail}",
        ev.coin,
        format_turnover(ev.usd),
        ev.venue,
        format_price(ev.price, None),
        telegram::stamp(ev.at, offset),
    )
}

// ---------------------------------------------------------------- Whales Service

pub struct Whales {
    pool: deadpool_postgres::Pool,
    catalog: Arc<Catalog>,
    hub: Arc<TradeHub>,
    flow: Option<Arc<Flow>>,
    telegram: Option<Arc<Telegram>>,
    orders: Mutex<OrderBuilder>,
    sweeps: Mutex<SweepAggregator>,
    coincidences: Mutex<CrossVenueCoincidenceTracker>,
    repeats: Mutex<RepeatBurstTracker>,
    slicers: Mutex<SlicerDetector>,
    absorption: Mutex<PassiveAbsorptionDetector>,
    flow_ctx: Mutex<SizeFlowTracker>,
    depth_ctx: Mutex<DepthContextTracker>,
    books: Mutex<HashMap<&'static str, BookWallTracker>>,
    wall_sweep_cooldowns: Mutex<HashMap<(String, bool, i64), i64>>,
    pending: Mutex<Vec<WhaleEventRow>>,
    watches: Mutex<Vec<WhaleWatch>>,
    watched_coins: Mutex<Vec<String>>,
    tg_gate: Mutex<TelegramGate>,
    tg_tx: Option<mpsc::Sender<WhaleEventRow>>,
    wallet_watches: OnceLock<Arc<crate::whale_wallet_watch::WalletWatches>>,
    pub live: broadcast::Sender<WhaleEventRow>,
    answers: Mutex<HashMap<String, Answer>>,
    inflight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    market_sync: tokio::sync::Mutex<()>,
}

impl Whales {
    pub fn start(
        pool: deadpool_postgres::Pool,
        doh: Arc<Doh>,
        catalog: Arc<Catalog>,
        hub: Arc<TradeHub>,
        flow: Option<Arc<Flow>>,
        liquidations: Option<Arc<liquidations::Collector>>,
        telegram: Option<Arc<Telegram>>,
    ) -> Arc<Self> {
        let mut books = HashMap::new();
        for spec in &BOOK_SPECS {
            books.insert(spec.market, BookWallTracker::new(spec.coin, spec.market, spec.min_wall_usd, spec.bucket_step));
        }
        let (tg_tx, tg_rx) = if telegram.is_some() {
            let (tx, rx) = mpsc::channel(512);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let it = Arc::new(Self {
            pool,
            catalog,
            hub: hub.clone(),
            flow,
            telegram,
            orders: Mutex::new(OrderBuilder::default()),
            sweeps: Mutex::new(SweepAggregator::new(CAPTURE_MIN_USD)),
            coincidences: Mutex::new(CrossVenueCoincidenceTracker::default()),
            repeats: Mutex::new(RepeatBurstTracker::default()),
            slicers: Mutex::new(SlicerDetector::default()),
            absorption: Mutex::new(PassiveAbsorptionDetector::default()),
            flow_ctx: Mutex::new(SizeFlowTracker::default()),
            depth_ctx: Mutex::new(DepthContextTracker::default()),
            books: Mutex::new(books),
            wall_sweep_cooldowns: Mutex::new(HashMap::new()),
            pending: Mutex::new(Vec::new()),
            watches: Mutex::new(Vec::new()),
            watched_coins: Mutex::new(DEFAULT_COINS.iter().map(|s| (*s).to_string()).collect()),
            tg_gate: Mutex::new(TelegramGate::default()),
            tg_tx,
            wallet_watches: OnceLock::new(),
            live: broadcast::channel(1_024).0,
            answers: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            market_sync: tokio::sync::Mutex::new(()),
        });

        // Subscribe synchronously to the shared multiplexed TradeHub.
        let listener = it.clone();
        hub.register(
            "whales",
            Arc::new(move |t: &NormalizedTrade| {
                // `whale_dex` owns Lighter whale events (trades + liquidations with `lighter#<id>`
                // account attribution), so skip Lighter here to prevent 2x/3x duplicates.
                if t.venue == Venue::LighterPerp {
                    return;
                }
                if let Ok(mut books) = listener.books.lock() {
                    if let Some(tracker) = books.get_mut(t.market.as_str()) {
                        tracker.note_trade(t.price, t.usd, t.buy);
                    }
                }
                let local_now = now_ms();
                if let Ok(mut abs) = listener.absorption.lock() {
                    abs.push(t, local_now);
                }
                let closed_order = listener.orders.lock().ok().and_then(|mut b| b.push(t, local_now));
                if let Some(order) = closed_order {
                    listener.handle_order(order);
                }
            }),
        );

        // Background tasks: sweep expiry, batched writer + sync + trim, liquidations, Binance books, Telegram alerts.
        tokio::spawn(sweep_flusher(it.clone()));
        tokio::spawn(writer_loop(it.clone()));
        if let Some(liq) = liquidations {
            tokio::spawn(liq_listener(it.clone(), liq));
        }
        tokio::spawn(binance_books_loop(it.clone(), doh));
        tokio::spawn(seed_depth_history(it.clone()));
        if let Some(rx) = tg_rx {
            tokio::spawn(telegram_loop(it.clone(), rx));
        }
        tracing::info!("server whale watcher started");
        it
    }

    pub fn attach_wallet_watches(&self, ww: Arc<crate::whale_wallet_watch::WalletWatches>) {
        let _ = self.wallet_watches.set(ww);
    }

    fn emit(&self, ev: WhaleEventRow) {
        // Detect Wall-Sweep Collision: when an aggressive whale sweep/print (>= $200K) hits within
        // 15bp of an opposite-side resting L2 wall (>= $500K), emit a high-signal absorption alert.
        // Exclude delayed 3s Hyperliquid position-poll diffs (`hlp:*`), which are not live orderbook sweeps.
        let collision = if (ev.kind == "sweep" || ev.kind == "print")
            && !ev.id.starts_with("hlp:")
            && ev.usd >= WALL_SWEEP_MIN_USD
        {
            let now = ev.at;
            let walls: Vec<ActiveWallSnapshot> = self
                .books
                .lock()
                .map(|books| {
                    books
                        .values()
                        .filter(|t| t.coin == ev.coin)
                        .flat_map(|t| t.active_walls(now))
                        .collect()
                })
                .unwrap_or_default();
            if walls.is_empty() {
                None
            } else {
                self.wall_sweep_cooldowns
                    .lock()
                    .ok()
                    .and_then(|mut cd| detect_wall_sweep_collision(&ev, &walls, &mut cd, now))
            }
        } else {
            None
        };

        self.emit_direct(ev);
        if let Some(hit) = collision {
            self.emit_direct(hit);
        }
    }

    fn emit_direct(&self, ev: WhaleEventRow) {
        let _ = self.live.send(ev.clone());
        if let Some(tx) = &self.tg_tx {
            let _ = tx.try_send(ev.clone());
        }
        if let Some(ww) = self.wallet_watches.get() {
            ww.on_event(&ev);
        }
        if let Ok(mut q) = self.pending.lock() {
            if q.len() < MAX_PENDING_ROWS {
                q.push(ev);
            }
        }
    }

    /// Expose a shared callback for external Track 2 whale watchers (on-chain, DEX, Hyperliquid)
    /// to emit normalized `WhaleEventRow`s into the live stream, Telegram alerts, and batched DB writer.
    pub fn emitter(self: &Arc<Self>) -> Arc<dyn Fn(WhaleEventRow) + Send + Sync> {
        let it = self.clone();
        Arc::new(move |ev: WhaleEventRow| it.emit(ev))
    }

    pub fn tracked_coins(&self) -> Vec<String> {
        self.watched_coins.lock().map(|c| c.clone()).unwrap_or_default()
    }

    pub fn latest_price(&self, coin: &str, now: i64) -> Option<f64> {
        self.depth_ctx
            .lock()
            .ok()
            .and_then(|d| d.snapshot(coin).map(|s| s.mid))
            .or_else(|| self.flow_ctx.lock().ok().and_then(|f| f.snapshot(coin, 15, now, None).price))
            .filter(|p| p.is_finite() && *p > 0.0)
    }

    fn handle_order(&self, order: MarketOrder) {
        if let Ok(mut f) = self.flow_ctx.lock() {
            f.push_order(&order);
        }
        if let Ok(mut s) = self.slicers.lock() {
            s.push(&order);
        }
        if let Some(ev) = self.repeats.lock().ok().and_then(|mut r| r.push(&order)) {
            self.emit(ev);
        }
        if let Some(ev) = self.coincidences.lock().ok().and_then(|mut c| c.push(&order)) {
            self.emit(ev);
        }
        if order.exact_key {
            if let Some(ev) = market_order_to_event(&order, CAPTURE_MIN_USD) {
                self.emit(ev);
            }
        } else if let Some(ev) = self.sweeps.lock().ok().and_then(|mut s| s.push_order(&order)) {
            self.emit(ev);
        }
    }

    pub fn signals_snapshot(&self, coin: Option<&str>) -> Value {
        let now = now_ms();
        let slicers = self.slicers.lock().map(|s| s.active(coin, now)).unwrap_or_default();
        let coincidences = self.coincidences.lock().map(|c| c.recent(coin, now)).unwrap_or_default();
        let icebergs = self.absorption.lock().map(|a| a.recent(coin, now)).unwrap_or_default();
        let mut walls: Vec<ActiveWallSnapshot> = self
            .books
            .lock()
            .map(|books| {
                books
                    .values()
                    .filter(|t| coin.is_none_or(|c| t.coin == c))
                    .flat_map(|t| t.active_walls(now))
                    .collect()
            })
            .unwrap_or_default();
        walls.sort_by(|a, b| b.usd.total_cmp(&a.usd));
        json!({
            "now": now,
            "coin": coin,
            "slicers": slicers,
            "coincidences": coincidences,
            "icebergs": icebergs,
            "walls": walls,
        })
    }

    /// Snapshot active standing L2 walls for one coin across all tracked orderbook venues.
    pub fn active_walls_for_coin(&self, coin: &str, now: i64) -> Vec<ActiveWallSnapshot> {
        self.books
            .lock()
            .map(|books| {
                books
                    .values()
                    .filter(|t| t.coin == coin)
                    .flat_map(|t| t.active_walls(now))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Build the Step-2 LLM-ready microstructure context snapshot for one coin & window:
    /// Whale Buy/Sell VWAP (window + UTC session), size-tiered Spot-vs-Perp CVD with non-zero
    /// z-scores, minute-by-minute NL/NS OI attribution, and ±X% depth / LT percentiles.
    pub async fn build_context(&self, pool: &deadpool_postgres::Pool, coin: &str, window_min: i64) -> Value {
        let now = now_ms();
        let w_min = window_min.clamp(1, 1_440);
        let utc_day_start = now.div_euclid(86_400_000) * 86_400_000;
        let earliest = self.flow_ctx.lock().ok().and_then(|f| f.earliest_minute(coin)).unwrap_or(now);
        let db_session = query_session_whale_vwap_seed(pool, coin, utc_day_start, earliest).await;

        let (flow, live_deltas, live_prices, last_price) = self
            .flow_ctx
            .lock()
            .map(|f| {
                let since_ms = (now.div_euclid(60_000) - w_min - 1) * 60_000;
                let (deltas, prices) = f.live_perp_minutes(coin, since_ms);
                let px = f.last_price(coin);
                let snap = f.snapshot(coin, w_min, now, db_session);
                (snap, deltas, prices, px)
            })
            .unwrap_or_else(|_| {
                let empty = SizeFlowTracker::default();
                (empty.snapshot(coin, w_min, now, db_session), HashMap::new(), HashMap::new(), None)
            });

        let nlns = query_nlns(pool, coin, w_min, now, live_deltas, live_prices, last_price).await;
        let depth = self.depth_ctx.lock().ok().and_then(|d| d.snapshot(coin));
        json!({
            "now": now,
            "coin": coin,
            "windowMin": w_min,
            "flow": flow,
            "nlns": nlns,
            "depth": depth,
        })
    }

    /// Flush all buffered orders, sweeps, absorption bursts, and pending DB rows on graceful shutdown.
    pub async fn flush(&self) {
        let closed = self.orders.lock().map(|mut b| b.flush_all()).unwrap_or_default();
        for order in closed {
            self.handle_order(order);
        }
        let swept = self.sweeps.lock().map(|mut s| s.flush_all()).unwrap_or_default();
        let ice = self
            .absorption
            .lock()
            .map(|mut a| a.flush(now_ms() + ABSORB_LATE_MS + 10))
            .unwrap_or_default();
        if !swept.is_empty() || !ice.is_empty() {
            if let Ok(mut q) = self.pending.lock() {
                q.extend(swept);
                q.extend(ice);
            }
        }
        let batch = self.drain_pending();
        if !batch.is_empty() {
            if let Err(e) = write_batch(&self.pool, &batch).await {
                tracing::warn!(error = %e, rows = batch.len(), "flushing whale events on shutdown");
            }
        }
    }

    fn drain_pending(&self) -> Vec<WhaleEventRow> {
        match self.pending.lock() {
            Ok(mut q) => std::mem::take(&mut *q),
            Err(_) => Vec::new(),
        }
    }

    pub(crate) fn cached_answer_ttl(&self, key: &str, ttl: Duration) -> Option<Answer> {
        let answers = self.answers.lock().ok()?;
        answers.get(key).filter(|a| a.at.elapsed() < ttl).cloned()
    }

    fn cached_answer(&self, key: &str) -> Option<Answer> {
        self.cached_answer_ttl(key, QUERY_FRESH)
    }

    pub(crate) fn key_lock(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let Ok(mut map) = self.inflight.lock() else {
            return Arc::new(tokio::sync::Mutex::new(()));
        };
        if map.len() > MAX_CACHE_KEYS {
            map.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        map.entry(key.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
    }

    pub(crate) fn store_answer(&self, key: String, ans: Answer) {
        if let Ok(mut answers) = self.answers.lock() {
            if answers.len() >= MAX_CACHE_KEYS {
                answers.retain(|_, v| v.at.elapsed() < QUERY_FRESH);
                if answers.len() >= MAX_CACHE_KEYS {
                    if let Some(oldest) = answers.iter().min_by_key(|(_, v)| v.at).map(|(k, _)| k.clone()) {
                        answers.remove(&oldest);
                    }
                }
            }
            answers.insert(key, ans);
        }
    }

    pub(crate) async fn refresh_watches(&self) -> Vec<String> {
        if let Ok(client) = self.pool.get().await {
            let sql = if self.telegram.is_some() {
                "SELECT DISTINCT w.owner, w.coin, w.threshold_usd, w.notify
                 FROM whale_watch w
                 JOIN telegram_chat tc ON tc.owner = w.owner
                 WHERE w.notify = TRUE"
            } else {
                "SELECT owner, coin, threshold_usd, notify
                 FROM whale_watch
                 WHERE notify = TRUE"
            };
            if let Ok(rows) = client.query(sql, &[]).await {
                let parsed: Vec<WhaleWatch> = rows
                    .iter()
                    .map(|r| WhaleWatch {
                        owner: r.get(0),
                        coin: r.get(1),
                        threshold_usd: r.get(2),
                        notify: r.get(3),
                    })
                    .collect();
                if let Ok(mut w) = self.watches.lock() {
                    *w = parsed;
                }
            }
        }
        let flow_coins = self.flow.as_ref().map(|f| f.followed_coins()).unwrap_or_default();
        let watches = self.watches.lock().map(|w| w.clone()).unwrap_or_default();
        let coins = select_watched_coins(&flow_coins, &watches, MAX_WATCHED_COINS);
        if let Ok(mut held) = self.watched_coins.lock() {
            *held = coins.clone();
        }
        coins
    }

    pub(crate) async fn sync_markets(&self) {
        let _guard = self.market_sync.lock().await;
        let coins = self.tracked_coins();
        let markets = self.catalog.markets_for_coins(&coins).await;
        if !markets.is_empty() {
            self.hub.set_markets("whales", markets);
        }
    }

    async fn reload_watches_and_markets(&self) {
        self.refresh_watches().await;
        self.sync_markets().await;
    }
}

/// Choose up to `max_coins` tracked coins: `DEFAULT_COINS`, then active
/// Telegram-watched coins ranked by distinct watcher popularity
/// (`COUNT(DISTINCT owner) DESC`, tie-broken alphabetically), then any
/// remaining slots from `flow_coins`.
fn select_watched_coins(flow_coins: &[String], watches: &[WhaleWatch], max_coins: usize) -> Vec<String> {
    let mut coins: Vec<String> = DEFAULT_COINS.iter().map(|c| (*c).to_string()).take(max_coins).collect();
    let mut watchers_by_coin: HashMap<&str, HashSet<&str>> = HashMap::new();
    for w in watches.iter().filter(|w| w.notify) {
        watchers_by_coin.entry(w.coin.as_str()).or_default().insert(w.owner.as_str());
    }
    let mut ranked: Vec<(&str, usize)> = watchers_by_coin.into_iter().map(|(c, owners)| (c, owners.len())).collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    for (coin, _) in ranked {
        if coins.len() >= max_coins {
            return coins;
        }
        if !coins.iter().any(|c| c == coin) {
            coins.push(coin.to_string());
        }
    }
    for c in flow_coins {
        if coins.len() >= max_coins {
            break;
        }
        if !coins.contains(c) {
            coins.push(c.clone());
        }
    }
    coins
}

async fn sweep_flusher(it: Arc<Whales>) {
    let mut tick = tokio::time::interval(SWEEP_TICK);
    let mut last_slicer_eval = Instant::now();
    loop {
        tick.tick().await;
        let now = now_ms();
        let closed_orders = it.orders.lock().map(|mut b| b.flush_expired(now)).unwrap_or_default();
        for order in closed_orders {
            it.handle_order(order);
        }
        let flushed = it.sweeps.lock().map(|mut s| s.flush_expired(now)).unwrap_or_default();
        for ev in flushed {
            it.emit(ev);
        }
        let icebergs = it.absorption.lock().map(|mut a| a.flush(now)).unwrap_or_default();
        for ev in icebergs {
            it.emit(ev);
        }
        if last_slicer_eval.elapsed() >= Duration::from_secs(60) {
            last_slicer_eval = Instant::now();
            let slicers = it.slicers.lock().map(|mut s| s.evaluate(now)).unwrap_or_default();
            for ev in slicers {
                it.emit(ev);
            }
        }
    }
}

async fn writer_loop(it: Arc<Whales>) {
    // Wait briefly so initial catalogue fetch can warm up, then sync immediately.
    sleep(Duration::from_secs(2)).await;
    it.reload_watches_and_markets().await;

    let mut synced = Instant::now();
    let mut trimmed = Instant::now();
    let mut tick = tokio::time::interval(WRITE_FLUSH);
    loop {
        tick.tick().await;
        let batch = it.drain_pending();
        if !batch.is_empty() {
            if let Err(e) = write_batch(&it.pool, &batch).await {
                tracing::warn!(error = %e, rows = batch.len(), "writing whale events");
            }
        }
        if synced.elapsed() >= SYNC_INTERVAL {
            synced = Instant::now();
            it.reload_watches_and_markets().await;
        }
        if trimmed.elapsed() >= TRIM_INTERVAL {
            trimmed = Instant::now();
            if let Err(e) = trim_old(&it.pool).await {
                tracing::warn!(error = %e, "trimming whale events");
            }
        }
    }
}

async fn write_batch(pool: &deadpool_postgres::Pool, rows: &[WhaleEventRow]) -> anyhow::Result<()> {
    let client = pool.get().await?;
    let keys: Vec<&str> = rows.iter().map(|r| r.id.as_str()).collect();
    let coins: Vec<&str> = rows.iter().map(|r| r.coin.as_str()).collect();
    let markets: Vec<&str> = rows.iter().map(|r| r.market.as_str()).collect();
    let venues: Vec<&str> = rows.iter().map(|r| r.venue.as_str()).collect();
    let mkinds: Vec<&str> = rows.iter().map(|r| r.market_kind.as_str()).collect();
    let kinds: Vec<&str> = rows.iter().map(|r| r.kind.as_str()).collect();
    let sides: Vec<&str> = rows.iter().map(|r| r.side.as_str()).collect();
    let ats: Vec<i64> = rows.iter().map(|r| r.at).collect();
    let prices: Vec<f64> = rows.iter().map(|r| r.price).collect();
    let end_prices: Vec<Option<f64>> = rows.iter().map(|r| r.end_price).collect();
    let qtys: Vec<f64> = rows.iter().map(|r| r.qty).collect();
    let usds: Vec<f64> = rows.iter().map(|r| r.usd).collect();
    let prints: Vec<i32> = rows.iter().map(|r| r.prints.unwrap_or(1)).collect();
    let labels: Vec<Option<&str>> = rows.iter().map(|r| r.label.as_deref()).collect();
    let wallets: Vec<Option<&str>> = rows.iter().map(|r| r.wallet.as_deref()).collect();

    client
        .execute(
            "INSERT INTO whale_event (event_key, coin, market, venue, market_kind, kind, side, at, price, end_price, qty, usd, prints, label, wallet)
             SELECT * FROM UNNEST(
                 $1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[],
                 $8::bigint[], $9::double precision[], $10::double precision[], $11::double precision[],
                 $12::double precision[], $13::integer[], $14::text[], $15::text[]
             )
             ON CONFLICT (event_key) DO NOTHING",
            &[&keys, &coins, &markets, &venues, &mkinds, &kinds, &sides, &ats, &prices, &end_prices, &qtys, &usds, &prints, &labels, &wallets],
        )
        .await?;
    Ok(())
}

async fn trim_old(pool: &deadpool_postgres::Pool) -> anyhow::Result<()> {
    let client = pool.get().await?;
    let cutoff = now_ms() - KEPT_MS;
    let gone = client.execute("DELETE FROM whale_event WHERE at < $1", &[&cutoff]).await?;
    if gone > 0 {
        tracing::debug!(rows = gone, "trimmed whale events older than 7d");
    }
    Ok(())
}

fn fallback_liq_market(venue: &str, coin: &str, ticker: &str) -> String {
    if matches!(venue, "hyperliquid-perp" | "lighter-perp" | "kraken-perp" | "deribit-perp" | "bitstamp-perp") {
        format!("{venue}:{coin}USD")
    } else {
        format!("{venue}:{ticker}")
    }
}

async fn liq_listener(it: Arc<Whales>, liq: Arc<liquidations::Collector>) {
    let mut rx = liq.live.subscribe();
    let mut market_cache: HashMap<(&'static str, String), (String, Instant)> = HashMap::new();
    loop {
        match rx.recv().await {
            Ok((ticker, hit)) => {
                // `whale_dex` owns Lighter whale events (trades + liquidations with `lighter#<id>`
                // account attribution), so skip Lighter here to prevent 2x/3x duplicates.
                if hit.venue == "lighter-perp" {
                    continue;
                }
                let usd = hit.price * hit.qty;
                if !(usd.is_finite() && usd >= CAPTURE_MIN_USD) {
                    continue;
                }
                let coin = coin_of_symbol(&ticker);
                let key = (hit.venue, coin.clone());
                let market = match market_cache.get(&key) {
                    Some((cached, at)) if at.elapsed() < LIQ_MARKET_CACHE_TTL => cached.clone(),
                    _ => {
                        let resolved = match it.catalog.resolve_venue_market(hit.venue, &coin).await {
                            Some(m) => m,
                            None => fallback_liq_market(hit.venue, &coin, &ticker),
                        };
                        if market_cache.len() >= 512 {
                            market_cache.retain(|_, (_, at)| at.elapsed() < LIQ_MARKET_CACHE_TTL);
                        }
                        market_cache.insert(key, (resolved.clone(), Instant::now()));
                        resolved
                    }
                };
                let side = if hit.long { "sell" } else { "buy" };
                let id = format!(
                    "liq:{}:{}:{}:{}:{}",
                    hit.venue,
                    ticker,
                    hit.time,
                    if hit.long { 'l' } else { 's' },
                    usd.round() as i64
                );
                it.emit(WhaleEventRow {
                    id,
                    at: hit.time,
                    coin,
                    market,
                    venue: hit.venue.to_string(),
                    market_kind: "perp".to_string(),
                    kind: "liquidation".to_string(),
                    side: side.to_string(),
                    price: hit.price,
                    end_price: None,
                    qty: hit.qty,
                    usd,
                    prints: None,
                    label: Some(if hit.long { "Long liquidated".to_string() } else { "Short liquidated".to_string() }),
                    wallet: None,
                });
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

async fn telegram_loop(it: Arc<Whales>, mut rx: mpsc::Receiver<WhaleEventRow>) {
    let Some(telegram) = it.telegram.clone() else { return };
    while let Some(ev) = rx.recv().await {
        let watches = it.watches.lock().map(|w| w.clone()).unwrap_or_default();
        if watches.is_empty() {
            continue;
        }
        let now = now_ms();
        let owners = it.tg_gate.lock().map(|mut g| g.recipients(&watches, &ev, now)).unwrap_or_default();
        for owner in owners {
            let ev_ref = ev.clone();
            telegram.send_to_owner(&owner, move |offset| whale_telegram_text(&ev_ref, offset)).await;
        }
    }
}

// ---------------------------------------------------------------- Multiplexed Binance Perp L2 Depth (BTC/ETH/SOL only)

async fn seed_depth_history(it: Arc<Whales>) {
    let now = now_ms();
    for spec in &BOOK_SPECS {
        let blocks = load_heatmap_seed(&it.pool, spec.market, now).await;
        if blocks.is_empty() {
            continue;
        }
        let mut total_cols = 0usize;
        if let Ok(mut d) = it.depth_ctx.lock() {
            for (step, cols) in &blocks {
                total_cols += cols.len();
                d.seed_heatmap_columns(spec.coin, spec.market, *step, cols);
            }
        }
        tracing::info!(coin = spec.coin, blocks = blocks.len(), cols = total_cols, "seeded depth context percentile baselines");
    }
}

async fn binance_books_loop(it: Arc<Whales>, doh: Arc<Doh>) {
    let http = reqwest::Client::builder().dns_resolver(doh.resolver()).timeout(Duration::from_secs(15)).build().unwrap_or_default();
    let (mut attempt, mut at) = (0usize, 0usize);
    loop {
        let url = BINANCE_DEPTH_URLS[at % BINANCE_DEPTH_URLS.len()];
        match binance_books_session(&it, &doh, &http, url).await {
            Ok(()) => attempt = 0,
            Err(e) => {
                tracing::warn!(url, error = %e, "whale L2 depth stream lost");
                sleep(Duration::from_secs(RETRY_SECS[attempt.min(RETRY_SECS.len() - 1)])).await;
                attempt += 1;
                at += 1;
            }
        }
    }
}

async fn binance_books_session(it: &Arc<Whales>, doh: &Doh, http: &reqwest::Client, url: &str) -> anyhow::Result<()> {
    // Clear tracked wall state on reconnect so pre-disconnect walls cannot trigger false spoofs.
    if let Ok(mut trackers) = it.books.lock() {
        for tracker in trackers.values_mut() {
            tracker.reset();
        }
    }
    let mut ws = tokio::time::timeout(Duration::from_secs(15), doh.connect_ws(url))
        .await
        .map_err(|_| anyhow::anyhow!("connecting timed out"))??;
    let params: Vec<String> = BOOK_SPECS.iter().map(|s| format!("\"{}@depth@500ms\"", s.symbol.to_ascii_lowercase())).collect();
    ws.send(Message::text(format!("{{\"method\":\"SUBSCRIBE\",\"params\":[{}],\"id\":1}}", params.join(",")))).await?;

    let mut books: HashMap<&'static str, Book> = BOOK_SPECS.iter().map(|s| (s.symbol, Book::default())).collect();
    let mut buffered: HashMap<&'static str, Vec<Value>> = BOOK_SPECS.iter().map(|s| (s.symbol, Vec::new())).collect();

    // Fetch all 3 snapshots once 1.5s after subscribing so buffered deltas overlap cleanly.
    let http_snap = http.clone();
    let mut asking = Some(Box::pin(async move {
        sleep(Duration::from_millis(1_500)).await;
        let mut out: Vec<(&'static str, Value)> = Vec::with_capacity(BOOK_SPECS.len());
        for spec in &BOOK_SPECS {
            let snap_url = format!("https://fapi.binance.com/fapi/v1/depth?symbol={}&limit=1000", spec.symbol);
            let body = http_snap.get(&snap_url).send().await?.error_for_status()?.bytes().await?;
            out.push((spec.symbol, serde_json::from_slice::<Value>(&body)?));
        }
        anyhow::Ok(out)
    }));

    let mut heard = Instant::now();
    let mut sample_tick = tokio::time::interval(Duration::from_secs(1));
    let mut sample_n: u64 = 0;

    loop {
        tokio::select! {
            frame = ws.next() => {
                let Some(frame) = frame else { return Ok(()) };
                heard = Instant::now();
                let text = match frame? {
                    Message::Text(text) => text,
                    Message::Ping(p) => { ws.send(Message::Pong(p)).await?; continue }
                    Message::Close(_) => return Ok(()),
                    _ => continue,
                };
                let Ok(change) = serde_json::from_str::<Value>(&text) else { continue };
                if change.get("e").and_then(Value::as_str) != Some("depthUpdate") {
                    continue;
                }
                let Some(sym) = change.get("s").and_then(Value::as_str) else { continue };
                let Some(book) = books.get_mut(sym) else { continue };
                if book.is_ready() {
                    if !book.change(&change) {
                        anyhow::bail!("L2 depth change gap on {sym}");
                    }
                } else if let Some(buf) = buffered.get_mut(sym) {
                    if buf.len() < 512 {
                        buf.push(change);
                    }
                }
            }
            got = async { asking.as_mut().unwrap().await }, if asking.is_some() => {
                asking = None;
                for (sym, snap) in got? {
                    if let (Some(book), Some(buf)) = (books.get_mut(sym), buffered.get_mut(sym)) {
                        if !book.snapshot(&snap, buf) {
                            anyhow::bail!("L2 snapshot alignment failed for {sym}");
                        }
                        buf.clear();
                    }
                }
                if let Ok(mut trackers) = it.books.lock() {
                    for tracker in trackers.values_mut() {
                        tracker.reset();
                    }
                }
                tracing::info!("whale L2 depth books synced (BTC/ETH/SOL)");
            }
            _ = sample_tick.tick() => {
                let now = now_ms();
                let do_depth = sample_n % 5 == 0;
                sample_n = sample_n.wrapping_add(1);
                for spec in &BOOK_SPECS {
                    let Some(book) = books.get_mut(spec.symbol) else { continue };
                    let Some(mid) = book.mid() else { continue };
                    book.trim_far(mid, 0.05);
                    if do_depth {
                        if let Ok(mut d) = it.depth_ctx.lock() {
                            d.sample_book(spec.coin, spec.market, book.bids(), book.asks(), mid, now);
                        }
                    }
                    let emitted = it
                        .books
                        .lock()
                        .ok()
                        .and_then(|mut map| map.get_mut(spec.market).map(|t| t.sample(book.bids(), book.asks(), mid, now)))
                        .unwrap_or_default();
                    for ev in emitted {
                        it.emit(ev);
                    }
                }
            }
            () = sleep_until(heard + BOOK_SILENCE) => anyhow::bail!("no L2 depth heard for {}s", BOOK_SILENCE.as_secs()),
        }
    }
}

// ---------------------------------------------------------------- HTTP & SSE APIs

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WhalesQuery {
    pub coin: Option<String>,
    pub market: Option<String>,
    pub min_usd: Option<f64>,
    pub limit: Option<i64>,
    pub since: Option<i64>,
    pub until: Option<i64>,
    /// Optional candle bucket width in ms (`60_000..=86_400_000`). When set, aggregates
    /// historical whale events per `(candle, kind_group, side)` in PostgreSQL so every
    /// past candle across the full range renders even on high-volume coins like BTC.
    pub bucket_ms: Option<i64>,
}

/// `GET /api/whales?coin=&market=&minUsd=&limit=&since=&until=&bucketMs=`
/// Pre-compressed and cached on default & bucketed history loads.
pub async fn list(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<WhalesQuery>) -> ApiResult<Response> {
    let Some(whales) = state.whales.as_ref() else {
        return Ok(Json(json!({ "tracked": false, "now": now_ms(), "coins": [], "venues": [], "events": [] })).into_response());
    };
    let coin = q.coin.as_deref().map(|s| s.trim().to_ascii_uppercase()).filter(|s| !s.is_empty());
    if let Some(c) = &coin {
        if !valid_coin(c) {
            return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits, like BTC or 1000PEPE"));
        }
    }
    let market = q.market.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    if let Some(m) = &market {
        if MarketRef::parse(m).is_none() {
            return Err(ApiError::bad_request("market must be a canonical market id, like binance-perp:BTCUSDT"));
        }
    }
    let min_usd = q.min_usd.unwrap_or(CAPTURE_MIN_USD);
    if !(min_usd.is_finite() && min_usd >= 0.0) {
        return Err(ApiError::bad_request("minUsd must be a non-negative number"));
    }
    if let (Some(since), Some(until)) = (q.since, q.until) {
        if since > until {
            return Err(ApiError::bad_request("since must be <= until"));
        }
    }
    let bucket_ms = match q.bucket_ms {
        Some(ms) if !(MIN_BUCKET_MS..=MAX_BUCKET_MS).contains(&ms) => {
            return Err(ApiError::bad_request(format!("bucketMs must be between {MIN_BUCKET_MS} and {MAX_BUCKET_MS}")));
        }
        other => other,
    };
    let limit = q.limit.unwrap_or(DEFAULT_QUERY_LIMIT).clamp(1, MAX_QUERY_LIMIT);

    // Server-side candle-bucketed aggregation for chart history across wide time windows.
    if let Some(bms) = bucket_ms {
        let now = now_ms();
        let since_at = q.since.unwrap_or(now - KEPT_MS);
        let until_at = q.until.unwrap_or(now);
        let cache_key = format!(
            "b|{}|{}|{}|{}|{}|{}|{}",
            coin.as_deref().unwrap_or(""),
            market.as_deref().unwrap_or(""),
            min_usd.round() as i64,
            bms,
            since_at / bms,
            until_at / bms,
            limit
        );
        if let Some(hit) = whales.cached_answer_ttl(&cache_key, BUCKET_QUERY_FRESH) {
            return Ok(hit.send(&headers));
        }
        let gate = whales.key_lock(&cache_key);
        let _guard = gate.lock().await;
        if let Some(hit) = whales.cached_answer_ttl(&cache_key, BUCKET_QUERY_FRESH) {
            return Ok(hit.send(&headers));
        }
        let body = query_bucketed_events(&state, whales, coin.as_deref(), market.as_deref(), min_usd, limit, since_at, q.until, bms).await?;
        let ans = Answer::new(body.to_string().into_bytes());
        whales.store_answer(cache_key, ans.clone());
        return Ok(ans.send(&headers));
    }

    // Cache requests without explicit `since`/`until` cursors using pre-compressed `Answer`
    // and per-key singleflight so misses on different coins execute concurrently.
    if q.since.is_none() && q.until.is_none() {
        let cache_key = format!(
            "{}|{}|{}|{}",
            coin.as_deref().unwrap_or(""),
            market.as_deref().unwrap_or(""),
            min_usd.round() as i64,
            limit
        );
        if let Some(hit) = whales.cached_answer(&cache_key) {
            return Ok(hit.send(&headers));
        }
        let gate = whales.key_lock(&cache_key);
        let _guard = gate.lock().await;
        if let Some(hit) = whales.cached_answer(&cache_key) {
            return Ok(hit.send(&headers));
        }
        let body = query_events(&state, whales, coin.as_deref(), market.as_deref(), min_usd, limit, None, None).await?;
        let ans = Answer::new(body.to_string().into_bytes());
        whales.store_answer(cache_key, ans.clone());
        return Ok(ans.send(&headers));
    }

    let body = query_events(&state, whales, coin.as_deref(), market.as_deref(), min_usd, limit, q.since, q.until).await?;
    Ok(Json(body).into_response())
}

fn parse_top_meta(raw: &str) -> (&str, &str, &str, Option<String>, Option<String>, Option<String>) {
    let mut parts = raw.split('\x1f');
    let _usd_key = parts.next();
    let venue = parts.next().unwrap_or("");
    let market = parts.next().unwrap_or("");
    let market_kind = parts.next().unwrap_or("perp");
    let ev_coin = parts.next().filter(|s| !s.is_empty()).map(str::to_string);
    let wallet = parts.next().filter(|s| !s.is_empty()).map(str::to_string);
    let label = parts.next().filter(|s| !s.is_empty()).map(str::to_string);
    (venue, market, market_kind, ev_coin, wallet, label)
}

#[allow(clippy::too_many_arguments)]
async fn query_bucketed_events(
    state: &AppState,
    whales: &Whales,
    coin: Option<&str>,
    market: Option<&str>,
    min_usd: f64,
    limit: i64,
    since_at: i64,
    until: Option<i64>,
    bucket_ms: i64,
) -> ApiResult<Value> {
    let now = now_ms();
    let client = state.pool.get().await?;
    // 1) Aggregate executed tape flow (`print`, `sweep`) per candle as NET whale imbalance
    // (`buy_usd - sell_usd`) so each past candle displays one unmistakable Buy or Sell bubble
    // instead of stacking gross Buy and Sell circles on top of each other. Hover labels still
    // carry full gross Buy/Sell totals and event counts.
    let flow_rows = client
        .query(
            "SELECT
                 (at / $7) * $7 AS bucket_at,
                 COALESCE(SUM(usd) FILTER (WHERE side = 'buy'), 0.0) AS buy_usd,
                 COALESCE(SUM(usd) FILTER (WHERE side = 'sell'), 0.0) AS sell_usd,
                 COALESCE(SUM(qty) FILTER (WHERE side = 'buy'), 0.0) AS buy_qty,
                 COALESCE(SUM(qty) FILTER (WHERE side = 'sell'), 0.0) AS sell_qty,
                 SUM(price * usd) FILTER (WHERE side = 'buy') / NULLIF(SUM(usd) FILTER (WHERE side = 'buy'), 0.0) AS buy_vwap,
                 SUM(price * usd) FILTER (WHERE side = 'sell') / NULLIF(SUM(usd) FILTER (WHERE side = 'sell'), 0.0) AS sell_vwap,
                 MIN(price) AS min_price,
                 MAX(COALESCE(end_price, price)) AS max_price,
                 SUM(prints)::bigint AS total_prints,
                 COUNT(*)::bigint AS ev_count,
                 BOOL_OR(kind = 'sweep') AS has_sweep,
                 COUNT(DISTINCT venue)::bigint AS venue_count,
                 MAX(
                     to_char(LEAST(GREATEST(usd, 0.0), 999999999999999.0), 'FM000000000000000')
                     || chr(31) || venue
                     || chr(31) || market
                     || chr(31) || market_kind
                     || chr(31) || coin
                     || chr(31) || COALESCE(wallet, '')
                     || chr(31) || COALESCE(label, '')
                 ) AS top_meta
             FROM whale_event
             WHERE at >= $1
               AND ($6::bigint IS NULL OR at <= $6)
               AND usd >= $2
               AND kind IN ('print', 'sweep')
               AND ($3::text IS NULL OR coin = $3)
               AND ($4::text IS NULL OR market = $4)
             GROUP BY 1
             ORDER BY 1 DESC
             LIMIT $5",
            &[&since_at, &min_usd, &coin, &market, &limit, &until, &bucket_ms],
        )
        .await?;

    // 2) Aggregate discrete structural events (`liquidation`, `absorption`, `onchain_flow`, plus recent 15m `spoof`)
    // per `(candle_bucket, kind, side)` without mixing them into tape net-delta.
    let other_limit = (limit / 2).max(120);
    let spoof_since = now - 15 * 60_000;
    let other_rows = client
        .query(
            "SELECT
                 (at / $7) * $7 AS bucket_at,
                 kind,
                 side,
                 SUM(usd) AS total_usd,
                 SUM(qty) AS total_qty,
                 SUM(price * usd) / NULLIF(SUM(usd), 0) AS vwap_price,
                 MIN(price) AS min_price,
                 SUM(prints)::bigint AS total_prints,
                 COUNT(*)::bigint AS ev_count,
                 COUNT(DISTINCT venue)::bigint AS venue_count,
                 MAX(
                     to_char(LEAST(GREATEST(usd, 0.0), 999999999999999.0), 'FM000000000000000')
                     || chr(31) || venue
                     || chr(31) || market
                     || chr(31) || market_kind
                     || chr(31) || coin
                     || chr(31) || COALESCE(wallet, '')
                     || chr(31) || COALESCE(label, '')
                 ) AS top_meta
             FROM whale_event
             WHERE at >= $1
               AND ($6::bigint IS NULL OR at <= $6)
               AND usd >= $2
               AND kind IN ('liquidation', 'absorption', 'spoof', 'onchain_flow', 'slicer')
               AND (kind != 'spoof' OR at >= $8)
               AND ($3::text IS NULL OR coin = $3 OR ($3 IN ('BTC', 'ETH') AND kind = 'onchain_flow' AND coin IN ('USDT', 'USDC')))
               AND ($4::text IS NULL OR market = $4)
             GROUP BY 1, 2, 3
             ORDER BY 1 DESC
             LIMIT $5",
            &[&since_at, &min_usd, &coin, &market, &other_limit, &until, &bucket_ms, &spoof_since],
        )
        .await?;

    let mut events: Vec<WhaleEventRow> = Vec::with_capacity(flow_rows.len() + other_rows.len() + 12);
    for r in &flow_rows {
        let bucket_at: i64 = r.get(0);
        let buy_usd: f64 = r.get(1);
        let sell_usd: f64 = r.get(2);
        let buy_qty: f64 = r.get(3);
        let sell_qty: f64 = r.get(4);
        let buy_vwap: Option<f64> = r.get(5);
        let sell_vwap: Option<f64> = r.get(6);
        let min_price: f64 = r.get(7);
        let max_price: f64 = r.get(8);
        let total_prints: i64 = r.get(9);
        let ev_count: i64 = r.get(10);
        let has_sweep: bool = r.get(11);
        let venue_count: i64 = r.get(12);
        let top_meta: String = r.get(13);
        let (top_venue, top_market, market_kind, ev_coin, wallet, _top_label) = parse_top_meta(&top_meta);
        let venue = if venue_count > 1 { "multi" } else { top_venue };
        let net = buy_usd - sell_usd;
        let net_abs = net.abs();
        let is_buy = net >= 0.0;
        let side = if is_buy { "buy" } else { "sell" };
        let plot_usd = if net_abs >= 1.0 { net_abs } else { buy_usd.max(sell_usd) };
        let price = (if is_buy { buy_vwap.or(sell_vwap) } else { sell_vwap.or(buy_vwap) })
            .filter(|p| p.is_finite() && *p > 0.0)
            .unwrap_or(min_price);
        if !(price.is_finite() && price > 0.0 && plot_usd.is_finite() && plot_usd > 0.0) {
            continue;
        }
        let kind = if has_sweep { "sweep" } else { "print" };
        let end_price = (kind == "sweep" && max_price > min_price).then(|| if is_buy { max_price } else { min_price });
        let qty = (buy_qty - sell_qty).abs().max(plot_usd / price);
        let label = if net_abs >= 1.0 {
            format!(
                "Net {}${} · Buy ${} / Sell ${} ({ev_count} events, {total_prints} fills)",
                if is_buy { "+" } else { "-" },
                format_turnover(net_abs),
                format_turnover(buy_usd),
                format_turnover(sell_usd),
            )
        } else {
            format!(
                "Balanced · Buy ${} / Sell ${} ({ev_count} events, {total_prints} fills)",
                format_turnover(buy_usd),
                format_turnover(sell_usd),
            )
        };
        let resolved_coin = ev_coin.or_else(|| coin.map(str::to_string)).unwrap_or_default();
        events.push(WhaleEventRow {
            id: format!("agg:{}:flow:{}:{}", resolved_coin, bucket_at, bucket_ms),
            at: bucket_at,
            coin: resolved_coin,
            market: top_market.to_string(),
            venue: venue.to_string(),
            market_kind: market_kind.to_string(),
            kind: kind.to_string(),
            side: side.to_string(),
            price,
            end_price,
            qty,
            usd: plot_usd,
            prints: (ev_count > 1).then_some(ev_count.clamp(1, i32::MAX as i64) as i32),
            label: Some(label),
            wallet,
        });
    }

    for r in &other_rows {
        let bucket_at: i64 = r.get(0);
        let kind: String = r.get(1);
        let side: String = r.get(2);
        let total_usd: f64 = r.get(3);
        let total_qty: f64 = r.get(4);
        let vwap_price: Option<f64> = r.get(5);
        let min_price: f64 = r.get(6);
        let total_prints: i64 = r.get(7);
        let ev_count: i64 = r.get(8);
        let venue_count: i64 = r.get(9);
        let top_meta: String = r.get(10);
        let (top_venue, top_market, market_kind, ev_coin, wallet, top_label) = parse_top_meta(&top_meta);
        let venue = if venue_count > 1 { "multi" } else { top_venue };
        let price = vwap_price.filter(|p| p.is_finite() && *p > 0.0).unwrap_or(min_price);
        if !(price.is_finite() && price > 0.0 && total_usd.is_finite() && total_usd > 0.0) {
            continue;
        }
        let label = if ev_count > 1 {
            let mut s = format!("{ev_count} {kind} events");
            if let Some(l) = top_label {
                s.push_str(" · ");
                s.push_str(&l);
            }
            Some(s)
        } else {
            top_label
        };
        let resolved_coin = ev_coin.or_else(|| coin.map(str::to_string)).unwrap_or_default();
        events.push(WhaleEventRow {
            id: format!("agg:{}:{}:{}:{}:{}", resolved_coin, kind, side, bucket_at, bucket_ms),
            at: bucket_at,
            coin: resolved_coin,
            market: top_market.to_string(),
            venue: venue.to_string(),
            market_kind: market_kind.to_string(),
            kind,
            side,
            price,
            end_price: None,
            qty: total_qty,
            usd: total_usd,
            prints: (ev_count > 1).then_some(ev_count.clamp(1, i32::MAX as i64) as i32).or((total_prints > 1).then_some(total_prints.clamp(1, i32::MAX as i64) as i32)),
            label,
            wallet,
        });
    }

    // Include only currently active resting walls (last 10m) when viewing near-live time,
    // so historical candles are never cluttered by dozens of expired horizontal lines.
    if until.is_none_or(|u| u >= now - 10 * 60_000) {
        let wall_since = (now - 10 * 60_000).max(since_at);
        let wall_rows = client
            .query(
                "SELECT DISTINCT ON (side, round(price))
                     event_key, at, coin, market, venue, market_kind, kind, side, price, end_price, qty, usd, prints, label, wallet
                 FROM whale_event
                 WHERE at >= $1
                   AND usd >= $2
                   AND kind = 'wall'
                   AND ($3::text IS NULL OR coin = $3)
                   AND ($4::text IS NULL OR market = $4)
                 ORDER BY side, round(price), at DESC
                 LIMIT 12",
                &[&wall_since, &min_usd, &coin, &market],
            )
            .await
            .unwrap_or_default();
        for r in &wall_rows {
            let prints: i32 = r.get(12);
            events.push(WhaleEventRow {
                id: r.get(0),
                at: r.get(1),
                coin: r.get(2),
                market: r.get(3),
                venue: r.get(4),
                market_kind: r.get(5),
                kind: r.get(6),
                side: r.get(7),
                price: r.get(8),
                end_price: r.get(9),
                qty: r.get(10),
                usd: r.get(11),
                prints: (prints > 1).then_some(prints),
                label: r.get(13),
                wallet: r.get(14),
            });
        }
    }

    let oldest_at: Option<i64> = client
        .query_opt(
            "SELECT min(at) FROM whale_event
             WHERE ($1::text IS NULL OR coin = $1 OR ($1 IN ('BTC', 'ETH') AND kind = 'onchain_flow' AND coin IN ('USDT', 'USDC')))
               AND ($2::text IS NULL OR market = $2)",
            &[&coin, &market],
        )
        .await
        .ok()
        .flatten()
        .and_then(|r| r.get::<_, Option<i64>>(0));

    Ok(json!({
        "tracked": true,
        "bucketed": true,
        "bucketMs": bucket_ms,
        "now": now,
        "oldestAt": oldest_at,
        "coins": whales.tracked_coins(),
        "venues": whales.hub.venue_states(),
        "events": events,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn query_events(
    state: &AppState,
    whales: &Whales,
    coin: Option<&str>,
    market: Option<&str>,
    min_usd: f64,
    limit: i64,
    since: Option<i64>,
    until: Option<i64>,
) -> ApiResult<Value> {
    let now = now_ms();
    let since_at = since.unwrap_or(now - KEPT_MS);
    let client = state.pool.get().await?;
    let rows = client
        .query(
            "SELECT event_key, at, coin, market, venue, market_kind, kind, side, price, end_price, qty, usd, prints, label, wallet
             FROM whale_event
             WHERE at >= $1
               AND ($6::bigint IS NULL OR at <= $6)
               AND usd >= $2
               AND ($3::text IS NULL OR coin = $3 OR ($3 IN ('BTC', 'ETH') AND kind = 'onchain_flow' AND coin IN ('USDT', 'USDC')))
               AND ($4::text IS NULL OR market = $4)
             ORDER BY at DESC, id DESC
             LIMIT $5",
            &[&since_at, &min_usd, &coin, &market, &limit, &until],
        )
        .await?;
    let oldest_at: Option<i64> = client
        .query_opt(
            "SELECT min(at) FROM whale_event
             WHERE ($1::text IS NULL OR coin = $1 OR ($1 IN ('BTC', 'ETH') AND kind = 'onchain_flow' AND coin IN ('USDT', 'USDC')))
               AND ($2::text IS NULL OR market = $2)",
            &[&coin, &market],
        )
        .await
        .ok()
        .flatten()
        .and_then(|r| r.get::<_, Option<i64>>(0));
    let events: Vec<WhaleEventRow> = rows
        .iter()
        .map(|r| {
            let prints: i32 = r.get(12);
            WhaleEventRow {
                id: r.get(0),
                at: r.get(1),
                coin: r.get(2),
                market: r.get(3),
                venue: r.get(4),
                market_kind: r.get(5),
                kind: r.get(6),
                side: r.get(7),
                price: r.get(8),
                end_price: r.get(9),
                qty: r.get(10),
                usd: r.get(11),
                prints: (prints > 1).then_some(prints),
                label: r.get(13),
                wallet: r.get(14),
            }
        })
        .collect();
    Ok(json!({
        "tracked": true,
        "now": now,
        "oldestAt": oldest_at,
        "coins": whales.tracked_coins(),
        "venues": whales.hub.venue_states(),
        "events": events,
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalsQuery {
    pub coin: Option<String>,
}

/// `GET /api/whales/signals?coin=`: live structured microstructure signals
/// (active TWAP slicers, recent 5ms cross-venue SOR sweeps, 10ms iceberg absorptions,
/// and tracked L2 walls with move/dwell state) for UI & downstream LLM briefs.
pub async fn signals(State(state): State<AppState>, Query(q): Query<SignalsQuery>) -> ApiResult<Json<Value>> {
    let coin = q.coin.as_deref().map(|s| s.trim().to_ascii_uppercase()).filter(|s| !s.is_empty());
    if let Some(c) = &coin {
        if !valid_coin(c) {
            return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits, like BTC"));
        }
    }
    let Some(whales) = state.whales.as_ref() else {
        return Ok(Json(json!({
            "now": now_ms(),
            "coin": coin,
            "slicers": [],
            "coincidences": [],
            "icebergs": [],
            "walls": [],
        })));
    };
    Ok(Json(whales.signals_snapshot(coin.as_deref())))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextQuery {
    pub coin: Option<String>,
    pub window_min: Option<i64>,
}

/// `GET /api/whales/context?coin=BTC&windowMin=15`: Step-2 LLM context multipliers
/// (Whale Buy/Sell VWAP, size-tiered Spot-vs-Perp CVD with non-zero z-scores,
/// minute-by-minute NL/NS OI attribution, and ±X% depth / LT percentiles).
pub async fn context(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<ContextQuery>) -> ApiResult<Response> {
    let coin = q
        .coin
        .as_deref()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "BTC".to_string());
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits, like BTC"));
    }
    let window_min = q.window_min.unwrap_or(15).clamp(1, 1_440);
    let Some(whales) = state.whales.as_ref() else {
        return Ok(Json(json!({
            "now": now_ms(),
            "coin": coin,
            "windowMin": window_min,
            "flow": null,
            "nlns": null,
            "depth": null,
        }))
        .into_response());
    };
    let cache_key = format!("ctx|{coin}|{window_min}");
    if let Some(hit) = whales.cached_answer_ttl(&cache_key, BUCKET_QUERY_FRESH) {
        return Ok(hit.send(&headers));
    }
    let gate = whales.key_lock(&cache_key);
    let _guard = gate.lock().await;
    if let Some(hit) = whales.cached_answer_ttl(&cache_key, BUCKET_QUERY_FRESH) {
        return Ok(hit.send(&headers));
    }
        let body = whales.build_context(&state.pool, &coin, window_min).await;
    let ans = Answer::new(body.to_string().into_bytes());
    whales.store_answer(cache_key, ans.clone());
    Ok(ans.send(&headers))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeriesQuery {
    pub coin: Option<String>,
    pub step: Option<i64>,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub window_min: Option<i64>,
    pub bins: Option<usize>,
}

fn parse_coin_opt(raw: Option<&str>) -> ApiResult<String> {
    let coin = raw
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "BTC".to_string());
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits, like BTC"));
    }
    Ok(coin)
}

/// `GET /api/whales/series/nlns?coin=BTC&step=300000&from=&to=`
pub async fn series_nlns(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SeriesQuery>) -> ApiResult<Response> {
    let coin = parse_coin_opt(q.coin.as_deref())?;
    let step = q.step.unwrap_or(5 * 60_000).clamp(60_000, 4 * 3_600_000);
    let now = now_ms();
    let Some(whales) = state.whales.as_ref() else {
        return Ok(Json(json!({ "coin": coin, "stepMs": step, "venuesCovered": 0, "points": [] })).into_response());
    };
    let cache_key = format!("s-nlns|{coin}|{step}|{}|{}", q.from.unwrap_or(0) / step, q.to.unwrap_or(0) / step);
    if let Some(hit) = whales.cached_answer_ttl(&cache_key, BUCKET_QUERY_FRESH) {
        return Ok(hit.send(&headers));
    }
    let gate = whales.key_lock(&cache_key);
    let _guard = gate.lock().await;
    if let Some(hit) = whales.cached_answer_ttl(&cache_key, BUCKET_QUERY_FRESH) {
        return Ok(hit.send(&headers));
    }
    let since_ms = q.from.unwrap_or(now - 24 * 3_600_000) - 60_000;
    let (live_deltas, live_prices, last_price) = whales
        .flow_ctx
        .lock()
        .map(|f| {
            let (d, p) = f.live_perp_minutes(&coin, since_ms);
            (d, p, f.last_price(&coin))
        })
        .unwrap_or_else(|_| (HashMap::new(), HashMap::new(), None));
    let series = query_nlns_series(&state.pool, &coin, step, q.from, q.to, now, live_deltas, live_prices, last_price).await;
    let bytes = serde_json::to_vec(&series).unwrap_or_default();
    let ans = Answer::new(bytes);
    whales.store_answer(cache_key, ans.clone());
    Ok(ans.send(&headers))
}

/// `GET /api/whales/series/depth?coin=BTC&step=300000&from=&to=`
pub async fn series_depth(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SeriesQuery>) -> ApiResult<Response> {
    let coin = parse_coin_opt(q.coin.as_deref())?;
    let step = q.step.unwrap_or(5 * 60_000).clamp(60_000, 4 * 3_600_000);
    let now = now_ms();
    let Some(whales) = state.whales.as_ref() else {
        return Ok(Json(json!({ "coin": coin, "market": "", "stepMs": step, "bandBps": [50, 100, 250], "ltHalfLivesBp": [10, 50, 250], "envelopeUsd": [10000000, 50000000, 100000000], "points": [] })).into_response());
    };
    let series = whales
        .depth_ctx
        .lock()
        .map(|d| d.series(&coin, step, q.from, q.to, now))
        .unwrap_or_else(|_| DepthContextTracker::default().series(&coin, step, q.from, q.to, now));
    let bytes = serde_json::to_vec(&series).unwrap_or_default();
    Ok(Answer::new(bytes).send(&headers))
}

/// `GET /api/whales/series/size-flow?coin=BTC&step=300000&from=&to=`
pub async fn series_size_flow(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SeriesQuery>) -> ApiResult<Response> {
    let coin = parse_coin_opt(q.coin.as_deref())?;
    let step = q.step.unwrap_or(5 * 60_000).clamp(60_000, 4 * 3_600_000);
    let now = now_ms();
    let Some(whales) = state.whales.as_ref() else {
        return Ok(Json(json!({ "coin": coin, "stepMs": step, "midCutoffUsd": 25000, "whaleCutoffUsd": 100000, "dotRows": [], "sizeDots": [], "points": [] })).into_response());
    };
    let series = whales
        .flow_ctx
        .lock()
        .map(|f| f.series(&coin, step, q.from, q.to, now))
        .unwrap_or_else(|_| SizeFlowTracker::default().series(&coin, step, q.from, q.to, now));
    let bytes = serde_json::to_vec(&series).unwrap_or_default();
    Ok(Answer::new(bytes).send(&headers))
}

/// `GET /api/whales/series/venue-flow?coin=BTC&windowMin=60`
pub async fn series_venue_flow(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SeriesQuery>) -> ApiResult<Response> {
    let coin = parse_coin_opt(q.coin.as_deref())?;
    let win = q.window_min.unwrap_or(60).clamp(5, 1_440);
    let now = now_ms();
    let Some(whales) = state.whales.as_ref() else {
        return Ok(Json(json!({ "coin": coin, "windowMin": win, "now": now, "dotRows": [], "sizeDots": [], "aggregate": null, "venues": [] })).into_response());
    };
    let series = whales
        .flow_ctx
        .lock()
        .map(|f| f.venue_flow_series(&coin, win, now))
        .unwrap_or_else(|_| SizeFlowTracker::default().venue_flow_series(&coin, win, now));
    let bytes = serde_json::to_vec(&series).unwrap_or_default();
    Ok(Answer::new(bytes).send(&headers))
}

/// `GET /api/whales/profiles?coin=BTC&from=&to=&bins=60`
pub async fn price_profiles(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SeriesQuery>) -> ApiResult<Response> {
    let coin = parse_coin_opt(q.coin.as_deref())?;
    let now = now_ms();
    let to = q.to.unwrap_or(now).min(now + 60_000);
    let from = q.from.unwrap_or(to - 24 * 3_600_000).max(to - 7 * 24 * 3_600_000);
    let bins = q.bins.unwrap_or(60).clamp(12, 160);
    let profiles = query_price_profiles(&state.pool, &coin, from, to, bins).await;
    let bytes = serde_json::to_vec(&profiles).unwrap_or_default();
    Ok(Answer::new(bytes).send(&headers))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiqLevelsQuery {
    pub coin: Option<String>,
    pub mark: Option<f64>,
    pub reach_pct: Option<f64>,
    pub bins: Option<usize>,
}

/// `GET /api/whales/liq-levels?coin=BTC&mark=&reachPct=25&bins=80`
pub async fn liq_levels(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<LiqLevelsQuery>) -> ApiResult<Response> {
    let coin = parse_coin_opt(q.coin.as_deref())?;
    let reach = q.reach_pct.unwrap_or(25.0).clamp(2.0, 35.0);
    let bins = q.bins.unwrap_or(80).clamp(20, 160);
    let now = now_ms();
    let mut hl_pos = Vec::new();
    if let Some(hl) = state.hl_whales.as_ref() {
        let snap = hl.snapshot(Some(&coin));
        if let Some(arr) = snap.get("positions").and_then(|v| v.as_array()) {
            for p in arr {
                let side = p.get("side").and_then(|v| v.as_str()).unwrap_or("");
                let liq = p.get("liquidationPx").and_then(|v| v.as_f64()).unwrap_or(0.0);
                let usd = p.get("notionalUsd").and_then(|v| v.as_f64()).unwrap_or(0.0);
                if liq > 0.0 && usd > 0.0 {
                    hl_pos.push(StandingLiqInput {
                        is_long: side == "long",
                        liq_px: liq,
                        notional_usd: usd,
                        from_hl: true,
                    });
                }
            }
        }
    }
    let fallback_mark = q
        .mark
        .filter(|m| m.is_finite() && *m > 0.0)
        .or_else(|| state.whales.as_ref().and_then(|w| w.latest_price(&coin, now)));
    let res = query_liq_levels(&state.pool, &coin, fallback_mark, reach, bins, &hl_pos, now).await;
    let bytes = serde_json::to_vec(&res).unwrap_or_default();
    Ok(Answer::new(bytes).send(&headers))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveQuery {
    pub coin: Option<String>,
    pub market: Option<String>,
    pub min_usd: Option<f64>,
}

/// `GET /api/whales/live?coin=&market=&minUsd=`: live SSE stream of server-captured whales.
pub async fn live(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<LiveQuery>) -> Result<Response, ApiError> {
    use axum::response::sse::{Event, KeepAlive, Sse};
    let whales = state.whales.as_ref().ok_or_else(|| ApiError::not_found("whale watcher is disabled on this server"))?.clone();
    let coin = q.coin.as_deref().map(|s| s.trim().to_ascii_uppercase()).filter(|s| !s.is_empty());
    if let Some(c) = &coin {
        if !valid_coin(c) {
            return Err(ApiError::bad_request("invalid coin"));
        }
    }
    let market = q.market.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    let min_usd = q.min_usd.unwrap_or(CAPTURE_MIN_USD).max(0.0);

    let held = match crate::limits::client(&headers) {
        Some(ip) => match state.limits.hold("live", &ip, crate::limits::LIVE_STREAMS) {
            Some(held) => Some(held),
            None => return Ok(crate::limits::too_many("live streams open")),
        },
        None => None,
    };

    let rx = whales.live.subscribe();
    let venues_tick = tokio::time::interval(Duration::from_secs(10));
    let shutdown = state.shutdown.clone();
    let stream = futures_util::stream::unfold(
        (rx, venues_tick, whales, coin, market, min_usd, held, shutdown),
        |(mut rx, mut venues_tick, whales, coin, market, min_usd, held, mut shutdown)| async move {
            if *shutdown.borrow() {
                return None;
            }
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return None;
                        }
                    }
                    got = rx.recv() => match got {
                        Ok(ev) => {
                            if ev.usd < min_usd { continue; }
                            if let Some(c) = &coin {
                                let stable_flow = matches!(c.as_str(), "BTC" | "ETH")
                                    && ev.kind == "onchain_flow"
                                    && matches!(ev.coin.as_str(), "USDT" | "USDC");
                                if ev.coin != *c && !stable_flow {
                                    continue;
                                }
                            }
                            if let Some(m) = &market { if ev.market != *m { continue; } }
                            let data = serde_json::to_string(&ev).unwrap_or_default();
                            return Some((Ok::<Event, std::convert::Infallible>(Event::default().event("whale").data(data)), (rx, venues_tick, whales, coin, market, min_usd, held, shutdown)));
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => return None,
                    },
                    _ = venues_tick.tick() => {
                        let data = serde_json::to_string(&whales.hub.venue_states()).unwrap_or_default();
                        return Some((Ok(Event::default().event("venues").data(data)), (rx, venues_tick, whales, coin, market, min_usd, held, shutdown)));
                    }
                }
            }
        },
    );
    Ok(([("x-accel-buffering", "no")], Sse::new(stream).keep_alive(KeepAlive::default())).into_response())
}

/// `GET /api/whales/watch`: list this browser/account's Telegram whale alert settings.
pub async fn get_watches(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let client = state.pool.get().await?;
    let rows = client
        .query("SELECT coin, threshold_usd, notify FROM whale_watch WHERE owner = $1 ORDER BY coin", &[&owner])
        .await?;
    let telegram_linked = match &state.telegram {
        Some(tg) => tg.chats(&owner).await.map(|c| !c.is_empty()).unwrap_or(false),
        None => false,
    };
    let watches: Vec<Value> = rows
        .iter()
        .map(|r| json!({ "coin": r.get::<_, String>(0), "thresholdUsd": r.get::<_, f64>(1), "notify": r.get::<_, bool>(2) }))
        .collect();
    Ok(Json(json!({
        "telegramConfigured": state.telegram.is_some(),
        "telegramLinked": telegram_linked,
        "minThresholdUsd": TELEGRAM_MIN_THRESHOLD,
        "cooldownMs": TELEGRAM_COOLDOWN_MS,
        "watches": watches,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchBody {
    pub threshold_usd: Option<f64>,
    pub notify: Option<bool>,
}

/// `PUT /api/whales/watch/{coin}`: configure Telegram whale alerts for one coin (≥$100K floor).
pub async fn set_watch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(coin): Path<String>,
    Json(body): Json<WatchBody>,
) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let coin = coin.trim().to_ascii_uppercase();
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits, like BTC"));
    }
    if !state.catalog.lists_coin(&coin).await {
        return Err(ApiError::bad_request(format!("unlisted coin: {coin}")));
    }
    let notify = body.notify.unwrap_or(true);
    let threshold = body.threshold_usd.unwrap_or(250_000.0);
    if !(threshold.is_finite() && (TELEGRAM_MIN_THRESHOLD..=TELEGRAM_MAX_THRESHOLD).contains(&threshold)) {
        return Err(ApiError::bad_request(format!(
            "thresholdUsd must be between {TELEGRAM_MIN_THRESHOLD} and {TELEGRAM_MAX_THRESHOLD}"
        )));
    }
    let now = now_ms();
    let mut client = state.pool.get().await?;
    let tx = client.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock(hashtext($1))", &[&owner]).await?;
    if notify {
        let counts = tx
            .query_one(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE coin <> $2 AND notify = TRUE) FROM whale_watch WHERE owner = $1",
                &[&owner, &coin],
            )
            .await?;
        let total_watches: i64 = counts.get(0);
        let other_watches: i64 = counts.get(1);
        if total_watches == 0 && !crate::limits::new_owner(&state, &headers) {
            return Err(ApiError(
                StatusCode::TOO_MANY_REQUESTS,
                "too many new watch owners; wait a moment".into(),
            ));
        }
        if other_watches >= MAX_WATCHES_PER_OWNER {
            return Err(ApiError::bad_request(format!(
                "at most {MAX_WATCHES_PER_OWNER} watched coins per owner"
            )));
        }
        tx.execute(
            "INSERT INTO whale_watch (owner, coin, threshold_usd, notify, updated_at) VALUES ($1, $2, $3, TRUE, $4)
             ON CONFLICT (owner, coin) DO UPDATE SET threshold_usd = EXCLUDED.threshold_usd, notify = TRUE, updated_at = EXCLUDED.updated_at",
            &[&owner, &coin, &threshold, &now],
        )
        .await?;
    } else {
        tx.execute("DELETE FROM whale_watch WHERE owner = $1 AND coin = $2", &[&owner, &coin])
            .await?;
    }
    tx.commit().await?;
    let tracked = if let Some(whales) = state.whales.clone() {
        let coins = whales.refresh_watches().await;
        let is_tracked = coins.iter().any(|c| c == &coin);
        tokio::spawn(async move {
            whales.sync_markets().await;
        });
        is_tracked
    } else {
        false
    };
    Ok(Json(json!({ "coin": coin, "thresholdUsd": threshold, "notify": notify, "tracked": tracked })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trade(market: &str, venue: Venue, price: f64, qty: f64, buy: bool, at: i64) -> NormalizedTrade {
        NormalizedTrade {
            market: market.to_string(),
            venue,
            native: "BTCUSDT".to_string(),
            price,
            qty,
            usd: price * qty,
            buy,
            at,
            lighter_id: None,
            taker_wallet: None,
            maker_wallet: None,
            order_key: None,
        }
    }

    #[test]
    fn sweep_aggregator_merges_220ms_burst_and_classifies_sweep_vs_print() {
        let mut agg = SweepAggregator::new(50_000.0);
        let t0 = 1_800_000_000_000;
        // 3 consecutive buys moving price up within 220ms -> 1 sweep of $90,000.
        assert!(agg.push(&trade("binance-perp:BTCUSDT", Venue::BinancePerp, 90_000.0, 0.3, true, t0)).is_none());
        assert!(agg.push(&trade("binance-perp:BTCUSDT", Venue::BinancePerp, 90_005.0, 0.3, true, t0 + 80)).is_none());
        assert!(agg.push(&trade("binance-perp:BTCUSDT", Venue::BinancePerp, 90_010.0, 0.4, true, t0 + 160)).is_none());
        // After 220ms gap, expiry flushes it as a single sweep.
        let flushed = agg.flush_expired(t0 + 500);
        assert_eq!(flushed.len(), 1);
        let ev = &flushed[0];
        assert_eq!(ev.kind, "sweep");
        assert_eq!(ev.side, "buy");
        assert_eq!(ev.coin, "BTC");
        assert_eq!(ev.prints, Some(3));
        assert_eq!(ev.price, 90_000.0);
        assert_eq!(ev.end_price, Some(90_010.0));
        assert!((ev.usd - 90_005.5).abs() < 1.0);
    }

    #[test]
    fn book_wall_tracker_detects_wall_absorption_and_spoof() {
        let mut tracker = BookWallTracker::new("BTC", "binance-perp:BTCUSDT", 500_000.0, 10.0);
        let t0 = 1_800_000_000_000;
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        // Normal levels around $100,000 (cents = 10_000_000)
        for i in 1..=10 {
            bids.insert(10_000_000 - i * 1_000, 0.2); // $20K each
            asks.insert(10_000_000 + i * 1_000, 0.2); // $20K each
        }
        // Large resting bid wall at $99,900: 8 BTC = $799,200
        bids.insert(9_990_000, 8.0);
        // Large ask wall at $100,100: 7 BTC = $700,700 (will be spoof-pulled in 3s)
        asks.insert(10_010_000, 7.0);

        assert!(tracker.sample(&bids, &asks, 100_000.0, t0).is_empty(), "not yet 5s old");

        // At t0 + 3s, ask wall disappears without fills -> spoof!
        asks.remove(&10_010_000);
        let evs = tracker.sample(&bids, &asks, 100_000.0, t0 + 3_000);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].kind, "spoof");
        assert_eq!(evs[0].side, "sell");

        // At t0 + 6s, bid wall still stands -> wall emitted!
        let evs2 = tracker.sample(&bids, &asks, 100_000.0, t0 + 6_000);
        assert_eq!(evs2.len(), 1);
        assert_eq!(evs2[0].kind, "wall");
        assert_eq!(evs2[0].side, "buy");

        // Taker sells $500K into the bid wall, then wall drops -> absorption!
        tracker.note_trade(99_900.0, 500_000.0, false);
        bids.remove(&9_990_000);
        let evs3 = tracker.sample(&bids, &asks, 100_000.0, t0 + 7_000);
        assert_eq!(evs3.len(), 1);
        assert_eq!(evs3[0].kind, "absorption");
        assert_eq!(evs3[0].side, "buy");
    }

    #[test]
    fn telegram_gate_enforces_100k_floor_and_60s_cooldown() {
        let mut gate = TelegramGate::default();
        let watches = vec![
            // Even if DB row had $50K, server enforces hard $100K floor.
            WhaleWatch { owner: "owner-aaaaaaaaaaaaaaaa".into(), coin: "BTC".into(), threshold_usd: 50_000.0, notify: true },
            WhaleWatch { owner: "owner-bbbbbbbbbbbbbbbb".into(), coin: "BTC".into(), threshold_usd: 250_000.0, notify: true },
            WhaleWatch { owner: "owner-cccccccccccccccc".into(), coin: "BTC".into(), threshold_usd: 100_000.0, notify: false },
        ];
        let mut ev = WhaleEventRow {
            id: "test".into(),
            at: 1_800_000_000_000,
            coin: "BTC".into(),
            market: "binance-perp:BTCUSDT".into(),
            venue: "binance-perp".into(),
            market_kind: "perp".into(),
            kind: "sweep".into(),
            side: "buy".into(),
            price: 90_000.0,
            end_price: Some(90_050.0),
            qty: 1.0,
            usd: 90_000.0,
            prints: Some(3),
            label: None,
            wallet: None,
        };
        assert!(gate.recipients(&watches, &ev, ev.at).is_empty(), "below $100K floor");

        ev.usd = 150_000.0;
        assert_eq!(gate.recipients(&watches, &ev, ev.at), vec!["owner-aaaaaaaaaaaaaaaa"]);
        // Within 60s cooldown -> suppressed for owner A, but $300K triggers owner B.
        ev.usd = 300_000.0;
        assert_eq!(gate.recipients(&watches, &ev, ev.at + 10_000), vec!["owner-bbbbbbbbbbbbbbbb"]);
        // After 60s -> owner A eligible again.
        assert_eq!(gate.recipients(&watches, &ev, ev.at + 61_000), vec!["owner-aaaaaaaaaaaaaaaa"]);
    }

    #[test]
    fn sweep_aggregator_propagates_taker_wallet_on_hyperliquid() {
        let mut agg = SweepAggregator::new(50_000.0);
        let mut t = trade("hyperliquid-perp:BTCUSD", Venue::HyperliquidPerp, 90_000.0, 1.5, true, 1_800_000_000_000);
        t.taker_wallet = Some("0xabcdef1234567890abcdef1234567890abcdef12".to_string());
        assert!(agg.push(&t).is_none());
        let flushed = agg.flush_all();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].wallet.as_deref(), Some("0xabcdef1234567890abcdef1234567890abcdef12"));
    }

    #[test]
    fn coin_of_symbol_strips_quotes_and_maps_xbt() {
        assert_eq!(coin_of_symbol("BTCUSDT"), "BTC");
        assert_eq!(coin_of_symbol("BTC-USDT-SWAP"), "BTC");
        assert_eq!(coin_of_symbol("XBTUSD"), "BTC");
        assert_eq!(coin_of_symbol("1000PEPEUSDT"), "1000PEPE");
        assert_eq!(coin_of_symbol("SOLUSDC"), "SOL");
    }

    #[test]
    fn note_trade_requires_touching_wall_and_credits_only_single_nearest_wall() {
        let mut tracker = BookWallTracker::new("BTC", "binance-perp:BTCUSDT", 500_000.0, 10.0);
        let t0 = 1_800_000_000_000;
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        for i in 1..=10 {
            bids.insert(10_000_000 - i * 1_000, 0.2);
            asks.insert(10_000_000 + i * 1_000, 0.2);
        }
        // Two adjacent bid walls at $99,900 and $99,910, plus an ask wall at $100,100.
        bids.insert(9_990_000, 8.0);
        bids.insert(9_991_000, 8.0);
        asks.insert(10_010_000, 7.0);
        assert!(tracker.sample(&bids, &asks, 100_000.0, t0).is_empty());

        // Taker sell $100 above the $99,900 bid wall ($100,000) must credit 0 absorption.
        tracker.note_trade(100_000.0, 600_000.0, false);
        assert_eq!(tracker.tracked.get(&(true, 9_990)).unwrap().filled_usd, 0.0);
        assert_eq!(tracker.tracked.get(&(true, 9_991)).unwrap().filled_usd, 0.0);

        // Taker buy $100 below the $100,100 ask wall ($100,000) must credit 0 absorption.
        tracker.note_trade(100_000.0, 600_000.0, true);
        assert_eq!(tracker.tracked.get(&(false, 10_010)).unwrap().filled_usd, 0.0);

        // Taker sell at $99,902 is within range of both $99,900 and $99,910, but MUST credit ONLY nearest ($99,900).
        tracker.note_trade(99_902.0, 200_000.0, false);
        assert_eq!(tracker.tracked.get(&(true, 9_990)).unwrap().filled_usd, 200_000.0);
        assert_eq!(tracker.tracked.get(&(true, 9_991)).unwrap().filled_usd, 0.0);

        // Taker buy touching $100,100 credits the ask wall.
        tracker.note_trade(100_100.0, 150_000.0, true);
        assert_eq!(tracker.tracked.get(&(false, 10_010)).unwrap().filled_usd, 150_000.0);
    }

    #[test]
    fn book_wall_tracker_reset_prevents_false_spoofs_after_reconnect() {
        let mut tracker = BookWallTracker::new("BTC", "binance-perp:BTCUSDT", 500_000.0, 10.0);
        let t0 = 1_800_000_000_000;
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        for i in 1..=10 {
            bids.insert(10_000_000 - i * 1_000, 0.2);
            asks.insert(10_000_000 + i * 1_000, 0.2);
        }
        asks.insert(10_010_000, 7.0);
        assert!(tracker.sample(&bids, &asks, 100_000.0, t0).is_empty());

        // Simulate reconnect/resync where the old wall is no longer present.
        tracker.reset();
        asks.remove(&10_010_000);
        let evs = tracker.sample(&bids, &asks, 100_000.0, t0 + 2_000);
        assert!(evs.is_empty(), "reset must clear pre-disconnect walls so no false spoof fires");
    }

    #[test]
    fn fallback_liq_market_uses_canonical_usd_for_usd_perps() {
        assert_eq!(fallback_liq_market("hyperliquid-perp", "BTC", "BTCUSDT"), "hyperliquid-perp:BTCUSD");
        assert_eq!(fallback_liq_market("lighter-perp", "ETH", "ETHUSDT"), "lighter-perp:ETHUSD");
        assert_eq!(fallback_liq_market("kraken-perp", "SOL", "SOLUSDT"), "kraken-perp:SOLUSD");
        assert_eq!(fallback_liq_market("deribit-perp", "BTC", "BTCUSDT"), "deribit-perp:BTCUSD");
        assert_eq!(fallback_liq_market("bitstamp-perp", "BTC", "BTCUSDT"), "bitstamp-perp:BTCUSD");
        assert_eq!(fallback_liq_market("binance-perp", "BTC", "BTCUSDT"), "binance-perp:BTCUSDT");
    }

    #[test]
    fn select_watched_coins_ranks_by_distinct_watcher_popularity() {
        let mut watches = Vec::new();
        let mut add = |owner: &str, coin: &str, notify: bool| {
            watches.push(WhaleWatch {
                owner: owner.to_string(),
                coin: coin.to_string(),
                threshold_usd: 250_000.0,
                notify,
            });
        };
        // Unpopular coin inserted first in DB order (1 watcher)
        add("o1", "ZCOIN", true);
        // Popular coin inserted later (3 distinct watchers)
        add("o1", "DOGE", true);
        add("o2", "DOGE", true);
        add("o3", "DOGE", true);
        // Second most popular (2 distinct watchers)
        add("o1", "SUI", true);
        add("o2", "SUI", true);
        // Disabled watch must not count
        add("o1", "DEAD", false);
        add("o2", "DEAD", false);
        add("o3", "DEAD", false);
        add("o4", "DEAD", false);

        // Max 5 slots: BTC, ETH, SOL (defaults) + DOGE (3) + SUI (2) -> ZCOIN and DEAD excluded.
        let picked = select_watched_coins(&[], &watches, 5);
        assert_eq!(picked, vec!["BTC", "ETH", "SOL", "DOGE", "SUI"]);

        // Watched coins take priority over flow-followed coins; flow fills any remaining slots.
        let flow = vec!["AVAX".to_string(), "LINK".to_string(), "ARB".to_string(), "DOGE".to_string()];
        let picked_priority = select_watched_coins(&flow, &watches, 5);
        assert_eq!(picked_priority, vec!["BTC", "ETH", "SOL", "DOGE", "SUI"]);

        // With 7 slots: defaults (3) + watched (DOGE, SUI, ZCOIN) + remaining flow slot (AVAX).
        let picked_with_flow = select_watched_coins(&flow, &watches, 7);
        assert_eq!(picked_with_flow, vec!["BTC", "ETH", "SOL", "DOGE", "SUI", "ZCOIN", "AVAX"]);
    }

    #[test]
    fn whales_query_supports_until_range_bucket_ms_and_7d_retention() {
        let q: WhalesQuery = serde_json::from_str(
            r#"{"coin":"BTC","minUsd":250000,"limit":1500,"since":1700000000000,"until":1700086400000,"bucketMs":900000}"#,
        )
        .unwrap();
        assert_eq!(q.coin.as_deref(), Some("BTC"));
        assert_eq!(q.min_usd, Some(250_000.0));
        assert_eq!(q.limit, Some(1_500));
        assert_eq!(q.since, Some(1_700_000_000_000));
        assert_eq!(q.until, Some(1_700_086_400_000));
        assert_eq!(q.bucket_ms, Some(900_000));
        assert_eq!(KEPT_MS, 7 * 24 * 3_600_000);
        assert!(MAX_QUERY_LIMIT >= 1_500);
        let meta = "000000001250000\x1fbinance-perp\x1fbinance-perp:BTCUSDT\x1fperp\x1fBTC\x1f\x1f12 fills";
        assert_eq!(parse_top_meta(meta), ("binance-perp", "binance-perp:BTCUSDT", "perp", Some("BTC".into()), None, Some("12 fills".into())));
    }

    #[test]
    fn book_wall_tracker_distinguishes_moved_wall_and_4bp_touch_from_spoof() {
        let mut tracker = BookWallTracker::new("BTC", "binance-perp:BTCUSDT", 500_000.0, 10.0);
        let t0 = 1_800_000_000_000;
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        for i in 1..=10 {
            bids.insert(10_000_000 - i * 1_000, 0.2);
            asks.insert(10_000_000 + i * 1_000, 0.2);
        }
        // Standing bid wall at $99,900 ($800K).
        bids.insert(9_990_000, 8.0);
        assert!(tracker.sample(&bids, &asks, 100_000.0, t0).is_empty());

        // 4s later, the wall shifts +2 bins ($99,900 -> $99,920): MUST NOT emit spoof!
        bids.remove(&9_990_000);
        bids.insert(9_992_000, 8.0);
        let evs_move = tracker.sample(&bids, &asks, 100_000.0, t0 + 4_000);
        assert!(evs_move.iter().all(|e| e.kind != "spoof"), "moving wall must not trigger spoof: {evs_move:?}");
        assert!(evs_move.iter().any(|e| e.kind == "wall" && e.label.as_deref().unwrap_or("").contains("Moved +")));
        let walls = tracker.active_walls(t0 + 4_000);
        assert_eq!(walls.len(), 1);
        assert_eq!(walls[0].status, "moved_up");
        assert_eq!(walls[0].moved_bins, 2);

        // Now place a $700K ask wall at $100,020 (2 bp from $100,000 mid — inside 4 bp clearance).
        // When it vanishes 4s later after mark touched $100,000, it must NOT false-fire spoof!
        asks.insert(10_002_000, 7.0);
        let _ = tracker.sample(&bids, &asks, 100_000.0, t0 + 5_000);
        asks.remove(&10_002_000);
        let evs_near = tracker.sample(&bids, &asks, 100_000.0, t0 + 9_000);
        assert!(evs_near.iter().all(|e| e.kind != "spoof"), "wall within 4bp of mark must not spoof: {evs_near:?}");
    }

    #[test]
    fn wall_sweep_collision_detects_opposite_side_hit_and_enforces_cooldown() {
        let walls = vec![ActiveWallSnapshot {
            coin: "BTC",
            market: "binance-perp:BTCUSDT",
            side: "sell",
            price: 100_000.0,
            usd: 2_500_000.0,
            peak_usd: 2_500_000.0,
            filled_usd: 0.0,
            dwell_s: 45,
            moved_bins: 0,
            status: "standing",
        }];
        let sweep = WhaleEventRow {
            id: "sw:1".into(),
            at: 1_800_000_000_000,
            coin: "BTC".into(),
            market: "bybit-perp:BTCUSDT".into(),
            venue: "bybit-perp".into(),
            market_kind: "perp".into(),
            kind: "sweep".into(),
            side: "buy".into(),
            price: 99_940.0,
            end_price: Some(100_020.0),
            qty: 4.5,
            usd: 450_000.0,
            prints: Some(6),
            label: None,
            wallet: None,
        };
        let mut cd = HashMap::new();
        let hit = detect_wall_sweep_collision(&sweep, &walls, &mut cd, sweep.at)
            .expect("aggressive BUY sweep into standing ASK wall must emit collision");
        assert_eq!(hit.kind, "absorption");
        assert_eq!(hit.side, "sell");
        assert!(hit.label.as_deref().unwrap_or("").contains("Wall-Sweep Hit"));

        // Second sweep 5s later within same bucket MUST be suppressed by 20s cooldown.
        assert!(detect_wall_sweep_collision(&sweep, &walls, &mut cd, sweep.at + 5_000).is_none());
        // Distinct wall at a different price level ($102,000) MUST NOT be suppressed by $100,000 bucket cooldown!
        let far_walls = vec![ActiveWallSnapshot {
            coin: "BTC",
            market: "binance-perp:BTCUSDT",
            side: "sell",
            price: 102_000.0,
            usd: 2_500_000.0,
            peak_usd: 2_500_000.0,
            filled_usd: 0.0,
            dwell_s: 45,
            moved_bins: 0,
            status: "standing",
        }];
        let mut far_sweep = sweep.clone();
        far_sweep.price = 101_950.0;
        far_sweep.end_price = Some(102_020.0);
        assert!(
            detect_wall_sweep_collision(&far_sweep, &far_walls, &mut cd, sweep.at + 5_000).is_some(),
            "distinct wall price bucket must fire independently"
        );
        // After 25s cooldown expires, original $100k bucket fires again cleanly.
        assert!(detect_wall_sweep_collision(&sweep, &walls, &mut cd, sweep.at + 25_000).is_some());
    }

    #[test]
    fn aggregate_liquidity_magnets_clusters_l2_and_hyperliquid_orders_with_distance_and_imbalance() {
        let l2 = vec![
            ActiveWallSnapshot {
                coin: "BTC",
                market: "binance-perp:BTCUSDT",
                side: "sell",
                price: 101_000.0,
                usd: 3_000_000.0,
                peak_usd: 3_000_000.0,
                filled_usd: 0.0,
                dwell_s: 60,
                moved_bins: 0,
                status: "standing",
            },
            ActiveWallSnapshot {
                coin: "BTC",
                market: "binance-spot:BTCUSDT",
                side: "buy",
                price: 99_000.0,
                usd: 4_500_000.0,
                peak_usd: 4_500_000.0,
                filled_usd: 0.0,
                dwell_s: 90,
                moved_bins: 0,
                status: "moved_up",
            },
        ];
        let hl_orders = vec![
            json!({
                "coin": "BTC",
                "side": "sell",
                "price": 101_050.0,
                "usd": 1_500_000.0,
                "label": "AlphaDesk",
                "orderType": "Limit",
            }),
            json!({
                "coin": "BTC",
                "side": "buy",
                "price": 97_500.0,
                "usd": 1_000_000.0,
                "label": "BullWhale",
                "orderType": "Limit",
            }),
            json!({
                "coin": "BTC",
                "side": "sell",
                "price": 98_500.0,
                "usd": 5_000_000.0,
                "label": "StopWhale",
                "isTrigger": true,
                "orderType": "Stop Market",
            }),
        ];
        let map = aggregate_liquidity_magnets("BTC", 100_000.0, &l2, &hl_orders, 15.0);
        assert_eq!(map["coin"], "BTC");
        assert_eq!(map["asks"].as_array().unwrap().len(), 1, "101000 & 101050 (5bp apart) must merge and ignore isTrigger stops");
        assert!((map["asks"][0]["totalUsd"].as_f64().unwrap() - 4_500_000.0).abs() < 1.0);
        assert_eq!(map["asks"][0]["venues"].as_array().unwrap().len(), 2);
        assert_eq!(map["bids"].as_array().unwrap().len(), 2);
        assert!((map["bidTotalUsd"].as_f64().unwrap() - 5_500_000.0).abs() < 1.0);
        assert!((map["askTotalUsd"].as_f64().unwrap() - 4_500_000.0).abs() < 1.0);
        assert!(map["imbalancePct"].as_f64().unwrap() > 0.0, "more bids than asks -> positive imbalance");
        assert_eq!(map["nearestAskMagnet"]["venues"].as_array().unwrap().len(), 2);
    }
}

const WALL_SWEEP_MIN_USD: f64 = 200_000.0;
const WALL_SWEEP_WALL_MIN_USD: f64 = 500_000.0;
const WALL_SWEEP_MAX_DIST_BP: f64 = 15.0;
const WALL_SWEEP_COOLDOWN_MS: i64 = 20_000;

/// Detects when a large aggressive whale sweep/print strikes within 15bp of an opposite-side
/// standing L2 wall (`>= $500K`), returning an `absorption` WhaleEventRow with 20s deduplication.
pub fn detect_wall_sweep_collision(
    ev: &WhaleEventRow,
    active_walls: &[ActiveWallSnapshot],
    cooldowns: &mut HashMap<(String, bool, i64), i64>,
    now: i64,
) -> Option<WhaleEventRow> {
    if !ev.usd.is_finite() || ev.usd < WALL_SWEEP_MIN_USD || !ev.price.is_finite() || ev.price <= 0.0 {
        return None;
    }
    let sweep_is_buy = ev.side == "buy";
    let target_wall_side = if sweep_is_buy { "sell" } else { "buy" };
    let strike_lo = ev.price.min(ev.end_price.unwrap_or(ev.price));
    let strike_hi = ev.price.max(ev.end_price.unwrap_or(ev.price));

    let best = active_walls
        .iter()
        .filter(|w| w.side == target_wall_side && w.usd >= WALL_SWEEP_WALL_MIN_USD && w.price > 0.0)
        .filter(|w| {
            let tol = w.price * (WALL_SWEEP_MAX_DIST_BP / 10_000.0);
            w.price >= strike_lo - tol && w.price <= strike_hi + tol
        })
        .max_by(|a, b| a.usd.total_cmp(&b.usd))?;

    let wall_is_bid = best.side == "buy";
    let bucket = (best.price.ln() / 0.0015).round() as i64;
    let key = (ev.coin.clone(), wall_is_bid, bucket);
    if cooldowns
        .get(&key)
        .is_some_and(|&last| now.saturating_sub(last) < WALL_SWEEP_COOLDOWN_MS)
    {
        return None;
    }
    if cooldowns.len() > 256 {
        cooldowns.retain(|_, &mut t| now.saturating_sub(t) < WALL_SWEEP_COOLDOWN_MS * 3);
    }
    cooldowns.insert(key, now);

    let wall_venue = best.market.split(':').next().unwrap_or("binance-perp");
    Some(WhaleEventRow {
        id: format!("ws:{}:{}:{}:{}", ev.coin, if wall_is_bid { 'b' } else { 'a' }, bucket, now),
        at: now,
        coin: ev.coin.clone(),
        market: best.market.to_string(),
        venue: wall_venue.to_string(),
        market_kind: if wall_venue.ends_with("-spot") { "spot".into() } else { "perp".into() },
        kind: "absorption".into(),
        side: best.side.to_string(),
        price: best.price,
        end_price: None,
        qty: ev.usd / best.price.max(1e-9),
        usd: ev.usd,
        prints: ev.prints,
        label: Some(format!(
            "Wall-Sweep Hit · ${} {} sweep into ${} {} wall ({})",
            format_turnover(ev.usd),
            if sweep_is_buy { "BUY" } else { "SELL" },
            format_turnover(best.usd),
            if wall_is_bid { "bid" } else { "ask" },
            wall_venue,
        )),
        wallet: ev.wallet.clone(),
    })
}

fn friendly_venue_label(raw: &str) -> String {
    match raw {
        "binance-perp" => "Binance Perp".into(),
        "binance-spot" => "Binance Spot".into(),
        "bybit-perp" => "Bybit Perp".into(),
        "okx-perp" => "OKX Perp".into(),
        "coinbase-spot" => "Coinbase".into(),
        "hyperliquid-perp" => "Hyperliquid".into(),
        other => other.to_string(),
    }
}

/// Aggregates active cross-exchange L2 walls and Hyperliquid resting whale orders into a unified
/// price-bucketed Liquidity Magnet Ladder with distance % from mid and bid/ask imbalance.
pub fn aggregate_liquidity_magnets(
    coin: &str,
    mid_price: f64,
    l2_walls: &[ActiveWallSnapshot],
    hl_orders: &[Value],
    bucket_bp: f64,
) -> Value {
    struct Entry {
        is_bid: bool,
        price: f64,
        usd: f64,
        venue: String,
        note: String,
    }
    let mut raw: Vec<Entry> = Vec::with_capacity(l2_walls.len() + hl_orders.len());
    for w in l2_walls {
        if w.price.is_finite() && w.price > 0.0 && w.usd.is_finite() && w.usd > 0.0 {
            let venue_id = w.market.split(':').next().unwrap_or("binance-perp");
            raw.push(Entry {
                is_bid: w.side == "buy",
                price: w.price,
                usd: w.usd,
                venue: friendly_venue_label(venue_id),
                note: format!("L2 {}", w.status.replace('_', " ")),
            });
        }
    }
    for o in hl_orders {
        if o["isTrigger"].as_bool() == Some(true) {
            continue;
        }
        let px = o["price"].as_f64().unwrap_or(0.0);
        let usd = o["usd"].as_f64().unwrap_or(0.0);
        let side = o["side"].as_str().unwrap_or("");
        if px.is_finite() && px > 0.0 && usd.is_finite() && usd > 0.0 && (side == "buy" || side == "sell") {
            let lbl = o["label"].as_str().filter(|s| !s.is_empty()).unwrap_or("HL Whale");
            let otype = o["orderType"].as_str().unwrap_or("Limit");
            raw.push(Entry {
                is_bid: side == "buy",
                price: px,
                usd,
                venue: "Hyperliquid".into(),
                note: format!("{lbl} ({otype})"),
            });
        }
    }

    let eff_mid = if mid_price.is_finite() && mid_price > 0.0 {
        mid_price
    } else if !raw.is_empty() {
        let mut pxs: Vec<f64> = raw.iter().map(|e| e.price).collect();
        pxs.sort_by(f64::total_cmp);
        pxs[pxs.len() / 2]
    } else {
        0.0
    };
    let step = (eff_mid * (bucket_bp.clamp(2.0, 100.0) / 10_000.0)).max(1e-8);

    struct Cluster {
        is_bid: bool,
        weighted_px_sum: f64,
        total_usd: f64,
        venues: Vec<String>,
        sources: usize,
        top_usd: f64,
        top_note: String,
    }
    raw.sort_by(|a, b| a.is_bid.cmp(&b.is_bid).then_with(|| a.price.total_cmp(&b.price)));
    let mut clusters: Vec<Cluster> = Vec::new();
    for e in raw {
        let merge_last = clusters.last().is_some_and(|c| {
            c.is_bid == e.is_bid && {
                let centroid = c.weighted_px_sum / c.total_usd.max(1e-9);
                (e.price - centroid).abs() <= step
            }
        });
        if merge_last && let Some(b) = clusters.last_mut() {
            b.weighted_px_sum += e.price * e.usd;
            b.total_usd += e.usd;
            b.sources += 1;
            if !b.venues.contains(&e.venue) {
                b.venues.push(e.venue);
            }
            if e.usd > b.top_usd {
                b.top_usd = e.usd;
                b.top_note = e.note;
            }
        } else {
            clusters.push(Cluster {
                is_bid: e.is_bid,
                weighted_px_sum: e.price * e.usd,
                total_usd: e.usd,
                venues: vec![e.venue],
                sources: 1,
                top_usd: e.usd,
                top_note: e.note,
            });
        }
    }

    let mut asks: Vec<Value> = Vec::new();
    let mut bids: Vec<Value> = Vec::new();
    let mut ask_total = 0.0f64;
    let mut bid_total = 0.0f64;

    for b in clusters {
        let px = b.weighted_px_sum / b.total_usd.max(1e-9);
        let dist_pct = if eff_mid > 0.0 {
            ((px - eff_mid) / eff_mid) * 100.0
        } else {
            0.0
        };
        let mut venues = b.venues;
        venues.sort();
        let item = json!({
            "side": if b.is_bid { "bid" } else { "ask" },
            "price": px,
            "distancePct": (dist_pct * 100.0).round() / 100.0,
            "totalUsd": b.total_usd,
            "venues": venues,
            "sources": b.sources,
            "topNote": b.top_note,
        });
        if b.is_bid {
            bid_total += b.total_usd;
            bids.push(item);
        } else {
            ask_total += b.total_usd;
            asks.push(item);
        }
    }

    // Sort asks ascending from mid (nearest ask first), bids descending from mid (nearest bid first).
    asks.sort_by(|a, b| {
        a["price"]
            .as_f64()
            .unwrap_or(0.0)
            .total_cmp(&b["price"].as_f64().unwrap_or(0.0))
    });
    bids.sort_by(|a, b| {
        b["price"]
            .as_f64()
            .unwrap_or(0.0)
            .total_cmp(&a["price"].as_f64().unwrap_or(0.0))
    });

    // Keep top 8 nearest/largest magnets per side
    asks.truncate(8);
    bids.truncate(8);

    let total = bid_total + ask_total;
    let imbalance_pct = if total > 0.0 {
        (((bid_total - ask_total) / total) * 1000.0).round() / 10.0
    } else {
        0.0
    };
    let nearest_ask = asks.first().cloned();
    let nearest_bid = bids.first().cloned();

    json!({
        "now": now_ms(),
        "coin": coin,
        "midPrice": (eff_mid > 0.0).then_some(eff_mid),
        "bidTotalUsd": bid_total,
        "askTotalUsd": ask_total,
        "imbalancePct": imbalance_pct,
        "nearestAskMagnet": nearest_ask,
        "nearestBidMagnet": nearest_bid,
        "asks": asks,
        "bids": bids,
    })
}

#[derive(Deserialize)]
pub struct LiquidityMapQuery {
    pub coin: Option<String>,
}

/// `GET /api/whales/liquidity-map?coin=BTC` — unified Cross-Exchange Liquidity Magnet Ladder.
pub async fn liquidity_map(
    State(state): State<AppState>,
    Query(q): Query<LiquidityMapQuery>,
) -> ApiResult<Json<Value>> {
    let coin = q
        .coin
        .as_deref()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "BTC".to_string());
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits, like BTC"));
    }
    Ok(Json(build_liquidity_map_for_state(&state, &coin)))
}

pub fn build_liquidity_map_for_state(state: &AppState, coin: &str) -> Value {
    let now = now_ms();
    let l2_walls = state
        .whales
        .as_ref()
        .map(|w| w.active_walls_for_coin(coin, now))
        .unwrap_or_default();
    let hl_snap = state
        .hl_whales
        .as_ref()
        .map(|h| h.snapshot(Some(coin)))
        .unwrap_or_else(|| json!({ "orders": [] }));
    let hl_orders = hl_snap["orders"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    let mid = state
        .whales
        .as_ref()
        .and_then(|w| w.latest_price(coin, now))
        .or_else(|| state.hl_whales.as_ref().and_then(|h| h.latest_mark_px(coin, 5 * 60_000)))
        .unwrap_or(0.0);
    aggregate_liquidity_magnets(coin, mid, &l2_walls, hl_orders, 15.0)
}
