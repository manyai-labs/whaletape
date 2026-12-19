//! Optional keyless Hyperliquid whale wallet attribution & position poller (Track 2C).
//!
//! 100% public & keyless — zero API keys, zero private keys, zero authentication:
//! - Seeds up to 12 top active accounts from `GET https://stats-data.hyperliquid.xyz/Mainnet/leaderboard`
//!   (refreshed every 30 minutes) plus the HLP Vault (`0xdfc24b077bc1425ad1dea75bcb6f8158e10df303`).
//! - Dynamically tracks Hyperliquid wallets observed executing >= $100K prints on the shared
//!   `TradeHub` (capped at 24 tracked wallets with deterministic LRU eviction of non-seeded wallets).
//! - Polls `POST https://api.hyperliquid.xyz/info` strictly paced to at most 1 request every
//!   3 seconds (~20 req/min, < 2% of Hyperliquid's 1,200/min IP budget):
//!   - `clearinghouseState` for every tracked wallet (tracking all open positions for accurate
//!     delta diffing, exposing positions >= $50K in the public snapshot).
//!   - `frontendOpenOrders` for the top 6 wallets by `accountValue` (keeping orders >= $250K).
//!   - `vaultDetails` for the HLP Vault summary (refreshed every 10 minutes).
//! - Detects meaningful position deltas (>= $250K open, add, reduce, flip, or close) and emits
//!   wallet-attributed `WhaleEventRow` entries via the server whale emitter.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::StatusCode;
use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::{sleep, Instant};
use tradoor_core::format::{format_price, format_turnover};
use tradoor_store::now_ms;
use tradoor_venues::Venue;

use crate::dns::Doh;
use crate::trade_hub::NormalizedTrade;
use crate::whales::WhaleEventRow;

const INFO_URL: &str = tradoor_venues::hyperliquid::INFO;
const LEADERBOARD_URL: &str = "https://stats-data.hyperliquid.xyz/Mainnet/leaderboard";
pub(crate) const HLP_VAULT_ADDRESS: &str = "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303";
const HLP_VAULT_LABEL: &str = "HLP Vault";

const MAX_TRACKED_WALLETS: usize = 24;
const MAX_WATCHED_WALLETS: usize = 24;
const LEADERBOARD_SEED_COUNT: usize = 12;
const LEADERBOARD_INDEX_LIMIT: usize = 500;
const OPEN_ORDERS_TOP_WALLETS: usize = 6;
const DYNAMIC_TRADE_MIN_USD: f64 = 100_000.0;
const MIN_POSITION_USD: f64 = 50_000.0;
const MIN_ORDER_USD: f64 = 250_000.0;
const EVENT_DELTA_MIN_USD: f64 = 250_000.0;
const MAX_ORDERS_PER_WALLET: usize = 40;
const SNAPSHOT_MAX_POSITIONS: usize = 200;
const SNAPSHOT_MAX_ORDERS: usize = 100;
const MAX_RECENT_CHANGES: usize = 40;
const SNAPSHOT_DB_INTERVAL_MS: i64 = 15 * 60_000;
const PROFILE_CACHE_TTL: Duration = Duration::from_secs(15);
const PROFILE_CACHE_MAX: usize = 64;

/// Strict pacing: at most 1 `/info` request every 3 seconds (~20 req/min).
const POLL_INTERVAL: Duration = Duration::from_secs(3);
const BACKOFF_INTERVAL: Duration = Duration::from_secs(30);
const LEADERBOARD_REFRESH: Duration = Duration::from_secs(30 * 60);
const HLP_REFRESH: Duration = Duration::from_secs(10 * 60);
const OPEN_ORDERS_REFRESH_MS: i64 = 90_000;
const INFO_TIMEOUT: Duration = Duration::from_secs(15);
const LEADERBOARD_TIMEOUT: Duration = Duration::from_secs(60);

type Emitter = Arc<dyn Fn(WhaleEventRow) + Send + Sync>;

/// Validate and normalize a 20-byte EVM hex wallet address to lowercase `0x...`.
pub(crate) fn normalize_wallet(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.len() != 42 {
        return None;
    }
    let hex = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))?;
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(format!("0x{}", hex.to_ascii_lowercase()))
}

/// Truncated address for compact labels: `0x1234…abcd`.
pub(crate) fn short_wallet(addr: &str) -> String {
    if addr.len() <= 10 {
        return addr.to_string();
    }
    match (addr.get(..6), addr.get(addr.len() - 4..)) {
        (Some(head), Some(tail)) => format!("{head}…{tail}"),
        _ => addr.to_string(),
    }
}

/// Map Hyperliquid native coin names (`BTC`, `kPEPE`, `xyz:SP500`) to canonical Tradoor coin ids.
pub(crate) fn canonical_coin(raw: &str) -> String {
    let trimmed = raw.trim();
    let base = trimmed.split_once(':').map_or(trimmed, |(_, b)| b);
    tradoor_venues::hyperliquid::base_of(base).to_ascii_uppercase()
}

pub(crate) fn sanitize_display_name(raw: Option<&str>) -> Option<String> {
    let cleaned: String = raw?
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .chars()
        .take(32)
        .collect();
    (!cleaned.is_empty()).then_some(cleaned)
}

fn parse_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
    .filter(|x| x.is_finite())
}

fn parse_pos_f64(v: &Value) -> Option<f64> {
    parse_f64(v).filter(|x| *x > 0.0)
}

/// Zero-Value-allocation serde helper for numeric strings or JSON numbers in the 38 MB leaderboard.
fn de_opt_f64<'de, D>(deserializer: D) -> Result<Option<f64>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptF64Visitor;
    impl<'de> Visitor<'de> for OptF64Visitor {
        type Value = Option<f64>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a float, integer, numeric string, or null")
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
            d.deserialize_any(self)
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            Ok(v.is_finite().then_some(v))
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v as f64))
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v as f64))
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(v.trim().parse::<f64>().ok().filter(|x| x.is_finite()))
        }
    }
    deserializer.deserialize_option(OptF64Visitor)
}

// ---------------------------------------------------------------- Parsed Upstream Shapes

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowPerf {
    pub pnl: f64,
    pub roi: f64,
    pub vlm: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowPerformances {
    pub day: WindowPerf,
    pub week: WindowPerf,
    pub month: WindowPerf,
    pub all_time: WindowPerf,
}

impl WindowPerformances {
    pub fn by_name(&self, window: &str) -> WindowPerf {
        match window {
            "day" | "24h" => self.day,
            "week" | "7d" => self.week,
            "allTime" | "all" => self.all_time,
            _ => self.month,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SmartWalletEntry {
    pub address: String,
    pub account_value: f64,
    pub display_name: Option<String>,
    pub windows: WindowPerformances,
    pub smart_score: f64,
    pub consistency: f64,
}

/// Deterministic Smart Money score (0..=100) + multi-window consistency (0..=1).
/// Rewards sustained positive ROI, scaled realized PnL, active volume, and multi-window
/// green consistency while dampening micro-account ROI gaming and dormant treasuries.
pub fn compute_smart_score(
    account_value: f64,
    day: &WindowPerf,
    week: &WindowPerf,
    month: &WindowPerf,
    all_time: &WindowPerf,
) -> (f64, f64) {
    let signed_log = |v: f64, scale: f64| -> f64 {
        if !v.is_finite() || v == 0.0 {
            return 0.0;
        }
        v.signum() * (1.0 + (v.abs() / scale)).ln()
    };

    let green = [day.pnl, week.pnl, month.pnl, all_time.pnl]
        .iter()
        .filter(|&&p| p.is_finite() && p > 0.0)
        .count();
    let consistency = (green as f64) / 4.0;

    let cap_factor = (account_value.max(0.0) / 100_000.0).clamp(0.0, 1.0).sqrt();
    let eff_vlm = month.vlm.max(week.vlm * 4.0).max(day.vlm * 20.0).max(0.0);
    let act_factor = (eff_vlm / 2_000_000.0).clamp(0.0, 1.0).sqrt();

    let roi_m = month.roi.clamp(-1.0, 5.0);
    let roi_a = all_time.roi.clamp(-1.0, 10.0);
    let roi_w = week.roi.clamp(-1.0, 3.0);
    let roi_pts = (roi_m / (roi_m.abs() + 0.35)) * 16.0
        + (roi_a / (roi_a.abs() + 0.80)) * 12.0
        + (roi_w / (roi_w.abs() + 0.15)) * 7.0;
    let roi_norm = ((roi_pts + 35.0) * 0.5).clamp(0.0, 35.0);

    let pnl_raw = signed_log(month.pnl, 25_000.0) * 5.0 + signed_log(all_time.pnl, 100_000.0) * 4.0;
    let pnl_norm = (((pnl_raw / (pnl_raw.abs() + 18.0)) + 1.0) * 17.5).clamp(0.0, 35.0);

    let raw = (roi_norm + pnl_norm + consistency * 20.0 + act_factor * 10.0).clamp(0.0, 100.0);
    let credibility = 0.25 + 0.75 * cap_factor * (0.35 + 0.65 * act_factor);
    let score = (raw * credibility).clamp(0.0, 100.0);
    ((score * 10.0).round() / 10.0, consistency)
}

/// Estimates how copyable a wallet is at 1m–5m execution lag from its edge-per-dollar-traded
/// (bps) and monthly equity turnover. Penalizes HFT / market-making / latency-arb bots whose
/// turnover is huge (>200x equity/month) with thin edge (<4 bps), and rewards positional/swing
/// traders with sustained bps-per-dollar alpha.
pub fn compute_copyability_score(
    account_value: f64,
    month: &WindowPerf,
    all_time: &WindowPerf,
) -> (f64, &'static str) {
    let eff_pnl = if month.vlm > 10_000.0 { month.pnl } else { all_time.pnl };
    let eff_vlm = if month.vlm > 10_000.0 { month.vlm } else { all_time.vlm };
    if !eff_pnl.is_finite() || !eff_vlm.is_finite() || eff_vlm < 10_000.0 || eff_pnl <= 0.0 {
        return (0.0, "unprofitable");
    }
    let edge_bps = (eff_pnl / eff_vlm) * 10_000.0;
    let equity_base = if account_value.is_finite() && account_value > 0.0 {
        account_value.max(100.0)
    } else {
        50_000.0
    };
    let turnover = eff_vlm / equity_base;
    let style = if turnover > 200.0 || edge_bps < 4.0 {
        "hft_mm"
    } else if turnover <= 45.0 && edge_bps >= 20.0 {
        "swing"
    } else {
        "active"
    };
    // Edge score: 25+ bps -> near full 60 pts; <3 bps -> <10 pts.
    let edge_pts = ((edge_bps / (edge_bps + 15.0)) * 60.0).clamp(0.0, 60.0);
    // Turnover penalty: <=30x -> full 40 pts; 200x -> ~10 pts; 1000x -> ~2 pts.
    let turn_pts = (40.0 / (1.0 + (turnover / 65.0).powi(2))).clamp(0.0, 40.0);
    let mut score = (edge_pts + turn_pts).clamp(0.0, 100.0);
    if all_time.pnl < 0.0 {
        score *= 0.65;
    }
    ((score * 10.0).round() / 10.0, style)
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SmartMoneyCoinSummary {
    pub coin: String,
    pub smart_long_usd: f64,
    pub smart_short_usd: f64,
    pub net_usd: f64,
    pub long_wallets: usize,
    pub short_wallets: usize,
    pub avg_smart_score: f64,
    pub skew: f64,
    pub recent_buy_changes_usd: f64,
    pub recent_sell_changes_usd: f64,
    pub recent_flips_long: usize,
    pub recent_flips_short: usize,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SmartMoneyConsensusFlip {
    pub at: i64,
    pub coin: String,
    pub direction: String, // "long" | "short"
    pub wallet_count: usize,
    pub total_usd: f64,
    pub avg_smart_score: f64,
    pub wallets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
struct LeaderboardEntry {
    address: String,
    account_value: f64,
    display_name: Option<String>,
    day_volume: f64,
}

struct RawLeaderboardRow<'a> {
    eth_address: std::borrow::Cow<'a, str>,
    account_value: Option<f64>,
    display_name: Option<std::borrow::Cow<'a, str>>,
    windows: WindowPerformances,
}

#[derive(Deserialize)]
struct RawWindowPerf {
    #[serde(default, deserialize_with = "de_opt_f64")]
    pnl: Option<f64>,
    #[serde(default, deserialize_with = "de_opt_f64")]
    roi: Option<f64>,
    #[serde(default, deserialize_with = "de_opt_f64")]
    vlm: Option<f64>,
}

fn clean_opt(v: Option<f64>) -> f64 {
    v.filter(|x| x.is_finite()).unwrap_or(0.0)
}

fn de_window_performances<'de, D: Deserializer<'de>>(d: D) -> Result<WindowPerformances, D::Error> {
    struct SeqVisitor;
    impl<'de> Visitor<'de> for SeqVisitor {
        type Value = WindowPerformances;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("array of [window, perf] tuples")
        }
        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut out = WindowPerformances::default();
            while let Some((name, p)) = seq.next_element::<(std::borrow::Cow<'de, str>, RawWindowPerf)>()? {
                let perf = WindowPerf {
                    pnl: clean_opt(p.pnl),
                    roi: clean_opt(p.roi),
                    vlm: clean_opt(p.vlm).max(0.0),
                };
                match name.as_ref() {
                    "day" => out.day = perf,
                    "week" => out.week = perf,
                    "month" => out.month = perf,
                    "allTime" => out.all_time = perf,
                    _ => {}
                }
            }
            Ok(out)
        }
    }
    d.deserialize_seq(SeqVisitor)
}

impl<'de> Deserialize<'de> for RawLeaderboardRow<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire<'a> {
            #[serde(rename = "ethAddress", default, borrow)]
            eth_address: std::borrow::Cow<'a, str>,
            #[serde(rename = "accountValue", default, deserialize_with = "de_opt_f64")]
            account_value: Option<f64>,
            #[serde(rename = "displayName", default, borrow)]
            display_name: Option<std::borrow::Cow<'a, str>>,
            #[serde(rename = "windowPerformances", default, deserialize_with = "de_window_performances")]
            windows: WindowPerformances,
        }
        let w = Wire::deserialize(deserializer)?;
        Ok(RawLeaderboardRow {
            eth_address: w.eth_address,
            account_value: w.account_value,
            display_name: w.display_name,
            windows: w.windows,
        })
    }
}

fn ingest_leaderboard_row(dedup: &mut HashMap<String, SmartWalletEntry>, row: RawLeaderboardRow<'_>) {
    let Some(address) = normalize_wallet(&row.eth_address) else { return };
    if address == HLP_VAULT_ADDRESS {
        return;
    }
    let Some(account_value) = row.account_value.filter(|v| v.is_finite() && *v > 0.0) else {
        return;
    };
    let windows = row.windows;
    let display_name = sanitize_display_name(row.display_name.as_deref());
    let (smart_score, consistency) = compute_smart_score(
        account_value,
        &windows.day,
        &windows.week,
        &windows.month,
        &windows.all_time,
    );
    dedup
        .entry(address.clone())
        .and_modify(|e| {
            if account_value > e.account_value {
                e.account_value = account_value;
            }
            if windows.day.vlm > e.windows.day.vlm {
                e.windows.day = windows.day;
            }
            if windows.week.vlm > e.windows.week.vlm {
                e.windows.week = windows.week;
            }
            if windows.month.vlm > e.windows.month.vlm {
                e.windows.month = windows.month;
            }
            if windows.all_time.vlm > e.windows.all_time.vlm {
                e.windows.all_time = windows.all_time;
            }
            if e.display_name.is_none() {
                e.display_name = display_name.clone();
            }
            let (sc, cons) = compute_smart_score(
                e.account_value,
                &e.windows.day,
                &e.windows.week,
                &e.windows.month,
                &e.windows.all_time,
            );
            e.smart_score = sc;
            e.consistency = cons;
        })
        .or_insert(SmartWalletEntry {
            address,
            account_value,
            display_name,
            windows,
            smart_score,
            consistency,
        });
}

/// Streaming deserializer for `{ "leaderboardRows": [...] }` that folds rows directly into
/// `dedup` without allocating an intermediate `Vec<RawLeaderboardRow>` over the ~40MB JSON payload.
struct StreamingLeaderboard {
    dedup: HashMap<String, SmartWalletEntry>,
}

impl<'de> Deserialize<'de> for StreamingLeaderboard {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RowsSeed<'a>(&'a mut HashMap<String, SmartWalletEntry>);
        impl<'de> de::DeserializeSeed<'de> for RowsSeed<'_> {
            type Value = ();
            fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
                struct SeqVis<'a>(&'a mut HashMap<String, SmartWalletEntry>);
                impl<'de> Visitor<'de> for SeqVis<'_> {
                    type Value = ();
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str("leaderboardRows array")
                    }
                    fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                        while let Some(row) = seq.next_element::<RawLeaderboardRow<'de>>()? {
                            ingest_leaderboard_row(self.0, row);
                        }
                        Ok(())
                    }
                }
                deserializer.deserialize_seq(SeqVis(self.0))
            }
        }

        struct TopVis;
        impl<'de> Visitor<'de> for TopVis {
            type Value = StreamingLeaderboard;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("leaderboard object")
            }
            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut dedup = HashMap::new();
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    if key == "leaderboardRows" {
                        map.next_value_seed(RowsSeed(&mut dedup))?;
                    } else {
                        let _ = map.next_value::<de::IgnoredAny>()?;
                    }
                }
                Ok(StreamingLeaderboard { dedup })
            }
        }
        deserializer.deserialize_map(TopVis)
    }
}

/// Parse Hyperliquid's full 4-window leaderboard JSON into deduplicated, scored `SmartWalletEntry` rows
/// (excluding the HLP vault), keeping up to `limit` top accounts across smart score, PnL, and equity.
pub fn parse_leaderboard_full(bytes: &[u8], limit: usize) -> anyhow::Result<Vec<SmartWalletEntry>> {
    let StreamingLeaderboard { dedup } = serde_json::from_slice(bytes)?;

    let mut all: Vec<SmartWalletEntry> = dedup.into_values().collect();
    if all.len() <= limit {
        all.sort_by(|a, b| {
            b.smart_score
                .total_cmp(&a.smart_score)
                .then_with(|| b.account_value.total_cmp(&a.account_value))
                .then_with(|| a.address.cmp(&b.address))
        });
        return Ok(all);
    }

    // Retain union of top smart-score traders, top monthly PnL traders, and top active equity whales.
    let mut keep: HashSet<String> = HashSet::with_capacity(limit);
    let slice_n = (limit / 2).max(1);
    let mut by_score: Vec<usize> = (0..all.len()).collect();
    by_score.sort_by(|&i, &j| {
        all[j]
            .smart_score
            .total_cmp(&all[i].smart_score)
            .then_with(|| all[j].windows.month.pnl.total_cmp(&all[i].windows.month.pnl))
    });
    for &idx in by_score.iter().take(slice_n) {
        keep.insert(all[idx].address.clone());
    }
    let mut by_pnl: Vec<usize> = (0..all.len()).collect();
    by_pnl.sort_by(|&i, &j| all[j].windows.month.pnl.total_cmp(&all[i].windows.month.pnl));
    for &idx in by_pnl.iter().take(limit / 4) {
        if keep.len() >= limit {
            break;
        }
        keep.insert(all[idx].address.clone());
    }
    let mut by_eq: Vec<usize> = (0..all.len()).collect();
    by_eq.sort_by(|&i, &j| {
        (all[j].windows.day.vlm > 0.0)
            .cmp(&(all[i].windows.day.vlm > 0.0))
            .then_with(|| all[j].account_value.total_cmp(&all[i].account_value))
    });
    for &idx in &by_eq {
        if keep.len() >= limit {
            break;
        }
        keep.insert(all[idx].address.clone());
    }

    let mut out: Vec<SmartWalletEntry> = all.into_iter().filter(|e| keep.contains(&e.address)).collect();
    out.sort_by(|a, b| {
        b.smart_score
            .total_cmp(&a.smart_score)
            .then_with(|| b.account_value.total_cmp(&a.account_value))
            .then_with(|| a.address.cmp(&b.address))
    });
    out.truncate(limit);
    Ok(out)
}

/// Extract up to `limit` top whale wallets by `accountValue` from Hyperliquid's leaderboard JSON.
/// Prefers accounts with recent 24h trading volume (`day.vlm > 0`) so dormant bridge/treasury
/// addresses do not crowd out active perp whales, then fills remaining slots from all accounts.
#[cfg(test)]
fn parse_leaderboard(bytes: &[u8], limit: usize) -> anyhow::Result<Vec<LeaderboardEntry>> {
    let entries = parse_leaderboard_full(bytes, limit.max(LEADERBOARD_INDEX_LIMIT))?;
    Ok(seed_entries_from_full(&entries, limit))
}

fn seed_entries_from_full(entries: &[SmartWalletEntry], limit: usize) -> Vec<LeaderboardEntry> {
    let mut active: Vec<LeaderboardEntry> = Vec::new();
    let mut passive: Vec<LeaderboardEntry> = Vec::new();
    for e in entries {
        let item = LeaderboardEntry {
            address: e.address.clone(),
            account_value: e.account_value,
            display_name: e.display_name.clone(),
            day_volume: e.windows.day.vlm,
        };
        if item.day_volume > 0.0 {
            active.push(item);
        } else {
            passive.push(item);
        }
    }
    let cmp = |a: &LeaderboardEntry, b: &LeaderboardEntry| {
        b.account_value
            .total_cmp(&a.account_value)
            .then_with(|| a.address.cmp(&b.address))
    };
    active.sort_by(cmp);
    passive.sort_by(cmp);
    let mut out: Vec<LeaderboardEntry> = active.into_iter().take(limit).collect();
    if out.len() < limit {
        out.extend(passive.into_iter().take(limit - out.len()));
    }
    out
}

#[derive(Clone, Debug, PartialEq)]
struct WhalePosition {
    coin: String,
    /// Signed base coins (`> 0` long, `< 0` short).
    szi: f64,
    notional_usd: f64,
    entry_px: f64,
    mark_px: f64,
    liquidation_px: Option<f64>,
    leverage: Option<f64>,
    unrealized_pnl: f64,
}

#[derive(Clone, Debug, PartialEq)]
struct ClearinghouseSnapshot {
    account_value: f64,
    total_ntl_pos: f64,
    positions: HashMap<String, WhalePosition>,
}

fn parse_clearinghouse_state(v: &Value) -> Option<ClearinghouseSnapshot> {
    let list = v.get("assetPositions").and_then(Value::as_array)?;
    let summary = if v.get("marginSummary").is_some_and(Value::is_object) {
        &v["marginSummary"]
    } else {
        &v["crossMarginSummary"]
    };
    let account_value = parse_f64(&summary["accountValue"]).filter(|x| *x >= 0.0).unwrap_or(0.0);
    let total_ntl_pos = parse_f64(&summary["totalNtlPos"]).filter(|x| *x >= 0.0).unwrap_or(0.0);

    let mut positions = HashMap::new();
    for item in list {
        let p = item.get("position").filter(|p| p.is_object())?;
        let raw_coin = p.get("coin").and_then(Value::as_str)?;
        let coin = canonical_coin(raw_coin);
        if coin.is_empty() {
            return None;
        }
        let szi = p.get("szi").and_then(parse_f64)?;
        if szi == 0.0 {
            continue;
        }
        let raw_entry = p.get("entryPx").and_then(parse_pos_f64);
        let raw_val = p.get("positionValue").and_then(parse_f64).map(f64::abs).filter(|x| *x > 0.0);
        let notional_usd = match (raw_val, raw_entry) {
            (Some(val), _) => val,
            (None, Some(ep)) => szi.abs() * ep,
            (None, None) => return None,
        };
        if !(notional_usd.is_finite() && notional_usd > 0.0) {
            return None;
        }
        let mark_px = notional_usd / szi.abs();
        let entry_px = raw_entry.unwrap_or(mark_px);
        if !(mark_px.is_finite() && mark_px > 0.0 && entry_px.is_finite() && entry_px > 0.0) {
            return None;
        }
        let liquidation_px = parse_pos_f64(&p["liquidationPx"]);
        let leverage = parse_pos_f64(&p["leverage"]["value"]).or_else(|| parse_pos_f64(&p["leverage"]));
        let unrealized_pnl = parse_f64(&p["unrealizedPnl"]).unwrap_or(0.0);
        positions.insert(
            coin.clone(),
            WhalePosition {
                coin,
                szi,
                notional_usd,
                entry_px,
                mark_px,
                liquidation_px,
                leverage,
                unrealized_pnl,
            },
        );
    }
    Some(ClearinghouseSnapshot {
        account_value,
        total_ntl_pos,
        positions,
    })
}

#[derive(Clone, Debug, PartialEq)]
struct WhaleOrder {
    coin: String,
    side: &'static str,
    price: f64,
    usd: f64,
    reduce_only: bool,
    is_trigger: bool,
    order_type: Option<String>,
}

fn parse_frontend_open_orders(v: &Value, min_usd: f64) -> Vec<WhaleOrder> {
    let Some(list) = v.as_array() else { return Vec::new() };
    let mut out = Vec::new();
    for o in list {
        let Some(raw_coin) = o["coin"].as_str() else { continue };
        // Skip spot market identifiers like `@107` or `PURR/USDC`.
        if raw_coin.starts_with('@') || raw_coin.contains('/') {
            continue;
        }
        let coin = canonical_coin(raw_coin);
        if coin.is_empty() {
            continue;
        }
        let side = match o["side"].as_str() {
            Some("B") => "buy",
            Some("A") => "sell",
            _ => continue,
        };
        let is_trigger = o["isTrigger"].as_bool().unwrap_or(false);
        let reduce_only = o["reduceOnly"].as_bool().unwrap_or(false);
        let trigger_px = if is_trigger { parse_pos_f64(&o["triggerPx"]) } else { None };
        let Some(price) = trigger_px.or_else(|| parse_pos_f64(&o["limitPx"])) else {
            continue;
        };
        let Some(sz) = parse_pos_f64(&o["sz"]).or_else(|| parse_pos_f64(&o["origSz"])) else {
            continue;
        };
        let usd = price * sz;
        if !(usd.is_finite() && usd >= min_usd) {
            continue;
        }
        let order_type = sanitize_display_name(o["orderType"].as_str());
        out.push(WhaleOrder {
            coin,
            side,
            price,
            usd,
            reduce_only,
            is_trigger,
            order_type,
        });
    }
    out.sort_by(|a, b| b.usd.total_cmp(&a.usd).then_with(|| a.coin.cmp(&b.coin)));
    out.truncate(MAX_ORDERS_PER_WALLET);
    out
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct HlpSummary {
    vault_address: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    account_value: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    apr: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_distributable: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    leader: Option<String>,
    is_closed: bool,
    child_count: usize,
    updated_at: i64,
}

fn parse_vault_details(v: &Value, now: i64) -> Option<HlpSummary> {
    if !v.is_object() {
        return None;
    }
    let name = sanitize_display_name(v["name"].as_str()).unwrap_or_else(|| HLP_VAULT_LABEL.to_string());
    let vault_address = v["vaultAddress"]
        .as_str()
        .and_then(normalize_wallet)
        .unwrap_or_else(|| HLP_VAULT_ADDRESS.to_string());
    let apr = parse_f64(&v["apr"]);
    let max_distributable = parse_f64(&v["maxDistributable"]).filter(|x| *x >= 0.0);
    let leader = v["leader"].as_str().and_then(normalize_wallet);
    let is_closed = v["isClosed"].as_bool().unwrap_or(false);
    let child_count = v["relationship"]["data"]["childAddresses"]
        .as_array()
        .map_or(0, Vec::len);

    // Extract latest vault TVL from `portfolio` (preferring `"day"` window, falling back to any).
    let mut portfolio_tvl: Option<f64> = None;
    if let Some(windows) = v["portfolio"].as_array() {
        let extract = |entry: &Value| -> Option<f64> {
            let hist = entry.get(1)?.get("accountValueHistory")?.as_array()?;
            let last = hist.last()?;
            parse_pos_f64(last.get(1)?)
        };
        portfolio_tvl = windows
            .iter()
            .find(|w| w.get(0).and_then(Value::as_str) == Some("day"))
            .and_then(extract)
            .or_else(|| windows.iter().find_map(extract));
    }
    let account_value = portfolio_tvl.or(max_distributable);

    Some(HlpSummary {
        vault_address,
        name,
        account_value,
        apr,
        max_distributable,
        leader,
        is_closed,
        child_count,
        updated_at: now,
    })
}

// ---------------------------------------------------------------- State & Diff Engine

#[derive(Clone, Debug)]
struct TrackedWallet {
    address: String,
    custom_label: Option<String>,
    seeded: bool,
    pinned: bool,
    watched: bool,
    shadow_pinned: bool,
    account_value: f64,
    last_seen_ms: i64,
    last_seen_seq: u64,
    last_polled_ms: i64,
    last_orders_ms: i64,
    last_db_snap_ms: i64,
    has_baseline: bool,
    positions: HashMap<String, WhalePosition>,
    orders: Vec<WhaleOrder>,
}

impl TrackedWallet {
    fn display_label(&self) -> String {
        self.custom_label
            .clone()
            .unwrap_or_else(|| format!("HL Whale {}", short_wallet(&self.address)))
    }

    fn event_prefix(&self) -> &str {
        self.custom_label.as_deref().unwrap_or("HL Whale")
    }
}

#[derive(Clone, Debug, PartialEq)]
enum PollJob {
    Clearinghouse(String),
    OpenOrders(String),
}

#[derive(Clone, Debug)]
struct RecordedFlip {
    at: i64,
    coin: String,
    direction: &'static str,
    wallet: String,
    usd: f64,
}

struct TrackerState {
    wallets: HashMap<String, TrackedWallet>,
    hlp: Option<HlpSummary>,
    leaderboard: Vec<SmartWalletEntry>,
    leaderboard_updated_at: i64,
    last_mark_px: HashMap<String, (f64, i64)>,
    consensus_flip_cooldown: HashMap<(String, String), i64>,
    recent_flips: VecDeque<RecordedFlip>,
    recent_changes: VecDeque<WhaleEventRow>,
    updated_at: i64,
    seq: u64,
}

impl TrackerState {
    fn new(now: i64) -> Self {
        let mut state = Self {
            wallets: HashMap::new(),
            hlp: None,
            leaderboard: Vec::new(),
            leaderboard_updated_at: 0,
            last_mark_px: HashMap::new(),
            consensus_flip_cooldown: HashMap::new(),
            recent_flips: VecDeque::with_capacity(MAX_RECENT_CHANGES),
            recent_changes: VecDeque::with_capacity(MAX_RECENT_CHANGES),
            updated_at: 0,
            seq: 0,
        };
        state.seq += 1;
        state.wallets.insert(
            HLP_VAULT_ADDRESS.to_string(),
            TrackedWallet {
                address: HLP_VAULT_ADDRESS.to_string(),
                custom_label: Some(HLP_VAULT_LABEL.to_string()),
                seeded: true,
                pinned: true,
                watched: false,
                shadow_pinned: false,
                account_value: 0.0,
                last_seen_ms: now,
                last_seen_seq: state.seq,
                last_polled_ms: 0,
                last_orders_ms: 0,
                last_db_snap_ms: 0,
                has_baseline: false,
                positions: HashMap::new(),
                orders: Vec::new(),
            },
        );
        state
    }

    fn apply_leaderboard_full(&mut self, entries: Vec<SmartWalletEntry>, now: i64) {
        let seeds = seed_entries_from_full(&entries, LEADERBOARD_SEED_COUNT);
        self.leaderboard = entries;
        self.leaderboard_updated_at = now;
        self.apply_leaderboard(seeds, now);
    }

    fn apply_leaderboard(&mut self, entries: Vec<LeaderboardEntry>, now: i64) {
        for w in self.wallets.values_mut() {
            if !w.pinned {
                w.seeded = false;
            }
        }
        for entry in entries.into_iter().take(LEADERBOARD_SEED_COUNT) {
            if entry.address == HLP_VAULT_ADDRESS {
                continue;
            }
            self.seq += 1;
            let seq = self.seq;
            self.wallets
                .entry(entry.address.clone())
                .and_modify(|w| {
                    w.seeded = true;
                    w.last_seen_ms = w.last_seen_ms.max(now);
                    w.last_seen_seq = seq;
                    if w.custom_label.is_none() {
                        w.custom_label = entry.display_name.clone();
                    }
                    if !w.has_baseline || w.account_value <= 0.0 {
                        w.account_value = entry.account_value;
                    }
                })
                .or_insert(TrackedWallet {
                    address: entry.address,
                    custom_label: entry.display_name,
                    seeded: true,
                    pinned: false,
                    watched: false,
                    shadow_pinned: false,
                    account_value: entry.account_value,
                    last_seen_ms: now,
                    last_seen_seq: seq,
                    last_polled_ms: 0,
                    last_orders_ms: 0,
                    last_db_snap_ms: 0,
                    has_baseline: false,
                    positions: HashMap::new(),
                    orders: Vec::new(),
                });
        }
        self.enforce_cap();
    }

    /// Pin/unpin user-watched EVM wallets into active clearinghouse polling (capped at `MAX_WATCHED_WALLETS`).
    fn set_watched_wallets(&mut self, raw_wallets: Vec<String>, now: i64) {
        let mut next: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for raw in raw_wallets {
            if let Some(addr) = normalize_wallet(&raw) {
                if seen.insert(addr.clone()) {
                    next.push(addr);
                    if next.len() >= MAX_WATCHED_WALLETS {
                        break;
                    }
                }
            }
        }
        for w in self.wallets.values_mut() {
            w.watched = seen.contains(&w.address);
        }
        let lb_names: HashMap<&str, (&Option<String>, f64)> = self
            .leaderboard
            .iter()
            .map(|e| (e.address.as_str(), (&e.display_name, e.account_value)))
            .collect();
        for addr in next {
            if let Some(existing) = self.wallets.get_mut(&addr) {
                existing.watched = true;
                existing.last_seen_ms = existing.last_seen_ms.max(now);
                continue;
            }
            self.seq += 1;
            let seq = self.seq;
            let (label, av) = lb_names
                .get(addr.as_str())
                .map(|(n, a)| ((*n).clone(), *a))
                .unwrap_or((None, 0.0));
            self.wallets.insert(
                addr.clone(),
                TrackedWallet {
                    address: addr,
                    custom_label: label,
                    seeded: false,
                    pinned: false,
                    watched: true,
                    shadow_pinned: false,
                    account_value: av,
                    last_seen_ms: now,
                    last_seen_seq: seq,
                    last_polled_ms: 0,
                    last_orders_ms: 0,
                    last_db_snap_ms: 0,
                    has_baseline: false,
                    positions: HashMap::new(),
                    orders: Vec::new(),
                },
            );
        }
        self.enforce_cap();
    }

    /// Pin/unpin active shadow-strategy basket wallets independently of user alert watches.
    fn set_shadow_wallets(&mut self, raw_wallets: Vec<String>, now: i64) {
        let mut next: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for raw in raw_wallets {
            if let Some(addr) = normalize_wallet(&raw) {
                if seen.insert(addr.clone()) {
                    next.push(addr);
                    if next.len() >= MAX_WATCHED_WALLETS {
                        break;
                    }
                }
            }
        }
        for w in self.wallets.values_mut() {
            w.shadow_pinned = seen.contains(&w.address);
        }
        let lb_names: HashMap<&str, (&Option<String>, f64)> = self
            .leaderboard
            .iter()
            .map(|e| (e.address.as_str(), (&e.display_name, e.account_value)))
            .collect();
        for addr in next {
            if let Some(existing) = self.wallets.get_mut(&addr) {
                existing.shadow_pinned = true;
                existing.last_seen_ms = existing.last_seen_ms.max(now);
                continue;
            }
            self.seq += 1;
            let seq = self.seq;
            let (label, av) = lb_names
                .get(addr.as_str())
                .map(|(n, a)| ((*n).clone(), *a))
                .unwrap_or((None, 0.0));
            self.wallets.insert(
                addr.clone(),
                TrackedWallet {
                    address: addr,
                    custom_label: label,
                    seeded: false,
                    pinned: false,
                    watched: false,
                    shadow_pinned: true,
                    account_value: av,
                    last_seen_ms: now,
                    last_seen_seq: seq,
                    last_polled_ms: 0,
                    last_orders_ms: 0,
                    last_db_snap_ms: 0,
                    has_baseline: false,
                    positions: HashMap::new(),
                    orders: Vec::new(),
                },
            );
        }
        self.enforce_cap();
    }

    /// Return baselined active positions for the requested wallets:
    /// `wallet -> coin -> (dir: +1|-1, mark_px, notional_usd)`.
    /// Wallets without a completed baseline poll are omitted from the outer map so callers can
    /// distinguish "flat after poll" (present with empty map) from "not polled yet" (absent).
    fn active_positions_by_wallet(
        &self,
        wallets: &[String],
    ) -> HashMap<String, HashMap<String, (i8, f64, f64)>> {
        let mut out = HashMap::new();
        for raw in wallets {
            let Some(addr) = normalize_wallet(raw) else { continue };
            let Some(w) = self.wallets.get(&addr) else { continue };
            if !w.has_baseline {
                continue;
            }
            let mut pos_map = HashMap::new();
            for (coin, p) in &w.positions {
                if p.szi == 0.0 || !(p.mark_px.is_finite() && p.mark_px > 0.0) || p.notional_usd < 100.0 {
                    continue;
                }
                let dir = if p.szi > 0.0 { 1i8 } else { -1i8 };
                pos_map.insert(coin.clone(), (dir, p.mark_px, p.notional_usd));
            }
            out.insert(addr, pos_map);
        }
        out
    }

    fn observe_wallet(&mut self, raw_addr: &str, at: i64) {
        let Some(addr) = normalize_wallet(raw_addr) else { return };
        self.seq += 1;
        let seq = self.seq;
        if let Some(existing) = self.wallets.get_mut(&addr) {
            existing.last_seen_ms = existing.last_seen_ms.max(at);
            existing.last_seen_seq = seq;
            return;
        }
        self.wallets.insert(
            addr.clone(),
            TrackedWallet {
                address: addr,
                custom_label: None,
                seeded: false,
                pinned: false,
                watched: false,
                shadow_pinned: false,
                account_value: 0.0,
                last_seen_ms: at,
                last_seen_seq: seq,
                last_polled_ms: 0,
                last_orders_ms: 0,
                last_db_snap_ms: 0,
                has_baseline: false,
                positions: HashMap::new(),
                orders: Vec::new(),
            },
        );
        self.enforce_cap();
    }

    fn enforce_cap(&mut self) {
        let protected_extra = self
            .wallets
            .values()
            .filter(|w| (w.watched || w.shadow_pinned) && !w.seeded && !w.pinned)
            .count()
            .min(MAX_WATCHED_WALLETS);
        let cap = MAX_TRACKED_WALLETS + protected_extra;
        while self.wallets.len() > cap {
            let victim = self
                .wallets
                .values()
                .filter(|w| !w.seeded && !w.pinned && !w.watched && !w.shadow_pinned)
                .min_by(|a, b| {
                    a.last_seen_ms
                        .cmp(&b.last_seen_ms)
                        .then_with(|| a.last_seen_seq.cmp(&b.last_seen_seq))
                        .then_with(|| a.address.cmp(&b.address))
                })
                .map(|w| w.address.clone());
            match victim {
                Some(addr) => {
                    self.wallets.remove(&addr);
                }
                None => break,
            }
        }
    }

    fn top_order_wallets(&self) -> HashSet<String> {
        let mut ranked: Vec<&TrackedWallet> = self.wallets.values().collect();
        ranked.sort_by(|a, b| {
            b.account_value
                .total_cmp(&a.account_value)
                .then_with(|| a.address.cmp(&b.address))
        });
        ranked
            .into_iter()
            .take(OPEN_ORDERS_TOP_WALLETS)
            .map(|w| w.address.clone())
            .collect()
    }

    /// Pick the next `/info` job for this 3-second tick:
    /// 1. Any never-polled wallet's `clearinghouseState` first (highest `accountValue` first).
    /// 2. Any top-6 wallet whose `frontendOpenOrders` has not been polled in the last 90s.
    /// 3. Otherwise the stalest `clearinghouseState`.
    fn next_poll_job(&self, now: i64) -> Option<PollJob> {
        if let Some(unpolled) = self
            .wallets
            .values()
            .filter(|w| w.last_polled_ms == 0)
            .max_by(|a, b| {
                a.account_value
                    .total_cmp(&b.account_value)
                    .then_with(|| b.address.cmp(&a.address))
            })
        {
            return Some(PollJob::Clearinghouse(unpolled.address.clone()));
        }

        let top6 = self.top_order_wallets();
        if let Some(orders_target) = self
            .wallets
            .values()
            .filter(|w| {
                top6.contains(&w.address)
                    && (w.last_orders_ms == 0 || now - w.last_orders_ms >= OPEN_ORDERS_REFRESH_MS)
            })
            .min_by(|a, b| {
                a.last_orders_ms
                    .cmp(&b.last_orders_ms)
                    .then_with(|| b.account_value.total_cmp(&a.account_value))
                    .then_with(|| a.address.cmp(&b.address))
            })
        {
            return Some(PollJob::OpenOrders(orders_target.address.clone()));
        }

        self.wallets
            .values()
            .min_by(|a, b| {
                a.last_polled_ms
                    .cmp(&b.last_polled_ms)
                    .then_with(|| b.account_value.total_cmp(&a.account_value))
                    .then_with(|| a.address.cmp(&b.address))
            })
            .map(|w| PollJob::Clearinghouse(w.address.clone()))
    }

    /// Parse a raw `clearinghouseState` JSON response and diff against tracked state.
    /// Returns `None` (skipping diffing while advancing `last_polled_ms`) when the response
    /// is null, an error object, or lacks an `assetPositions` array, so transient bad payloads
    /// never emit bogus "Closed Long/Short" events.
    fn apply_clearinghouse_payload(
        &mut self,
        addr: &str,
        v: &Value,
        now: i64,
    ) -> Option<(f64, f64, usize, Vec<WhaleEventRow>)> {
        let Some(snap) = parse_clearinghouse_state(v) else {
            if let Some(w) = self.wallets.get_mut(addr) {
                w.last_polled_ms = now;
            }
            return None;
        };
        let account_value = snap.account_value;
        let total_ntl_pos = snap.total_ntl_pos;
        let positions_count = snap.positions.len();
        let events = self.apply_clearinghouse_state(addr, snap, now);
        Some((account_value, total_ntl_pos, positions_count, events))
    }

    fn apply_clearinghouse_state(
        &mut self,
        addr: &str,
        snap: ClearinghouseSnapshot,
        now: i64,
    ) -> Vec<WhaleEventRow> {
        let Some(w) = self.wallets.get_mut(addr) else {
            return Vec::new();
        };
        w.last_polled_ms = now;
        if snap.account_value > 0.0 || !w.has_baseline {
            w.account_value = snap.account_value;
        }
        for (c, p) in &snap.positions {
            if p.mark_px.is_finite() && p.mark_px > 0.0 {
                self.last_mark_px.insert(c.clone(), (p.mark_px, now));
            }
        }
        self.updated_at = self.updated_at.max(now);

        if !w.has_baseline {
            w.positions = snap.positions;
            w.has_baseline = true;
            return Vec::new();
        }

        let prefix = w.event_prefix().to_string();
        let old_positions = std::mem::replace(&mut w.positions, snap.positions);
        let mut coins: BTreeSet<String> = old_positions.keys().cloned().collect();
        coins.extend(w.positions.keys().cloned());

        let mut events = Vec::new();
        for coin in coins {
            match (old_positions.get(&coin), w.positions.get(&coin)) {
                (None, Some(new)) => {
                    if new.notional_usd >= EVENT_DELTA_MIN_USD {
                        let side = if new.szi > 0.0 { "buy" } else { "sell" };
                        let action = if new.szi > 0.0 { "Long" } else { "Short" };
                        events.push(build_position_event(
                            addr,
                            &prefix,
                            &coin,
                            side,
                            action,
                            new.mark_px,
                            new.entry_px,
                            new.liquidation_px,
                            new.szi.abs(),
                            new.notional_usd,
                            now,
                        ));
                    }
                }
                (Some(old), None) => {
                    if old.notional_usd >= EVENT_DELTA_MIN_USD {
                        let side = if old.szi > 0.0 { "sell" } else { "buy" };
                        let action = if old.szi > 0.0 { "Closed Long" } else { "Closed Short" };
                        events.push(build_position_event(
                            addr,
                            &prefix,
                            &coin,
                            side,
                            action,
                            old.mark_px,
                            old.mark_px,
                            None,
                            old.szi.abs(),
                            old.notional_usd,
                            now,
                        ));
                    }
                }
                (Some(old), Some(new)) => {
                    let delta_szi = new.szi - old.szi;
                    let delta_usd = delta_szi.abs() * new.mark_px;
                    if delta_usd >= EVENT_DELTA_MIN_USD {
                        let side = if delta_szi > 0.0 { "buy" } else { "sell" };
                        let same_dir = (old.szi > 0.0) == (new.szi > 0.0);
                        let action = if !same_dir {
                            let flip_dir = if new.szi > 0.0 { "long" } else { "short" };
                            if self.recent_flips.len() >= MAX_RECENT_CHANGES {
                                self.recent_flips.pop_back();
                            }
                            self.recent_flips.push_front(RecordedFlip {
                                at: now,
                                coin: coin.clone(),
                                direction: flip_dir,
                                wallet: addr.to_string(),
                                usd: delta_usd,
                            });
                            if new.szi > 0.0 { "Flipped Long" } else { "Flipped Short" }
                        } else if new.szi.abs() > old.szi.abs() {
                            if new.szi > 0.0 { "Long" } else { "Short" }
                        } else if old.szi > 0.0 {
                            "Reduced Long"
                        } else {
                            "Reduced Short"
                        };
                        events.push(build_position_event(
                            addr,
                            &prefix,
                            &coin,
                            side,
                            action,
                            new.mark_px,
                            new.entry_px,
                            new.liquidation_px,
                            delta_szi.abs(),
                            delta_usd,
                            now,
                        ));
                    }
                }
                (None, None) => {}
            }
        }
        for ev in &events {
            if self.recent_changes.len() >= MAX_RECENT_CHANGES {
                self.recent_changes.pop_back();
            }
            self.recent_changes.push_front(ev.clone());
        }
        events
    }

    fn take_db_snapshot_if_due(&mut self, addr: &str, force: bool, now: i64) -> Option<(f64, Vec<WhalePosition>)> {
        let w = self.wallets.get_mut(addr)?;
        if !force && now - w.last_db_snap_ms < SNAPSHOT_DB_INTERVAL_MS {
            return None;
        }
        w.last_db_snap_ms = now;
        let list: Vec<WhalePosition> = w
            .positions
            .values()
            .filter(|p| p.notional_usd >= MIN_POSITION_USD)
            .cloned()
            .collect();
        (!list.is_empty()).then_some((w.account_value, list))
    }

    fn apply_open_orders(&mut self, addr: &str, orders: Vec<WhaleOrder>, now: i64) {
        if let Some(w) = self.wallets.get_mut(addr) {
            w.last_orders_ms = now;
            w.orders = orders;
            self.updated_at = self.updated_at.max(now);
        }
    }

    fn apply_hlp(&mut self, summary: HlpSummary) {
        self.updated_at = self.updated_at.max(summary.updated_at);
        if let Some(hlp_wallet) = self.wallets.get_mut(HLP_VAULT_ADDRESS) {
            if let Some(av) = summary.account_value.filter(|v| *v > 0.0) {
                if hlp_wallet.account_value <= 0.0 {
                    hlp_wallet.account_value = av;
                }
            }
        }
        self.hlp = Some(summary);
    }

    fn snapshot(&self, coin_filter: Option<&str>) -> Value {
        let filter = coin_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(canonical_coin);

        let top6 = self.top_order_wallets();

        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct PosRow<'a> {
            wallet: &'a str,
            label: String,
            coin: &'a str,
            side: &'static str,
            size_coins: f64,
            notional_usd: f64,
            entry_px: f64,
            liquidation_px: Option<f64>,
            leverage: Option<f64>,
            unrealized_pnl: f64,
            account_value: f64,
        }

        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct OrderRow<'a> {
            wallet: &'a str,
            label: String,
            coin: &'a str,
            side: &'static str,
            price: f64,
            usd: f64,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            reduce_only: bool,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            is_trigger: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            order_type: Option<&'a str>,
        }

        let mut positions: Vec<PosRow<'_>> = Vec::new();
        let mut orders: Vec<OrderRow<'_>> = Vec::new();

        for w in self.wallets.values() {
            let label = w.display_label();
            for p in w.positions.values() {
                if p.notional_usd < MIN_POSITION_USD {
                    continue;
                }
                if filter.as_deref().is_some_and(|c| p.coin != c) {
                    continue;
                }
                positions.push(PosRow {
                    wallet: &w.address,
                    label: label.clone(),
                    coin: &p.coin,
                    side: if p.szi > 0.0 { "long" } else { "short" },
                    size_coins: p.szi.abs(),
                    notional_usd: p.notional_usd,
                    entry_px: p.entry_px,
                    liquidation_px: p.liquidation_px,
                    leverage: p.leverage,
                    unrealized_pnl: p.unrealized_pnl,
                    account_value: w.account_value,
                });
            }
            if top6.contains(&w.address) {
                for o in &w.orders {
                    if filter.as_deref().is_some_and(|c| o.coin != c) {
                        continue;
                    }
                    orders.push(OrderRow {
                        wallet: &w.address,
                        label: label.clone(),
                        coin: &o.coin,
                        side: o.side,
                        price: o.price,
                        usd: o.usd,
                        reduce_only: o.reduce_only,
                        is_trigger: o.is_trigger,
                        order_type: o.order_type.as_deref(),
                    });
                }
            }
        }

        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct CoinExposureRow {
            coin: String,
            long_usd: f64,
            short_usd: f64,
            net_usd: f64,
            long_count: usize,
            short_count: usize,
            unrealized_pnl_usd: f64,
        }

        let mut coin_agg: HashMap<String, CoinExposureRow> = HashMap::new();
        for p in &positions {
            let entry = coin_agg.entry(p.coin.to_string()).or_insert(CoinExposureRow {
                coin: p.coin.to_string(),
                long_usd: 0.0,
                short_usd: 0.0,
                net_usd: 0.0,
                long_count: 0,
                short_count: 0,
                unrealized_pnl_usd: 0.0,
            });
            if p.side == "long" {
                entry.long_usd += p.notional_usd;
                entry.net_usd += p.notional_usd;
                entry.long_count += 1;
            } else {
                entry.short_usd += p.notional_usd;
                entry.net_usd -= p.notional_usd;
                entry.short_count += 1;
            }
            entry.unrealized_pnl_usd += p.unrealized_pnl;
        }
        let mut coin_exposure: Vec<CoinExposureRow> = coin_agg.into_values().collect();
        coin_exposure.sort_by(|a, b| {
            (b.long_usd + b.short_usd)
                .total_cmp(&(a.long_usd + a.short_usd))
                .then_with(|| a.coin.cmp(&b.coin))
        });
        coin_exposure.truncate(24);

        let recent_changes: Vec<&WhaleEventRow> = self
            .recent_changes
            .iter()
            .filter(|e| filter.as_deref().is_none_or(|c| e.coin == c))
            .take(30)
            .collect();

        positions.sort_by(|a, b| {
            b.notional_usd
                .total_cmp(&a.notional_usd)
                .then_with(|| a.wallet.cmp(b.wallet))
                .then_with(|| a.coin.cmp(b.coin))
        });
        positions.truncate(SNAPSHOT_MAX_POSITIONS);

        orders.sort_by(|a, b| {
            b.usd
                .total_cmp(&a.usd)
                .then_with(|| a.wallet.cmp(b.wallet))
                .then_with(|| a.coin.cmp(b.coin))
        });
        orders.truncate(SNAPSHOT_MAX_ORDERS);

        json!({
            "trackedWallets": self.wallets.len(),
            "updatedAt": self.updated_at,
            "hlp": self.hlp,
            "positions": positions,
            "orders": orders,
            "coinExposure": coin_exposure,
            "recentChanges": recent_changes,
        })
    }

    fn leaderboard_snapshot(
        &self,
        window: &str,
        sort: &str,
        min_account_value: f64,
        limit: usize,
        query: Option<&str>,
    ) -> Value {
        let win = match window {
            "day" | "24h" => "day",
            "week" | "7d" => "week",
            "allTime" | "all" => "allTime",
            _ => "month",
        };
        let sort_key = match sort {
            "pnl" => "pnl",
            "roi" => "roi",
            "volume" | "vlm" => "volume",
            "accountValue" | "equity" => "accountValue",
            "copyability" => "copyability",
            _ => "score",
        };
        let cap = limit.clamp(1, 100);
        let q = query
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        let mut filtered: Vec<&SmartWalletEntry> = self
            .leaderboard
            .iter()
            .filter(|e| e.account_value >= min_account_value)
            .filter(|e| {
                q.as_deref().is_none_or(|needle| {
                    e.address.contains(needle)
                        || e.display_name
                            .as_deref()
                            .is_some_and(|n| n.to_ascii_lowercase().contains(needle))
                })
            })
            .collect();

        filtered.sort_by(|a, b| {
            let pa = a.windows.by_name(win);
            let pb = b.windows.by_name(win);
            let ord = match sort_key {
                "pnl" => pb.pnl.total_cmp(&pa.pnl),
                "roi" => pb.roi.total_cmp(&pa.roi),
                "volume" => pb.vlm.total_cmp(&pa.vlm),
                "accountValue" => b.account_value.total_cmp(&a.account_value),
                "copyability" => {
                    let ca = compute_copyability_score(a.account_value, &a.windows.month, &a.windows.all_time).0;
                    let cb = compute_copyability_score(b.account_value, &b.windows.month, &b.windows.all_time).0;
                    cb.total_cmp(&ca).then_with(|| b.smart_score.total_cmp(&a.smart_score))
                }
                _ => b
                    .smart_score
                    .total_cmp(&a.smart_score)
                    .then_with(|| pb.pnl.total_cmp(&pa.pnl)),
            };
            ord.then_with(|| b.account_value.total_cmp(&a.account_value))
                .then_with(|| a.address.cmp(&b.address))
        });

        let rows: Vec<Value> = filtered
            .into_iter()
            .take(cap)
            .enumerate()
            .map(|(i, e)| {
                let perf = e.windows.by_name(win);
                let live = self.wallets.get(&e.address);
                let (active_positions, total_exposure_usd, net_exposure_usd, unrealized_pnl, top_coin) =
                    if let Some(w) = live {
                        let mut count = 0usize;
                        let mut total = 0.0f64;
                        let mut net = 0.0f64;
                        let mut upnl = 0.0f64;
                        let mut best_coin: Option<(&str, f64)> = None;
                        for p in w.positions.values() {
                            if p.notional_usd < MIN_POSITION_USD {
                                continue;
                            }
                            count += 1;
                            total += p.notional_usd;
                            net += if p.szi > 0.0 { p.notional_usd } else { -p.notional_usd };
                            upnl += p.unrealized_pnl;
                            if best_coin.is_none_or(|(_, v)| p.notional_usd > v) {
                                best_coin = Some((p.coin.as_str(), p.notional_usd));
                            }
                        }
                        (count, total, net, upnl, best_coin.map(|(c, _)| c))
                    } else {
                        (0, 0.0, 0.0, 0.0, None)
                    };
                let (copyability_score, trader_style) =
                    compute_copyability_score(e.account_value, &e.windows.month, &e.windows.all_time);
                json!({
                    "rank": i + 1,
                    "wallet": e.address,
                    "displayName": e.display_name,
                    "accountValue": live.map(|w| w.account_value).filter(|v| *v > 0.0).unwrap_or(e.account_value),
                    "smartScore": e.smart_score,
                    "consistency": e.consistency,
                    "copyabilityScore": copyability_score,
                    "traderStyle": trader_style,
                    "windowPnl": perf.pnl,
                    "windowRoi": perf.roi,
                    "windowVolume": perf.vlm,
                    "windows": e.windows,
                    "isTracked": live.is_some(),
                    "activePositions": active_positions,
                    "totalExposureUsd": total_exposure_usd,
                    "netExposureUsd": net_exposure_usd,
                    "unrealizedPnl": unrealized_pnl,
                    "topCoin": top_coin,
                })
            })
            .collect();

        json!({
            "updatedAt": self.leaderboard_updated_at,
            "totalIndexed": self.leaderboard.len(),
            "window": win,
            "sort": sort_key,
            "rows": rows,
        })
    }

    /// Aggregate directional positioning & recent flips of top Smart Money wallets on `coin`
    /// (excluding HLP vault market-making inventory) for Pillar 10 of `whale_brief::score_confluence`.
    /// Requires the leaderboard to be hydrated and strictly enforces `smart_score >= 55.0`.
    fn smart_money_summary(&self, raw_coin: &str, window_min: i64, now: i64) -> Option<SmartMoneyCoinSummary> {
        if self.leaderboard.is_empty() {
            return None;
        }
        let coin = canonical_coin(raw_coin);
        let score_by_addr: HashMap<&str, f64> = self
            .leaderboard
            .iter()
            .map(|e| (e.address.as_str(), e.smart_score))
            .collect();

        let mut smart_long_usd = 0.0f64;
        let mut smart_short_usd = 0.0f64;
        let mut long_wallets = 0usize;
        let mut short_wallets = 0usize;
        let mut score_sum = 0.0f64;
        let mut scored_n = 0usize;

        for w in self.wallets.values() {
            if w.address == HLP_VAULT_ADDRESS {
                continue;
            }
            let Some(sc) = score_by_addr.get(w.address.as_str()).copied().filter(|&s| s >= 55.0) else {
                continue;
            };
            let Some(p) = w.positions.get(&coin) else { continue };
            if p.notional_usd < MIN_POSITION_USD {
                continue;
            }
            if p.szi > 0.0 {
                smart_long_usd += p.notional_usd;
                long_wallets += 1;
            } else if p.szi < 0.0 {
                smart_short_usd += p.notional_usd;
                short_wallets += 1;
            }
            score_sum += sc;
            scored_n += 1;
        }

        let cutoff = now.saturating_sub(window_min.clamp(1, 1_440) * 60_000);
        let mut recent_buy_changes_usd = 0.0f64;
        let mut recent_sell_changes_usd = 0.0f64;
        let mut recent_flips_long = 0usize;
        let mut recent_flips_short = 0usize;

        for ev in &self.recent_changes {
            if ev.at < cutoff || ev.coin != coin {
                continue;
            }
            let Some(addr) = ev.wallet.as_deref() else { continue };
            if addr == HLP_VAULT_ADDRESS {
                continue;
            }
            if score_by_addr.get(addr).copied().is_none_or(|s| s < 55.0) {
                continue;
            }
            if ev.side == "buy" {
                recent_buy_changes_usd += ev.usd;
            } else {
                recent_sell_changes_usd += ev.usd;
            }
            if let Some(lbl) = ev.label.as_deref() {
                if lbl.contains(" Flipped Long $") {
                    recent_flips_long += 1;
                } else if lbl.contains(" Flipped Short $") {
                    recent_flips_short += 1;
                }
            }
        }

        let total = smart_long_usd + smart_short_usd;
        if total <= 0.0 && recent_buy_changes_usd <= 0.0 && recent_sell_changes_usd <= 0.0 {
            return None;
        }
        let net_usd = smart_long_usd - smart_short_usd;
        let skew = if total > 0.0 { (net_usd / total).clamp(-1.0, 1.0) } else { 0.0 };
        let avg_smart_score = if scored_n > 0 { score_sum / (scored_n as f64) } else { 0.0 };
        Some(SmartMoneyCoinSummary {
            coin,
            smart_long_usd,
            smart_short_usd,
            net_usd,
            long_wallets,
            short_wallets,
            avg_smart_score,
            skew,
            recent_buy_changes_usd,
            recent_sell_changes_usd,
            recent_flips_long,
            recent_flips_short,
        })
    }

    /// Detect Smart Money Consensus Flips: >= 2 distinct ranked Smart Money wallets (`smart_score >= 55`,
    /// HLP excluded) flipping the same coin in the same direction within `window_min` minutes.
    /// Applies a 15-minute cooldown per `(coin, direction)` to avoid duplicate alerts.
    fn detect_consensus_flips(&mut self, window_min: i64, now: i64) -> Vec<SmartMoneyConsensusFlip> {
        if self.leaderboard.is_empty() {
            return Vec::new();
        }
        let score_by_addr: HashMap<&str, f64> = self
            .leaderboard
            .iter()
            .map(|e| (e.address.as_str(), e.smart_score))
            .collect();
        let window_ms = window_min.clamp(1, 60) * 60_000;
        let cutoff = now.saturating_sub(window_ms);

        // (coin, direction) -> wallet -> (max_usd, score, latest_at)
        // Uses structured `recent_flips` recorded directly on side-change transitions (immune to displayName spoofing).
        let mut groups: HashMap<(String, String), HashMap<String, (f64, f64, i64)>> = HashMap::new();
        for fl in &self.recent_flips {
            if fl.at < cutoff {
                continue;
            }
            if fl.wallet == HLP_VAULT_ADDRESS {
                continue;
            }
            let Some(sc) = score_by_addr.get(fl.wallet.as_str()).copied().filter(|&s| s >= 55.0) else {
                continue;
            };
            let entry = groups
                .entry((fl.coin.clone(), fl.direction.to_string()))
                .or_default()
                .entry(fl.wallet.clone())
                .or_insert((0.0, sc, fl.at));
            entry.0 = entry.0.max(fl.usd);
            entry.2 = entry.2.max(fl.at);
        }

        const FLIP_COOLDOWN_MS: i64 = 15 * 60_000;
        self.consensus_flip_cooldown
            .retain(|_, &mut ts| now.saturating_sub(ts) < FLIP_COOLDOWN_MS * 4);

        let mut fired = Vec::new();
        for ((coin, direction), map) in groups {
            if map.len() < 2 {
                continue;
            }
            let key = (coin.clone(), direction.clone());
            if self
                .consensus_flip_cooldown
                .get(&key)
                .is_some_and(|&ts| now.saturating_sub(ts) < FLIP_COOLDOWN_MS)
            {
                continue;
            }
            let mut wallets: Vec<String> = map.keys().cloned().collect();
            wallets.sort();
            let total_usd: f64 = map.values().map(|(u, _, _)| *u).sum();
            let avg_smart_score: f64 =
                map.values().map(|(_, s, _)| *s).sum::<f64>() / (map.len() as f64);
            let latest_at = map.values().map(|(_, _, t)| *t).max().unwrap_or(now);
            self.consensus_flip_cooldown.insert(key, now);
            fired.push(SmartMoneyConsensusFlip {
                at: latest_at,
                coin,
                direction,
                wallet_count: wallets.len(),
                total_usd,
                avg_smart_score,
                wallets,
            });
        }
        fired.sort_by(|a, b| b.total_usd.total_cmp(&a.total_usd).then_with(|| a.coin.cmp(&b.coin)));
        fired
    }

    fn resolve_cohort(&self, raw_id: &str, coin: Option<&str>) -> Option<CohortDefinition> {
        let id = canonical_cohort_id(raw_id)?;
        let target_coin = coin
            .map(canonical_coin)
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| "BTC".to_string());

        let to_entry = |e: &SmartWalletEntry, pos_usd: Option<f64>| CohortWalletEntry {
            wallet: e.address.clone(),
            display_name: self
                .wallets
                .get(&e.address)
                .and_then(|w| w.custom_label.clone())
                .or_else(|| e.display_name.clone()),
            smart_score: e.smart_score,
            account_value: self
                .wallets
                .get(&e.address)
                .map(|w| w.account_value)
                .filter(|v| *v > 0.0)
                .unwrap_or(e.account_value),
            month_pnl: e.windows.month.pnl,
            month_roi: e.windows.month.roi,
            position_usd: pos_usd,
        };

        let (name, description, recommended_mode, out_coin, wallets): (
            String,
            String,
            &'static str,
            Option<String>,
            Vec<CohortWalletEntry>,
        ) = match id {
            "top_score_5" => {
                let mut rows: Vec<&SmartWalletEntry> = self
                    .leaderboard
                    .iter()
                    .filter(|e| {
                        e.address != HLP_VAULT_ADDRESS
                            && e.account_value >= 50_000.0
                            && e.windows.month.vlm > 0.0
                    })
                    .collect();
                rows.sort_by(|a, b| {
                    b.smart_score
                        .total_cmp(&a.smart_score)
                        .then_with(|| b.windows.month.pnl.total_cmp(&a.windows.month.pnl))
                        .then_with(|| a.address.cmp(&b.address))
                });
                (
                    "Top 5 Smart Score".into(),
                    "Highest composite Smart Money scores (30d active, >=$50K equity)".into(),
                    "mirror",
                    None,
                    rows.into_iter().take(5).map(|e| to_entry(e, None)).collect(),
                )
            }
            "top_pnl_5" => {
                let mut rows: Vec<&SmartWalletEntry> = self
                    .leaderboard
                    .iter()
                    .filter(|e| {
                        e.address != HLP_VAULT_ADDRESS
                            && e.account_value >= 50_000.0
                            && e.windows.month.pnl > 0.0
                    })
                    .collect();
                rows.sort_by(|a, b| {
                    b.windows
                        .month
                        .pnl
                        .total_cmp(&a.windows.month.pnl)
                        .then_with(|| b.smart_score.total_cmp(&a.smart_score))
                        .then_with(|| a.address.cmp(&b.address))
                });
                (
                    "Top 5 30d PnL".into(),
                    "Top 5 net realized profit leaders over the last 30 days".into(),
                    "mirror",
                    None,
                    rows.into_iter().take(5).map(|e| to_entry(e, None)).collect(),
                )
            }
            "top_roi_5" => {
                let mut rows: Vec<&SmartWalletEntry> = self
                    .leaderboard
                    .iter()
                    .filter(|e| {
                        e.address != HLP_VAULT_ADDRESS
                            && e.account_value >= 100_000.0
                            && e.windows.month.vlm >= 500_000.0
                            && e.windows.month.roi > 0.0
                    })
                    .collect();
                rows.sort_by(|a, b| {
                    b.windows
                        .month
                        .roi
                        .total_cmp(&a.windows.month.roi)
                        .then_with(|| b.smart_score.total_cmp(&a.smart_score))
                        .then_with(|| a.address.cmp(&b.address))
                });
                (
                    "Top 5 30d ROI".into(),
                    "Highest 30d return on equity among >=$100K active traders".into(),
                    "mirror",
                    None,
                    rows.into_iter().take(5).map(|e| to_entry(e, None)).collect(),
                )
            }
            "top_coin_5" => {
                let lb_by_addr: HashMap<&str, &SmartWalletEntry> = self
                    .leaderboard
                    .iter()
                    .map(|e| (e.address.as_str(), e))
                    .collect();
                let mut holders: Vec<(&TrackedWallet, f64, Option<&SmartWalletEntry>)> = self
                    .wallets
                    .values()
                    .filter(|w| w.address != HLP_VAULT_ADDRESS)
                    .filter_map(|w| {
                        let p = w.positions.get(&target_coin)?;
                        if p.notional_usd < MIN_POSITION_USD {
                            return None;
                        }
                        Some((w, p.notional_usd, lb_by_addr.get(w.address.as_str()).copied()))
                    })
                    .collect();
                holders.sort_by(|a, b| {
                    b.1.total_cmp(&a.1)
                        .then_with(|| {
                            b.2.map_or(0.0, |e| e.smart_score)
                                .total_cmp(&a.2.map_or(0.0, |e| e.smart_score))
                        })
                        .then_with(|| a.0.address.cmp(&b.0.address))
                });
                let entries: Vec<CohortWalletEntry> = holders
                    .into_iter()
                    .take(5)
                    .map(|(w, ntl, lb_opt)| match lb_opt {
                        Some(e) => to_entry(e, Some(ntl)),
                        None => CohortWalletEntry {
                            wallet: w.address.clone(),
                            display_name: w.custom_label.clone(),
                            smart_score: 0.0,
                            account_value: w.account_value,
                            month_pnl: 0.0,
                            month_roi: 0.0,
                            position_usd: Some(ntl),
                        },
                    })
                    .collect();
                (
                    format!("Top 5 {target_coin} Whales"),
                    format!("Largest active Hyperliquid position holders on {target_coin} (HLP excluded)"),
                    "mirror",
                    Some(target_coin),
                    entries,
                )
            }
            "inverse_crowded_5" => {
                let mut rows: Vec<&SmartWalletEntry> = self
                    .leaderboard
                    .iter()
                    .filter(|e| {
                        e.address != HLP_VAULT_ADDRESS
                            && e.windows.month.pnl < 0.0
                            && e.windows.month.vlm >= 500_000.0
                    })
                    .collect();
                rows.sort_by(|a, b| {
                    a.windows
                        .month
                        .pnl
                        .total_cmp(&b.windows.month.pnl)
                        .then_with(|| b.windows.month.vlm.total_cmp(&a.windows.month.vlm))
                        .then_with(|| a.address.cmp(&b.address))
                });
                (
                    "Inverse Crowded 5".into(),
                    "Worst-performing active high-volume accounts (30d) — auto-configured for Inverse copy-trading".into(),
                    "inverse",
                    None,
                    rows.into_iter().take(5).map(|e| to_entry(e, None)).collect(),
                )
            }
            _ => return None,
        };

        let recommended_consensus = if wallets.len() >= 2 { 2 } else { 1 };
        Some(CohortDefinition {
            id: id.to_string(),
            name,
            description,
            recommended_mode: recommended_mode.to_string(),
            recommended_consensus,
            coin: out_coin,
            wallets,
        })
    }

    fn list_cohorts(&self, coin: Option<&str>) -> Value {
        let target_coin = coin
            .map(canonical_coin)
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| "BTC".to_string());
        let ids = [
            "top_score_5",
            "top_pnl_5",
            "top_roi_5",
            "top_coin_5",
            "inverse_crowded_5",
        ];
        let cohorts: Vec<CohortDefinition> = ids
            .iter()
            .filter_map(|id| self.resolve_cohort(id, Some(&target_coin)))
            .collect();
        json!({
            "updatedAt": self.leaderboard_updated_at,
            "totalIndexed": self.leaderboard.len(),
            "coin": target_coin,
            "cohorts": cohorts,
        })
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CohortWalletEntry {
    pub wallet: String,
    pub display_name: Option<String>,
    pub smart_score: f64,
    pub account_value: f64,
    pub month_pnl: f64,
    pub month_roi: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position_usd: Option<f64>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CohortDefinition {
    pub id: String,
    pub name: String,
    pub description: String,
    pub recommended_mode: String,
    pub recommended_consensus: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coin: Option<String>,
    pub wallets: Vec<CohortWalletEntry>,
}

/// Validate and normalize a dynamic Smart Money cohort preset ID.
pub fn canonical_cohort_id(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "top_score_5" => Some("top_score_5"),
        "top_pnl_5" => Some("top_pnl_5"),
        "top_roi_5" => Some("top_roi_5"),
        "top_coin_5" => Some("top_coin_5"),
        "inverse_crowded_5" => Some("inverse_crowded_5"),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_position_event(
    addr: &str,
    prefix: &str,
    coin: &str,
    side: &str,
    action: &str,
    price: f64,
    entry_px: f64,
    liq_px: Option<f64>,
    qty: f64,
    usd: f64,
    at: i64,
) -> WhaleEventRow {
    let liq = liq_px
        .filter(|v| v.is_finite() && *v > 0.0)
        .map(|v| format!(" (liq {})", format_price(v, None)))
        .unwrap_or_default();
    let label = format!(
        "{prefix} {action} ${} @ {}{liq} · {}",
        format_turnover(usd),
        format_price(entry_px, None),
        short_wallet(addr)
    );
    let id = format!(
        "hlp:{}:{}:{}:{}:{}",
        coin,
        addr.get(2..10).unwrap_or(addr),
        if side == "buy" { 'b' } else { 's' },
        at / 1_000,
        usd.round() as i64
    );
    WhaleEventRow {
        id,
        at,
        coin: coin.to_string(),
        market: format!("hyperliquid-perp:{coin}USD"),
        venue: "hyperliquid-perp".to_string(),
        market_kind: "perp".to_string(),
        kind: "print".to_string(),
        side: side.to_string(),
        price,
        end_price: None,
        qty,
        usd,
        prints: None,
        label: Some(label),
        wallet: Some(addr.to_string()),
    }
}

// ---------------------------------------------------------------- Public Service

type ProfileCacheEntry = (Instant, ClearinghouseSnapshot, Vec<WhaleOrder>);

pub struct HyperliquidWhales {
    http: reqwest::Client,
    emit: Emitter,
    pool: Option<deadpool_postgres::Pool>,
    state: Mutex<TrackerState>,
    profile_cache: Mutex<HashMap<String, ProfileCacheEntry>>,
}

impl HyperliquidWhales {
    pub fn start(pool: deadpool_postgres::Pool, doh: Arc<Doh>, emit: Emitter) -> Arc<Self> {
        let http = reqwest::Client::builder()
            .dns_resolver(doh.resolver())
            .timeout(INFO_TIMEOUT)
            .user_agent("tradoor-terminal/1.0")
            .build()
            .unwrap_or_default();
        let it = Arc::new(Self {
            http,
            emit,
            pool: Some(pool),
            state: Mutex::new(TrackerState::new(now_ms())),
            profile_cache: Mutex::new(HashMap::new()),
        });
        tokio::spawn(poll_loop(it.clone()));
        tracing::info!("hyperliquid whale wallet poller started");
        it
    }

    /// Observe live `TradeHub` prints and dynamically track wallets trading >= $100K on Hyperliquid.
    pub fn note_trade(&self, trade: &NormalizedTrade) {
        if trade.venue != Venue::HyperliquidPerp {
            return;
        }
        if !(trade.usd.is_finite() && trade.usd >= DYNAMIC_TRADE_MIN_USD) {
            return;
        }
        let at = if trade.at > 0 { trade.at } else { now_ms() };
        let Ok(mut state) = self.state.lock() else { return };
        if let Some(taker) = trade.taker_wallet.as_deref() {
            state.observe_wallet(taker, at);
        }
        if let Some(maker) = trade.maker_wallet.as_deref() {
            if trade.taker_wallet.as_deref() != Some(maker) {
                state.observe_wallet(maker, at);
            }
        }
    }

    /// JSON snapshot for `GET /api/whales/positions?coin=BTC`.
    pub fn snapshot(&self, coin: Option<&str>) -> Value {
        match self.state.lock() {
            Ok(state) => state.snapshot(coin),
            Err(_) => json!({
                "trackedWallets": 0,
                "updatedAt": 0,
                "hlp": Value::Null,
                "positions": [],
                "orders": [],
                "coinExposure": [],
                "recentChanges": [],
            }),
        }
    }

    /// JSON snapshot for `GET /api/whales/leaderboard`.
    pub fn leaderboard_snapshot(
        &self,
        window: &str,
        sort: &str,
        min_account_value: f64,
        limit: usize,
        query: Option<&str>,
    ) -> Value {
        match self.state.lock() {
            Ok(state) => state.leaderboard_snapshot(window, sort, min_account_value, limit, query),
            Err(_) => json!({
                "updatedAt": 0,
                "totalIndexed": 0,
                "window": window,
                "sort": sort,
                "rows": [],
            }),
        }
    }

    /// Register/pin user-watched EVM wallets into active clearinghouse polling.
    pub fn set_watched_wallets(&self, wallets: Vec<String>) {
        if let Ok(mut state) = self.state.lock() {
            state.set_watched_wallets(wallets, now_ms());
        }
    }

    /// Register/pin active shadow-strategy basket wallets into active clearinghouse polling.
    pub fn set_shadow_wallets(&self, wallets: Vec<String>) {
        if let Ok(mut state) = self.state.lock() {
            state.set_shadow_wallets(wallets, now_ms());
        }
    }

    /// Return baselined live positions for the requested shadow-basket wallets.
    pub fn active_positions_by_wallet(
        &self,
        wallets: &[String],
    ) -> HashMap<String, HashMap<String, (i8, f64, f64)>> {
        self.state
            .lock()
            .map(|s| s.active_positions_by_wallet(wallets))
            .unwrap_or_default()
    }

    /// Best-effort latest Hyperliquid mark price for `coin` across active tracked positions
    /// and recently observed clearinghouse mark snapshots (within `max_age_ms`).
    pub fn latest_mark_px(&self, raw_coin: &str, max_age_ms: i64) -> Option<f64> {
        let coin = canonical_coin(raw_coin);
        let now = now_ms();
        let state = self.state.lock().ok()?;
        if let Some(px) = state
            .wallets
            .values()
            .filter_map(|w| w.positions.get(&coin))
            .map(|p| p.mark_px)
            .find(|px| px.is_finite() && *px > 0.0)
        {
            return Some(px);
        }
        state
            .last_mark_px
            .get(&coin)
            .filter(|(px, at)| px.is_finite() && *px > 0.0 && now.saturating_sub(*at) <= max_age_ms)
            .map(|(px, _)| *px)
    }

    /// Timestamp (UTC ms) of the freshest observed mark price for `coin` (used by Shield's stale-quote guard).
    pub fn latest_mark_ts(&self, raw_coin: &str) -> Option<i64> {
        let coin = canonical_coin(raw_coin);
        let state = self.state.lock().ok()?;
        let from_marks = state.last_mark_px.get(&coin).map(|(_, at)| *at);
        let from_wallets = state
            .wallets
            .values()
            .filter(|w| w.positions.contains_key(&coin) && w.last_polled_ms > 0)
            .map(|w| w.last_polled_ms)
            .max();
        match (from_marks, from_wallets) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    /// On-demand keyless `allMids` lookup from Hyperliquid `/info` for accurate shadow trade exits
    /// when a closed coin has no active tracked position or watched L2 price feed.
    pub async fn fetch_all_mids(&self) -> HashMap<String, f64> {
        let req = json!({ "type": "allMids" });
        let Ok(val) = self.post_info(&req).await else {
            return HashMap::new();
        };
        let Some(obj) = val.as_object() else {
            return HashMap::new();
        };
        let now = now_ms();
        let mut out = HashMap::with_capacity(obj.len());
        for (raw_coin, v) in obj {
            let coin = canonical_coin(raw_coin);
            if coin.is_empty() {
                continue;
            }
            if let Some(px) = parse_pos_f64(v).filter(|p| p.is_finite() && *p > 0.0) {
                out.insert(coin, px);
            }
        }
        if !out.is_empty() {
            if let Ok(mut state) = self.state.lock() {
                for (c, px) in &out {
                    state.last_mark_px.insert(c.clone(), (*px, now));
                }
            }
        }
        out
    }

    /// Smart Money directional consensus & recent flips on `coin` (Pillar 10 of confluence scorer).
    pub fn smart_money_summary(&self, coin: &str, window_min: i64) -> Option<SmartMoneyCoinSummary> {
        let state = self.state.lock().ok()?;
        state.smart_money_summary(coin, window_min, now_ms())
    }

    /// Detect & drain newly triggered Smart Money Consensus Flips (>=2 ranked wallets flipping the same coin within 15m).
    pub fn drain_consensus_flips(&self) -> Vec<SmartMoneyConsensusFlip> {
        let Ok(mut state) = self.state.lock() else {
            return Vec::new();
        };
        state.detect_consensus_flips(15, now_ms())
    }

    /// Resolve a dynamic Smart Money cohort preset into its current constituent wallets.
    pub fn resolve_cohort(&self, cohort_id: &str, coin: Option<&str>) -> Option<CohortDefinition> {
        let state = self.state.lock().ok()?;
        state.resolve_cohort(cohort_id, coin)
    }

    /// List all 5 dynamic Smart Money cohorts with live constituent wallets (`GET /api/whales/cohorts`).
    pub fn list_cohorts(&self, coin: Option<&str>) -> Value {
        match self.state.lock() {
            Ok(state) => state.list_cohorts(coin),
            Err(_) => json!({
                "updatedAt": 0,
                "totalIndexed": 0,
                "coin": coin.unwrap_or("BTC"),
                "cohorts": [],
            }),
        }
    }

    /// Resolve a display name from tracked wallets or the indexed leaderboard.
    pub fn display_name_for(&self, raw_addr: &str) -> Option<String> {
        let addr = normalize_wallet(raw_addr)?;
        let state = self.state.lock().ok()?;
        state
            .wallets
            .get(&addr)
            .and_then(|w| w.custom_label.clone())
            .or_else(|| {
                state
                    .leaderboard
                    .iter()
                    .find(|e| e.address == addr)
                    .and_then(|e| e.display_name.clone())
            })
    }

    /// Snapshot map of normalized EVM address -> `(smart_score, display_name)` for multi-venue enrichment.
    pub fn smart_meta_map(&self) -> HashMap<String, (f64, Option<String>)> {
        let Ok(state) = self.state.lock() else {
            return HashMap::new();
        };
        let mut out = HashMap::with_capacity(state.leaderboard.len());
        for e in &state.leaderboard {
            let lbl = state
                .wallets
                .get(&e.address)
                .and_then(|w| w.custom_label.clone())
                .or_else(|| e.display_name.clone());
            out.insert(e.address.clone(), (e.smart_score, lbl));
        }
        out
    }

    /// Detailed wallet profile (`GET /api/whales/wallets/{address}`):
    /// combines 4-window leaderboard stats, live Hyperliquid positions/orders (15s cached on demand),
    /// recent `whale_event` rows, and persisted `whale_position_snapshot` exposure timeline.
    pub async fn wallet_profile(
        &self,
        pool: &deadpool_postgres::Pool,
        raw_addr: &str,
    ) -> Result<Value, (StatusCode, String)> {
        let Some(addr) = normalize_wallet(raw_addr) else {
            return Err((StatusCode::BAD_REQUEST, "wallet must be a 42-char 0x hex EVM address".into()));
        };

        let (lb_entry, tracked_snap) = {
            let state = self
                .state
                .lock()
                .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "wallet state unavailable".into()))?;
            let lb = state.leaderboard.iter().find(|e| e.address == addr).cloned();
            let tracked = state.wallets.get(&addr).filter(|w| w.has_baseline).map(|w| {
                (
                    ClearinghouseSnapshot {
                        account_value: w.account_value,
                        total_ntl_pos: w.positions.values().map(|p| p.notional_usd).sum(),
                        positions: w.positions.clone(),
                    },
                    w.orders.clone(),
                    w.custom_label.clone(),
                    w.last_polled_ms,
                )
            });
            (lb, tracked)
        };

        let cached_snap = self.profile_cache.lock().ok().and_then(|c| {
            c.get(&addr)
                .filter(|(at, _, _)| at.elapsed() < PROFILE_CACHE_TTL)
                .map(|(_, ch, ord)| (ch.clone(), ord.clone()))
        });

        let (ch, orders, tracked_label, updated_at) = if let Some((ch, ord, lbl, ts)) = tracked_snap {
            (Some(ch), ord, lbl, ts)
        } else if let Some((ch, ord)) = cached_snap {
            (Some(ch), ord, None, now_ms())
        } else {
            let ch_req = json!({ "type": "clearinghouseState", "user": addr });
            let ord_req = json!({ "type": "frontendOpenOrders", "user": addr });
            let (ch_res, ord_res) = tokio::join!(self.post_info(&ch_req), self.post_info(&ord_req));
            let ch = ch_res.ok().and_then(|v| parse_clearinghouse_state(&v));
            let ord = ord_res
                .ok()
                .map(|v| parse_frontend_open_orders(&v, MIN_ORDER_USD))
                .unwrap_or_default();
            let mut fetched_ok = false;
            if let Some(ref snap) = ch {
                fetched_ok = true;
                if let Ok(mut cache) = self.profile_cache.lock() {
                    if cache.len() >= PROFILE_CACHE_MAX {
                        cache.retain(|_, (at, _, _)| at.elapsed() < PROFILE_CACHE_TTL);
                        if cache.len() >= PROFILE_CACHE_MAX {
                            if let Some(oldest) = cache
                                .iter()
                                .min_by_key(|(_, (at, _, _))| *at)
                                .map(|(k, _)| k.clone())
                            {
                                cache.remove(&oldest);
                            }
                        }
                    }
                    cache.insert(addr.clone(), (Instant::now(), snap.clone(), ord.clone()));
                }
            }
            (ch, ord, None, if fetched_ok { now_ms() } else { 0 })
        };

        let display_name = tracked_label.or_else(|| lb_entry.as_ref().and_then(|e| e.display_name.clone()));
        let label = display_name
            .clone()
            .unwrap_or_else(|| format!("HL Whale {}", short_wallet(&addr)));
        let account_value = ch
            .as_ref()
            .map(|c| c.account_value)
            .filter(|v| *v > 0.0)
            .or_else(|| lb_entry.as_ref().map(|e| e.account_value))
            .unwrap_or(0.0);
        let total_ntl_pos = ch.as_ref().map(|c| c.total_ntl_pos).unwrap_or(0.0);

        let mut positions: Vec<Value> = ch
            .as_ref()
            .map(|c| {
                let mut list: Vec<&WhalePosition> = c.positions.values().collect();
                list.sort_by(|a, b| b.notional_usd.total_cmp(&a.notional_usd));
                list.into_iter()
                    .map(|p| {
                        json!({
                            "wallet": addr,
                            "label": label,
                            "coin": p.coin,
                            "side": if p.szi > 0.0 { "long" } else { "short" },
                            "sizeCoins": p.szi.abs(),
                            "notionalUsd": p.notional_usd,
                            "entryPx": p.entry_px,
                            "liquidationPx": p.liquidation_px,
                            "leverage": p.leverage,
                            "unrealizedPnl": p.unrealized_pnl,
                            "accountValue": account_value,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        positions.truncate(50);

        let order_rows: Vec<Value> = orders
            .iter()
            .take(40)
            .map(|o| {
                json!({
                    "wallet": addr,
                    "label": label,
                    "coin": o.coin,
                    "side": o.side,
                    "price": o.price,
                    "usd": o.usd,
                    "reduceOnly": o.reduce_only,
                    "isTrigger": o.is_trigger,
                    "orderType": o.order_type,
                })
            })
            .collect();

        // Query recent DB whale_event rows & historical position exposure snapshots for this wallet.
        let mut recent_events: Vec<Value> = Vec::new();
        let mut exposure_history: Vec<Value> = Vec::new();
        if let Ok(client) = pool.get().await {
            if let Ok(rows) = client
                .query(
                    "SELECT event_key, at, coin, market, venue, market_kind, kind, side, price, end_price, qty, usd, prints, label, wallet
                     FROM whale_event
                     WHERE wallet = $1
                     ORDER BY at DESC
                     LIMIT 50",
                    &[&addr],
                )
                .await
            {
                for r in rows {
                    let prints: i32 = r.get(12);
                    recent_events.push(json!({
                        "id": r.get::<_, String>(0),
                        "at": r.get::<_, i64>(1),
                        "coin": r.get::<_, String>(2),
                        "market": r.get::<_, String>(3),
                        "venue": r.get::<_, String>(4),
                        "marketKind": r.get::<_, String>(5),
                        "kind": r.get::<_, String>(6),
                        "side": r.get::<_, String>(7),
                        "price": r.get::<_, f64>(8),
                        "endPrice": r.get::<_, Option<f64>>(9),
                        "qty": r.get::<_, f64>(10),
                        "usd": r.get::<_, f64>(11),
                        "prints": (prints > 1).then_some(prints),
                        "label": r.get::<_, Option<String>>(13),
                        "wallet": r.get::<_, Option<String>>(14),
                    }));
                }
            }
            let exp_since = now_ms() - 7 * 86_400_000;
            if let Ok(rows) = client
                .query(
                    "WITH latest AS (
                         SELECT DISTINCT ON ((at / 300000) * 300000, coin)
                             (at / 300000) * 300000 AS bucket_at,
                             szi,
                             notional_usd,
                             unrealized_pnl,
                             account_value
                         FROM whale_position_snapshot
                         WHERE wallet = $1 AND at >= $2
                         ORDER BY 1 DESC, coin, at DESC
                     )
                     SELECT
                         bucket_at,
                         SUM(CASE WHEN szi > 0 THEN notional_usd ELSE 0 END) AS long_usd,
                         SUM(CASE WHEN szi < 0 THEN notional_usd ELSE 0 END) AS short_usd,
                         SUM(unrealized_pnl) AS unrealized_pnl,
                         MAX(account_value) AS account_value
                     FROM latest
                     GROUP BY 1
                     ORDER BY 1 DESC
                     LIMIT 96",
                    &[&addr, &exp_since],
                )
                .await
            {
                for r in rows.into_iter().rev() {
                    let long_usd: f64 = r.get(1);
                    let short_usd: f64 = r.get(2);
                    exposure_history.push(json!({
                        "at": r.get::<_, i64>(0),
                        "longUsd": long_usd,
                        "shortUsd": short_usd,
                        "totalExposureUsd": long_usd + short_usd,
                        "netExposureUsd": long_usd - short_usd,
                        "unrealizedPnl": r.get::<_, f64>(3),
                        "accountValue": r.get::<_, f64>(4),
                    }));
                }
            }
        }

        Ok(json!({
            "wallet": addr,
            "displayName": display_name,
            "accountValue": account_value,
            "totalNtlPos": total_ntl_pos,
            "smartScore": lb_entry.as_ref().map(|e| e.smart_score),
            "consistency": lb_entry.as_ref().map(|e| e.consistency),
            "windows": lb_entry.as_ref().map(|e| e.windows),
            "positions": positions,
            "orders": order_rows,
            "recentEvents": recent_events,
            "exposureHistory": exposure_history,
            "updatedAt": updated_at,
        }))
    }

    async fn fetch_leaderboard_full(&self) -> Result<Vec<SmartWalletEntry>, FetchErr> {
        let res = self
            .http
            .get(LEADERBOARD_URL)
            .timeout(LEADERBOARD_TIMEOUT)
            .send()
            .await
            .map_err(|e| FetchErr::Other(e.to_string()))?;
        let status = res.status();
        if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS {
            return Err(FetchErr::Backoff(status));
        }
        if !status.is_success() {
            return Err(FetchErr::Other(format!("leaderboard HTTP {status}")));
        }
        let bytes = res.bytes().await.map_err(|e| FetchErr::Other(e.to_string()))?;
        let byte_len = bytes.len();
        let parsed = tokio::task::spawn_blocking(move || parse_leaderboard_full(&bytes, LEADERBOARD_INDEX_LIMIT))
            .await
            .map_err(|e| FetchErr::Other(format!("leaderboard parse join: {e}")))?
            .map_err(|e| FetchErr::Other(e.to_string()))?;
        tracing::info!(bytes = byte_len, indexed = parsed.len(), "hyperliquid smart-money leaderboard parsed");
        Ok(parsed)
    }

    async fn post_info(&self, body: &Value) -> Result<Value, FetchErr> {
        let res = self
            .http
            .post(INFO_URL)
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| FetchErr::Other(e.to_string()))?;
        let status = res.status();
        if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS {
            return Err(FetchErr::Backoff(status));
        }
        if !status.is_success() {
            return Err(FetchErr::Other(format!("info HTTP {status}")));
        }
        let bytes = res.bytes().await.map_err(|e| FetchErr::Other(e.to_string()))?;
        serde_json::from_slice::<Value>(&bytes).map_err(|e| FetchErr::Other(e.to_string()))
    }
}

async fn persist_position_snapshots(
    pool: &deadpool_postgres::Pool,
    wallet: &str,
    account_value: f64,
    positions: &[WhalePosition],
    at: i64,
) {
    if positions.is_empty() {
        return;
    }
    let Ok(client) = pool.get().await else { return };
    let wallets: Vec<&str> = vec![wallet; positions.len()];
    let coins: Vec<&str> = positions.iter().map(|p| p.coin.as_str()).collect();
    let ats: Vec<i64> = vec![at; positions.len()];
    let szis: Vec<f64> = positions.iter().map(|p| p.szi).collect();
    let notionals: Vec<f64> = positions.iter().map(|p| p.notional_usd).collect();
    let entries: Vec<f64> = positions.iter().map(|p| p.entry_px).collect();
    let marks: Vec<f64> = positions.iter().map(|p| p.mark_px).collect();
    let liqs: Vec<Option<f64>> = positions.iter().map(|p| p.liquidation_px).collect();
    let levs: Vec<Option<f64>> = positions.iter().map(|p| p.leverage).collect();
    let upnls: Vec<f64> = positions.iter().map(|p| p.unrealized_pnl).collect();
    let avs: Vec<f64> = vec![account_value; positions.len()];
    if let Err(e) = client
        .execute(
            "INSERT INTO whale_position_snapshot
                (wallet, coin, at, szi, notional_usd, entry_px, mark_px, liquidation_px, leverage, unrealized_pnl, account_value)
             SELECT * FROM UNNEST(
                $1::text[], $2::text[], $3::bigint[], $4::double precision[], $5::double precision[],
                $6::double precision[], $7::double precision[], $8::double precision[],
                $9::double precision[], $10::double precision[], $11::double precision[]
             )",
            &[&wallets, &coins, &ats, &szis, &notionals, &entries, &marks, &liqs, &levs, &upnls, &avs],
        )
        .await
    {
        tracing::debug!(error = %e, wallet = %short_wallet(wallet), "could not save whale position snapshot");
    }
}

enum FetchErr {
    Backoff(StatusCode),
    Other(String),
}

async fn poll_loop(it: Arc<HyperliquidWhales>) {
    // Seed leaderboard and HLP summary on startup (best-effort, never blocks server startup).
    let mut last_leaderboard = Instant::now() - LEADERBOARD_REFRESH;
    let mut last_hlp = Instant::now() - HLP_REFRESH;

    loop {
        if last_leaderboard.elapsed() >= LEADERBOARD_REFRESH {
            last_leaderboard = Instant::now();
            match it.fetch_leaderboard_full().await {
                Ok(entries) => {
                    let count = entries.len();
                    if let Ok(mut state) = it.state.lock() {
                        state.apply_leaderboard_full(entries, now_ms());
                    }
                    tracing::debug!(indexed = count, "hyperliquid smart-money leaderboard refreshed");
                }
                Err(FetchErr::Backoff(code)) => {
                    tracing::warn!(status = %code, "hyperliquid leaderboard rate-limited/geoblocked; backing off");
                    sleep(BACKOFF_INTERVAL).await;
                    continue;
                }
                Err(FetchErr::Other(err)) => {
                    tracing::warn!(error = %err, "hyperliquid leaderboard seed failed");
                }
            }
        }

        if last_hlp.elapsed() >= HLP_REFRESH {
            last_hlp = Instant::now();
            let req = json!({ "type": "vaultDetails", "vaultAddress": HLP_VAULT_ADDRESS });
            match it.post_info(&req).await {
                Ok(v) => {
                    if let Some(summary) = parse_vault_details(&v, now_ms()) {
                        if let Ok(mut state) = it.state.lock() {
                            state.apply_hlp(summary);
                        }
                    }
                }
                Err(FetchErr::Backoff(code)) => {
                    tracing::warn!(status = %code, "hyperliquid vaultDetails rate-limited/geoblocked; backing off");
                    sleep(BACKOFF_INTERVAL).await;
                    continue;
                }
                Err(FetchErr::Other(err)) => {
                    tracing::debug!(error = %err, "hyperliquid vaultDetails failed");
                }
            }
            sleep(POLL_INTERVAL).await;
            continue;
        }

        let job = it.state.lock().ok().and_then(|s| s.next_poll_job(now_ms()));
        match job {
            Some(PollJob::Clearinghouse(addr)) => {
                let req = json!({ "type": "clearinghouseState", "user": addr });
                match it.post_info(&req).await {
                    Ok(v) => {
                        let now = now_ms();
                        let (applied, db_snap) = it
                            .state
                            .lock()
                            .ok()
                            .map(|mut s| {
                                let res = s.apply_clearinghouse_payload(&addr, &v, now);
                                let force = res.as_ref().is_some_and(|(_, _, _, evs)| !evs.is_empty());
                                let snap = res.as_ref().and_then(|_| s.take_db_snapshot_if_due(&addr, force, now));
                                (res, snap)
                            })
                            .unwrap_or((None, None));
                        if let (Some(pool), Some((av, pos_list))) = (it.pool.clone(), db_snap) {
                            let w_addr = addr.clone();
                            tokio::spawn(async move {
                                persist_position_snapshots(&pool, &w_addr, av, &pos_list, now).await;
                            });
                        }
                        match applied {
                            Some((account_value, total_ntl_pos, positions, emitted)) => {
                                tracing::debug!(
                                    wallet = %short_wallet(&addr),
                                    account_value,
                                    total_ntl_pos,
                                    positions,
                                    "polled hyperliquid clearinghouseState"
                                );
                                for ev in emitted {
                                    (it.emit)(ev);
                                }
                            }
                            None => {
                                tracing::debug!(
                                    wallet = %short_wallet(&addr),
                                    "ignoring null/malformed hyperliquid clearinghouseState payload"
                                );
                            }
                        }
                    }
                    Err(FetchErr::Backoff(code)) => {
                        tracing::warn!(status = %code, wallet = %short_wallet(&addr), "hyperliquid info rate-limited/geoblocked; backing off");
                        sleep(BACKOFF_INTERVAL).await;
                        continue;
                    }
                    Err(FetchErr::Other(err)) => {
                        tracing::debug!(error = %err, wallet = %short_wallet(&addr), "hyperliquid clearinghouseState failed");
                        // Advance last_polled_ms so one broken/empty address does not starve others.
                        if let Ok(mut s) = it.state.lock() {
                            if let Some(w) = s.wallets.get_mut(&addr) {
                                w.last_polled_ms = now_ms();
                            }
                        }
                    }
                }
            }
            Some(PollJob::OpenOrders(addr)) => {
                let req = json!({ "type": "frontendOpenOrders", "user": addr });
                match it.post_info(&req).await {
                    Ok(v) => {
                        let orders = parse_frontend_open_orders(&v, MIN_ORDER_USD);
                        if let Ok(mut s) = it.state.lock() {
                            s.apply_open_orders(&addr, orders, now_ms());
                        }
                    }
                    Err(FetchErr::Backoff(code)) => {
                        tracing::warn!(status = %code, wallet = %short_wallet(&addr), "hyperliquid frontendOpenOrders rate-limited/geoblocked; backing off");
                        sleep(BACKOFF_INTERVAL).await;
                        continue;
                    }
                    Err(FetchErr::Other(err)) => {
                        tracing::debug!(error = %err, wallet = %short_wallet(&addr), "hyperliquid frontendOpenOrders failed");
                        if let Ok(mut s) = it.state.lock() {
                            if let Some(w) = s.wallets.get_mut(&addr) {
                                w.last_orders_ms = now_ms();
                            }
                        }
                    }
                }
            }
            None => {}
        }

        sleep(POLL_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wallet_addr(n: u32) -> String {
        format!("0x{n:040x}")
    }

    #[test]
    fn parses_clearinghouse_state_and_filters_below_50k() {
        let raw: Value = serde_json::from_str(
            r#"{
                "marginSummary": {
                    "accountValue": "29475821.50",
                    "totalNtlPos": "69273326.10",
                    "totalRawUsd": "12000000.00",
                    "totalMarginUsed": "1416852.85"
                },
                "assetPositions": [
                    {
                        "type": "oneWay",
                        "position": {
                            "coin": "BTC",
                            "szi": "-523.53389",
                            "leverage": { "type": "cross", "value": 20 },
                            "entryPx": "54346.7",
                            "positionValue": "28337057.10",
                            "unrealizedPnl": "115305.31",
                            "liquidationPx": "106516.41"
                        }
                    },
                    {
                        "type": "oneWay",
                        "position": {
                            "coin": "kPEPE",
                            "szi": "10000000",
                            "leverage": { "type": "isolated", "value": 5 },
                            "entryPx": "0.01",
                            "positionValue": "100000.0",
                            "unrealizedPnl": "-2500.0",
                            "liquidationPx": null
                        }
                    },
                    {
                        "type": "oneWay",
                        "position": {
                            "coin": "DOGE",
                            "szi": "10000",
                            "leverage": { "type": "cross", "value": 3 },
                            "entryPx": "0.20",
                            "positionValue": "2000.0",
                            "unrealizedPnl": "10.0",
                            "liquidationPx": "0.10"
                        }
                    }
                ]
            }"#,
        )
        .unwrap();

        let snap = parse_clearinghouse_state(&raw).expect("valid clearinghouse payload");
        assert!((snap.account_value - 29_475_821.50).abs() < 1e-6);
        assert!((snap.total_ntl_pos - 69_273_326.10).abs() < 1e-6);
        // Internal diff map keeps ALL open positions (including DOGE $2K) so trims below $50K don't false-close.
        assert_eq!(snap.positions.len(), 3, "internal diff map keeps sub-$50K open positions");
        assert!(snap.positions.contains_key("DOGE"));

        let btc = snap.positions.get("BTC").unwrap();
        assert!((btc.szi + 523.53389).abs() < 1e-6);
        assert!((btc.entry_px - 54_346.7).abs() < 1e-6);
        assert_eq!(btc.liquidation_px, Some(106_516.41));
        assert_eq!(btc.leverage, Some(20.0));
        assert!((btc.unrealized_pnl - 115_305.31).abs() < 1e-6);

        // kPEPE maps to canonical 1000PEPE and null liquidationPx stays None.
        let pepe = snap.positions.get("1000PEPE").unwrap();
        assert_eq!(pepe.liquidation_px, None);
        assert_eq!(pepe.leverage, Some(5.0));

        // Public snapshot() filters out positions below $50K (DOGE $2K excluded).
        let addr = wallet_addr(99);
        let mut state = TrackerState::new(1_000);
        state.observe_wallet(&addr, 1_000);
        state.apply_clearinghouse_state(&addr, snap, 2_000);
        let public = state.snapshot(None);
        let pub_positions = public["positions"].as_array().unwrap();
        assert_eq!(pub_positions.len(), 2, "DOGE ($2K) must be filtered out of public snapshot");
        assert!(pub_positions.iter().all(|p| p["coin"] != "DOGE"));
    }

    #[test]
    fn ignores_null_and_error_clearinghouse_payloads_without_false_closes() {
        let addr = "0x1234567890abcdef1234567890abcdef1234abcd";
        let mut state = TrackerState::new(1_000);
        state.observe_wallet(addr, 1_000);

        let initial = json!({
            "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
            "assetPositions": [{
                "type": "oneWay",
                "position": {
                    "coin": "BTC",
                    "szi": "10.0",
                    "entryPx": "100000.0",
                    "positionValue": "1000000.0",
                    "unrealizedPnl": "0.0"
                }
            }]
        });
        let (_, _, count, evs0) = state.apply_clearinghouse_payload(addr, &initial, 2_000).expect("valid baseline");
        assert_eq!(count, 1);
        assert!(evs0.is_empty());

        // Null, error object, empty object, null assetPositions, non-array assetPositions MUST all return None
        // and leave tracked positions intact (zero bogus "Closed Long" events!).
        let bad_payloads = [
            Value::Null,
            json!({ "error": "rate limit exceeded" }),
            json!({}),
            json!({ "marginSummary": { "accountValue": "0" }, "assetPositions": null }),
            json!({ "assetPositions": "unexpected" }),
            json!([]),
        ];
        for (i, bad) in bad_payloads.iter().enumerate() {
            assert!(parse_clearinghouse_state(bad).is_none(), "bad payload #{i} must return None");
            assert!(
                state.apply_clearinghouse_payload(addr, bad, 3_000 + i as i64 * 1_000).is_none(),
                "bad payload #{i} must skip diffing"
            );
            assert_eq!(
                state.wallets.get(addr).unwrap().positions.len(),
                1,
                "existing position must survive bad payload #{i}"
            );
        }

        // A valid response with an explicit empty `assetPositions: []` array DOES emit "Closed Long".
        let legitimate_close = json!({
            "marginSummary": { "accountValue": "5000000", "totalNtlPos": "0" },
            "assetPositions": []
        });
        let (_, _, count_close, evs_close) = state
            .apply_clearinghouse_payload(addr, &legitimate_close, 20_000)
            .expect("valid empty assetPositions");
        assert_eq!(count_close, 0);
        assert_eq!(evs_close.len(), 1);
        assert_eq!(evs_close[0].side, "sell");
        assert!(evs_close[0].label.as_deref().unwrap().contains("Closed Long"));
    }

    #[test]
    fn rejects_malformed_position_entry_without_false_close() {
        let addr = "0x1234567890abcdef1234567890abcdef1234ef00";
        let mut state = TrackerState::new(1_000);
        state.observe_wallet(addr, 1_000);

        let baseline = json!({
            "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
            "assetPositions": [{
                "type": "oneWay",
                "position": {
                    "coin": "BTC",
                    "szi": "10.0",
                    "entryPx": "100000.0",
                    "positionValue": "1000000.0",
                    "unrealizedPnl": "0.0"
                }
            }]
        });
        state.apply_clearinghouse_payload(addr, &baseline, 2_000).expect("valid baseline");

        let malformed_payloads = [
            // Missing `position` object
            json!({
                "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
                "assetPositions": [{ "type": "oneWay" }]
            }),
            // Missing `coin`
            json!({
                "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
                "assetPositions": [{ "type": "oneWay", "position": { "szi": "10.0", "entryPx": "100000.0" } }]
            }),
            // Empty `coin`
            json!({
                "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
                "assetPositions": [{ "type": "oneWay", "position": { "coin": "  ", "szi": "10.0", "entryPx": "100000.0" } }]
            }),
            // Unparseable `szi`
            json!({
                "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
                "assetPositions": [{ "type": "oneWay", "position": { "coin": "BTC", "szi": "bad", "entryPx": "100000.0" } }]
            }),
            // Missing `szi`
            json!({
                "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
                "assetPositions": [{ "type": "oneWay", "position": { "coin": "BTC", "entryPx": "100000.0" } }]
            }),
            // Non-zero `szi` with neither valid `positionValue` nor valid `entryPx`
            json!({
                "marginSummary": { "accountValue": "5000000", "totalNtlPos": "1000000" },
                "assetPositions": [{ "type": "oneWay", "position": { "coin": "BTC", "szi": "10.0" } }]
            }),
        ];

        for (i, payload) in malformed_payloads.iter().enumerate() {
            assert!(
                parse_clearinghouse_state(payload).is_none(),
                "malformed position payload #{i} must return None"
            );
            assert!(
                state.apply_clearinghouse_payload(addr, payload, 5_000 + i as i64 * 1_000).is_none(),
                "malformed payload #{i} must not diff or emit false close"
            );
            assert_eq!(
                state.wallets.get(addr).unwrap().positions.len(),
                1,
                "existing BTC position must remain intact after malformed payload #{i}"
            );
        }

        // Legitimate zero-size entry (`szi: "0"`) is still accepted and treated as no open position.
        let zero_szi = json!({
            "marginSummary": { "accountValue": "5000000", "totalNtlPos": "0" },
            "assetPositions": [{ "type": "oneWay", "position": { "coin": "BTC", "szi": "0" } }]
        });
        let snap = parse_clearinghouse_state(&zero_szi).expect("zero szi is valid");
        assert!(snap.positions.is_empty());
    }

    #[test]
    fn trim_from_300k_to_40k_emits_reduced_instead_of_false_closed() {
        let addr = "0xabcdef0123456789abcdef0123456789abcdef99";
        let mut state = TrackerState::new(1_000);
        state.observe_wallet(addr, 1_000);

        // Baseline: $300K BTC Long (3.0 BTC @ $100K) and $300K ETH Short (-100 ETH @ $3K).
        let baseline = json!({
            "marginSummary": { "accountValue": "2000000", "totalNtlPos": "600000" },
            "assetPositions": [
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "BTC",
                        "szi": "3.0",
                        "entryPx": "100000.0",
                        "positionValue": "300000.0",
                        "unrealizedPnl": "0.0"
                    }
                },
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "ETH",
                        "szi": "-100.0",
                        "entryPx": "3000.0",
                        "positionValue": "300000.0",
                        "unrealizedPnl": "0.0"
                    }
                }
            ]
        });
        let (_, _, _, evs0) = state.apply_clearinghouse_payload(addr, &baseline, 2_000).unwrap();
        assert!(evs0.is_empty());

        // Trim both from $300K down to $40K (< $50K snapshot threshold):
        // MUST emit "Reduced Long" (-$260K) and "Reduced Short" (-$260K), NEVER "Closed"!
        let trimmed = json!({
            "marginSummary": { "accountValue": "2000000", "totalNtlPos": "80000" },
            "assetPositions": [
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "BTC",
                        "szi": "0.4",
                        "entryPx": "100000.0",
                        "positionValue": "40000.0",
                        "unrealizedPnl": "0.0"
                    }
                },
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "ETH",
                        "szi": "-13.333333333333334",
                        "entryPx": "3000.0",
                        "positionValue": "40000.0",
                        "unrealizedPnl": "0.0"
                    }
                }
            ]
        });
        let (_, _, count1, evs1) = state.apply_clearinghouse_payload(addr, &trimmed, 5_000).unwrap();
        assert_eq!(count1, 2);
        assert_eq!(evs1.len(), 2);

        let btc_ev = &evs1[0];
        assert_eq!(btc_ev.coin, "BTC");
        assert_eq!(btc_ev.side, "sell");
        assert!((btc_ev.usd - 260_000.0).abs() < 1.0, "expected $260K delta, got {}", btc_ev.usd);
        let btc_lbl = btc_ev.label.as_deref().unwrap();
        assert!(btc_lbl.contains("Reduced Long"), "expected Reduced Long, got: {btc_lbl}");
        assert!(!btc_lbl.contains("Closed"), "must not emit Closed on trim: {btc_lbl}");

        let eth_ev = &evs1[1];
        assert_eq!(eth_ev.coin, "ETH");
        assert_eq!(eth_ev.side, "buy");
        assert!((eth_ev.usd - 260_000.0).abs() < 1.0, "expected $260K delta, got {}", eth_ev.usd);
        let eth_lbl = eth_ev.label.as_deref().unwrap();
        assert!(eth_lbl.contains("Reduced Short"), "expected Reduced Short, got: {eth_lbl}");
        assert!(!eth_lbl.contains("Closed"), "must not emit Closed on trim: {eth_lbl}");

        // Public snapshot hides both sub-$50K positions while internal diff map retains them.
        assert!(state.snapshot(None)["positions"].as_array().unwrap().is_empty());
        assert_eq!(state.wallets.get(addr).unwrap().positions.len(), 2);

        // Subsequent close of the remaining $40K positions emits nothing ($40K < $250K event threshold).
        let closed = json!({
            "marginSummary": { "accountValue": "2000000", "totalNtlPos": "0" },
            "assetPositions": []
        });
        let (_, _, _, evs2) = state.apply_clearinghouse_payload(addr, &closed, 8_000).unwrap();
        assert!(evs2.is_empty());
    }

    #[test]
    fn parses_frontend_open_orders_and_filters_small_and_spot() {
        let raw: Value = serde_json::from_str(
            r#"[
                {"coin":"ETH","side":"B","limitPx":"1600.0","sz":"300.0"},
                {"coin":"BTC","side":"A","limitPx":"85000.0","sz":"10.0","reduceOnly":true,"isTrigger":true,"triggerPx":"86500.0","orderType":"Take Profit Market"},
                {"coin":"SOL","side":"B","limitPx":"150.0","sz":"500.0"},
                {"coin":"@107","side":"B","limitPx":"500.0","sz":"1000.0"},
                {"coin":"PURR/USDC","side":"A","limitPx":"1.0","sz":"500000.0"}
            ]"#,
        )
        .unwrap();

        let orders = parse_frontend_open_orders(&raw, MIN_ORDER_USD);
        assert_eq!(orders.len(), 2);
        // Sorted by USD desc: BTC $865K trigger TP first, then ETH $480K limit.
        assert_eq!(orders[0].coin, "BTC");
        assert_eq!(orders[0].side, "sell");
        assert!((orders[0].price - 86_500.0).abs() < 1e-6);
        assert!((orders[0].usd - 865_000.0).abs() < 1e-6);
        assert!(orders[0].reduce_only && orders[0].is_trigger);
        assert_eq!(orders[0].order_type.as_deref(), Some("Take Profit Market"));
        assert_eq!(orders[1].coin, "ETH");
        assert_eq!(orders[1].side, "buy");
        assert!((orders[1].usd - 480_000.0).abs() < 1e-6);
        assert!(!orders[1].reduce_only && !orders[1].is_trigger);
    }

    #[test]
    fn parses_leaderboard_prefers_active_accounts_and_excludes_hlp() {
        let a_dormant = wallet_addr(1);
        let a_active_big = wallet_addr(2);
        let a_active_mid = wallet_addr(3);
        let payload = format!(
            r#"{{
                "leaderboardRows": [
                    {{"ethAddress":"{HLP_VAULT_ADDRESS}","accountValue":"999999999","displayName":"HLP","windowPerformances":[["day",{{"vlm":"1000000"}}]]}},
                    {{"ethAddress":"{a_dormant}","accountValue":"13000000000","displayName":null,"windowPerformances":[["day",{{"vlm":"0"}}]]}},
                    {{"ethAddress":"{a_active_mid}","accountValue":"40000000","displayName":"Whale Mid","windowPerformances":[["day",{{"vlm":"5000000"}}]]}},
                    {{"ethAddress":"{a_active_big}","accountValue":"85000000","displayName":null,"windowPerformances":[["day",{{"vlm":"1500000000"}}]]}}
                ]
            }}"#
        );

        let top2 = parse_leaderboard(payload.as_bytes(), 2).unwrap();
        assert_eq!(top2.len(), 2);
        assert_eq!(top2[0].address, a_active_big);
        assert_eq!(top2[1].address, a_active_mid);
        assert_eq!(top2[1].display_name.as_deref(), Some("Whale Mid"));

        // When asking for 3 slots and only 2 are active, passive fills the remaining slot.
        let top3 = parse_leaderboard(payload.as_bytes(), 3).unwrap();
        assert_eq!(top3.len(), 3);
        assert_eq!(top3[2].address, a_dormant);
    }

    #[test]
    fn parses_vault_details_hlp_summary() {
        let raw: Value = serde_json::from_str(
            r#"{
                "name": "Hyperliquidity Provider (HLP)",
                "vaultAddress": "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303",
                "leader": "0x677d831aef5328190852e24f13c46cac05f984e7",
                "apr": 0.1168,
                "maxDistributable": 18102350.5,
                "isClosed": false,
                "relationship": {
                    "type": "parent",
                    "data": { "childAddresses": ["0x010461c14e146ac35fe42271bdc1134ee31c703a", "0x2e3d94f0562703b25c83308a05046ddaf9a8dd14"] }
                },
                "portfolio": [
                    ["day", { "accountValueHistory": [[1796225263985, "156446941.13"], [1796235627954, "156630635.89"]] }]
                ]
            }"#,
        )
        .unwrap();

        let hlp = parse_vault_details(&raw, 1_800_000_000_000).unwrap();
        assert_eq!(hlp.vault_address, HLP_VAULT_ADDRESS);
        assert_eq!(hlp.name, "Hyperliquidity Provider (HLP)");
        assert_eq!(hlp.account_value, Some(156_630_635.89));
        assert_eq!(hlp.apr, Some(0.1168));
        assert_eq!(hlp.child_count, 2);
        assert!(!hlp.is_closed);
    }

    #[test]
    fn detects_position_deltas_and_ignores_price_drift_and_small_changes() {
        let addr = "0x1234567890abcdef1234567890abcdef1234abcd";
        let mut state = TrackerState::new(1_000);
        state.observe_wallet(addr, 1_000);

        let pos = |coin: &str, szi: f64, entry: f64, mark: f64, liq: Option<f64>| WhalePosition {
            coin: coin.to_string(),
            szi,
            notional_usd: szi.abs() * mark,
            entry_px: entry,
            mark_px: mark,
            liquidation_px: liq,
            leverage: Some(20.0),
            unrealized_pnl: (mark - entry) * szi,
        };

        // Poll 1: baseline establishes existing ETH position without spamming historical alerts.
        let mut base_pos = HashMap::new();
        base_pos.insert("ETH".to_string(), pos("ETH", 1000.0, 2_000.0, 2_000.0, Some(1_500.0)));
        let evs0 = state.apply_clearinghouse_state(
            addr,
            ClearinghouseSnapshot { account_value: 10_000_000.0, total_ntl_pos: 2_000_000.0, positions: base_pos },
            2_000,
        );
        assert!(evs0.is_empty(), "baseline poll must not emit historical alerts");

        // Poll 2: ETH price moves 10% with identical `szi` (pure price drift) -> NO ETH event,
        // while brand new $2.4M BTC Long @ 84,120 (liq 76,500) DOES emit!
        let mut p2 = HashMap::new();
        p2.insert("ETH".to_string(), pos("ETH", 1000.0, 2_000.0, 2_200.0, Some(1_500.0)));
        p2.insert("BTC".to_string(), pos("BTC", 28.53067, 84_120.0, 84_120.0, Some(76_500.0)));
        let evs1 = state.apply_clearinghouse_state(
            addr,
            ClearinghouseSnapshot { account_value: 10_200_000.0, total_ntl_pos: 4_600_000.0, positions: p2 },
            5_000,
        );
        assert_eq!(evs1.len(), 1);
        let ev = &evs1[0];
        assert_eq!(ev.venue, "hyperliquid-perp");
        assert_eq!(ev.market, "hyperliquid-perp:BTCUSD");
        assert_eq!(ev.market_kind, "perp");
        assert_eq!(ev.kind, "print");
        assert_eq!(ev.side, "buy");
        assert_eq!(ev.wallet.as_deref(), Some(addr));
        let lbl = ev.label.as_deref().unwrap();
        assert!(lbl.starts_with("HL Whale Long $2.4M @ 84,120.00 (liq 76,500.00) · 0x1234…abcd"), "got: {lbl}");

        // Poll 3: small add (+1 BTC = $84K < $250K) -> no event.
        let mut p3 = HashMap::new();
        p3.insert("ETH".to_string(), pos("ETH", 1000.0, 2_000.0, 2_200.0, Some(1_500.0)));
        p3.insert("BTC".to_string(), pos("BTC", 29.53067, 84_120.0, 84_120.0, Some(76_500.0)));
        let evs2 = state.apply_clearinghouse_state(
            addr,
            ClearinghouseSnapshot { account_value: 10_200_000.0, total_ntl_pos: 4_684_000.0, positions: p3 },
            8_000,
        );
        assert!(evs2.is_empty());

        // Poll 4: add +5 BTC ($420K >= $250K) and close entire ETH long ($2.2M) -> 2 events!
        let mut p4 = HashMap::new();
        p4.insert("BTC".to_string(), pos("BTC", 34.53067, 84_200.0, 84_000.0, Some(77_000.0)));
        let evs3 = state.apply_clearinghouse_state(
            addr,
            ClearinghouseSnapshot { account_value: 10_200_000.0, total_ntl_pos: 2_900_576.0, positions: p4 },
            11_000,
        );
        assert_eq!(evs3.len(), 2);
        // Sorted by coin: BTC then ETH.
        assert_eq!(evs3[0].coin, "BTC");
        assert_eq!(evs3[0].side, "buy");
        assert!((evs3[0].usd - 420_000.0).abs() < 1.0);
        assert_eq!(evs3[1].coin, "ETH");
        assert_eq!(evs3[1].side, "sell");
        assert!(evs3[1].label.as_deref().unwrap().contains("Closed Long"));

        // Verify snapshot filtering & ordering.
        let btc_snap = state.snapshot(Some("btc"));
        assert_eq!(btc_snap["trackedWallets"], 2);
        assert_eq!(btc_snap["positions"].as_array().unwrap().len(), 1);
        assert_eq!(btc_snap["positions"][0]["coin"], "BTC");
        assert_eq!(btc_snap["positions"][0]["side"], "long");
        assert_eq!(btc_snap["positions"][0]["wallet"], addr);
        assert!(state.snapshot(Some("SOL"))["positions"].as_array().unwrap().is_empty());
    }

    #[test]
    fn enforces_24_wallet_cap_evicting_oldest_non_seeded_only() {
        let mut state = TrackerState::new(1_000);
        // Seed 12 leaderboard accounts (+ 1 pinned HLP Vault = 13 seeded wallets).
        let seeded: Vec<LeaderboardEntry> = (1..=12)
            .map(|i| LeaderboardEntry {
                address: wallet_addr(i),
                account_value: (100 - i) as f64 * 1_000_000.0,
                display_name: None,
                day_volume: 1_000_000.0,
            })
            .collect();
        state.apply_leaderboard(seeded, 1_000);
        assert_eq!(state.wallets.len(), 13);

        // Dynamically observe 15 wallets -> total capped at 24 (13 seeded + 11 newest dynamic).
        for i in 100..115 {
            state.observe_wallet(&wallet_addr(i), 2_000 + i64::from(i));
        }
        assert_eq!(state.wallets.len(), MAX_TRACKED_WALLETS);

        // All 13 seeded wallets (HLP + 1..=12) MUST survive eviction.
        assert!(state.wallets.contains_key(HLP_VAULT_ADDRESS));
        for i in 1..=12 {
            assert!(state.wallets.contains_key(&wallet_addr(i)), "seeded wallet {i} must not be evicted");
        }
        // Oldest 4 dynamic wallets (100..=103) were evicted; 104..=114 remain.
        for i in 100..104 {
            assert!(!state.wallets.contains_key(&wallet_addr(i)), "oldest dynamic wallet {i} should be evicted");
        }
        for i in 104..115 {
            assert!(state.wallets.contains_key(&wallet_addr(i)), "newer dynamic wallet {i} should stay");
        }

        // Touching wallet 104 makes it newest, so adding wallet 200 evicts wallet 105 instead!
        state.observe_wallet(&wallet_addr(104), 99_999);
        state.observe_wallet(&wallet_addr(200), 100_000);
        assert_eq!(state.wallets.len(), MAX_TRACKED_WALLETS);
        assert!(state.wallets.contains_key(&wallet_addr(104)));
        assert!(!state.wallets.contains_key(&wallet_addr(105)));
        assert!(state.wallets.contains_key(&wallet_addr(200)));
    }

    #[test]
    fn note_trade_only_tracks_hyperliquid_trades_at_least_100k() {
        let svc = HyperliquidWhales {
            http: reqwest::Client::new(),
            emit: Arc::new(|_| {}),
            pool: None,
            state: Mutex::new(TrackerState::new(1_000)),
            profile_cache: Mutex::new(HashMap::new()),
        };
        let taker = wallet_addr(501);
        let maker = wallet_addr(502);

        // Non-HL trade >= $100K is ignored.
        svc.note_trade(&NormalizedTrade {
            market: "binance-perp:BTCUSDT".into(),
            venue: Venue::BinancePerp,
            native: "BTCUSDT".into(),
            price: 80_000.0,
            qty: 2.0,
            usd: 160_000.0,
            buy: true,
            at: 2_000,
            lighter_id: None,
            taker_wallet: Some(taker.clone()),
            maker_wallet: Some(maker.clone()),
            order_key: None,
        });
        assert_eq!(svc.state.lock().unwrap().wallets.len(), 1, "only HLP seeded");

        // HL trade below $100K is ignored.
        svc.note_trade(&NormalizedTrade {
            market: "hyperliquid-perp:BTCUSD".into(),
            venue: Venue::HyperliquidPerp,
            native: "BTC".into(),
            price: 80_000.0,
            qty: 1.0,
            usd: 80_000.0,
            buy: true,
            at: 3_000,
            lighter_id: None,
            taker_wallet: Some(taker.clone()),
            maker_wallet: Some(maker.clone()),
            order_key: None,
        });
        assert_eq!(svc.state.lock().unwrap().wallets.len(), 1);

        // HL trade >= $100K tracks both taker and maker wallets.
        svc.note_trade(&NormalizedTrade {
            market: "hyperliquid-perp:BTCUSD".into(),
            venue: Venue::HyperliquidPerp,
            native: "BTC".into(),
            price: 80_000.0,
            qty: 2.0,
            usd: 160_000.0,
            buy: true,
            at: 4_000,
            lighter_id: None,
            taker_wallet: Some(taker.clone()),
            maker_wallet: Some(maker.clone()),
            order_key: None,
        });
        let st = svc.state.lock().unwrap();
        assert_eq!(st.wallets.len(), 3);
        assert!(st.wallets.contains_key(&taker));
        assert!(st.wallets.contains_key(&maker));
    }

    #[test]
    fn poll_scheduler_prioritizes_unpolled_then_top6_orders_then_stalest() {
        let mut state = TrackerState::new(1_000);
        // Seed 8 wallets with distinct account values (wallets 1..=8 have $8M down to $1M).
        let entries: Vec<LeaderboardEntry> = (1..=8)
            .map(|i| LeaderboardEntry {
                address: wallet_addr(i),
                account_value: (9 - i) as f64 * 1_000_000.0,
                display_name: None,
                day_volume: 500_000.0,
            })
            .collect();
        state.apply_leaderboard(entries, 1_000);

        // First unpolled job must pick wallet 1 (highest accountValue = $8M).
        assert_eq!(state.next_poll_job(2_000), Some(PollJob::Clearinghouse(wallet_addr(1))));

        // Mark all 9 wallets (HLP + 1..=8) polled at distinct timestamps.
        let mut ts = 10_000;
        let addrs: Vec<String> = state.wallets.keys().cloned().collect();
        for addr in addrs {
            ts += 1_000;
            let av = state.wallets.get(&addr).unwrap().account_value;
            state.apply_clearinghouse_state(
                &addr,
                ClearinghouseSnapshot { account_value: av, total_ntl_pos: 0.0, positions: HashMap::new() },
                ts,
            );
        }

        // Now all wallets have been polled once -> next 6 jobs must be OpenOrders for top 6 wallets (1..=6).
        let mut order_polled = HashSet::new();
        for step in 0..OPEN_ORDERS_TOP_WALLETS {
            let job = state.next_poll_job(30_000 + step as i64 * 3_000).unwrap();
            match job {
                PollJob::OpenOrders(addr) => {
                    assert!(order_polled.insert(addr.clone()), "duplicate open orders poll");
                    state.apply_open_orders(&addr, Vec::new(), 30_000 + step as i64 * 3_000);
                }
                other => panic!("expected OpenOrders for top-6 wallet, got {other:?}"),
            }
        }
        for i in 1..=6 {
            assert!(order_polled.contains(&wallet_addr(i)), "top-6 wallet {i} must poll open orders");
        }
        assert!(!order_polled.contains(&wallet_addr(7)), "wallet 7 outside top-6");
        assert!(!order_polled.contains(&wallet_addr(8)), "wallet 8 outside top-6");

        // Once top-6 orders are fresh (< 90s), scheduler returns to stalest Clearinghouse poll.
        assert!(matches!(state.next_poll_job(50_000), Some(PollJob::Clearinghouse(_))));
    }

    #[test]
    fn handles_side_flip_reduction_and_minimal_leaderboard_fixtures() {
        let addr = "0xabcdef0123456789abcdef0123456789abcdef01";
        let mut state = TrackerState::new(1_000);
        state.observe_wallet(addr, 1_000);

        let pos = |szi: f64, mark: f64| WhalePosition {
            coin: "SOL".to_string(),
            szi,
            notional_usd: szi.abs() * mark,
            entry_px: mark,
            mark_px: mark,
            liquidation_px: None,
            leverage: Some(10.0),
            unrealized_pnl: 0.0,
        };

        // Baseline: +5,000 SOL @ $100 = $500K long.
        state.apply_clearinghouse_state(
            addr,
            ClearinghouseSnapshot {
                account_value: 2_000_000.0,
                total_ntl_pos: 500_000.0,
                positions: HashMap::from([("SOL".to_string(), pos(5_000.0, 100.0))]),
            },
            2_000,
        );

        // Reduce by 3,000 SOL ($300K) to +2,000 SOL -> "Reduced Long", side = "sell".
        let red = state.apply_clearinghouse_state(
            addr,
            ClearinghouseSnapshot {
                account_value: 2_000_000.0,
                total_ntl_pos: 200_000.0,
                positions: HashMap::from([("SOL".to_string(), pos(2_000.0, 100.0))]),
            },
            5_000,
        );
        assert_eq!(red.len(), 1);
        assert_eq!(red[0].side, "sell");
        assert!(red[0].label.as_deref().unwrap().contains("Reduced Long"));

        // Flip from +2,000 SOL to -2,000 SOL (delta = 4,000 SOL = $400K) -> "Flipped Short", side = "sell".
        let flip = state.apply_clearinghouse_state(
            addr,
            ClearinghouseSnapshot {
                account_value: 2_000_000.0,
                total_ntl_pos: 200_000.0,
                positions: HashMap::from([("SOL".to_string(), pos(-2_000.0, 100.0))]),
            },
            8_000,
        );
        assert_eq!(flip.len(), 1);
        assert_eq!(flip[0].side, "sell");
        assert!((flip[0].usd - 400_000.0).abs() < 1.0);
        assert!(flip[0].label.as_deref().unwrap().contains("Flipped Short"));

        // Minimal leaderboard fixture (numeric accountValue, no windowPerformances, mixed case + invalid row).
        let minimal = format!(
            r#"{{"leaderboardRows":[
                {{"ethAddress":"invalid","accountValue":999999999}},
                {{"ethAddress":"{}","accountValue":1250000}},
                {{"ethAddress":"{}","accountValue":"2500000"}}
            ]}}"#,
            addr.to_ascii_uppercase(),
            wallet_addr(42)
        );
        let parsed = parse_leaderboard(minimal.as_bytes(), 12).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].address, wallet_addr(42));
        assert_eq!(parsed[1].address, addr);
        assert_eq!(short_wallet(addr), "0xabcd…ef01");
        assert_eq!(canonical_coin("xyz:SP500"), "SP500");
        assert_eq!(canonical_coin("kPEPE"), "1000PEPE");
    }

    #[test]
    fn parses_full_four_window_leaderboard_and_scores_smart_money() {
        let a_pro = wallet_addr(11);
        let a_micro = wallet_addr(12);
        let a_dormant = wallet_addr(13);
        let a_loser = wallet_addr(14);
        let payload = format!(
            r#"{{
                "leaderboardRows": [
                    {{"ethAddress":"{HLP_VAULT_ADDRESS}","accountValue":"150000000","displayName":"HLP","windowPerformances":[["day",{{"pnl":"100000","roi":"0.01","vlm":"50000000"}}],["month",{{"pnl":"5000000","roi":"0.05","vlm":"900000000"}}],["allTime",{{"pnl":"50000000","roi":"0.40","vlm":"5000000000"}}]]}},
                    {{"ethAddress":"{a_pro}","accountValue":"2500000","displayName":"AlphaDesk","windowPerformances":[["day",{{"pnl":"45000","roi":"0.018","vlm":"12000000"}}],["week",{{"pnl":"210000","roi":"0.09","vlm":"65000000"}}],["month",{{"pnl":"850000","roi":"0.34","vlm":"210000000"}}],["allTime",{{"pnl":"4200000","roi":"1.85","vlm":"1800000000"}}]]}},
                    {{"ethAddress":"{a_micro}","accountValue":"150","displayName":"MicroGamer","windowPerformances":[["day",{{"pnl":"500","roi":"3.33","vlm":"1200"}}],["week",{{"pnl":"600","roi":"4.0","vlm":"2000"}}],["month",{{"pnl":"700","roi":"4.6","vlm":"2500"}}],["allTime",{{"pnl":"750","roi":"5.0","vlm":"3000"}}]]}},
                    {{"ethAddress":"{a_dormant}","accountValue":"90000000","displayName":"Dormant","windowPerformances":[["day",{{"pnl":"0","roi":"0","vlm":"0"}}],["week",{{"pnl":"0","roi":"0","vlm":"0"}}],["month",{{"pnl":"0","roi":"0","vlm":"0"}}],["allTime",{{"pnl":"1000000","roi":"0.01","vlm":"1000"}}]]}},
                    {{"ethAddress":"{a_loser}","accountValue":"3000000","displayName":"RektWhale","windowPerformances":[["day",{{"pnl":"-120000","roi":"-0.04","vlm":"25000000"}}],["week",{{"pnl":"-400000","roi":"-0.12","vlm":"80000000"}}],["month",{{"pnl":"-900000","roi":"-0.25","vlm":"240000000"}}],["allTime",{{"pnl":"-1500000","roi":"-0.33","vlm":"900000000"}}]]}}
                ]
            }}"#
        );

        let full = parse_leaderboard_full(payload.as_bytes(), 50).unwrap();
        assert!(full.iter().all(|r| r.address != HLP_VAULT_ADDRESS), "HLP excluded from trader ranks");
        let pro = full.iter().find(|r| r.address == a_pro).unwrap();
        let micro = full.iter().find(|r| r.address == a_micro).unwrap();
        let dormant = full.iter().find(|r| r.address == a_dormant).unwrap();
        let loser = full.iter().find(|r| r.address == a_loser).unwrap();

        assert!((pro.windows.month.pnl - 850_000.0).abs() < 1e-6);
        assert!((pro.windows.all_time.roi - 1.85).abs() < 1e-6);
        assert!(pro.smart_score > micro.smart_score + 15.0, "micro ROI gamer must not outrank real pro: pro={} micro={}", pro.smart_score, micro.smart_score);
        assert!(pro.smart_score > dormant.smart_score + 20.0, "dormant treasury must not outrank active pro");
        assert!(pro.smart_score > loser.smart_score + 30.0, "consistent winner must far outrank losing whale");
        assert!(pro.consistency >= 0.99, "all 4 windows positive => consistency 1.0");
        assert!(loser.consistency <= 0.01, "all 4 windows negative => consistency 0.0");
    }

    #[test]
    fn leaderboard_query_filters_sorts_and_enriches_live_exposure() {
        let a1 = wallet_addr(21);
        let a2 = wallet_addr(22);
        let payload = format!(
            r#"{{
                "leaderboardRows": [
                    {{"ethAddress":"{a1}","accountValue":"2000000","displayName":"AlphaOne","windowPerformances":[["day",{{"pnl":"10000","roi":"0.005","vlm":"5000000"}}],["week",{{"pnl":"120000","roi":"0.06","vlm":"30000000"}}],["month",{{"pnl":"600000","roi":"0.30","vlm":"120000000"}}],["allTime",{{"pnl":"2000000","roi":"1.0","vlm":"500000000"}}]]}},
                    {{"ethAddress":"{a2}","accountValue":"40000","displayName":"SmallStar","windowPerformances":[["day",{{"pnl":"5000","roi":"0.12","vlm":"900000"}}],["week",{{"pnl":"20000","roi":"0.50","vlm":"4000000"}}],["month",{{"pnl":"40000","roi":"1.0","vlm":"12000000"}}],["allTime",{{"pnl":"60000","roi":"1.5","vlm":"25000000"}}]]}}
                ]
            }}"#
        );
        let full = parse_leaderboard_full(payload.as_bytes(), 50).unwrap();
        let mut state = TrackerState::new(1_000);
        state.apply_leaderboard_full(full, 2_000);
        state.apply_clearinghouse_state(
            &a1,
            ClearinghouseSnapshot {
                account_value: 2_100_000.0,
                total_ntl_pos: 3_500_000.0,
                positions: HashMap::from([(
                    "BTC".to_string(),
                    WhalePosition {
                        coin: "BTC".into(),
                        szi: 35.0,
                        notional_usd: 3_500_000.0,
                        entry_px: 98_000.0,
                        mark_px: 100_000.0,
                        liquidation_px: Some(75_000.0),
                        leverage: Some(10.0),
                        unrealized_pnl: 70_000.0,
                    },
                )]),
            },
            3_000,
        );

        // minAccountValue=50_000 excludes a2 ($40K).
        let q1 = state.leaderboard_snapshot("month", "score", 50_000.0, 20, None);
        let rows1 = q1["rows"].as_array().unwrap();
        assert_eq!(rows1.len(), 1);
        assert_eq!(rows1[0]["wallet"], a1);
        assert_eq!(rows1[0]["isTracked"], true);
        assert_eq!(rows1[0]["topCoin"], "BTC");
        assert!((rows1[0]["totalExposureUsd"].as_f64().unwrap() - 3_500_000.0).abs() < 1.0);

        // minAccountValue=0 + sort=roi puts a2 (100% month ROI) above a1 (30%).
        let q2 = state.leaderboard_snapshot("month", "roi", 0.0, 20, None);
        let rows2 = q2["rows"].as_array().unwrap();
        assert_eq!(rows2.len(), 2);
        assert_eq!(rows2[0]["wallet"], a2);

        // Search filter matches displayName case-insensitively.
        let q3 = state.leaderboard_snapshot("month", "score", 0.0, 20, Some("alpha"));
        assert_eq!(q3["rows"].as_array().unwrap().len(), 1);
        assert_eq!(q3["rows"][0]["wallet"], a1);
    }

    #[test]
    fn positions_snapshot_includes_coin_exposure_and_recent_changes() {
        let a1 = wallet_addr(31);
        let a2 = wallet_addr(32);
        let mut state = TrackerState::new(1_000);
        state.observe_wallet(&a1, 1_000);
        state.observe_wallet(&a2, 1_000);

        state.apply_clearinghouse_state(
            &a1,
            ClearinghouseSnapshot {
                account_value: 5_000_000.0,
                total_ntl_pos: 2_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: 20.0, notional_usd: 2_000_000.0, entry_px: 99_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(5.0), unrealized_pnl: 20_000.0 },
                )]),
            },
            2_000,
        );
        // Second poll adds +$1M BTC long -> triggers delta recorded in recentChanges.
        let evs = state.apply_clearinghouse_state(
            &a1,
            ClearinghouseSnapshot {
                account_value: 5_000_000.0,
                total_ntl_pos: 3_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: 30.0, notional_usd: 3_000_000.0, entry_px: 99_300.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(5.0), unrealized_pnl: 21_000.0 },
                )]),
            },
            5_000,
        );
        assert_eq!(evs.len(), 1);
        state.apply_clearinghouse_state(
            &a2,
            ClearinghouseSnapshot {
                account_value: 3_000_000.0,
                total_ntl_pos: 1_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: -10.0, notional_usd: 1_000_000.0, entry_px: 101_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(5.0), unrealized_pnl: 10_000.0 },
                )]),
            },
            6_000,
        );

        let snap = state.snapshot(None);
        let exp = snap["coinExposure"].as_array().unwrap();
        assert_eq!(exp.len(), 1);
        assert_eq!(exp[0]["coin"], "BTC");
        assert!((exp[0]["longUsd"].as_f64().unwrap() - 3_000_000.0).abs() < 1.0);
        assert!((exp[0]["shortUsd"].as_f64().unwrap() - 1_000_000.0).abs() < 1.0);
        assert!((exp[0]["netUsd"].as_f64().unwrap() - 2_000_000.0).abs() < 1.0);
        assert_eq!(exp[0]["longCount"], 1);
        assert_eq!(exp[0]["shortCount"], 1);
        let changes = snap["recentChanges"].as_array().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["coin"], "BTC");
        assert_eq!(changes[0]["wallet"], a1);
    }

    #[test]
    fn watched_wallets_are_pinned_separately_and_evicted_cleanly() {
        let mut state = TrackerState::new(1_000);
        let w_user = wallet_addr(777);
        state.set_watched_wallets(vec![w_user.to_ascii_uppercase()], 2_000);
        assert!(state.wallets.get(&w_user).is_some_and(|w| w.watched));

        // Flood 30 dynamic wallets — watched wallet MUST survive eviction.
        for i in 100..130 {
            state.observe_wallet(&wallet_addr(i), 3_000 + i64::from(i));
        }
        assert!(state.wallets.contains_key(&w_user), "watched wallet must survive dynamic LRU eviction");

        // Unwatching removes the watched flag so enforce_cap reclaims the extra slot immediately.
        state.set_watched_wallets(Vec::new(), 50_000);
        assert!(
            !state.wallets.contains_key(&w_user),
            "unwatched oldest wallet should be evicted once watched cap drops"
        );
        assert!(state.wallets.len() <= MAX_TRACKED_WALLETS);

        // Under cap, unwatching keeps the entry with watched=false.
        let mut under_cap = TrackerState::new(1_000);
        under_cap.set_watched_wallets(vec![w_user.clone()], 2_000);
        assert!(under_cap.wallets.get(&w_user).is_some_and(|w| w.watched));
        under_cap.set_watched_wallets(Vec::new(), 3_000);
        assert!(under_cap.wallets.get(&w_user).is_some_and(|w| !w.watched));
    }

    #[test]
    fn smart_money_summary_excludes_hlp_and_captures_skew_and_flips() {
        let mut state = TrackerState::new(1_000);
        let s1 = wallet_addr(11);
        let s2 = wallet_addr(12);
        let low = wallet_addr(13);
        let lb = vec![
            SmartWalletEntry {
                address: s1.clone(),
                display_name: Some("Top1".into()),
                account_value: 5_000_000.0,
                windows: WindowPerformances::default(),
                smart_score: 82.0,
                consistency: 1.0,
            },
            SmartWalletEntry {
                address: s2.clone(),
                display_name: Some("Top2".into()),
                account_value: 3_000_000.0,
                windows: WindowPerformances::default(),
                smart_score: 74.0,
                consistency: 0.75,
            },
            SmartWalletEntry {
                address: low.clone(),
                display_name: Some("Noise".into()),
                account_value: 1_000_000.0,
                windows: WindowPerformances::default(),
                smart_score: 25.0,
                consistency: 0.25,
            },
        ];
        state.apply_leaderboard_full(lb, 2_000);
        state.observe_wallet(&low, 2_100);

        state.apply_clearinghouse_state(
            HLP_VAULT_ADDRESS,
            ClearinghouseSnapshot {
                account_value: 200_000_000.0,
                total_ntl_pos: 50_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: -500.0, notional_usd: 50_000_000.0, entry_px: 100_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(2.0), unrealized_pnl: 0.0 },
                )]),
            },
            3_000,
        );
        state.apply_clearinghouse_state(
            &low,
            ClearinghouseSnapshot {
                account_value: 1_000_000.0,
                total_ntl_pos: 10_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: -100.0, notional_usd: 10_000_000.0, entry_px: 100_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(10.0), unrealized_pnl: 0.0 },
                )]),
            },
            3_100,
        );
        state.apply_clearinghouse_state(
            &s1,
            ClearinghouseSnapshot {
                account_value: 5_000_000.0,
                total_ntl_pos: 2_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: -20.0, notional_usd: 2_000_000.0, entry_px: 100_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(4.0), unrealized_pnl: 0.0 },
                )]),
            },
            3_200,
        );
        state.apply_clearinghouse_state(
            &s1,
            ClearinghouseSnapshot {
                account_value: 5_000_000.0,
                total_ntl_pos: 4_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: 40.0, notional_usd: 4_000_000.0, entry_px: 100_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(5.0), unrealized_pnl: 0.0 },
                )]),
            },
            4_000,
        );
        state.apply_clearinghouse_state(
            &s2,
            ClearinghouseSnapshot {
                account_value: 3_000_000.0,
                total_ntl_pos: 2_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: 20.0, notional_usd: 2_000_000.0, entry_px: 100_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(3.0), unrealized_pnl: 0.0 },
                )]),
            },
            4_500,
        );

        let sm = state.smart_money_summary("BTC", 15, 10_000).expect("smart money summary");
        assert_eq!(sm.long_wallets, 2);
        assert_eq!(sm.short_wallets, 0);
        assert!((sm.smart_long_usd - 6_000_000.0).abs() < 1.0);
        assert!((sm.skew - 1.0).abs() < 1e-6);
        assert_eq!(sm.recent_flips_long, 1);
        assert!((sm.avg_smart_score - 78.0).abs() < 0.1);

        // Second Smart Money wallet flipping Long within 15m triggers a Consensus Flip alert once (respecting cooldown).
        state.apply_clearinghouse_state(
            &s2,
            ClearinghouseSnapshot {
                account_value: 3_000_000.0,
                total_ntl_pos: 2_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: -20.0, notional_usd: 2_000_000.0, entry_px: 100_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(3.0), unrealized_pnl: 0.0 },
                )]),
            },
            5_000,
        );
        state.apply_clearinghouse_state(
            &s2,
            ClearinghouseSnapshot {
                account_value: 3_000_000.0,
                total_ntl_pos: 3_000_000.0,
                positions: HashMap::from([(
                    "BTC".into(),
                    WhalePosition { coin: "BTC".into(), szi: 30.0, notional_usd: 3_000_000.0, entry_px: 100_000.0, mark_px: 100_000.0, liquidation_px: None, leverage: Some(3.0), unrealized_pnl: 0.0 },
                )]),
            },
            6_000,
        );
        let flips = state.detect_consensus_flips(15, 10_000);
        assert_eq!(flips.len(), 1);
        assert_eq!(flips[0].coin, "BTC");
        assert_eq!(flips[0].direction, "long");
        assert_eq!(flips[0].wallet_count, 2);
        // Immediate re-call within 15m cooldown must not duplicate!
        assert!(state.detect_consensus_flips(15, 11_000).is_empty());
    }

    #[test]
    fn shadow_wallets_pin_independently_and_report_only_baselined_positions() {
        let mut state = TrackerState::new(1_000);
        let w_watch = wallet_addr(501);
        let w_shadow = wallet_addr(502);
        state.set_watched_wallets(vec![w_watch.clone()], 2_000);
        state.set_shadow_wallets(vec![w_shadow.clone()], 2_100);

        // Before baseline poll, w_shadow is omitted from active_positions_by_wallet.
        let before = state.active_positions_by_wallet(std::slice::from_ref(&w_shadow));
        assert!(!before.contains_key(&w_shadow));

        // Clearing watched wallets leaves shadow_pinned intact and vice versa.
        state.set_watched_wallets(Vec::new(), 2_500);
        assert!(state.wallets.get(&w_shadow).is_some_and(|w| w.shadow_pinned && !w.watched));

        // After baseline clearinghouse snapshot, positions appear with accurate direction & mark.
        state.apply_clearinghouse_state(
            &w_shadow,
            ClearinghouseSnapshot {
                account_value: 250_000.0,
                total_ntl_pos: 500_000.0,
                positions: HashMap::from([
                    (
                        "BTC".into(),
                        WhalePosition {
                            coin: "BTC".into(),
                            szi: -5.0,
                            notional_usd: 500_000.0,
                            entry_px: 100_000.0,
                            mark_px: 99_500.0,
                            liquidation_px: None,
                            leverage: Some(5.0),
                            unrealized_pnl: 2_500.0,
                        },
                    ),
                ]),
            },
            3_000,
        );
        let after = state.active_positions_by_wallet(std::slice::from_ref(&w_shadow));
        assert_eq!(after.len(), 1);
        assert_eq!(after[&w_shadow]["BTC"], (-1, 99_500.0, 500_000.0));

        // Clearing shadow wallets unpins shadow_pinned without disturbing watched wallets.
        state.set_watched_wallets(vec![w_watch.clone()], 3_500);
        state.set_shadow_wallets(Vec::new(), 3_600);
        assert!(state.wallets.get(&w_watch).is_some_and(|w| w.watched));
        assert!(state.wallets.get(&w_shadow).is_some_and(|w| !w.shadow_pinned));
    }

    #[test]
    fn resolves_all_five_dynamic_smart_money_cohorts_and_excludes_hlp() {
        let mut state = TrackerState::new(1_000);
        let mk_entry = |idx: u32, eq: f64, pnl: f64, roi: f64, vlm: f64, score: f64| SmartWalletEntry {
            address: wallet_addr(idx),
            display_name: Some(format!("W{idx}")),
            account_value: eq,
            windows: WindowPerformances {
                day: WindowPerf { pnl: pnl * 0.1, roi: roi * 0.1, vlm: vlm * 0.1 },
                week: WindowPerf { pnl: pnl * 0.4, roi: roi * 0.4, vlm: vlm * 0.4 },
                month: WindowPerf { pnl, roi, vlm },
                all_time: WindowPerf { pnl: pnl * 2.0, roi: roi * 2.0, vlm: vlm * 2.0 },
            },
            smart_score: score,
            consistency: 0.8,
        };
        let mut hlp = mk_entry(1, 50_000_000.0, 9_000_000.0, 2.0, 500_000_000.0, 99.0);
        hlp.address = HLP_VAULT_ADDRESS.to_string();

        let entries = vec![
            hlp,
            mk_entry(10, 500_000.0, 200_000.0, 0.4, 2_000_000.0, 88.0),
            mk_entry(11, 200_000.0, 450_000.0, 2.25, 1_500_000.0, 82.0),
            mk_entry(12, 300_000.0, -350_000.0, -0.7, 3_000_000.0, 18.0),
            mk_entry(13, 120_000.0, -120_000.0, -0.5, 900_000.0, 24.0),
        ];
        state.apply_leaderboard_full(entries, 2_000);

        // Give wallet 10 a live ETH whale position & HLP an even bigger ETH position (HLP must be excluded!)
        state.apply_clearinghouse_state(
            &wallet_addr(10),
            ClearinghouseSnapshot {
                account_value: 500_000.0,
                total_ntl_pos: 1_500_000.0,
                positions: HashMap::from([(
                    "ETH".into(),
                    WhalePosition { coin: "ETH".into(), szi: 500.0, notional_usd: 1_500_000.0, entry_px: 3_000.0, mark_px: 3_000.0, liquidation_px: None, leverage: Some(3.0), unrealized_pnl: 0.0 },
                )]),
            },
            3_000,
        );
        state.apply_clearinghouse_state(
            HLP_VAULT_ADDRESS,
            ClearinghouseSnapshot {
                account_value: 50_000_000.0,
                total_ntl_pos: 9_000_000.0,
                positions: HashMap::from([(
                    "ETH".into(),
                    WhalePosition { coin: "ETH".into(), szi: 3_000.0, notional_usd: 9_000_000.0, entry_px: 3_000.0, mark_px: 3_000.0, liquidation_px: None, leverage: Some(1.0), unrealized_pnl: 0.0 },
                )]),
            },
            3_000,
        );

        let top_score = state.resolve_cohort("top_score_5", None).unwrap();
        assert_eq!(top_score.wallets[0].wallet, wallet_addr(10));
        assert!(top_score.wallets.iter().all(|w| w.wallet != HLP_VAULT_ADDRESS));

        let top_pnl = state.resolve_cohort("top_pnl_5", None).unwrap();
        assert_eq!(top_pnl.wallets[0].wallet, wallet_addr(11));

        let top_roi = state.resolve_cohort("top_roi_5", None).unwrap();
        assert_eq!(top_roi.wallets[0].wallet, wallet_addr(11));

        let top_eth = state.resolve_cohort("top_coin_5", Some("eth")).unwrap();
        assert_eq!(top_eth.wallets.len(), 1);
        assert_eq!(top_eth.wallets[0].wallet, wallet_addr(10));

        let inv = state.resolve_cohort("inverse_crowded_5", None).unwrap();
        assert_eq!(inv.recommended_mode, "inverse");
        assert_eq!(inv.wallets.len(), 2);
        assert_eq!(inv.wallets[0].wallet, wallet_addr(12));
        assert!(state.resolve_cohort("nonexistent", None).is_none());
    }

    #[test]
    fn copyability_score_rewards_swing_whales_and_flags_thin_edge_hft_bots() {
        let swing_m = WindowPerf { pnl: 450_000.0, roi: 0.45, vlm: 20_000_000.0 }; // 225 bps edge, 20x turnover
        let (sc_swing, style_swing) = compute_copyability_score(1_000_000.0, &swing_m, &swing_m);
        assert_eq!(style_swing, "swing");
        assert!(sc_swing >= 80.0, "swing whale should score >=80, got {sc_swing}");

        let hft_m = WindowPerf { pnl: 120_000.0, roi: 0.12, vlm: 800_000_000.0 }; // 1.5 bps edge, 800x turnover
        let (sc_hft, style_hft) = compute_copyability_score(1_000_000.0, &hft_m, &hft_m);
        assert_eq!(style_hft, "hft_mm");
        assert!(sc_hft < 20.0, "HFT/MM bot should score <20, got {sc_hft}");

        let losing = WindowPerf { pnl: -50_000.0, roi: -0.05, vlm: 5_000_000.0 };
        let (sc_lose, style_lose) = compute_copyability_score(1_000_000.0, &losing, &losing);
        assert_eq!(style_lose, "unprofitable");
        assert_eq!(sc_lose, 0.0);

        // Micro-volume dust (<$10k) and micro-account turnover must not be inflated.
        let dust = WindowPerf { pnl: 50.0, roi: 0.5, vlm: 500.0 };
        assert_eq!(compute_copyability_score(100.0, &dust, &dust), (0.0, "unprofitable"));

        // leaderboard_snapshot(sort="copyability") must honor "copyability" sort key and rank swing whale #1.
        let mut state = TrackerState::new(1_000);
        state.apply_leaderboard_full(
            vec![
                SmartWalletEntry {
                    address: wallet_addr(1),
                    display_name: Some("HftBot".into()),
                    account_value: 1_000_000.0,
                    windows: WindowPerformances { day: hft_m, week: hft_m, month: hft_m, all_time: hft_m },
                    smart_score: 95.0,
                    consistency: 1.0,
                },
                SmartWalletEntry {
                    address: wallet_addr(2),
                    display_name: Some("SwingWhale".into()),
                    account_value: 1_000_000.0,
                    windows: WindowPerformances { day: swing_m, week: swing_m, month: swing_m, all_time: swing_m },
                    smart_score: 75.0,
                    consistency: 0.75,
                },
            ],
            2_000,
        );
        let snap = state.leaderboard_snapshot("month", "copyability", 0.0, 10, None);
        assert_eq!(snap["sort"], "copyability");
        assert_eq!(snap["rows"][0]["displayName"], "SwingWhale");
        assert_eq!(snap["rows"][0]["traderStyle"], "swing");
        assert_eq!(snap["rows"][1]["displayName"], "HftBot");
        assert_eq!(snap["rows"][1]["traderStyle"], "hft_mm");
    }
}
