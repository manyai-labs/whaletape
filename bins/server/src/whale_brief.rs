//! Step 3 — LLM Connection Layer:
//!
//! 1. Deterministic multi-pillar confluence engine (`score_confluence`) combining:
//!    - Active TWAP / algo slicers (Step 1)
//!    - Spot-vs-Perp whale flow + non-zero z-scores + whale VWAP position (Step 2)
//!    - Minute-by-minute NL/NS OI attribution regime (Step 2)
//!    - ±X% orderbook depth imbalance percentile + LT skew with `DepthCoverage` guard (Step 2)
//!    - 10ms hidden passive iceberg absorptions & 5ms cross-venue SOR sweeps (Step 1)
//!    - 1h on-chain CEX flows & realized liquidations (`whale_event`)
//!    - Cross-exchange 8h-normalized perpetual funding rate extremes (`funding`)
//!    - ±25% Standing Liquidation Map magnet skew & 24h OI-by-Price buildup zones (`whale_context`)
//!    - Cross-venue composite Long/Short account ratio (`long_short`)
//!    - Tracked Hyperliquid whale positions, nearest liquidation clusters & resting open orders
//! 2. Compact REST endpoints:
//!    - `GET /api/whales/brief?coin=BTC&windowMin=15&format=json|markdown`
//!    - `GET /api/whales/scan?windowMin=15` (multi-coin confluence scanner)
//! 3. Native Read-Only Streamable HTTP MCP JSON-RPC 2.0 server (`POST /api/mcp` & `GET /api/mcp`):
//!    Exposes 7 strictly read-only tools for Claude, Codex, Gemini, Cursor, T3 Code, or custom
//!    LLM bots: `get_market_brief`, `scan_confluence`, `list_active_slicers`, `get_whale_levels`,
//!    `get_oi_nlns`, `get_funding_and_liq_map`, and `get_recent_whale_events`.

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_core::format::{format_price, format_turnover};
use tradoor_store::now_ms;

use crate::api::{ApiError, ApiResult, AppState};
use crate::funding::FundingSummary;
use crate::liquidations::Answer;
use crate::whale_context::{query_oi_and_liq_summary, LiqMapSummary, OiProfileSummary, StandingLiqInput};
use crate::whale_hyperliquid::SmartMoneyCoinSummary;
use crate::whale_signals::coin_scale;
use crate::whales::{valid_coin, CAPTURE_MIN_USD};

const BRIEF_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(8);
const HOUR_MS: i64 = 3_600_000;
const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const SERVER_NAME: &str = "tradoor-whale-mcp";

// ---------------------------------------------------------------- Deterministic Confluence Engine

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyLevel {
    pub price: f64,
    pub side: &'static str,
    pub kind: &'static str,
    pub usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distance_pct: Option<f64>,
    pub label: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfluenceSummary {
    /// `"bullish" | "bearish" | "conflicted" | "neutral"`
    pub bias: &'static str,
    /// Net directional score in `-10..=10`.
    pub score: i32,
    /// Total number of independent active microstructure signals/anomalies.
    pub anomaly_count: usize,
    /// True when `>= 2` independent signals fire (high-value trigger for LLM interpretation).
    pub llm_recommended: bool,
    pub bullish_factors: Vec<String>,
    pub bearish_factors: Vec<String>,
    pub key_levels: Vec<KeyLevel>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OnchainSummary1h {
    pub coin_cex_inflow_usd: f64,
    pub coin_cex_outflow_usd: f64,
    pub stablecoin_cex_inflow_usd: f64,
    pub stablecoin_cex_outflow_usd: f64,
    /// Positive = bullish (asset outflows + stablecoin dry-powder inflows); negative = bearish.
    pub net_bullish_usd: f64,
    pub events: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LiquidationsSummary1h {
    pub long_liq_usd: f64,
    pub short_liq_usd: f64,
    pub events: i64,
}

/// Additional Phase 4 microstructure context fed into `score_confluence`:
/// cross-exchange 8h funding, 24h OI-by-Price zones, and ±25% Standing Liquidation Map clusters.
#[derive(Clone, Debug, Default)]
pub struct MicrostructureExtras {
    pub funding: Option<FundingSummary>,
    pub oi_profile: Option<OiProfileSummary>,
    pub liq_map: Option<LiqMapSummary>,
    pub smart_money: Option<SmartMoneyCoinSummary>,
}

/// Deterministic, side-effect-free multi-pillar confluence scorer over Step 1 + Step 2 + Phase 4 state.
pub fn score_confluence(
    coin: &str,
    price: Option<f64>,
    signals: &Value,
    context: &Value,
    hl: &Value,
    onchain: &OnchainSummary1h,
    liqs: &LiquidationsSummary1h,
    extras: &MicrostructureExtras,
) -> ConfluenceSummary {
    let mut bull_pts = 0i32;
    let mut bear_pts = 0i32;
    let mut bull_factors: Vec<String> = Vec::new();
    let mut bear_factors: Vec<String> = Vec::new();
    let mut levels: Vec<KeyLevel> = Vec::new();

    let dist_pct = |lvl_px: f64| -> Option<f64> {
        let px = price.filter(|p| p.is_finite() && *p > 0.0)?;
        (lvl_px.is_finite() && lvl_px > 0.0).then(|| ((lvl_px - px) / px) * 100.0)
    };

    // 1. Active TWAP / Algo Slicers (Step 1)
    if let Some(slicers) = signals["slicers"].as_array() {
        for s in slicers.iter().take(3) {
            let side = s["side"].as_str().unwrap_or("");
            let rate = s["rateUsdMin"].as_f64().unwrap_or(0.0);
            let total = s["totalUsd"].as_f64().unwrap_or(0.0);
            let dur = s["durationMin"].as_f64().unwrap_or(0.0);
            let venue = s["venue"].as_str().unwrap_or("venue");
            let every_s = s["everyS"].as_i64().unwrap_or(0);
            let pts = if rate >= 100_000.0 { 2 } else { 1 };
            let msg = format!(
                "Active TWAP {side} on {venue} (${}/m every {every_s}s, {dur:.0}m, ${} total)",
                format_turnover(rate),
                format_turnover(total)
            );
            if side == "buy" {
                bull_pts += pts;
                bull_factors.push(msg);
            } else if side == "sell" {
                bear_pts += pts;
                bear_factors.push(msg);
            }
        }
    }

    // 2. Spot-vs-Perp Whale Flow, Non-Zero Z-Scores & Session Whale VWAP (Step 2)
    let flow = &context["flow"];
    if flow.is_object() {
        let ws = &flow["tiers"]["whaleSpot"];
        let wp = &flow["tiers"]["whalePerp"];
        let ws_z = ws["nonZeroZ"].as_f64();
        let wp_z = wp["nonZeroZ"].as_f64();
        let ws_net = ws["netUsd"].as_f64().unwrap_or(0.0);
        let wp_net = wp["netUsd"].as_f64().unwrap_or(0.0);
        let total_whale_net = ws_net + wp_net;
        let skew = flow["sizeSkewLog2"].as_f64();
        let dom = flow["dominantWhaleShare"].as_bool().unwrap_or(false);

        if let Some(z) = ws_z.filter(|z| z.abs() >= 2.0) {
            let msg = format!("Whale Spot CVD anomaly ({z:+.1}σ, net {}${})", if ws_net >= 0.0 { "+" } else { "-" }, format_turnover(ws_net.abs()));
            if z > 0.0 {
                bull_pts += 2;
                bull_factors.push(msg);
            } else {
                bear_pts += 2;
                bear_factors.push(msg);
            }
        } else if let Some(z) = wp_z.filter(|z| z.abs() >= 2.0) {
            let msg = format!("Whale Perp CVD anomaly ({z:+.1}σ, net {}${})", if wp_net >= 0.0 { "+" } else { "-" }, format_turnover(wp_net.abs()));
            if z > 0.0 {
                bull_pts += 2;
                bull_factors.push(msg);
            } else {
                bear_pts += 2;
                bear_factors.push(msg);
            }
        } else if total_whale_net.abs() >= 250_000.0 && (dom || skew.is_some_and(|s| s.abs() >= 0.6)) {
            let msg = format!(
                "Whale flow skew ({}${} net, whale share {:.0}%)",
                if total_whale_net >= 0.0 { "+" } else { "-" },
                format_turnover(total_whale_net.abs()),
                flow["whaleSharePct"].as_f64().unwrap_or(0.0)
            );
            if total_whale_net > 0.0 {
                bull_pts += 1;
                bull_factors.push(msg);
            } else {
                bear_pts += 1;
                bear_factors.push(msg);
            }
        }

        // Session Whale Buy/Sell VWAP structural levels
        let sess = &flow["whaleVwapSession"];
        if let (Some(vw), Some(usd)) = (sess["buyVwap"].as_f64(), sess["buyUsd"].as_f64()) {
            if vw > 0.0 && usd > 0.0 {
                levels.push(KeyLevel {
                    price: vw,
                    side: "buy",
                    kind: "whale_buy_vwap",
                    usd,
                    distance_pct: dist_pct(vw),
                    label: format!("Session Whale Buy VWAP (${} bought)", format_turnover(usd)),
                });
            }
        }
        if let (Some(vw), Some(usd)) = (sess["sellVwap"].as_f64(), sess["sellUsd"].as_f64()) {
            if vw > 0.0 && usd > 0.0 {
                levels.push(KeyLevel {
                    price: vw,
                    side: "sell",
                    kind: "whale_sell_vwap",
                    usd,
                    distance_pct: dist_pct(vw),
                    label: format!("Session Whale Sell VWAP (${} sold)", format_turnover(usd)),
                });
            }
        }
    }

    // 3. Minute-by-Minute NL/NS OI Regime (Step 2)
    let nlns = &context["nlns"];
    if let Some(regime) = nlns["regime"].as_str() {
        let net_oi = nlns["netOiChangeUsd"].as_f64().unwrap_or(0.0);
        let taker_pct = nlns["takerAttributedPct"].as_f64().unwrap_or(0.0);
        if taker_pct >= 50.0 {
            match regime {
                "long_buildup" => {
                    bull_pts += 1;
                    bull_factors.push(format!(
                        "OI Long Buildup (+${} new longs, net ΔOI +${})",
                        format_turnover(nlns["newLongsUsd"].as_f64().unwrap_or(0.0)),
                        format_turnover(net_oi.max(0.0))
                    ));
                }
                "short_buildup" => {
                    bear_pts += 1;
                    bear_factors.push(format!(
                        "OI Short Buildup (+${} new shorts, net ΔOI +${})",
                        format_turnover(nlns["newShortsUsd"].as_f64().unwrap_or(0.0)),
                        format_turnover(net_oi.max(0.0))
                    ));
                }
                "short_covering" => {
                    bull_pts += 1;
                    bull_factors.push(format!(
                        "OI Short Covering (-${} shorts closed; squeeze/de-risking flow)",
                        format_turnover(nlns["shortsClosedUsd"].as_f64().unwrap_or(0.0))
                    ));
                }
                "long_unwinding" => {
                    bear_pts += 1;
                    bear_factors.push(format!(
                        "OI Long Unwinding (-${} longs closed)",
                        format_turnover(nlns["longsClosedUsd"].as_f64().unwrap_or(0.0))
                    ));
                }
                _ => {}
            }
        }
    }

    // 4. ±1.0% Orderbook Depth Percentile & LT Skew (guarded by DepthCoverage)
    let depth = &context["depth"];
    if let Some(bands) = depth["bands"].as_array() {
        // Use ±1.0% band (index 1) when it reaches bounds.
        if let Some(b1) = bands.iter().find(|b| b["bandBp"].as_f64() == Some(100.0)) {
            if b1["coverage"].as_str() == Some("reaches_bounds") {
                let imb = b1["imbalance"].as_f64().unwrap_or(0.0);
                let pct_rank = b1["imbalancePctRank"].as_f64();
                if pct_rank.is_some_and(|p| p >= 85.0) && imb >= 0.10 {
                    bull_pts += 1;
                    bull_factors.push(format!(
                        "±1% Book Bid-Heavy ({:+.1}% imbalance, P{:.0} vs {:.0}h history)",
                        imb * 100.0,
                        pct_rank.unwrap_or(0.0),
                        depth["historySpanHours"].as_f64().unwrap_or(0.0)
                    ));
                } else if pct_rank.is_some_and(|p| p <= 15.0) && imb <= -0.10 {
                    bear_pts += 1;
                    bear_factors.push(format!(
                        "±1% Book Ask-Heavy ({:+.1}% imbalance, P{:.0} vs {:.0}h history)",
                        imb * 100.0,
                        pct_rank.unwrap_or(0.0),
                        depth["historySpanHours"].as_f64().unwrap_or(0.0)
                    ));
                }
            }
        }
    }

    // 5. Recent 15m 10ms Passive Iceberg Absorptions (Step 1)
    if let Some(icebergs) = signals["icebergs"].as_array() {
        let (mut bid_ice, mut ask_ice) = (0.0f64, 0.0f64);
        for ic in icebergs {
            let usd = ic["absorbedUsd"].as_f64().unwrap_or(0.0);
            let side = ic["side"].as_str().unwrap_or("");
            if side == "buy" {
                bid_ice += usd;
            } else if side == "sell" {
                ask_ice += usd;
            }
            if levels.len() < 24 {
                if let Some(px) = ic["price"].as_f64().filter(|p| *p > 0.0) {
                    levels.push(KeyLevel {
                        price: px,
                        side: if side == "buy" { "buy" } else { "sell" },
                        kind: "iceberg_absorption",
                        usd,
                        distance_pct: dist_pct(px),
                        label: format!(
                            "{} iceberg absorbed ${} ({:.1}σ on {})",
                            if side == "buy" { "Bid" } else { "Ask" },
                            format_turnover(usd),
                            ic["sigma"].as_f64().unwrap_or(0.0),
                            ic["venue"].as_str().unwrap_or("venue")
                        ),
                    });
                }
            }
        }
        let net_ice = bid_ice - ask_ice;
        if net_ice >= 250_000.0 {
            bull_pts += 1;
            bull_factors.push(format!("Passive Bid Icebergs absorbed ${} (vs ${} ask)", format_turnover(bid_ice), format_turnover(ask_ice)));
        } else if net_ice <= -250_000.0 {
            bear_pts += 1;
            bear_factors.push(format!("Passive Ask Icebergs absorbed ${} (vs ${} bid)", format_turnover(ask_ice), format_turnover(bid_ice)));
        }
    }

    // 6. Recent 15m 5ms Cross-Venue SOR Coincidences (Step 1)
    if let Some(coinc) = signals["coincidences"].as_array() {
        let (mut buy_sor, mut sell_sor, mut buy_n, mut sell_n) = (0.0f64, 0.0f64, 0usize, 0usize);
        for c in coinc {
            let usd = c["usd"].as_f64().unwrap_or(0.0);
            if c["side"].as_str() == Some("buy") {
                buy_sor += usd;
                buy_n += 1;
            } else {
                sell_sor += usd;
                sell_n += 1;
            }
        }
        let net_sor = buy_sor - sell_sor;
        if net_sor >= 300_000.0 {
            bull_pts += 1;
            bull_factors.push(format!("5ms Cross-Venue Buy Sweeps ({buy_n}×, ${} vs ${} sell)", format_turnover(buy_sor), format_turnover(sell_sor)));
        } else if net_sor <= -300_000.0 {
            bear_pts += 1;
            bear_factors.push(format!("5ms Cross-Venue Sell Sweeps ({sell_n}×, ${} vs ${} buy)", format_turnover(sell_sor), format_turnover(buy_sor)));
        }
    }

    // 7. On-Chain 1h CEX Flows
    if onchain.net_bullish_usd >= 5_000_000.0 {
        bull_pts += 1;
        bull_factors.push(format!(
            "On-Chain 1h bullish flow (+${} net: {coin} CEX outflows ${}, stable inflows ${})",
            format_turnover(onchain.net_bullish_usd),
            format_turnover(onchain.coin_cex_outflow_usd),
            format_turnover(onchain.stablecoin_cex_inflow_usd)
        ));
    } else if onchain.net_bullish_usd <= -5_000_000.0 {
        bear_pts += 1;
        bear_factors.push(format!(
            "On-Chain 1h bearish flow (-${} net: {coin} CEX inflows ${}, stable outflows ${})",
            format_turnover(onchain.net_bullish_usd.abs()),
            format_turnover(onchain.coin_cex_inflow_usd),
            format_turnover(onchain.stablecoin_cex_outflow_usd)
        ));
    }

    // Collect top L2 standing/moved walls & Hyperliquid liquidation/order levels into `key_levels`.
    if let Some(walls) = signals["walls"].as_array() {
        for w in walls.iter().take(6) {
            if let (Some(px), Some(usd)) = (w["price"].as_f64(), w["usd"].as_f64()) {
                let side = if w["side"].as_str() == Some("buy") { "buy" } else { "sell" };
                let status = w["status"].as_str().unwrap_or("standing");
                let dwell = w["dwellS"].as_i64().unwrap_or(0);
                levels.push(KeyLevel {
                    price: px,
                    side,
                    kind: "l2_wall",
                    usd,
                    distance_pct: dist_pct(px),
                    label: format!("L2 {} wall (${}, {status}, {dwell}s)", if side == "buy" { "bid" } else { "ask" }, format_turnover(usd)),
                });
            }
        }
    }
    if let Some(positions) = hl["positions"].as_array() {
        for p in positions.iter().take(4) {
            if let (Some(liq), Some(usd)) = (p["liquidationPx"].as_f64(), p["notionalUsd"].as_f64()) {
                if liq > 0.0 && dist_pct(liq).is_none_or(|d| d.abs() <= 20.0) {
                    let is_long = p["side"].as_str() == Some("long");
                    let who = p["label"].as_str().unwrap_or("HL Whale");
                    levels.push(KeyLevel {
                        price: liq,
                        side: if is_long { "sell" } else { "buy" },
                        kind: "hl_liquidation",
                        usd,
                        distance_pct: dist_pct(liq),
                        label: format!("HL {} liq ({who}, ${})", if is_long { "Long" } else { "Short" }, format_turnover(usd)),
                    });
                }
            }
        }
    }
    if let Some(orders) = hl["orders"].as_array() {
        for o in orders.iter().take(4) {
            if let (Some(px), Some(usd)) = (o["price"].as_f64(), o["usd"].as_f64()) {
                if px > 0.0 && dist_pct(px).is_none_or(|d| d.abs() <= 20.0) {
                    let side = if o["side"].as_str() == Some("buy") { "buy" } else { "sell" };
                    let otype = o["orderType"].as_str().unwrap_or("Limit");
                    let who = o["label"].as_str().unwrap_or("HL Whale");
                    levels.push(KeyLevel {
                        price: px,
                        side,
                        kind: "hl_open_order",
                        usd,
                        distance_pct: dist_pct(px),
                        label: format!("HL {otype} {side} ({who}, ${})", format_turnover(usd)),
                    });
                }
            }
        }
    }
    // 8. Cross-Exchange 8h Perpetual Funding Extremes (contrarian crowding / squeeze fuel)
    if let Some(ref f) = extras.funding {
        if f.venues >= 2 {
            let rate_pct = f.rate8h * 100.0;
            if f.regime == "crowded_short" {
                bull_pts += 1;
                bull_factors.push(format!(
                    "Funding crowded short ({rate_pct:+.4}%/8h avg across {} venues, {:+.1}% APR — short-squeeze fuel)",
                    f.venues, f.annualized_pct
                ));
            } else if f.regime == "crowded_long" {
                bear_pts += 1;
                bear_factors.push(format!(
                    "Funding crowded long ({rate_pct:+.4}%/8h avg across {} venues, {:+.1}% APR — long-squeeze risk)",
                    f.venues, f.annualized_pct
                ));
            }
        }
    }

    // 9. Standing Liquidation Map (±5% Magnet Skew) & Cluster Levels
    if let Some(ref lm) = extras.liq_map {
        let min_pool = 5_000_000.0 * coin_scale(coin);
        let near_tot = lm.near_short_5pct_usd + lm.near_long_5pct_usd;
        if near_tot >= min_pool {
            if lm.skew_5pct >= 0.33 && lm.near_short_5pct_usd >= lm.near_long_5pct_usd * 2.0 {
                let top_note = lm
                    .top_short_clusters
                    .first()
                    .map(|c| format!(" (top @ {}, {:+.1}%)", format_brief_price(c.price), c.distance_pct))
                    .unwrap_or_default();
                bull_pts += 1;
                bull_factors.push(format!(
                    "Standing Liq Magnet above: ${} short liqs within +5%{top_note} vs ${} long liqs within -5%",
                    format_turnover(lm.near_short_5pct_usd),
                    format_turnover(lm.near_long_5pct_usd),
                ));
            } else if lm.skew_5pct <= -0.33 && lm.near_long_5pct_usd >= lm.near_short_5pct_usd * 2.0 {
                let top_note = lm
                    .top_long_clusters
                    .first()
                    .map(|c| format!(" (top @ {}, {:+.1}%)", format_brief_price(c.price), c.distance_pct))
                    .unwrap_or_default();
                bear_pts += 1;
                bear_factors.push(format!(
                    "Standing Liq Magnet below: ${} long liqs within -5%{top_note} vs ${} short liqs within +5%",
                    format_turnover(lm.near_long_5pct_usd),
                    format_turnover(lm.near_short_5pct_usd),
                ));
            }
        }
        for c in lm.top_short_clusters.iter().take(2) {
            let hl_tag = if c.hl_tracked_usd > 0.0 {
                format!(", HL ${}", format_turnover(c.hl_tracked_usd))
            } else {
                String::new()
            };
            levels.push(KeyLevel {
                price: c.price,
                side: "buy",
                kind: "liq_cluster_short",
                usd: c.usd,
                distance_pct: Some(c.distance_pct),
                label: format!("Short Liq Magnet (${}{hl_tag})", format_turnover(c.usd)),
            });
        }
        for c in lm.top_long_clusters.iter().take(2) {
            let hl_tag = if c.hl_tracked_usd > 0.0 {
                format!(", HL ${}", format_turnover(c.hl_tracked_usd))
            } else {
                String::new()
            };
            levels.push(KeyLevel {
                price: c.price,
                side: "sell",
                kind: "liq_cluster_long",
                usd: c.usd,
                distance_pct: Some(c.distance_pct),
                label: format!("Long Liq Magnet (${}{hl_tag})", format_turnover(c.usd)),
            });
        }
    }

    // 10. Hyperliquid Smart Money Positioning & Recent Flips (score >= 55 wallets, HLP excluded)
    // Score structural skew and fresh flips independently so opposing flows properly surface conflict.
    if let Some(ref sm) = extras.smart_money {
        let scale = coin_scale(coin);
        let min_ntl = 2_000_000.0 * scale;
        let min_delta = 500_000.0 * scale;
        let total = sm.smart_long_usd + sm.smart_short_usd;
        let bull_skew = total >= min_ntl && sm.skew >= 0.45 && sm.long_wallets >= 2;
        let bull_flip = sm.recent_flips_long >= 1 && sm.recent_buy_changes_usd >= min_delta;
        let bear_skew = total >= min_ntl && sm.skew <= -0.45 && sm.short_wallets >= 2;
        let bear_flip = sm.recent_flips_short >= 1 && sm.recent_sell_changes_usd >= min_delta;
        let signed_net = |net: f64| -> String {
            if net >= 0.0 {
                format!("+${}", format_turnover(net))
            } else {
                format!("-${}", format_turnover(net.abs()))
            }
        };
        if bull_skew {
            bull_pts += 1;
            bull_factors.push(format!(
                "Smart Money Long skew ({:+.0}%, {}L vs {}S, {} net, avg score {:.0})",
                sm.skew * 100.0,
                sm.long_wallets,
                sm.short_wallets,
                signed_net(sm.net_usd),
                sm.avg_smart_score,
            ));
        }
        if bull_flip {
            bull_pts += 1;
            bull_factors.push(format!(
                "Smart Money fresh Long flip ({} wallet{}, +${} buy delta)",
                sm.recent_flips_long,
                if sm.recent_flips_long == 1 { "" } else { "s" },
                format_turnover(sm.recent_buy_changes_usd),
            ));
        }
        if bear_skew {
            bear_pts += 1;
            bear_factors.push(format!(
                "Smart Money Short skew ({:+.0}%, {}S vs {}L, {} net, avg score {:.0})",
                sm.skew * 100.0,
                sm.short_wallets,
                sm.long_wallets,
                signed_net(sm.net_usd),
                sm.avg_smart_score,
            ));
        }
        if bear_flip {
            bear_pts += 1;
            bear_factors.push(format!(
                "Smart Money fresh Short flip ({} wallet{}, -${} sell delta)",
                sm.recent_flips_short,
                if sm.recent_flips_short == 1 { "" } else { "s" },
                format_turnover(sm.recent_sell_changes_usd),
            ));
        }
    }

    // Add top 24h OI-by-Price buildup zones into structural key_levels.
    if let Some(ref op) = extras.oi_profile {
        for z in op.top_buildup_zones.iter().take(2) {
            if z.price > 0.0 && z.net_usd > 0.0 && z.distance_pct.is_none_or(|d| d.abs() <= 15.0) {
                levels.push(KeyLevel {
                    price: z.price,
                    side: "neutral",
                    kind: "oi_buildup_zone",
                    usd: z.net_usd,
                    distance_pct: z.distance_pct,
                    label: format!(
                        "24h OI Buildup zone (+${} net, ${} opened)",
                        format_turnover(z.net_usd),
                        format_turnover(z.opened_usd)
                    ),
                });
            }
        }
    }

    // Sort key levels closest to mark first (or highest USD if mark unavailable), capped to top 16.
    levels.sort_by(|a, b| match (a.distance_pct, b.distance_pct) {
        (Some(da), Some(db)) => da.abs().total_cmp(&db.abs()),
        _ => b.usd.total_cmp(&a.usd),
    });
    levels.truncate(16);

    // Realized liquidations note (adds factor only on significant 1h cascades >= $2M)
    if liqs.short_liq_usd >= 2_000_000.0 && liqs.short_liq_usd > liqs.long_liq_usd * 2.0 {
        bull_factors.push(format!("1h Short Liquidations ${} (vs ${} long)", format_turnover(liqs.short_liq_usd), format_turnover(liqs.long_liq_usd)));
    } else if liqs.long_liq_usd >= 2_000_000.0 && liqs.long_liq_usd > liqs.short_liq_usd * 2.0 {
        bear_factors.push(format!("1h Long Liquidations ${} (vs ${} short)", format_turnover(liqs.long_liq_usd), format_turnover(liqs.short_liq_usd)));
    }

    let score = (bull_pts - bear_pts).clamp(-10, 10);
    let anomaly_count = bull_factors.len() + bear_factors.len();
    let bias = if bull_pts >= 2 && bear_pts >= 2 && score.abs() <= 1 {
        "conflicted"
    } else if score >= 2 {
        "bullish"
    } else if score <= -2 {
        "bearish"
    } else {
        "neutral"
    };

    ConfluenceSummary {
        bias,
        score,
        anomaly_count,
        llm_recommended: anomaly_count >= 2,
        bullish_factors: bull_factors,
        bearish_factors: bear_factors,
        key_levels: levels,
    }
}

fn format_brief_price(p: f64) -> String {
    let a = p.abs();
    let d = if a >= 100.0 {
        2
    } else if a >= 1.0 {
        4
    } else if a >= 0.01 {
        5
    } else {
        6
    };
    format_price(p, Some(d))
}

/// Format a compact, low-token Markdown briefing suitable for pasting directly into any LLM
/// (or returned by `format=markdown` / MCP `get_market_brief`).
pub fn render_brief_markdown(brief: &Value) -> String {
    let coin = brief["coin"].as_str().unwrap_or("COIN");
    let w_min = brief["windowMin"].as_i64().unwrap_or(15);
    let px = brief["price"].as_f64();
    let px_str = px.map_or_else(|| "n/a".to_string(), format_brief_price);
    let conf = &brief["confluence"];
    let bias = conf["bias"].as_str().unwrap_or("neutral").to_uppercase();
    let score = conf["score"].as_i64().unwrap_or(0);
    let anomalies = conf["anomalyCount"].as_u64().unwrap_or(0);

    let mut md = format!(
        "# Tradoor Market Microstructure Brief — {coin} ({w_min}m)\n\
         - **Mark:** `{px_str}` | **Confluence:** `{bias}` (score `{score:+}`, `{anomalies}` active signals)\n"
    );

    if let Some(bf) = conf["bullishFactors"].as_array().filter(|a| !a.is_empty()) {
        md.push_str("\n## Bullish Signals\n");
        for f in bf {
            if let Some(s) = f.as_str() {
                md.push_str(&format!("- {s}\n"));
            }
        }
    }
    if let Some(sf) = conf["bearishFactors"].as_array().filter(|a| !a.is_empty()) {
        md.push_str("\n## Bearish Signals\n");
        for f in sf {
            if let Some(s) = f.as_str() {
                md.push_str(&format!("- {s}\n"));
            }
        }
    }

    let flow = &brief["flow"];
    if flow.is_object() {
        let sess = &flow["whaleVwapSession"];
        md.push_str("\n## Flow & Whale VWAP\n");
        if let Some(bv) = sess["buyVwap"].as_f64() {
            let d = sess["buyDistPct"].as_f64().map(|v| format!(" ({v:+.2}%)")).unwrap_or_default();
            md.push_str(&format!("- **Session Whale Buy VWAP:** `{}`{d} (${} bought)\n", format_brief_price(bv), format_turnover(sess["buyUsd"].as_f64().unwrap_or(0.0))));
        }
        if let Some(sv) = sess["sellVwap"].as_f64() {
            let d = sess["sellDistPct"].as_f64().map(|v| format!(" ({v:+.2}%)")).unwrap_or_default();
            md.push_str(&format!("- **Session Whale Sell VWAP:** `{}`{d} (${} sold)\n", format_brief_price(sv), format_turnover(sess["sellUsd"].as_f64().unwrap_or(0.0))));
        }
        let tiers = &flow["tiers"];
        let fmt_tier = |label: &str, t: &Value| {
            let net = t["netUsd"].as_f64().unwrap_or(0.0);
            let z = t["nonZeroZ"].as_f64().map(|v| format!(" ({v:+.1}σ)")).unwrap_or_default();
            format!("{label}: {}${}{z}", if net >= 0.0 { "+" } else { "-" }, format_turnover(net.abs()))
        };
        md.push_str(&format!(
            "- **Tiered Net Flow ({w_min}m):** {} | {} | {} | {}\n",
            fmt_tier("Whale Spot", &tiers["whaleSpot"]),
            fmt_tier("Whale Perp", &tiers["whalePerp"]),
            fmt_tier("Retail Spot", &tiers["retailSpot"]),
            fmt_tier("Retail Perp", &tiers["retailPerp"]),
        ));
        if let Some(skew) = flow["sizeSkewLog2"].as_f64() {
            md.push_str(&format!(
                "- **Order Size Skew:** `log2(avgBuy/avgSell) = {skew:+.2}` (avg buy `${}`, avg sell `${}`, whale share `{:.1}%`)\n",
                format_turnover(flow["avgBuyUsd"].as_f64().unwrap_or(0.0)),
                format_turnover(flow["avgSellUsd"].as_f64().unwrap_or(0.0)),
                flow["whaleSharePct"].as_f64().unwrap_or(0.0),
            ));
        }
    }

    let nlns = &brief["nlns"];
    if nlns["venuesCovered"].as_u64().unwrap_or(0) > 0 {
        let net_oi = nlns["netOiChangeUsd"].as_f64().unwrap_or(0.0);
        let net_oi_sign = if net_oi >= 0.0 { "+" } else { "-" };
        md.push_str(&format!(
            "\n## Open Interest Attribution ({w_min}m · {} venues, {:.0}% taker-backed)\n\
             - **Regime:** `{}` | **Net ΔOI:** `{net_oi_sign}${}` ({:+.2}%)\n\
             - New Longs `+${}` | New Shorts `+${}` | Shorts Closed `-${}` | Longs Closed `-${}`\n",
            nlns["venuesCovered"].as_u64().unwrap_or(0),
            nlns["takerAttributedPct"].as_f64().unwrap_or(0.0),
            nlns["regime"].as_str().unwrap_or("mixed"),
            format_turnover(net_oi.abs()),
            nlns["netOiChangePct"].as_f64().unwrap_or(0.0),
            format_turnover(nlns["newLongsUsd"].as_f64().unwrap_or(0.0)),
            format_turnover(nlns["newShortsUsd"].as_f64().unwrap_or(0.0)),
            format_turnover(nlns["shortsClosedUsd"].as_f64().unwrap_or(0.0)),
            format_turnover(nlns["longsClosedUsd"].as_f64().unwrap_or(0.0)),
        ));
    }

    let depth = &brief["depth"];
    if depth.is_object() {
        md.push_str(&format!(
            "\n## Orderbook Depth & LT (Spread `{:.2}bp` · {} snaps / {:.0}h)\n",
            depth["spreadBps"].as_f64().unwrap_or(0.0),
            depth["historySamples"].as_u64().unwrap_or(0),
            depth["historySpanHours"].as_f64().unwrap_or(0.0),
        ));
        if let Some(bands) = depth["bands"].as_array() {
            for b in bands {
                let pct_bp = b["bandBp"].as_f64().unwrap_or(0.0) / 100.0;
                let imb = b["imbalance"].as_f64().unwrap_or(0.0) * 100.0;
                let rank = b["imbalancePctRank"].as_f64().map(|p| format!(" (P{p:.0})")).unwrap_or_default();
                let cov = if b["coverage"].as_str() == Some("falls_short") { " [COVERAGE SHORT]" } else { "" };
                md.push_str(&format!(
                    "- **±{pct_bp:.1}%:** Bid `${}` / Ask `${}` → `{imb:+.1}%`{rank}{cov}\n",
                    format_turnover(b["bidUsd"].as_f64().unwrap_or(0.0)),
                    format_turnover(b["askUsd"].as_f64().unwrap_or(0.0)),
                ));
            }
        }
    }

    if let Some(f) = brief["funding"].as_object() {
        if let Some(rate8h) = f.get("rate8h").and_then(Value::as_f64) {
            let ann = f.get("annualizedPct").and_then(Value::as_f64).unwrap_or(0.0);
            let venues = f.get("venues").and_then(Value::as_u64).unwrap_or(0);
            let regime = f.get("regime").and_then(Value::as_str).unwrap_or("neutral");
            md.push_str(&format!(
                "\n## Cross-Exchange Funding (8h-Normalized · {venues} venues)\n\
                 - **Composite:** `{:+.4}% / 8h` (`{ann:+.1}%` APR) | **Regime:** `{regime}`\n",
                rate8h * 100.0
            ));
            if let Some(pv) = f.get("perVenue").and_then(Value::as_array).filter(|a| !a.is_empty()) {
                let parts: Vec<String> = pv
                    .iter()
                    .filter_map(|v| {
                        let id = v["id"].as_str()?;
                        let r = v["rate8h"].as_f64()?;
                        Some(format!("{id} `{:+.4}%`", r * 100.0))
                    })
                    .collect();
                if !parts.is_empty() {
                    md.push_str(&format!("- **By Venue:** {}\n", parts.join(" · ")));
                }
            }
        }
    }

    let lm = &brief["liqMap"];
    let op = &brief["oiProfile"];
    if lm.is_object() || op.is_object() {
        md.push_str("\n## Standing Liquidation Map (±25%) & OI-by-Price Zones\n");
        if lm.is_object() {
            let ns = lm["nearShort5pctUsd"].as_f64().unwrap_or(0.0);
            let nl = lm["nearLong5pctUsd"].as_f64().unwrap_or(0.0);
            let ts = lm["shortTotalUsd"].as_f64().unwrap_or(0.0);
            let tl = lm["longTotalUsd"].as_f64().unwrap_or(0.0);
            let skew = lm["skew5pct"].as_f64().unwrap_or(0.0) * 100.0;
            md.push_str(&format!(
                "- **±5% Immediate Liq Fuel:** Short `${}` above vs Long `${}` below (skew `{skew:+.0}%`) | **±25% Total:** Short `${}` / Long `${}`\n",
                format_turnover(ns),
                format_turnover(nl),
                format_turnover(ts),
                format_turnover(tl),
            ));
            if let Some(arr) = lm["topShortClusters"].as_array().filter(|a| !a.is_empty()) {
                let parts: Vec<String> = arr
                    .iter()
                    .take(3)
                    .filter_map(|c| {
                        let p = c["price"].as_f64()?;
                        let u = c["usd"].as_f64()?;
                        let d = c["distancePct"].as_f64()?;
                        Some(format!("`{}` ({d:+.1}%, ${})", format_brief_price(p), format_turnover(u)))
                    })
                    .collect();
                if !parts.is_empty() {
                    md.push_str(&format!("- **Top Short Liq Magnets (above):** {}\n", parts.join(" · ")));
                }
            }
            if let Some(arr) = lm["topLongClusters"].as_array().filter(|a| !a.is_empty()) {
                let parts: Vec<String> = arr
                    .iter()
                    .take(3)
                    .filter_map(|c| {
                        let p = c["price"].as_f64()?;
                        let u = c["usd"].as_f64()?;
                        let d = c["distancePct"].as_f64()?;
                        Some(format!("`{}` ({d:+.1}%, ${})", format_brief_price(p), format_turnover(u)))
                    })
                    .collect();
                if !parts.is_empty() {
                    md.push_str(&format!("- **Top Long Liq Magnets (below):** {}\n", parts.join(" · ")));
                }
            }
        }
        if op.is_object() {
            let tot_op = op["totalOpened24hUsd"].as_f64().unwrap_or(0.0);
            let tot_cl = op["totalClosed24hUsd"].as_f64().unwrap_or(0.0);
            let poc = op["pocPrice"].as_f64().map(|p| format!(" | **OI POC:** `{}`", format_brief_price(p))).unwrap_or_default();
            md.push_str(&format!(
                "- **24h OI-by-Price:** Opened `${}` / Closed `${}`{poc}\n",
                format_turnover(tot_op),
                format_turnover(tot_cl),
            ));
            if let Some(arr) = op["topBuildupZones"].as_array().filter(|a| !a.is_empty()) {
                let parts: Vec<String> = arr
                    .iter()
                    .take(3)
                    .filter_map(|z| {
                        let p = z["price"].as_f64()?;
                        let net = z["netUsd"].as_f64()?;
                        let d = z["distancePct"].as_f64().map(|v| format!(" ({v:+.1}%)")).unwrap_or_default();
                        Some(format!("`{}`{d} +${}", format_brief_price(p), format_turnover(net)))
                    })
                    .collect();
                if !parts.is_empty() {
                    md.push_str(&format!("- **Top OI Buildup Zones:** {}\n", parts.join(" · ")));
                }
            }
        }
    }

    if let Some(sm) = brief["smartMoney"].as_object() {
        let lw = sm.get("longWallets").and_then(Value::as_u64).unwrap_or(0);
        let sw = sm.get("shortWallets").and_then(Value::as_u64).unwrap_or(0);
        let lu = sm.get("smartLongUsd").and_then(Value::as_f64).unwrap_or(0.0);
        let su = sm.get("smartShortUsd").and_then(Value::as_f64).unwrap_or(0.0);
        let skew = sm.get("skew").and_then(Value::as_f64).unwrap_or(0.0) * 100.0;
        let avg_sc = sm.get("avgSmartScore").and_then(Value::as_f64).unwrap_or(0.0);
        let fl = sm.get("recentFlipsLong").and_then(Value::as_u64).unwrap_or(0);
        let fs = sm.get("recentFlipsShort").and_then(Value::as_u64).unwrap_or(0);
        let buy_d = sm.get("recentBuyChangesUsd").and_then(Value::as_f64).unwrap_or(0.0);
        let sell_d = sm.get("recentSellChangesUsd").and_then(Value::as_f64).unwrap_or(0.0);
        if lu > 0.0 || su > 0.0 || fl > 0 || fs > 0 || buy_d > 0.0 || sell_d > 0.0 {
            md.push_str("\n## Smart Money Positioning (Hyperliquid Score ≥55)\n");
            if lu > 0.0 || su > 0.0 {
                md.push_str(&format!(
                    "- **Exposure:** Long `${}` ({lw} wallets) vs Short `${}` ({sw} wallets) · Skew `{skew:+.0}%` · Avg Score `{avg_sc:.0}`\n",
                    format_turnover(lu),
                    format_turnover(su),
                ));
            }
            if fl > 0 || fs > 0 || buy_d > 0.0 || sell_d > 0.0 {
                md.push_str(&format!(
                    "- **Recent Activity:** Buy delta `+${}` · Sell delta `-${}` · Flips `{fl}L / {fs}S`\n",
                    format_turnover(buy_d),
                    format_turnover(sell_d),
                ));
            }
        }
    }

    if let Some(ls) = brief["longShort"].as_object() {
        if let Some(ratio) = ls.get("ratio").and_then(Value::as_f64) {
            md.push_str(&format!(
                "\n## Positioning & 1h Tape Context\n- **Cross-Venue L/S Ratio:** `{ratio:.2}` ({} venues)\n",
                ls.get("venues").and_then(Value::as_u64).unwrap_or(0)
            ));
        }
    }

    if let Some(lvls) = conf["keyLevels"].as_array().filter(|a| !a.is_empty()) {
        md.push_str("\n## Nearby Structural Levels\n");
        for l in lvls.iter().take(10) {
            let p = l["price"].as_f64().unwrap_or(0.0);
            let d = l["distancePct"].as_f64().map(|v| format!(" ({v:+.2}%)")).unwrap_or_default();
            md.push_str(&format!("- `{}`{d} — {}\n", format_brief_price(p), l["label"].as_str().unwrap_or("")));
        }
    }

    md.push_str("\n---\n*Analyze the current orderflow regime, spot-vs-perp/OI alignment, squeeze or trap risks, and concrete bullish/bearish invalidation levels based only on the data above.*\n");
    md
}

// ---------------------------------------------------------------- Brief & Scanner Builders

async fn query_1h_onchain_and_liqs(pool: &deadpool_postgres::Pool, coin: &str, now: i64) -> (OnchainSummary1h, LiquidationsSummary1h) {
    let since = now - HOUR_MS;
    let Ok(client) = pool.get().await else {
        return (OnchainSummary1h::default(), LiquidationsSummary1h::default());
    };
    let onchain = match client
        .query_one(
            "SELECT
                 COALESCE(SUM(usd) FILTER (WHERE coin = $1 AND side = 'sell'), 0.0),
                 COALESCE(SUM(usd) FILTER (WHERE coin = $1 AND side = 'buy'), 0.0),
                 COALESCE(SUM(usd) FILTER (WHERE coin IN ('USDT', 'USDC') AND side = 'buy'), 0.0),
                 COALESCE(SUM(usd) FILTER (WHERE coin IN ('USDT', 'USDC') AND side = 'sell'), 0.0),
                 COUNT(*)::bigint
             FROM whale_event
             WHERE at >= $2
               AND kind = 'onchain_flow'
               AND (coin = $1 OR ($1 IN ('BTC', 'ETH') AND coin IN ('USDT', 'USDC')))",
            &[&coin, &since],
        )
        .await
    {
        Ok(r) => {
            let coin_in: f64 = r.get(0);
            let coin_out: f64 = r.get(1);
            let st_in: f64 = r.get(2);
            let st_out: f64 = r.get(3);
            OnchainSummary1h {
                coin_cex_inflow_usd: coin_in,
                coin_cex_outflow_usd: coin_out,
                stablecoin_cex_inflow_usd: st_in,
                stablecoin_cex_outflow_usd: st_out,
                net_bullish_usd: (coin_out - coin_in) + (st_in - st_out),
                events: r.get(4),
            }
        }
        Err(_) => OnchainSummary1h::default(),
    };

    let liqs = match client
        .query_one(
            "SELECT
                 COALESCE(SUM(usd) FILTER (WHERE side = 'sell'), 0.0),
                 COALESCE(SUM(usd) FILTER (WHERE side = 'buy'), 0.0),
                 COUNT(*)::bigint
             FROM whale_event
             WHERE at >= $2 AND coin = $1 AND kind = 'liquidation'",
            &[&coin, &since],
        )
        .await
    {
        Ok(r) => LiquidationsSummary1h {
            long_liq_usd: r.get(0),
            short_liq_usd: r.get(1),
            events: r.get(2),
        },
        Err(_) => LiquidationsSummary1h::default(),
    };

    (onchain, liqs)
}

pub(crate) async fn build_coin_brief(state: &AppState, coin: &str, window_min: i64, include_long_short: bool) -> Value {
    let now = now_ms();
    let w_min = window_min.clamp(1, 1_440);
    let signals = state
        .whales
        .as_ref()
        .map(|w| w.signals_snapshot(Some(coin)))
        .unwrap_or_else(|| json!({ "slicers": [], "coincidences": [], "icebergs": [], "walls": [] }));
    let context = match state.whales.as_ref() {
        Some(w) => w.build_context(&state.pool, coin, w_min).await,
        None => json!({ "flow": null, "nlns": null, "depth": null }),
    };
    let hl = state
        .hl_whales
        .as_ref()
        .map(|h| h.snapshot(Some(coin)))
        .unwrap_or_else(|| json!({ "trackedWallets": 0, "positions": [], "orders": [] }));
    let price_hint = context["flow"]["price"]
        .as_f64()
        .or_else(|| context["depth"]["mid"].as_f64())
        .filter(|p| p.is_finite() && *p > 0.0);
    let hl_liq_inputs: Vec<StandingLiqInput> = hl["positions"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|p| {
                    let liq_px = p["liquidationPx"].as_f64()?;
                    let notional_usd = p["notionalUsd"].as_f64()?;
                    let is_long = p["side"].as_str()? == "long";
                    (liq_px.is_finite() && liq_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0).then_some(StandingLiqInput {
                        is_long,
                        liq_px,
                        notional_usd,
                        from_hl: true,
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let ((onchain, liqs), ls, funding, (oi_profile, liq_map)) = tokio::join!(
        query_1h_onchain_and_liqs(&state.pool, coin, now),
        async {
            if include_long_short {
                let ls_period = if w_min >= 240 { "4h" } else if w_min >= 60 { "1h" } else { "15m" };
                state.long_short.latest_composite(coin, ls_period, &state.catalog).await
            } else {
                None
            }
        },
        async {
            if include_long_short {
                state.funding.latest_summary(coin, &state.catalog).await
            } else {
                state.funding.cached_summary(coin).await
            }
        },
        query_oi_and_liq_summary(&state.pool, coin, price_hint, 25.0, &hl_liq_inputs, now),
    );

    let smart_money = state
        .hl_whales
        .as_ref()
        .and_then(|h| h.smart_money_summary(coin, w_min));
    let price = price_hint.or_else(|| liq_map.as_ref().map(|m| m.mark).filter(|p| p.is_finite() && *p > 0.0));
    let extras = MicrostructureExtras { funding, oi_profile, liq_map, smart_money: smart_money.clone() };

    let confluence = score_confluence(coin, price, &signals, &context, &hl, &onchain, &liqs, &extras);
    // Keep HL section compact (top 5 positions & top 5 orders) so total JSON stays compact.
    let top_hl_positions: Vec<Value> = hl["positions"].as_array().map(|a| a.iter().take(5).cloned().collect()).unwrap_or_default();
    let top_hl_orders: Vec<Value> = hl["orders"].as_array().map(|a| a.iter().take(5).cloned().collect()).unwrap_or_default();

    json!({
        "now": now,
        "coin": coin,
        "windowMin": w_min,
        "price": price,
        "confluence": confluence,
        "smartMoney": smart_money,
        "slicers": signals["slicers"],
        "flow": context["flow"],
        "nlns": context["nlns"],
        "depth": context["depth"],
        "funding": extras.funding,
        "oiProfile": extras.oi_profile,
        "liqMap": extras.liq_map,
        "microstructure": {
            "walls": signals["walls"],
            "coincidences": signals["coincidences"],
            "icebergs": signals["icebergs"],
        },
        "hyperliquid": {
            "trackedWallets": hl["trackedWallets"],
            "positions": top_hl_positions,
            "orders": top_hl_orders,
        },
        "onchain1h": onchain,
        "liquidations1h": liqs,
        "longShort": ls,
    })
}

pub(crate) async fn build_confluence_scan(state: &AppState, window_min: i64) -> Value {
    let now = now_ms();
    let w_min = window_min.clamp(1, 1_440);
    let coins: Vec<String> = state
        .whales
        .as_ref()
        .map(|w| w.tracked_coins())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| vec!["BTC".into(), "ETH".into(), "SOL".into()]);

    let mut rows = Vec::with_capacity(coins.len());
    for coin in &coins {
        // Skip external L/S fetches during multi-coin scan so the scan returns in <50ms.
        let brief = build_coin_brief(state, coin, w_min, false).await;
        rows.push(json!({
            "coin": coin,
            "price": brief["price"],
            "bias": brief["confluence"]["bias"],
            "score": brief["confluence"]["score"],
            "anomalyCount": brief["confluence"]["anomalyCount"],
            "llmRecommended": brief["confluence"]["llmRecommended"],
            "regime": brief["nlns"]["regime"],
            "activeSlicers": brief["slicers"].as_array().map_or(0, Vec::len),
            "bullishFactors": brief["confluence"]["bullishFactors"],
            "bearishFactors": brief["confluence"]["bearishFactors"],
            "decision": state.decisions.latest_for(coin),
        }));
    }
    rows.sort_by(|a, b| {
        let aa = a["anomalyCount"].as_u64().unwrap_or(0);
        let ab = b["anomalyCount"].as_u64().unwrap_or(0);
        let sa = a["score"].as_i64().unwrap_or(0).abs();
        let sb = b["score"].as_i64().unwrap_or(0).abs();
        ab.cmp(&aa).then_with(|| sb.cmp(&sa))
    });
    json!({
        "now": now,
        "windowMin": w_min,
        "coins": rows,
    })
}

// ---------------------------------------------------------------- REST Endpoints

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BriefQuery {
    pub coin: Option<String>,
    pub window_min: Option<i64>,
    pub format: Option<String>,
}

/// `GET /api/whales/brief?coin=BTC&windowMin=15&format=json|markdown`
pub async fn brief(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<BriefQuery>) -> ApiResult<Response> {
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
    let as_markdown = q.format.as_deref().is_some_and(|f| f.eq_ignore_ascii_case("markdown") || f.eq_ignore_ascii_case("md"));

    if !as_markdown {
        if let Some(whales) = state.whales.as_ref() {
            let cache_key = format!("brief|{coin}|{window_min}");
            if let Some(hit) = whales.cached_answer_ttl(&cache_key, BRIEF_CACHE_TTL) {
                return Ok(hit.send(&headers));
            }
            let gate = whales.key_lock(&cache_key);
            let _guard = gate.lock().await;
            if let Some(hit) = whales.cached_answer_ttl(&cache_key, BRIEF_CACHE_TTL) {
                return Ok(hit.send(&headers));
            }
            let payload = build_coin_brief(&state, &coin, window_min, true).await;
            let ans = Answer::new(payload.to_string().into_bytes());
            whales.store_answer(cache_key, ans.clone());
            return Ok(ans.send(&headers));
        }
    }

    let payload = build_coin_brief(&state, &coin, window_min, true).await;
    if as_markdown {
        let md = render_brief_markdown(&payload);
        return Ok(([(header::CONTENT_TYPE, "text/markdown; charset=utf-8")], md).into_response());
    }
    Ok(Json(payload).into_response())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScanQuery {
    pub window_min: Option<i64>,
}

/// `GET /api/whales/scan?windowMin=15`: multi-coin deterministic confluence scan.
pub async fn scan(State(state): State<AppState>, Query(q): Query<ScanQuery>) -> ApiResult<Json<Value>> {
    let window_min = q.window_min.unwrap_or(15).clamp(1, 1_440);
    Ok(Json(build_confluence_scan(&state, window_min).await))
}

// ---------------------------------------------------------------- Read-Only MCP JSON-RPC 2.0 Server (`/api/mcp`)

#[derive(Deserialize)]
pub struct RpcRequest {
    #[allow(dead_code)]
    jsonrpc: Option<String>,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

fn rpc_ok(id: Value, result: Value) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        Json(json!({ "jsonrpc": "2.0", "id": id, "result": result })),
    )
        .into_response()
}

fn rpc_err(id: Value, code: i64, message: impl Into<String>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message.into() }
        })),
    )
        .into_response()
}

pub fn mcp_tools_schema() -> Value {
    json!([
        {
            "name": "get_market_brief",
            "description": "Get a compact, LLM-ready crypto market microstructure brief for one coin: deterministic confluence score, active TWAP slicers, Session Whale Buy/Sell VWAP, Retail/Mid/Whale Spot-vs-Perp CVD with non-zero z-scores, minute-by-minute NL/NS OI attribution, ±X% orderbook depth percentiles, cross-exchange 8h funding rates, 24h OI-by-Price buildup zones, ±25% Standing Liquidation Map magnets, Hyperliquid whale positions/orders, 1h on-chain CEX flows, liquidations, and cross-venue L/S ratio.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Base asset ticker such as BTC, ETH, SOL (default BTC)." },
                    "windowMin": { "type": "integer", "minimum": 1, "maximum": 1440, "description": "Lookback window in minutes (default 15)." },
                    "format": { "type": "string", "enum": ["json", "markdown"], "description": "Output format (default json)." }
                }
            }
        },
        {
            "name": "scan_confluence",
            "description": "Scan all actively watched coins and rank them by deterministic whale/orderflow anomaly count and directional confluence score so you can immediately identify which coin has the strongest active setup.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "windowMin": { "type": "integer", "minimum": 1, "maximum": 1440, "description": "Lookback window in minutes (default 15)." }
                }
            }
        },
        {
            "name": "list_active_slicers",
            "description": "List currently active TWAP / algo slicers, recent 15m 5ms cross-venue SOR coincidences, 10ms hidden passive iceberg absorptions, and live L2 walls with move/dwell state.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Optional base coin filter (omit for all watched coins)." }
                }
            }
        },
        {
            "name": "get_whale_levels",
            "description": "Get exact nearby structural price levels for trade/invalidation framing: Session Whale Buy/Sell VWAP, standing/moved L2 walls, recent iceberg prices, 24h OI-by-Price buildup zones, ±25% Standing Liquidation Map magnets, and Hyperliquid whale entries, liquidation clusters, and resting TP/SL/limit open orders.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Base asset ticker such as BTC, ETH, SOL (default BTC)." }
                }
            }
        },
        {
            "name": "get_oi_nlns",
            "description": "Get minute-by-minute per-venue Open Interest attribution (New Longs, New Shorts, Shorts Closed, Longs Closed, regime, taker attribution %) and cross-venue Long/Short composite ratio.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Base asset ticker (default BTC)." },
                    "windowMin": { "type": "integer", "minimum": 1, "maximum": 1440, "description": "Lookback window in minutes (default 15)." }
                }
            }
        },
        {
            "name": "get_funding_and_liq_map",
            "description": "Get live cross-exchange 8h-normalized perpetual funding rates (Hyperliquid, Binance, Bybit, OKX, Bitget, Deribit), 24h OI-by-Price buildup & unwind zones, and the Standing Liquidation Map (±reachPct%, default ±25%) with ±5% magnet skew and top short/long liquidation clusters.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Base asset ticker such as BTC, ETH, SOL (default BTC)." },
                    "reachPct": { "type": "number", "minimum": 2, "maximum": 35, "description": "Standing liquidation map distance from mark in % (default 25)." }
                }
            }
        },
        {
            "name": "get_recent_whale_events",
            "description": "Query persisted 7-day whale events from Postgres filtered by coin, kind (print, sweep, wall, absorption, spoof, liquidation, onchain_flow, slicer), minimum USD notional, and lookback window.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Base asset ticker (default BTC)." },
                    "kind": { "type": "string", "description": "Optional event kind filter." },
                    "minUsd": { "type": "number", "description": "Minimum USD notional (default 100000)." },
                    "windowMin": { "type": "integer", "minimum": 1, "maximum": 10080, "description": "Lookback window in minutes (default 60)." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "description": "Max events returned (default 25)." }
                }
            }
        },
        {
            "name": "get_news_radar",
            "description": "Get graded breaking crypto/macro/security stories from News Radar, plus optional lane health (RSS, Telegram, Hacker News, Polymarket CLOB shocks, World Monitor) and 7-day hit-rate scorecard.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Optional base asset filter (e.g. BTC, ETH, SOL)." },
                    "minScore": { "type": "integer", "minimum": 0, "maximum": 100, "description": "Minimum story score 0..100 (default 20)." },
                    "hours": { "type": "integer", "minimum": 1, "maximum": 720, "description": "Lookback hours (default 24)." },
                    "includeStatus": { "type": "boolean", "description": "Include live lane health, Polymarket odds/shocks, and LLM budget (default true)." },
                    "includeEval": { "type": "boolean", "description": "Include News Radar graded scorecard (default false)." }
                }
            }
        },
        {
            "name": "get_paper_trades",
            "description": "Get directional shadow paper-trade scorecards (gate_alert, news, news_only, ai) with honest Binance VIP-0 net-of-cost R, win rates, open positions, and cross-track portfolio risk/drawdown state.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hours": { "type": "integer", "minimum": 1, "maximum": 2160, "description": "Lookback window in hours (default 168)." },
                    "coin": { "type": "string", "description": "Optional coin filter." },
                    "source": { "type": "string", "description": "Optional source filter (gate_alert, ai, news, news_only)." }
                }
            }
        },
        {
            "name": "get_ai_trader",
            "description": "Get AI paper trader status (probation vs live budget), recent Jev + OpenAI consensus picks, 7d lean hit-rate calibration, open AI trades, and optional live signal sheet for a coin.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hours": { "type": "integer", "minimum": 1, "maximum": 2160, "description": "Lookback hours (default 168)." },
                    "coin": { "type": "string", "description": "Optional coin filter (also selects coin for includeSheet)." },
                    "includeSheet": { "type": "boolean", "description": "Include the live text signal sheet the AI reads (default false)." }
                }
            }
        },
        {
            "name": "get_market_maker",
            "description": "Get live paper market-making status across fixed, stoikov, and flow strategies on BTC/ETH/SOL: VIP-0 and zero-fee PnL, spread edge, 1s/10s/60s markouts, breakeven fee bps, beta-delta exposure, and risk/unwind state.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hours": { "type": "integer", "minimum": 1, "maximum": 2160, "description": "Markout/fill window in hours (default 24)." }
                }
            }
        },
        {
            "name": "get_daily_report",
            "description": "Get the full daily desk digest covering top graded news, AI trader checks and leans, whale alerts with news alignment, directional paper scorecards, and paper market-making performance.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "get_smart_money_leaderboard",
            "description": "Get the Hyperliquid Smart Money Leaderboard ranked by composite Smart Score, PnL, ROI, volume, or account equity across 24h, 7d, 30d, or allTime windows, enriched with live open positions and exposure.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "window": { "type": "string", "enum": ["day", "week", "month", "allTime"], "description": "Performance window (default month)." },
                    "sort": { "type": "string", "enum": ["score", "pnl", "roi", "volume", "accountValue"], "description": "Ranking metric (default score)." },
                    "minEquity": { "type": "number", "description": "Minimum account equity in USD (default 0)." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "description": "Maximum wallets returned (default 25)." },
                    "q": { "type": "string", "description": "Optional display name or wallet prefix search filter." }
                }
            }
        },
        {
            "name": "get_wallet_profile",
            "description": "Inspect one Hyperliquid 0x whale wallet: 4-window performance (24h/7d/30d/allTime), live open positions, resting open orders, recent whale events, and persisted exposure history.",
            "inputSchema": {
                "type": "object",
                "required": ["address"],
                "properties": {
                    "address": { "type": "string", "description": "42-character 0x EVM wallet address on Hyperliquid." }
                }
            }
        },
        {
            "name": "get_wallet_shadow_strategies",
            "description": "Get live forward shadow paper-trading scorecards for saved wallet-follow strategy baskets (equity, MTM equity, realized/unrealized PnL, win rate, total R, open/closed trade counts).",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "get_smart_money_cohorts",
            "description": "Get the 5 Dynamic Smart Money Cohorts (top_score_5, top_pnl_5, top_roi_5, top_coin_5, inverse_crowded_5) with resolved Hyperliquid wallets and recommended mirror/inverse consensus settings.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Optional base coin for the top_coin_5 cohort (default BTC)." }
                }
            }
        },
        {
            "name": "get_consensus_flips",
            "description": "Query persisted Smart Money Consensus Flips where ≥2 top-ranked Hyperliquid wallets flipped directional exposure on the same coin within 15 minutes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hours": { "type": "integer", "minimum": 1, "maximum": 168, "description": "Lookback hours (default 24)." },
                    "coin": { "type": "string", "description": "Optional base asset filter (e.g. BTC, ETH, SOL)." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50, "description": "Maximum flip events returned (default 20)." }
                }
            }
        },
        {
            "name": "get_dex_wallet_profile",
            "description": "Inspect live cross-DEX perpetual positions, realized/unrealized PnL, win rate, collateral, and recent events for a wallet on GMX v2 (Arbitrum + Avalanche), Lighter, or Drift.",
            "inputSchema": {
                "type": "object",
                "required": ["venue", "address"],
                "properties": {
                    "venue": { "type": "string", "description": "DEX venue: gmx-perp (or gmx), lighter-perp (or lighter), or drift-perp (or drift)." },
                    "address": { "type": "string", "description": "Wallet address (0x... for GMX, lighter#<id> for Lighter, Solana base58 pubkey for Drift)." }
                }
            }
        },
        {
            "name": "get_liquidity_magnet_map",
            "description": "Get the Cross-Exchange Aggregated Liquidity Magnet Ladder for a coin combining Binance L2 walls and Hyperliquid resting whale orders into 15bp clusters with distance % from mid, nearest bid/ask magnets, and resting liquidity imbalance.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Base asset ticker such as BTC, ETH, SOL (default BTC)." }
                }
            }
        },
        {
            "name": "get_market_regime",
            "description": "Get deterministic market regime classification (calm, ranging, nervous, free_fall) and active risk playbook (size multiplier, consensus filter, entry-pause status) for a coin or BTC/ETH/SOL basket. Zero LLM calls.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "coin": { "type": "string", "description": "Optional base coin (e.g. BTC, ETH, SOL). Omit for BTC/ETH/SOL basket summary." }
                }
            }
        },
        {
            "name": "get_nightly_review",
            "description": "Run the strictly read-only Night Shift post-trade diagnostic review over recent closed shadow trades: fee/slippage drag, HFT lag decay, stop-out clusters, worst coin, Shield blocks, and ready-to-review Markdown proposals (autoApplied=false).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hours": { "type": "integer", "minimum": 1, "maximum": 720, "description": "Lookback window in hours (default 168)." }
                }
            }
        },
        {
            "name": "get_shield_status",
            "description": "Inspect Shield deterministic execution guardrails: live/dry-run mode, venue, startup reconciliation status, HWM drawdown vs cap, daily realized PnL, kill-switch status, permission boundary, and recent blocked order attempts (zero secrets).",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "get_trading_policy",
            "description": "Read the active schema-validated deterministic Trading Policy (risk caps, permission boundaries, regime playbooks, walk-forward quant exam gates) plus its plain-English rules summary.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        }
    ])
}

fn parse_coin_arg(args: &Value, default_btc: bool) -> Result<Option<String>, String> {
    match args.get("coin").and_then(Value::as_str).map(|s| s.trim().to_ascii_uppercase()).filter(|s| !s.is_empty()) {
        Some(c) if valid_coin(&c) => Ok(Some(c)),
        Some(_) => Err("coin must be 1 to 20 uppercase letters/digits, like BTC".into()),
        None if default_btc => Ok(Some("BTC".into())),
        None => Ok(None),
    }
}

async fn call_mcp_tool(state: &AppState, headers: &HeaderMap, name: &str, args: &Value) -> Result<(String, Value), String> {
    match name {
        "get_market_brief" => {
            let coin = parse_coin_arg(args, true)?.unwrap();
            let w_min = args.get("windowMin").and_then(Value::as_i64).unwrap_or(15).clamp(1, 1_440);
            let brief = build_coin_brief(state, &coin, w_min, true).await;
            let text = if args.get("format").and_then(Value::as_str).is_some_and(|f| f.eq_ignore_ascii_case("markdown")) {
                render_brief_markdown(&brief)
            } else {
                serde_json::to_string_pretty(&brief).unwrap_or_default()
            };
            Ok((text, brief))
        }
        "scan_confluence" => {
            let w_min = args.get("windowMin").and_then(Value::as_i64).unwrap_or(15).clamp(1, 1_440);
            let res = build_confluence_scan(state, w_min).await;
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "list_active_slicers" => {
            let coin = parse_coin_arg(args, false)?;
            let res = state
                .whales
                .as_ref()
                .map(|w| w.signals_snapshot(coin.as_deref()))
                .unwrap_or_else(|| json!({ "now": now_ms(), "coin": coin, "slicers": [], "coincidences": [], "icebergs": [], "walls": [] }));
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_whale_levels" => {
            let coin = parse_coin_arg(args, true)?.unwrap();
            let brief = build_coin_brief(state, &coin, 15, false).await;
            let res = json!({
                "now": brief["now"],
                "coin": coin,
                "price": brief["price"],
                "whaleVwapSession": brief["flow"]["whaleVwapSession"],
                "keyLevels": brief["confluence"]["keyLevels"],
                "oiProfile": brief["oiProfile"],
                "liqMap": brief["liqMap"],
                "l2Walls": brief["microstructure"]["walls"],
                "hyperliquid": brief["hyperliquid"],
            });
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_funding_and_liq_map" => {
            let coin = parse_coin_arg(args, true)?.unwrap();
            let reach = args.get("reachPct").and_then(Value::as_f64).unwrap_or(25.0).clamp(2.0, 35.0);
            let now = now_ms();
            let hl = state
                .hl_whales
                .as_ref()
                .map(|h| h.snapshot(Some(&coin)))
                .unwrap_or_else(|| json!({ "positions": [] }));
            let hl_liq_inputs: Vec<StandingLiqInput> = hl["positions"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|p| {
                            let liq_px = p["liquidationPx"].as_f64()?;
                            let notional_usd = p["notionalUsd"].as_f64()?;
                            let is_long = p["side"].as_str()? == "long";
                            (liq_px.is_finite() && liq_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0).then_some(StandingLiqInput {
                                is_long,
                                liq_px,
                                notional_usd,
                                from_hl: true,
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            let price_hint = state
                .whales
                .as_ref()
                .and_then(|w| w.latest_price(&coin, now));
            let (funding, (oi_profile, liq_map)) = tokio::join!(
                state.funding.latest_summary(&coin, &state.catalog),
                query_oi_and_liq_summary(&state.pool, &coin, price_hint, reach, &hl_liq_inputs, now),
            );
            let res = json!({
                "now": now,
                "coin": coin,
                "reachPct": reach,
                "funding": funding,
                "oiProfile": oi_profile,
                "liqMap": liq_map,
            });
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_oi_nlns" => {
            let coin = parse_coin_arg(args, true)?.unwrap();
            let w_min = args.get("windowMin").and_then(Value::as_i64).unwrap_or(15).clamp(1, 1_440);
            let ctx = match state.whales.as_ref() {
                Some(w) => w.build_context(&state.pool, &coin, w_min).await,
                None => json!({ "nlns": null }),
            };
            let ls_period = if w_min >= 240 { "4h" } else if w_min >= 60 { "1h" } else { "15m" };
            let ls = state.long_short.latest_composite(&coin, ls_period, &state.catalog).await;
            let res = json!({
                "now": now_ms(),
                "coin": coin,
                "windowMin": w_min,
                "nlns": ctx["nlns"],
                "longShort": ls,
            });
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_recent_whale_events" => {
            let coin = parse_coin_arg(args, true)?.unwrap();
            let kind = args.get("kind").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
            let min_usd = args.get("minUsd").and_then(Value::as_f64).filter(|v| v.is_finite() && *v >= 0.0).unwrap_or(CAPTURE_MIN_USD.max(100_000.0));
            let w_min = args.get("windowMin").and_then(Value::as_i64).unwrap_or(60).clamp(1, 10_080);
            let limit = args.get("limit").and_then(Value::as_i64).unwrap_or(25).clamp(1, 100);
            let now = now_ms();
            let since = now - w_min * 60_000;
            let client = state.pool.get().await.map_err(|e| format!("db unavailable: {e}"))?;
            let rows = client
                .query(
                    "SELECT at, kind, side, venue, market_kind, price, end_price, usd, qty, prints, label, wallet
                     FROM whale_event
                     WHERE at >= $1
                       AND coin = $2
                       AND usd >= $3
                       AND ($4::text IS NULL OR kind = $4)
                     ORDER BY at DESC, id DESC
                     LIMIT $5",
                    &[&since, &coin, &min_usd, &kind, &limit],
                )
                .await
                .map_err(|e| format!("query failed: {e}"))?;
            let events: Vec<Value> = rows
                .iter()
                .map(|r| {
                    json!({
                        "at": r.get::<_, i64>(0),
                        "kind": r.get::<_, String>(1),
                        "side": r.get::<_, String>(2),
                        "venue": r.get::<_, String>(3),
                        "marketKind": r.get::<_, String>(4),
                        "price": r.get::<_, f64>(5),
                        "endPrice": r.get::<_, Option<f64>>(6),
                        "usd": r.get::<_, f64>(7),
                        "qty": r.get::<_, f64>(8),
                        "prints": r.get::<_, i32>(9),
                        "label": r.get::<_, Option<String>>(10),
                        "wallet": r.get::<_, Option<String>>(11),
                    })
                })
                .collect();
            let res = json!({
                "now": now,
                "coin": coin,
                "windowMin": w_min,
                "minUsd": min_usd,
                "count": events.len(),
                "events": events,
            });
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_news_radar" => {
            let coin = parse_coin_arg(args, false)?;
            let min_score = args.get("minScore").and_then(Value::as_i64).unwrap_or(20).clamp(0, 100) as i32;
            let hours = args.get("hours").and_then(Value::as_i64).unwrap_or(24).clamp(1, 24 * 30);
            let include_status = args.get("includeStatus").and_then(Value::as_bool).unwrap_or(true);
            let include_eval = args.get("includeEval").and_then(Value::as_bool).unwrap_or(false);
            let q = crate::news::NewsQuery {
                coin: coin.clone(),
                since: None,
                limit: Some(50),
                hours: Some(hours),
                min_score: Some(min_score),
            };
            let stories = crate::news::get_stories(State(state.clone()), Query(q))
                .await
                .map(|Json(v)| v)
                .map_err(|e| e.1)?;
            let mut out = json!({ "stories": stories["stories"], "now": stories["now"] });
            if include_status {
                if let Ok(Json(st)) = crate::news::get_status(State(state.clone()), axum::http::HeaderMap::new()).await {
                    out["status"] = st;
                }
            }
            if include_eval {
                let eq = crate::news::NewsQuery { coin, since: None, limit: None, hours: Some(hours.max(168)), min_score: None };
                if let Ok(Json(ev)) = crate::news::get_eval(State(state.clone()), Query(eq)).await {
                    out["eval"] = ev;
                }
            }
            Ok((serde_json::to_string_pretty(&out).unwrap_or_default(), out))
        }
        "get_paper_trades" => {
            let hours = args.get("hours").and_then(Value::as_i64).unwrap_or(168).clamp(1, 24 * 90);
            let coin = parse_coin_arg(args, false)?;
            let source = args.get("source").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
            let q = crate::paper_trades::PaperQuery { hours: Some(hours), coin, source };
            let Json(res) = crate::paper_trades::get_paper_trades(State(state.clone()), axum::http::HeaderMap::new(), Query(q))
                .await
                .map_err(|e| e.1)?;
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_ai_trader" => {
            let hours = args.get("hours").and_then(Value::as_i64).unwrap_or(168).clamp(1, 24 * 90);
            let coin = parse_coin_arg(args, false)?;
            let include_sheet = args.get("includeSheet").and_then(Value::as_bool).unwrap_or(false);
            let q = crate::ai_trader::AiQuery { hours: Some(hours), coin: coin.clone(), limit: Some(30) };
            let Json(mut res) = crate::ai_trader::get_ai_trader(State(state.clone()), axum::http::HeaderMap::new(), Query(q))
                .await
                .map_err(|e| e.1)?;
            if include_sheet {
                let sq = crate::ai_trader::AiQuery { hours: None, coin: Some(coin.unwrap_or_else(|| "BTC".into())), limit: None };
                if let Ok(Json(sh)) = crate::ai_trader::get_sheet(State(state.clone()), axum::http::HeaderMap::new(), Query(sq)).await {
                    res["liveSheet"] = sh;
                }
            }
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_market_maker" => {
            let hours = args.get("hours").and_then(Value::as_i64).unwrap_or(24).clamp(1, 24 * 90);
            let q = crate::market_maker::MmQuery { hours: Some(hours) };
            let Json(res) = crate::market_maker::get_market_maker(State(state.clone()), axum::http::HeaderMap::new(), Query(q))
                .await
                .map_err(|e| e.1)?;
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_daily_report" => {
            let is_admin = crate::decisions::require_strict_admin_auth(state, headers, "read global daily report").is_ok();
            let text = if is_admin {
                crate::daily_report::build(state).await
            } else {
                let own = crate::api::owner(headers)
                    .map_err(|_| "strict admin token or x-tradoor-owner header required to read daily report".to_string())?;
                crate::daily_report::build_for_owner(state, Some(&own)).await
            };
            let res = json!({ "text": text, "now": now_ms() });
            Ok((text, res))
        }
        "get_smart_money_leaderboard" => {
            let Some(hl) = state.hl_whales.as_ref() else {
                return Err("Hyperliquid smart money tracking is disabled on this server".into());
            };
            let window = args.get("window").and_then(Value::as_str).unwrap_or("month");
            let sort = args.get("sort").and_then(Value::as_str).unwrap_or("score");
            let min_eq = args
                .get("minEquity")
                .and_then(Value::as_f64)
                .filter(|v| v.is_finite() && *v >= 0.0)
                .unwrap_or(0.0);
            let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(25).clamp(1, 100) as usize;
            let q = args.get("q").and_then(Value::as_str);
            let res = hl.leaderboard_snapshot(window, sort, min_eq, limit, q);
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_wallet_profile" => {
            let Some(hl) = state.hl_whales.as_ref() else {
                return Err("Hyperliquid whale tracking is disabled on this server".into());
            };
            let addr = args
                .get("address")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "address is required (0x... EVM address)".to_string())?;
            let res = hl
                .wallet_profile(&state.pool, addr)
                .await
                .map_err(|(_, msg)| msg)?;
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_wallet_shadow_strategies" => {
            let is_admin = crate::decisions::require_strict_admin_auth(state, headers, "read all wallet shadow strategies").is_ok();
            let owner_filter = if is_admin {
                None
            } else {
                let own = crate::api::owner(headers)
                    .map_err(|_| "strict admin token or x-tradoor-owner header required to read wallet shadow strategies".to_string())?;
                Some(own)
            };
            let res = crate::whale_wallet_shadow::mcp_shadow_summary(state, owner_filter.as_deref()).await;
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_smart_money_cohorts" => {
            let Some(hl) = state.hl_whales.as_ref() else {
                return Err("Hyperliquid whale tracking is disabled on this server".into());
            };
            let coin = parse_coin_arg(args, false)?;
            let res = hl.list_cohorts(coin.as_deref());
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_consensus_flips" => {
            let hours = args.get("hours").and_then(Value::as_i64).unwrap_or(24).clamp(1, 168);
            let limit = args.get("limit").and_then(Value::as_i64).unwrap_or(20).clamp(1, 50);
            let coin = parse_coin_arg(args, false)?;
            let since = now_ms() - hours * 3_600_000;
            let flips = crate::whale_alerts::query_consensus_flips(&state.pool, since, coin.as_deref(), limit)
                .await
                .map_err(|e| format!("db unavailable: {e}"))?;
            let res = json!({ "hours": hours, "coin": coin, "flips": flips });
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_dex_wallet_profile" => {
            let client_key = crate::limits::client(headers).unwrap_or_else(|| "mcp_dex".to_string());
            if !state.limits.take(crate::limits::LONG_SHORT, &client_key) {
                return Err("rate limit exceeded for get_dex_wallet_profile; wait a moment".into());
            }
            let raw_venue = args
                .get("venue")
                .and_then(Value::as_str)
                .ok_or_else(|| "venue is required (gmx-perp, lighter-perp, or drift-perp)".to_string())?;
            let Some(venue) = crate::whale_dex_intel::normalize_dex_venue(raw_venue) else {
                return Err(format!("unsupported venue '{raw_venue}' (expected gmx-perp, lighter-perp, or drift-perp)"));
            };
            let addr = args
                .get("address")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "address is required".to_string())?;
            let res = state
                .dex_intel
                .wallet_profile(&state.pool, venue, addr)
                .await
                .map_err(|ApiError(_, msg)| msg)?;
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_liquidity_magnet_map" => {
            let coin = parse_coin_arg(args, true)?.unwrap();
            let res = crate::whales::build_liquidity_map_for_state(state, &coin);
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_market_regime" => {
            let coin = parse_coin_arg(args, false)?;
            let res = if let Some(c) = coin {
                let a = state.market_regime.assess_coin(state, &c).await;
                serde_json::to_value(a).map_err(|e| format!("serialize regime: {e}"))?
            } else {
                let (dom, coins) = state.market_regime.assess_majors(state).await;
                json!({
                    "dominantRegime": dom,
                    "dominantLabel": dom.label(),
                    "dominantPlaybook": state.trading_policy.policy.playbook_for(dom.as_str()),
                    "coins": coins,
                })
            };
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_nightly_review" => {
            let hours = args.get("hours").and_then(Value::as_i64).unwrap_or(168).clamp(1, 720);
            let is_admin = crate::decisions::require_strict_admin_auth(state, headers, "read global nightly review").is_ok();
            let owner_filter = if is_admin {
                None
            } else {
                Some(
                    crate::api::owner(headers)
                        .map_err(|_| "strict admin token or x-tradoor-owner header required to read nightly review".to_string())?,
                )
            };
            let report = crate::market_regime::build_nightly_review(state, owner_filter.as_deref(), hours).await;
            let res = serde_json::to_value(&report).map_err(|e| format!("serialize nightly review: {e}"))?;
            Ok((report.markdown, res))
        }
        "get_shield_status" => {
            crate::decisions::require_strict_admin_auth(state, headers, "read live execution shield status")
                .map_err(|e| e.1)?;
            let res = state.live_exec.status_json();
            Ok((serde_json::to_string_pretty(&res).unwrap_or_default(), res))
        }
        "get_trading_policy" => {
            crate::decisions::require_strict_admin_auth(state, headers, "read trading policy")
                .map_err(|e| e.1)?;
            let loaded = &state.trading_policy;
            let plain = crate::trading_policy::render_plain_english(&loaded.policy);
            let res = json!({
                "valid": loaded.validation_warnings.is_empty(),
                "explicitPolicyFailed": loaded.explicit_policy_failed,
                "source": loaded.source,
                "warnings": loaded.validation_warnings,
                "policy": loaded.policy,
                "plainEnglish": plain,
            });
            Ok((plain, res))
        }
        other => Err(format!("unknown MCP tool: {other}")),
    }
}

/// `GET /api/mcp`: discovery metadata so humans or clients browsing the URL see available tools.
pub async fn mcp_info(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> ApiResult<Json<Value>> {
    crate::decisions::require_operator_auth(&state, &headers, "inspect the MCP endpoint").await?;
    Ok(Json(json!({
        "name": SERVER_NAME,
        "version": env!("CARGO_PKG_VERSION"),
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "transport": "streamable-http",
        "readOnly": true,
        "endpoint": "/api/mcp",
        "tools": mcp_tools_schema(),
    })))
}

/// `POST /api/mcp`: stateless Streamable HTTP MCP JSON-RPC 2.0 handler.
pub async fn mcp_rpc(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(req): Json<RpcRequest>,
) -> Response {
    if let Err(err) = crate::decisions::require_operator_auth(&state, &headers, "call MCP tools").await {
        return err.into_response();
    }
    // Notifications have no `id` and expect 202 Accepted with empty body per MCP spec.
    if req.id.is_none() || req.method.starts_with("notifications/") {
        return StatusCode::ACCEPTED.into_response();
    }
    let id = req.id.unwrap_or(Value::Null);
    match req.method.as_str() {
        "initialize" => rpc_ok(
            id,
            json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {
                    "tools": { "listChanged": false }
                },
                "serverInfo": {
                    "name": SERVER_NAME,
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "instructions": "Read-only crypto orderflow, smart money, news, and quant desk intelligence from WhaleTape: Whale Watcher microstructure (get_market_brief, scan_confluence, list_active_slicers, get_whale_levels, get_oi_nlns, get_funding_and_liq_map, get_recent_whale_events), Hyperliquid & Cross-DEX Smart Money (get_smart_money_leaderboard, get_smart_money_cohorts, get_consensus_flips, get_wallet_profile, get_dex_wallet_profile, get_wallet_shadow_strategies), News Radar & Polymarket shocks (get_news_radar), directional paper trades (get_paper_trades), AI paper trader (get_ai_trader), paper market making (get_market_maker), and the full daily digest (get_daily_report)."
            }),
        ),
        "ping" => rpc_ok(id, json!({})),
        "tools/list" => rpc_ok(id, json!({ "tools": mcp_tools_schema() })),
        "tools/call" => {
            let Some(name) = req.params.get("name").and_then(Value::as_str) else {
                return rpc_err(id, -32602, "missing params.name");
            };
            let args = req.params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            match call_mcp_tool(&state, &headers, name, &args).await {
                Ok((text, structured)) => rpc_ok(
                    id,
                    json!({
                        "content": [{ "type": "text", "text": text }],
                        "structuredContent": structured,
                        "isError": false,
                    }),
                ),
                Err(msg) => rpc_ok(
                    id,
                    json!({
                        "content": [{ "type": "text", "text": msg }],
                        "isError": true,
                    }),
                ),
            }
        }
        other => rpc_err(id, -32601, format!("method not found: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confluence_scorer_identifies_bullish_alignment_and_conflicted_squeeze_setup() {
        let signals = json!({
            "slicers": [{ "side": "buy", "venue": "coinbase-spot", "rateUsdMin": 150000.0, "totalUsd": 3200000.0, "durationMin": 22.0, "everyS": 5 }],
            "coincidences": [{ "side": "buy", "usd": 420000.0 }],
            "icebergs": [{ "side": "buy", "price": 94900.0, "absorbedUsd": 350000.0, "sigma": 10.2, "venue": "okx-perp" }],
            "walls": [{ "side": "buy", "price": 94800.0, "usd": 6500000.0, "status": "moved_up", "dwellS": 180 }],
        });
        let context = json!({
            "flow": {
                "whaleSharePct": 42.0,
                "dominantWhaleShare": true,
                "sizeSkewLog2": 1.1,
                "whaleVwapSession": { "buyVwap": 94700.0, "buyUsd": 25000000.0, "buyDistPct": 0.42, "sellVwap": 95200.0, "sellUsd": 18000000.0, "sellDistPct": 0.1 },
                "tiers": {
                    "whaleSpot": { "netUsd": 3200000.0, "nonZeroZ": 2.9 },
                    "whalePerp": { "netUsd": 400000.0, "nonZeroZ": 0.5 },
                }
            },
            "nlns": { "regime": "long_buildup", "newLongsUsd": 14000000.0, "netOiChangeUsd": 12000000.0, "takerAttributedPct": 95.0 },
            "depth": {
                "historySpanHours": 72.0,
                "bands": [
                    { "bandBp": 50.0, "coverage": "reaches_bounds", "imbalance": 0.12, "imbalancePctRank": 70.0 },
                    { "bandBp": 100.0, "coverage": "reaches_bounds", "imbalance": 0.22, "imbalancePctRank": 92.0 },
                ]
            }
        });
        let hl = json!({
            "positions": [{ "side": "short", "label": "BearWhale", "notionalUsd": 4000000.0, "liquidationPx": 96200.0 }],
            "orders": [{ "side": "sell", "label": "BearWhale", "orderType": "Take Profit Market", "price": 93500.0, "usd": 900000.0 }]
        });
        let onchain = OnchainSummary1h { coin_cex_outflow_usd: 12_000_000.0, net_bullish_usd: 12_000_000.0, events: 2, ..Default::default() };
        let liqs = LiquidationsSummary1h::default();

        let bull = score_confluence("BTC", Some(95_100.0), &signals, &context, &hl, &onchain, &liqs, &MicrostructureExtras::default());
        assert_eq!(bull.bias, "bullish");
        assert!(bull.score >= 7, "score was {}", bull.score);
        assert!(bull.llm_recommended);
        assert!(bull.key_levels.iter().any(|l| l.kind == "whale_buy_vwap"));
        assert!(bull.key_levels.iter().any(|l| l.kind == "hl_liquidation"));
        assert!(bull.key_levels.iter().any(|l| l.kind == "hl_open_order"));

        // Verify Pillar 8 (Funding extremes) + Pillar 9 (Standing Liq Map ±5% magnet) + OI buildup zones
        let extras = MicrostructureExtras {
            funding: Some(FundingSummary {
                rate8h: -0.00038,
                annualized_pct: -41.61,
                premium8h: Some(-0.0004),
                venues: 6,
                regime: "crowded_short",
                per_venue: vec![],
            }),
            oi_profile: Some(OiProfileSummary {
                total_opened_24h_usd: 150_000_000.0,
                total_closed_24h_usd: 80_000_000.0,
                poc_price: Some(94_500.0),
                top_buildup_zones: vec![crate::whale_context::OiZone {
                    price: 94_500.0,
                    opened_usd: 45_000_000.0,
                    closed_usd: 10_000_000.0,
                    net_usd: 35_000_000.0,
                    distance_pct: Some(-0.63),
                }],
                top_unwind_zones: vec![],
            }),
            liq_map: Some(LiqMapSummary {
                mark: 95_100.0,
                reach_pct: 25.0,
                hl_positions_count: 3,
                long_total_usd: 90_000_000.0,
                short_total_usd: 260_000_000.0,
                near_long_5pct_usd: 18_000_000.0,
                near_short_5pct_usd: 72_000_000.0,
                skew_5pct: 0.60,
                top_short_clusters: vec![crate::whale_context::LiqCluster {
                    price: 97_200.0,
                    usd: 42_000_000.0,
                    hl_tracked_usd: 4_000_000.0,
                    distance_pct: 2.21,
                }],
                top_long_clusters: vec![crate::whale_context::LiqCluster {
                    price: 92_400.0,
                    usd: 12_000_000.0,
                    hl_tracked_usd: 0.0,
                    distance_pct: -2.84,
                }],
            }),
            smart_money: Some(SmartMoneyCoinSummary {
                coin: "BTC".into(),
                smart_long_usd: 12_000_000.0,
                smart_short_usd: 2_000_000.0,
                net_usd: 10_000_000.0,
                long_wallets: 3,
                short_wallets: 1,
                avg_smart_score: 79.0,
                skew: 10.0 / 14.0,
                recent_buy_changes_usd: 2_000_000.0,
                recent_sell_changes_usd: 0.0,
                recent_flips_long: 1,
                recent_flips_short: 0,
            }),
        };
        let squeeze = score_confluence("BTC", Some(95_100.0), &json!({}), &json!({}), &json!({}), &OnchainSummary1h::default(), &liqs, &extras);
        assert_eq!(squeeze.bias, "bullish");
        assert_eq!(squeeze.score, 4);
        assert!(squeeze.bullish_factors.iter().any(|f| f.contains("Funding crowded short")));
        assert!(squeeze.bullish_factors.iter().any(|f| f.contains("Standing Liq Magnet above")));
        assert!(squeeze.bullish_factors.iter().any(|f| f.contains("Smart Money Long skew")));
        assert!(squeeze.bullish_factors.iter().any(|f| f.contains("Smart Money fresh Long flip")));
        assert!(squeeze.key_levels.iter().any(|l| l.kind == "liq_cluster_short"));
        assert!(squeeze.key_levels.iter().any(|l| l.kind == "oi_buildup_zone"));

        // Verify opposing Smart Money Short skew + fresh Long flip records BOTH sides without dropping skew.
        let opposed = MicrostructureExtras {
            smart_money: Some(crate::whale_hyperliquid::SmartMoneyCoinSummary {
                coin: "BTC".into(),
                smart_long_usd: 500_000.0,
                smart_short_usd: 10_000_000.0,
                net_usd: -9_500_000.0,
                long_wallets: 1,
                short_wallets: 3,
                avg_smart_score: 76.0,
                skew: -0.90,
                recent_buy_changes_usd: 800_000.0,
                recent_sell_changes_usd: 0.0,
                recent_flips_long: 1,
                recent_flips_short: 0,
            }),
            ..Default::default()
        };
        let split = score_confluence("BTC", Some(95_100.0), &json!({}), &json!({}), &json!({}), &OnchainSummary1h::default(), &liqs, &opposed);
        assert!(split.bullish_factors.iter().any(|f| f.contains("fresh Long flip")));
        assert!(split.bearish_factors.iter().any(|f| f.contains("Short skew") && f.contains("-$9.5M net")));

        // Conflicted regime: bullish TWAP (+2) vs bearish perp whale anomaly (-2) + short buildup (-1) -> score -1, both sides >= 2 -> conflicted!
        let conflict_sig = json!({ "slicers": signals["slicers"], "coincidences": [], "icebergs": [], "walls": [] });
        let conflict_ctx = json!({
            "flow": {
                "whaleVwapSession": {},
                "tiers": {
                    "whaleSpot": { "netUsd": 0.0 },
                    "whalePerp": { "netUsd": -4000000.0, "nonZeroZ": -2.7 },
                }
            },
            "nlns": { "regime": "short_buildup", "newShortsUsd": 22000000.0, "netOiChangeUsd": 18000000.0, "takerAttributedPct": 90.0 },
            "depth": null,
        });
        let conf = score_confluence("BTC", Some(95_100.0), &conflict_sig, &conflict_ctx, &json!({}), &OnchainSummary1h::default(), &liqs, &MicrostructureExtras::default());
        assert_eq!(conf.bias, "conflicted");
        assert!(conf.llm_recommended);
    }

    #[test]
    fn brief_markdown_and_mcp_tool_schema_are_well_formed() {
        let tools = mcp_tools_schema();
        let arr = tools.as_array().expect("tools schema array");
        assert_eq!(arr.len(), 23);
        for name in [
            "get_market_brief",
            "scan_confluence",
            "get_funding_and_liq_map",
            "get_liquidity_magnet_map",
            "get_market_regime",
            "get_nightly_review",
            "get_shield_status",
            "get_trading_policy",
            "get_smart_money_leaderboard",
            "get_smart_money_cohorts",
            "get_consensus_flips",
            "get_wallet_profile",
            "get_dex_wallet_profile",
            "get_wallet_shadow_strategies",
            "get_news_radar",
            "get_paper_trades",
            "get_ai_trader",
            "get_market_maker",
            "get_daily_report",
        ] {
            assert!(arr.iter().any(|t| t["name"] == name), "missing MCP tool {name}");
        }

        let sample = json!({
            "coin": "BTC",
            "windowMin": 15,
            "price": 95120.0,
            "confluence": {
                "bias": "bullish",
                "score": 5,
                "anomalyCount": 3,
                "bullishFactors": ["Active TWAP buy on coinbase-spot"],
                "bearishFactors": [],
                "keyLevels": [{ "price": 94800.0, "distancePct": -0.34, "label": "L2 bid wall ($6.5M)" }]
            },
            "flow": {
                "whaleSharePct": 41.0,
                "avgBuyUsd": 35000.0,
                "avgSellUsd": 14000.0,
                "sizeSkewLog2": 1.32,
                "whaleVwapSession": { "buyVwap": 94680.12345678, "buyUsd": 22000000.0, "buyDistPct": 0.46 },
                "tiers": {
                    "whaleSpot": { "netUsd": 2100000.0, "nonZeroZ": 2.4 },
                    "whalePerp": { "netUsd": 500000.0 },
                    "retailSpot": { "netUsd": 100000.0 },
                    "retailPerp": { "netUsd": -400000.0 }
                }
            },
            "nlns": { "venuesCovered": 9, "takerAttributedPct": 100.0, "regime": "long_buildup", "netOiChangeUsd": -9000000.0, "netOiChangePct": -0.08, "newLongsUsd": 15000000.0, "newShortsUsd": 5000000.0, "shortsClosedUsd": 6000000.0, "longsClosedUsd": 5000000.0 },
            "depth": { "spreadBps": 0.02, "historySamples": 120, "historySpanHours": 88.0, "bands": [{ "bandBp": 100.0, "bidUsd": 80000000.0, "askUsd": 55000000.0, "imbalance": 0.185, "imbalancePctRank": 89.0, "coverage": "reaches_bounds" }] },
            "funding": {
                "rate8h": -0.00035,
                "annualizedPct": -38.325,
                "venues": 6,
                "regime": "crowded_short",
                "perVenue": [{ "id": "binance", "rate8h": -0.0003 }, { "id": "bybit", "rate8h": -0.0004 }]
            },
            "oiProfile": {
                "totalOpened24hUsd": 180000000.0,
                "totalClosed24hUsd": 110000000.0,
                "pocPrice": 94500.0,
                "topBuildupZones": [{ "price": 94500.0, "netUsd": 35000000.0, "distancePct": -0.65 }]
            },
            "liqMap": {
                "mark": 95120.0,
                "reachPct": 25.0,
                "longTotalUsd": 120000000.0,
                "shortTotalUsd": 290000000.0,
                "nearLong5pctUsd": 25000000.0,
                "nearShort5pctUsd": 85000000.0,
                "skew5pct": 0.545,
                "topShortClusters": [{ "price": 97400.0, "usd": 48000000.0, "distancePct": 2.4 }],
                "topLongClusters": [{ "price": 92500.0, "usd": 14000000.0, "distancePct": -2.75 }]
            },
            "longShort": { "ratio": 0.84, "venues": 4 }
        });
        let md = render_brief_markdown(&sample);
        assert!(md.contains("Tradoor Market Microstructure Brief — BTC (15m)"));
        assert!(md.contains("BULLISH"));
        assert!(md.contains("`94,680.12`"));
        assert!(md.contains("`-$9.0M`"));
        assert!(md.contains("New Longs `+$15.0M`"));
        assert!(md.contains("Cross-Exchange Funding (8h-Normalized · 6 venues)"));
        assert!(md.contains("Standing Liquidation Map (±25%) & OI-by-Price Zones"));
        assert!(md.contains("Top Short Liq Magnets (above)"));
        assert!(md.contains("Top OI Buildup Zones"));
        assert!(md.contains("Cross-Venue L/S Ratio"));
    }
}
