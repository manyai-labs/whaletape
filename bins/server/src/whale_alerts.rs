//! Event-driven Confluence Alert Engine + In-App AI Microstructure Assistant API.
//!
//! 1. Background Confluence Scanner (`ConfluenceAlerts`):
//!    - Evaluates tracked coins every 60s via `whale_brief::build_coin_brief`.
//!    - Fires whenever `confluence.llmRecommended == true` (`anomalyCount >= 2` and
//!      `|score| >= 2` or `bias == "conflicted"`), gated by a per-coin cooldown
//!      (default 15m, bypassed immediately on directional bias flip or score jump >= 3).
//!    - Optionally enriches each alert with a crisp 3-line LLM read when `LlmClient`
//!      is configured; degrades cleanly to the deterministic confluence brief otherwise.
//!    - Dispatches via Tradoor's unified `Notifier` (Telegram + Discord + Web Push)
//!      to every owner watching that coin (`whale_watch.notify = TRUE`) and keeps the
//!      last 50 fired alerts in memory for `GET /api/whales/confluence-alerts`.
//! 2. In-App AI Microstructure Endpoints:
//!    - `GET  /api/whales/ai/status`
//!    - `POST /api/whales/ai/ask`
//!    - `GET  /api/whales/confluence-alerts`
//!    - `POST /api/whales/confluence-alerts/test`

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_core::format::{format_price, format_turnover};
use tradoor_store::now_ms;

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::decisions::{self, ChatRoute, DecisionMode, VisualVerdict};
use crate::heatmap_vision;
use crate::limits::{self, AI_ASK, AI_GLOBAL};
use crate::llm::{ChatTurn, LlmProvider};
use crate::telegram;
use crate::whale_brief::{build_coin_brief, build_confluence_scan, render_brief_markdown};
use crate::whale_hyperliquid::{short_wallet, SmartMoneyConsensusFlip};
use crate::whales::{valid_coin, MAX_WATCHES_PER_OWNER, TELEGRAM_MAX_THRESHOLD, TELEGRAM_MIN_THRESHOLD};

const SCAN_INTERVAL: Duration = Duration::from_secs(60);
const INITIAL_WARMUP: Duration = Duration::from_secs(20);
const DEFAULT_COOLDOWN_MIN: u64 = 15;
const MAX_RECENT_ALERTS: usize = 50;
const MAX_HISTORY_TURNS: usize = 8;
const MAX_TG_HISTORY_TURNS: usize = 6;
const MAX_TG_CHATS: usize = 500;
const MAX_TURN_CHARS: usize = 1200;
const MAX_QUESTION_CHARS: usize = 1000;

const ALERT_LLM_SYSTEM: &str = "\
You are a concise quantitative crypto orderflow analyst inside WhaleTape. \
Write a tight 3-bullet trader note (max 90 words total) based ONLY on the provided live microstructure brief. \
Bullet 1: dominant flow & OI regime. \
Bullet 2: primary squeeze, absorption, or trap risk. \
Bullet 3: concrete bullish/bearish invalidation price levels from the brief. \
Never invent numbers, news, or prices not present in the data. Plain text bullets starting with '• '.";

const CHAT_LLM_SYSTEM: &str = "\
You are WhaleTape AI, a quantitative crypto microstructure analyst embedded in a live trading terminal. \
You answer using ONLY the live microstructure brief (and optional multi-coin scan) provided with the user's question: \
TWAP slicers, Spot-vs-Perp whale/retail CVD + z-scores, Session Whale Buy/Sell VWAP, 9-venue OI NL/NS attribution, \
+/-0.5/1.0/2.5% orderbook depth imbalance percentiles, 10ms icebergs, 5ms cross-venue sweeps, Hyperliquid whale entries/liqs/orders, \
1h on-chain flows, 1h liquidations, and Cross-Venue L/S ratio. \
Rules:\n\
1. Be direct, crisp, and actionable. Use short markdown headings or bullets.\n\
2. Cite exact figures and price levels from the live data; never fabricate numbers or macro news.\n\
3. Explicitly call out conflicting signals (e.g., spot buying vs perp shorting, or [COVERAGE SHORT] depth warnings).\n\
4. Frame trade ideas as conditional scenarios with concrete invalidation levels — never give financial advice.";

const TELEGRAM_LLM_SYSTEM: &str = "\
You are WhaleTape AI replying inside Telegram to a trader with live crypto orderflow telemetry attached. \
Use ONLY the live WhaleTape brief (and optional multi-coin scan) provided with the message. \
Rules:\n\
1. Write clean, mobile-friendly PLAIN TEXT (no markdown syntax like **bold**, `code`, or ### headings). Use short lines and '• ' bullets.\n\
2. Keep replies punchy (~100-180 words unless the trader asks for deep detail).\n\
3. Cite exact live numbers and concrete bullish/bearish invalidation price levels from the data; never invent figures or macro news.\n\
4. Explicitly flag signal conflicts (e.g. spot buying vs perp shorting, or [COVERAGE SHORT] book depth).\n\
5. Frame setups as conditional scenarios with invalidations — never give financial advice.";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfluenceAlertRecord {
    pub id: String,
    pub at: i64,
    pub coin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<f64>,
    pub bias: String,
    /// Score shown to the user: the tape score, moved one step by big news when there is any.
    pub score: i32,
    /// The tape score before news, when news changed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_score: Option<i32>,
    /// News Radar check: top story on this coin and whether it agrees with the alert.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub news: Option<crate::news::AlertNews>,
    pub anomaly_count: usize,
    pub bullish_factors: Vec<String>,
    pub bearish_factors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ai_summary: Option<String>,
    /// The decision bundle as JSON (stored, so it is kept as JSON).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visual: Option<Value>,
    pub delivered_owners: usize,
}

#[derive(Clone, Debug)]
pub struct CooldownEntry {
    pub at: i64,
    pub bias: String,
    pub score: i32,
}

#[derive(Clone, Debug)]
struct TelegramChatState {
    last_coin: String,
    provider: Option<LlmProvider>,
    history: Vec<ChatTurn>,
    updated_at: i64,
}

impl Default for TelegramChatState {
    fn default() -> Self {
        Self {
            last_coin: "BTC".to_string(),
            provider: None,
            history: Vec::new(),
            updated_at: 0,
        }
    }
}

const SUPPRESSED_DEBOUNCE_MS: i64 = 3 * 60_000;

pub struct ConfluenceAlerts {
    cooldown_ms: i64,
    recent: Mutex<VecDeque<ConfluenceAlertRecord>>,
    last_fired: Mutex<HashMap<String, CooldownEntry>>,
    last_suppressed: Mutex<HashMap<String, i64>>,
    tg_chats: Mutex<HashMap<i64, TelegramChatState>>,
}

impl ConfluenceAlerts {
    pub fn new(cooldown_min: u64) -> Arc<Self> {
        let mins = cooldown_min.clamp(1, 240);
        Arc::new(Self {
            cooldown_ms: (mins as i64) * 60_000,
            recent: Mutex::new(VecDeque::with_capacity(MAX_RECENT_ALERTS)),
            last_fired: Mutex::new(HashMap::new()),
            last_suppressed: Mutex::new(HashMap::new()),
            tg_chats: Mutex::new(HashMap::new()),
        })
    }

    pub fn clear_telegram_chat(&self, chat_id: i64) {
        if let Ok(mut map) = self.tg_chats.lock() {
            if let Some(entry) = map.get_mut(&chat_id) {
                entry.history.clear();
                entry.updated_at = now_ms();
            }
        }
    }

    pub fn forget_telegram_chat(&self, chat_id: i64) {
        if let Ok(mut map) = self.tg_chats.lock() {
            map.remove(&chat_id);
        }
    }

    fn tg_chat_snapshot(&self, chat_id: i64) -> TelegramChatState {
        self.tg_chats
            .lock()
            .ok()
            .and_then(|m| m.get(&chat_id).cloned())
            .unwrap_or_default()
    }

    fn tg_chat_update(&self, chat_id: i64, f: impl FnOnce(&mut TelegramChatState)) {
        if let Ok(mut map) = self.tg_chats.lock() {
            if !map.contains_key(&chat_id) && map.len() >= MAX_TG_CHATS {
                if let Some(oldest) = map.iter().min_by_key(|(_, v)| v.updated_at).map(|(k, _)| *k) {
                    map.remove(&oldest);
                }
            }
            let entry = map.entry(chat_id).or_default();
            f(entry);
            entry.updated_at = now_ms();
        }
    }

    pub fn cooldown_min(&self) -> u64 {
        (self.cooldown_ms / 60_000).max(1) as u64
    }

    pub fn recent(&self, coin: Option<&str>, limit: usize) -> Vec<ConfluenceAlertRecord> {
        let cap = limit.clamp(1, MAX_RECENT_ALERTS);
        let Ok(guard) = self.recent.lock() else { return Vec::new() };
        guard
            .iter()
            .filter(|r| coin.is_none_or(|c| r.coin.eq_ignore_ascii_case(c)))
            .take(cap)
            .cloned()
            .collect()
    }

    pub fn recent_count(&self) -> usize {
        self.recent.lock().map(|g| g.len()).unwrap_or(0)
    }

    /// Loads the newest saved alerts into memory at start, so a restart keeps them.
    pub async fn load(&self, pool: &deadpool_postgres::Pool) {
        let rows = match pool.get().await {
            Ok(c) => c
                .query("SELECT record FROM whale_alert ORDER BY at DESC LIMIT $1", &[&(MAX_RECENT_ALERTS as i64)])
                .await
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        };
        let recs: Vec<ConfluenceAlertRecord> =
            rows.iter().filter_map(|r| serde_json::from_value(r.get::<_, Value>(0)).ok()).collect();
        tracing::info!(alerts = recs.len(), "loaded saved whale alerts");
        if let Ok(mut guard) = self.recent.lock() {
            guard.clear();
            guard.extend(recs);
        }
    }

    fn record(&self, rec: ConfluenceAlertRecord) {
        if let Ok(mut guard) = self.recent.lock() {
            if guard.len() >= MAX_RECENT_ALERTS {
                guard.pop_back();
            }
            guard.push_front(rec);
        }
    }

    fn should_evaluate(&self, coin: &str, bias: &str, score: i32, anomaly_count: usize, now: i64) -> bool {
        if let Ok(sup) = self.last_suppressed.lock() {
            if let Some(&t) = sup.get(coin) {
                if now - t < SUPPRESSED_DEBOUNCE_MS {
                    return false;
                }
            }
        }
        let Ok(map) = self.last_fired.lock() else { return false };
        let prev = map.get(coin);
        should_fire_confluence(bias, score, anomaly_count, prev, now, self.cooldown_ms)
    }

    fn mark_fired(&self, coin: &str, bias: &str, score: i32, now: i64) {
        if let Ok(mut map) = self.last_fired.lock() {
            map.insert(coin.to_string(), CooldownEntry { at: now, bias: bias.to_string(), score });
        }
        if let Ok(mut sup) = self.last_suppressed.lock() {
            sup.remove(coin);
        }
    }

    fn mark_suppressed(&self, coin: &str, now: i64) {
        if let Ok(mut sup) = self.last_suppressed.lock() {
            sup.insert(coin.to_string(), now);
        }
    }
}

/// Pure trigger & cooldown gate for event-driven confluence alerts.
pub fn should_fire_confluence(
    bias: &str,
    score: i32,
    anomaly_count: usize,
    prev: Option<&CooldownEntry>,
    now: i64,
    cooldown_ms: i64,
) -> bool {
    if anomaly_count < 2 {
        return false;
    }
    let actionable = score.abs() >= 2 || bias == "conflicted";
    if !actionable {
        return false;
    }
    let Some(last) = prev else {
        return true;
    };
    if now - last.at >= cooldown_ms {
        return true;
    }
    // Bypass cooldown immediately on directional flip or sharp conviction jump.
    let flipped = (last.bias == "bullish" && bias == "bearish")
        || (last.bias == "bearish" && bias == "bullish")
        || (last.bias != "conflicted" && bias == "conflicted");
    let strengthened = (score.abs() - last.score.abs()) >= 3 && bias == last.bias;
    flipped || strengthened
}

fn fmt_alert_price(p: f64) -> String {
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

/// Format a crisp Telegram / Discord / Web Push confluence alert message.
#[allow(clippy::too_many_arguments)]
pub fn format_confluence_alert_text(
    coin: &str,
    price: Option<f64>,
    bias: &str,
    score: i32,
    anomaly_count: usize,
    bull_factors: &[String],
    bear_factors: &[String],
    decision_note: Option<&str>,
    ai_summary: Option<&str>,
    at: i64,
    utc_offset: i32,
    is_test: bool,
) -> String {
    let icon = match bias {
        "bullish" => "🟢",
        "bearish" => "🔴",
        "conflicted" => "⚡",
        _ => "⚪",
    };
    let prefix = if is_test { "[TEST] " } else { "" };
    let px = price.map_or_else(|| "n/a".to_string(), fmt_alert_price);
    let mut lines = vec![format!(
        "{prefix}{icon} WhaleTape Confluence — {coin} · {} ({score:+}, {anomaly_count} signals)",
        bias.to_uppercase()
    )];
    lines.push(format!("Mark: {px} · {}", telegram::stamp(at, utc_offset)));
    if let Some(d_note) = decision_note.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(d_note.to_string());
    }
    if !bull_factors.is_empty() {
        lines.push(String::new());
        lines.push("Bullish:".into());
        for f in bull_factors.iter().take(4) {
            lines.push(format!("+ {f}"));
        }
    }
    if !bear_factors.is_empty() {
        lines.push(String::new());
        lines.push("Bearish:".into());
        for f in bear_factors.iter().take(4) {
            lines.push(format!("- {f}"));
        }
    }
    if let Some(ai) = ai_summary.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(String::new());
        lines.push("AI Read:".into());
        lines.push(ai.to_string());
    }
    lines.join("\n")
}

/// Spawn the background event-driven confluence scanner, System-1 shadow sampler, and outcome grader.
pub fn start(state: AppState) {
    tokio::spawn(async move {
        let mut shutdown = state.shutdown.clone();
        // Let live trade/book streams warm up before scanning.
        tokio::select! {
            () = tokio::time::sleep(INITIAL_WARMUP) => {}
            _ = shutdown.changed() => return,
        }
        let mut ticker = tokio::time::interval(SCAN_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tick_count: u64 = 0;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(e) = scan_once(&state).await {
                        tracing::debug!(error = %e, "confluence alert scan tick");
                    }
                    // Mark-to-market open shadow paper trades every minute for tight stop/2R/3R tracking.
                    let closed_paper = crate::paper_trades::update_open_paper_trades(&state).await;
                    if closed_paper > 0 {
                        tracing::debug!(closed = closed_paper, "closed shadow paper trades on exit/expiry");
                    }
                    // Grade realized +15m/+1h/+4h outcomes every 5 minutes.
                    if tick_count % 5 == 0 {
                        let n = decisions::grade_pending_outcomes(&state).await;
                        if n > 0 {
                            tracing::debug!(graded = n, "graded System-1 shadow decision outcomes");
                        }
                    }
                    // Sample BTC/ETH/SOL baseline regimes every 10 minutes (including startup tick 0)
                    // so calibration builds evenly across calm & volatile markets and `/scan` stays warm.
                    if tick_count % 10 == 0 {
                        decisions::sample_baseline_coins(&state).await;
                    }
                    tick_count = tick_count.wrapping_add(1);
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    });
}

pub(crate) async fn watched_owners_by_coin(pool: &deadpool_postgres::Pool) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    let Ok(client) = pool.get().await else { return out };
    let Ok(rows) = client
        .query("SELECT owner, coin FROM whale_watch WHERE notify = TRUE", &[])
        .await
    else {
        return out;
    };
    for r in rows {
        let owner: String = r.get(0);
        let coin: String = r.get(1);
        out.entry(coin).or_default().push(owner);
    }
    out
}

pub fn format_consensus_flip_alert(flip: &SmartMoneyConsensusFlip, utc_offset: i32) -> String {
    let icon = if flip.direction == "long" { "🟢" } else { "🔴" };
    let dir_txt = if flip.direction == "long" { "LONG" } else { "SHORT" };
    let sample_wallets: Vec<String> = flip.wallets.iter().take(4).map(|w| short_wallet(w)).collect();
    let more = flip.wallets.len().saturating_sub(sample_wallets.len());
    let wallet_line = if more > 0 {
        format!("{} +{more} more", sample_wallets.join(", "))
    } else {
        sample_wallets.join(", ")
    };
    format!(
        "{icon} Smart Money Consensus Flip · {} {dir_txt}\n\
         {} ranked HL wallets (avg score {:.0}) flipped {dir_txt} within 15m\n\
         Combined delta: ${} · {}\n\
         Wallets: {wallet_line}",
        flip.coin,
        flip.wallet_count,
        flip.avg_smart_score,
        format_turnover(flip.total_usd),
        telegram::stamp(flip.at, utc_offset),
    )
}

async fn process_consensus_flips(state: &AppState, watchers: &HashMap<String, Vec<String>>) {
    let Some(hl) = state.hl_whales.as_ref() else { return };
    let flips = hl.drain_consensus_flips();
    if flips.is_empty() {
        return;
    }
    // Persist flips and collect recipients first, then release the Postgres connection before async sends.
    let mut dispatches: Vec<(crate::whale_hyperliquid::SmartMoneyConsensusFlip, std::collections::HashSet<String>)> =
        Vec::with_capacity(flips.len());
    {
        let client_opt = state.work.get().await.ok();
        for flip in flips {
            if let Some(client) = client_opt.as_ref() {
                let wc = flip.wallet_count as i32;
                if let Err(e) = client
                    .execute(
                        "INSERT INTO whale_consensus_flip (at, coin, direction, wallet_count, total_usd, avg_smart_score, wallets)
                         VALUES ($1, $2, $3, $4, $5, $6, $7)",
                        &[&flip.at, &flip.coin, &flip.direction, &wc, &flip.total_usd, &flip.avg_smart_score, &flip.wallets],
                    )
                    .await
                {
                    tracing::debug!(error = %e, coin = %flip.coin, "could not persist whale_consensus_flip");
                }
            }
            if state.notify.is_none() {
                continue;
            }
            let mut recipients: std::collections::HashSet<String> = watchers
                .get(&flip.coin)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .collect();
            if let Some(client) = client_opt.as_ref()
                && let Ok(rows) = client
                    .query(
                        "SELECT DISTINCT owner FROM whale_wallet_watch WHERE notify = TRUE AND wallet = ANY($1)",
                        &[&flip.wallets],
                    )
                    .await
            {
                for r in rows {
                    recipients.insert(r.get::<_, String>(0));
                }
            }
            dispatches.push((flip, recipients));
        }
    }
    let Some(notify) = &state.notify else { return };
    for (flip, recipients) in dispatches {
        for own in recipients {
            let f_clone = flip.clone();
            notify
                .send_to_owner(&own, move |offset| format_consensus_flip_alert(&f_clone, offset))
                .await;
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsensusFlipsQuery {
    pub hours: Option<i64>,
    pub limit: Option<i64>,
    pub coin: Option<String>,
}

/// `GET /api/whales/consensus-flips?hours=24&limit=20&coin=`
pub async fn get_consensus_flips(
    State(state): State<AppState>,
    Query(q): Query<ConsensusFlipsQuery>,
) -> ApiResult<Json<Value>> {
    let hours = q.hours.unwrap_or(24).clamp(1, 168);
    let limit = q.limit.unwrap_or(20).clamp(1, 100);
    let coin_filter = q
        .coin
        .as_deref()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty());
    if let Some(c) = &coin_filter && !valid_coin(c) {
        return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits"));
    }
    let since = now_ms() - hours * 3_600_000;
    let flips = query_consensus_flips(&state.pool, since, coin_filter.as_deref(), limit).await?;
    Ok(Json(json!({ "hours": hours, "flips": flips })))
}

/// Shared Postgres query for `whale_consensus_flip` (used by REST, MCP, Daily Digest, and Telegram `/flips`).
pub async fn query_consensus_flips(
    pool: &deadpool_postgres::Pool,
    since: i64,
    coin_filter: Option<&str>,
    limit: i64,
) -> Result<Vec<Value>, deadpool_postgres::PoolError> {
    let client = pool.get().await?;
    let coin_opt = coin_filter.map(str::to_string);
    let rows = match client
        .query(
            "SELECT id, at, coin, direction, wallet_count, total_usd, avg_smart_score, wallets
             FROM whale_consensus_flip
             WHERE at >= $1 AND ($2::text IS NULL OR coin = $2)
             ORDER BY at DESC, id DESC
             LIMIT $3",
            &[&since, &coin_opt, &limit],
        )
        .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(error = %e, "querying whale_consensus_flip failed");
            return Ok(Vec::new());
        }
    };
    Ok(rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<_, i64>(0),
                "at": r.get::<_, i64>(1),
                "coin": r.get::<_, String>(2),
                "direction": r.get::<_, String>(3),
                "walletCount": r.get::<_, i32>(4),
                "totalUsd": r.get::<_, f64>(5),
                "avgSmartScore": r.get::<_, f64>(6),
                "wallets": r.get::<_, Vec<String>>(7),
            })
        })
        .collect())
}

/// Telegram `/flips [hours] [COIN]` — show recent Smart Money Consensus Flips.
pub async fn handle_telegram_flips(state: &AppState, args: &str) -> String {
    let mut hours: i64 = 24;
    let mut coin_filter: Option<String> = None;
    for tok in args.split_whitespace() {
        let low = tok.trim().to_ascii_lowercase();
        if let Some(h_str) = low.strip_suffix('h')
            && let Ok(h) = h_str.parse::<i64>()
        {
            hours = h.clamp(1, 168);
            continue;
        }
        if let Some(d_str) = low.strip_suffix('d')
            && let Ok(d) = d_str.parse::<i64>()
        {
            hours = (d * 24).clamp(1, 168);
            continue;
        }
        if let Ok(h) = low.parse::<i64>() {
            hours = h.clamp(1, 168);
            continue;
        }
        let up = tok.trim().trim_start_matches('$').to_ascii_uppercase();
        if valid_coin(&up) && up.chars().any(|c| c.is_ascii_alphabetic()) {
            coin_filter = Some(up);
        }
    }
    let since = now_ms() - hours * 3_600_000;
    let flips = query_consensus_flips(&state.pool, since, coin_filter.as_deref(), 10)
        .await
        .unwrap_or_default();
    if flips.is_empty() {
        return format!(
            "🔄 Smart Money Consensus Flips ({hours}h{}): none fired yet.\nTriggers automatically when ≥2 top Smart Money wallets flip the same coin within 15m.",
            coin_filter.as_deref().map(|c| format!(" · {c}")).unwrap_or_default()
        );
    }
    let now = now_ms();
    let mut lines = vec![format!(
        "🔄 Smart Money Consensus Flips ({hours}h{} · {} events)",
        coin_filter.as_deref().map(|c| format!(" · {c}")).unwrap_or_default(),
        flips.len()
    )];
    for fl in &flips {
        let coin = fl["coin"].as_str().unwrap_or("?");
        let dir = fl["direction"].as_str().unwrap_or("long").to_ascii_uppercase();
        let wc = fl["walletCount"].as_i64().unwrap_or(0);
        let usd = fl["totalUsd"].as_f64().unwrap_or(0.0);
        let score = fl["avgSmartScore"].as_f64().unwrap_or(0.0);
        let at = fl["at"].as_i64().unwrap_or(now);
        let age_min = ((now - at).max(0)) / 60_000;
        let age_str = if age_min < 60 {
            format!("{age_min}m ago")
        } else {
            format!("{}h ago", age_min / 60)
        };
        let icon = if dir == "LONG" { "🟢" } else { "🔴" };
        lines.push(format!(
            "{icon} {coin} {dir} · {wc}w (avg {score:.0}) · ${:.0}K · {age_str}",
            usd / 1_000.0
        ));
    }
    lines.join("\n")
}

async fn handle_telegram_regime(state: &AppState, args: &str) -> String {
    let raw = args.split_whitespace().next().unwrap_or("").trim().trim_start_matches('$');
    if !raw.is_empty() {
        let coin = crate::whale_hyperliquid::canonical_coin(raw);
        if !valid_coin(&coin) {
            return "Invalid coin symbol. Example: /regime BTC".to_string();
        }
        let a = state.market_regime.assess_coin(state, &coin).await;
        let mut lines = vec![format!(
            "🌡️ {} Regime: {} (conf {:.0}%)",
            a.coin,
            a.label,
            a.confidence * 100.0
        )];
        lines.push(format!(
            "Playbook: {:.2}x size · +{} consensus · SL <= {:.1}%{}",
            a.playbook.size_mult,
            a.playbook.extra_consensus,
            a.playbook.max_stop_pct,
            if a.playbook.block_new_entries { " · NEW ENTRIES PAUSED" } else { "" }
        ));
        for r in a.reasons.iter().take(4) {
            lines.push(format!("• {r}"));
        }
        return lines.join("\n");
    }
    let (dom, list) = state.market_regime.assess_majors(state).await;
    let pb = state.trading_policy.policy.playbook_for(dom.as_str());
    let mut lines = vec![format!(
        "🌡️ Market Regime Summary: {} ({:.2}x size{})",
        dom.label(),
        pb.size_mult,
        if pb.block_new_entries { ", entries PAUSED" } else { "" }
    )];
    for a in &list {
        let r1 = a.metrics.ret_1h_pct.map_or_else(|| "–".into(), |v| format!("{v:+.2}%"));
        let atr = a.metrics.atr_15m_pct.map_or_else(|| "–".into(), |v| format!("{v:.2}%"));
        lines.push(format!(
            "• {}: {} · 1h {r1} · 15m ATR {atr} · {:.2}x",
            a.coin, a.label, a.playbook.size_mult
        ));
    }
    lines.push("Tip: /regime SOL for one coin, /policy for full rules.".into());
    lines.join("\n")
}

fn handle_telegram_shield(state: &AppState) -> String {
    let st = state.live_exec.status_json();
    let mode = st["mode"].as_str().unwrap_or("off");
    let venue = st["venue"].as_str().unwrap_or("binance");
    let armed = st["armed"].as_bool().unwrap_or(false);
    let killed = st["killed"].as_bool().unwrap_or(false);
    let recon = st["startupReconciled"].as_bool().unwrap_or(false);
    let day_pnl = st["dailyRealizedPnlUsd"].as_f64().unwrap_or(0.0);
    let day_cap = st["caps"]["maxDailyLossUsd"].as_f64().unwrap_or(50.0);
    let dd = st["drawdown"]["currentDrawdownPct"].as_f64().unwrap_or(0.0);
    let dd_cap = st["drawdown"]["maxDrawdownCapPct"].as_f64().unwrap_or(15.0);
    let blocks_24h = st["shieldBlockCount24h"].as_u64().unwrap_or(0);
    let mut lines = vec![format!(
        "🛡️ Shield Status ({mode} · {venue})",
    )];
    lines.push(format!(
        "State: {} · Startup Reconcile: {}",
        if killed {
            format!("KILLED ({})", st["killReason"].as_str().unwrap_or("engaged"))
        } else if armed {
            "ARMED".into()
        } else {
            format!("BLOCKED ({})", st["armBlockReason"].as_str().unwrap_or("off"))
        },
        if recon { "OK" } else { "PENDING" }
    ));
    lines.push(format!(
        "Risk Caps: max ${:.0}/order · ${:.0} total · Day {:+.2}/-${:.0} · HWM DD -{dd:.1}%/-{dd_cap:.0}%",
        st["caps"]["maxOrderUsd"].as_f64().unwrap_or(100.0),
        st["caps"]["maxTotalUsd"].as_f64().unwrap_or(300.0),
        day_pnl,
        day_cap,
    ));
    lines.push(format!("Blocked in last 24h: {blocks_24h}"));
    if let Some(arr) = st["shieldBlocks"].as_array() {
        for b in arr.iter().take(4) {
            lines.push(format!(
                "• [{}] {} {}: {}",
                b["rule"].as_str().unwrap_or("guard"),
                b["symbol"].as_str().unwrap_or("?"),
                b["side"].as_str().unwrap_or(""),
                b["detail"].as_str().unwrap_or("").chars().take(80).collect::<String>()
            ));
        }
    }
    lines.push("Manual approval: promote/caps/go-live · Auto 24/7: exchange SL + HWM/daily kill.".into());
    lines.join("\n")
}

async fn handle_telegram_review(state: &AppState, owner: &str, args: &str) -> String {
    let hours = args
        .split_whitespace()
        .find_map(|t| {
            let low = t.to_ascii_lowercase();
            if let Some(d) = low.strip_suffix('d').and_then(|s| s.parse::<i64>().ok()) {
                Some((d * 24).clamp(1, 720))
            } else if let Some(h) = low.strip_suffix('h').and_then(|s| s.parse::<i64>().ok()) {
                Some(h.clamp(1, 720))
            } else {
                low.parse::<i64>().ok().map(|h| h.clamp(1, 720))
            }
        })
        .unwrap_or(168);
    let rep = crate::market_regime::build_nightly_review(state, Some(owner), hours).await;
    let mut lines = vec![format!(
        "🌙 Night Shift Review ({hours}h · read-only, auto_apply=false)"
    )];
    lines.push(format!(
        "Trades: {} · Win {:.0}% · Net {:+.2} USD (costs -${:.2}) · Avg Hold {:.1}m · Shield blocks 24h: {}",
        rep.trade_count,
        rep.win_rate * 100.0,
        rep.net_pnl_usd,
        rep.total_fees_usd + rep.total_slippage_usd,
        rep.avg_hold_min,
        rep.shield_blocks_24h
    ));
    for (i, p) in rep.proposals.iter().take(4).enumerate() {
        lines.push(format!(
            "{}. [{}] {}\n   -> {}",
            i + 1,
            p.severity.to_ascii_uppercase(),
            p.finding,
            p.proposal
        ));
    }
    lines.join("\n")
}

async fn scan_once(state: &AppState) -> anyhow::Result<()> {
    let mut coins: Vec<String> = state
        .whales
        .as_ref()
        .map(|w| w.tracked_coins())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| vec!["BTC".into(), "ETH".into(), "SOL".into()]);
    let watchers = watched_owners_by_coin(&state.work).await;
    process_consensus_flips(state, &watchers).await;
    for c in watchers.keys() {
        if !coins.iter().any(|x| x == c) {
            coins.push(c.clone());
        }
    }

    for coin in coins {
        let include_ext = watchers.contains_key(&coin) || matches!(coin.as_str(), "BTC" | "ETH" | "SOL");
        let brief = build_coin_brief(state, &coin, 15, include_ext).await;
        let conf = &brief["confluence"];
        let bias = conf["bias"].as_str().unwrap_or("neutral");
        let score = conf["score"].as_i64().unwrap_or(0) as i32;
        let anomaly_count = conf["anomalyCount"].as_u64().unwrap_or(0) as usize;
        let now = now_ms();

        if !state.confluence_alerts.should_evaluate(&coin, bias, score, anomaly_count, now) {
            continue;
        }

        let bull: Vec<String> = conf["bullishFactors"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).map(String::from).collect())
            .unwrap_or_default();
        let bear: Vec<String> = conf["bearishFactors"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).map(String::from).collect())
            .unwrap_or_default();
        let price = brief["price"].as_f64();
        let mut md = render_brief_markdown(&brief);
        // News Radar block, only when TRADOOR_NEWS_CONTEXT=on; otherwise the prompt is unchanged.
        if let Some(block) = crate::news::decision_context(state, &coin).await {
            md.push_str(&block);
        }

        // Tier-1 System-1 Decision Judge (Jev + OpenAI Decisions API in parallel).
        let decision = state.decisions.evaluate(&coin, &md, None).await;
        if let (Some(b), Some(px)) = (&decision, price) {
            decisions::record_decision_eval(
                &state.work,
                &coin,
                "alert_candidate",
                px,
                bias,
                score,
                anomaly_count,
                b,
            )
            .await;
            if !b.gate_passed {
                state.confluence_alerts.mark_suppressed(&coin, now);
                tracing::info!(
                    coin = %coin,
                    det_bias = bias,
                    det_score = score,
                    mode = b.mode,
                    reason = %b.gate_reason,
                    "confluence alert suppressed by System-1 decision gate"
                );
                continue;
            }
        }
        // Optional hard News Radar risk-filter suppression in `gate` mode (`TRADOOR_NEWS_GATE_SUPPRESS=true`).
        let dec_mode = decision.as_ref().map(|b| b.mode).unwrap_or_else(|| state.decisions.mode().as_str());
        if let Some((story_id, headline)) = crate::news::conflicting_gate_story(state, &coin, bias, dec_mode).await {
            state.confluence_alerts.mark_suppressed(&coin, now);
            tracing::info!(
                coin = %coin,
                bias,
                score,
                story_id,
                headline = %headline.chars().take(90).collect::<String>(),
                "confluence alert suppressed by confirmed conflicting mag>=4 news story"
            );
            continue;
        }
        state.confluence_alerts.mark_fired(&coin, bias, score, now);
        state.ai_trader.nudge(&coin, "whale_alert");
        state.market_maker.on_whale_alert(&coin, bias, score, now);

        // Phase 5.3: Auto-open shadow paper trade on high-conviction consensus directional alerts.
        let opened_paper = if let (Some(b), Some(px)) = (&decision, price) {
            crate::paper_trades::maybe_open_from_alert(
                &state.work,
                &coin,
                px,
                &brief,
                b,
                state.decisions.alert_min_p(),
            )
            .await
        } else {
            None
        };
        if let Some(ref pt) = opened_paper {
            if pt.risk_mult > 0.0 && state.live_exec.is_armed() {
                let _ = state.live_exec.submit_paper_trade(pt).await;
            }
        }

        // Tier-1.5 Multimodal 3h Heatmap Structure Check (OpenAI gpt-6-luna, BTC/ETH/SOL substantive alerts).
        let run_visual = state.decisions.openai_configured()
            && crate::heatmap::market_for_coin(&coin).is_some()
            && (decision
                .as_ref()
                .is_none_or(|b| b.consensus.alert_worthy >= 0.45 || b.consensus.trap_risk >= 0.65)
                || score.abs() >= 3);
        let (visual, visual_png) = if run_visual {
            match maybe_run_visual_check_with_png(state, &coin, &brief, &md).await {
                Some((v, png)) => (Some(v), Some(png)),
                None => (None, None),
            }
        } else {
            (None, None)
        };

        let mut note_parts = Vec::new();
        if let Some(ref b) = decision {
            note_parts.push(decisions::format_alert_decision_lines(b));
        }
        if let Some(ref v) = visual {
            note_parts.push(decisions::format_visual_line(v));
        }
        if let Some(ref pt) = opened_paper {
            note_parts.push(format!(
                "Paper Trade (12h, {:.2}x): {} @ {} · Stop {} ({:.2}%, {}) · 2R {}",
                pt.risk_mult,
                pt.side.to_uppercase(),
                fmt_alert_price(pt.entry_price),
                fmt_alert_price(pt.stop_price),
                pt.risk_pct,
                pt.stop_reason,
                fmt_alert_price(pt.target_2r),
            ));
        }
        // News Radar: the top-scored story on this coin (3h). Big news (score >= 40) tags the alert and
        // moves the shown score one step; the gate and cooldown keep using the raw score.
        let news = crate::news::alert_news(state, &coin, bias, score).await;
        if let Some(n) = &news {
            note_parts.push(n.line.clone());
        }
        let shown_score = score + news.as_ref().map_or(0, |n| n.score_adj);
        let decision_note = (!note_parts.is_empty()).then(|| note_parts.join("\n"));

        // Tier-2 System-2 LLM narrator (only invoked after System-1 passes).
        let ai_summary = if state.llm.is_configured() {
            let mut llm_input = md;
            if let Some(ref v) = visual {
                llm_input.push_str(&decisions::format_visual_context_markdown(v));
            }
            let turns = [ChatTurn { role: "user".into(), content: llm_input }];
            match state.llm.complete(None, ALERT_LLM_SYSTEM, &turns, 450).await {
                Ok((_, _, text)) => Some(text),
                Err(e) => {
                    tracing::warn!(coin = %coin, error = %e, "llm confluence alert summary failed; sending deterministic alert");
                    None
                }
            }
        } else {
            None
        };

        let recipients = watchers.get(&coin).cloned().unwrap_or_default();
        let mut delivered = 0usize;
        if let Some(notify) = &state.notify {
            for own in &recipients {
                let c_ref = coin.clone();
                let b_str = bias.to_string();
                let bull_c = bull.clone();
                let bear_c = bear.clone();
                let dec_c = decision_note.clone();
                let ai_c = ai_summary.clone();
                notify
                    .send_to_owner(own, move |offset| {
                        format_confluence_alert_text(
                            &c_ref,
                            price,
                            &b_str,
                            shown_score,
                            anomaly_count,
                            &bull_c,
                            &bear_c,
                            dec_c.as_deref(),
                            ai_c.as_deref(),
                            now,
                            offset,
                            false,
                        )
                    })
                    .await;
                delivered += 1;
            }
        }
        if let (Some(v), Some(png), Some(tg)) = (&visual, &visual_png, &state.telegram) {
            let px_str = price.map_or_else(|| "n/a".into(), fmt_alert_price);
            let caption = format!(
                "{coin} 3h Orderbook Heatmap (Mark {px_str})\n{}",
                decisions::format_visual_line(v),
            );
            let fname = format!("{}_heatmap_3h.png", coin.to_ascii_lowercase());
            for own in &recipients {
                tg.send_photo_to_owner(own, &fname, png, &caption).await;
            }
        }

        tracing::info!(
            coin = %coin,
            bias,
            score,
            shown_score,
            news_agrees = ?news.as_ref().and_then(|n| n.agrees),
            anomalies = anomaly_count,
            delivered,
            ai = ai_summary.is_some(),
            s1 = decision.is_some(),
            "confluence alert triggered"
        );
        let rec = ConfluenceAlertRecord {
            id: format!("conf:{coin}:{now}"),
            at: now,
            coin,
            price,
            bias: bias.to_string(),
            score: shown_score,
            raw_score: (shown_score != score).then_some(score),
            news,
            anomaly_count,
            bullish_factors: bull,
            bearish_factors: bear,
            ai_summary,
            decision: decision.and_then(|d| serde_json::to_value(d).ok()),
            visual: visual.and_then(|v| serde_json::to_value(v).ok()),
            delivered_owners: delivered,
        };
        save_alert(&state.pool, &rec).await;
        state.confluence_alerts.record(rec);
    }
    Ok(())
}

/// Saves one alert so it survives a restart. A failure is logged and the alert stays in memory.
async fn save_alert(pool: &deadpool_postgres::Pool, rec: &ConfluenceAlertRecord) {
    let Ok(record) = serde_json::to_value(rec) else { return };
    let res = match pool.get().await {
        Ok(c) => c
            .execute(
                "INSERT INTO whale_alert (id, at, coin, record) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING",
                &[&rec.id, &rec.at, &rec.coin, &record],
            )
            .await
            .map(|_| ())
            .map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    if let Err(e) = res {
        tracing::warn!(error = %e, coin = %rec.coin, "could not save whale alert");
    }
}

/// Alerts at or after `since` from the database, newest first.
pub async fn alerts_since(pool: &deadpool_postgres::Pool, since: i64) -> Option<Vec<ConfluenceAlertRecord>> {
    let c = pool.get().await.ok()?;
    let rows = c.query("SELECT record FROM whale_alert WHERE at >= $1 ORDER BY at DESC LIMIT 500", &[&since]).await.ok()?;
    Some(rows.iter().filter_map(|r| serde_json::from_value(r.get::<_, Value>(0)).ok()).collect())
}

// ---------------------------------------------------------------- HTTP Handlers

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecentAlertsParams {
    pub coin: Option<String>,
    pub limit: Option<usize>,
}

/// `GET /api/whales/confluence-alerts?coin=BTC&limit=20`
pub async fn get_confluence_alerts(
    State(state): State<AppState>,
    Query(p): Query<RecentAlertsParams>,
) -> ApiResult<Json<Value>> {
    let coin = p.coin.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_ascii_uppercase);
    if let Some(c) = coin.as_deref() {
        if !valid_coin(c) {
            return Err(ApiError::bad_request("invalid coin"));
        }
    }
    let alerts = state.confluence_alerts.recent(coin.as_deref(), p.limit.unwrap_or(20));
    Ok(Json(json!({
        "now": now_ms(),
        "cooldownMin": state.confluence_alerts.cooldown_min(),
        "alerts": alerts,
    })))
}

/// `GET /api/whales/ai/status` — reports configured LLM & notification readiness (never exposes secrets).
pub async fn get_ai_status(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let own = owner(&headers).ok();
    let (telegram_linked, notify_linked) = match (own.as_deref(), &state.telegram, &state.notify) {
        (Some(o), tg, notify) => {
            let tg_ok = match tg {
                Some(t) => t.chats(o).await.map(|c| c.iter().any(|x| !x.muted)).unwrap_or(false),
                None => false,
            };
            let any_ok = match notify {
                Some(n) => n.linked(o).await.unwrap_or(false),
                None => false,
            };
            (tg_ok, any_ok)
        }
        _ => (false, false),
    };
    let def = state.llm.default_config();
    Ok(Json(json!({
        "llmConfigured": state.llm.is_configured(),
        "provider": def.map(|c| c.provider.as_str()),
        "model": def.map(|c| c.model.as_str()),
        "providers": state.llm.provider_statuses(),
        "telegramConfigured": state.telegram.is_some(),
        "telegramBot": state.telegram.as_ref().and_then(|t| t.bot()),
        "telegramLinked": telegram_linked,
        "discordConfigured": state.discord.is_some(),
        "pushConfigured": state.push.is_some(),
        "notifyLinked": notify_linked,
        "confluenceAlertsActive": true,
        "cooldownMin": state.confluence_alerts.cooldown_min(),
        "recentAlertCount": state.confluence_alerts.recent_count(),
        "decisions": state.decisions.status_json(),
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestAlertBody {
    pub coin: Option<String>,
    pub window_min: Option<i64>,
    pub provider: Option<String>,
}

/// `POST /api/whales/confluence-alerts/test` — sends a real `[TEST]` confluence brief to the caller's linked channels.
pub async fn post_test_confluence_alert(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TestAlertBody>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let key = limits::client(&headers).unwrap_or_else(|| own.clone());
    if !state.limits.take(AI_ASK, &key) {
        return Err(ApiError(StatusCode::TOO_MANY_REQUESTS, "too many test alerts — wait a moment".into()));
    }
    let coin = body.coin.as_deref().unwrap_or("BTC").trim().to_ascii_uppercase();
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("invalid coin"));
    }
    let w_min = body.window_min.unwrap_or(15).clamp(1, 1_440);
    let brief = build_coin_brief(&state, &coin, w_min, true).await;
    let conf = &brief["confluence"];
    let bias = conf["bias"].as_str().unwrap_or("neutral").to_string();
    let score = conf["score"].as_i64().unwrap_or(0) as i32;
    let anomaly_count = conf["anomalyCount"].as_u64().unwrap_or(0) as usize;
    let price = brief["price"].as_f64();
    let bull: Vec<String> = conf["bullishFactors"].as_array().map(|a| a.iter().filter_map(Value::as_str).map(String::from).collect()).unwrap_or_default();
    let bear: Vec<String> = conf["bearishFactors"].as_array().map(|a| a.iter().filter_map(Value::as_str).map(String::from).collect()).unwrap_or_default();
    let now = now_ms();

    let md = render_brief_markdown(&brief);
    let decision = state.decisions.evaluate(&coin, &md, None).await;
    let decision_note = decision.as_ref().map(decisions::format_alert_decision_lines);

    let preferred = body.provider.as_deref().and_then(LlmProvider::parse);
    let ai_summary = if state.llm.is_configured() {
        state
            .llm
            .complete(preferred, ALERT_LLM_SYSTEM, &[ChatTurn { role: "user".into(), content: md }], 450)
            .await
            .ok()
            .map(|(_, _, text)| text)
    } else {
        None
    };

    let preview = format_confluence_alert_text(
        &coin,
        price,
        &bias,
        score,
        anomaly_count,
        &bull,
        &bear,
        decision_note.as_deref(),
        ai_summary.as_deref(),
        now,
        0,
        true,
    );

    let mut delivered = false;
    if let Some(notify) = &state.notify {
        if notify.linked(&own).await.unwrap_or(false) {
            let c_ref = coin.clone();
            let b_ref = bias.clone();
            let bull_c = bull.clone();
            let bear_c = bear.clone();
            let dec_c = decision_note.clone();
            let ai_c = ai_summary.clone();
            notify
                .send_to_owner(&own, move |offset| {
                    format_confluence_alert_text(
                        &c_ref,
                        price,
                        &b_ref,
                        score,
                        anomaly_count,
                        &bull_c,
                        &bear_c,
                        dec_c.as_deref(),
                        ai_c.as_deref(),
                        now,
                        offset,
                        true,
                    )
                })
                .await;
            delivered = true;
        }
    }

    Ok(Json(json!({
        "delivered": delivered,
        "coin": coin,
        "bias": bias,
        "score": score,
        "anomalyCount": anomaly_count,
        "aiIncluded": ai_summary.is_some(),
        "decision": decision,
        "preview": preview,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskAiBody {
    pub coin: Option<String>,
    pub window_min: Option<i64>,
    pub question: String,
    pub provider: Option<String>,
    pub include_scan: Option<bool>,
    #[serde(default)]
    pub history: Vec<ChatTurn>,
}

pub fn sanitize_history(raw: &[ChatTurn]) -> Vec<ChatTurn> {
    let start = raw.len().saturating_sub(MAX_HISTORY_TURNS);
    raw[start..]
        .iter()
        .filter_map(|t| {
            let role = match t.role.trim() {
                "user" => "user",
                "assistant" => "assistant",
                _ => return None,
            };
            let trimmed = t.content.trim();
            if trimmed.is_empty() {
                return None;
            }
            let content: String = trimmed.chars().take(MAX_TURN_CHARS).collect();
            Some(ChatTurn { role: role.to_string(), content })
        })
        .collect()
}

/// `POST /api/whales/ai/ask` — Grounded live microstructure Q&A for the in-app AI drawer.
pub async fn post_ai_ask(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<AskAiBody>,
) -> ApiResult<Json<Value>> {
    decisions::require_operator_auth(&state, &headers, "query live AI microstructure Q&A").await?;
    let coin = body.coin.as_deref().unwrap_or("BTC").trim().to_ascii_uppercase();
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("invalid coin"));
    }
    let question_trimmed = body.question.trim();
    if question_trimmed.is_empty() {
        return Err(ApiError::bad_request("question is required"));
    }
    let question: String = question_trimmed.chars().take(MAX_QUESTION_CHARS).collect();
    let w_min = body.window_min.unwrap_or(15).clamp(1, 1_440);

    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(AI_ASK, &client_key) || !state.limits.take(AI_GLOBAL, "global") {
        return Err(ApiError(StatusCode::TOO_MANY_REQUESTS, "AI rate limit reached — please wait a few seconds".into()));
    }

    let q_low = question.to_ascii_lowercase();
    let (brief, chat_route) = tokio::join!(
        build_coin_brief(&state, &coin, w_min, true),
        state.decisions.route_chat(&question, &coin),
    );
    let brief_md = render_brief_markdown(&brief);
    let conf = &brief["confluence"];
    let bias = conf["bias"].as_str().unwrap_or("neutral");
    let score = conf["score"].as_i64().unwrap_or(0);
    let anomaly_count = conf["anomalyCount"].as_u64().unwrap_or(0);
    let price = brief["price"].as_f64();

    let preferred = body
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("auto"))
        .map(|s| LlmProvider::parse(s).ok_or_else(|| ApiError::bad_request("unknown LLM provider")))
        .transpose()?;

    if !state.llm.is_configured() || preferred.is_some_and(|p| state.llm.get(p).is_none()) {
        let hint = match preferred {
            Some(p) => format!(
                "{} API key is not configured yet. Add its key to .env (or deploy/.env) and restart, or pick another configured provider.",
                p.label()
            ),
            None => "Add ANTHROPIC_API_KEY, OPENAI_API_KEY, OPENROUTER_API_KEY, or VENICE_API_KEY in .env (or deploy/.env) and restart to enable live AI chat, or copy the live brief below into any LLM.".to_string(),
        };
        return Ok(Json(json!({
            "configured": false,
            "coin": coin,
            "windowMin": w_min,
            "price": price,
            "bias": bias,
            "score": score,
            "anomalyCount": anomaly_count,
            "provider": preferred.map(LlmProvider::as_str),
            "model": null,
            "answer": null,
            "briefMarkdown": brief_md,
            "route": chat_route,
            "hint": hint,
        })));
    }

    let want_scan = body.include_scan.unwrap_or(false)
        || chat_route
            .as_ref()
            .is_some_and(|r| r.needs_scan >= 0.55 || r.intent == "multi_coin_compare")
        || wants_multi_coin_scan(&q_low);
    let want_visual = chat_route.as_ref().is_some_and(|r| r.needs_visual >= 0.55)
        || wants_visual_check(&q_low);
    let secondary_coin = detect_secondary_coin(&question, &coin);

    let mut context_block = brief_md.clone();
    if let Some(ref sec) = secondary_coin {
        let sec_brief = build_coin_brief(&state, sec, w_min, true).await;
        context_block.push_str("\n---\n");
        context_block.push_str(&render_brief_markdown(&sec_brief));
    }
    let visual = if want_visual {
        maybe_run_visual_check(&state, &coin, &brief, &brief_md).await
    } else {
        None
    };
    if let Some(ref v) = visual {
        context_block.push_str(&decisions::format_visual_context_markdown(v));
    }
    if want_scan {
        let scan = build_confluence_scan(&state, w_min).await;
        if let Some(arr) = scan["coins"].as_array() {
            context_block.push_str("\n## Multi-Coin Confluence Scan\n");
            for row in arr.iter().take(10) {
                context_block.push_str(&format!(
                    "- **{}**: `{}` (score `{:+}`, `{}` signals, regime `{}`)\n",
                    row["coin"].as_str().unwrap_or("?"),
                    row["bias"].as_str().unwrap_or("neutral").to_uppercase(),
                    row["score"].as_i64().unwrap_or(0),
                    row["anomalyCount"].as_u64().unwrap_or(0),
                    row["regime"].as_str().unwrap_or("mixed"),
                ));
            }
        }
    }

    let routed_hint = choose_routed_hint(&state, chat_route.as_ref());
    let mut turns = sanitize_history(&body.history);
    turns.push(ChatTurn {
        role: "user".into(),
        content: format!(
            "Live WhaleTape Context:\n{context_block}\n\nTrader Question: {question}"
        ),
    });

    let llm_res = if preferred.is_some() {
        state.llm.complete(preferred, CHAT_LLM_SYSTEM, &turns, 700).await
    } else {
        state.llm.complete_with_hint(routed_hint, CHAT_LLM_SYSTEM, &turns, 700).await
    };
    let (used_provider, used_model, answer) = llm_res.map_err(|e| {
        tracing::warn!(coin = %coin, error = %e, "in-app AI ask failed");
        ApiError(StatusCode::BAD_GATEWAY, format!("LLM request failed: {e}"))
    })?;

    Ok(Json(json!({
        "configured": true,
        "coin": coin,
        "windowMin": w_min,
        "price": price,
        "bias": bias,
        "score": score,
        "anomalyCount": anomaly_count,
        "provider": used_provider.as_str(),
        "model": used_model,
        "answer": answer,
        "briefMarkdown": brief_md,
        "route": chat_route,
        "visual": visual,
    })))
}

pub fn default_cooldown_min() -> u64 {
    DEFAULT_COOLDOWN_MIN
}

// ---------------------------------------------------------------- Interactive Telegram AI & Commands

/// Parse a leading Telegram slash command (stripping optional `@botname` mention).
pub fn parse_command(text: &str) -> Option<(String, &str)> {
    let trimmed = text.trim();
    if !trimmed.starts_with('/') {
        return None;
    }
    let (head, rest) = match trimmed.find(char::is_whitespace) {
        Some(idx) => (&trimmed[..idx], trimmed[idx..].trim()),
        None => (trimmed, ""),
    };
    let cmd = head.split_once('@').map_or(head, |(c, _)| c);
    if cmd.len() <= 1 {
        return None;
    }
    Some((cmd.to_ascii_lowercase(), rest))
}

/// Parse a compact timeframe token such as `5m`, `15m`, `1h`, `4h`, `24h`, `1d`.
pub fn parse_window_min(token: &str) -> Option<i64> {
    let clean = token
        .trim_matches(|c: char| !c.is_ascii_alphanumeric())
        .to_ascii_lowercase();
    if clean == "1d" {
        return Some(1_440);
    }
    if let Some(num) = clean.strip_suffix('m') {
        let v: i64 = num.parse().ok()?;
        return (1..=1_440).contains(&v).then_some(v);
    }
    if let Some(num) = clean.strip_suffix('h') {
        let v: i64 = num.parse().ok()?;
        return (1..=24).contains(&v).then_some(v * 60);
    }
    None
}

fn known_coin_alias(token: &str) -> Option<&'static str> {
    match token {
        "BTC" | "BITCOIN" => Some("BTC"),
        "ETH" | "ETHEREUM" | "ETHER" => Some("ETH"),
        "SOL" | "SOLANA" => Some("SOL"),
        "HYPE" | "HYPERLIQUID" => Some("HYPE"),
        "XRP" | "RIPPLE" => Some("XRP"),
        "DOGE" | "DOGECOIN" => Some("DOGE"),
        "SUI" => Some("SUI"),
        "BNB" => Some("BNB"),
        "AVAX" | "AVALANCHE" => Some("AVAX"),
        "LINK" | "CHAINLINK" => Some("LINK"),
        "ARB" | "ARBITRUM" => Some("ARB"),
        "OP" | "OPTIMISM" => Some("OP"),
        "ADA" | "CARDANO" => Some("ADA"),
        "LTC" | "LITECOIN" => Some("LTC"),
        "TON" | "TONCOIN" => Some("TON"),
        "PEPE" => Some("PEPE"),
        "WIF" => Some("WIF"),
        "PAXG" | "GOLD" => Some("PAXG"),
        "ENA" => Some("ENA"),
        "AAVE" => Some("AAVE"),
        "UNI" | "UNISWAP" => Some("UNI"),
        "NEAR" => Some("NEAR"),
        "APT" | "APTOS" => Some("APT"),
        "TAO" | "BITTENSOR" => Some("TAO"),
        "SEI" => Some("SEI"),
        "INJ" => Some("INJ"),
        "TIA" => Some("TIA"),
        "WLD" => Some("WLD"),
        "BONK" => Some("BONK"),
        "FARTCOIN" => Some("FARTCOIN"),
        "TRUMP" => Some("TRUMP"),
        "PENGU" => Some("PENGU"),
        "BERA" => Some("BERA"),
        "ZEC" => Some("ZEC"),
        "XMR" => Some("XMR"),
        "BCH" => Some("BCH"),
        "DOT" => Some("DOT"),
        "FIL" => Some("FIL"),
        "ATOM" => Some("ATOM"),
        "TRX" => Some("TRX"),
        _ => None,
    }
}

/// Detect the coin and lookback window (in minutes) mentioned in a trader's message.
pub fn detect_coin_and_window(text: &str, default_coin: &str) -> (String, i64) {
    let mut detected_coin: Option<String> = None;
    let mut detected_window: Option<i64> = None;

    for raw in text.split_whitespace() {
        if detected_window.is_none() {
            if let Some(w) = parse_window_min(raw) {
                detected_window = Some(w);
                continue;
            }
        }
        if detected_coin.is_none() {
            // Explicit `$TICKER` takes priority and works for any valid coin symbol.
            if let Some(after_dollar) = raw.strip_prefix('$') {
                let sym = after_dollar
                    .trim_matches(|c: char| !c.is_ascii_alphanumeric())
                    .to_ascii_uppercase();
                if let Some(known) = known_coin_alias(&sym) {
                    detected_coin = Some(known.to_string());
                    continue;
                }
                if valid_coin(&sym) && sym.chars().any(|c| c.is_ascii_alphabetic()) {
                    detected_coin = Some(sym);
                    continue;
                }
            }
            let cleaned = raw
                .trim_matches(|c: char| !c.is_ascii_alphanumeric())
                .to_ascii_uppercase();
            if let Some(known) = known_coin_alias(&cleaned) {
                detected_coin = Some(known.to_string());
            }
        }
    }

    let coin = detected_coin.unwrap_or_else(|| {
        let d = default_coin.trim().to_ascii_uppercase();
        if valid_coin(&d) { d } else { "BTC".to_string() }
    });
    (coin, detected_window.unwrap_or(15))
}

/// Parse a USD threshold like `250k`, `$500K`, `1m`, `$1.5m`, or `100000`.
pub fn parse_watch_threshold(raw: &str) -> Option<f64> {
    let cleaned: String = raw
        .trim()
        .trim_start_matches('$')
        .chars()
        .filter(|c| *c != ',' && *c != '_')
        .collect::<String>()
        .to_ascii_lowercase();
    if cleaned.is_empty() {
        return None;
    }
    let (num_str, mult) = if let Some(s) = cleaned.strip_suffix('k') {
        (s, 1_000.0)
    } else if let Some(s) = cleaned.strip_suffix('m') {
        (s, 1_000_000.0)
    } else if let Some(s) = cleaned.strip_suffix('b') {
        (s, 1_000_000_000.0)
    } else {
        (cleaned.as_str(), 1.0)
    };
    let val: f64 = num_str.parse().ok()?;
    let usd = val * mult;
    (usd.is_finite() && (TELEGRAM_MIN_THRESHOLD..=TELEGRAM_MAX_THRESHOLD).contains(&usd)).then_some(usd)
}

/// Split a long Telegram reply into UTF-8-safe chunks `<= max_len` bytes, breaking cleanly on paragraphs/lines.
pub fn split_telegram_chunks(text: &str, max_len: usize) -> Vec<String> {
    let limit = max_len.max(64);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed.len() <= limit {
        return vec![trimmed.to_string()];
    }

    let mut out = Vec::new();
    let mut rest = trimmed;
    while rest.len() > limit {
        let mut cut = limit;
        while cut > 0 && !rest.is_char_boundary(cut) {
            cut -= 1;
        }
        let window = &rest[..cut];
        let split_at = window
            .rfind("\n\n")
            .filter(|&i| i >= limit / 3)
            .or_else(|| window.rfind('\n').filter(|&i| i >= limit / 4))
            .or_else(|| window.rfind(' ').filter(|&i| i >= limit / 3))
            .unwrap_or(cut);
        let head = rest[..split_at].trim();
        if !head.is_empty() {
            out.push(head.to_string());
        }
        rest = rest[split_at..].trim_start();
    }
    if !rest.is_empty() {
        out.push(rest.to_string());
    }
    out
}

fn bias_icon(bias: &str) -> &'static str {
    match bias {
        "bullish" => "🟢",
        "bearish" => "🔴",
        "conflicted" => "⚡",
        _ => "⚪",
    }
}

fn fmt_signed_usd(v: f64) -> String {
    if v >= 0.0 {
        format!("+${}", format_turnover(v))
    } else {
        format!("-${}", format_turnover(v.abs()))
    }
}

fn wants_multi_coin_scan(question_lower: &str) -> bool {
    const HINTS: [&str; 11] = [
        "scan",
        "all coins",
        "compare",
        "best setup",
        "strongest",
        "rank",
        "overview",
        "which coin",
        "altcoins",
        "alts",
        "across coins",
    ];
    HINTS.iter().any(|h| question_lower.contains(h))
}

fn telegram_help_text(state: &AppState, chat_provider: Option<LlmProvider>) -> String {
    let ai_line = if state.llm.is_configured() {
        let mode = match chat_provider {
            Some(p) => state
                .llm
                .get(p)
                .map(|c| format!("{} ({})", c.provider.label(), c.model))
                .unwrap_or_else(|| format!("{} (not configured — falling back to auto)", p.label())),
            None => state
                .llm
                .default_config()
                .map(|c| format!("Auto ({} · {})", c.provider.label(), c.model))
                .unwrap_or_else(|| "Auto".to_string()),
        };
        format!("AI Engine: {mode}")
    } else {
        "AI Engine: Deterministic only (add an LLM API key in .env to enable AI Q&A)".to_string()
    };

    format!(
        "WhaleTape Telegram Assistant\n\
         {ai_line}\n\n\
         Ask anything in plain English:\n\
         • \"what is BTC doing?\"\n\
         • \"ETH 1h squeeze risk and invalidation levels\"\n\
         • \"scan all coins — where is the cleanest setup?\"\n\n\
         Fast commands (instant, zero AI latency):\n\
         /brief [COIN] [15m|1h|4h] — Live orderflow, funding & liq-map brief\n\
         /scan [15m|1h|4h] — Rank all watched coins\n\
         /levels [COIN] — Whale VWAPs, walls, OI buildup & standing liq magnets\n\
         /watch [COIN] [250k|500k|1m|off] — View or edit alert coins\n\
         /follow [WALLET] [label] [50k|off] — Follow a whale wallet for instant alerts\n\
         /unfollow <WALLET> — Stop following a whale wallet\n\
         /smart [24h|7d|30d|all] — Top Smart Money wallets on Hyperliquid\n\
         /cohorts [COIN] — Dynamic Smart Money cohorts (top score/PnL/ROI/coin/inverse)\n\
         /flips [24h|7d] [COIN] — Recent Smart Money consensus directional flips\n\
         /dex <gmx|lighter|drift> <WALLET> — Live cross-DEX positions & PnL\n\
         /shadow [id] — Your Live Forward Shadow strategies & graduation gates\n\
         /demote <id|all> — Immediately disable live execution on shadow strategy(s)\n\
         /eval [24h|72h|test COIN|mode shadow|gate] — System-1 scorecard & bake-off (alias: /stats)\n\
         /paper [7d|30d|COIN] — Shadow paper-trade R-multiple scorecard & open positions\n\
         /mm [1h|6h|24h|7d] — Paper market-making scorecard, markouts, inventory & risk state\n\
         /ai [24h|7d|sheet COIN] — AI paper trader status, leans, open trades & live signal sheet\n\
         /news [eval 7d|macro] — News Radar: top graded stories, scorecard, macro context\n\
         /digest — Daily report now: top news, AI checks and leans, whale alerts, paper scorecard\n\
         /visual [BTC|ETH|SOL] — 3h heatmap PNG photo + multimodal sweep & structure check\n\
         /kill [reason] — Engage live-execution emergency kill switch immediately\n\
         /mm_kill [reason] — Engage live market-making kill switch & cancel-all immediately\n\
         /model [auto|claude|openai|openrouter|venice] — Switch AI model\n\
         /clear — Reset chat memory\n\
         /help — Show this menu\n\
         /stop — Stop alerts & unlink this chat"
    )
}

pub fn format_telegram_brief(brief: &Value) -> String {
    let coin = brief["coin"].as_str().unwrap_or("BTC");
    let w_min = brief["windowMin"].as_i64().unwrap_or(15);
    let price = brief["price"].as_f64();
    let conf = &brief["confluence"];
    let bias = conf["bias"].as_str().unwrap_or("neutral");
    let score = conf["score"].as_i64().unwrap_or(0);
    let anomalies = conf["anomalyCount"].as_u64().unwrap_or(0);
    let px = price.map_or_else(|| "n/a".to_string(), fmt_alert_price);

    let mut lines = vec![
        format!("{} {coin} {w_min}m Brief — {} ({score:+}, {anomalies} signals)", bias_icon(bias), bias.to_uppercase()),
        format!("Mark: {px}"),
    ];

    // Whale Flow + Session Whale VWAPs
    let flow = &brief["flow"];
    if flow.is_object() {
        let tiers = if flow["tiers"].is_object() { &flow["tiers"] } else { flow };
        let ws = tiers["whaleSpot"]["netUsd"].as_f64().unwrap_or(0.0);
        let wp = tiers["whalePerp"]["netUsd"].as_f64().unwrap_or(0.0);
        let ws_z = tiers["whaleSpot"]["nonZeroZ"].as_f64();
        let wp_z = tiers["whalePerp"]["nonZeroZ"].as_f64();
        let share = flow["whaleSharePct"].as_f64().unwrap_or(0.0);
        let mut flow_line = format!(
            "Whale Flow: Spot {}",
            fmt_signed_usd(ws)
        );
        if let Some(z) = ws_z {
            flow_line.push_str(&format!(" ({z:+.1}σ)"));
        }
        flow_line.push_str(&format!(" · Perp {}", fmt_signed_usd(wp)));
        if let Some(z) = wp_z {
            flow_line.push_str(&format!(" ({z:+.1}σ)"));
        }
        flow_line.push_str(&format!(" · Share {share:.0}%"));
        lines.push(flow_line);

        let vwap = &flow["whaleVwapSession"];
        let buy_v = vwap["buyVwap"].as_f64().filter(|v| *v > 0.0);
        let sell_v = vwap["sellVwap"].as_f64().filter(|v| *v > 0.0);
        if buy_v.is_some() || sell_v.is_some() {
            let b_str = buy_v.map_or_else(|| "n/a".into(), fmt_alert_price);
            let s_str = sell_v.map_or_else(|| "n/a".into(), fmt_alert_price);
            lines.push(format!("Session Whale VWAP: Buy {b_str} · Sell {s_str}"));
        }
    }

    // OI NL/NS regime
    let nlns = &brief["nlns"];
    if let Some(regime) = nlns["regime"].as_str() {
        let net_oi = nlns["netOiChangeUsd"].as_f64().unwrap_or(0.0);
        let taker_pct = nlns["takerAttributedPct"].as_f64().unwrap_or(0.0);
        lines.push(format!(
            "OI Regime: {} (ΔOI {}, taker attr {:.0}%)",
            regime.replace('_', " "),
            fmt_signed_usd(net_oi),
            taker_pct
        ));
    }

    // ±1% depth
    if let Some(bands) = brief["depth"]["bands"].as_array() {
        if let Some(b1) = bands.iter().find(|b| b["bandBp"].as_f64() == Some(100.0)) {
            let imb = b1["imbalance"].as_f64().unwrap_or(0.0) * 100.0;
            let cov = b1["coverage"].as_str().unwrap_or("unknown");
            let pct = b1["imbalancePctRank"]
                .as_f64()
                .map(|p| format!(", P{p:.0}"))
                .unwrap_or_default();
            let cov_note = if cov == "reaches_bounds" { "" } else { " [COVERAGE SHORT]" };
            lines.push(format!("±1% Book: {imb:+.1}% imbalance{pct}{cov_note}"));
        }
    }

    // Cross-Exchange Funding (8h)
    if let Some(f) = brief["funding"].as_object() {
        if let Some(rate8h) = f.get("rate8h").and_then(Value::as_f64) {
            let ann = f.get("annualizedPct").and_then(Value::as_f64).unwrap_or(0.0);
            let venues = f.get("venues").and_then(Value::as_u64).unwrap_or(0);
            let regime = f.get("regime").and_then(Value::as_str).unwrap_or("neutral").replace('_', " ");
            lines.push(format!(
                "Funding (8h): {:+.4}% ({ann:+.1}% APR · {regime}, {venues} venues)",
                rate8h * 100.0
            ));
        }
    }

    // Standing Liquidation Map (±5% immediate magnets)
    if let Some(lm) = brief["liqMap"].as_object() {
        let ns = lm.get("nearShort5pctUsd").and_then(Value::as_f64).unwrap_or(0.0);
        let nl = lm.get("nearLong5pctUsd").and_then(Value::as_f64).unwrap_or(0.0);
        if ns > 0.0 || nl > 0.0 {
            let skew = lm.get("skew5pct").and_then(Value::as_f64).unwrap_or(0.0) * 100.0;
            lines.push(format!(
                "Liq Map (±5%): Short ${} above · Long ${} below (skew {skew:+.0}%)",
                format_turnover(ns),
                format_turnover(nl),
            ));
        }
    }

    // Smart Money Positioning (Pillar 10)
    if let Some(sm) = brief["smartMoney"].as_object() {
        let lw = sm.get("longWallets").and_then(Value::as_u64).unwrap_or(0);
        let sw = sm.get("shortWallets").and_then(Value::as_u64).unwrap_or(0);
        let lu = sm.get("smartLongUsd").and_then(Value::as_f64).unwrap_or(0.0);
        let su = sm.get("smartShortUsd").and_then(Value::as_f64).unwrap_or(0.0);
        let skew = sm.get("skew").and_then(Value::as_f64).unwrap_or(0.0) * 100.0;
        if lu > 0.0 || su > 0.0 {
            lines.push(format!(
                "Smart Money: Long ${} ({lw}) vs Short ${} ({sw}) · skew {skew:+.0}%",
                format_turnover(lu),
                format_turnover(su),
            ));
        }
    }

    // Active slicers count
    if let Some(slicers) = brief["slicers"].as_array().filter(|s| !s.is_empty()) {
        lines.push(format!("Active TWAP Slicers: {}", slicers.len()));
    }

    // Bullish & Bearish factors
    let bull: Vec<&str> = conf["bullishFactors"]
        .as_array()
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let bear: Vec<&str> = conf["bearishFactors"]
        .as_array()
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    if !bull.is_empty() {
        lines.push(String::new());
        lines.push("Bullish:".into());
        for f in bull.iter().take(4) {
            lines.push(format!("+ {f}"));
        }
    }
    if !bear.is_empty() {
        lines.push(String::new());
        lines.push("Bearish:".into());
        for f in bear.iter().take(4) {
            lines.push(format!("- {f}"));
        }
    }

    // Top 4 nearby levels
    if let Some(levels) = conf["keyLevels"].as_array().filter(|l| !l.is_empty()) {
        lines.push(String::new());
        lines.push("Key Levels:".into());
        for lvl in levels.iter().take(4) {
            let p = lvl["price"].as_f64().map_or_else(|| "n/a".into(), fmt_alert_price);
            let dist = lvl["distancePct"].as_f64().map(|d| format!(" ({d:+.2}%)")).unwrap_or_default();
            let lbl = lvl["label"].as_str().unwrap_or("");
            lines.push(format!("• {p}{dist} — {lbl}"));
        }
    }

    lines.push(String::new());
    lines.push(format!("Tip: Reply with a question about {coin} or run /levels {coin}"));
    lines.join("\n")
}

#[cfg(test)]
#[cfg(test)]
pub fn format_telegram_scan(scan: &Value) -> String {
    format_telegram_scan_with_tags(scan, None)
}

fn format_telegram_scan_with_tags(scan: &Value, router: Option<&decisions::DecisionRouter>) -> String {
    let w_min = scan["windowMin"].as_i64().unwrap_or(15);
    let Some(rows) = scan["coins"].as_array() else {
        return "No tracked coins available yet.".to_string();
    };
    if rows.is_empty() {
        return "No tracked coins available yet.".to_string();
    }

    let mut lines = vec![format!("WhaleTape Confluence Scan ({w_min}m)"), String::new()];
    for row in rows.iter().take(12) {
        let coin = row["coin"].as_str().unwrap_or("?");
        let bias = row["bias"].as_str().unwrap_or("neutral");
        let score = row["score"].as_i64().unwrap_or(0);
        let anomalies = row["anomalyCount"].as_u64().unwrap_or(0);
        let px = row["price"].as_f64().map_or_else(|| "n/a".into(), fmt_alert_price);
        let regime = row["regime"].as_str().unwrap_or("mixed").replace('_', " ");
        let slicers = row["activeSlicers"].as_u64().unwrap_or(0);
        let slicer_note = if slicers > 0 { format!(" · {slicers} TWAP") } else { String::new() };
        lines.push(format!(
            "{} {coin} · {} ({score:+}, {anomalies} sig) · {px} · {regime}{slicer_note}",
            bias_icon(bias),
            bias.to_uppercase()
        ));
        if let Some(bundle) = router.and_then(|r| r.latest_for(coin)) {
            lines.push(format!("   ├ {}", decisions::format_scan_decision_tag(&bundle)));
        }
        let top_factor = row["bullishFactors"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(Value::as_str)
            .or_else(|| {
                row["bearishFactors"]
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(Value::as_str)
            });
        if let Some(f) = top_factor {
            lines.push(format!("   └ {f}"));
        }
    }
    lines.push(String::new());
    lines.push("Run /brief <COIN>, /eval test <COIN>, or ask me about any coin above.".into());
    lines.join("\n")
}

pub fn format_telegram_levels(brief: &Value) -> String {
    let coin = brief["coin"].as_str().unwrap_or("BTC");
    let px = brief["price"].as_f64().map_or_else(|| "n/a".into(), fmt_alert_price);
    let mut lines = vec![format!("{coin} Structural Levels (Mark: {px})"), String::new()];

    let Some(levels) = brief["confluence"]["keyLevels"].as_array() else {
        lines.push("No structural whale levels captured yet — check again in a minute.".into());
        return lines.join("\n");
    };
    if levels.is_empty() {
        lines.push("No structural whale levels captured yet — check again in a minute.".into());
        return lines.join("\n");
    }

    let mut sorted: Vec<&Value> = levels.iter().collect();
    sorted.sort_by(|a, b| {
        let da = a["distancePct"].as_f64().map(f64::abs).unwrap_or(999.0);
        let db = b["distancePct"].as_f64().map(f64::abs).unwrap_or(999.0);
        da.partial_cmp(&db).unwrap_or(std::cmp::Ordering::Equal)
    });

    for lvl in sorted.into_iter().take(16) {
        let p = lvl["price"].as_f64().map_or_else(|| "n/a".into(), fmt_alert_price);
        let kind = lvl["kind"].as_str().unwrap_or("");
        let side = lvl["side"].as_str().unwrap_or("");
        let side_tag = match kind {
            "liq_cluster_short" | "liq_cluster_long" => "🎯",
            "oi_buildup_zone" => "📊",
            _ => match side {
                "buy" | "long" => "🟢",
                "sell" | "short" => "🔴",
                _ => "⚪",
            },
        };
        let dist = lvl["distancePct"]
            .as_f64()
            .map(|d| format!(" ({d:+.2}%)"))
            .unwrap_or_default();
        let lbl = lvl["label"].as_str().unwrap_or("");
        lines.push(format!("{side_tag} {p}{dist} — {lbl}"));
    }
    lines.join("\n")
}

async fn handle_telegram_watch(state: &AppState, owner: &str, args: &str) -> String {
    let parts: Vec<&str> = args.split_whitespace().collect();
    if parts.is_empty() {
        let Ok(client) = state.work.get().await else {
            return "Could not reach the database right now — try again in a moment.".to_string();
        };
        let Ok(rows) = client
            .query(
                "SELECT coin, threshold_usd, notify FROM whale_watch WHERE owner = $1 ORDER BY coin",
                &[&owner],
            )
            .await
        else {
            return "Could not read your watch list right now.".to_string();
        };
        if rows.is_empty() {
            return "No whale alert coins are watched yet.\n\n\
                    Examples:\n\
                    /watch BTC 250k\n\
                    /watch ETH 500k\n\
                    /watch SOL on"
                .to_string();
        }
        let mut lines = vec!["Your Whale Alert Watches:".to_string(), String::new()];
        for r in rows {
            let coin: String = r.get(0);
            let usd: f64 = r.get(1);
            let notify: bool = r.get(2);
            let icon = if notify { "🔔" } else { "🔕" };
            lines.push(format!("{icon} {coin} — ≥${} (alerts {})", format_turnover(usd), if notify { "ON" } else { "OFF" }));
        }
        lines.push(String::new());
        lines.push("Edit with /watch <COIN> <250k|500k|1m|off>".into());
        return lines.join("\n");
    }

    let raw_coin = parts[0].trim_start_matches('$').to_ascii_uppercase();
    let coin = known_coin_alias(&raw_coin).map_or(raw_coin, str::to_string);
    if !valid_coin(&coin) {
        return "Invalid coin symbol. Example: /watch BTC 250k or /watch SOL off".to_string();
    }
    if !state.catalog.lists_coin(&coin).await {
        return format!("Unlisted coin: {coin}. Check the ticker and try again.");
    }

    let mut notify = true;
    let mut threshold = 250_000.0;
    if let Some(arg) = parts.get(1) {
        let low = arg.to_ascii_lowercase();
        match low.as_str() {
            "off" | "stop" | "remove" | "delete" | "mute" | "disable" => notify = false,
            "on" | "enable" | "add" => notify = true,
            _ => match parse_watch_threshold(arg) {
                Some(usd) => {
                    notify = true;
                    threshold = usd;
                }
                None => {
                    return format!(
                        "Could not parse '{arg}'. Use on, off, or a USD threshold ≥${} (e.g. /watch {coin} 250k or /watch {coin} 1m).",
                        format_turnover(TELEGRAM_MIN_THRESHOLD)
                    );
                }
            },
        }
    }

    let Ok(mut client) = state.work.get().await else {
        return "Could not reach the database right now — try again in a moment.".to_string();
    };
    let Ok(tx) = client.transaction().await else {
        return "Could not update your watch list right now.".to_string();
    };
    if tx.execute("SELECT pg_advisory_xact_lock(hashtext($1))", &[&owner]).await.is_err() {
        return "Could not lock watch list update — try again.".to_string();
    }
    if notify {
        let Ok(row) = tx
            .query_one(
                "SELECT COUNT(*) FILTER (WHERE coin <> $2 AND notify = TRUE) FROM whale_watch WHERE owner = $1",
                &[&owner, &coin],
            )
            .await
        else {
            return "Could not check current watches — try again.".to_string();
        };
        let other: i64 = row.get(0);
        if other >= MAX_WATCHES_PER_OWNER {
            return format!(
                "Watch limit reached (max {MAX_WATCHES_PER_OWNER} coins). Disable one first, e.g. /watch <COIN> off."
            );
        }
        let now = now_ms();
        if tx
            .execute(
                "INSERT INTO whale_watch (owner, coin, threshold_usd, notify, updated_at) VALUES ($1, $2, $3, TRUE, $4)
                 ON CONFLICT (owner, coin) DO UPDATE SET threshold_usd = EXCLUDED.threshold_usd, notify = TRUE, updated_at = EXCLUDED.updated_at",
                &[&owner, &coin, &threshold, &now],
            )
            .await
            .is_err()
        {
            return "Could not save watch — try again.".to_string();
        }
    } else if tx
        .execute("DELETE FROM whale_watch WHERE owner = $1 AND coin = $2", &[&owner, &coin])
        .await
        .is_err()
    {
        return "Could not remove watch — try again.".to_string();
    }
    if tx.commit().await.is_err() {
        return "Could not commit watch change — try again.".to_string();
    }

    if let Some(whales) = state.whales.clone() {
        let _ = whales.refresh_watches().await;
        tokio::spawn(async move {
            whales.sync_markets().await;
        });
    }

    if notify {
        format!(
            "🔔 Watching {coin} (≥${}). Automated confluence & whale alerts for {coin} will arrive here.",
            format_turnover(threshold)
        )
    } else {
        format!("🔕 Stopped watching {coin}. You will no longer receive {coin} whale/confluence alerts here.")
    }
}

fn handle_telegram_model(state: &AppState, chat_id: i64, args: &str) -> String {
    let statuses = state.llm.provider_statuses();
    let default_id = state.llm.default_config().map(|c| c.provider.as_str());
    let configured: Vec<String> = statuses
        .iter()
        .filter(|s| s.configured)
        .map(|s| {
            let def_tag = if default_id == Some(s.id) { " [default]" } else { "" };
            format!("• {} ({}) — {}{def_tag}", s.id, s.label, s.model)
        })
        .collect();

    let arg = args.split_whitespace().next().unwrap_or("").trim();
    if arg.is_empty() {
        let current = state.confluence_alerts.tg_chat_snapshot(chat_id).provider;
        let active = match current {
            Some(p) => match state.llm.get(p) {
                Some(c) => format!("{} ({})", c.provider.label(), c.model),
                None => format!("{} (not configured — using Auto)", p.label()),
            },
            None => state
                .llm
                .default_config()
                .map(|c| format!("Auto → {} ({})", c.provider.label(), c.model))
                .unwrap_or_else(|| "None configured".to_string()),
        };
        let mut lines = vec![format!("Active AI Model: {active}"), String::new()];
        if configured.is_empty() {
            lines.push("No LLM providers are configured on this server yet.".into());
        } else {
            lines.push("Configured providers:".into());
            lines.extend(configured);
            lines.push(String::new());
            lines.push("Switch with /model auto, /model claude, /model openai, /model venice, etc.".into());
        }
        return lines.join("\n");
    }

    if arg.eq_ignore_ascii_case("auto") || arg.eq_ignore_ascii_case("default") {
        state.confluence_alerts.tg_chat_update(chat_id, |c| c.provider = None);
        let def = state
            .llm
            .default_config()
            .map(|c| format!("{} ({})", c.provider.label(), c.model))
            .unwrap_or_else(|| "auto-failover".to_string());
        return format!("Switched to Auto mode (default: {def}, automatic failover enabled).");
    }

    let Some(p) = LlmProvider::parse(arg) else {
        return format!(
            "Unknown provider '{arg}'. Valid options: auto, claude, openai, openrouter, venice, gemini, ollama."
        );
    };
    let Some(cfg) = state.llm.get(p) else {
        let ready = if configured.is_empty() {
            "None configured yet.".to_string()
        } else {
            format!("Configured providers:\n{}", configured.join("\n"))
        };
        return format!("{} is not configured on this server.\n\n{ready}", p.label());
    };

    state.confluence_alerts.tg_chat_update(chat_id, |c| c.provider = Some(p));
    format!("Switched this chat to {} ({}).", cfg.provider.label(), cfg.model)
}

async fn handle_telegram_eval(state: &AppState, chat_id: i64, default_coin: &str, args: &str) -> String {
    let parts: Vec<&str> = args.split_whitespace().collect();
    if let Some(first) = parts.first().map(|s| s.to_ascii_lowercase()) {
        if first == "mode" {
            let Some(next_raw) = parts.get(1) else {
                return format!(
                    "System-1 Decision Mode: {}\nSwitch with: /eval mode shadow | gate | jev | openai | off",
                    state.decisions.mode().as_str().to_uppercase()
                );
            };
            let Some(next_mode) = DecisionMode::parse(next_raw) else {
                return "Unknown mode. Use: shadow, gate, jev, openai, or off.".to_string();
            };
            let active = state.decisions.set_mode(next_mode);
            return format!(
                "System-1 decision mode switched to {}.",
                active.as_str().to_uppercase()
            );
        }
        if first == "test" {
            let tg_key = format!("tg:{chat_id}");
            if !state.limits.take(AI_ASK, &tg_key) || !state.limits.take(AI_GLOBAL, "global") {
                return "Rate limit reached — wait a few seconds and try again.".to_string();
            }
            if !state.decisions.is_configured() {
                return "Neither TRADOOR_JEV_API_KEY nor TRADOOR_OPENAI_API_KEY is configured on this server.".to_string();
            }
            let raw_coin = parts.get(1).copied().unwrap_or(default_coin);
            let sym = raw_coin.trim_start_matches('$').to_ascii_uppercase();
            let coin = known_coin_alias(&sym).map_or(sym, str::to_string);
            if !valid_coin(&coin) {
                return "Invalid coin symbol. Example: /eval test BTC".to_string();
            }
            state.confluence_alerts.tg_chat_update(chat_id, |c| c.last_coin = coin.clone());
            let brief = build_coin_brief(state, &coin, 15, true).await;
            let md = render_brief_markdown(&brief);
            let conf = &brief["confluence"];
            let det_bias = conf["bias"].as_str().unwrap_or("neutral");
            let det_score = conf["score"].as_i64().unwrap_or(0) as i32;
            let det_anomalies = conf["anomalyCount"].as_u64().unwrap_or(0) as usize;
            let px = brief["price"].as_f64();
            let Some(bundle) = state.decisions.evaluate(&coin, &md, Some(DecisionMode::Shadow)).await else {
                return format!("Both Jev and OpenAI Decisions failed for {coin} — check server logs.");
            };
            if let Some(p) = px {
                decisions::record_decision_eval(
                    &state.work,
                    &coin,
                    "manual",
                    p,
                    det_bias,
                    det_score,
                    det_anomalies,
                    &bundle,
                )
                .await;
            }
            let px_str = px.map_or_else(|| "n/a".into(), fmt_alert_price);
            let mut lines = vec![
                format!("System-1 Live Bake-Off — {coin} (Mark {px_str})"),
                format!("Deterministic: {} ({det_score:+}, {det_anomalies} sig)", det_bias.to_uppercase()),
                String::new(),
                decisions::format_alert_decision_lines(&bundle),
            ];
            if let Some(j) = &bundle.jev {
                lines.push(format!(
                    "• Jev ({}, {}ms): {} ({:.0}%) · Alert {:.0}% · Trap {:.0}% · Conv {:.2}/4 · B/S/W {:.0}/{:.0}/{:.0}%",
                    j.model,
                    j.latency_ms,
                    decisions::humanize_archetype(&j.archetype),
                    j.archetype_p * 100.0,
                    j.alert_worthy * 100.0,
                    j.trap_risk * 100.0,
                    j.conviction,
                    j.bull_p * 100.0,
                    j.bear_p * 100.0,
                    j.wait_p * 100.0,
                ));
            }
            if let Some(o) = &bundle.openai {
                lines.push(format!(
                    "• OpenAI ({}, {}ms): {} ({:.0}%) · Alert {:.0}% · Trap {:.0}% · Conv {:.2}/4 · B/S/W {:.0}/{:.0}/{:.0}%",
                    o.model,
                    o.latency_ms,
                    decisions::humanize_archetype(&o.archetype),
                    o.archetype_p * 100.0,
                    o.alert_worthy * 100.0,
                    o.trap_risk * 100.0,
                    o.conviction,
                    o.bull_p * 100.0,
                    o.bear_p * 100.0,
                    o.wait_p * 100.0,
                ));
            }
            lines.push(String::new());
            lines.push("Logged to shadow calibration ledger (auto-grades at +15m, +1h, +4h).".into());
            return lines.join("\n");
        }
    }

    let hours = parts
        .first()
        .and_then(|t| {
            let low = t.to_ascii_lowercase();
            if let Some(d) = low.strip_suffix('d') {
                d.parse::<i64>().ok().map(|v| v * 24)
            } else if let Some(h) = low.strip_suffix('h') {
                h.parse::<i64>().ok()
            } else {
                low.parse::<i64>().ok()
            }
        })
        .unwrap_or(72)
        .clamp(1, 24 * 30);

    match decisions::load_eval_rows(&state.work, hours, None).await {
        Ok(rows) => {
            let rep = decisions::compute_eval_report(&rows, hours);
            decisions::format_telegram_eval_report(
                &rep,
                state.decisions.mode(),
                state.decisions.jev_configured(),
                state.decisions.openai_configured(),
            )
        }
        Err(e) => {
            tracing::warn!(error = %e, "loading decision eval report for telegram");
            "Could not load calibration report right now — try again in a moment.".to_string()
        }
    }
}

fn detect_secondary_coin(text: &str, primary: &str) -> Option<String> {
    for raw in text.split_whitespace() {
        if let Some(after_dollar) = raw.strip_prefix('$') {
            let sym = after_dollar
                .trim_matches(|c: char| !c.is_ascii_alphanumeric())
                .to_ascii_uppercase();
            let resolved = known_coin_alias(&sym).map(str::to_string).or_else(|| {
                (valid_coin(&sym) && sym.chars().any(|c| c.is_ascii_alphabetic())).then_some(sym)
            });
            if let Some(c) = resolved {
                if !c.eq_ignore_ascii_case(primary) {
                    return Some(c);
                }
            }
            continue;
        }
        let cleaned = raw
            .trim_matches(|c: char| !c.is_ascii_alphanumeric())
            .to_ascii_uppercase();
        if let Some(known) = known_coin_alias(&cleaned) {
            if !known.eq_ignore_ascii_case(primary) {
                return Some(known.to_string());
            }
        }
    }
    None
}

fn wants_visual_check(q_low: &str) -> bool {
    const HINTS: [&str; 8] = [
        "heatmap",
        "liquidity wall",
        "sweep",
        "reclaim",
        "chart structure",
        "visual",
        "orderbook band",
        "resting wall",
    ];
    HINTS.iter().any(|h| q_low.contains(h))
}

fn choose_routed_hint(state: &AppState, route: Option<&ChatRoute>) -> Option<LlmProvider> {
    if let Some(r) = route {
        if r.intent == "quick_snapshot"
            && r.complexity < 0.7
            && state.llm.get(LlmProvider::Venice).is_some()
        {
            return Some(LlmProvider::Venice);
        }
    }
    None
}

async fn maybe_run_visual_check_with_png(
    state: &AppState,
    coin: &str,
    brief: &Value,
    brief_md: &str,
) -> Option<(VisualVerdict, Vec<u8>)> {
    if !state.decisions.openai_configured() || crate::heatmap::market_for_coin(coin).is_none() {
        return None;
    }
    let (png, cols) = heatmap_vision::build_coin_heatmap_png(state, coin, brief, 180).await?;
    let v = state.decisions.verify_heatmap_visual(brief_md, &png, cols).await?;
    Some((v, png))
}

async fn maybe_run_visual_check(
    state: &AppState,
    coin: &str,
    brief: &Value,
    brief_md: &str,
) -> Option<VisualVerdict> {
    maybe_run_visual_check_with_png(state, coin, brief, brief_md)
        .await
        .map(|(v, _)| v)
}

fn fmt_signed_money(v: f64) -> String {
    if v >= 0.0 {
        format!("+${v:.2}")
    } else {
        format!("-${:.2}", v.abs())
    }
}

pub fn format_telegram_mm(v: &Value) -> String {
    let on = v["on"].as_bool().unwrap_or(false);
    let hours = v["hours"].as_i64().unwrap_or(24);
    let eq = v["equityUsd"].as_f64().unwrap_or(10_000.0);
    let refresh_ms = v["refreshMs"].as_i64().unwrap_or(500);
    let mut lines = vec![format!(
        "⚖️ Market Maker ({} · {hours}h · eq ${eq:.0} · {refresh_ms}ms)",
        if on { "paper" } else { "off" }
    )];
    let strats = v["strategies"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    let bots = v["bots"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    for s in strats {
        let name = s["strategy"].as_str().unwrap_or("?");
        let pnl = s["pnl"].as_f64().unwrap_or(0.0);
        let zf = s["zeroFeePnl"].as_f64().unwrap_or(pnl);
        let day = s["dayPnl"].as_f64().unwrap_or(0.0);
        let bd = s["betaDeltaUsd"].as_f64().unwrap_or(0.0);
        let rs = s["riskState"].as_str().unwrap_or("normal");
        let fills = s["fills"].as_u64().unwrap_or(0);
        let vw_edge = s["vwEdgeBps"].as_f64();
        let be = s["breakevenFeeBps"].as_f64();
        let w = &s["window"];
        let mo = |k: &str| {
            w["markoutBps"][k]
                .as_f64()
                .map_or_else(|| "–".to_string(), |x| format!("{x:+.1}"))
        };
        let mut line = format!(
            "• {name}: {} [0-fee {}] · day {} · {rs} · βΔ {}",
            fmt_signed_money(pnl),
            fmt_signed_money(zf),
            fmt_signed_money(day),
            fmt_signed_money(bd),
        );
        if let Some(e) = vw_edge {
            line.push_str(&format!(" · edge {e:.1}bp"));
        }
        if let Some(b) = be {
            line.push_str(&format!(" · BE {b:+.1}bp"));
        }
        line.push_str(&format!(
            " · {fills} fills · mo {}/{}/{}bp",
            mo("1s"),
            mo("10s"),
            mo("60s")
        ));
        lines.push(line);
        let pos_parts: Vec<String> = bots
            .iter()
            .filter(|b| b["strategy"].as_str() == Some(name))
            .filter_map(|b| {
                let sym = b["symbol"].as_str()?.trim_end_matches("USDT");
                let pos = b["posUsd"].as_f64().unwrap_or(0.0);
                let hb = b["halfBps"].as_f64().unwrap_or(0.0);
                Some(format!("{sym} {} ({hb:.1}bp)", fmt_signed_money(pos)))
            })
            .collect();
        if !pos_parts.is_empty() {
            lines.push(format!("  {}", pos_parts.join(" · ")));
        }
    }
    if let Some(list) = v["soakScorecard"]["strategies"].as_array()
        && !list.is_empty()
    {
        let req = v["soakScorecard"]["requiredDays"].as_u64().unwrap_or(5);
        let gate_bp = v["soakScorecard"]["gateMo60sBps"].as_f64().unwrap_or(2.5);
        let parts: Vec<String> = list
            .iter()
            .map(|s| {
                let name = s["strategy"].as_str().unwrap_or("?");
                let pass = s["passingDays"].as_u64().unwrap_or(0);
                let active = s["activeDays"].as_u64().unwrap_or(0);
                let verdict = s["verdict"].as_str().unwrap_or("SOAKING");
                let ltr = s["alpha60sLighterAdv7dUsd"].as_f64().unwrap_or(0.0);
                format!("{name} {pass}/{active}d {verdict} (Ltr {})", fmt_signed_money(ltr))
            })
            .collect();
        lines.push(format!("🎯 7d Gate (≥{req}/7d MO60>{gate_bp:.1}bp): {}", parts.join(" · ")));
    }
    if strats.is_empty() {
        lines.push("No market-maker strategies loaded.".into());
    }
    lines.join("\n")
}

pub fn format_telegram_ai(v: &Value, hours: i64) -> String {
    let st = &v["status"];
    let mode = st["mode"].as_str().unwrap_or("off");
    let live_budget = st["aiLiveBudget"].as_bool().unwrap_or(false);
    let tag = if mode != "off" && !live_budget {
        format!("{mode} · shadow_ai_probation")
    } else {
        mode.to_string()
    };
    let picks = &v["picks"];
    let n = |k: &str| picks[k]["count"].as_u64().unwrap_or(0);
    let mut lines = vec![
        format!("🤖 AI Paper Trader ({tag} · {hours}h)"),
        format!("Picks: {} long · {} short · {} skip", n("long"), n("short"), n("skip")),
    ];
    if let Some(rep) = v["reports"].get("ai").filter(|r| r.is_object()) {
        let closed = rep["closedCount"].as_u64().unwrap_or(0);
        let open = rep["openCount"].as_u64().unwrap_or(0);
        let wr = rep["winRate"].as_f64().map_or_else(|| "–".into(), |x| format!("{:.0}%", x * 100.0));
        let total_r = rep["totalR"].as_f64().unwrap_or(0.0);
        lines.push(format!("Scorecard: {closed} closed ({open} open) · WR {wr} · Net {total_r:+.2}R"));
    }
    if let Some(both) = v["leans"]["models"].get("both").filter(|m| m.is_object()) {
        let a = &both["all"];
        let c = a["count"].as_u64().unwrap_or(0);
        let h1 = a["hitRate1h"].as_f64().map_or_else(|| "–".into(), |x| format!("{:.0}%", x * 100.0));
        let h4 = a["hitRate4h"].as_f64().map_or_else(|| "–".into(), |x| format!("{:.0}%", x * 100.0));
        let avg4 = a["avgRet4hPct"].as_f64().map_or_else(|| "–".into(), |x| format!("{x:+.2}%"));
        lines.push(format!("Both-lean consensus: {c} leans · 1h {h1} · 4h {h4} (avg {avg4})"));
    }
    if let Some(open) = v["open"].as_array().filter(|a| !a.is_empty()) {
        lines.push(format!("Open AI trades ({}):", open.len()));
        for t in open.iter().take(5) {
            let coin = t["coin"].as_str().unwrap_or("?");
            let side = t["side"].as_str().unwrap_or("?").to_uppercase();
            let entry = t["entryPrice"].as_f64().map_or_else(|| "?".into(), fmt_alert_price);
            let stop = t["stopPrice"].as_f64().map_or_else(|| "?".into(), fmt_alert_price);
            let tp = t["target2r"].as_f64().map_or_else(|| "?".into(), fmt_alert_price);
            lines.push(format!("• {coin} {side} @ {entry} (stop {stop} · 2R {tp})"));
        }
    }
    lines.join("\n")
}

async fn handle_telegram_mm(state: &AppState, args: &str) -> String {
    let mut hours: i64 = 24;
    for raw in args.split_whitespace() {
        let low = raw.to_ascii_lowercase();
        if let Some(d) = low.strip_suffix('d').and_then(|s| s.parse::<i64>().ok()) {
            hours = d * 24;
        } else if let Some(h) = low.strip_suffix('h').and_then(|s| s.parse::<i64>().ok()) {
            hours = h;
        }
    }
    let hours = hours.clamp(1, 24 * 90);
    let q = crate::market_maker::MmQuery { hours: Some(hours) };
    match crate::market_maker::get_market_maker(
        axum::extract::State(state.clone()),
        axum::http::HeaderMap::new(),
        axum::extract::Query(q),
    )
    .await
    {
        Ok(axum::Json(v)) => format_telegram_mm(&v),
        Err(e) => format!("Could not load Market Maker scorecard: {}", e.1),
    }
}

async fn handle_telegram_ai(state: &AppState, default_coin: &str, args: &str) -> String {
    let parts: Vec<&str> = args.split_whitespace().collect();
    if parts.first().is_some_and(|p| p.eq_ignore_ascii_case("sheet")) {
        let raw_coin = parts.get(1).copied().unwrap_or(default_coin);
        let sym = raw_coin.trim_start_matches('$').to_ascii_uppercase();
        let coin = known_coin_alias(&sym).map_or(sym, str::to_string);
        if !valid_coin(&coin) {
            return "Invalid coin. Example: /ai sheet BTC".to_string();
        }
        let q = crate::ai_trader::AiQuery { hours: None, coin: Some(coin.clone()), limit: None };
        return match crate::ai_trader::get_sheet(
            axum::extract::State(state.clone()),
            axum::http::HeaderMap::new(),
            axum::extract::Query(q),
        )
        .await
        {
            Ok(axum::Json(v)) => v["sheet"].as_str().unwrap_or("No sheet available.").to_string(),
            Err(e) => format!("Could not load AI signal sheet: {}", e.1),
        };
    }
    let mut hours: i64 = 168;
    let mut coin: Option<String> = None;
    for raw in &parts {
        let low = raw.to_ascii_lowercase();
        if let Some(d) = low.strip_suffix('d').and_then(|s| s.parse::<i64>().ok()) {
            hours = d * 24;
            continue;
        }
        if let Some(h) = low.strip_suffix('h').and_then(|s| s.parse::<i64>().ok()) {
            hours = h;
            continue;
        }
        let sym = raw.trim_start_matches('$').to_ascii_uppercase();
        let resolved = known_coin_alias(&sym).map_or(sym, str::to_string);
        if valid_coin(&resolved) {
            coin = Some(resolved);
        }
    }
    let hours = hours.clamp(1, 24 * 90);
    let q = crate::ai_trader::AiQuery { hours: Some(hours), coin, limit: Some(10) };
    match crate::ai_trader::get_ai_trader(
        axum::extract::State(state.clone()),
        axum::http::HeaderMap::new(),
        axum::extract::Query(q),
    )
    .await
    {
        Ok(axum::Json(v)) => format_telegram_ai(&v, hours),
        Err(e) => format!("Could not load AI Trader status: {}", e.1),
    }
}

async fn handle_telegram_paper(state: &AppState, args: &str) -> String {
    let mut hours: i64 = 168;
    let mut coin: Option<String> = None;
    for raw in args.split_whitespace() {
        let low = raw.to_ascii_lowercase();
        if let Some(d) = low.strip_suffix('d').and_then(|s| s.parse::<i64>().ok()) {
            hours = d * 24;
            continue;
        }
        if let Some(h) = low.strip_suffix('h').and_then(|s| s.parse::<i64>().ok()) {
            hours = h;
            continue;
        }
        let sym = raw.trim_start_matches('$').to_ascii_uppercase();
        let resolved = known_coin_alias(&sym).map_or(sym, str::to_string);
        if valid_coin(&resolved) {
            coin = Some(resolved);
        }
    }
    let hours = hours.clamp(1, 24 * 90);
    match crate::paper_trades::load_paper_trades(&state.work, hours, coin.as_deref()).await {
        Ok(rows) => {
            let rep = crate::paper_trades::compute_paper_report(&rows, hours);
            crate::paper_trades::format_telegram_paper_report(&rep, &rows)
        }
        Err(e) => {
            tracing::warn!(error = %e, "loading paper trade report for telegram");
            "Could not load paper-trade tracker right now — try again in a moment.".to_string()
        }
    }
}

async fn handle_telegram_visual(state: &AppState, chat_id: i64, default_coin: &str, args: &str) -> String {
    let tg_key = format!("tg:{chat_id}");
    if !state.limits.take(AI_ASK, &tg_key) || !state.limits.take(AI_GLOBAL, "global") {
        return "Rate limit reached — wait a few seconds and try again.".to_string();
    }
    if !state.decisions.openai_configured() {
        return "TRADOOR_OPENAI_API_KEY is required for multimodal heatmap verification.".to_string();
    }
    let (coin, _) = parse_coin_and_window_args(args, default_coin);
    if !valid_coin(&coin) {
        return "Invalid coin symbol. Example: /visual BTC".to_string();
    }
    if crate::heatmap::market_for_coin(&coin).is_none() {
        return format!("3-hour orderbook heatmap vision is currently recorded for BTC, ETH, and SOL (requested: {coin}).");
    }
    state.confluence_alerts.tg_chat_update(chat_id, |c| c.last_coin = coin.clone());
    let brief = build_coin_brief(state, &coin, 15, true).await;
    let brief_md = render_brief_markdown(&brief);
    let Some((png, cols)) = heatmap_vision::build_coin_heatmap_png(state, &coin, &brief, 180).await else {
        return format!("Not enough heatmap history recorded for {coin} yet — try again in a few minutes.");
    };
    let Some(v) = state.decisions.verify_heatmap_visual(&brief_md, &png, cols).await else {
        return format!("Multimodal visual check failed for {coin} — check server logs.");
    };
    let conf = &brief["confluence"];
    let bias = conf["bias"].as_str().unwrap_or("neutral");
    let score = conf["score"].as_i64().unwrap_or(0);
    let px = brief["price"].as_f64().map_or_else(|| "n/a".into(), fmt_alert_price);
    let caption = format!(
        "3h Heatmap Visual Check — {coin} (Mark {px})\n\
         Deterministic: {} ({score:+})\n\n\
         {}\n\
         • Regime: {} ({:.0}%)\n\
         • Structure Alignment: {:.2} / 4.0\n\
         • Liquidity Sweep & Reclaim: {:.0}%\n\
         • Clean Asymmetric Setup: {:.0}%\n\
         • Analyzed {cols} 1m heatmap bars ({} KB PNG) in {}ms via {}",
        bias.to_uppercase(),
        decisions::format_visual_line(&v),
        decisions::humanize_archetype(&v.visual_regime),
        v.visual_regime_p * 100.0,
        v.structure_alignment,
        v.liquidity_sweep_detected * 100.0,
        v.clean_visual_setup * 100.0,
        (png.len() + 512) / 1024,
        v.latency_ms,
        v.model,
    );
    if let Some(tg) = &state.telegram {
        let fname = format!("{}_heatmap_3h.png", coin.to_ascii_lowercase());
        match tg.send_photo(chat_id, &fname, &png, &caption).await {
            Ok(_) => return String::new(),
            Err(e) => tracing::warn!(chat = chat_id, coin = %coin, error = %e, "telegram /visual photo upload failed; falling back to text"),
        }
    }
    caption
}

/// Operator allowlist for high-privilege Telegram commands (`/kill`, `/shield`, `/policy`).
/// Parsed from `TRADOOR_ADMIN_TELEGRAM_CHAT_IDS` (comma-separated integer chat IDs); fails closed when unset.
fn format_telegram_mm_kill(res: &Value) -> String {
    let venue = res["venue"].as_str().unwrap_or("binance");
    let mode = res["mode"].as_str().unwrap_or("off");
    let reason = res["reason"].as_str().unwrap_or("manual");
    let cancel_detail = if venue == "lighter" {
        if res["lighterCancelAllSent"].as_bool() == Some(true) {
            "Lighter cancelAll (all markets) accepted".to_string()
        } else {
            "Lighter cancelAll dispatched (check signer/venue status)".to_string()
        }
    } else {
        let syms = res["canceledSymbols"].as_u64().unwrap_or(0);
        format!("Binance allOpenOrders canceled on {syms} symbol(s)")
    };
    format!(
        "🛑 Market Maker Kill Switch ENGAGED\nVenue: {venue} ({mode}) · Reason: {reason}\nAll passive quoting halted · {cancel_detail}."
    )
}

fn is_admin_telegram_chat(chat_id: i64) -> bool {
    std::env::var("TRADOOR_ADMIN_TELEGRAM_CHAT_IDS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .filter_map(|s| s.trim().parse::<i64>().ok())
                .any(|id| id == chat_id)
        })
        .unwrap_or(false)
}

/// Handle an interactive message or slash command from a linked Telegram chat.
pub async fn handle_telegram_chat(
    state: &AppState,
    chat_id: i64,
    is_private: bool,
    owner: &str,
    raw_text: &str,
) -> String {
    let text = raw_text.trim();
    if text.is_empty() {
        return telegram_help_text(state, state.confluence_alerts.tg_chat_snapshot(chat_id).provider);
    }

    if let Some((cmd, args)) = parse_command(text) {
        let snap = state.confluence_alerts.tg_chat_snapshot(chat_id);
        return match cmd.as_str() {
            "/help" | "/start" => telegram_help_text(state, snap.provider),
            "/clear" | "/reset" => {
                state.confluence_alerts.clear_telegram_chat(chat_id);
                "Cleared AI conversation history for this chat.".to_string()
            }
            "/model" | "/provider" => handle_telegram_model(state, chat_id, args),
            "/watch" | "/watches" => handle_telegram_watch(state, owner, args).await,
            "/follow" | "/following" => crate::whale_wallet_watch::handle_telegram_follow(state, owner, args).await,
            "/unfollow" => crate::whale_wallet_watch::handle_telegram_unfollow(state, owner, args).await,
            "/smart" | "/leaderboard" => crate::whale_wallet_watch::handle_telegram_smart(state, args),
            "/cohorts" | "/cohort" => crate::whale_wallet_watch::handle_telegram_cohorts(state, args),
            "/flips" | "/consensus" => handle_telegram_flips(state, args).await,
            "/dex" => crate::whale_dex_intel::handle_telegram_dex(state, owner, args).await,
            "/shadow" | "/shadows" => crate::whale_wallet_shadow::handle_telegram_shadow(state, owner, args).await,
            "/demote" => crate::whale_wallet_shadow::handle_telegram_demote(state, owner, args).await,
            "/regime" => handle_telegram_regime(state, args).await,
            "/shield" => {
                if !is_private || !is_admin_telegram_chat(chat_id) {
                    return "🔒 /shield is restricted to private operator chats listed in TRADOOR_ADMIN_TELEGRAM_CHAT_IDS.".into();
                }
                handle_telegram_shield(state)
            }
            "/policy" | "/rules" => {
                if !is_private || !is_admin_telegram_chat(chat_id) {
                    return "🔒 /policy is restricted to private operator chats listed in TRADOOR_ADMIN_TELEGRAM_CHAT_IDS.".into();
                }
                crate::trading_policy::render_plain_english(&state.trading_policy.policy)
            }
            "/review" | "/nightshift" => handle_telegram_review(state, owner, args).await,
            "/eval" | "/decisions" | "/stats" => handle_telegram_eval(state, chat_id, &snap.last_coin, args).await,
            "/paper" | "/pnl" => handle_telegram_paper(state, args).await,
            "/mm" | "/marketmaker" => handle_telegram_mm(state, args).await,
            "/ai" | "/aitrader" => handle_telegram_ai(state, &snap.last_coin, args).await,
            "/news" => crate::news::telegram_news(state, args).await,
            "/digest" | "/daily" => crate::daily_report::build_for_owner(state, Some(owner)).await,
            "/visual" | "/heatmap" => handle_telegram_visual(state, chat_id, &snap.last_coin, args).await,
            "/mm_kill" | "/mmkill" => {
                if !is_private || !is_admin_telegram_chat(chat_id) {
                    return "🔒 /mm_kill is restricted to private operator chats listed in TRADOOR_ADMIN_TELEGRAM_CHAT_IDS (or call POST /api/market-maker/exec/kill with your admin bearer token).".into();
                }
                let trimmed_args = args.trim();
                let reason = if trimmed_args.is_empty() {
                    format!("telegram_chat_{chat_id}")
                } else {
                    format!("telegram: {trimmed_args}")
                };
                let res = state.mm_exec.kill(&reason).await;
                format_telegram_mm_kill(&res)
            }
            "/kill" | "/killswitch" => {
                if !is_private || !is_admin_telegram_chat(chat_id) {
                    return "🔒 /kill is restricted to private operator chats listed in TRADOOR_ADMIN_TELEGRAM_CHAT_IDS (or call POST /api/live-exec/kill with your admin bearer token).".into();
                }
                let mut words = args.split_whitespace();
                let first = words.next().unwrap_or("");
                let flatten = first.eq_ignore_ascii_case("flatten");
                let rest: String = if flatten {
                    words.collect::<Vec<_>>().join(" ")
                } else {
                    args.trim().to_string()
                };
                let reason = if rest.is_empty() {
                    format!("telegram_chat_{chat_id}")
                } else {
                    format!("telegram: {rest}")
                };
                let res = state.live_exec.engage_kill_switch(&reason);
                let exec = state.live_exec.clone();
                let mm_armed = state.mm_exec.is_armed();
                let mm_exec = state.mm_exec.clone();
                let mm_reason = reason.clone();
                tokio::spawn(async move {
                    if mm_armed {
                        let _ = mm_exec.kill(&mm_reason).await;
                    }
                    if flatten {
                        exec.flatten_tracked_positions_best_effort().await;
                        exec.cancel_open_orders_best_effort(false).await;
                    } else {
                        exec.cancel_open_orders_best_effort(true).await;
                    }
                });
                format!(
                    "🛑 Live Execution Kill Switch ENGAGED\nMode: {} · Reason: {}\nAll new orders halted; {}.{}",
                    res["mode"].as_str().unwrap_or("off"),
                    res["reason"].as_str().unwrap_or(&reason),
                    if flatten {
                        "tracked positions flatten + full open-order cancel dispatched"
                    } else {
                        "non-stop entry orders cancelled (resting protective stops preserved; use /kill flatten to close tracked positions)"
                    },
                    if mm_armed { "\nMaker execution (Phase 4) also halted + cancel-all dispatched." } else { "" },
                )
            }
            "/scan" => {
                let w_min = args
                    .split_whitespace()
                    .find_map(parse_window_min)
                    .unwrap_or(15);
                let scan = build_confluence_scan(state, w_min).await;
                format_telegram_scan_with_tags(&scan, Some(&state.decisions))
            }
            "/brief" => {
                let (coin, w_min) = parse_coin_and_window_args(args, &snap.last_coin);
                if !valid_coin(&coin) {
                    return "Invalid coin symbol. Example: /brief BTC 15m".to_string();
                }
                state.confluence_alerts.tg_chat_update(chat_id, |c| c.last_coin = coin.clone());
                let brief = build_coin_brief(state, &coin, w_min, true).await;
                format_telegram_brief(&brief)
            }
            "/levels" => {
                let (coin, _) = parse_coin_and_window_args(args, &snap.last_coin);
                if !valid_coin(&coin) {
                    return "Invalid coin symbol. Example: /levels BTC".to_string();
                }
                state.confluence_alerts.tg_chat_update(chat_id, |c| c.last_coin = coin.clone());
                let brief = build_coin_brief(state, &coin, 15, false).await;
                format_telegram_levels(&brief)
            }
            _ => format!("Unknown command '{cmd}'. Send /help to see available commands, or ask a question in plain text."),
        };
    }

    // Freeform AI Q&A — rate-limited per chat + global ceiling.
    let tg_key = format!("tg:{chat_id}");
    if !state.limits.take(AI_ASK, &tg_key) || !state.limits.take(AI_GLOBAL, "global") {
        return "Rate limit reached — wait a few seconds and try again (or use instant commands like /brief, /scan, /levels).".to_string();
    }

    let question: String = text.chars().take(MAX_QUESTION_CHARS).collect();
    let snap = state.confluence_alerts.tg_chat_snapshot(chat_id);
    let (coin, w_min) = detect_coin_and_window(&question, &snap.last_coin);
    let secondary_coin = detect_secondary_coin(&question, &coin);
    state.confluence_alerts.tg_chat_update(chat_id, |c| c.last_coin = coin.clone());

    let (brief, chat_route) = tokio::join!(
        build_coin_brief(state, &coin, w_min, true),
        state.decisions.route_chat(&question, &coin),
    );
    let brief_md = render_brief_markdown(&brief);
    let conf = &brief["confluence"];
    let bias = conf["bias"].as_str().unwrap_or("neutral");
    let score = conf["score"].as_i64().unwrap_or(0);
    let anomalies = conf["anomalyCount"].as_u64().unwrap_or(0);

    if !state.llm.is_configured() {
        return format!(
            "{}\n\n(No LLM API key is configured on this server yet — showing live deterministic brief.)",
            format_telegram_brief(&brief)
        );
    }

    let mut context_block = brief_md.clone();
    if let Some(ref sec) = secondary_coin {
        let sec_brief = build_coin_brief(state, sec, w_min, true).await;
        context_block.push_str("\n---\n");
        context_block.push_str(&render_brief_markdown(&sec_brief));
    }

    let q_low = question.to_ascii_lowercase();
    let want_scan = chat_route
        .as_ref()
        .is_some_and(|r| r.needs_scan >= 0.55 || r.intent == "multi_coin_compare")
        || wants_multi_coin_scan(&q_low);
    let want_visual = chat_route.as_ref().is_some_and(|r| r.needs_visual >= 0.55)
        || wants_visual_check(&q_low);

    let visual = if want_visual {
        maybe_run_visual_check(state, &coin, &brief, &brief_md).await
    } else {
        None
    };
    if let Some(ref v) = visual {
        context_block.push_str(&decisions::format_visual_context_markdown(v));
    }

    if want_scan {
        let scan = build_confluence_scan(state, w_min).await;
        if let Some(arr) = scan["coins"].as_array() {
            context_block.push_str("\n## Multi-Coin Confluence Scan\n");
            for row in arr.iter().take(10) {
                context_block.push_str(&format!(
                    "- **{}**: `{}` (score `{:+}`, `{}` signals, regime `{}`)\n",
                    row["coin"].as_str().unwrap_or("?"),
                    row["bias"].as_str().unwrap_or("neutral").to_uppercase(),
                    row["score"].as_i64().unwrap_or(0),
                    row["anomalyCount"].as_u64().unwrap_or(0),
                    row["regime"].as_str().unwrap_or("mixed"),
                ));
            }
        }
    }

    let mut turns = snap.history;
    turns.push(ChatTurn {
        role: "user".into(),
        content: format!("Live WhaleTape Context:\n{context_block}\n\nTrader Question: {question}"),
    });

    let explicit = snap.provider.filter(|p| state.llm.get(*p).is_some());
    let llm_res = if explicit.is_some() {
        state.llm.complete(explicit, TELEGRAM_LLM_SYSTEM, &turns, 750).await
    } else {
        let hint = choose_routed_hint(state, chat_route.as_ref());
        state.llm.complete_with_hint(hint, TELEGRAM_LLM_SYSTEM, &turns, 750).await
    };
    match llm_res {
        Ok((_, used_model, answer)) => {
            let trimmed_ans = answer.trim().to_string();
            state.confluence_alerts.tg_chat_update(chat_id, |c| {
                c.history.push(ChatTurn {
                    role: "user".into(),
                    content: question.chars().take(MAX_TURN_CHARS).collect(),
                });
                c.history.push(ChatTurn {
                    role: "assistant".into(),
                    content: trimmed_ans.chars().take(MAX_TURN_CHARS).collect(),
                });
                if c.history.len() > MAX_TG_HISTORY_TURNS {
                    let drop_n = c.history.len() - MAX_TG_HISTORY_TURNS;
                    c.history.drain(..drop_n);
                }
            });
            let mut tags = Vec::new();
            if let Some(ref sec) = secondary_coin {
                tags.push(format!("+{sec}"));
            }
            if let Some(ref r) = chat_route {
                tags.push(format!("{} {}ms", r.intent.replace('_', " "), r.latency_ms));
            }
            if visual.is_some() {
                tags.push("3h heatmap".to_string());
            }
            let tag_str = if tags.is_empty() {
                String::new()
            } else {
                format!(" · [{}]", tags.join(", "))
            };
            format!(
                "{trimmed_ans}\n\n— {coin} {w_min}m · {} ({score:+}, {anomalies} sig) · {used_model}{tag_str}",
                bias.to_uppercase()
            )
        }
        Err(e) => {
            tracing::warn!(chat = chat_id, coin = %coin, error = %e, "telegram AI chat failed");
            format!(
                "AI provider error — falling back to live {coin} brief:\n\n{}",
                format_telegram_brief(&brief)
            )
        }
    }
}

fn parse_coin_and_window_args(args: &str, default_coin: &str) -> (String, i64) {
    let mut coin: Option<String> = None;
    let mut w_min: Option<i64> = None;
    for tok in args.split_whitespace() {
        if w_min.is_none() {
            if let Some(w) = parse_window_min(tok) {
                w_min = Some(w);
                continue;
            }
        }
        if coin.is_none() {
            let sym = tok
                .trim_start_matches('$')
                .trim_matches(|c: char| !c.is_ascii_alphanumeric())
                .to_ascii_uppercase();
            if !sym.is_empty() {
                coin = Some(known_coin_alias(&sym).map_or(sym, str::to_string));
            }
        }
    }
    (
        coin.unwrap_or_else(|| default_coin.to_string()),
        w_min.unwrap_or(15),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_alert_reads_back() {
        let rec = ConfluenceAlertRecord {
            id: "conf:BTC:1".into(),
            at: 1,
            coin: "BTC".into(),
            price: Some(100.0),
            bias: "bullish".into(),
            score: 4,
            raw_score: Some(3),
            news: Some(crate::news::AlertNews {
                line: "l".into(),
                headline: "h".into(),
                direction: "bullish".into(),
                story_score: Some(50),
                agrees: Some(true),
                score_adj: 1,
            }),
            anomaly_count: 2,
            bullish_factors: vec!["a".into()],
            bearish_factors: vec![],
            ai_summary: None,
            decision: Some(json!({ "x": 1 })),
            visual: None,
            delivered_owners: 1,
        };
        let back: ConfluenceAlertRecord = serde_json::from_value(serde_json::to_value(&rec).unwrap()).unwrap();
        assert_eq!(back.raw_score, Some(3));
        assert_eq!(back.news.and_then(|n| n.agrees), Some(true));
        assert_eq!(back.decision, Some(json!({ "x": 1 })));
        // Older rows without the optional fields still read.
        let old: ConfluenceAlertRecord = serde_json::from_value(json!({
            "id": "i", "at": 2, "coin": "ETH", "bias": "bearish", "score": -3, "anomalyCount": 1,
            "bullishFactors": [], "bearishFactors": [], "deliveredOwners": 0
        }))
        .unwrap();
        assert!(old.news.is_none() && old.price.is_none());
    }

    #[test]
    fn confluence_gate_enforces_cooldown_and_allows_flip_or_conviction_jump() {
        let cd = 15 * 60_000;
        let t0 = 1_700_000_000_000;
        // Neutral / weak signal does not fire.
        assert!(!should_fire_confluence("neutral", 1, 1, None, t0, cd));
        assert!(!should_fire_confluence("neutral", 1, 2, None, t0, cd));
        // Strong bullish or conflicted with >= 2 signals fires.
        assert!(should_fire_confluence("bullish", 3, 2, None, t0, cd));
        assert!(should_fire_confluence("conflicted", 0, 4, None, t0, cd));

        let prev = CooldownEntry { at: t0, bias: "bullish".into(), score: 3 };
        // Inside cooldown with same bias/score -> suppressed.
        assert!(!should_fire_confluence("bullish", 4, 3, Some(&prev), t0 + 5 * 60_000, cd));
        // Inside cooldown with sharp conviction jump (+3) -> bypasses cooldown!
        assert!(should_fire_confluence("bullish", 6, 4, Some(&prev), t0 + 5 * 60_000, cd));
        // Inside cooldown with directional flip (bullish -> bearish) -> bypasses cooldown!
        assert!(should_fire_confluence("bearish", -3, 2, Some(&prev), t0 + 5 * 60_000, cd));
        // Past cooldown -> fires again.
        assert!(should_fire_confluence("bullish", 3, 2, Some(&prev), t0 + 16 * 60_000, cd));
    }

    #[test]
    fn formats_alert_text_and_sanitizes_chat_history() {
        let txt = format_confluence_alert_text(
            "BTC",
            Some(51_250.5),
            "bullish",
            5,
            3,
            &["Active TWAP buy on coinbase-spot".into()],
            &[],
            Some("System-1: Spot Led Breakout · BULLISH (82% alert · 15% trap · 3.4/4) [2/2 Consensus]"),
            Some("• Spot buyers in control.\n• Short squeeze risk above 52k.\n• Invalidation below 50,800."),
            1_700_000_000_000,
            0,
            true,
        );
        assert!(txt.starts_with("[TEST] 🟢 WhaleTape Confluence — BTC · BULLISH (+5, 3 signals)"));
        assert!(txt.contains("51,250.50"));
        assert!(txt.contains("System-1: Spot Led Breakout"));
        assert!(txt.contains("AI Read:"));

        let raw: Vec<ChatTurn> = (0..12)
            .map(|i| ChatTurn { role: if i % 2 == 0 { "user" } else { "assistant" }.into(), content: format!("msg {i}") })
            .collect();
        let clean = sanitize_history(&raw);
        assert_eq!(clean.len(), MAX_HISTORY_TURNS);
        assert_eq!(clean[0].content, "msg 4");
    }

    #[test]
    fn telegram_command_coin_window_and_threshold_parsing() {
        assert_eq!(
            parse_command("/brief@marketintelligenceos_bot ETH 1h"),
            Some(("/brief".to_string(), "ETH 1h"))
        );
        assert_eq!(parse_command("/SCAN"), Some(("/scan".to_string(), "")));
        assert_eq!(parse_command("what is BTC doing?"), None);

        assert_eq!(detect_coin_and_window("what is ethereum doing on 4h?", "BTC"), ("ETH".into(), 240));
        assert_eq!(detect_coin_and_window("check $HYPE 1h squeeze risk", "BTC"), ("HYPE".into(), 60));
        assert_eq!(detect_coin_and_window("is there a short squeeze right now?", "SOL"), ("SOL".into(), 15));
        assert_eq!(detect_coin_and_window("check $CUSTOMCOIN 30m", "BTC"), ("CUSTOMCOIN".into(), 30));
        assert_eq!(detect_secondary_coin("compare ETH and SOL 1h", "ETH"), Some("SOL".into()));
        assert_eq!(detect_secondary_coin("what is BTC doing?", "BTC"), None);
        assert!(wants_visual_check("did btc sweep the heatmap liquidity wall?"));
        assert!(!wants_visual_check("what is funding rate on eth?"));

        assert_eq!(parse_watch_threshold("250k"), Some(250_000.0));
        assert_eq!(parse_watch_threshold("$1.5M"), Some(1_500_000.0));
        assert_eq!(parse_watch_threshold("100,000"), Some(100_000.0));
        assert_eq!(parse_watch_threshold("50k"), None, "below $100k floor");
        assert_eq!(parse_watch_threshold("abc"), None);
    }

    #[test]
    fn splits_long_telegram_messages_cleanly_at_boundaries() {
        let para = "Line with unicode 🟢 BTC 68,500.00\n".repeat(12);
        let long = format!("{para}\n\n{para}\n\n{para}");
        let chunks = split_telegram_chunks(&long, 300);
        assert!(chunks.len() >= 3);
        for c in &chunks {
            assert!(c.len() <= 300);
            assert!(!c.is_empty());
        }
        assert_eq!(split_telegram_chunks("short msg", 3500), vec!["short msg"]);
    }

    #[test]
    fn formats_telegram_brief_scan_and_levels() {
        let brief = json!({
            "coin": "BTC",
            "windowMin": 15,
            "price": 68500.25,
            "confluence": {
                "bias": "bullish",
                "score": 4,
                "anomalyCount": 3,
                "bullishFactors": ["Whale Spot CVD anomaly (+2.5σ)"],
                "bearishFactors": [],
                "keyLevels": [
                    { "price": 68200.0, "side": "buy", "kind": "whale_buy_vwap", "usd": 12000000.0, "distancePct": -0.44, "label": "Session Whale Buy VWAP ($12M bought)" },
                    { "price": 69100.0, "side": "sell", "kind": "wall", "usd": 4500000.0, "distancePct": 0.88, "label": "Ask wall $4.5M" },
                    { "price": 70200.0, "side": "buy", "kind": "liq_cluster_short", "usd": 48000000.0, "distancePct": 2.48, "label": "Short Liq Magnet ($48.0M)" },
                    { "price": 68050.0, "side": "neutral", "kind": "oi_buildup_zone", "usd": 22000000.0, "distancePct": -0.66, "label": "24h OI Buildup zone (+$22.0M net)" }
                ]
            },
            "flow": {
                "tiers": {
                    "whaleSpot": { "netUsd": 2_400_000.0, "nonZeroZ": 2.5 },
                    "whalePerp": { "netUsd": -500_000.0, "nonZeroZ": -0.7 }
                },
                "whaleSharePct": 41.2,
                "whaleVwapSession": { "buyVwap": 68200.0, "sellVwap": 68800.0 }
            },
            "nlns": { "regime": "short_covering", "netOiChangeUsd": -1_800_000.0, "takerAttributedPct": 82.0 },
            "depth": { "bands": [{ "bandBp": 100.0, "imbalance": 0.22, "coverage": "reaches_bounds", "imbalancePctRank": 91.0 }] },
            "funding": { "rate8h": -0.00035, "annualizedPct": -38.3, "venues": 6, "regime": "crowded_short" },
            "liqMap": { "nearShort5pctUsd": 85_000_000.0, "nearLong5pctUsd": 21_000_000.0, "skew5pct": 0.60 },
            "slicers": [{ "venue": "coinbase-spot" }]
        });
        let b_txt = format_telegram_brief(&brief);
        assert!(b_txt.contains("🟢 BTC 15m Brief — BULLISH (+4, 3 signals)"));
        assert!(b_txt.contains("Whale Flow: Spot +$2.4M (+2.5σ)"));
        assert!(b_txt.contains("Session Whale VWAP: Buy 68,200.00 · Sell 68,800.00"));
        assert!(b_txt.contains("Funding (8h): -0.0350%"));
        assert!(b_txt.contains("Liq Map (±5%): Short $85.0M above"));
        assert!(b_txt.contains("Active TWAP Slicers: 1"));

        let l_txt = format_telegram_levels(&brief);
        assert!(l_txt.contains("BTC Structural Levels (Mark: 68,500.25)"));
        assert!(l_txt.contains("68,200.00 (-0.44%)"));
        assert!(l_txt.contains("🎯 70,200.00 (+2.48%)"));
        assert!(l_txt.contains("📊 68,050.00 (-0.66%)"));

        let scan = json!({
            "windowMin": 15,
            "coins": [{
                "coin": "BTC",
                "price": 68500.25,
                "bias": "bullish",
                "score": 4,
                "anomalyCount": 3,
                "regime": "short_covering",
                "activeSlicers": 1,
                "bullishFactors": ["Whale Spot CVD anomaly (+2.5σ)"],
                "bearishFactors": []
            }]
        });
        let s_txt = format_telegram_scan(&scan);
        assert!(s_txt.contains("WhaleTape Confluence Scan (15m)"));
        assert!(s_txt.contains("🟢 BTC · BULLISH (+4, 3 sig)"));
    }

    #[test]
    fn formats_telegram_mm_and_ai_commands() {
        let mm = json!({
            "on": true,
            "hours": 24,
            "equityUsd": 10000.0,
            "refreshMs": 500,
            "strategies": [{
                "strategy": "stoikov",
                "pnl": -12.5,
                "zeroFeePnl": 18.0,
                "startingBalanceUsd": 10000.0,
                "endingBalanceUsd": 9987.5,
                "dayPnl": -4.2,
                "betaDeltaUsd": 420.0,
                "riskState": "normal",
                "fills": 120,
                "volumeUsd": 80000.0,
                "vwEdgeBps": 4.2,
                "breakevenFeeBps": 2.25,
                "window": { "fills": 60, "markoutBps": { "1s": 0.4, "10s": 0.2, "60s": -0.3 } }
            }],
            "bots": [{ "strategy": "stoikov", "symbol": "BTCUSDT", "posUsd": 420.0, "halfBps": 7.5 }]
        });
        let mm_txt = format_telegram_mm(&mm);
        assert!(mm_txt.contains("Market Maker (paper · 24h"), "{mm_txt}");
        assert!(mm_txt.contains("stoikov"), "{mm_txt}");
        assert!(mm_txt.contains("+$18.00"), "{mm_txt}");
        assert!(mm_txt.contains("mo +0.4/+0.2/-0.3bp"), "{mm_txt}");

        let ai = json!({
            "status": { "mode": "paper", "aiLiveBudget": false, "coins": ["BTC", "ETH", "SOL"], "minP": 0.45, "everyMin": 60 },
            "picks": { "long": { "count": 5, "hitRate4h": 0.4 }, "short": { "count": 4, "hitRate4h": 0.5 }, "skip": { "count": 12 } },
            "leans": { "models": { "both": { "all": { "count": 15, "hitRate1h": 0.53, "hitRate4h": 0.6, "avgRet4hPct": 0.25 } } } },
            "reports": { "ai": { "closedCount": 10, "openCount": 1, "winRate": 0.4, "totalR": -1.2 } },
            "open": [{ "coin": "ETH", "side": "short", "entryPrice": 1460.0, "stopPrice": 1478.0, "target2r": 1424.0 }]
        });
        let ai_txt = format_telegram_ai(&ai, 168);
        assert!(ai_txt.contains("AI Paper Trader (paper · shadow_ai_probation"), "{ai_txt}");
        assert!(ai_txt.contains("5 long · 4 short · 12 skip"), "{ai_txt}");
        assert!(ai_txt.contains("ETH SHORT @ 1,460.00"), "{ai_txt}");
    }

    #[test]
    fn formats_smart_money_consensus_flip_alert_cleanly() {
        let flip = SmartMoneyConsensusFlip {
            at: 1_700_000_000_000,
            coin: "BTC".into(),
            direction: "long".into(),
            wallet_count: 3,
            total_usd: 9_500_000.0,
            avg_smart_score: 79.4,
            wallets: vec![
                "0x1111111111111111111111111111111111111111".into(),
                "0x2222222222222222222222222222222222222222".into(),
                "0x3333333333333333333333333333333333333333".into(),
            ],
        };
        let txt = format_consensus_flip_alert(&flip, 0);
        assert!(txt.contains("Smart Money Consensus Flip · BTC LONG"), "{txt}");
        assert!(txt.contains("3 ranked HL wallets (avg score 79)"), "{txt}");
        assert!(txt.contains("$9.5M"), "{txt}");
        assert!(txt.contains("0x1111…1111"), "{txt}");
    }

    #[test]
    fn formats_telegram_mm_kill_for_binance_and_lighter() {
        let b = format_telegram_mm_kill(&json!({
            "venue": "binance",
            "mode": "testnet",
            "reason": "telegram: high vol",
            "canceledSymbols": 3,
            "lighterCancelAllSent": false
        }));
        assert!(b.contains("Market Maker Kill Switch ENGAGED"), "{b}");
        assert!(b.contains("binance (testnet)"), "{b}");
        assert!(b.contains("canceled on 3 symbol(s)"), "{b}");

        let l = format_telegram_mm_kill(&json!({
            "venue": "lighter",
            "mode": "live",
            "reason": "manual",
            "canceledSymbols": 0,
            "lighterCancelAllSent": true
        }));
        assert!(l.contains("lighter (live)"), "{l}");
        assert!(l.contains("Lighter cancelAll (all markets) accepted"), "{l}");
    }
}
