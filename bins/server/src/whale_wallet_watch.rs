//! Per-wallet Whale Alert subscriptions (`whale_wallet_watch`), Telegram/Discord/Push dispatch,
//! Hyperliquid EVM auto-pinning, and Telegram `/follow`, `/unfollow`, and `/smart` commands.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tradoor_core::format::{format_price, format_turnover};
use tradoor_store::now_ms;

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::notify::Notifier;
use crate::telegram;
use crate::whale_hyperliquid::{normalize_wallet, short_wallet, HyperliquidWhales};
use crate::whales::WhaleEventRow;

pub const WALLET_WATCH_MIN_USD: f64 = 10_000.0;
pub const WALLET_WATCH_MAX_USD: f64 = 1e10;
pub const WALLET_WATCH_DEFAULT_USD: f64 = 50_000.0;
pub const WALLET_WATCH_COOLDOWN_MS: i64 = 30_000;
pub const MAX_WALLET_WATCHES_PER_OWNER: i64 = 20;
pub const MAX_LABEL_LEN: usize = 48;
const DISPATCH_QUEUE: usize = 512;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletWatch {
    pub owner: String,
    pub wallet: String,
    pub label: Option<String>,
    pub min_usd: f64,
    pub notify: bool,
}

#[derive(Default)]
pub struct WalletWatchGate {
    last_sent: HashMap<(String, String, String), i64>,
}

fn is_base58_char(b: u8) -> bool {
    matches!(
        b,
        b'1'..=b'9' | b'A'..=b'H' | b'J'..=b'N' | b'P'..=b'Z' | b'a'..=b'k' | b'm'..=b'z'
    )
}

/// Normalize a user-supplied tracked wallet into `(canonical, is_evm)`:
/// - EVM (`0x` + 40 hex) -> `(lowercase, true)`
/// - Lighter (`lighter#<digits>`) -> `(lowercase, false)`
/// - Solana base58 (32..=44 base58 chars, not starting with `0x`/`0X`) -> `(trimmed, false)`
pub fn normalize_tracked_wallet(raw: &str) -> Option<(String, bool)> {
    let s = raw.trim();
    if s.is_empty() || s.len() > 64 {
        return None;
    }
    if let Some(evm) = normalize_wallet(s) {
        return Some((evm, true));
    }
    if s.get(..8).is_some_and(|p| p.eq_ignore_ascii_case("lighter#")) {
        let rest = &s[8..];
        if !rest.is_empty() && rest.len() <= 20 && rest.bytes().all(|b| b.is_ascii_digit()) {
            return Some((format!("lighter#{rest}"), false));
        }
        return None;
    }
    if !s.starts_with("0x")
        && !s.starts_with("0X")
        && (32..=44).contains(&s.len())
        && s.bytes().all(is_base58_char)
    {
        return Some((s.to_string(), false));
    }
    None
}

pub fn sanitize_watch_label(raw: &str) -> Option<String> {
    let mut out = String::new();
    let mut prev_space = true;
    for ch in raw.chars() {
        if ch.is_control() {
            if !prev_space && (ch == '\n' || ch == '\r' || ch == '\t') {
                out.push(' ');
                prev_space = true;
            }
            continue;
        }
        if ch.is_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
            continue;
        }
        out.push(ch);
        prev_space = false;
        if out.chars().count() >= MAX_LABEL_LEN {
            break;
        }
    }
    let trimmed = out.trim().to_string();
    (!trimmed.is_empty()).then_some(trimmed)
}

/// Parse USD shorthand (`50k`, `$250K`, `1.5m`, `10000`) enforcing `WALLET_WATCH_MIN_USD..=WALLET_WATCH_MAX_USD`.
pub fn parse_wallet_threshold(raw: &str) -> Option<f64> {
    let cleaned = raw
        .trim()
        .trim_start_matches('$')
        .replace([',', '_'], "")
        .to_ascii_lowercase();
    if cleaned.is_empty() {
        return None;
    }
    let (num_str, mult) = if let Some(s) = cleaned.strip_suffix('b') {
        (s, 1_000_000_000.0)
    } else if let Some(s) = cleaned.strip_suffix('m') {
        (s, 1_000_000.0)
    } else if let Some(s) = cleaned.strip_suffix('k') {
        (s, 1_000.0)
    } else {
        (cleaned.as_str(), 1.0)
    };
    let val: f64 = num_str.parse().ok()?;
    let usd = val * mult;
    if usd.is_finite() && (WALLET_WATCH_MIN_USD..=WALLET_WATCH_MAX_USD).contains(&usd) {
        Some(usd)
    } else {
        None
    }
}

fn looks_like_usd_amount(raw: &str) -> bool {
    let cleaned = raw
        .trim()
        .trim_start_matches('$')
        .replace([',', '_'], "")
        .to_ascii_lowercase();
    if cleaned.is_empty() {
        return false;
    }
    let num_str = cleaned
        .strip_suffix('b')
        .or_else(|| cleaned.strip_suffix('m'))
        .or_else(|| cleaned.strip_suffix('k'))
        .unwrap_or(&cleaned);
    !num_str.is_empty() && num_str.parse::<f64>().is_ok()
}

fn is_urgent_wallet_event(ev: &WhaleEventRow) -> bool {
    let Some(lbl) = ev.label.as_deref() else { return false };
    let low = lbl.to_ascii_lowercase();
    low.contains("flipped") || low.contains("closed")
}

impl WalletWatchGate {
    pub fn matches(
        &mut self,
        watches: &[WalletWatch],
        ev: &WhaleEventRow,
        now: i64,
    ) -> Vec<(String, Option<String>)> {
        let Some(raw_w) = ev.wallet.as_deref() else {
            return Vec::new();
        };
        let Some((ev_wallet, _)) = normalize_tracked_wallet(raw_w) else {
            return Vec::new();
        };
        if !ev.usd.is_finite() {
            return Vec::new();
        }
        let bypass = is_urgent_wallet_event(ev);
        let mut out = Vec::new();
        for w in watches {
            if !w.notify || w.wallet != ev_wallet {
                continue;
            }
            let floor = w.min_usd.max(WALLET_WATCH_MIN_USD);
            if ev.usd < floor {
                continue;
            }
            let key = (w.owner.clone(), w.wallet.clone(), ev.coin.clone());
            if !bypass
                && self
                    .last_sent
                    .get(&key)
                    .is_some_and(|&t| now - t < WALLET_WATCH_COOLDOWN_MS)
            {
                continue;
            }
            self.last_sent.insert(key, now);
            out.push((w.owner.clone(), w.label.clone()));
        }
        if self.last_sent.len() > 4_096 {
            self.last_sent
                .retain(|_, t| now - *t < WALLET_WATCH_COOLDOWN_MS * 4);
        }
        out
    }
}

fn short_any_wallet(w: &str) -> String {
    if w.starts_with("0x") || w.starts_with("0X") {
        return short_wallet(w);
    }
    if w.starts_with("lighter#") || w.len() <= 14 {
        return w.to_string();
    }
    let head = w.get(..6).unwrap_or(w);
    let tail = w.get(w.len().saturating_sub(4)..).unwrap_or("");
    format!("{head}…{tail}")
}

pub fn format_wallet_alert_text(
    ev: &WhaleEventRow,
    custom_label: Option<&str>,
    hl_name: Option<&str>,
    utc_offset: i32,
) -> String {
    let icon = if ev.side == "buy" { "🟢" } else { "🔴" };
    let side = if ev.side == "buy" { "BUY" } else { "SELL" };
    let raw_w = ev.wallet.as_deref().unwrap_or("unknown");
    let short_w = short_any_wallet(raw_w);
    let title = match custom_label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| hl_name.map(str::trim).filter(|s| !s.is_empty()))
    {
        Some(name) => format!("{name} ({short_w})"),
        None => short_w,
    };
    let mut lines = vec![
        format!("{icon} Tracked Wallet · {title}"),
        format!(
            "{} {side} ${} @ {} ({}) — {}",
            ev.coin,
            format_turnover(ev.usd),
            format_price(ev.price, None),
            ev.venue,
            telegram::stamp(ev.at, utc_offset),
        ),
    ];
    if let Some(detail) = ev.label.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(detail.to_string());
    }
    lines.join("\n")
}

fn fmt_signed_usd(v: f64) -> String {
    if !v.is_finite() {
        return "$0".to_string();
    }
    if v >= 0.0 {
        format!("+${}", format_turnover(v))
    } else {
        format!("-${}", format_turnover(v.abs()))
    }
}

pub fn format_telegram_smart_leaderboard(snap: &Value, window: &str) -> String {
    let win_label = match window {
        "day" => "24h",
        "week" => "7d",
        "allTime" => "All-Time",
        _ => "30d",
    };
    let rows = snap["rows"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or(&[]);
    if rows.is_empty() {
        return "Smart Money Leaderboard is still warming up from Hyperliquid — try again in a minute."
            .to_string();
    }
    let total = snap["totalIndexed"].as_u64().unwrap_or(rows.len() as u64);
    let mut lines = vec![
        format!("🧠 Smart Money Leaderboard ({win_label} · top {} of {total})", rows.len().min(10)),
        String::new(),
    ];
    for (idx, row) in rows.iter().take(10).enumerate() {
        let rank = row["rank"].as_u64().unwrap_or((idx + 1) as u64);
        let addr = row["wallet"].as_str().unwrap_or("");
        let short = short_any_wallet(addr);
        let name = row["displayName"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|n| format!("{n} ({short})"))
            .unwrap_or(short);
        let score = row["smartScore"].as_f64().unwrap_or(0.0);
        let pnl = row["windowPnl"].as_f64().unwrap_or(0.0);
        let roi = row["windowRoi"].as_f64().unwrap_or(0.0) * 100.0;
        let eq = row["accountValue"].as_f64().unwrap_or(0.0);
        let pos_cnt = row["activePositions"].as_u64().unwrap_or(0);
        let exp = row["totalExposureUsd"].as_f64().unwrap_or(0.0);
        let live_note = if pos_cnt > 0 {
            format!(" · Live {pos_cnt} pos (${})", format_turnover(exp))
        } else {
            String::new()
        };
        lines.push(format!(
            "#{rank} {name} · Score {score:.0}\n   {win_label} {} ({roi:+.1}%) · Eq ${}{live_note}",
            fmt_signed_usd(pnl),
            format_turnover(eq),
        ));
    }
    lines.push(String::new());
    lines.push("Follow a wallet: /follow <0x...> [label] [50k]".into());
    lines.join("\n")
}

// ---------------------------------------------------------------- Service

pub struct WalletWatches {
    pool: deadpool_postgres::Pool,
    watches: Mutex<Vec<WalletWatch>>,
    gate: Mutex<WalletWatchGate>,
    hl_whales: OnceLock<Arc<HyperliquidWhales>>,
    notify: Option<Arc<Notifier>>,
    refresh_lock: tokio::sync::Mutex<()>,
    tx: mpsc::Sender<WhaleEventRow>,
}

impl WalletWatches {
    pub fn start(pool: deadpool_postgres::Pool, notify: Option<Arc<Notifier>>) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(DISPATCH_QUEUE);
        let it = Arc::new(Self {
            pool,
            watches: Mutex::new(Vec::new()),
            gate: Mutex::new(WalletWatchGate::default()),
            hl_whales: OnceLock::new(),
            notify,
            refresh_lock: tokio::sync::Mutex::new(()),
            tx,
        });
        let loader = it.clone();
        tokio::spawn(async move {
            for attempt in 0..3 {
                if attempt > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
                if let Ok(n) = loader.try_refresh().await {
                    tracing::info!(wallet_watches = n, "loaded per-wallet whale alert watches");
                    return;
                }
            }
            tracing::warn!("initial load of per-wallet whale alert watches failed after retries");
        });
        tokio::spawn(dispatch_loop(it.clone(), rx));
        it
    }

    pub fn attach_hl(&self, hl: Arc<HyperliquidWhales>) {
        let _ = self.hl_whales.set(hl);
        self.sync_hl_pins();
    }

    /// Fast non-blocking hook invoked from `Whales::emit` for every normalized whale event.
    pub fn on_event(&self, ev: &WhaleEventRow) {
        if ev.wallet.is_none() || self.notify.is_none() {
            return;
        }
        let _ = self.tx.try_send(ev.clone());
    }

    /// Reload all enabled per-wallet subscriptions from Postgres (serialized to prevent
    /// lost updates across concurrent mutations) and sync EVM pins to Hyperliquid.
    pub async fn refresh(&self) -> usize {
        self.try_refresh()
            .await
            .unwrap_or_else(|_| self.watches.lock().map(|w| w.len()).unwrap_or(0))
    }

    async fn try_refresh(&self) -> anyhow::Result<usize> {
        let _guard = self.refresh_lock.lock().await;
        let client = self.pool.get().await?;
        // Only activate watches whose owner is a real account or has an unmuted notification
        // channel so anonymous browser IDs cannot crowd out the 24-slot Hyperliquid pin pool.
        let sql = if self.notify.is_some() {
            "SELECT w.owner, w.wallet, w.label, w.min_usd, w.notify
             FROM whale_wallet_watch w
             WHERE w.notify = TRUE
               AND (EXISTS (SELECT 1 FROM account c WHERE c.owner = w.owner)
                    OR EXISTS (SELECT 1 FROM telegram_chat t WHERE t.owner = w.owner AND NOT t.muted)
                    OR EXISTS (SELECT 1 FROM discord_user d WHERE d.owner = w.owner AND NOT d.muted)
                    OR EXISTS (SELECT 1 FROM push_device p WHERE p.owner = w.owner AND NOT p.muted))
             ORDER BY w.updated_at DESC"
        } else {
            "SELECT owner, wallet, label, min_usd, notify
             FROM whale_wallet_watch
             WHERE notify = TRUE
             ORDER BY updated_at DESC"
        };
        let rows = client.query(sql, &[]).await?;
        let loaded: Vec<WalletWatch> = rows
            .into_iter()
            .filter_map(|r| {
                let raw_w: String = r.get(1);
                let (wallet, _) = normalize_tracked_wallet(&raw_w)?;
                Some(WalletWatch {
                    owner: r.get(0),
                    wallet,
                    label: r.get(2),
                    min_usd: r.get(3),
                    notify: r.get(4),
                })
            })
            .collect();
        let count = loaded.len();
        if let Ok(mut guard) = self.watches.lock() {
            *guard = loaded;
        }
        self.sync_hl_pins();
        Ok(count)
    }

    fn sync_hl_pins(&self) {
        let Some(hl) = self.hl_whales.get() else { return };
        let evm_wallets: Vec<String> = {
            let Ok(guard) = self.watches.lock() else { return };
            let mut seen = HashSet::new();
            guard
                .iter()
                .filter(|w| w.notify && w.wallet.starts_with("0x"))
                .filter(|w| seen.insert(w.wallet.clone()))
                .map(|w| w.wallet.clone())
                .collect()
        };
        hl.set_watched_wallets(evm_wallets);
    }
}

async fn dispatch_loop(it: Arc<WalletWatches>, mut rx: mpsc::Receiver<WhaleEventRow>) {
    let Some(notify) = it.notify.clone() else { return };
    while let Some(ev) = rx.recv().await {
        let watches = it.watches.lock().map(|w| w.clone()).unwrap_or_default();
        if watches.is_empty() {
            continue;
        }
        let now = now_ms();
        let recipients = it
            .gate
            .lock()
            .map(|mut g| g.matches(&watches, &ev, now))
            .unwrap_or_default();
        if recipients.is_empty() {
            continue;
        }
        let hl_name = ev
            .wallet
            .as_deref()
            .and_then(|w| it.hl_whales.get().and_then(|hl| hl.display_name_for(w)));
        for (own, custom_label) in recipients {
            let ev_ref = ev.clone();
            let hl_ref = hl_name.clone();
            notify
                .send_to_owner(&own, move |offset| {
                    format_wallet_alert_text(
                        &ev_ref,
                        custom_label.as_deref(),
                        hl_ref.as_deref(),
                        offset,
                    )
                })
                .await;
        }
    }
}

// ---------------------------------------------------------------- HTTP Handlers

/// `GET /api/whales/wallet-watch`
pub async fn get_wallet_watches(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let client = state.pool.get().await?;
    let rows = client
        .query(
            "SELECT wallet, label, min_usd, notify, updated_at
             FROM whale_wallet_watch
             WHERE owner = $1
             ORDER BY updated_at DESC",
            &[&owner],
        )
        .await?;
    let telegram_linked = match &state.telegram {
        Some(tg) => tg.chats(&owner).await.map(|c| !c.is_empty()).unwrap_or(false),
        None => false,
    };
    let watches: Vec<Value> = rows
        .iter()
        .map(|r| {
            let wallet: String = r.get(0);
            let is_evm = wallet.starts_with("0x");
            json!({
                "wallet": wallet,
                "label": r.get::<_, Option<String>>(1),
                "minUsd": r.get::<_, f64>(2),
                "notify": r.get::<_, bool>(3),
                "isEvm": is_evm,
                "updatedAt": r.get::<_, i64>(4),
            })
        })
        .collect();
    Ok(Json(json!({
        "telegramConfigured": state.telegram.is_some(),
        "telegramLinked": telegram_linked,
        "minUsd": WALLET_WATCH_MIN_USD,
        "defaultMinUsd": WALLET_WATCH_DEFAULT_USD,
        "cooldownMs": WALLET_WATCH_COOLDOWN_MS,
        "maxWatches": MAX_WALLET_WATCHES_PER_OWNER,
        "watches": watches,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletWatchBody {
    pub label: Option<String>,
    pub min_usd: Option<f64>,
    pub notify: Option<bool>,
}

/// `PUT /api/whales/wallet-watch/{wallet}`
pub async fn put_wallet_watch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(raw_wallet): Path<String>,
    Json(body): Json<WalletWatchBody>,
) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let Some((wallet, is_evm)) = normalize_tracked_wallet(&raw_wallet) else {
        return Err(ApiError::bad_request(
            "wallet must be a valid 0x EVM address, lighter#<id>, or Solana base58 address",
        ));
    };
    let notify = body.notify.unwrap_or(true);
    let min_usd = body.min_usd.unwrap_or(WALLET_WATCH_DEFAULT_USD);
    if !(min_usd.is_finite() && (WALLET_WATCH_MIN_USD..=WALLET_WATCH_MAX_USD).contains(&min_usd)) {
        return Err(ApiError::bad_request(format!(
            "minUsd must be between {WALLET_WATCH_MIN_USD} and {WALLET_WATCH_MAX_USD}"
        )));
    }
    let label = body.label.as_deref().and_then(sanitize_watch_label);
    let now = now_ms();
    let mut client = state.pool.get().await?;
    let tx = client.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock(hashtext($1))", &[&owner])
        .await?;
    if notify {
        let counts = tx
            .query_one(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE wallet <> $2 AND notify = TRUE)
                 FROM whale_wallet_watch WHERE owner = $1",
                &[&owner, &wallet],
            )
            .await?;
        let total: i64 = counts.get(0);
        let other: i64 = counts.get(1);
        if total == 0 && !crate::limits::new_owner(&state, &headers) {
            return Err(ApiError(
                StatusCode::TOO_MANY_REQUESTS,
                "too many new watch owners; wait a moment".into(),
            ));
        }
        if other >= MAX_WALLET_WATCHES_PER_OWNER {
            return Err(ApiError::bad_request(format!(
                "at most {MAX_WALLET_WATCHES_PER_OWNER} followed wallets per owner"
            )));
        }
        tx.execute(
            "INSERT INTO whale_wallet_watch (owner, wallet, label, min_usd, notify, updated_at)
             VALUES ($1, $2, $3, $4, TRUE, $5)
             ON CONFLICT (owner, wallet) DO UPDATE
             SET label = COALESCE(EXCLUDED.label, whale_wallet_watch.label),
                 min_usd = EXCLUDED.min_usd,
                 notify = TRUE,
                 updated_at = EXCLUDED.updated_at",
            &[&owner, &wallet, &label, &min_usd, &now],
        )
        .await?;
    } else {
        tx.execute(
            "DELETE FROM whale_wallet_watch WHERE owner = $1 AND wallet = $2",
            &[&owner, &wallet],
        )
        .await?;
    }
    tx.commit().await?;
    let _ = state.wallet_watches.refresh().await;
    Ok(Json(json!({
        "wallet": wallet,
        "label": label,
        "minUsd": min_usd,
        "notify": notify,
        "isEvm": is_evm,
        "updatedAt": now,
    })))
}

/// `DELETE /api/whales/wallet-watch/{wallet}`
pub async fn delete_wallet_watch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(raw_wallet): Path<String>,
) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let Some((wallet, _)) = normalize_tracked_wallet(&raw_wallet) else {
        return Err(ApiError::bad_request("invalid wallet address"));
    };
    let client = state.pool.get().await?;
    let deleted = client
        .execute(
            "DELETE FROM whale_wallet_watch WHERE owner = $1 AND wallet = $2",
            &[&owner, &wallet],
        )
        .await?;
    let _ = state.wallet_watches.refresh().await;
    Ok(Json(json!({ "wallet": wallet, "removed": deleted > 0 })))
}

// ---------------------------------------------------------------- Telegram Commands

pub async fn handle_telegram_follow(state: &AppState, owner: &str, args: &str) -> String {
    let parts: Vec<&str> = args.split_whitespace().collect();
    if parts.is_empty() {
        let Ok(client) = state.work.get().await else {
            return "Could not reach the database right now — try again in a moment.".to_string();
        };
        let Ok(rows) = client
            .query(
                "SELECT wallet, label, min_usd, notify
                 FROM whale_wallet_watch
                 WHERE owner = $1
                 ORDER BY updated_at DESC",
                &[&owner],
            )
            .await
        else {
            return "Could not read your followed wallets right now.".to_string();
        };
        if rows.is_empty() {
            return "You are not following any whale wallets yet.\n\n\
                    Examples:\n\
                    /follow 0x1234...abcd AlphaDesk 50k\n\
                    /follow lighter#12345 100k\n\
                    /smart — browse top Hyperliquid Smart Money wallets"
                .to_string();
        }
        let mut lines = vec!["Your Followed Whale Wallets:".to_string(), String::new()];
        for r in rows {
            let w: String = r.get(0);
            let lbl: Option<String> = r.get(1);
            let min_usd: f64 = r.get(2);
            let notify: bool = r.get(3);
            let icon = if notify { "🔔" } else { "🔕" };
            let name = lbl
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|l| format!("{l} ({})", short_any_wallet(&w)))
                .unwrap_or_else(|| short_any_wallet(&w));
            lines.push(format!("{icon} {name} — ≥${}", format_turnover(min_usd)));
        }
        lines.push(String::new());
        lines.push("Stop following with /unfollow <wallet> or /follow <wallet> off".into());
        return lines.join("\n");
    }

    let Some((wallet, is_evm)) = normalize_tracked_wallet(parts[0]) else {
        return "Invalid wallet address. Provide a 0x EVM address, lighter#<id>, or Solana address.\nExample: /follow 0x1234...abcd AlphaDesk 50k"
            .to_string();
    };

    let rest = &parts[1..];
    if rest.first().is_some_and(|tok| {
        matches!(
            tok.to_ascii_lowercase().as_str(),
            "off" | "stop" | "remove" | "delete" | "mute" | "unfollow"
        )
    }) {
        return unfollow_wallet_db(state, owner, &wallet).await;
    }

    let mut min_usd = WALLET_WATCH_DEFAULT_USD;
    let mut label_parts: Vec<&str> = Vec::new();
    for tok in rest {
        if let Some(parsed) = parse_wallet_threshold(tok) {
            min_usd = parsed;
        } else if looks_like_usd_amount(tok) {
            return format!(
                "Invalid threshold '{tok}'. Minimum wallet alert threshold is ${} (e.g. 10k, 50k, 250k, 1m).",
                format_turnover(WALLET_WATCH_MIN_USD)
            );
        } else {
            label_parts.push(*tok);
        }
    }
    let label = if label_parts.is_empty() {
        state
            .hl_whales
            .as_ref()
            .and_then(|hl| hl.display_name_for(&wallet))
    } else {
        sanitize_watch_label(&label_parts.join(" "))
    };

    let Ok(mut client) = state.work.get().await else {
        return "Could not reach the database right now — try again in a moment.".to_string();
    };
    let Ok(tx) = client.transaction().await else {
        return "Could not update followed wallets right now.".to_string();
    };
    if tx
        .execute("SELECT pg_advisory_xact_lock(hashtext($1))", &[&owner])
        .await
        .is_err()
    {
        return "Could not lock wallet watch update — try again.".to_string();
    }
    let Ok(row) = tx
        .query_one(
            "SELECT COUNT(*) FILTER (WHERE wallet <> $2 AND notify = TRUE)
             FROM whale_wallet_watch WHERE owner = $1",
            &[&owner, &wallet],
        )
        .await
    else {
        return "Could not check current followed wallets — try again.".to_string();
    };
    let other: i64 = row.get(0);
    if other >= MAX_WALLET_WATCHES_PER_OWNER {
        return format!(
            "Followed wallet limit reached (max {MAX_WALLET_WATCHES_PER_OWNER}). Remove one first with /unfollow <wallet>."
        );
    }
    let now = now_ms();
    if tx
        .execute(
            "INSERT INTO whale_wallet_watch (owner, wallet, label, min_usd, notify, updated_at)
             VALUES ($1, $2, $3, $4, TRUE, $5)
             ON CONFLICT (owner, wallet) DO UPDATE
             SET label = COALESCE(EXCLUDED.label, whale_wallet_watch.label),
                 min_usd = EXCLUDED.min_usd,
                 notify = TRUE,
                 updated_at = EXCLUDED.updated_at",
            &[&owner, &wallet, &label, &min_usd, &now],
        )
        .await
        .is_err()
    {
        return "Could not save wallet watch — try again.".to_string();
    }
    if tx.commit().await.is_err() {
        return "Could not commit wallet watch — try again.".to_string();
    }
    let _ = state.wallet_watches.refresh().await;
    let short = short_any_wallet(&wallet);
    let display = label
        .as_deref()
        .map(|l| format!("{l} ({short})"))
        .unwrap_or(short);
    let hl_note = if is_evm {
        " Pinned to live Hyperliquid position tracking."
    } else {
        ""
    };
    format!(
        "🔔 Following {display} (≥${}).{hl_note}\nYou'll get instant alerts here whenever this wallet trades, flips, or closes a position.",
        format_turnover(min_usd)
    )
}

pub async fn handle_telegram_unfollow(state: &AppState, owner: &str, args: &str) -> String {
    let raw = args.split_whitespace().next().unwrap_or("");
    let Some((wallet, _)) = normalize_tracked_wallet(raw) else {
        return "Provide a valid wallet address to unfollow. Example: /unfollow 0x1234...abcd"
            .to_string();
    };
    unfollow_wallet_db(state, owner, &wallet).await
}

async fn unfollow_wallet_db(state: &AppState, owner: &str, wallet: &str) -> String {
    let Ok(client) = state.work.get().await else {
        return "Could not reach the database right now — try again in a moment.".to_string();
    };
    match client
        .execute(
            "DELETE FROM whale_wallet_watch WHERE owner = $1 AND wallet = $2",
            &[&owner, &wallet],
        )
        .await
    {
        Ok(n) => {
            let _ = state.wallet_watches.refresh().await;
            if n > 0 {
                format!("🔕 Unfollowed {}. You will no longer receive alerts for this wallet.", short_any_wallet(wallet))
            } else {
                format!("You were not following {}.", short_any_wallet(wallet))
            }
        }
        Err(_) => "Could not remove wallet watch — try again.".to_string(),
    }
}

pub fn handle_telegram_smart(state: &AppState, args: &str) -> String {
    let Some(hl) = state.hl_whales.as_ref() else {
        return "Hyperliquid Smart Money tracking is disabled on this server.".to_string();
    };
    let tok = args
        .split_whitespace()
        .next()
        .unwrap_or("month")
        .to_ascii_lowercase();
    let window = match tok.as_str() {
        "day" | "24h" | "1d" => "day",
        "week" | "7d" | "1w" => "week",
        "all" | "alltime" | "all-time" => "allTime",
        _ => "month",
    };
    let snap = hl.leaderboard_snapshot(window, "score", 0.0, 10, None);
    format_telegram_smart_leaderboard(&snap, window)
}

/// Telegram `/cohorts [COIN]` — list the 5 Dynamic Smart Money Cohorts ready for backtesting or Live Shadow.
pub fn handle_telegram_cohorts(state: &AppState, args: &str) -> String {
    let Some(hl) = state.hl_whales.as_ref() else {
        return "Hyperliquid Smart Money cohorts are disabled on this server.".to_string();
    };
    let coin = args
        .split_whitespace()
        .next()
        .map(|s| s.trim().trim_start_matches('$').to_ascii_uppercase())
        .filter(|s| crate::whales::valid_coin(s) && s.chars().any(|c| c.is_ascii_alphabetic()));
    let snap = hl.list_cohorts(coin.as_deref());
    let Some(arr) = snap["cohorts"].as_array() else {
        return "Dynamic cohorts are warming up — try again in a few seconds.".to_string();
    };
    let mut lines = vec![format!(
        "🧠 Dynamic Smart Money Cohorts (coin focus: {})",
        snap["coin"].as_str().unwrap_or("BTC")
    )];
    for c in arr {
        let name = c["name"].as_str().unwrap_or("Cohort");
        let id = c["id"].as_str().unwrap_or("");
        let mode = c["recommendedMode"].as_str().unwrap_or("mirror").to_ascii_uppercase();
        let cons = c["recommendedConsensus"].as_u64().unwrap_or(2);
        let wallets: Vec<String> = c["wallets"]
            .as_array()
            .map(|ws| {
                ws.iter()
                    .take(3)
                    .map(|w| {
                        w["displayName"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                            .unwrap_or_else(|| short_any_wallet(w["wallet"].as_str().unwrap_or("")))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let wcount = c["wallets"].as_array().map(Vec::len).unwrap_or(0);
        lines.push(format!(
            "• {name} ({id}) · {mode} {cons}/{wcount} · {}",
            if wallets.is_empty() {
                "warming up".to_string()
            } else {
                wallets.join(", ")
            }
        ));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_event(
        wallet: Option<&str>,
        coin: &str,
        side: &str,
        usd: f64,
        label: Option<&str>,
    ) -> WhaleEventRow {
        WhaleEventRow {
            id: "ev:1".into(),
            at: 1_750_000_000_000,
            coin: coin.into(),
            market: format!("hyperliquid-perp:{coin}"),
            venue: "hyperliquid-perp".into(),
            market_kind: "perp".into(),
            kind: "hl_position".into(),
            side: side.into(),
            price: 100_000.0,
            end_price: None,
            qty: usd / 100_000.0,
            usd,
            prints: None,
            label: label.map(str::to_string),
            wallet: wallet.map(str::to_string),
        }
    }

    #[test]
    fn normalizes_evm_lighter_and_solana_wallets_and_rejects_junk() {
        let evm = "0xABCDEF0123456789ABCDEF0123456789ABCDEF01";
        assert_eq!(
            normalize_tracked_wallet(evm),
            Some((evm.to_ascii_lowercase(), true))
        );
        assert_eq!(
            normalize_tracked_wallet("  LIGHTER#42091  "),
            Some(("lighter#42091".into(), false))
        );
        let sol = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU";
        assert_eq!(normalize_tracked_wallet(sol), Some((sol.into(), false)));

        assert_eq!(normalize_tracked_wallet(""), None);
        assert_eq!(normalize_tracked_wallet("0x1234"), None);
        assert_eq!(normalize_tracked_wallet("lighter#abc"), None);
        assert_eq!(
            normalize_tracked_wallet("0xGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGG"),
            None
        );
        assert_eq!(normalize_tracked_wallet("contains spaces and junk!"), None);
        // Non-ASCII multi-byte UTF-8 where byte index 8 splits a char must never panic.
        assert_eq!(normalize_tracked_wallet("a🔥🔥000000"), None);
    }

    #[test]
    fn sanitizes_watch_label_safely() {
        assert_eq!(
            sanitize_watch_label("  Smart\n\tFund  "),
            Some("Smart Fund".into())
        );
        assert_eq!(sanitize_watch_label("   \u{0007}  "), None);
        let long = "a".repeat(80);
        let cleaned = sanitize_watch_label(&long).unwrap();
        assert_eq!(cleaned.chars().count(), MAX_LABEL_LEN);
    }

    #[test]
    fn parses_follow_usd_threshold_with_10k_floor() {
        assert_eq!(parse_wallet_threshold("50k"), Some(50_000.0));
        assert_eq!(parse_wallet_threshold("$250K"), Some(250_000.0));
        assert_eq!(parse_wallet_threshold("1.5m"), Some(1_500_000.0));
        assert_eq!(parse_wallet_threshold("10000"), Some(10_000.0));
        assert_eq!(parse_wallet_threshold("5k"), None);
        assert_eq!(parse_wallet_threshold("notanumber"), None);
    }

    #[test]
    fn wallet_watch_gate_matches_threshold_cooldown_and_bypasses_flip_or_close() {
        let mut gate = WalletWatchGate::default();
        let addr = "0x1111111111111111111111111111111111111111";
        let watches = vec![
            WalletWatch {
                owner: "owner-aaaaaaaaaaaaaaaa".into(),
                wallet: addr.into(),
                label: Some("Alpha Desk".into()),
                min_usd: 50_000.0,
                notify: true,
            },
            WalletWatch {
                owner: "owner-bbbbbbbbbbbbbbbb".into(),
                wallet: addr.into(),
                label: None,
                min_usd: 2_000.0, // Below floor -> enforced at WALLET_WATCH_MIN_USD (10k)
                notify: true,
            },
            WalletWatch {
                owner: "owner-cccccccccccccccc".into(),
                wallet: addr.into(),
                label: None,
                min_usd: 10_000.0,
                notify: false,
            },
        ];

        // $8k event is below both floor (10k) and owner-a's 50k.
        let ev_small = sample_event(Some(addr), "BTC", "buy", 8_000.0, Some("Long 5x"));
        assert!(gate.matches(&watches, &ev_small, 1_000_000).is_empty());

        // $25k event matches owner-b (10k floor) but not owner-a (50k) or owner-c (muted).
        let ev_mid = sample_event(
            Some(&addr.to_ascii_uppercase()),
            "BTC",
            "buy",
            25_000.0,
            Some("Long 5x"),
        );
        let r1 = gate.matches(&watches, &ev_mid, 1_000_000);
        assert_eq!(r1, vec![("owner-bbbbbbbbbbbbbbbb".into(), None)]);

        // $100k event 5s later: owner-b is on 30s cooldown, owner-a fires with label.
        let ev_big = sample_event(Some(addr), "BTC", "buy", 100_000.0, Some("Long 5x"));
        let r2 = gate.matches(&watches, &ev_big, 1_005_000);
        assert_eq!(
            r2,
            vec![("owner-aaaaaaaaaaaaaaaa".into(), Some("Alpha Desk".into()))]
        );

        // Another normal event 5s later on BTC: both on cooldown.
        assert!(gate.matches(&watches, &ev_big, 1_010_000).is_empty());

        // Different coin (ETH) is NOT blocked by BTC cooldown.
        let ev_eth = sample_event(Some(addr), "ETH", "sell", 120_000.0, Some("Short 3x"));
        assert_eq!(gate.matches(&watches, &ev_eth, 1_010_000).len(), 2);

        // "Flipped" or "Closed" bypasses cooldown immediately on BTC!
        let ev_flip = sample_event(
            Some(addr),
            "BTC",
            "sell",
            150_000.0,
            Some("HL Whale · Flipped Short @ $100k"),
        );
        assert_eq!(gate.matches(&watches, &ev_flip, 1_012_000).len(), 2);

        let ev_close = sample_event(
            Some(addr),
            "BTC",
            "sell",
            150_000.0,
            Some("HL Whale · Closed Long"),
        );
        assert_eq!(gate.matches(&watches, &ev_close, 1_015_000).len(), 2);

        // After 30s cooldown expires, normal BTC events fire again.
        assert_eq!(gate.matches(&watches, &ev_big, 1_050_000).len(), 2);
    }

    #[test]
    fn format_wallet_alert_text_includes_label_wallet_and_details() {
        let addr = "0x111111111111111111111111111111111111abcd";
        let ev = sample_event(Some(addr), "BTC", "buy", 750_000.0, Some("HL Whale · Long 10x"));
        let msg = format_wallet_alert_text(&ev, Some("Alpha Desk"), Some("LeaderboardName"), 0);
        assert!(msg.contains("Alpha Desk"));
        assert!(msg.contains("0x1111"));
        assert!(msg.contains("BTC"));
        assert!(msg.contains("750"));
        assert!(msg.contains("HL Whale · Long 10x"));

        // Falls back to hl_name when custom_label is None.
        let msg2 = format_wallet_alert_text(&ev, None, Some("LeaderboardName"), 0);
        assert!(msg2.contains("LeaderboardName"));
    }

    #[test]
    fn format_telegram_smart_leaderboard_renders_top_traders_cleanly() {
        let snap = json!({
            "window": "month",
            "totalIndexed": 2,
            "rows": [
                {
                    "rank": 1,
                    "wallet": "0x1111111111111111111111111111111111111111",
                    "displayName": "Smart Alpha",
                    "accountValue": 5_000_000.0,
                    "smartScore": 89.4,
                    "windowPnl": 1_800_000.0,
                    "windowRoi": 0.45,
                    "windowVolume": 22_000_000.0,
                    "activePositions": 3,
                    "totalExposureUsd": 9_500_000.0
                },
                {
                    "rank": 2,
                    "wallet": "0x2222222222222222222222222222222222222222",
                    "displayName": null,
                    "accountValue": 1_200_000.0,
                    "smartScore": 72.0,
                    "windowPnl": -150_000.0,
                    "windowRoi": -0.11,
                    "windowVolume": 4_000_000.0,
                    "activePositions": 0,
                    "totalExposureUsd": 0.0
                }
            ]
        });
        let text = format_telegram_smart_leaderboard(&snap, "month");
        assert!(text.contains("Smart Money Leaderboard"));
        assert!(text.contains("Smart Alpha"));
        assert!(text.contains("89"));
        assert!(text.contains("0x2222"));
        assert!(text.contains("/follow"));
    }
}
