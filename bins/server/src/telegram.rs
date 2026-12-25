//! Alerts on Telegram: linking a chat to a browser id, and the bot that carries
//! the messages — and signing in with Telegram (`account`), which the bot
//! confirms with the reader in their chat.
//!
//! A bot cannot open a conversation, so the reader opens it: Settings follows
//! `t.me/<bot>?start=<code>` with a one-use code minted here, Telegram sends the
//! bot `/start <code>`, and the code says which browser the chat belongs to. No
//! phone number is asked for and no chat id is typed anywhere.
//!
//! Updates arrive by long polling — one request the server holds open — so
//! nothing has to be reachable from the internet for this to work, on a VPS or
//! on a laptop. The token is read from the environment and never logged.

use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::Json;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::time::sleep;
use tradoor_core::format::{format_price, price_precision};
use tradoor_core::time::iso_minute;
use tradoor_store::now_ms;
use tradoor_venues::MarketRef;

use crate::account;
use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::dns::Doh;

/// How long a link code is good for: long enough to walk to the phone.
const CODE_GOOD_FOR: i64 = 15 * 60_000;
const CODE_LEN: usize = 16;
/// Telegram allows a bot about thirty messages a second, and one a second to a
/// chat; these stay under both.
const SEND_GAP: Duration = Duration::from_millis(40);
const CHAT_GAP: Duration = Duration::from_millis(1100);
/// Seconds Telegram holds a poll open with nothing to say.
const POLL_SECS: u64 = 25;
/// Messages waiting to go out. Past this the oldest are dropped rather than
/// holding up an alert: a notification late by minutes is worse than missing.
const QUEUE: usize = 8192;
/// Telegram lets a bot take back its own message for 48 hours, so a window must
/// leave room to sweep before that runs out.
pub const MAX_CLEAR_HOURS: i32 = 47;
/// How often messages whose time is up are taken back.
const SWEEP: Duration = Duration::from_secs(60);
const MAX_TEXT: usize = 3500;
const MAX_PHOTO_CAPTION_CHARS: usize = 1000;

pub struct Chat {
    pub chat_id: i64,
    pub name: Option<String>,
    pub linked_at: i64,
    /// Minutes east of UTC, as the reader's own settings write times.
    pub utc_offset: i32,
    pub zone: Option<String>,
    /// Hours a message stays before the bot takes it back; none to keep them.
    pub clear_after_hours: Option<i32>,
    /// Turned off in Settings: still linked, told nothing.
    pub muted: bool,
}


pub struct Telegram {
    http: reqwest::Client,
    token: String,
    pool: deadpool_postgres::Pool,
    /// Sign-ins made here open accounts, and `/signout` ends their sessions.
    sessions: Arc<crate::session::Sessions>,
    /// The bot's @name, for the link Settings opens. Read once it answers.
    bot: RwLock<Option<String>>,
    /// Wired once `AppState` is constructed so linked chats can run interactive AI & commands.
    app: OnceLock<AppState>,
    out: mpsc::Sender<(i64, String, Option<i32>)>,
}

impl Telegram {
    pub fn start(pool: deadpool_postgres::Pool, token: String, doh: &Arc<Doh>, sessions: Arc<crate::session::Sessions>) -> anyhow::Result<Arc<Self>> {
        let http = reqwest::Client::builder().dns_resolver(doh.resolver()).timeout(Duration::from_secs(POLL_SECS + 15)).build()?;
        let (out, rx) = mpsc::channel(QUEUE);
        let telegram = Arc::new(Self { http, token, pool, sessions, bot: RwLock::new(None), app: OnceLock::new(), out });
        tokio::spawn(send_queued(telegram.clone(), rx));
        tokio::spawn(sweep(telegram.clone()));
        tokio::spawn(poll(telegram.clone()));
        tracing::info!("telegram bot started");
        Ok(telegram)
    }

    pub fn attach_app(&self, state: AppState) {
        let _ = self.app.set(state);
    }

    pub fn bot(&self) -> Option<String> {
        self.bot.read().ok().and_then(|b| b.clone())
    }

    /// Show Telegram's native "typing..." indicator while computing an AI response.
    pub async fn send_typing(&self, chat_id: i64) {
        if let Err(e) = self.call("sendChatAction", json!({ "chat_id": chat_id, "action": "typing" })).await {
            tracing::debug!(chat = chat_id, error = %e, "sending telegram typing indicator");
        }
    }

    /// Split long replies cleanly under `MAX_TEXT` and enqueue them for paced delivery.
    pub fn enqueue_text(&self, chat_id: i64, text: String) {
        for chunk in crate::whale_alerts::split_telegram_chunks(&text, MAX_TEXT) {
            if self.out.try_send((chat_id, chunk, None)).is_err() {
                tracing::warn!(chat = chat_id, "telegram queue full, reply dropped");
            }
        }
    }

    /// Register WhaleTape's interactive slash commands in Telegram's native `/` menu.
    async fn register_commands(&self) {
        let body = json!({
            "commands": [
                { "command": "brief", "description": "Live whale, funding & liq-map brief (e.g. /brief BTC 15m)" },
                { "command": "scan", "description": "Rank all watched coins by confluence score" },
                { "command": "levels", "description": "Whale VWAPs, walls, OI buildup & standing liq magnets" },
                { "command": "watch", "description": "View or edit alert coins (e.g. /watch BTC 250k)" },
                { "command": "follow", "description": "Follow whale wallets for instant alerts (e.g. /follow 0x... 50k)" },
                { "command": "smart", "description": "Top Smart Money wallets on Hyperliquid (/smart 30d)" },
                { "command": "cohorts", "description": "Dynamic Smart Money cohorts (/cohorts BTC)" },
                { "command": "flips", "description": "Recent Smart Money consensus flips (/flips 24h BTC)" },
                { "command": "dex", "description": "Cross-DEX wallet positions & PnL (/dex gmx|lighter|drift <addr>)" },
                { "command": "shadow", "description": "Live Forward Shadow baskets & graduation gates (/shadow [id])" },
                { "command": "demote", "description": "Demote promoted shadow strategy to paper-only (/demote <id|all>)" },
                { "command": "regime", "description": "Deterministic market regime & playbook (/regime [COIN])" },
                { "command": "shield", "description": "Shield risk caps, HWM drawdown & 24h blocked orders" },
                { "command": "policy", "description": "Plain-English trading policy & permission boundaries" },
                { "command": "review", "description": "Night Shift post-trade diagnostic review (read-only)" },
                { "command": "kill", "description": "Emergency kill switch (/kill [flatten] [reason])" },
                { "command": "mm_kill", "description": "Emergency kill switch for live MM (/mm_kill [reason])" },
                { "command": "eval", "description": "System-1 scorecard & bake-off (/eval, /eval test BTC, /eval mode)" },
                { "command": "stats", "description": "Calibration scorecard (hit rate, Brier, MFE/MAE)" },
                { "command": "paper", "description": "Shadow paper-trade R-multiple scorecard & open positions" },
                { "command": "visual", "description": "Multimodal 3h heatmap sweep & structure check (BTC/ETH/SOL)" },
                { "command": "model", "description": "View or switch AI provider (auto, claude, openai, venice)" },
                { "command": "clear", "description": "Reset AI chat memory for this chat" },
                { "command": "help", "description": "Show WhaleTape bot commands & examples" },
                { "command": "stop", "description": "Stop alerts and unlink this chat" },
                { "command": "signout", "description": "Sign out every browser on your account" },
            ]
        });
        match self.call("setMyCommands", body).await {
            Ok(_) => tracing::info!("telegram bot slash commands registered"),
            Err(e) => tracing::warn!(error = %e, "registering telegram bot commands"),
        }
    }

    /// One Telegram method. The token is in the path, so an error from here is
    /// logged without the URL.
    async fn call(&self, method: &str, body: Value) -> anyhow::Result<Value> {
        let url = format!("https://api.telegram.org/bot{}/{method}", self.token);
        let res = self.http.post(url).header("content-type", "application/json").body(body.to_string()).send().await.map_err(|e| anyhow::anyhow!("{method}: {}", strip_token(&e.to_string(), &self.token)))?;
        let body: Value = serde_json::from_slice(&res.bytes().await?)?;
        // Too many: Telegram says how long to wait, and every message waits that long.
        if let Some(wait) = body["parameters"]["retry_after"].as_u64() {
            tracing::warn!(method, wait, "telegram asks to slow down");
            sleep(Duration::from_secs(wait.min(60))).await;
        }
        if body["ok"] != true {
            anyhow::bail!("{method}: {}", body["description"].as_str().unwrap_or("Telegram refused it"));
        }
        Ok(body["result"].clone())
    }

    /// Upload a PNG photo with an optional caption directly to one Telegram chat using
    /// `multipart/form-data` (zero extra crate dependencies; never logs the bot token).
    pub async fn send_photo(&self, chat_id: i64, filename: &str, png_bytes: &[u8], caption: &str) -> anyhow::Result<i64> {
        let boundary = format!("----WhaleTapeBoundary{}", fresh_code());
        let payload = build_multipart_photo(chat_id, caption, filename, png_bytes, &boundary);
        let url = format!("https://api.telegram.org/bot{}/sendPhoto", self.token);
        let res = self
            .http
            .post(url)
            .header("content-type", format!("multipart/form-data; boundary={boundary}"))
            .body(payload)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("sendPhoto: {}", strip_token(&e.to_string(), &self.token)))?;
        let body: Value = serde_json::from_slice(&res.bytes().await?)?;
        if let Some(wait) = body["parameters"]["retry_after"].as_u64() {
            tracing::warn!(method = "sendPhoto", wait, "telegram asks to slow down");
            sleep(Duration::from_secs(wait.min(60))).await;
        }
        if body["ok"] != true {
            anyhow::bail!("sendPhoto: {}", body["description"].as_str().unwrap_or("Telegram refused it"));
        }
        if let Err(e) = count_sent(&self.pool).await {
            tracing::warn!(error = %e, "counting a photo sent");
        }
        Ok(body["result"]["message_id"].as_i64().unwrap_or(0))
    }

    /// Send a PNG photo with caption to every unmuted Telegram chat linked to `owner`.
    pub async fn send_photo_to_owner(&self, owner: &str, filename: &str, png_bytes: &[u8], caption: &str) -> bool {
        let chats = match self.chats(owner).await {
            Ok(chats) => chats,
            Err(e) => {
                tracing::warn!(error = %e.1, "reading chats for photo alert");
                return false;
            }
        };
        let mut sent_any = false;
        for chat in chats.into_iter().filter(|c| !c.muted) {
            match self.send_photo(chat.chat_id, filename, png_bytes, caption).await {
                Ok(message_id) => {
                    sent_any = true;
                    if let Some(hours) = chat.clear_after_hours.filter(|_| message_id > 0) {
                        let clear_at = now_ms() + i64::from(hours.clamp(1, MAX_CLEAR_HOURS)) * 3_600_000;
                        if let Err(e) = remember(&self.pool, chat.chat_id, message_id, clear_at).await {
                            tracing::warn!(chat = chat.chat_id, error = %e, "keeping a photo message to clear");
                        }
                    }
                }
                Err(e) => tracing::warn!(chat = chat.chat_id, error = %e, "sending a telegram photo"),
            }
            sleep(SEND_GAP).await;
        }
        sent_any
    }

    /// A code for this browser, and the link that hands it to the bot.
    pub async fn link(&self, owner: &str, offset: i32, zone: Option<&str>) -> ApiResult<(String, String)> {
        let bot = self.bot().ok_or_else(|| ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "the bot has not answered yet — try again in a moment".into()))?;
        let code = mint_code(&self.pool, owner, offset, zone).await?;
        Ok((code.clone(), format!("https://t.me/{bot}?start={code}")))
    }

    /// The reader moved, or chose another zone: later messages follow it.
    pub async fn set_clock(&self, owner: &str, offset: i32, zone: Option<&str>) -> ApiResult<u64> {
        let client = self.pool.get().await?;
        Ok(client.execute("UPDATE telegram_chat SET utc_offset = $2, zone = $3 WHERE owner = $1", &[&owner, &offset, &zone]).await?)
    }

    /// How long a message stays in the chat before the bot takes it back.
    pub async fn set_clearing(&self, owner: &str, hours: Option<i32>) -> ApiResult<u64> {
        let hours = hours.map(|h| h.clamp(1, MAX_CLEAR_HOURS));
        let client = self.pool.get().await?;
        Ok(client.execute("UPDATE telegram_chat SET clear_after_hours = $2 WHERE owner = $1", &[&owner, &hours]).await?)
    }

    pub async fn chats(&self, owner: &str) -> ApiResult<Vec<Chat>> {
        let client = self.pool.get().await?;
        let rows = client.query("SELECT chat_id, name, linked_at, utc_offset, zone, clear_after_hours, muted FROM telegram_chat WHERE owner = $1 ORDER BY linked_at", &[&owner]).await?;
        Ok(rows.iter().map(|r| Chat { chat_id: r.get(0), name: r.get(1), linked_at: r.get(2), utc_offset: r.get(3), zone: r.get(4), clear_after_hours: r.get(5), muted: r.get(6) }).collect())
    }

    pub async fn set_muted(&self, owner: &str, chat_id: i64, muted: bool) -> ApiResult<bool> {
        let client = self.pool.get().await?;
        Ok(client.execute("UPDATE telegram_chat SET muted = $3 WHERE owner = $1 AND chat_id = $2", &[&owner, &chat_id, &muted]).await? > 0)
    }

    pub async fn unlink(&self, owner: &str, chat_id: i64) -> ApiResult<bool> {
        let client = self.pool.get().await?;
        Ok(client.execute("DELETE FROM telegram_chat WHERE owner = $1 AND chat_id = $2", &[&owner, &chat_id]).await? > 0)
    }

    /// Queue a message to every chat this browser has linked and not turned
    /// off, written in that chat's own hours; whether any was. Dropped when the
    /// queue is full: an alert is not worth stalling the watcher for.
    pub async fn send_to_owner(&self, owner: &str, text: impl Fn(i32) -> String) -> bool {
        let chats = match self.chats(owner).await {
            Ok(chats) => chats,
            Err(e) => {
                tracing::warn!(error = %e.1, "reading the chats to notify");
                return false;
            }
        };
        let mut told = false;
        for chat in chats.into_iter().filter(|c| !c.muted) {
            told = true;
            if self.out.try_send((chat.chat_id, text(chat.utc_offset), chat.clear_after_hours)).is_err() {
                tracing::warn!(chat = chat.chat_id, "telegram queue full, message dropped");
            }
        }
        told
    }
}

/// A code this browser can spend once, and a sweep of the stale ones.
async fn mint_code(pool: &deadpool_postgres::Pool, owner: &str, offset: i32, zone: Option<&str>) -> ApiResult<String> {
    let code = fresh_code();
    let client = pool.get().await?;
    client.execute("DELETE FROM telegram_link WHERE created_at < $1", &[&(now_ms() - CODE_GOOD_FOR)]).await?;
    client.execute("INSERT INTO telegram_link (code, owner, created_at, utc_offset, zone) VALUES ($1, $2, $3, $4, $5)", &[&code, &owner, &now_ms(), &offset, &zone]).await?;
    Ok(code)
}

/// Never let the token reach a log line, whatever an error says.
fn strip_token(message: &str, token: &str) -> String {
    message.replace(token, "…")
}

fn truncate_caption(caption: &str, max_chars: usize) -> String {
    let trimmed = caption.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let mut out: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Build an RFC 7578 `multipart/form-data` payload for Telegram `sendPhoto`.
pub fn build_multipart_photo(chat_id: i64, caption: &str, filename: &str, png_bytes: &[u8], boundary: &str) -> Vec<u8> {
    let safe_name: String = filename
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') { c } else { '_' })
        .collect();
    let safe_name = if safe_name.is_empty() { "heatmap.png".to_string() } else { safe_name };
    let cap = truncate_caption(caption, MAX_PHOTO_CAPTION_CHARS);
    let mut out = Vec::with_capacity(png_bytes.len() + cap.len() + 320);
    out.extend_from_slice(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"chat_id\"\r\n\r\n{chat_id}\r\n").as_bytes());
    if !cap.is_empty() {
        out.extend_from_slice(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"caption\"\r\n\r\n{cap}\r\n").as_bytes());
    }
    out.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"{safe_name}\"\r\nContent-Type: image/png\r\n\r\n"
        )
        .as_bytes(),
    );
    out.extend_from_slice(png_bytes);
    out.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    out
}

pub fn fresh_code() -> String {
    const ALPHABET: &[u8] = b"abcdefghijkmnopqrstuvwxyz23456789";
    let mut bytes = [0u8; CODE_LEN];
    getrandom::fill(&mut bytes).expect("the system's randomness");
    bytes.iter().map(|b| ALPHABET[*b as usize % ALPHABET.len()] as char).collect()
}

/// One message at a time, spaced out: Telegram counts messages per chat and
/// answers a burst with `429`.
async fn send_queued(telegram: Arc<Telegram>, mut rx: mpsc::Receiver<(i64, String, Option<i32>)>) {
    let mut last: std::collections::HashMap<i64, std::time::Instant> = std::collections::HashMap::new();
    while let Some((chat_id, text, clear_after)) = rx.recv().await {
        if let Some(wait) = last.get(&chat_id).map(|t| CHAT_GAP.saturating_sub(t.elapsed())).filter(|w| !w.is_zero()) {
            sleep(wait).await;
        }
        let body = json!({ "chat_id": chat_id, "text": text, "disable_web_page_preview": true });
        match telegram.call("sendMessage", body).await {
            // Only a message the bot can still name can be taken back later.
            Ok(sent) => {
                if let Err(e) = count_sent(&telegram.pool).await {
                    tracing::warn!(error = %e, "counting a message sent");
                }
                if let (Some(hours), Some(message_id)) = (clear_after, sent["message_id"].as_i64()) {
                    let clear_at = now_ms() + i64::from(hours.clamp(1, MAX_CLEAR_HOURS)) * 3_600_000;
                    if let Err(e) = remember(&telegram.pool, chat_id, message_id, clear_at).await {
                        tracing::warn!(chat = chat_id, error = %e, "keeping a message to clear");
                    }
                }
            }
            Err(e) => tracing::warn!(chat = chat_id, error = %e, "sending a telegram message"),
        }
        last.insert(chat_id, std::time::Instant::now());
        if last.len() > 10_000 {
            last.retain(|_, t| t.elapsed() < CHAT_GAP);
        }
        sleep(SEND_GAP).await;
    }
}

/// One more alert message sent today, UTC, for the status page.
async fn count_sent(pool: &deadpool_postgres::Pool) -> anyhow::Result<()> {
    let day = now_ms().div_euclid(86_400_000) * 86_400_000;
    let client = pool.get().await?;
    client.execute("INSERT INTO telegram_sent (day, sent) VALUES ($1, 1) ON CONFLICT (day) DO UPDATE SET sent = telegram_sent.sent + 1", &[&day]).await?;
    Ok(())
}

async fn remember(pool: &deadpool_postgres::Pool, chat_id: i64, message_id: i64, clear_at: i64) -> anyhow::Result<()> {
    let client = pool.get().await?;
    client
        .execute(
            "INSERT INTO telegram_message (chat_id, message_id, clear_at) VALUES ($1, $2, $3) ON CONFLICT (chat_id, message_id) DO NOTHING",
            &[&chat_id, &message_id, &clear_at],
        )
        .await?;
    Ok(())
}

/// Messages whose time is up, taken back so a chat does not fill with old
/// alerts. Telegram refuses one older than 48 hours, so the row goes either
/// way — a message left behind is only a message, and retrying it forever
/// would be noise in the log.
async fn sweep(telegram: Arc<Telegram>) {
    loop {
        sleep(SWEEP).await;
        let due = match take_due(&telegram.pool).await {
            Ok(due) => due,
            Err(e) => {
                tracing::warn!(error = %e, "reading the messages to clear");
                continue;
            }
        };
        for (chat_id, message_id) in due {
            if let Err(e) = telegram.call("deleteMessage", json!({ "chat_id": chat_id, "message_id": message_id })).await {
                tracing::debug!(chat = chat_id, error = %e, "clearing a telegram message");
            }
            sleep(SEND_GAP).await;
        }
    }
}

async fn take_due(pool: &deadpool_postgres::Pool) -> anyhow::Result<Vec<(i64, i64)>> {
    let client = pool.get().await?;
    let rows = client.query("DELETE FROM telegram_message WHERE clear_at <= $1 RETURNING chat_id, message_id", &[&now_ms()]).await?;
    Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// What one update carries, of the little this bot reads.
#[derive(Debug, PartialEq)]
pub struct Incoming {
    pub id: i64,
    pub chat_id: i64,
    pub name: Option<String>,
    pub text: String,
    /// The Telegram user who sent it, and whether it came in a private chat
    /// with the bot — where the chat's id is that user's.
    pub user: Option<i64>,
    pub private: bool,
}

pub fn read_updates(result: &Value) -> Vec<Incoming> {
    result
        .as_array()
        .map(|list| {
            list.iter()
                .filter_map(|u| {
                    let message = u.get("message").or_else(|| u.get("edited_message"))?;
                    let chat = message.get("chat")?;
                    Some(Incoming {
                        id: u["update_id"].as_i64()?,
                        chat_id: chat["id"].as_i64()?,
                        name: name_of(chat),
                        text: message["text"].as_str().unwrap_or_default().to_string(),
                        user: message["from"]["id"].as_i64(),
                        private: chat["type"] == "private",
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// How a chat or a user is named: their @handle, or their first name.
fn name_of(who: &Value) -> Option<String> {
    who["username"].as_str().map(|u| format!("@{u}")).or_else(|| who["first_name"].as_str().map(str::to_string))
}

/// A button pressed under one of the bot's messages.
#[derive(Debug, PartialEq)]
pub struct Pressed {
    /// The press's own id, to answer it by.
    pub id: String,
    pub user: i64,
    pub name: Option<String>,
    pub chat_id: i64,
    pub message_id: i64,
    pub data: String,
}

pub fn read_presses(result: &Value) -> Vec<Pressed> {
    result
        .as_array()
        .map(|list| {
            list.iter()
                .filter_map(|u| {
                    let press = u.get("callback_query")?;
                    let message = press.get("message")?;
                    Some(Pressed {
                        id: press["id"].as_str()?.to_string(),
                        user: press["from"]["id"].as_i64()?,
                        name: name_of(&press["from"]),
                        chat_id: message["chat"]["id"].as_i64()?,
                        message_id: message["message_id"].as_i64()?,
                        data: press["data"].as_str().unwrap_or_default().to_string(),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// A sign-in button's data: `in:<code>:y` or `in:<code>:n`.
pub fn sign_in_answer(data: &str) -> Option<(&str, bool)> {
    let rest = data.strip_prefix("in:")?;
    let (code, yes) = rest.rsplit_once(':')?;
    Some((code, match yes {
        "y" => true,
        "n" => false,
        _ => return None,
    }))
    .filter(|(code, _)| !code.is_empty() && code.len() <= 32)
}

/// The code in `/start <code>`, however the client spells the command.
pub fn start_code(text: &str) -> Option<&str> {
    let rest = text.strip_prefix("/start")?;
    // A client in a group spells it `/start@thebot code`.
    let rest = rest.strip_prefix('@').map_or(rest, |mention| mention.split_once(char::is_whitespace).map_or("", |(_, code)| code));
    Some(rest.trim()).filter(|c| !c.is_empty() && c.len() <= 64)
}

async fn poll(telegram: Arc<Telegram>) {
    let mut offset: i64 = 0;
    let mut quiet = false;
    loop {
        if telegram.bot().is_none() {
            match telegram.call("getMe", json!({})).await {
                Ok(me) => {
                    let name = me["username"].as_str().unwrap_or_default().to_string();
                    tracing::info!(bot = %name, "telegram bot connected");
                    if let Ok(mut bot) = telegram.bot.write() {
                        *bot = Some(name);
                    }
                    telegram.register_commands().await;
                }
                Err(e) => {
                    if !quiet {
                        tracing::warn!(error = %e, "telegram bot did not answer");
                        quiet = true;
                    }
                    sleep(Duration::from_secs(30)).await;
                    continue;
                }
            }
        }
        match telegram.call("getUpdates", json!({ "offset": offset, "timeout": POLL_SECS, "allowed_updates": ["message", "callback_query"] })).await {
            Ok(result) => {
                quiet = false;
                if let Some(last) = result.as_array().and_then(|l| l.iter().filter_map(|u| u["update_id"].as_i64()).max()) {
                    offset = last + 1;
                }
                for update in read_updates(&result) {
                    if let Some(reply) = handle(&telegram, &update).await {
                        let _ = telegram.out.try_send((update.chat_id, reply, None));
                    }
                }
                for press in read_presses(&result) {
                    pressed(&telegram, &press).await;
                }
            }
            Err(e) => {
                if !quiet {
                    tracing::warn!(error = %e, "polling telegram");
                    quiet = true;
                }
                sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

/// Strip an `@botusername` mention from a group message if present (case-insensitive).
fn strip_bot_mention(text: &str, bot_username: Option<&str>) -> Option<String> {
    let bot = bot_username?.trim();
    if bot.is_empty() {
        return None;
    }
    let needle = format!("@{}", bot.to_ascii_lowercase());
    let low = text.to_ascii_lowercase();
    let idx = low.find(&needle)?;
    let end = idx + needle.len();
    let mut out = String::with_capacity(text.len());
    out.push_str(&text[..idx]);
    out.push_str(&text[end..]);
    Some(out.trim().to_string())
}

async fn linked_owner(pool: &deadpool_postgres::Pool, chat_id: i64) -> Option<String> {
    let client = pool.get().await.ok()?;
    let row = client
        .query_opt(
            "SELECT owner FROM telegram_chat WHERE chat_id = $1 ORDER BY linked_at DESC LIMIT 1",
            &[&chat_id],
        )
        .await
        .ok()??;
    Some(row.get(0))
}

/// What the bot says back, if anything. Handles link/sign-in codes, `/stop`,
/// `/signout`, and — for linked chats — spawns non-blocking interactive
/// WhaleTape AI & slash-command replies.
async fn handle(telegram: &Arc<Telegram>, update: &Incoming) -> Option<String> {
    let trimmed = update.text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let cmd = crate::whale_alerts::parse_command(trimmed).map(|(c, _)| c);
    if cmd.as_deref() == Some("/signout") {
        return Some(sign_out_everywhere(telegram, update).await);
    }
    if cmd.as_deref() == Some("/stop") {
        if let Some(app) = telegram.app.get() {
            app.confluence_alerts.forget_telegram_chat(update.chat_id);
        }
        return Some(match forget(&telegram.pool, update.chat_id).await {
            Ok(0) => "This chat was not receiving alerts.".to_string(),
            Ok(_) => "Stopped. This chat will not receive alerts again until you link it from tradoor.".to_string(),
            Err(e) => {
                tracing::warn!(error = %e, "unlinking a chat");
                "Something went wrong here; try again in a moment.".to_string()
            }
        });
    }
    if let Some(code) = start_code(trimmed) {
        if let Some(code) = code.strip_prefix(account::START_PREFIX) {
            return ask_to_sign_in(telegram, update, code).await;
        }
        return Some(match claim(&telegram.pool, code, update).await {
            Ok(true) => "Linked. Your WhaleTape alerts will arrive here.\n\nYou can also chat with me anytime — ask about any coin (e.g. \"what is BTC doing?\") or send /help for commands. Send /stop to unlink.".to_string(),
            Ok(false) => "That link has expired or was already used. Press Connect Telegram in tradoor again.".to_string(),
            Err(e) => {
                tracing::warn!(error = %e, "linking a chat");
                "Something went wrong here; try the link again in a moment.".to_string()
            }
        });
    }

    // Linked chats get two-way WhaleTape AI Q&A and instant slash commands.
    if let Some(owner) = linked_owner(&telegram.pool, update.chat_id).await {
        let prompt = if update.private || trimmed.starts_with('/') {
            trimmed.to_string()
        } else if let Some(stripped) = strip_bot_mention(trimmed, telegram.bot().as_deref()) {
            stripped
        } else {
            // In a linked group chat, ignore ambient chatter not addressed to the bot.
            return None;
        };

        let Some(app) = telegram.app.get().cloned() else {
            return Some("WhaleTape is still starting up — try again in a second.".to_string());
        };
        let tg = telegram.clone();
        let chat_id = update.chat_id;
        let is_private = update.private;
        tokio::spawn(async move {
            tg.send_typing(chat_id).await;
            let reply = crate::whale_alerts::handle_telegram_chat(&app, chat_id, is_private, &owner, &prompt).await;
            tg.enqueue_text(chat_id, reply);
        });
        return None;
    }

    if update.private || cmd.as_deref() == Some("/start") {
        return Some("Open Settings in tradoor: Sign in with Telegram keeps your drawings and layout with this account, and Connect Telegram sends your alerts here.".to_string());
    }
    None
}

/// `/signout`: every browser signed in to the reader's account is signed out —
/// for a phone lost, from the one place still to hand. Only from a private chat.
async fn sign_out_everywhere(telegram: &Telegram, update: &Incoming) -> String {
    let Some(user) = update.user.filter(|_| update.private) else {
        return "Send /signout in a private chat with the bot.".to_string();
    };
    let owners: anyhow::Result<Vec<String>> = async {
        let client = telegram.pool.get().await?;
        Ok(client.query("SELECT owner FROM account WHERE telegram_user = $1", &[&user]).await?.iter().map(|r| r.get(0)).collect())
    }
    .await;
    let mut ended = 0;
    match owners {
        Ok(owners) if owners.is_empty() => return "You have no tradoor account to sign out of.".to_string(),
        Ok(owners) => {
            for owner in owners {
                match telegram.sessions.close_all(&owner).await {
                    Ok(n) => ended += n,
                    Err(e) => {
                        tracing::warn!(error = %e, "signing out from the bot");
                        return "Something went wrong here; send /signout again in a moment.".to_string();
                    }
                }
            }
        }
        Err(e) => {
            tracing::warn!(error = %e, "signing out from the bot");
            return "Something went wrong here; send /signout again in a moment.".to_string();
        }
    }
    match ended {
        0 => "No browser was signed in to your account.".to_string(),
        1 => "Signed out of 1 browser. Sign in again from Settings in tradoor.".to_string(),
        n => format!("Signed out of {n} browsers. Sign in again from Settings in tradoor."),
    }
}

/// A sign-in link opened: the reader is asked whether it was them, with a
/// button each way. Only in a private chat, where the chat is the reader's.
async fn ask_to_sign_in(telegram: &Telegram, update: &Incoming, code: &str) -> Option<String> {
    let Some(user) = update.user.filter(|_| update.private) else {
        return Some("Sign in from a private chat with the bot, not a group.".to_string());
    };
    let mode = match account::opened(&telegram.pool, code, user).await {
        Ok(Some(mode)) => mode,
        Ok(None) => return Some("That sign-in link has expired or was already used. Press Sign in with Telegram in tradoor again.".to_string()),
        Err(e) => {
            tracing::warn!(error = %e, "opening a sign-in");
            return Some("Something went wrong here; try the link again in a moment.".to_string());
        }
    };
    let (text, yes) = if mode == "link" {
        ("A browser signed in to a Tradoor Terminal account asked to add this Telegram as another way to sign in to it.\n\nWas this you, just now?", "Yes, link it")
    } else {
        ("A browser asked to sign in to tradoor as you. It will get your drawings, layout, watchlists and alerts.\n\nWas this you, just now?", "Yes, sign in")
    };
    let body = json!({
        "chat_id": update.chat_id,
        "text": text,
        "reply_markup": { "inline_keyboard": [[
            { "text": yes, "callback_data": format!("in:{code}:y") },
            { "text": "No", "callback_data": format!("in:{code}:n") },
        ]] },
    });
    if let Err(e) = telegram.call("sendMessage", body).await {
        tracing::warn!(error = %e, "asking to sign in");
    }
    None
}

/// A button pressed: a sign-in said yes or no to. The answer replaces the
/// question, so the buttons cannot be pressed twice.
async fn pressed(telegram: &Telegram, press: &Pressed) {
    let Some((code, yes)) = sign_in_answer(&press.data) else {
        let _ = telegram.call("answerCallbackQuery", json!({ "callback_query_id": press.id })).await;
        return;
    };
    let (toast, text) = if yes {
        match account::confirm(&telegram.pool, code, press.user, press.chat_id, press.name.as_deref()).await {
            // The id becomes an account's when the browser collects its session
            // (`Sessions::open`), not before: until then it is still that browser's
            // own, and a request it sends in between must not be refused.
            Ok(Some(account::Confirmed::SignedIn(owner))) => {
                tracing::debug!(owner = crate::api::short_owner(&owner), "sign-in confirmed, waiting for the browser");
                ("Signed in", "Signed in. Your drawings, layout and alerts are opening in that browser now, and your alerts come to this chat. Send /signout here to sign every browser out.")
            }
            Ok(Some(account::Confirmed::Linked)) => ("Linked", "Linked. This Telegram now also opens that Tradoor Terminal account, and its alerts come to this chat."),
            Ok(Some(account::Confirmed::Elsewhere)) => ("Already an account", "This Telegram already opens another Tradoor Terminal account. Go back to Settings → Account in that browser to choose which of the two to keep."),
            Ok(None) => ("Expired", "That sign-in has expired. Press Sign in with Telegram in tradoor again."),
            Err(e) => {
                tracing::warn!(error = %e, "confirming a sign-in");
                ("Try again", "Something went wrong here; press Sign in with Telegram in tradoor again.")
            }
        }
    } else {
        let _ = account::decline(&telegram.pool, code, press.user).await;
        ("Not signed in", "Not signed in. Nothing changed. If you did not ask for this, someone may have sent you their link — ignore it.")
    };
    let _ = telegram.call("answerCallbackQuery", json!({ "callback_query_id": press.id, "text": toast })).await;
    if let Err(e) = telegram.call("editMessageText", json!({ "chat_id": press.chat_id, "message_id": press.message_id, "text": text })).await {
        tracing::debug!(error = %e, "answering a sign-in");
    }
}

/// Spend the code and remember the chat. A code works once.
async fn claim(pool: &deadpool_postgres::Pool, code: &str, update: &Incoming) -> anyhow::Result<bool> {
    let client = pool.get().await?;
    let row = client.query_opt("DELETE FROM telegram_link WHERE code = $1 AND created_at > $2 RETURNING owner, utc_offset, zone", &[&code, &(now_ms() - CODE_GOOD_FOR)]).await?;
    let Some(row) = row else { return Ok(false) };
    let owner: String = row.get(0);
    let (offset, zone): (i32, Option<String>) = (row.get(1), row.get(2));
    client
        .execute(
            "INSERT INTO telegram_chat (owner, chat_id, name, linked_at, utc_offset, zone) VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (owner, chat_id) DO UPDATE SET name = EXCLUDED.name, utc_offset = EXCLUDED.utc_offset, zone = EXCLUDED.zone",
            &[&owner, &update.chat_id, &update.name, &now_ms(), &offset, &zone],
        )
        .await?;
    tracing::info!(chat = update.chat_id, "telegram chat linked");
    Ok(true)
}

async fn forget(pool: &deadpool_postgres::Pool, chat_id: i64) -> anyhow::Result<u64> {
    let client = pool.get().await?;
    Ok(client.execute("DELETE FROM telegram_chat WHERE chat_id = $1", &[&chat_id]).await?)
}

/// Offsets outside this are not a clock's, whatever the page said.
const MAX_OFFSET: i32 = 14 * 60;

/// Minutes east of UTC as the page writes them: `UTC`, `UTC+8`, `UTC-3:30`.
pub fn offset_label(minutes: i32) -> String {
    if minutes == 0 {
        return "UTC".to_string();
    }
    let (sign, m) = if minutes < 0 { ('-', -minutes) } else { ('+', minutes) };
    match (m / 60, m % 60) {
        (h, 0) => format!("UTC{sign}{h}"),
        (h, rest) => format!("UTC{sign}{h}:{rest:02}"),
    }
}

/// A time in the reader's own hours, named so there is no guessing which.
pub fn stamp(at: i64, offset: i32) -> String {
    let offset = offset.clamp(-MAX_OFFSET, MAX_OFFSET);
    format!("{} {}", iso_minute(at + i64::from(offset) * 60_000), offset_label(offset))
}

/// What an alert says when it fires, in the page's own wording and hours. The
/// chart at the front says which way the price came to the level, since a chat
/// message carries no colour of its own.
pub fn alert_text(market: &str, condition: &str, level: f64, value: f64, start: Option<f64>, message: Option<&str>, at: i64, offset: i32) -> String {
    let digits = Some(price_precision([level, value]));
    let way = match crate::alerts::rose(condition, level, start) {
        Some(true) => "🟢 ",
        Some(false) => "🔴 ",
        None => "",
    };
    let mut text = format!("{way}{} {} {}\nfired at {} — {}", tv_name(market), condition_label(condition), format_price(level, digits), format_price(value, digits), stamp(at, offset));
    if let Some(note) = message.map(str::trim).filter(|m| !m.is_empty()) {
        text.push('\n');
        text.push_str(note);
    }
    text.truncate(MAX_TEXT);
    text
}

/// A rule alert as the chat reads it: the market and timeframe, what the rule
/// is, and the close of the bar it fired on.
pub fn rule_text(market: &str, title: &str, timeframe: &str, close: f64, message: Option<&str>, at: i64, offset: i32) -> String {
    let digits = Some(price_precision([close]));
    let mut text = format!("{} {timeframe} · {title}\nclose {} — {}", tv_name(market), format_price(close, digits), stamp(at, offset));
    if let Some(note) = message.map(str::trim).filter(|m| !m.is_empty()) {
        text.push('\n');
        text.push_str(note);
    }
    text.truncate(MAX_TEXT);
    text
}

/// A script's text and the alert's own message, a line each, where there are any.
pub fn joined(text: Option<&str>, message: Option<&str>) -> Option<String> {
    let parts: Vec<String> = [text, message].into_iter().flatten().map(str::trim).filter(|t| !t.is_empty()).map(unlinked).collect();
    (!parts.is_empty()).then(|| parts.join("\n"))
}

/// A reader's own words with every address taken out: a message goes out under
/// the bot's name, and a chat linked by a trick must not become a way to send
/// someone a link they would trust.
pub fn unlinked(text: &str) -> String {
    text.lines()
        .map(|line| line.split(' ').map(|w| if crate::messenger::has_link(w) { "[link removed]" } else { w }).collect::<Vec<_>>().join(" "))
        .collect::<Vec<_>>()
        .join("\n")
}

/// A rule alert the server fired at a close, for the chat's one message about that close.
pub struct RuleFired {
    pub market: String,
    pub title: String,
    pub timeframe: String,
    pub close: f64,
    pub message: Option<String>,
}

/// What one reader's rule alerts that fired at one close say, as one message: a
/// move across the market is a message to the reader, not one an alert.
pub fn rule_batch_text(fired: &[RuleFired], at: i64, offset: i32) -> String {
    if let [one] = fired {
        return rule_text(&one.market, &one.title, &one.timeframe, one.close, one.message.as_deref(), at, offset);
    }
    let mut text = format!("{} alerts — {}", fired.len(), stamp(at, offset));
    for f in fired {
        let digits = Some(price_precision([f.close]));
        text += &format!("\n\n{} {} · {}\nclose {}", tv_name(&f.market), f.timeframe, f.title, format_price(f.close, digits));
        if let Some(note) = f.message.as_deref().map(str::trim).filter(|m| !m.is_empty()) {
            text.push('\n');
            text.push_str(note);
        }
    }
    if text.len() > MAX_TEXT {
        let mut cut = MAX_TEXT;
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
    }
    text
}

/// A market as TradingView names it: `BTCUSDT.P` for a perpetual.
fn tv_name(market: &str) -> String {
    match MarketRef::parse(market) {
        Some(m) if m.venue.id().ends_with("perp") => format!("{}.P", m.symbol),
        Some(m) => m.symbol,
        None => market.to_string(),
    }
}

fn condition_label(condition: &str) -> &str {
    match condition {
        "crossing" => "Crossing",
        "crossing_up" => "Crossing Up",
        "crossing_down" => "Crossing Down",
        "greater" => "Greater Than",
        "less" => "Less Than",
        other => other,
    }
}

/// Tell the reader an alert fired, wherever they asked to be told: `market` is
/// the one it fired on, a watchlist alert's own; `text` what a script's alert(…) said.
#[allow(clippy::too_many_arguments)]
pub async fn notify_fired(notify: Option<&Arc<crate::notify::Notifier>>, owner: &str, alert: &tokio_postgres::Row, market: &str, value: f64, at: i64, approach: Option<f64>, text: Option<&str>) {
    let Some(notify) = notify else { return };
    let (market, condition): (String, String) = (market.to_string(), alert.get(2));
    if crate::alerts::on_close(&condition) {
        let title = crate::alerts::title_of(alert).unwrap_or_else(|| "Indicator alert".into());
        let timeframe = alert.get::<_, Option<String>>(12).unwrap_or_default();
        let note = joined(text, alert.get::<_, Option<String>>(4).as_deref());
        notify.send_to_owner(owner, |offset| rule_text(&market, &title, &timeframe, value, note.as_deref(), at, offset)).await;
        return;
    }
    let (level, note, start): (f64, Option<String>, Option<f64>) = (alert.get(3), alert.get::<_, Option<String>>(4).map(|n| unlinked(&n)), alert.get(9));
    let from = start.or(approach);
    notify.send_to_owner(owner, |offset| alert_text(&market, &condition, level, value, from, note.as_deref(), at, offset)).await;
}

// ---------------------------------------------------------------- the API

/// `GET /api/telegram`: whether the bot is set up, and this browser's chats.
pub async fn status(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let Some(telegram) = state.telegram.as_ref() else {
        return Ok(Json(json!({ "enabled": false, "bot": null, "chats": [] })));
    };
    let chats = telegram.chats(&owner).await?;
    Ok(Json(json!({
        "enabled": true,
        "bot": telegram.bot(),
        "maxClearHours": MAX_CLEAR_HOURS,
        "chats": chats.iter().map(|c| json!({ "chatId": c.chat_id, "name": c.name, "linkedAt": c.linked_at, "offsetMinutes": c.utc_offset, "zone": c.zone, "clearAfterHours": c.clear_after_hours, "muted": c.muted })).collect::<Vec<_>>(),
    })))
}

fn enabled(state: &AppState) -> ApiResult<&Arc<Telegram>> {
    state.telegram.as_ref().ok_or_else(|| ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "this server has no Telegram bot set up".into()))
}

/// The clock a request carries: `{offsetMinutes, zone}`, both optional.
pub fn clock(body: &Value) -> (i32, Option<&str>) {
    let offset = body["offsetMinutes"].as_i64().unwrap_or(0).clamp(i64::from(-MAX_OFFSET), i64::from(MAX_OFFSET)) as i32;
    let zone = body["zone"].as_str().filter(|z| !z.is_empty() && z.len() <= 64);
    (offset, zone)
}

/// `POST /api/telegram/link`: a fresh code and the link that spends it. The
/// body carries the reader's clock, so the first message already reads right.
pub async fn link(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<Value>>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let body = body.map_or(Value::Null, |Json(b)| b);
    let (offset, zone) = clock(&body);
    let (code, url) = enabled(&state)?.link(&owner, offset, zone).await?;
    Ok(Json(json!({ "code": code, "url": url, "goodForMs": CODE_GOOD_FOR })))
}

/// `PATCH /api/telegram`: the reader's zone changed, or summer time moved it,
/// or they chose how long a message stays in the chat.
pub async fn set_clock(State(state): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let telegram = enabled(&state)?;
    let mut changed = 0;
    if body.get("offsetMinutes").is_some() || body.get("zone").is_some() {
        let (offset, zone) = clock(&body);
        changed = telegram.set_clock(&owner, offset, zone).await?;
    }
    if let Some(hours) = body.get("clearAfterHours") {
        let hours = match hours {
            Value::Null => None,
            v => Some(v.as_i64().filter(|h| *h > 0).ok_or_else(|| ApiError::bad_request("clearAfterHours must be hours above zero, or null to keep messages"))? as i32),
        };
        changed = telegram.set_clearing(&owner, hours).await?;
    }
    Ok(Json(json!({ "chats": changed })))
}

/// `POST /api/telegram/test`: one message, to see that it arrives.
pub async fn test(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let telegram = enabled(&state)?;
    let chats = telegram.chats(&owner).await?;
    if chats.is_empty() {
        return Err(ApiError::bad_request("no chat is linked to this browser yet"));
    }
    let now = now_ms();
    telegram.send_to_owner(&owner, |offset| format!("tradoor test message — {}. Alerts will arrive like this.", stamp(now, offset))).await;
    Ok(Json(json!({ "sent": chats.len() })))
}

/// `PATCH /api/telegram/{chat_id}`: `{muted}` turns one chat off or back on.
pub async fn set_muted(State(state): State<AppState>, headers: HeaderMap, Path(chat_id): Path<i64>, Json(body): Json<Value>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let muted = body["muted"].as_bool().ok_or_else(|| ApiError::bad_request("muted must be true or false"))?;
    let changed = enabled(&state)?.set_muted(&owner, chat_id, muted).await?;
    Ok(Json(json!({ "changed": changed })))
}

/// `DELETE /api/telegram/{chat_id}`: stop sending to one chat.
pub async fn unlink(State(state): State<AppState>, headers: HeaderMap, Path(chat_id): Path<i64>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let gone = enabled(&state)?.unlink(&owner, chat_id).await?;
    Ok(Json(json!({ "unlinked": gone })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_alert_reads_the_way_the_page_writes_it() {
        let at = tradoor_core::time::parse_iso("2026-09-24T22:05:00Z").unwrap();
        let text = alert_text("binance-perp:BTCUSDT", "crossing", 83_520.5, 83_734.9, None, None, at, 0);
        assert_eq!(text, "BTCUSDT.P Crossing 83,520.50\nfired at 83,734.90 — 2026-09-24 22:05 UTC", "a bare crossing with nothing to compare says no way");
        let noted = alert_text("bybit-spot:SOLUSDT", "greater", 114.8, 115.2, None, Some("  take the swing  "), at, 0);
        assert_eq!(noted, "🟢 SOLUSDT Greater Than 114.80\nfired at 115.20 — 2026-09-24 22:05 UTC\ntake the swing");
        let fell = alert_text("binance-perp:BTCUSDT", "crossing", 80_000.0, 79_990.0, Some(83_000.0), None, at, 0);
        assert!(fell.starts_with("🔴 BTCUSDT.P Crossing"), "set below the price and reached: a fall");
    }

    #[test]
    fn a_rule_alert_names_its_rule_and_the_close_it_fired_on() {
        let at = tradoor_core::time::parse_iso("2026-09-24T22:05:00Z").unwrap();
        let text = rule_text("binance-perp:BTCUSDT", "RSI 14 Crossing Down 30", "4h", 83_734.9, Some(" watch the bounce "), at, 0);
        assert_eq!(text, "BTCUSDT.P 4h · RSI 14 Crossing Down 30\nclose 83,734.90 — 2026-09-24 22:05 UTC\nwatch the bounce");
    }

    #[test]
    fn a_readers_own_words_go_out_with_no_address_in_them() {
        assert_eq!(unlinked("buy now https://evil.example/x\nor t.me/scam ok"), "buy now [link removed]\nor [link removed] ok");
        assert_eq!(unlinked("RSI 28.5 at 51,000.10 $BTC"), "RSI 28.5 at 51,000.10 $BTC");
        assert_eq!(joined(Some("see www.evil.com"), Some("note")).as_deref(), Some("see [link removed]\nnote"));
    }

    #[test]
    fn rule_alerts_fired_at_one_close_go_as_one_message() {
        let at = tradoor_core::time::parse_iso("2026-09-24T22:00:00Z").unwrap();
        let fired = |market: &str, title: &str| RuleFired { market: market.into(), title: title.into(), timeframe: "1h".into(), close: 100.5, message: None };
        let one = rule_batch_text(&[fired("binance-perp:BTCUSDT", "RSI 14 Crossing Down 30")], at, 0);
        assert_eq!(one, "BTCUSDT.P 1h · RSI 14 Crossing Down 30\nclose 100.50 — 2026-09-24 22:00 UTC");
        let two = rule_batch_text(&[fired("binance-perp:BTCUSDT", "RSI 14 Crossing Down 30"), fired("bybit-spot:ETHUSDT", "Volume Greater Than 2× average of 20")], at, 0);
        assert_eq!(two, "2 alerts — 2026-09-24 22:00 UTC\n\nBTCUSDT.P 1h · RSI 14 Crossing Down 30\nclose 100.50\n\nETHUSDT 1h · Volume Greater Than 2× average of 20\nclose 100.50");
    }

    #[test]
    fn a_message_is_written_in_the_readers_own_hours() {
        let at = tradoor_core::time::parse_iso("2026-09-24T22:05:00Z").unwrap();
        assert_eq!(stamp(at, 8 * 60), "2026-09-25 06:05 UTC+8", "a day later where they are");
        assert_eq!(stamp(at, -4 * 60), "2026-09-24 18:05 UTC-4");
        assert_eq!(stamp(at, 5 * 60 + 30), "2026-09-25 03:35 UTC+5:30");
        assert_eq!(stamp(at, 0), "2026-09-24 22:05 UTC");
        assert_eq!(stamp(at, 99 * 60), stamp(at, MAX_OFFSET), "nothing beyond a real offset is one");
        assert!(alert_text("binance-perp:BTCUSDT", "less", 1.0, 0.9, None, None, at, 7 * 60).ends_with("2026-09-25 05:05 UTC+7"));
    }

    #[test]
    fn the_bot_reads_a_code_and_nothing_else() {
        assert_eq!(start_code("/start ab23cd45"), Some("ab23cd45"));
        assert_eq!(start_code("/start@tradoor_bot ab23cd45"), Some("ab23cd45"));
        assert_eq!(start_code("/start"), None, "no code: the bot explains itself instead");
        assert_eq!(start_code("hello"), None);
        assert_eq!(start_code(&format!("/start {}", "x".repeat(65))), None, "nothing that long is a code of ours");
    }

    #[test]
    fn updates_are_read_and_the_rest_ignored() {
        let result = json!([
            { "update_id": 7, "message": { "chat": { "id": 42, "type": "private", "username": "ricky" }, "from": { "id": 42 }, "text": "/start abc" } },
            { "update_id": 8, "message": { "chat": { "id": -43, "type": "group", "first_name": "Olivia" } } },
            { "update_id": 9, "channel_post": { "chat": { "id": 44 }, "text": "hi" } },
            { "update_id": 10, "callback_query": { "id": "77", "from": { "id": 42, "username": "ricky" }, "message": { "message_id": 5, "chat": { "id": 42 } }, "data": "in:abc:y" } },
        ]);
        let updates = read_updates(&result);
        assert_eq!(updates.len(), 2, "a channel post or a press is not a message to the bot");
        assert_eq!(updates[0], Incoming { id: 7, chat_id: 42, name: Some("@ricky".into()), text: "/start abc".into(), user: Some(42), private: true });
        assert_eq!((updates[1].text.as_str(), updates[1].private), ("", false), "a message with no text still names its chat");
        assert_eq!(read_updates(&json!({})), vec![]);
        let presses = read_presses(&result);
        assert_eq!(presses, [Pressed { id: "77".into(), user: 42, name: Some("@ricky".into()), chat_id: 42, message_id: 5, data: "in:abc:y".into() }]);
        assert_eq!(updates[1].name.as_deref(), Some("Olivia"), "a first name is a name, not a handle");
    }

    #[test]
    fn a_sign_in_button_says_which_code_and_which_way() {
        assert_eq!(sign_in_answer("in:ab23cd45:y"), Some(("ab23cd45", true)));
        assert_eq!(sign_in_answer("in:ab23cd45:n"), Some(("ab23cd45", false)));
        assert_eq!(sign_in_answer("in:ab23cd45:maybe"), None);
        assert_eq!(sign_in_answer("in::y"), None);
        assert_eq!(sign_in_answer("other"), None);
        assert_eq!(start_code(&format!("/start {}ab23cd45", account::START_PREFIX)).and_then(|c| c.strip_prefix(account::START_PREFIX)), Some("ab23cd45"));
    }

    #[test]
    fn a_code_is_short_unguessable_and_easy_to_read() {
        let code = fresh_code();
        assert_eq!(code.len(), CODE_LEN);
        assert!(code.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()));
        assert!(!code.contains('l') && !code.contains('0') && !code.contains('1'), "letters a digit could be mistaken for are left out");
        assert_ne!(code, fresh_code());
    }

    /// Needs a Postgres at DATABASE_URL with the schema applied; run with
    /// `cargo test -p tradoor-server -- --ignored`.
    #[tokio::test]
    #[ignore = "needs a Postgres at DATABASE_URL"]
    async fn a_code_links_one_chat_once() {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let pool = deadpool_postgres::Config { url: Some(url), ..Default::default() }.create_pool(Some(deadpool_postgres::Runtime::Tokio1), tokio_postgres::NoTls).unwrap();
        const OWNER: &str = "zz-test-telegram-01";
        let chat = -4_242_424_242;
        let client = pool.get().await.unwrap();
        client.execute("DELETE FROM telegram_chat WHERE owner = $1 OR chat_id = $2", &[&OWNER, &chat]).await.unwrap();
        client.execute("DELETE FROM telegram_link WHERE owner = $1", &[&OWNER]).await.unwrap();

        let code = mint_code(&pool, OWNER, 8 * 60, Some("Asia/Singapore")).await.unwrap();
        let update = Incoming { id: 1, chat_id: chat, name: Some("ricky".into()), text: format!("/start {code}"), user: None, private: false };
        assert!(claim(&pool, &code, &update).await.unwrap(), "the code links the chat");
        assert!(!claim(&pool, &code, &update).await.unwrap(), "and is spent");
        assert!(!claim(&pool, "neverminted", &update).await.unwrap());

        let rows = client.query("SELECT chat_id, name, utc_offset, zone FROM telegram_chat WHERE owner = $1", &[&OWNER]).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].get::<_, i64>(0), rows[0].get::<_, Option<String>>(1)), (chat, Some("ricky".into())));
        assert_eq!((rows[0].get::<_, i32>(2), rows[0].get::<_, Option<String>>(3)), (8 * 60, Some("Asia/Singapore".into())), "the clock the link carried");

        // A message kept for clearing goes when its time is up, and only then.
        remember(&pool, chat, 501, now_ms() - 1_000).await.unwrap();
        remember(&pool, chat, 502, now_ms() + 3_600_000).await.unwrap();
        let due = take_due(&pool).await.unwrap();
        assert_eq!(due, [(chat, 501)], "only the one whose time has passed");
        assert_eq!(take_due(&pool).await.unwrap(), [], "and it is taken once");
        client.execute("DELETE FROM telegram_message WHERE chat_id = $1", &[&chat]).await.unwrap();

        assert_eq!(forget(&pool, chat).await.unwrap(), 1, "/stop ends it");
        let left: i64 = client.query_one("SELECT count(*) FROM telegram_chat WHERE owner = $1", &[&OWNER]).await.unwrap().get(0);
        assert_eq!(left, 0);
        client.execute("DELETE FROM telegram_link WHERE owner = $1", &[&OWNER]).await.unwrap();
    }

    #[test]
    fn the_token_never_reaches_a_log_line() {
        let token = "123456:AAHsecret";
        assert_eq!(strip_token(&format!("error sending request for url (https://api.telegram.org/bot{token}/getMe)"), token), "error sending request for url (https://api.telegram.org/bot…/getMe)");
    }

    #[test]
    fn group_bot_mention_is_stripped_case_insensitively() {
        assert_eq!(
            strip_bot_mention("@MarketIntelligenceOS_Bot what is BTC doing?", Some("marketintelligenceos_bot")),
            Some("what is BTC doing?".to_string())
        );
        assert_eq!(
            strip_bot_mention("hey everyone", Some("marketintelligenceos_bot")),
            None
        );
    }

    #[test]
    fn multipart_photo_encodes_fields_caption_limit_and_png_bytes() {
        let png = b"\x89PNG\r\n\x1a\nfake-image-bytes";
        let long_cap = format!("🟢 {}", "α".repeat(1100));
        let body = build_multipart_photo(12345, &long_cap, "btc heatmap\".png", png, "BOUND123");
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("--BOUND123\r\nContent-Disposition: form-data; name=\"chat_id\"\r\n\r\n12345\r\n"));
        assert!(text.contains("Content-Disposition: form-data; name=\"photo\"; filename=\"btc_heatmap_.png\"\r\nContent-Type: image/png\r\n\r\n"));
        assert!(text.ends_with("\r\n--BOUND123--\r\n"));
        assert!(body.windows(png.len()).any(|w| w == png));
        let cap = truncate_caption(&long_cap, MAX_PHOTO_CAPTION_CHARS);
        assert_eq!(cap.chars().count(), MAX_PHOTO_CAPTION_CHARS);
        assert!(cap.ends_with('…'));
    }
}
