//! Alerts on Discord, for readers whose network blocks Telegram.
//!
//! A bot can only write to someone it shares a server with, so connecting does
//! both at once: Settings opens Discord's authorize page (`identify` and
//! `guilds.join`) with a one-use state minted here, Discord sends the reader back
//! to `/api/discord/callback`, and the server adds them to the Tradoor server,
//! opens a direct message with them and keeps its id. Alerts go there.
//!
//! Everything is plain REST, so nothing holds a connection open; Discord only
//! asks a bot to have identified on its gateway once before it may send, which
//! `identify_once` does at start. The token and secret come from the
//! environment and are never logged.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tradoor_store::now_ms;

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::dns::Doh;
use crate::notify::Outcome;
use crate::telegram::{clock, fresh_code, stamp};

const API: &str = "https://discord.com/api/v10";
const GATEWAY: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
/// How long an authorize page may stay open before its state is no good.
const STATE_GOOD_FOR: i64 = 15 * 60_000;
/// Discord allows a bot fifty requests a second, and five messages in five
/// seconds to one channel; these stay under both.
const SEND_GAP: Duration = Duration::from_millis(100);
const CHANNEL_GAP: Duration = Duration::from_millis(1100);
/// Messages waiting to go out; past this they are dropped, as on Telegram.
const QUEUE: usize = 8192;
/// Discord's limit is 2000 characters a message.
const MAX_TEXT: usize = 1900;
/// The message flag that keeps a chart link from unfolding into a preview.
const SUPPRESS_EMBEDS: u64 = 1 << 2;
/// Discord's answer when the user does not take direct messages from the server.
const CANNOT_MESSAGE: i64 = 50007;
/// Discord's answer when the bot shares no server with the user: the bot is not
/// in the Tradoor server, or adding the user to it failed.
const NO_MUTUAL_GUILD: i64 = 50278;

/// What to tell a reader whose message Discord would not deliver.
fn undelivered(e: &Refused) -> String {
    match e.code {
        CANNOT_MESSAGE => "Discord will not let the bot message you. In Discord, open the Tradoor Terminal server's menu → Privacy Settings and turn on Direct Messages, then press Send a test in Settings.".into(),
        NO_MUTUAL_GUILD => "The bot could not add you to the Tradoor Terminal server, so it may not message you yet. This is on our side; try again later.".into(),
        _ => format!("Discord refused the message: {}.", e.message),
    }
}

pub struct User {
    pub user_id: i64,
    pub name: Option<String>,
    pub dm_channel: i64,
    pub linked_at: i64,
    pub utc_offset: i32,
    pub zone: Option<String>,
    pub muted: bool,
}

pub struct Discord {
    http: reqwest::Client,
    token: String,
    client_id: String,
    client_secret: String,
    guild: String,
    pool: deadpool_postgres::Pool,
    out: mpsc::Sender<(i64, String)>,
}

/// A refusal from Discord: the HTTP status and Discord's own error code.
#[derive(Debug)]
pub struct Refused {
    pub status: u16,
    pub code: i64,
    pub message: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({}, code {})", self.message, self.status, self.code)
    }
}

impl Discord {
    pub fn start(pool: deadpool_postgres::Pool, token: String, client_id: String, client_secret: String, guild: String, doh: &Arc<Doh>) -> anyhow::Result<Arc<Self>> {
        let http = reqwest::Client::builder().dns_resolver(doh.resolver()).timeout(Duration::from_secs(20)).build()?;
        let (out, rx) = mpsc::channel(QUEUE);
        let discord = Arc::new(Self { http, token, client_id, client_secret, guild, pool, out });
        tokio::spawn(send_queued(discord.clone(), rx));
        let (doh, token) = (doh.clone(), discord.token.clone());
        tokio::spawn(async move {
            match timeout(Duration::from_secs(30), identify_once(&doh, &token)).await {
                Ok(Ok(name)) => tracing::info!(bot = %name, "discord bot started"),
                Ok(Err(e)) => tracing::warn!(error = %strip(&e.to_string(), &token), "identifying the discord bot"),
                Err(_) => tracing::warn!("identifying the discord bot timed out"),
            }
        });
        Ok(discord)
    }

    /// One call as the bot. Errors carry Discord's code, never the token.
    async fn bot(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> Result<Value, Refused> {
        let mut req = self.http.request(method, format!("{API}{path}")).header("authorization", format!("Bot {}", self.token));
        if let Some(body) = body {
            req = req.header("content-type", "application/json").body(body.to_string());
        }
        answer(req.send().await, &self.token).await
    }

    pub async fn users(&self, owner: &str) -> ApiResult<Vec<User>> {
        let client = self.pool.get().await?;
        let rows = client.query("SELECT user_id, name, dm_channel, linked_at, utc_offset, zone, muted FROM discord_user WHERE owner = $1 ORDER BY linked_at", &[&owner]).await?;
        Ok(rows.iter().map(|r| User { user_id: r.get(0), name: r.get(1), dm_channel: r.get(2), linked_at: r.get(3), utc_offset: r.get(4), zone: r.get(5), muted: r.get(6) }).collect())
    }

    pub async fn set_clock(&self, owner: &str, offset: i32, zone: Option<&str>) -> ApiResult<u64> {
        let client = self.pool.get().await?;
        Ok(client.execute("UPDATE discord_user SET utc_offset = $2, zone = $3 WHERE owner = $1", &[&owner, &offset, &zone]).await?)
    }

    pub async fn set_muted(&self, owner: &str, user_id: i64, muted: bool) -> ApiResult<bool> {
        let client = self.pool.get().await?;
        Ok(client.execute("UPDATE discord_user SET muted = $3 WHERE owner = $1 AND user_id = $2", &[&owner, &user_id, &muted]).await? > 0)
    }

    /// Stop sending to one user. They stay in the Tradoor server: leaving it is theirs.
    pub async fn unlink(&self, owner: &str, user_id: i64) -> ApiResult<bool> {
        let client = self.pool.get().await?;
        Ok(client.execute("DELETE FROM discord_user WHERE owner = $1 AND user_id = $2", &[&owner, &user_id]).await? > 0)
    }

    /// Queue a message to every user this browser connected and left on,
    /// written in their own hours; whether any was.
    pub async fn send_to_owner(&self, owner: &str, text: impl Fn(i32) -> String) -> bool {
        let users = match self.users(owner).await {
            Ok(users) => users,
            Err(e) => {
                tracing::warn!(error = %e.1, "reading the discord users to notify");
                return false;
            }
        };
        let mut told = false;
        for user in users.into_iter().filter(|u| !u.muted) {
            told = true;
            if self.out.try_send((user.dm_channel, text(user.utc_offset))).is_err() {
                tracing::warn!(user = user.user_id, "discord queue full, message dropped");
            }
        }
        told
    }

    /// One message, now rather than queued, for the answer it gets.
    async fn send_now(&self, channel: i64, text: &str) -> Result<Value, Refused> {
        let body = json!({ "content": clip(text), "flags": SUPPRESS_EMBEDS, "allowed_mentions": { "parse": [] } });
        self.bot(reqwest::Method::POST, &format!("/channels/{channel}/messages"), Some(body)).await
    }

    /// Discord's authorize page for this browser, coming back to `redirect`:
    /// to connect alerts (`notify`), to sign in (`signin`), or to add Discord to
    /// the account the session `session_hash` is signed in to (`link`).
    pub async fn link(&self, owner: &str, redirect: &str, offset: i32, zone: Option<&str>, mode: &str, session_hash: Option<&str>) -> ApiResult<String> {
        let state = fresh_code();
        let client = self.pool.get().await?;
        client.execute("DELETE FROM discord_link WHERE created_at < $1", &[&(now_ms() - STATE_GOOD_FOR)]).await?;
        client
            .execute(
                "INSERT INTO discord_link (state, owner, redirect, created_at, utc_offset, zone, mode, session_hash) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                &[&state, &owner, &redirect, &now_ms(), &offset, &zone, &mode, &session_hash],
            )
            .await?;
        Ok(authorize_url(&self.client_id, redirect, &state))
    }

    /// The reader said yes on Discord's page: who they are, into the server,
    /// a direct message opened; then, by what was asked, an account signed in
    /// to or a key linked; and a first message.
    async fn finish(&self, code: &str, state: &str, sessions: &crate::session::Sessions) -> anyhow::Result<Finished> {
        let row = {
            let client = self.pool.get().await?;
            // Spent at once: a callback opened twice does the work once.
            client
                .query_opt(
                    "UPDATE discord_link SET finished = true WHERE state = $1 AND NOT finished AND created_at >= $2 RETURNING owner, redirect, utc_offset, zone, mode, session_hash",
                    &[&state, &(now_ms() - STATE_GOOD_FOR)],
                )
                .await?
        };
        let Some(row) = row else { return Ok(Finished::Stale) };
        let (asker, redirect, offset, zone): (String, String, i32, Option<String>) = (row.get(0), row.get(1), row.get(2), row.get(3));
        let (mode, session_hash): (String, Option<String>) = (row.get(4), row.get(5));
        let site = redirect.trim_end_matches(CALLBACK_PATH).to_string();

        let form = form(&[("client_id", &self.client_id), ("client_secret", &self.client_secret), ("grant_type", "authorization_code"), ("code", code), ("redirect_uri", &redirect)]);
        let req = self.http.post(format!("{API}/oauth2/token")).header("content-type", "application/x-www-form-urlencoded").body(form);
        let grant = answer(req.send().await, &self.client_secret).await.map_err(|e| anyhow::anyhow!("token: {e}"))?;
        let access = grant["access_token"].as_str().ok_or_else(|| anyhow::anyhow!("token: no access token"))?.to_string();

        let me = answer(self.http.get(format!("{API}/users/@me")).bearer_auth(&access).send().await, &access).await.map_err(|e| anyhow::anyhow!("users/@me: {e}"))?;
        let user_id: i64 = me["id"].as_str().and_then(|id| id.parse().ok()).ok_or_else(|| anyhow::anyhow!("users/@me: no id"))?;
        let name = me["global_name"].as_str().or_else(|| me["username"].as_str()).map(|n| n.chars().take(64).collect::<String>());
        let subject = user_id.to_string();

        // Whose account this Discord is a key to, and whose alerts its messages are.
        let client = self.pool.get().await?;
        let held: Option<String> = client.query_opt("SELECT owner FROM account WHERE provider = 'discord' AND subject = $1", &[&subject]).await?.map(|r| r.get(0));
        let (alerts_for, outcome) = match mode.as_str() {
            "signin" => {
                let owner = match held {
                    Some(owner) => owner,
                    None => {
                        // A first sign-in makes the asking browser's id the account's, as Telegram's does.
                        client
                            .execute(
                                "INSERT INTO account (provider, subject, owner, name, since, seen_at) VALUES ('discord', $1, $2, $3, $4, $4) ON CONFLICT (provider, subject) DO NOTHING",
                                &[&subject, &asker, &name, &now_ms()],
                            )
                            .await?;
                        // Locked as an account's when the browser collects its session, not before.
                        asker.clone()
                    }
                };
                tracing::info!(owner = crate::api::short_owner(&owner), "signed in with discord");
                (Some(owner.clone()), json!({ "state": "signedin", "owner": owner }))
            }
            "link" => {
                // The session that asked must still be this account's.
                let live = session_hash.as_deref().and_then(|h| sessions.live_hash(h));
                if live.as_deref() != Some(asker.as_str()) {
                    (None, json!({ "state": "gone" }))
                } else {
                    match held {
                        Some(other) if other != asker => {
                            let offer = crate::account::offer(&client, session_hash.as_deref().unwrap_or_default(), &asker, &other).await?;
                            (None, json!({ "state": "elsewhere", "offer": offer }))
                        }
                        held => {
                            if held.is_none() {
                                client
                                    .execute(
                                        "INSERT INTO account (provider, subject, owner, name, since, seen_at) VALUES ('discord', $1, $2, $3, $4, $4) ON CONFLICT (provider, subject) DO NOTHING",
                                        &[&subject, &asker, &name, &now_ms()],
                                    )
                                    .await?;
                            }
                            tracing::info!(owner = crate::api::short_owner(&asker), "discord linked to an account");
                            (Some(asker.clone()), json!({ "state": "linked" }))
                        }
                    }
                }
            }
            _ => (Some(asker.clone()), json!({ "state": "connected" })),
        };
        client.execute("UPDATE discord_link SET outcome = $2 WHERE state = $1", &[&state, &outcome]).await?;
        let Some(owner) = alerts_for else {
            return Ok(Finished::Done { mode, outcome: outcome["state"].as_str().unwrap_or_default().to_string(), name, undelivered: None, site });
        };

        // Already a member answers 204; either way they can be written to then.
        if let Err(e) = self.bot(reqwest::Method::PUT, &format!("/guilds/{}/members/{user_id}", self.guild), Some(json!({ "access_token": access }))).await {
            // Unknown Guild here means the bot was never invited to it, or the id is wrong.
            tracing::warn!(error = %e, guild = %self.guild, "adding a discord user to the server");
        }
        let dm = self.bot(reqwest::Method::POST, "/users/@me/channels", Some(json!({ "recipient_id": subject }))).await.map_err(|e| anyhow::anyhow!("opening a direct message: {e}"))?;
        let dm_channel: i64 = dm["id"].as_str().and_then(|id| id.parse().ok()).ok_or_else(|| anyhow::anyhow!("opening a direct message: no id"))?;
        client
            .execute(
                "INSERT INTO discord_user (owner, user_id, name, dm_channel, linked_at, utc_offset, zone) VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (owner, user_id) DO UPDATE SET name = $3, dm_channel = $4, utc_offset = $6, zone = $7, muted = false",
                &[&owner, &user_id, &name, &dm_channel, &now_ms(), &offset, &zone],
            )
            .await?;
        let hello = format!("Tradoor Terminal is connected — {}. Your alerts will arrive here.", stamp(now_ms(), offset));
        let undelivered = match self.send_now(dm_channel, &hello).await {
            Ok(_) => None,
            Err(e) => {
                tracing::warn!(error = %e, "sending the first discord message");
                Some(undelivered(&e))
            }
        };
        Ok(Finished::Done { mode, outcome: outcome["state"].as_str().unwrap_or_default().to_string(), name, undelivered, site })
    }
}

enum Finished {
    Stale,
    /// What was asked, how it ended (`connected`, `signedin`, `linked`,
    /// `elsewhere`, `gone`), and why the first message did not arrive, if not.
    Done { mode: String, outcome: String, name: Option<String>, undelivered: Option<String>, site: String },
}

/// Where Discord sends the reader back to, on whichever site they came from.
pub const CALLBACK_PATH: &str = "/api/discord/callback";

async fn answer(res: reqwest::Result<reqwest::Response>, secret: &str) -> Result<Value, Refused> {
    let res = res.map_err(|e| Refused { status: 0, code: 0, message: strip(&e.to_string(), secret) })?;
    let status = res.status();
    let bytes = res.bytes().await.map_err(|e| Refused { status: status.as_u16(), code: 0, message: strip(&e.to_string(), secret) })?;
    let body: Value = if bytes.is_empty() { Value::Null } else { serde_json::from_slice(&bytes).unwrap_or(Value::Null) };
    if status.is_success() {
        return Ok(body);
    }
    let message = body["message"].as_str().or_else(|| body["error_description"].as_str()).or_else(|| body["error"].as_str()).unwrap_or("Discord refused it");
    Err(Refused { status: status.as_u16(), code: body["code"].as_i64().unwrap_or(0), message: strip(message, secret) })
}

/// One message at a time, spaced out, and waiting when Discord says to.
async fn send_queued(discord: Arc<Discord>, mut rx: mpsc::Receiver<(i64, String)>) {
    let mut last: std::collections::HashMap<i64, std::time::Instant> = std::collections::HashMap::new();
    while let Some((channel, text)) = rx.recv().await {
        if let Some(wait) = last.get(&channel).map(|t| CHANNEL_GAP.saturating_sub(t.elapsed())).filter(|w| !w.is_zero()) {
            sleep(wait).await;
        }
        let outcome = match discord.send_now(channel, &text).await {
            Ok(_) => Outcome::Sent,
            Err(e) if e.status == 429 => {
                tracing::warn!(channel, "discord asks to slow down");
                sleep(Duration::from_secs(2)).await;
                Outcome::Failed
            }
            Err(e) => {
                tracing::warn!(channel, error = %e, "sending a discord message");
                Outcome::Failed
            }
        };
        crate::notify::count(&discord.pool, "discord", outcome).await;
        last.insert(channel, std::time::Instant::now());
        if last.len() > 10_000 {
            last.retain(|_, t| t.elapsed() < CHANNEL_GAP);
        }
        sleep(SEND_GAP).await;
    }
}

/// Connect to the gateway and identify once, as Discord asks of a bot before
/// it sends its first message; the bot's name, then the connection is closed.
async fn identify_once(doh: &Doh, token: &str) -> anyhow::Result<String> {
    let mut ws = doh.connect_ws(GATEWAY).await?;
    let mut identified = false;
    while let Some(message) = ws.next().await {
        let text = match message? {
            Message::Text(text) => text.to_string(),
            Message::Close(frame) => anyhow::bail!("the gateway closed: {}", frame.map(|f| f.reason.to_string()).unwrap_or_default()),
            _ => continue,
        };
        let event: Value = serde_json::from_str(&text)?;
        match event["op"].as_i64() {
            Some(10) if !identified => {
                let hello = json!({ "op": 2, "d": { "token": token, "intents": 0, "properties": { "os": "linux", "browser": "tradoor", "device": "tradoor" } } });
                ws.send(Message::Text(hello.to_string().into())).await?;
                identified = true;
            }
            Some(0) if event["t"] == "READY" => {
                let name = event["d"]["user"]["username"].as_str().unwrap_or("?").to_string();
                let _ = ws.close(None).await;
                return Ok(name);
            }
            Some(9) => anyhow::bail!("the gateway refused the token"),
            _ => {}
        }
    }
    anyhow::bail!("the gateway closed before it was ready")
}

pub fn authorize_url(client_id: &str, redirect: &str, state: &str) -> String {
    format!("https://discord.com/oauth2/authorize?{}", form(&[("client_id", client_id), ("response_type", "code"), ("scope", "identify guilds.join"), ("state", state), ("redirect_uri", redirect)]))
}

/// `key=value&…`, percent-encoded as forms and query strings are.
pub fn form(pairs: &[(&str, &str)]) -> String {
    let enc = |s: &str| {
        s.bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => (b as char).to_string(),
                _ => format!("%{b:02X}"),
            })
            .collect::<String>()
    };
    pairs.iter().map(|(k, v)| format!("{}={}", enc(k), enc(v))).collect::<Vec<_>>().join("&")
}

fn clip(text: &str) -> String {
    if text.chars().count() <= MAX_TEXT {
        return text.to_string();
    }
    text.chars().take(MAX_TEXT - 1).collect::<String>() + "…"
}

fn strip(message: &str, secret: &str) -> String {
    if secret.is_empty() { message.to_string() } else { message.replace(secret, "…") }
}

/// The site a request came from, to send Discord back to the same one: the
/// page's own origin. Discord itself refuses any redirect not registered with
/// the application, so this cannot send a reader anywhere else.
fn origin(headers: &HeaderMap) -> Option<String> {
    let origin = headers.get("origin")?.to_str().ok()?;
    let ok = (origin.starts_with("https://") || origin.starts_with("http://localhost:") || origin.starts_with("http://127.0.0.1:")) && !origin[8..].contains('/');
    ok.then(|| origin.to_string())
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

/// The small page the reader lands on after Discord's.
/// `back` is the address of the link home: the site, or the site carrying a
/// sign-in to collect when Discord's page took the tab the sign-in began in.
fn page(title: &str, body: &str, back: Option<&str>) -> Html<String> {
    let back = back.map(|b| format!(r#"<p><a href="{}">Back to Tradoor Terminal</a></p>"#, escape(b))).unwrap_or_default();
    Html(format!(
        r#"<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{t}</title>
<style>body{{font:15px/1.5 system-ui,sans-serif;background:#111418;color:#e4e7eb;display:grid;place-items:center;min-height:90vh;margin:0}}main{{max-width:30em;padding:1.5em}}h1{{font-size:1.2em}}a{{color:#84c50f}}</style>
<main><h1>{t}</h1><p>{body}</p>{back}</main>"#,
        t = escape(title)
    ))
}

// ---------------------------------------------------------------- the API

fn enabled(state: &AppState) -> ApiResult<&Arc<Discord>> {
    state.discord.as_ref().ok_or_else(|| ApiError(StatusCode::SERVICE_UNAVAILABLE, "this server has no Discord bot set up".into()))
}

/// `GET /api/discord`: whether the bot is set up, and this browser's users.
pub async fn status(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let Some(discord) = state.discord.as_ref() else {
        return Ok(Json(json!({ "enabled": false, "users": [] })));
    };
    let users = discord.users(&owner).await?;
    Ok(Json(json!({
        "enabled": true,
        "users": users.iter().map(|u| json!({ "userId": u.user_id.to_string(), "name": u.name, "linkedAt": u.linked_at, "offsetMinutes": u.utc_offset, "zone": u.zone, "muted": u.muted })).collect::<Vec<_>>(),
    })))
}

/// `POST /api/discord/link`: Discord's authorize page for this browser. The
/// body carries the reader's clock, as Telegram's link does.
pub async fn link(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<Value>>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let site = origin(&headers).ok_or_else(|| ApiError::bad_request("the request carries no page origin to come back to"))?;
    let body = body.map_or(Value::Null, |Json(b)| b);
    let (offset, zone) = clock(&body);
    let session = crate::account::session_hash(&headers);
    let mode = match body["mode"].as_str().unwrap_or("notify") {
        "signin" if session.is_some() => return Err(ApiError::bad_request("this browser is signed in already: link Discord instead")),
        "link" if session.is_none() => return Err(ApiError::bad_request("sign in first, then link Discord")),
        m @ ("notify" | "signin" | "link") => m,
        _ => return Err(ApiError::bad_request("mode must be notify, signin or link")),
    };
    let link_session = if mode == "link" { session.as_deref() } else { None };
    let url = enabled(&state)?.link(&owner, &format!("{site}{CALLBACK_PATH}"), offset, zone, mode, link_session).await?;
    Ok(Json(json!({ "url": url, "state": url.split("state=").nth(1).and_then(|r| r.split('&').next()).unwrap_or_default(), "goodForMs": STATE_GOOD_FOR })))
}

/// `GET /api/discord/collect/{state}`: how a sign-in or a link this browser
/// started on Discord's page ended. A sign-in hands this browser a session of
/// the account, once.
pub async fn collect(State(state): State<AppState>, headers: HeaderMap, Path(link): Path<String>) -> ApiResult<Response> {
    let owner = owner(&headers)?;
    let client = state.pool.get().await?;
    let row = client
        .query_opt("SELECT finished, outcome FROM discord_link WHERE state = $1 AND owner = $2 AND created_at >= $3", &[&link, &owner, &(now_ms() - STATE_GOOD_FOR)])
        .await?;
    let Some(row) = row else { return Ok(Json(json!({ "state": "gone" })).into_response()) };
    let Some(outcome) = row.get::<_, Option<Value>>(1).filter(|_| row.get::<_, bool>(0)) else { return Ok(Json(json!({ "state": "waiting" })).into_response()) };
    client.execute("DELETE FROM discord_link WHERE state = $1", &[&link]).await?;
    if outcome["state"] == "signedin" {
        let account = outcome["owner"].as_str().unwrap_or_default();
        let agent = headers.get(axum::http::header::USER_AGENT).and_then(|v| v.to_str().ok());
        let session = state.sessions.open(account, "discord", None, agent).await.map_err(|e| {
            tracing::error!(error = %e, "opening a session");
            ApiError(StatusCode::SERVICE_UNAVAILABLE, "signed in, but the session could not be kept — sign in again".into())
        })?;
        return Ok(crate::session::hand_over(&session, crate::session::is_secure_request(&headers), json!({ "state": "done" })));
    }
    // Never the other account's id: only how it went, and an offer to act on.
    Ok(Json(json!({ "state": outcome["state"], "offer": outcome["offer"] })).into_response())
}

/// `PATCH /api/discord`: the reader's zone changed.
pub async fn set_clock(State(state): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let (offset, zone) = clock(&body);
    Ok(Json(json!({ "users": enabled(&state)?.set_clock(&owner, offset, zone).await? })))
}

/// `PATCH /api/discord/{user_id}`: `{muted}` turns one user off or back on.
pub async fn set_muted(State(state): State<AppState>, headers: HeaderMap, Path(user_id): Path<i64>, Json(body): Json<Value>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let muted = body["muted"].as_bool().ok_or_else(|| ApiError::bad_request("muted must be true or false"))?;
    Ok(Json(json!({ "changed": enabled(&state)?.set_muted(&owner, user_id, muted).await? })))
}

/// `DELETE /api/discord/{user_id}`: stop sending to one user.
pub async fn unlink(State(state): State<AppState>, headers: HeaderMap, Path(user_id): Path<i64>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    Ok(Json(json!({ "unlinked": enabled(&state)?.unlink(&owner, user_id).await? })))
}

/// `POST /api/discord/test`: one message to each user, now, to see it arrive.
pub async fn test(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let discord = enabled(&state)?;
    let users = discord.users(&owner).await?;
    if users.is_empty() {
        return Err(ApiError::bad_request("no Discord account is connected to this browser yet"));
    }
    let now = now_ms();
    for user in &users {
        let text = format!("Tradoor Terminal test message — {}. Alerts will arrive like this.", stamp(now, user.utc_offset));
        if let Err(e) = discord.send_now(user.dm_channel, &text).await {
            tracing::warn!(error = %e, "sending a discord test message");
            return Err(ApiError(StatusCode::BAD_GATEWAY, undelivered(&e)));
        }
    }
    Ok(Json(json!({ "sent": users.len() })))
}

#[derive(Deserialize)]
pub struct Callback {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

/// `GET /api/discord/callback`: where Discord's authorize page sends the reader.
pub async fn callback(State(state): State<AppState>, Query(q): Query<Callback>) -> Html<String> {
    let Some(discord) = state.discord.as_ref() else {
        return page("Discord is not set up", "This server has no Discord bot.", None);
    };
    let (Some(code), Some(link)) = (q.code.as_deref(), q.state.as_deref()) else {
        let why = if q.error.as_deref() == Some("access_denied") { "You chose not to connect. Nothing was changed." } else { "Discord did not say yes. Try again from Settings." };
        return page("Not connected", why, None);
    };
    match discord.finish(code, link, &state.sessions).await {
        Ok(Finished::Done { mode, outcome, name, undelivered, site }) => {
            let home = format!("{site}/");
            let site = if mode == "signin" { format!("{site}/?discord={link}") } else { home };
            let who = name.map(|n| format!(" as {}", escape(&n))).unwrap_or_default();
            let back = "Back in Tradoor Terminal it opens by itself.";
            let dm = match &undelivered {
                Some(why) => format!(" No message reached you yet: {}", escape(why)),
                None => String::new(),
            };
            match (mode.as_str(), outcome.as_str()) {
                ("signin", _) => page("Signed in with Discord", &format!("Signed in{who}. {back}{dm}"), Some(&site)),
                (_, "linked") => page("Discord linked", &format!("Discord{who} now also opens your Tradoor Terminal account. {back}{dm}"), Some(&site)),
                (_, "elsewhere") => page("Already another account", &format!("This Discord already opens another Tradoor Terminal account. {back} Settings → Account asks which of the two to keep."), Some(&site)),
                (_, "gone") => page("Not linked", "That browser is no longer signed in, so nothing was linked. Sign in there and try again.", Some(&site)),
                _ if undelivered.is_none() => page("Discord connected", &format!("Connected{who}. The bot sent you a direct message, and your alerts will arrive there. You can close this tab."), Some(&site)),
                _ => page("Almost there", &format!("Connected, but no message arrived yet.{dm}"), Some(&site)),
            }
        }
        Ok(Finished::Stale) => page("Link expired", "This link was used already or is too old. Start again from Settings.", None),
        Err(e) => {
            tracing::warn!(error = %e, "connecting a discord user");
            page("Not connected", "Discord did not finish the connection. Try again from Settings in a moment.", None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_form_encodes_what_a_query_cannot_carry() {
        assert_eq!(form(&[("scope", "identify guilds.join"), ("redirect_uri", "http://localhost:5173/api/discord/callback")]), "scope=identify%20guilds.join&redirect_uri=http%3A%2F%2Flocalhost%3A5173%2Fapi%2Fdiscord%2Fcallback");
    }

    #[test]
    fn the_authorize_page_asks_for_who_and_the_server() {
        let url = authorize_url("123", "https://tradoorterminal.com/api/discord/callback", "abc");
        assert!(url.starts_with("https://discord.com/oauth2/authorize?client_id=123&response_type=code&scope=identify%20guilds.join&state=abc&redirect_uri=https%3A%2F%2F"));
    }

    #[test]
    fn only_a_page_origin_is_taken_to_come_back_to() {
        let with = |o: &str| {
            let mut h = HeaderMap::new();
            h.insert("origin", o.parse().unwrap());
            origin(&h)
        };
        assert_eq!(with("https://tradoorterminal.com").as_deref(), Some("https://tradoorterminal.com"));
        assert_eq!(with("http://localhost:5173").as_deref(), Some("http://localhost:5173"));
        assert_eq!(with("http://example.com"), None, "plain http only on this machine");
        assert_eq!(with("https://a.com/x"), None, "an origin has no path");
        assert_eq!(origin(&HeaderMap::new()), None);
    }

    #[test]
    fn a_long_message_is_cut_under_discords_limit() {
        let long = "x".repeat(3000);
        assert_eq!(clip(&long).chars().count(), MAX_TEXT);
        assert_eq!(clip("short"), "short");
    }

    #[test]
    fn a_secret_never_reaches_an_error() {
        assert_eq!(strip("bad token abc.def", "abc.def"), "bad token …");
    }
}
