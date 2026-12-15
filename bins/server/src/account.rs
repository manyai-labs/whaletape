//! Accounts: a Telegram user, and the browser id everything of theirs is kept
//! under. Every row — drawings, layouts, watchlists, alerts — stays keyed by
//! that id; an account is how a browser that lost it (history cleared, another
//! device) gets back to it: Sign in with Telegram in Settings, say yes in the
//! bot's chat, and the browser holds a session of the account (see `session`)
//! — never the account's id itself, which alone opens nothing.
//!
//! The browser mints a one-use code and opens the bot with it. The bot asks the
//! Telegram user who opened the link to confirm — a link someone else sent must
//! not sign their browser in as you — and on yes the code holds the account's
//! id until the browser that minted it collects it, once. A user's first sign-in
//! makes the asking browser's id their account's.

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use tradoor_store::now_ms;

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::telegram;

/// How long a sign-in link is good for.
const CODE_GOOD_FOR: i64 = 10 * 60_000;
/// What a sign-in link's start parameter begins with, before its code; a link
/// for alerts alone carries a bare code.
pub const START_PREFIX: &str = "in_";

/// A code this browser can spend once to sign in — or, with the session that
/// asked, to link Telegram to the account it is signed in to — and a sweep of
/// the stale ones.
async fn mint(pool: &deadpool_postgres::Pool, asker: &str, offset: i32, zone: Option<&str>, link: Option<&str>) -> ApiResult<String> {
    let code = telegram::fresh_code();
    let mode = if link.is_some() { "link" } else { "signin" };
    let client = pool.get().await?;
    client.execute("DELETE FROM account_signin WHERE created_at < $1", &[&(now_ms() - CODE_GOOD_FOR)]).await?;
    client
        .execute(
            "INSERT INTO account_signin (code, asker, created_at, utc_offset, zone, mode, session_hash) VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &[&code, &asker, &now_ms(), &offset, &zone, &mode, &link],
        )
        .await?;
    Ok(code)
}

/// The Telegram user who opened the link: the one asked to confirm, and the
/// only one who can. False if the code is spent, stale, or opened by another.
pub async fn opened(pool: &deadpool_postgres::Pool, code: &str, user: i64) -> anyhow::Result<Option<String>> {
    let client = pool.get().await?;
    let row = client
        .query_opt(
            "UPDATE account_signin SET telegram_user = $2 WHERE code = $1 AND owner IS NULL AND created_at > $3 AND (telegram_user IS NULL OR telegram_user = $2) RETURNING mode",
            &[&code, &user, &(now_ms() - CODE_GOOD_FOR)],
        )
        .await?;
    Ok(row.map(|r| r.get(0)))
}

/// What a yes in the chat came to.
pub enum Confirmed {
    /// Signed in: the account's id, for the browser to collect.
    SignedIn(String),
    /// Telegram is now another key to the account the asking browser is signed in to.
    Linked,
    /// This Telegram already opens another account: the browser is offered to join them.
    Elsewhere,
}

/// They said yes: their account — made with the asking browser's id if this
/// is their first sign-in — its alerts sent to this chat, and its id held for
/// the browser to collect. None if the code is no longer good.
pub async fn confirm(pool: &deadpool_postgres::Pool, code: &str, user: i64, chat_id: i64, name: Option<&str>) -> anyhow::Result<Option<Confirmed>> {
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let row = tx
        .query_opt(
            "SELECT asker, utc_offset, zone, mode, session_hash FROM account_signin WHERE code = $1 AND telegram_user = $2 AND owner IS NULL AND created_at > $3 FOR UPDATE",
            &[&code, &user, &(now_ms() - CODE_GOOD_FOR)],
        )
        .await?;
    let Some(row) = row else { return Ok(None) };
    let (asker, offset, zone): (String, i32, Option<String>) = (row.get(0), row.get(1), row.get(2));
    let (mode, session_hash): (String, Option<String>) = (row.get(3), row.get(4));
    let subject = user.to_string();
    if mode == "link" {
        let held: Option<String> = tx.query_opt("SELECT owner FROM account WHERE provider = 'telegram' AND subject = $1", &[&subject]).await?.map(|r| r.get(0));
        let outcome = match held {
            Some(other) if other != asker => {
                let offer = offer(&tx, session_hash.as_deref().unwrap_or_default(), &asker, &other).await?;
                json!({ "state": "elsewhere", "offer": offer })
            }
            held => {
                if held.is_none() {
                    tx.execute(
                        "INSERT INTO account (provider, subject, telegram_user, owner, name, since, seen_at) VALUES ('telegram', $1, $2, $3, $4, $5, $5)",
                        &[&subject, &user, &asker, &name, &now_ms()],
                    )
                    .await?;
                }
                tx.execute(
                    "INSERT INTO telegram_chat (owner, chat_id, name, linked_at, utc_offset, zone) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (owner, chat_id) DO NOTHING",
                    &[&asker, &chat_id, &name, &now_ms(), &offset, &zone],
                )
                .await?;
                json!({ "state": "linked" })
            }
        };
        let elsewhere = outcome["state"] == "elsewhere";
        tx.execute("UPDATE account_signin SET owner = $2, outcome = $3 WHERE code = $1", &[&code, &asker, &outcome]).await?;
        tx.commit().await?;
        tracing::info!(owner = crate::api::short_owner(&asker), elsewhere, "telegram linked to an account");
        return Ok(Some(if elsewhere { Confirmed::Elsewhere } else { Confirmed::Linked }));
    }
    let owner: String = tx
        .query_one(
            "INSERT INTO account (provider, subject, telegram_user, owner, name, since) VALUES ('telegram', $1, $2, $3, $4, $5)
             ON CONFLICT (provider, subject) DO UPDATE SET name = COALESCE(EXCLUDED.name, account.name)
             RETURNING owner",
            &[&subject, &user, &asker, &name, &now_ms()],
        )
        .await?
        .get(0);
    tx.execute(
        "INSERT INTO telegram_chat (owner, chat_id, name, linked_at, utc_offset, zone) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (owner, chat_id) DO NOTHING",
        &[&owner, &chat_id, &name, &now_ms(), &offset, &zone],
    )
    .await?;
    tx.execute("UPDATE account_signin SET owner = $2 WHERE code = $1", &[&code, &owner]).await?;
    tx.commit().await?;
    tracing::info!(owner = crate::api::short_owner(&owner), "signed in with telegram");
    Ok(Some(Confirmed::SignedIn(owner)))
}

/// An offer to join the account a session is signed in to with another one,
/// whose key the same person just proved: good for fifteen minutes, for that
/// session alone.
pub async fn offer(client: &impl deadpool_postgres::GenericClient, session_hash: &str, this_owner: &str, other_owner: &str) -> anyhow::Result<String> {
    let token = format!("{}{}", telegram::fresh_code(), telegram::fresh_code());
    client.execute("DELETE FROM account_merge_offer WHERE created_at < $1", &[&(now_ms() - OFFER_GOOD_FOR)]).await?;
    client
        .execute(
            "INSERT INTO account_merge_offer (token, session_hash, this_owner, other_owner, created_at) VALUES ($1, $2, $3, $4, $5)",
            &[&token, &session_hash, &this_owner, &other_owner, &now_ms()],
        )
        .await?;
    Ok(token)
}

/// How long an offer to join two accounts stands.
const OFFER_GOOD_FOR: i64 = 15 * 60_000;

/// They said no: the code is spent and nothing else changes.
pub async fn decline(pool: &deadpool_postgres::Pool, code: &str, user: i64) -> anyhow::Result<bool> {
    let client = pool.get().await?;
    Ok(client.execute("DELETE FROM account_signin WHERE code = $1 AND telegram_user = $2 AND owner IS NULL", &[&code, &user]).await? > 0)
}

/// Where a sign-in stands, for the browser that asked.
#[derive(Debug, PartialEq)]
enum Collected {
    /// Not yet confirmed in the chat.
    Waiting,
    /// Confirmed, once: the account's id, its name, and the Telegram user who said yes.
    Done(String, Option<String>, i64),
    /// Declined, stale, or never this browser's.
    Gone,
    /// A link, done: `{state: linked}`, or `{state: elsewhere, offer}`.
    Linked(Value),
}

async fn collect(pool: &deadpool_postgres::Pool, code: &str, asker: &str) -> ApiResult<Collected> {
    let client = pool.get().await?;
    let row = client
        .query_opt("SELECT owner, telegram_user, outcome FROM account_signin WHERE code = $1 AND asker = $2 AND created_at > $3", &[&code, &asker, &(now_ms() - CODE_GOOD_FOR)])
        .await?;
    let Some(row) = row else { return Ok(Collected::Gone) };
    let (Some(owner), Some(user)) = (row.get::<_, Option<String>>(0), row.get::<_, Option<i64>>(1)) else { return Ok(Collected::Waiting) };
    client.execute("DELETE FROM account_signin WHERE code = $1", &[&code]).await?;
    if let Some(outcome) = row.get::<_, Option<Value>>(2) {
        return Ok(Collected::Linked(outcome));
    }
    let name = client.query_opt("SELECT name FROM account WHERE owner = $1", &[&owner]).await?.and_then(|r| r.get(0));
    Ok(Collected::Done(owner, name, user))
}

// ---------------------------------------------------------------- the API

/// `GET /api/account`: whether signing in is on offer here, and the account
/// this browser's id belongs to, if any.
pub async fn status(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let client = state.pool.get().await?;
    let keys = client.query("SELECT provider, name, since FROM account WHERE owner = $1 ORDER BY since", &[&owner]).await?;
    let account = keys.first();
    let username = if account.is_some() { crate::username::of(&client, &owner).await? } else { None };
    // The key this browser came in with: unlinking it signs this browser out.
    let via: Option<String> = match session_hash(&headers) {
        Some(key) => client.query_opt("SELECT provider FROM account_session WHERE token_hash = $1", &[&key]).await?.map(|r| r.get(0)),
        None => None,
    };
    Ok(Json(json!({
        "telegram": state.telegram.is_some(),
        "bot": state.telegram.as_ref().and_then(|t| t.bot()),
        "discord": state.discord.is_some(),
        "account": account.map(|r| json!({
            "name": r.get::<_, Option<String>>(1),
            "since": r.get::<_, i64>(2),
            "devices": state.sessions.count(&owner),
            "username": username,
            "via": via,
            "keys": keys.iter().map(|k| json!({ "provider": k.get::<_, String>(0), "name": k.get::<_, Option<String>>(1), "since": k.get::<_, i64>(2) })).collect::<Vec<_>>(),
        })),
    })))
}

/// `POST /api/account/signin`: a sign-in code and the bot link that spends
/// it. The body carries the reader's clock, for the chat the account's alerts
/// go to.
pub async fn sign_in(State(state): State<AppState>, headers: HeaderMap, body: Option<Json<Value>>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    let telegram = state.telegram.as_ref().ok_or_else(|| ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "this server has no Telegram bot set up".into()))?;
    let bot = telegram.bot().ok_or_else(|| ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "the bot has not answered yet — try again in a moment".into()))?;
    let body = body.map_or(Value::Null, |Json(b)| b);
    let (offset, zone) = telegram::clock(&body);
    // `{link: true}` from a signed-in browser: add Telegram to its account.
    let link = if body["link"] == true { Some(session_hash(&headers).ok_or_else(|| ApiError::bad_request("sign in first, then link Telegram"))?) } else { None };
    let code = mint(&state.pool, &owner, offset, zone, link.as_deref()).await?;
    Ok(Json(json!({ "code": code, "url": format!("https://t.me/{bot}?start={START_PREFIX}{code}"), "goodForMs": CODE_GOOD_FOR })))
}

/// `GET /api/account/signin/{code}`: `waiting` until the reader says yes in
/// the chat, then `done` with a session of the account for this browser —
/// once — or `gone`.
pub async fn collected(State(state): State<AppState>, headers: HeaderMap, Path(code): Path<String>) -> ApiResult<Response> {
    let owner = owner(&headers)?;
    Ok(Json(match collect(&state.pool, &code, &owner).await? {
        Collected::Waiting => json!({ "state": "waiting" }),
        Collected::Done(account, name, user) => {
            let agent = headers.get(axum::http::header::USER_AGENT).and_then(|v| v.to_str().ok());
            let session = state.sessions.open(&account, "telegram", Some(user), agent).await.map_err(|e| {
                tracing::error!(error = %e, "opening a session");
                ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "signed in, but the session could not be kept — sign in again".into())
            })?;
            tracing::info!(owner = crate::api::short_owner(&account), "session opened");
            return Ok(crate::session::hand_over(&session, crate::session::is_secure_request(&headers), json!({ "state": "done", "name": name })));
        }
        Collected::Gone => json!({ "state": "gone" }),
        Collected::Linked(outcome) => outcome,
    })
    .into_response())
}

/// `DELETE /api/account/session`: this browser signs out; the account and
/// every other browser signed in to it stay as they are.
pub async fn sign_out(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Response> {
    let token = headers.get(crate::session::SESSION_HEADER).and_then(|v| v.to_str().ok()).ok_or_else(|| ApiError::bad_request("this browser is not signed in"))?;
    state.sessions.close(token).await.map_err(|e| {
        tracing::error!(error = %e, "closing a session");
        ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "could not sign out — try again".into())
    })?;
    Ok(crate::session::signed_out_here(crate::session::is_secure_request(&headers), axum::http::StatusCode::NO_CONTENT))
}

/// `POST /api/account/session`: a browser that kept its token in the page
/// moves it into the httpOnly cookie, once; the page then keeps only the mark.
pub async fn adopt(headers: HeaderMap) -> ApiResult<Response> {
    let token = headers.get(crate::session::SESSION_HEADER).and_then(|v| v.to_str().ok()).ok_or_else(|| ApiError::bad_request("this browser is not signed in"))?;
    // The middleware let it through only as a live session.
    Ok(crate::session::hand_over(token, crate::session::is_secure_request(&headers), json!({})))
}

/// `DELETE /api/account/sessions`: every browser signed in to the account,
/// this one too, is signed out — for a phone lost or a session seen.
pub async fn sign_out_everywhere(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Response> {
    let owner = owner(&headers)?;
    if headers.get(crate::session::SESSION_HEADER).is_none() {
        return Err(ApiError::bad_request("this browser is not signed in"));
    }
    let n = state.sessions.close_all(&owner).await.map_err(|e| {
        tracing::error!(error = %e, "closing sessions");
        ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "could not sign out — try again".into())
    })?;
    tracing::info!(owner = crate::api::short_owner(&owner), sessions = n, "signed out everywhere");
    Ok(crate::session::signed_out_here(crate::session::is_secure_request(&headers), Json(json!({ "signedOut": n }))))
}

/// The hash of the session this request came with, if it came with one that is live.
pub fn session_hash(headers: &HeaderMap) -> Option<String> {
    let token = headers.get(crate::session::SESSION_HEADER)?.to_str().ok()?;
    Some(crate::session::hash(token))
}

/// What an account holds, for choosing which of two to keep.
async fn holdings(client: &deadpool_postgres::Object, owner: &str) -> anyhow::Result<Value> {
    let keys = client.query("SELECT provider, name, since FROM account WHERE owner = $1 ORDER BY since", &[&owner]).await?;
    let n = client
        .query_one(
            "SELECT (SELECT count(*) FROM drawing WHERE owner = $1), (SELECT count(*) FROM alert WHERE owner = $1), (SELECT count(*) FROM journal_trade WHERE owner = $1)",
            &[&owner],
        )
        .await?;
    Ok(json!({
        "since": keys.first().map(|k| k.get::<_, i64>(2)),
        "keys": keys.iter().map(|k| json!({ "provider": k.get::<_, String>(0), "name": k.get::<_, Option<String>>(1) })).collect::<Vec<_>>(),
        "drawings": n.get::<_, i64>(0),
        "alerts": n.get::<_, i64>(1),
        "trades": n.get::<_, i64>(2),
    }))
}

/// An offer this browser's session may act on, or a refusal.
async fn offered(client: &deadpool_postgres::Object, headers: &HeaderMap, token: &str) -> ApiResult<(String, String)> {
    let key = session_hash(headers).ok_or_else(|| ApiError::forbidden("sign in first"))?;
    let row = client
        .query_opt("SELECT this_owner, other_owner FROM account_merge_offer WHERE token = $1 AND session_hash = $2 AND created_at > $3", &[&token, &key, &(now_ms() - OFFER_GOOD_FOR)])
        .await?
        .ok_or_else(|| ApiError(axum::http::StatusCode::GONE, "this offer has expired: link again to be asked again".into()))?;
    Ok((row.get(0), row.get(1)))
}

/// `GET /api/account/merge/{offer}`: the two accounts, side by side.
pub async fn merge_offer(State(state): State<AppState>, headers: HeaderMap, Path(token): Path<String>) -> ApiResult<Json<Value>> {
    let client = state.pool.get().await?;
    let (this, other) = offered(&client, &headers, &token).await?;
    Ok(Json(json!({ "this": holdings(&client, &this).await?, "other": holdings(&client, &other).await? })))
}

/// `POST /api/account/merge/{offer}`: `{keep: "this" | "other"}`. Every key of
/// the other account moves to the kept one, with its Telegram chats, Discord
/// messages and push devices; the things of the one not kept stay under its
/// id, untouched and unreadable (`account_merged`). Every browser signed in to
/// it is signed out. Keeping the other one signs this browser in to it.
pub async fn merge(State(state): State<AppState>, headers: HeaderMap, Path(token): Path<String>, Json(body): Json<Value>) -> ApiResult<Response> {
    let mut client = state.pool.get().await?;
    let (this, other) = offered(&client, &headers, &token).await?;
    let (keep, drop) = match body["keep"].as_str() {
        Some("this") => (this.clone(), other.clone()),
        Some("other") => (other.clone(), this.clone()),
        _ => return Err(ApiError::bad_request("keep must be \"this\" or \"other\"")),
    };
    let tx = client.transaction().await?;
    // Spent first: a second press finds nothing to do.
    if tx.execute("DELETE FROM account_merge_offer WHERE token = $1", &[&token]).await? == 0 {
        return Err(ApiError(axum::http::StatusCode::GONE, "this offer was used already".into()));
    }
    tx.execute("UPDATE account SET owner = $1 WHERE owner = $2", &[&keep, &drop]).await?;
    tx.execute("UPDATE telegram_chat t SET owner = $1 WHERE owner = $2 AND NOT EXISTS (SELECT 1 FROM telegram_chat k WHERE k.owner = $1 AND k.chat_id = t.chat_id)", &[&keep, &drop]).await?;
    tx.execute("DELETE FROM telegram_chat WHERE owner = $1", &[&drop]).await?;
    tx.execute("UPDATE discord_user d SET owner = $1 WHERE owner = $2 AND NOT EXISTS (SELECT 1 FROM discord_user k WHERE k.owner = $1 AND k.user_id = d.user_id)", &[&keep, &drop]).await?;
    tx.execute("DELETE FROM discord_user WHERE owner = $1", &[&drop]).await?;
    tx.execute("UPDATE push_device SET owner = $1 WHERE owner = $2", &[&keep, &drop]).await?;
    tx.execute("UPDATE account_username SET owner = $1 WHERE owner = $2 AND NOT EXISTS (SELECT 1 FROM account_username WHERE owner = $1)", &[&keep, &drop]).await?;
    tx.execute("INSERT INTO account_merged (owner, into_owner, at) VALUES ($1, $2, $3) ON CONFLICT (owner) DO UPDATE SET into_owner = $2, at = $3", &[&drop, &keep, &now_ms()]).await?;
    tx.execute("UPDATE account_merged SET into_owner = $1 WHERE into_owner = $2", &[&keep, &drop]).await?;
    tx.commit().await?;
    let ended = state.sessions.close_all(&drop).await.map_err(|e| {
        tracing::error!(error = %e, "closing a joined account's sessions");
        ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "joined, but its browsers could not all be signed out: sign out everywhere".into())
    })?;
    tracing::info!(keep = crate::api::short_owner(&keep), joined = crate::api::short_owner(&drop), ended, "accounts joined");
    if let Some(notify) = &state.notify {
        let now = now_ms();
        notify.send_to_owner(&keep, |offset| format!("Two Tradoor Terminal accounts were joined into this one — {}.\nEvery way you sign in now opens it. Not you? Sign out everywhere in Settings → Account.", telegram::stamp(now, offset))).await;
    }
    // This browser was signed in to the one not kept: it gets a session of the kept one.
    if keep == other {
        let agent = headers.get(axum::http::header::USER_AGENT).and_then(|v| v.to_str().ok());
        let via = body["via"].as_str().filter(|v| ["telegram", "discord"].contains(v)).unwrap_or("telegram");
        let session = state.sessions.open(&keep, via, None, agent).await.map_err(|e| {
            tracing::error!(error = %e, "opening a session after joining");
            ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "joined: sign in again to open it here".into())
        })?;
        return Ok(crate::session::hand_over(&session, crate::session::is_secure_request(&headers), json!({ "joined": true })));
    }
    Ok(Json(json!({ "joined": true, "session": null })).into_response())
}

/// `DELETE /api/account/key/{provider}?alerts=stop`: one way of signing in
/// taken off the account. Its things stay; the sessions it opened end (this
/// browser's too, if it came in that way); the last key is never removed.
pub async fn unlink(State(state): State<AppState>, headers: HeaderMap, Path(provider): Path<String>, axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>) -> ApiResult<Json<Value>> {
    let owner = owner(&headers)?;
    session_hash(&headers).ok_or_else(|| ApiError::forbidden("sign in first"))?;
    let client = state.pool.get().await?;
    let keys: i64 = client.query_one("SELECT count(*) FROM account WHERE owner = $1", &[&owner]).await?.get(0);
    if keys <= 1 {
        return Err(ApiError::bad_request("this is the only way into the account: link another before removing it"));
    }
    let gone = client.query("DELETE FROM account WHERE owner = $1 AND provider = $2 RETURNING subject", &[&owner, &provider]).await?;
    if gone.is_empty() {
        return Err(ApiError::bad_request(format!("{provider} is not linked to this account")));
    }
    if q.get("alerts").map(String::as_str) == Some("stop") {
        for row in &gone {
            let Ok(id) = row.get::<_, String>(0).parse::<i64>() else { continue };
            match provider.as_str() {
                "telegram" => client.execute("DELETE FROM telegram_chat WHERE owner = $1 AND chat_id = $2", &[&owner, &id]).await?,
                "discord" => client.execute("DELETE FROM discord_user WHERE owner = $1 AND user_id = $2", &[&owner, &id]).await?,
                _ => 0,
            };
        }
    }
    let ended = state.sessions.close_via(&owner, &provider).await.map_err(|e| {
        tracing::error!(error = %e, "closing an unlinked key's sessions");
        ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "unlinked, but its browsers could not all be signed out: sign out everywhere".into())
    })?;
    tracing::info!(owner = crate::api::short_owner(&owner), %provider, ended, "key unlinked");
    if let Some(notify) = &state.notify {
        let now = now_ms();
        let name = if provider == "discord" { "Discord" } else { "Telegram" };
        notify.send_to_owner(&owner, |offset| format!("{name} was unlinked from your Tradoor Terminal account — {}.\nNot you? Sign out everywhere in Settings → Account.", telegram::stamp(now, offset))).await;
    }
    Ok(Json(json!({ "unlinked": provider, "signedOut": ended })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signed_in(c: Option<Confirmed>) -> Option<String> {
        match c {
            Some(Confirmed::SignedIn(owner)) => Some(owner),
            _ => None,
        }
    }

    /// Needs a Postgres at DATABASE_URL with the schema applied; run with
    /// `cargo test -p tradoor-server -- --ignored`.
    #[tokio::test]
    #[ignore = "needs a Postgres at DATABASE_URL"]
    async fn a_sign_in_hands_the_account_to_the_browser_that_asked_once_confirmed() {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let pool = deadpool_postgres::Config { url: Some(url), ..Default::default() }.create_pool(Some(deadpool_postgres::Runtime::Tokio1), tokio_postgres::NoTls).unwrap();
        const FIRST: &str = "zz-test-account-first";
        const LATER: &str = "zz-test-account-later";
        let (user, stranger) = (4_242_424_201_i64, 4_242_424_202_i64);
        let client = pool.get().await.unwrap();
        client.execute("DELETE FROM account WHERE telegram_user = ANY($1)", &[&vec![user, stranger]]).await.unwrap();
        client.execute("DELETE FROM telegram_chat WHERE chat_id = ANY($1)", &[&vec![user, stranger]]).await.unwrap();

        // The first sign-in makes the asking browser's id the account's.
        let code = mint(&pool, FIRST, 8 * 60, Some("Asia/Singapore"), None).await.unwrap();
        assert_eq!(collect(&pool, &code, FIRST).await.unwrap(), Collected::Waiting);
        assert!(opened(&pool, &code, user).await.unwrap().is_some());
        assert!(opened(&pool, &code, stranger).await.unwrap().is_none(), "only the one who opened it is asked");
        assert!(confirm(&pool, &code, stranger, stranger, None).await.unwrap().is_none(), "nor can another confirm it");
        assert_eq!(signed_in(confirm(&pool, &code, user, user, Some("ricky")).await.unwrap()).as_deref(), Some(FIRST));
        assert_eq!(collect(&pool, &code, LATER).await.unwrap(), Collected::Gone, "another browser cannot collect it");
        assert_eq!(collect(&pool, &code, FIRST).await.unwrap(), Collected::Done(FIRST.into(), Some("ricky".into()), user));
        assert_eq!(collect(&pool, &code, FIRST).await.unwrap(), Collected::Gone, "and it is handed over once");
        let linked: i64 = client.query_one("SELECT count(*) FROM telegram_chat WHERE owner = $1 AND chat_id = $2", &[&FIRST, &user]).await.unwrap().get(0);
        assert_eq!(linked, 1, "the account's alerts reach the chat");

        // A later browser, history cleared, takes the account's id back.
        let code = mint(&pool, LATER, 0, None, None).await.unwrap();
        assert!(opened(&pool, &code, user).await.unwrap().is_some());
        assert_eq!(signed_in(confirm(&pool, &code, user, user, Some("ricky")).await.unwrap()).as_deref(), Some(FIRST));
        assert_eq!(collect(&pool, &code, LATER).await.unwrap(), Collected::Done(FIRST.into(), Some("ricky".into()), user));

        // A no spends the code and changes nothing.
        let code = mint(&pool, LATER, 0, None, None).await.unwrap();
        assert!(opened(&pool, &code, user).await.unwrap().is_some());
        assert!(decline(&pool, &code, user).await.unwrap());
        assert_eq!(collect(&pool, &code, LATER).await.unwrap(), Collected::Gone);

        client.execute("DELETE FROM account WHERE telegram_user = ANY($1)", &[&vec![user, stranger]]).await.unwrap();
        client.execute("DELETE FROM telegram_chat WHERE chat_id = ANY($1)", &[&vec![user, stranger]]).await.unwrap();
    }
}
