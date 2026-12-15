//! Sessions: how a browser signed in (with Telegram or Discord) shows it is the account's.
//!
//! A browser that has not signed in is known by the id it made, sent in
//! `x-tradoor-owner`, and knowing that id is what makes its things its own. An
//! account's id must not work that way: whoever saw it — in Settings over a
//! shoulder, in a screenshot — could act as the account for good, and signing
//! out could not take it back. So a signed-in browser holds a session instead,
//! sent in `x-tradoor-session`: a random token of its own, of which the server
//! keeps only a hash, and which signing out of that browser, or of all of them,
//! ends. A request that names an account's id itself is refused.
//!
//! The token itself lives in an httpOnly cookie, out of the page's reach, so a
//! script that got into the page could not carry it off. The page keeps only a
//! mark that it is signed in (`mark`) and sends `x-tradoor-session: cookie`;
//! `middleware` puts the cookie's token in its place, so every handler reads
//! the session as before. A request without that header, as any made from
//! another site is, never counts the cookie. A token sent in the header
//! itself still counts: a tab opened before the cookie, and the one move of a
//! browser's token into it (`adopt`).
//!
//! Every handler still reads the owner from `x-tradoor-owner` (`api::owner`):
//! `middleware` writes the session's account there, over whatever was sent.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use sha2::{Digest, Sha256};
use tradoor_store::now_ms;

use crate::api::{AppState, OWNER_HEADER};

/// The header a signed-in browser sends its session in.
pub const SESSION_HEADER: &str = "x-tradoor-session";
/// What the page sends in `SESSION_HEADER`: take the session from the cookie.
pub const FROM_COOKIE: &str = "cookie";
/// The httpOnly cookie the session's token is kept in.
const COOKIE: &str = "tradoor_session";
/// How long the browser keeps the cookie; renewed while the account is seen, so
/// a session still ends only by signing out.
const COOKIE_DAYS: u32 = 400;

/// True when the request arrived over HTTPS (reverse proxy / Cloudflare), false
/// on plain local HTTP so loopback development sessions work without TLS.
pub fn is_secure_request(headers: &HeaderMap) -> bool {
    headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("https"))
        || headers.contains_key("cf-connecting-ip")
}

/// The session's token from the request's cookies, if it holds one.
fn cookie_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get_all(axum::http::header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(name, _)| *name == COOKIE)
        .map(|(_, value)| value.to_string())
        .filter(|t| t.len() == 64 && t.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// The cookie that holds `token`; `secure` off only for plain HTTP localhost.
pub fn cookie(token: &str, secure: bool) -> HeaderValue {
    let secure = if secure { "; Secure" } else { "" };
    HeaderValue::from_str(&format!("{COOKIE}={token}; Path=/api; Max-Age={}; HttpOnly; SameSite=Strict{secure}", COOKIE_DAYS * 86_400)).expect("a token is hex")
}

/// The cookie's end: signed out.
pub fn no_cookie(secure: bool) -> HeaderValue {
    let secure = if secure { "; Secure" } else { "" };
    HeaderValue::from_str(&format!("{COOKIE}=; Path=/api; Max-Age=0; HttpOnly; SameSite=Strict{secure}")).expect("plain text")
}

/// What the page keeps to know it is signed in: a sixteen-character piece of
/// the token's hash, which opens nothing.
pub fn mark(token: &str) -> String {
    hash(token)[..16].to_string()
}

/// A new session handed to this browser: the token in the cookie, the mark in
/// `body.session`.
pub fn hand_over(token: &str, secure: bool, mut body: serde_json::Value) -> Response {
    body["session"] = json!(mark(token));
    let mut res = Json(body).into_response();
    res.headers_mut().append(axum::http::header::SET_COOKIE, cookie(token, secure));
    res
}

/// `body` with the cookie ended: this browser signed out.
pub fn signed_out_here(secure: bool, res: impl IntoResponse) -> Response {
    let mut res = res.into_response();
    res.headers_mut().append(axum::http::header::SET_COOKIE, no_cookie(secure));
    res
}

pub struct Sessions {
    pool: deadpool_postgres::Pool,
    /// The accounts' ids: only a session may act as one.
    accounts: RwLock<HashSet<String>>,
    /// Each live session's token hash, and the id of its account.
    live: RwLock<HashMap<String, String>>,
    /// When each account was last written down as seen (`account.seen_at`).
    seen: Mutex<HashMap<String, i64>>,
}

/// How often an account's `seen_at` is written: to the hour is close enough.
const SEEN_EVERY_MS: i64 = 3_600_000;

/// What is kept of a token: its SHA-256, in hex. A leaked table opens nothing.
pub fn hash(token: &str) -> String {
    Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

fn fresh_token() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("the system's randomness");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

impl Sessions {
    /// Every account and live session, as the database has them.
    pub async fn load(pool: deadpool_postgres::Pool) -> anyhow::Result<Arc<Self>> {
        let client = pool.get().await?;
        // An account joined into another keeps its id an account's: see `account_merged`.
        let accounts = client.query("SELECT owner FROM account UNION SELECT owner FROM account_merged", &[]).await?.iter().map(|r| r.get(0)).collect();
        let live = client.query("SELECT token_hash, owner FROM account_session", &[]).await?.iter().map(|r| (r.get(0), r.get(1))).collect();
        drop(client);
        Ok(Arc::new(Self { pool, accounts: RwLock::new(accounts), live: RwLock::new(live), seen: Mutex::new(HashMap::new()) }))
    }

    /// A request from the account: written down as seen, once an hour at most.
    /// True when it was, which is when the cookie is renewed too.
    fn saw(&self, owner: &str) -> bool {
        let now = now_ms();
        let Ok(mut seen) = self.seen.lock() else { return false };
        if seen.get(owner).is_some_and(|at| now - at < SEEN_EVERY_MS) {
            return false;
        }
        seen.insert(owner.to_string(), now);
        let (pool, owner) = (self.pool.clone(), owner.to_string());
        tokio::spawn(async move {
            let written = async { pool.get().await?.execute("UPDATE account SET seen_at = $2 WHERE owner = $1", &[&owner, &now]).await.map_err(anyhow::Error::from) };
            if let Err(e) = written.await {
                tracing::warn!(error = %e, "writing when an account was seen");
            }
        });
        true
    }

    pub fn is_account(&self, owner: &str) -> bool {
        self.accounts.read().is_ok_and(|a| a.contains(owner))
    }

    /// The account a token is a live session of.
    pub fn owner_of(&self, token: &str) -> Option<String> {
        self.live.read().ok()?.get(&hash(token)).cloned()
    }

    /// An account made by a sign-in just confirmed: from now on its id alone is refused.
    pub fn add_account(&self, owner: &str) {
        if let Ok(mut a) = self.accounts.write() {
            a.insert(owner.to_string());
        }
    }

    /// A new session of the account, for the browser that signed in with the
    /// key `provider`: its token, which is handed over this once and kept nowhere.
    pub async fn open(&self, owner: &str, provider: &str, telegram_user: Option<i64>, agent: Option<&str>) -> anyhow::Result<String> {
        let token = fresh_token();
        let key = hash(&token);
        let agent = agent.map(|a| a.chars().take(200).collect::<String>());
        let client = self.pool.get().await?;
        client
            .execute(
                "INSERT INTO account_session (token_hash, owner, telegram_user, created_at, agent, provider) VALUES ($1, $2, $3, $4, $5, $6)",
                &[&key, &owner, &telegram_user, &now_ms(), &agent, &provider],
            )
            .await?;
        self.add_account(owner);
        if let Ok(mut live) = self.live.write() {
            live.insert(key, owner.to_string());
        }
        Ok(token)
    }

    /// Ends one session: signing out of a browser.
    pub async fn close(&self, token: &str) -> anyhow::Result<bool> {
        let key = hash(token);
        let n = self.pool.get().await?.execute("DELETE FROM account_session WHERE token_hash = $1", &[&key]).await?;
        if let Ok(mut live) = self.live.write() {
            live.remove(&key);
        }
        Ok(n > 0)
    }

    /// Ends every session of the account: signing out everywhere.
    pub async fn close_all(&self, owner: &str) -> anyhow::Result<u64> {
        let n = self.pool.get().await?.execute("DELETE FROM account_session WHERE owner = $1", &[&owner]).await?;
        if let Ok(mut live) = self.live.write() {
            live.retain(|_, o| o != owner);
        }
        Ok(n)
    }

    /// Ends the account's sessions that one key opened: that key was unlinked.
    pub async fn close_via(&self, owner: &str, provider: &str) -> anyhow::Result<u64> {
        let gone: Vec<String> = self
            .pool
            .get()
            .await?
            .query("DELETE FROM account_session WHERE owner = $1 AND provider = $2 RETURNING token_hash", &[&owner, &provider])
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect();
        if let Ok(mut live) = self.live.write() {
            for key in &gone {
                live.remove(key);
            }
        }
        Ok(gone.len() as u64)
    }

    /// Whether this token's session is still live, by its hash.
    pub fn live_hash(&self, key: &str) -> Option<String> {
        self.live.read().ok()?.get(key).cloned()
    }

    /// How many browsers are signed in to the account.
    pub fn count(&self, owner: &str) -> usize {
        self.live.read().map_or(0, |live| live.values().filter(|o| *o == owner).count())
    }
}

/// Whose request this is, once sessions are taken into account; a refusal
/// says to sign in again.
#[derive(Debug, PartialEq)]
enum Who {
    /// A session's account, written over what the browser sent.
    Account(String),
    /// As sent: a browser's own id, or nothing.
    AsSent,
    /// A session that has ended, or an account's id sent without one.
    SignedOut(&'static str),
}

/// Collecting a sign-in: the browser still sends the id it asked with, which
/// the sign-in may just have made an account's. The one-use code in the path,
/// matched against that id, is what lets it through — the id alone opens nothing.
fn collecting(path: &str) -> bool {
    path.contains("/account/signin/") || path.contains("/discord/collect/")
}

fn who(sessions: &Sessions, headers: &HeaderMap) -> Who {
    if let Some(token) = headers.get(SESSION_HEADER).and_then(|v| v.to_str().ok()) {
        return match sessions.owner_of(token) {
            Some(owner) => Who::Account(owner),
            None => Who::SignedOut("this browser was signed out: sign in again"),
        };
    }
    match headers.get(OWNER_HEADER).and_then(|v| v.to_str().ok()) {
        Some(id) if sessions.is_account(id) => Who::SignedOut("this id belongs to an account: sign in to use it"),
        _ => Who::AsSent,
    }
}

/// Every API request passes here (see the module's note).
pub async fn middleware(State(state): State<AppState>, mut req: Request, next: Next) -> Response {
    let secure = is_secure_request(req.headers());
    // The page's word to take the session from the cookie: handlers then find
    // the token in the header, as when it was sent there.
    let from_cookie = req.headers().get(SESSION_HEADER).is_some_and(|v| v.as_bytes() == FROM_COOKIE.as_bytes());
    if from_cookie {
        match cookie_token(req.headers()).and_then(|t| HeaderValue::from_str(&t).ok()) {
            Some(token) => {
                req.headers_mut().insert(SESSION_HEADER, token);
            }
            None => return signed_out_here(secure, signed_out("this browser was signed out: sign in again")),
        }
    }
    let who = match who(&state.sessions, req.headers()) {
        Who::SignedOut(_) if req.method() == axum::http::Method::GET && req.headers().get(SESSION_HEADER).is_none() && collecting(req.uri().path()) => Who::AsSent,
        who => who,
    };
    let mut renew = None;
    match who {
        Who::Account(owner) => match HeaderValue::from_str(&owner) {
            Ok(v) => {
                if state.sessions.saw(&owner) && from_cookie {
                    renew = req.headers().get(SESSION_HEADER).and_then(|t| t.to_str().ok()).map(|t| cookie(t, secure));
                }
                req.headers_mut().insert(OWNER_HEADER, v);
            }
            Err(_) => return signed_out("this session's account cannot be read"),
        },
        Who::AsSent => {}
        Who::SignedOut(why) if from_cookie => return signed_out_here(secure, signed_out(why)),
        Who::SignedOut(why) => return signed_out(why),
    }
    let mut res = next.run(req).await;
    // Renewed while the account is seen, unless the answer set the cookie itself.
    if let Some(c) = renew.filter(|_| !res.headers().contains_key(axum::http::header::SET_COOKIE)) {
        res.headers_mut().append(axum::http::header::SET_COOKIE, c);
    }
    res
}

/// `401` with a flag the page acts on: it drops what it held and starts as a new browser.
fn signed_out(why: &str) -> Response {
    (StatusCode::UNAUTHORIZED, Json(json!({ "error": why, "signedOut": true }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sessions(accounts: &[&str], live: &[(&str, &str)]) -> Sessions {
        let pool = deadpool_postgres::Config { url: Some("postgres://unused@127.0.0.1/unused".into()), ..Default::default() }
            .create_pool(Some(deadpool_postgres::Runtime::Tokio1), tokio_postgres::NoTls)
            .unwrap();
        Sessions {
            pool,
            accounts: RwLock::new(accounts.iter().map(|a| a.to_string()).collect()),
            live: RwLock::new(live.iter().map(|(t, o)| (hash(t), o.to_string())).collect()),
            seen: Mutex::new(HashMap::new()),
        }
    }

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    #[test]
    fn an_account_is_reached_through_a_session_and_never_by_its_id() {
        let s = sessions(&["account-id-0000001"], &[("token-a", "account-id-0000001")]);
        assert_eq!(who(&s, &headers(&[(SESSION_HEADER, "token-a")])), Who::Account("account-id-0000001".into()));
        assert_eq!(
            who(&s, &headers(&[(SESSION_HEADER, "token-a"), (OWNER_HEADER, "someone-else-00001")])),
            Who::Account("account-id-0000001".into()),
            "the session decides, whatever id came with it"
        );
        assert!(matches!(who(&s, &headers(&[(OWNER_HEADER, "account-id-0000001")])), Who::SignedOut(_)), "an account's id alone is refused");
        assert!(matches!(who(&s, &headers(&[(SESSION_HEADER, "token-gone")])), Who::SignedOut(_)), "an ended session is refused");
        assert_eq!(who(&s, &headers(&[(OWNER_HEADER, "a-browser-of-its-own")])), Who::AsSent, "a browser that never signed in is its own id");
        assert_eq!(who(&s, &HeaderMap::new()), Who::AsSent);
    }

    #[test]
    fn the_cookie_holds_the_token_out_of_the_pages_reach() {
        let t = fresh_token();
        let c = cookie(&t, true);
        let c = c.to_str().unwrap();
        assert!(c.starts_with(&format!("tradoor_session={t};")));
        for part in ["HttpOnly", "SameSite=Strict", "Secure", "Path=/api"] {
            assert!(c.contains(part), "{part} in {c}");
        }
        assert!(!cookie(&t, false).to_str().unwrap().contains("Secure"), "plain local http omits Secure");
        assert!(no_cookie(true).to_str().unwrap().contains("Max-Age=0"));
        assert!(!is_secure_request(&HeaderMap::new()));
        assert!(is_secure_request(&headers(&[("x-forwarded-proto", "https")])));
        assert!(is_secure_request(&headers(&[("cf-connecting-ip", "1.2.3.4")])));
    }

    #[test]
    fn the_token_is_read_from_the_cookie_alone() {
        let t = fresh_token();
        assert_eq!(cookie_token(&headers(&[("cookie", &format!("a=1; tradoor_session={t}; b=2"))])), Some(t.clone()));
        assert_eq!(cookie_token(&headers(&[("cookie", &format!("tradoor_session={t}"))])), Some(t.clone()));
        assert_eq!(cookie_token(&headers(&[("cookie", &format!("x_tradoor_session={t}"))])), None, "another cookie's name");
        assert_eq!(cookie_token(&headers(&[("cookie", "tradoor_session=not-a-token")])), None);
        assert_eq!(cookie_token(&HeaderMap::new()), None);
    }

    #[test]
    fn the_pages_mark_opens_nothing() {
        let t = fresh_token();
        let m = mark(&t);
        assert_eq!(m.len(), 16);
        assert!(!t.contains(&m), "no piece of the token itself");
        let s = sessions(&["account-id-0000001"], &[(&t, "account-id-0000001")]);
        assert!(matches!(who(&s, &headers(&[(SESSION_HEADER, &m)])), Who::SignedOut(_)));
    }

    #[test]
    fn only_a_sign_in_being_collected_passes_with_an_accounts_id() {
        assert!(collecting("/api/account/signin/abc123"));
        assert!(collecting("/discord/collect/abc123"));
        assert!(!collecting("/api/account"));
        assert!(!collecting("/api/drawings"));
    }

    #[test]
    fn only_a_hash_of_a_token_is_kept() {
        let t = fresh_token();
        assert_eq!(t.len(), 64);
        assert_ne!(t, fresh_token());
        assert_eq!(hash(&t).len(), 64);
        assert_ne!(hash(&t), t);
        assert_eq!(hash("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }
}
