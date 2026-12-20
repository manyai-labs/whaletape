use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get};
use axum::{Json, Router};
use serde_json::json;
use tower_http::compression::CompressionLayer;
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tradoor_store::DataDir;

use crate::{account, alerts, catalog::Catalog, decisions, discord, drawings, econ, favourites, flow, footprint, footprint_history, funding, heatmap, heatmap_vision, indices, journal, limits, liquidations, llm, long_short, notify, open_interest, paper_trades, push, relay, seconds, session, signals, telegram, training, whale_alerts, whale_brief, whale_dex_intel, whale_hyperliquid, whale_wallet_backtest, whale_wallet_shadow, whale_wallet_watch, whales, workspaces};

#[derive(Clone)]
pub struct AppState {
    /// Connections for readers' requests.
    pub pool: deadpool_postgres::Pool,
    /// Connections for the work in the background, read here only for the status page.
    pub work: deadpool_postgres::Pool,
    /// Who has the site on screen, for the owner's status page.
    pub presence: Arc<crate::presence::Presence>,
    /// What the owner tells every reader, from the status page.
    pub announcements: Arc<crate::announce::Board>,
    /// tradoor messenger's room.
    pub messenger: Arc<crate::messenger::Messenger>,
    pub data: DataDir,
    pub catalog: Arc<Catalog>,
    /// Absent when no ticker's liquidations are being kept.
    pub liquidations: Option<Arc<liquidations::Collector>>,
    /// Absent when no coin's open interest is being recorded.
    pub open_interest: Option<Arc<open_interest::Recorder>>,
    /// The net taker flow of the markets followed.
    pub flow: Option<Arc<flow::Flow>>,
    /// Server-side cross-venue whale watcher & 48h history.
    pub whales: Option<Arc<whales::Whales>>,
    /// Keyless Hyperliquid tracked whale positions & resting orders.
    pub hl_whales: Option<Arc<whale_hyperliquid::HyperliquidWhales>>,
    /// Cross-DEX positions & realized PnL intel (GMX v2, Lighter, Drift).
    pub dex_intel: Arc<whale_dex_intel::DexIntelService>,
    /// Per-wallet whale alert subscriptions & Hyperliquid watched-wallet pinning.
    pub wallet_watches: Arc<whale_wallet_watch::WalletWatches>,
    /// Cached Hyperliquid wallet fills/candles fetcher & copy-trade backtester.
    pub wallet_backtest: Arc<whale_wallet_backtest::WalletBacktestService>,
    /// Multi-venue Top-Trader Long/Short Account Ratio aggregator.
    pub long_short: Arc<long_short::LongShort>,
    /// Multi-venue 8h-normalized perpetual funding rate & premium aggregator.
    pub funding: Arc<funding::Funding>,
    /// Multi-provider server-side LLM router for confluence alert takes & in-app AI Q&A.
    pub llm: Arc<llm::LlmRouter>,
    /// System-1 Decision API router (Jev + OpenAI Decisions API) & shadow calibration cache.
    pub decisions: Arc<decisions::DecisionRouter>,
    /// News Radar: fast feeds and World Monitor, graded and checked against the tape.
    pub news: Arc<crate::news::News>,
    pub ai_trader: Arc<crate::ai_trader::AiTrader>,
    pub market_maker: Arc<crate::market_maker::MarketMaker>,
    /// Phase 4 dedicated `POST_ONLY`/`GTX` live maker execution adapter (strictly `off` by default).
    pub mm_exec: Arc<crate::mm_exec::MakerExecutor>,
    /// Opt-in micro-capital live execution adapter (strictly `off` by default).
    pub live_exec: Arc<crate::live_exec::LiveExecutor>,
    /// Schema-validated deterministic trading policy & plain-English rules.
    pub trading_policy: Arc<crate::trading_policy::LoadedTradingPolicy>,
    /// Deterministic market regime classifier (`calm` | `ranging` | `nervous` | `free_fall`).
    pub market_regime: Arc<crate::market_regime::MarketRegimeService>,
    /// Event-driven multi-pillar confluence alert tracker & ring buffer.
    pub confluence_alerts: Arc<whale_alerts::ConfluenceAlerts>,
    /// Absent when no Telegram bot token was given.
    pub telegram: Option<Arc<telegram::Telegram>>,
    /// Absent unless all four Discord keys were given.
    pub discord: Option<Arc<discord::Discord>>,
    /// Absent only when its key could not be read or made.
    pub push: Option<Arc<push::Push>>,
    /// Every place an alert goes; absent when neither bot is set up.
    pub notify: Option<Arc<notify::Notifier>>,
    /// The exchanges' market data, for browsers on networks that block them.
    pub relay: Arc<relay::Relay>,
    /// What one visitor may ask of the server; see `limits`.
    pub limits: Arc<limits::Limits>,
    /// The series this server works out itself.
    pub indices: Arc<indices::Indices>,
    /// Training's live prices, and its engine's nudge.
    pub training: Arc<training::Live>,
    /// Signed-in browsers' sessions, and which ids are accounts'.
    pub sessions: Arc<session::Sessions>,
    /// The US economic calendar, read in the background.
    pub econ: Arc<econ::Calendar>,
    /// Broadcasts `true` on SIGINT/SIGTERM so long-lived SSE streams close immediately.
    pub shutdown: tokio::sync::watch::Receiver<bool>,
}

/// An error with the status it answers with. The message goes to the client,
/// so it names the field or the rule — never a connection string.
#[derive(Debug)]
pub struct ApiError(pub StatusCode, pub String);

impl ApiError {
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, msg.into())
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self(StatusCode::NOT_FOUND, msg.into())
    }

    pub fn forbidden(msg: impl Into<String>) -> Self {
        Self(StatusCode::FORBIDDEN, msg.into())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<tokio_postgres::Error> for ApiError {
    fn from(e: tokio_postgres::Error) -> Self {
        tracing::error!(error = %e, "database");
        Self(StatusCode::INTERNAL_SERVER_ERROR, "database error".into())
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!(error = %e, "request");
        Self(StatusCode::SERVICE_UNAVAILABLE, "the server could not do that just now".into())
    }
}

impl From<deadpool_postgres::PoolError> for ApiError {
    fn from(e: deadpool_postgres::PoolError) -> Self {
        tracing::error!(error = %e, "pool");
        Self(StatusCode::SERVICE_UNAVAILABLE, "database unavailable".into())
    }
}

pub type ApiResult<T> = Result<T, ApiError>;

/// The header a browser names itself in: a random id it made and keeps.
pub const OWNER_HEADER: &str = "x-tradoor-owner";

/// Whose drawings and workspace a request is about. Long and random enough to
/// be unguessable: knowing it is what makes them yours.
pub fn owner(headers: &axum::http::HeaderMap) -> ApiResult<String> {
    let id = headers.get(OWNER_HEADER).and_then(|v| v.to_str().ok()).unwrap_or_default();
    if valid_owner(id) {
        Ok(id.to_string())
    } else {
        Err(ApiError::bad_request(format!("{OWNER_HEADER} must be this browser's id: 16 to 64 letters, digits and dashes")))
    }
}

pub fn valid_owner(id: &str) -> bool {
    (16..=64).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Enough of a browser id to tell two apart in a log, and not enough to be one:
/// the whole of it is the only key to that browser's drawings, alerts and
/// Telegram chats, and a log is read by more eyes than a database is.
pub fn short_owner(id: &str) -> &str {
    id.get(..8).unwrap_or(id)
}

pub fn router(state: AppState, data_dir: PathBuf, web_dir: Option<PathBuf>) -> Router {
    let api = Router::new()
        .route("/health", get(health))
        .route("/presence", axum::routing::post(crate::presence::ping))
        // A message is far less than 4 KB: a body past that is refused before it is read.
        .route("/messenger", get(crate::messenger::read).post(crate::messenger::send).layer(axum::extract::DefaultBodyLimit::max(crate::messenger::MAX_BODY)))
        .route("/messenger/{id}/report", axum::routing::post(crate::messenger::report))
        .route("/admin/messenger", get(crate::messenger::moderate_list))
        .route("/admin/messenger/{id}", axum::routing::post(crate::messenger::moderate).layer(axum::extract::DefaultBodyLimit::max(crate::messenger::MAX_BODY)))
        .route("/admin/messenger-mode", axum::routing::post(crate::messenger::moderate_mode))
        .route("/admin/status", get(crate::presence::status))
        .route("/announcement", get(crate::announce::current))
        .route("/admin/announcement", get(crate::announce::read).put(crate::announce::publish).delete(crate::announce::take_down))
        .route("/admin/scripts", get(crate::scripts::moderate_list))
        .route("/admin/scripts/{id}", get(crate::scripts::moderate_read).post(crate::scripts::moderate))
        .route("/scripts", get(crate::scripts::list).post(crate::scripts::create))
        .route("/scripts/{id}", axum::routing::put(crate::scripts::update).delete(crate::scripts::delete))
        .route("/community", get(crate::scripts::community))
        .route("/community/{id}", get(crate::scripts::community_script))
        .route("/markets", get(markets))
        .route("/catalog", get(catalog_wire))
        .route("/history", get(history))
        .route("/drawings", get(drawings::list).post(drawings::create).delete(drawings::clear))
        .route("/drawings/{id}", delete(drawings::delete_one).patch(drawings::update))
        .route("/workspaces", get(workspaces::list))
        .route("/workspaces/{id}", get(workspaces::get).put(workspaces::put).delete(workspaces::delete))
        .route("/alerts", get(alerts::list).post(alerts::create).delete(alerts::clear))
        .route("/alerts/restart", axum::routing::post(alerts::restart_all))
        .route("/alerts/log", delete(alerts::clear_log))
        .route("/alerts/{id}", delete(alerts::delete_one).patch(alerts::update))
        .route("/econ", get(econ::calendar))
        .route("/flow", get(flow::state))
        .route("/flow/minutes", get(flow::minutes))
        .route("/signals", get(signals::list))
        .route("/signals/notify", axum::routing::put(signals::set_notify))
        .route("/signals/stats", get(signals::stats))
        .route("/flow/coins/{coin}", axum::routing::put(flow::follow_coin).delete(flow::unfollow_coin))
        .route("/flow/{market}", axum::routing::put(flow::watch))
        .route("/footprint", get(footprint::bars))
        .route("/footprint/markets", get(footprint::recorded))
        .route("/footprint/history", get(footprint_history::history))
        .route("/seconds", get(seconds::bars))
        .route("/heatmap", get(heatmap::columns))
        .route("/heatmap/markets", get(heatmap::recorded))
        .route("/account", get(account::status))
        .route("/account/signin", axum::routing::post(account::sign_in))
        .route("/account/signin/{code}", get(account::collected))
        .route("/account/session", delete(account::sign_out).post(account::adopt))
        .route("/account/sessions", delete(account::sign_out_everywhere))
        .route("/account/username", axum::routing::put(crate::username::claim))
        .route("/account/favourites", get(favourites::list))
        .route("/account/favourites/{kind}", axum::routing::put(favourites::add).delete(favourites::remove))
        .route("/telegram", get(telegram::status).patch(telegram::set_clock))
        .route("/telegram/link", axum::routing::post(telegram::link))
        .route("/telegram/test", axum::routing::post(telegram::test))
        .route("/telegram/{chat_id}", delete(telegram::unlink).patch(telegram::set_muted))
        .route("/discord", get(discord::status).patch(discord::set_clock))
        .route("/discord/link", axum::routing::post(discord::link))
        .route("/discord/collect/{state}", get(discord::collect))
        .route("/account/merge/{offer}", get(account::merge_offer).post(account::merge))
        .route("/account/key/{provider}", delete(account::unlink))
        .route("/discord/test", axum::routing::post(discord::test))
        .route("/discord/callback", get(discord::callback))
        .route("/discord/{user_id}", delete(discord::unlink).patch(discord::set_muted))
        .route("/push", get(push::status).post(push::subscribe).patch(push::set_clock))
        .route("/push/test", axum::routing::post(push::test))
        .route("/push/{id}", delete(push::unlink).patch(push::set_muted))
        .route("/liquidations/{ticker}", get(liquidations::stats))
        .route("/liquidations/{ticker}/live", get(liquidations::live))
        .route("/whales", get(whales::list))
        .route("/whales/live", get(whales::live))
        .route("/whales/signals", get(whales::signals))
        .route("/whales/liquidity-map", get(whales::liquidity_map))
        .route("/whales/context", get(whales::context))
        .route("/whales/series/nlns", get(whales::series_nlns))
        .route("/whales/series/depth", get(whales::series_depth))
        .route("/whales/series/size-flow", get(whales::series_size_flow))
        .route("/whales/series/venue-flow", get(whales::series_venue_flow))
        .route("/whales/profiles", get(whales::price_profiles))
        .route("/whales/liq-levels", get(whales::liq_levels))
        .route("/whales/brief", get(whale_brief::brief))
        .route("/whales/scan", get(whale_brief::scan))
        .route("/whales/ai/status", get(whale_alerts::get_ai_status))
        .route("/whales/ai/ask", axum::routing::post(whale_alerts::post_ai_ask))
        .route("/whales/confluence-alerts", get(whale_alerts::get_confluence_alerts))
        .route("/whales/confluence-alerts/test", axum::routing::post(whale_alerts::post_test_confluence_alert))
        .route("/whales/consensus-flips", get(whale_alerts::get_consensus_flips))
        .route("/whales/decisions/eval", get(decisions::get_eval))
        .route("/whales/decisions/test", axum::routing::post(decisions::post_test))
        .route("/whales/decisions/mode", axum::routing::patch(decisions::patch_mode))
        .route("/whales/paper-trades", get(paper_trades::get_paper_trades))
        .route("/news/stories", get(crate::news::get_stories))
        .route("/news/events", get(crate::news::get_events))
        .route("/news/eval", get(crate::news::get_eval))
        .route("/news/status", get(crate::news::get_status))
        .route("/ai-trader", get(crate::ai_trader::get_ai_trader))
        .route("/market-maker", get(crate::market_maker::get_market_maker))
        .route("/market-maker/exec", get(crate::mm_exec::get_mm_exec_status))
        .route("/market-maker/exec/kill", axum::routing::post(crate::mm_exec::post_mm_exec_kill))
        .route("/ai-trader/sheet", get(crate::ai_trader::get_sheet))
        .route("/daily-report", get(crate::daily_report::get_daily_report))
        .route("/live-exec/status", get(crate::live_exec::get_status))
        .route("/live-exec/policy", get(crate::trading_policy::get_policy))
        .route("/live-exec/stress-test", get(crate::live_exec::get_stress_test))
        .route("/live-exec/kill", axum::routing::post(crate::live_exec::post_kill))
        .route("/whales/regime", get(crate::market_regime::get_regime))
        .route("/whales/nightly-review", get(crate::market_regime::get_nightly_review))
        .route("/whales/visual/heatmap.png", get(heatmap_vision::get_heatmap_png))
        .route("/whales/visual/verify", axum::routing::post(decisions::post_visual_verify))
        .route("/whales/positions", get(whale_positions))
        .route("/whales/leaderboard", get(whale_leaderboard))
        .route("/whales/leaderboard/multi", get(whale_leaderboard_multi))
        .route("/whales/cohorts", get(whale_cohorts))
        .route("/whales/wallets/dex/{venue}/{address}", get(whale_dex_intel::get_dex_wallet_profile))
        .route("/whales/wallets/{address}", get(whale_wallet_profile))
        .route("/whales/wallets/{address}/fills", get(whale_wallet_backtest::get_wallet_fills))
        .route("/whales/backtest", axum::routing::post(whale_wallet_backtest::post_wallet_backtest))
        .route("/whales/shadow-strategies", get(whale_wallet_shadow::list_shadow_strategies).post(whale_wallet_shadow::create_shadow_strategy))
        .route("/whales/shadow-strategies/{id}", axum::routing::patch(whale_wallet_shadow::patch_shadow_strategy).delete(whale_wallet_shadow::delete_shadow_strategy))
        .route("/whales/shadow-strategies/{id}/trades", get(whale_wallet_shadow::list_shadow_trades))
        .route("/whales/shadow-strategies/{id}/promotion", get(whale_wallet_shadow::get_shadow_promotion))
        .route("/whales/shadow-strategies/{id}/promote", axum::routing::post(whale_wallet_shadow::promote_shadow_strategy))
        .route("/whales/shadow-strategies/{id}/demote", axum::routing::post(whale_wallet_shadow::demote_shadow_strategy))
        .route("/mcp", get(whale_brief::mcp_info).post(whale_brief::mcp_rpc))
        .route("/whales/watch", get(whales::get_watches))
        .route("/whales/watch/{coin}", axum::routing::put(whales::set_watch))
        .route("/whales/wallet-watch", get(whale_wallet_watch::get_wallet_watches))
        .route("/whales/wallet-watch/{wallet}", axum::routing::put(whale_wallet_watch::put_wallet_watch).delete(whale_wallet_watch::delete_wallet_watch))
        .route("/long-short", get(long_short_ratio))
        .route("/funding", get(funding_rates))
        .route("/open-interest", get(open_interest::candles))
        .route("/index/candles", get(indices::candles))
        .route("/index/latest", get(indices::latest))
        .route("/journal", get(journal::list).post(journal::create))
        .route("/journal/sync", axum::routing::post(journal::sync))
        .route("/journal/reviews", get(journal::reviews))
        .route("/journal/reviews/{week}", axum::routing::put(journal::save_review))
        .route("/journal/{id}", axum::routing::patch(journal::update).delete(journal::delete_one))
        .route("/training", get(training::state))
        .route("/training/orders", axum::routing::post(training::order))
        .route("/training/orders/{id}", axum::routing::delete(training::cancel))
        .route("/training/positions/{symbol}", axum::routing::patch(training::exits))
        .route("/training/positions/{symbol}/close", axum::routing::post(training::close))
        .route("/training/positions/{symbol}/reverse", axum::routing::post(training::reverse))
        .route("/training/leverage/{symbol}", axum::routing::put(training::leverage))
        .route("/training/reset", axum::routing::post(training::reset))
        .route("/training/trades", get(training::history))
        .route("/relay/rest", get(relay::rest))
        .route("/relay/ws", get(relay::ws))
        .layer(middleware::from_fn_with_state(state.clone(), session::middleware))
        .layer(middleware::from_fn_with_state(state.clone(), limits::middleware))
        .layer(CompressionLayer::new())
        .with_state(state);

    let data = Router::new().fallback_service(ServeDir::new(data_dir)).layer(middleware::from_fn(cache_partitions));

    let mut app = Router::new().nest("/api", api).nest("/data", data);
    if let Some(web) = web_dir {
        // The build's own `.br` and `.gz` beside each file, sent as they are.
        let index = ServeFile::new(web.join("index.html")).precompressed_br().precompressed_gzip();
        app = app.fallback_service(ServeDir::new(&web).precompressed_br().precompressed_gzip().fallback(index));
    }
    app.layer(middleware::from_fn(security_headers)).layer(TraceLayer::new_for_http())
}

/// Headers every answer carries, whoever serves the page: nginx sets the same
/// (deploy/nginx/tradoor.conf), this covers the server serving it alone.
async fn security_headers(req: Request, next: Next) -> Response {
    let mut res = next.run(req).await;
    let h = res.headers_mut();
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(header::REFERRER_POLICY, HeaderValue::from_static("strict-origin-when-cross-origin"));
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    res
}

/// Partition files never change once written, so they are cached for a year;
/// a manifest changes whenever the recorder runs and is always revalidated.
async fn cache_partitions(req: Request, next: Next) -> Response {
    let immutable = req.uri().path().ends_with(".tdc.gz");
    let mut res = next.run(req).await;
    let value = if immutable { "public, max-age=31536000, immutable" } else { "no-cache" };
    res.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static(value));
    res
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let db = match state.pool.get().await {
        Ok(client) => client.query_one("SELECT 1", &[]).await.is_ok(),
        Err(_) => false,
    };
    let status = if db { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (status, Json(json!({ "ok": db, "db": db })))
}

async fn markets(State(state): State<AppState>) -> Response {
    let body = state.catalog.get().await;
    ([(header::CONTENT_TYPE, "application/json"), (header::CACHE_CONTROL, "public, max-age=300")], body.as_ref().clone()).into_response()
}

/// The compact catalogue (see `catalog`): compressed once per refresh, sent so
/// to a browser that takes brotli — every current one — and plain otherwise,
/// for the compression layer to gzip.
async fn catalog_wire(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let wire = state.catalog.wire().await;
    let takes_brotli = headers.get(header::ACCEPT_ENCODING).and_then(|v| v.to_str().ok()).is_some_and(|v| v.split(',').any(|e| e.trim().starts_with("br")));
    let kept = [(header::CONTENT_TYPE, "application/json"), (header::VARY, "accept-encoding"), (header::CACHE_CONTROL, "public, max-age=120")];
    if takes_brotli && !wire.brotli.is_empty() {
        (kept, [(header::CONTENT_ENCODING, "br")], wire.brotli).into_response()
    } else {
        (kept, wire.json).into_response()
    }
}

/// What history is on disk, per market and base — read from the manifests the
/// browser also reads, so the two can never disagree.
async fn history(State(state): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    let data = state.data.clone();
    let markets = tokio::task::spawn_blocking(move || -> Result<Vec<serde_json::Value>, String> {
        let mut out = Vec::new();
        for market in data.markets().map_err(|e| e.to_string())? {
            let Ok(bytes) = std::fs::read(data.manifest_path(&market)) else { continue };
            let Ok(manifest) = serde_json::from_slice::<tradoor_codec::manifest::Manifest>(&bytes) else { continue };
            let bases: serde_json::Map<String, serde_json::Value> = manifest
                .bases
                .iter()
                .map(|(base, list)| {
                    let rows: u64 = list.iter().map(|p| u64::from(p.rows)).sum();
                    let bytes: u64 = list.iter().map(|p| p.bytes).sum();
                    (base.clone(), json!({ "from": list.first().map(|p| p.first_open), "to": list.last().map(|p| p.last_open), "rows": rows, "bytes": bytes, "files": list.len() }))
                })
                .collect();
            out.push(json!({ "market": manifest.market, "updatedAt": manifest.updated_at, "bases": bases }));
        }
        Ok(out)
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({ "markets": markets })))
}

#[derive(serde::Deserialize)]
struct PositionsQuery {
    coin: Option<String>,
}

async fn whale_positions(State(state): State<AppState>, Query(q): Query<PositionsQuery>) -> ApiResult<Json<serde_json::Value>> {
    let coin = q.coin.as_deref().map(|s| s.trim().to_ascii_uppercase()).filter(|s| !s.is_empty());
    if let Some(c) = &coin && !whales::valid_coin(c) {
        return Err(ApiError::bad_request("coin must be 1 to 20 uppercase letters/digits, like BTC"));
    }
    let Some(hl) = state.hl_whales.as_ref() else {
        return Ok(Json(json!({ "trackedWallets": 0, "updatedAt": 0, "hlp": null, "positions": [], "orders": [], "coinExposure": [], "recentChanges": [] })));
    };
    Ok(Json(hl.snapshot(coin.as_deref())))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LeaderboardQuery {
    window: Option<String>,
    sort: Option<String>,
    min_account_value: Option<f64>,
    limit: Option<usize>,
    q: Option<String>,
}

async fn whale_leaderboard(
    State(state): State<AppState>,
    Query(q): Query<LeaderboardQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let window = q.window.as_deref().unwrap_or("month");
    let sort = q.sort.as_deref().unwrap_or("score");
    let min_av = q
        .min_account_value
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(50_000.0)
        .clamp(0.0, 1e12);
    let limit = q.limit.unwrap_or(50).clamp(1, 100);
    let Some(hl) = state.hl_whales.as_ref() else {
        return Ok(Json(json!({ "updatedAt": 0, "totalIndexed": 0, "window": window, "sort": sort, "rows": [] })));
    };
    Ok(Json(hl.leaderboard_snapshot(window, sort, min_av, limit, q.q.as_deref())))
}

/// `GET /api/whales/cohorts?coin=BTC` — Dynamic Smart Money index cohorts (`top_score_5`, `top_pnl_5`,
/// `top_roi_5`, `top_coin_5`, `inverse_crowded_5`).
async fn whale_cohorts(
    State(state): State<AppState>,
    Query(q): Query<PositionsQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let coin_opt = match q.coin.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(c) => {
            if !whales::valid_coin(c) {
                return Err(ApiError::bad_request("invalid coin ticker"));
            }
            Some(c)
        }
        None => None,
    };
    let Some(hl) = state.hl_whales.as_ref() else {
        return Ok(Json(json!({
            "updatedAt": 0,
            "totalIndexed": 0,
            "coin": coin_opt.unwrap_or("BTC"),
            "cohorts": [],
        })));
    };
    Ok(Json(hl.list_cohorts(coin_opt)))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct MultiLeaderboardQuery {
    hours: Option<i64>,
    venue: Option<String>,
    limit: Option<usize>,
    q: Option<String>,
}

#[derive(Clone, Debug)]
struct MultiVenueRawRow {
    wallet: String,
    venue: String,
    events: i64,
    total_usd: f64,
    buy_usd: f64,
    sell_usd: f64,
    top_coin: String,
    last_at: i64,
    coins_count: i64,
}

fn sanitize_venue_filter(raw: Option<&str>) -> Option<String> {
    let s = raw?.trim().to_ascii_lowercase();
    if s.is_empty() || s == "all" || s.len() > 32 {
        return None;
    }
    if s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_') {
        Some(s)
    } else {
        None
    }
}

fn format_multi_venue_rows(
    raw_rows: Vec<MultiVenueRawRow>,
    hl_meta: &std::collections::HashMap<String, (f64, Option<String>)>,
    gmx_meta: &std::collections::HashMap<String, whale_dex_intel::DexWalletEnrichment>,
    query: Option<&str>,
    limit: usize,
) -> Vec<serde_json::Value> {
    let q_low = query.map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());
    let mut out = Vec::new();
    for r in raw_rows {
        if r.wallet.eq_ignore_ascii_case(whale_hyperliquid::HLP_VAULT_ADDRESS) {
            continue;
        }
        let is_evm = whale_hyperliquid::normalize_wallet(&r.wallet).is_some();
        let norm = if is_evm { r.wallet.to_ascii_lowercase() } else { r.wallet.clone() };
        let (smart_score, display_name) = if is_evm {
            hl_meta
                .get(&norm)
                .map(|(sc, lbl)| (Some(*sc), lbl.clone()))
                .unwrap_or((None, None))
        } else {
            (None, None)
        };
        let dex = if r.venue == "gmx-perp" && is_evm {
            gmx_meta.get(&norm)
        } else {
            None
        };
        if let Some(needle) = &q_low {
            let hit = norm.to_ascii_lowercase().contains(needle)
                || r.venue.to_ascii_lowercase().contains(needle)
                || r.top_coin.to_ascii_lowercase().contains(needle)
                || display_name
                    .as_deref()
                    .is_some_and(|n| n.to_ascii_lowercase().contains(needle));
            if !hit {
                continue;
            }
        }
        let events = r.events.max(1);
        let avg_size_usd = r.total_usd / (events as f64);
        let net_flow_usd = r.buy_usd - r.sell_usd;
        let top_coin = if !r.top_coin.is_empty() {
            Some(r.top_coin)
        } else {
            dex.and_then(|d| d.top_coin.clone())
        };
        out.push(json!({
            "rank": out.len() + 1,
            "wallet": norm,
            "displayName": display_name,
            "venue": r.venue,
            "events": r.events,
            "totalUsd": r.total_usd,
            "buyUsd": r.buy_usd,
            "sellUsd": r.sell_usd,
            "netFlowUsd": net_flow_usd,
            "avgSizeUsd": avg_size_usd,
            "topCoin": top_coin,
            "coinsCount": r.coins_count,
            "lastAt": r.last_at,
            "isEvm": is_evm,
            "smartScore": smart_score,
            "realizedPnlUsd": dex.and_then(|d| d.realized_pnl_usd),
            "unrealizedPnlUsd": dex.map(|d| d.unrealized_pnl_usd).filter(|v| v.abs() > 0.01),
            "winRate": dex.and_then(|d| d.win_rate),
            "openPositions": dex.map(|d| d.open_positions).unwrap_or(0),
            "openExposureUsd": dex.map(|d| d.open_exposure_usd).unwrap_or(0.0),
        }));
        if out.len() >= limit {
            break;
        }
    }
    out
}

/// `GET /api/whales/leaderboard/multi?hours=168&venue=&limit=50&q=`
/// Cross-venue attributed whale leaderboard aggregating Postgres `whale_event` rows
/// across Hyperliquid, Lighter, GMX v2, Drift (Solana), and on-chain flows.
async fn whale_leaderboard_multi(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<MultiLeaderboardQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(limits::LONG_SHORT, &client_key) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many multi-venue leaderboard requests; wait a moment".into(),
        ));
    }
    let hours = q.hours.unwrap_or(168).clamp(1, 168);
    let venue_filter = sanitize_venue_filter(q.venue.as_deref());
    let limit = q.limit.unwrap_or(50).clamp(1, 100);
    let now = tradoor_store::now_ms();
    let since = now - hours * 3_600_000;
    let hlp = whale_hyperliquid::HLP_VAULT_ADDRESS;
    let hl_meta = state
        .hl_whales
        .as_ref()
        .map(|h| h.smart_meta_map())
        .unwrap_or_default();
    let q_low = q
        .q
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let q_like: Option<String> = q_low.as_ref().map(|s| {
        let esc = s.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_");
        format!("%{esc}%")
    });
    let matched_hl_addrs: Vec<String> = match q_low.as_deref() {
        Some(needle) => hl_meta
            .iter()
            .filter(|(_, (_, lbl))| lbl.as_deref().is_some_and(|n| n.to_ascii_lowercase().contains(needle)))
            .map(|(addr, _)| addr.clone())
            .collect(),
        None => Vec::new(),
    };

    let client = state.pool.get().await?;
    let raw_pg = client
        .query(
            "WITH base AS (
                 SELECT wallet, venue, coin, side, usd, at
                 FROM whale_event
                 WHERE wallet IS NOT NULL
                   AND at >= $1
                   AND LOWER(wallet) <> $3
                   AND ($2::text IS NULL OR venue = $2)
                   AND (
                       $4::text IS NULL
                       OR LOWER(wallet) LIKE $4 ESCAPE '\\'
                       OR LOWER(venue) LIKE $4 ESCAPE '\\'
                       OR LOWER(coin) LIKE $4 ESCAPE '\\'
                       OR LOWER(wallet) = ANY($5)
                   )
             ),
             coin_totals AS (
                 SELECT wallet, venue, coin, SUM(usd) AS coin_usd,
                        ROW_NUMBER() OVER (PARTITION BY wallet, venue ORDER BY SUM(usd) DESC, coin ASC) AS rn
                 FROM base
                 GROUP BY wallet, venue, coin
             ),
             agg AS (
                 SELECT
                     wallet,
                     venue,
                     COUNT(*)::bigint AS events,
                     COALESCE(SUM(usd), 0)::double precision AS total_usd,
                     COALESCE(SUM(CASE WHEN side = 'buy' THEN usd ELSE 0 END), 0)::double precision AS buy_usd,
                     COALESCE(SUM(CASE WHEN side = 'sell' THEN usd ELSE 0 END), 0)::double precision AS sell_usd,
                     MAX(at) AS last_at,
                     COUNT(DISTINCT coin)::bigint AS coins_count
                 FROM base
                 GROUP BY wallet, venue
             )
             SELECT
                 a.wallet,
                 a.venue,
                 a.events,
                 a.total_usd,
                 a.buy_usd,
                 a.sell_usd,
                 COALESCE(ct.coin, '') AS top_coin,
                 a.last_at,
                 a.coins_count
             FROM agg a
             LEFT JOIN coin_totals ct ON ct.wallet = a.wallet AND ct.venue = a.venue AND ct.rn = 1
             ORDER BY a.total_usd DESC, a.events DESC, a.wallet ASC
             LIMIT 250",
            &[&since, &venue_filter, &hlp, &q_like, &matched_hl_addrs],
        )
        .await?;
    let venue_pg = client
        .query(
            "SELECT venue, COUNT(DISTINCT wallet)::bigint AS wallets, COUNT(*)::bigint AS events,
                    COALESCE(SUM(usd), 0)::double precision AS total_usd
             FROM whale_event
             WHERE wallet IS NOT NULL AND at >= $1 AND LOWER(wallet) <> $2
             GROUP BY venue
             ORDER BY 4 DESC",
            &[&since, &hlp],
        )
        .await?;
    let mut raw_rows: Vec<MultiVenueRawRow> = raw_pg
        .into_iter()
        .map(|r| MultiVenueRawRow {
            wallet: r.get(0),
            venue: r.get(1),
            events: r.get(2),
            total_usd: r.get(3),
            buy_usd: r.get(4),
            sell_usd: r.get(5),
            top_coin: r.get(6),
            last_at: r.get(7),
            coins_count: r.get(8),
        })
        .collect();
    let gmx_meta = state.dex_intel.gmx_enrichment_snapshot();
    // Supplement with live cached GMX v2 top realized-PnL / open-position whales so GMX v2 is populated immediately.
    if venue_filter.is_none() || venue_filter.as_deref() == Some("gmx-perp") {
        let mut seen_gmx: std::collections::HashSet<String> = raw_rows
            .iter()
            .filter(|r| r.venue == "gmx-perp")
            .map(|r| r.wallet.to_ascii_lowercase())
            .collect();
        let mut extra_gmx: Vec<&whale_dex_intel::DexWalletEnrichment> = gmx_meta
            .values()
            .filter(|d| !seen_gmx.contains(&d.wallet) && (d.open_exposure_usd >= 50_000.0 || d.realized_pnl_usd.is_some_and(|p| p > 50_000.0)))
            .collect();
        extra_gmx.sort_by(|a, b| {
            b.open_exposure_usd
                .total_cmp(&a.open_exposure_usd)
                .then_with(|| b.realized_pnl_usd.unwrap_or(0.0).total_cmp(&a.realized_pnl_usd.unwrap_or(0.0)))
        });
        for d in extra_gmx.into_iter().take(25) {
            seen_gmx.insert(d.wallet.clone());
            raw_rows.push(MultiVenueRawRow {
                wallet: d.wallet.clone(),
                venue: "gmx-perp".to_string(),
                events: d.open_positions.max(1) as i64,
                total_usd: d.open_exposure_usd.max(d.total_volume_usd.min(1e9)),
                buy_usd: d.open_exposure_usd * 0.5,
                sell_usd: d.open_exposure_usd * 0.5,
                top_coin: d.top_coin.clone().unwrap_or_default(),
                last_at: now,
                coins_count: d.open_positions.max(1) as i64,
            });
        }
        // Re-sort combined rows so supplemented GMX v2 whales are never truncated past `limit`.
        raw_rows.sort_by(|a, b| {
            b.total_usd
                .total_cmp(&a.total_usd)
                .then_with(|| b.last_at.cmp(&a.last_at))
                .then_with(|| a.wallet.cmp(&b.wallet))
        });
    }
    let mut venues: Vec<serde_json::Value> = venue_pg
        .into_iter()
        .map(|r| {
            json!({
                "venue": r.get::<_, String>(0),
                "wallets": r.get::<_, i64>(1),
                "events": r.get::<_, i64>(2),
                "totalUsd": r.get::<_, f64>(3),
            })
        })
        .collect();
    if !gmx_meta.is_empty() && !venues.iter().any(|v| v["venue"] == "gmx-perp") {
        let gmx_exp: f64 = gmx_meta.values().map(|d| d.open_exposure_usd).sum();
        venues.push(json!({
            "venue": "gmx-perp",
            "wallets": gmx_meta.len() as i64,
            "events": gmx_meta.values().map(|d| d.open_positions as i64).sum::<i64>(),
            "totalUsd": gmx_exp,
        }));
    }
    let rows = format_multi_venue_rows(raw_rows, &hl_meta, &gmx_meta, q.q.as_deref(), limit);
    Ok(Json(json!({
        "updatedAt": now,
        "hours": hours,
        "venue": venue_filter,
        "venues": venues,
        "rows": rows,
    })))
}

async fn whale_wallet_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::extract::Path(address): axum::extract::Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(limits::LONG_SHORT, &client_key) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many wallet profile lookups; wait a moment".into(),
        ));
    }
    let Some(hl) = state.hl_whales.as_ref() else {
        return Err(ApiError::not_found("hyperliquid whale tracker unavailable"));
    };
    hl.wallet_profile(&state.pool, &address)
        .await
        .map(Json)
        .map_err(|(code, msg)| ApiError(code, msg))
}

#[derive(serde::Deserialize)]
struct LongShortQuery {
    coin: Option<String>,
    period: Option<String>,
}

async fn long_short_ratio(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<LongShortQuery>) -> ApiResult<Response> {
    let coin = q.coin.as_deref().unwrap_or("").trim().to_ascii_uppercase();
    let period = q.period.as_deref().unwrap_or("5m").trim();
    state.long_short.fetch_cached(&coin, period, &state.catalog, &headers).await
}

#[derive(serde::Deserialize)]
struct FundingQuery {
    coin: Option<String>,
}

async fn funding_rates(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<FundingQuery>) -> ApiResult<Response> {
    let coin = q.coin.as_deref().unwrap_or("").trim().to_ascii_uppercase();
    state.funding.fetch_cached(&coin, &state.catalog, &headers).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_log_carries_the_head_of_a_browser_id_and_no_more() {
        assert!(valid_owner("e6a9ab8350808f3e8e1d6ae47f423b31") && !valid_owner("short") && !valid_owner("has spaces in it"));
        assert_eq!(short_owner("e6a9ab8350808f3e8e1d6ae47f423b31"), "e6a9ab83", "eight characters name it without handing it over");
        assert_eq!(short_owner("abc"), "abc", "and a malformed one is not cut mid-character");
    }

    #[test]
    fn multi_venue_leaderboard_filters_hlp_enriches_evm_and_handles_non_evm_venues() {
        let mut hl_meta = std::collections::HashMap::new();
        let evm = "0x1111111111111111111111111111111111111111".to_string();
        hl_meta.insert(evm.clone(), (82.5, Some("AlphaDesk".into())));

        let raw = vec![
            MultiVenueRawRow {
                wallet: whale_hyperliquid::HLP_VAULT_ADDRESS.into(),
                venue: "hyperliquid-perp".into(),
                events: 99,
                total_usd: 50_000_000.0,
                buy_usd: 25_000_000.0,
                sell_usd: 25_000_000.0,
                top_coin: "BTC".into(),
                last_at: 1_000,
                coins_count: 5,
            },
            MultiVenueRawRow {
                wallet: evm.to_ascii_uppercase(),
                venue: "gmx-perp".into(),
                events: 4,
                total_usd: 2_000_000.0,
                buy_usd: 1_600_000.0,
                sell_usd: 400_000.0,
                top_coin: "ETH".into(),
                last_at: 2_000,
                coins_count: 2,
            },
            MultiVenueRawRow {
                wallet: "lighter#42891".into(),
                venue: "lighter-perp".into(),
                events: 10,
                total_usd: 1_500_000.0,
                buy_usd: 500_000.0,
                sell_usd: 1_000_000.0,
                top_coin: "SOL".into(),
                last_at: 3_000,
                coins_count: 1,
            },
        ];

        let gmx_meta = std::collections::HashMap::new();
        let all = format_multi_venue_rows(raw.clone(), &hl_meta, &gmx_meta, None, 10);
        assert_eq!(all.len(), 2, "HLP vault must be excluded");
        assert_eq!(all[0]["wallet"], evm);
        assert_eq!(all[0]["isEvm"], true);
        assert_eq!(all[0]["displayName"], "AlphaDesk");
        assert_eq!(all[0]["smartScore"], 82.5);
        assert_eq!(all[0]["netFlowUsd"], 1_200_000.0);
        assert_eq!(all[1]["wallet"], "lighter#42891");
        assert_eq!(all[1]["isEvm"], false);
        assert_eq!(all[1]["netFlowUsd"], -500_000.0);

        let filtered = format_multi_venue_rows(raw, &hl_meta, &gmx_meta, Some("lighter"), 10);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0]["rank"], 1);
        assert_eq!(sanitize_venue_filter(Some("GMX-Perp")), Some("gmx-perp".into()));
        assert_eq!(sanitize_venue_filter(Some("all")), None);
        assert_eq!(sanitize_venue_filter(Some("bad;DROP TABLE")), None);
    }
}
