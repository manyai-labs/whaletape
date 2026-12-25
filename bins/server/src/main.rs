//! tradoor-server — the small API next to the static files.
//!
//! It serves the market catalogue, drawings and workspaces, and (in development)
//! the candle partitions and the built web app. Market data does not normally
//! pass through it: the browser streams from the exchanges directly and reads
//! history as static files, which nginx and the CDN serve in production. The one
//! exception is the relay (`relay.rs`), which a browser falls back to only when
//! its network blocks the exchanges' names.

mod account;
mod alert_watch;
mod alerts;
mod announce;
mod api;
mod catalog;
mod decisions;
mod discord;
mod dns;
mod drives;
mod drawings;
mod econ;
mod favourites;
mod flow;
mod footprint;
mod funding;
mod heatmap;
mod heatmap_history;
mod heatmap_vision;
mod footprint_history;
mod footprint_lighter;
mod seconds;
mod ihsg;
mod import;
mod indices;
mod journal;
mod limits;
mod live_exec;
mod llm;
mod long_short;
mod messenger;
mod news;
mod news_classify;
mod news_feeds;
mod news_hn;
mod news_pm;
mod news_story;
mod news_tg;
mod ai_trader;
mod market_maker;
mod market_regime;
mod mm_exec;
mod mm_guard;
mod mm_quant;
mod mm_replay;
mod daily_report;
mod news_wm;
mod notify;
mod liquidations;
mod open_interest;
mod paper_trades;
mod presence;
mod push;
mod scripts;
mod username;
mod relay;
mod retention;
mod rule_watch;
mod research;
mod session;
mod signals;
mod telegram;
mod trade_hub;
mod trades;
mod trading_policy;
mod training;
mod whale_alerts;
mod whale_brief;
mod whale_context;
mod whale_dex;
mod whale_dex_intel;
mod whale_hyperliquid;
mod whale_onchain;
mod whale_signals;
mod whale_wallet_backtest;
mod whale_wallet_shadow;
mod whale_wallet_watch;
mod whales;
mod workspaces;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::{Parser, Subcommand};
use tradoor_store::{DataDir, Db};
use tradoor_venues::binance;

#[derive(Parser)]
#[command(about = "tradoor API server")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long, env = "DATABASE_URL", global = true, hide_env_values = true)]
    database_url: Option<String>,
    #[arg(long, env = "TRADOOR_DATA_DIR", default_value = "./data", global = true)]
    data_dir: PathBuf,
    #[arg(long, env = "TRADOOR_BIND", default_value = "127.0.0.1:8080")]
    bind: SocketAddr,
    /// Serve the built web app from here as well (development and single-box setups).
    #[arg(long, env = "TRADOOR_WEB_DIR")]
    web_dir: Option<PathBuf>,
    #[arg(long, env = "BINANCE_SPOT_REST", default_value = binance::SPOT_REST)]
    binance_spot_rest: String,
    /// Tickers whose liquidations are kept for 24 hours, gathered from every
    /// perpetual exchange. An empty list turns the collection off.
    #[arg(long, env = "TRADOOR_LIQUIDATIONS", default_value = "BTCUSDT,ETHUSDT,SOLUSDT", value_delimiter = ',')]
    liquidations: Vec<String>,
    /// Coins whose open interest is recorded from the start; a chart asking for
    /// another adds it. An empty list turns the recording off.
    #[arg(long, env = "TRADOOR_OPEN_INTEREST", default_value = "BTC,ETH,SOL", value_delimiter = ',')]
    open_interest: Vec<String>,
    /// A Telegram bot's token (from @BotFather), for alerts sent to a chat.
    /// Without it the Telegram section of Settings says it is not set up.
    #[arg(long, env = "TRADOOR_TELEGRAM_TOKEN", default_value = "", hide_env_values = true)]
    telegram_token: String,
    /// A Discord bot (discord.com/developers): its token, the application's
    /// client id and secret, and the server readers are added to so the bot may
    /// write to them. Without all four the Discord section says it is not set up.
    #[arg(long, env = "TRADOOR_DISCORD_TOKEN", default_value = "", hide_env_values = true)]
    discord_token: String,
    #[arg(long, env = "TRADOOR_DISCORD_CLIENT_ID", default_value = "")]
    discord_client_id: String,
    #[arg(long, env = "TRADOOR_DISCORD_CLIENT_SECRET", default_value = "", hide_env_values = true)]
    discord_client_secret: String,
    #[arg(long, env = "TRADOOR_DISCORD_GUILD_ID", default_value = "")]
    discord_guild_id: String,
    /// The site's address (https://your-domain), for the link in a Telegram
    /// message that opens its chart. Without it the messages carry none.
    #[arg(long, env = "TRADOOR_SITE_URL", default_value = "")]
    site_url: String,
    /// Footprint history to read from Binance's archive of every trade, as
    /// market@first-day — binance-perp:BTCUSDT@2026-01-01 — a month at a time.
    /// Empty reads none: the history is then what the server recorded itself.
    #[arg(long, env = "TRADOOR_FOOTPRINT_HISTORY", default_value = "", value_delimiter = ',')]
    footprint_history: Vec<String>,
    /// A key of 32 characters or more opens the owner's status page
    /// (/online.html): readers on screen, Telegram accounts, the server's state.
    /// Without one the page has nothing to read.
    #[arg(long, env = "TRADOOR_ADMIN_KEY", default_value = "", hide_env_values = true)]
    admin_key: String,
    /// Optional LLM provider default for confluence alert summaries and the in-app AI drawer:
    /// auto | anthropic (claude) | openai | openrouter | venice | gemini | ollama.
    #[arg(long, env = "TRADOOR_LLM_PROVIDER", default_value = "auto")]
    llm_provider: String,
    /// Optional legacy single LLM API key (never logged or returned to browsers).
    #[arg(long, env = "TRADOOR_LLM_API_KEY", default_value = "", hide_env_values = true)]
    llm_api_key: String,
    /// Optional legacy LLM model override.
    #[arg(long, env = "TRADOOR_LLM_MODEL", default_value = "")]
    llm_model: String,
    /// Optional legacy custom LLM base URL.
    #[arg(long, env = "TRADOOR_LLM_BASE_URL", default_value = "")]
    llm_base_url: String,
    /// Claude (Anthropic) API key & optional model override.
    #[arg(long, env = "TRADOOR_ANTHROPIC_API_KEY", default_value = "", hide_env_values = true)]
    anthropic_api_key: String,
    #[arg(long, env = "TRADOOR_ANTHROPIC_MODEL", default_value = "")]
    anthropic_model: String,
    /// OpenAI API key, optional model, reasoning effort & custom base URL override.
    #[arg(long, env = "TRADOOR_OPENAI_API_KEY", default_value = "", hide_env_values = true)]
    openai_api_key: String,
    #[arg(long, env = "TRADOOR_OPENAI_MODEL", default_value = "")]
    openai_model: String,
    #[arg(long, env = "TRADOOR_OPENAI_BASE_URL", default_value = "")]
    openai_base_url: String,
    #[arg(long, env = "TRADOOR_OPENAI_REASONING_EFFORT", default_value = "")]
    openai_reasoning_effort: String,
    /// OpenRouter API key & optional model override.
    #[arg(long, env = "TRADOOR_OPENROUTER_API_KEY", default_value = "", hide_env_values = true)]
    openrouter_api_key: String,
    #[arg(long, env = "TRADOOR_OPENROUTER_MODEL", default_value = "")]
    openrouter_model: String,
    /// Venice AI API key & optional model override.
    #[arg(long, env = "TRADOOR_VENICE_API_KEY", default_value = "", hide_env_values = true)]
    venice_api_key: String,
    #[arg(long, env = "TRADOOR_VENICE_MODEL", default_value = "")]
    venice_model: String,
    /// Google Gemini API key & optional model override.
    #[arg(long, env = "TRADOOR_GEMINI_API_KEY", default_value = "", hide_env_values = true)]
    gemini_api_key: String,
    #[arg(long, env = "TRADOOR_GEMINI_MODEL", default_value = "")]
    gemini_model: String,
    /// Optional local Ollama base URL & model override.
    #[arg(long, env = "TRADOOR_OLLAMA_BASE_URL", default_value = "")]
    ollama_base_url: String,
    #[arg(long, env = "TRADOOR_OLLAMA_MODEL", default_value = "")]
    ollama_model: String,
    /// Minimum minutes between automated confluence alerts per coin (bypassed on bias flip).
    #[arg(long, env = "TRADOOR_CONFLUENCE_COOLDOWN_MIN", default_value_t = whale_alerts::default_cooldown_min())]
    confluence_cooldown_min: u64,
    /// System-1 Decision API mode: gate | shadow | jev | openai | off (default gate).
    #[arg(long, env = "TRADOOR_DECISION_MODE", default_value = "gate")]
    decision_mode: String,
    /// TypeSafe AI Jev API key, model & optional custom URL (never logged).
    #[arg(long, env = "TRADOOR_JEV_API_KEY", default_value = "", hide_env_values = true)]
    jev_api_key: String,
    #[arg(long, env = "TRADOOR_JEV_MODEL", default_value = "")]
    jev_model: String,
    #[arg(long, env = "TRADOOR_JEV_URL", default_value = "")]
    jev_url: String,
    /// OpenAI Decisions API model override (default gpt-6-luna; reuses TRADOOR_OPENAI_API_KEY).
    #[arg(long, env = "TRADOOR_OPENAI_DECISION_MODEL", default_value = "")]
    openai_decision_model: String,
    /// Minimum consensus alert_worthy probability (0..1) in active gate mode.
    #[arg(long, env = "TRADOOR_DECISION_ALERT_MIN_P")]
    decision_alert_min_p: Option<f64>,
    /// Minimum consensus trap_risk probability (0..1) that triggers a trap warning alert.
    #[arg(long, env = "TRADOOR_DECISION_TRAP_MIN_P")]
    decision_trap_min_p: Option<f64>,
    /// Optional bearer/admin token required to change System-1 decision mode via HTTP PATCH (never logged).
    #[arg(long, env = "TRADOOR_DECISION_ADMIN_TOKEN", default_value = "", hide_env_values = true)]
    decision_admin_token: String,
    /// News Radar mode: shadow (record, grade, alert with a SHADOW mark) | paper (also paper trades) | on | off.
    #[arg(long, env = "TRADOOR_NEWS_MODE", default_value = "shadow")]
    news_mode: String,
    /// Give the System-1 decision prompts a news block: off | shadow (log only) | on.
    #[arg(long, env = "TRADOOR_NEWS_CONTEXT", default_value = "off")]
    news_context: String,
    /// World Monitor base address, e.g. http://127.0.0.1:3010 (empty: that lane is off). Use an IP, not "localhost".
    #[arg(long, env = "TRADOOR_WM_URL", default_value = "")]
    wm_url: String,
    /// World Monitor API key, sent as X-WorldMonitor-Key (never logged).
    #[arg(long, env = "TRADOOR_WM_KEY", default_value = "", hide_env_values = true)]
    wm_key: String,
    /// Seconds between World Monitor digest reads (its digest is cached for up to an hour).
    #[arg(long, env = "TRADOOR_WM_POLL_SECS", default_value_t = 300)]
    wm_poll_secs: u64,
    /// JSON file of fast-lane feeds, [{"name":"..","url":".."}] (empty: the built-in list).
    #[arg(long, env = "TRADOOR_NEWS_FEEDS", default_value = "")]
    news_feeds: String,
    /// Public Telegram channels read from t.me/s/<handle>, comma-separated (empty: built-in list; "off": none).
    #[arg(long, env = "TRADOOR_NEWS_TG_CHANNELS", default_value = "")]
    news_tg_channels: String,
    /// Direct real-time Hacker News lane (Algolia + Firebase top-3 comments): `on` (default) or `off`.
    #[arg(long, env = "TRADOOR_NEWS_HN", default_value = "on")]
    news_hn: String,
    /// Minimum HN points for keyword-matched Path A triggers.
    #[arg(long, env = "TRADOOR_NEWS_HN_MIN_POINTS", default_value_t = news_hn::DEFAULT_MIN_POINTS)]
    news_hn_min_points: u32,
    /// Minimum HN points/min velocity for keyword-matched Path A triggers.
    #[arg(long, env = "TRADOOR_NEWS_HN_MIN_VEL", default_value_t = news_hn::DEFAULT_MIN_VEL)]
    news_hn_min_vel: f64,
    /// Minimum HN points for mega-velocity keyword-bypass Path B triggers.
    #[arg(long, env = "TRADOOR_NEWS_HN_BYPASS_POINTS", default_value_t = news_hn::DEFAULT_BYPASS_POINTS)]
    news_hn_bypass_points: u32,
    /// Minimum HN points/min velocity for mega-velocity keyword-bypass Path B triggers.
    #[arg(long, env = "TRADOOR_NEWS_HN_BYPASS_VEL", default_value_t = news_hn::DEFAULT_BYPASS_VEL)]
    news_hn_bypass_vel: f64,
    /// Polymarket CLOB shock sensor & live macro/crypto odds context (shadow-only): `on` (default) or `off`.
    #[arg(long, env = "TRADOOR_NEWS_PM", default_value = "on")]
    news_pm: String,
    /// Minimum Polymarket liquidity (USD) for tracked shock markets (whitelisted macro/crypto-security uses $25k).
    #[arg(long, env = "TRADOOR_NEWS_PM_MIN_LIQ", default_value_t = news_pm::DEFAULT_MIN_LIQ_USD)]
    news_pm_min_liq: f64,
    /// Minimum 15m probability jump (percentage points) to trigger a Polymarket shock (ultra-liquid >=$500k uses 8 pts).
    #[arg(long, env = "TRADOOR_NEWS_PM_JUMP_PTS", default_value_t = news_pm::DEFAULT_JUMP_PTS)]
    news_pm_jump_pts: f64,
    /// Seconds between fast-lane feed reads.
    #[arg(long, env = "TRADOOR_NEWS_POLL_SECS", default_value_t = 45)]
    news_poll_secs: u64,
    /// Most stories sent to the decision models in one hour.
    #[arg(long, env = "TRADOOR_NEWS_LLM_MAX_PER_HOUR", default_value_t = 60)]
    news_llm_max_per_hour: u32,
    /// A story opens a tape watch at or above this relevance probability and this magnitude (1-5).
    #[arg(long, env = "TRADOOR_NEWS_MIN_RELEVANCE", default_value_t = 0.50)]
    news_min_relevance: f64,
    #[arg(long, env = "TRADOOR_NEWS_MIN_MAGNITUDE", default_value_t = 2.5)]
    news_min_magnitude: f64,
    /// AI paper trader: `off`, `shadow` (ask and record, never trade) or `paper` (open paper trades). Never real orders.
    #[arg(long, env = "TRADOOR_AI_TRADER", default_value = "off")]
    ai_trader: String,
    /// Coins the AI paper trader checks, comma separated.
    #[arg(long, env = "TRADOOR_AI_TRADER_COINS", default_value = "BTC,ETH,SOL")]
    ai_trader_coins: String,
    /// Minutes between the routine checks of each coin (events check sooner).
    #[arg(long, env = "TRADOOR_AI_TRADER_EVERY_MIN", default_value_t = 60)]
    ai_trader_every_min: u64,
    /// Both models must give the chosen side at least this average probability.
    #[arg(long, env = "TRADOOR_AI_TRADER_MIN_P", default_value_t = ai_trader::DEFAULT_MIN_P)]
    ai_trader_min_p: f64,
    /// Most checks per hour (each check is two model calls).
    #[arg(long, env = "TRADOOR_AI_TRADER_MAX_PER_HOUR", default_value_t = 20)]
    ai_trader_max_per_hour: u32,
    /// Paper market-making bots on Binance's live book: `paper` to run them, `off` not to. Never real orders.
    #[arg(long, env = "TRADOOR_MARKET_MAKER", default_value = "off")]
    market_maker: String,
    /// UTC daily loss stop per market-making strategy, in USDT (0 disables).
    #[arg(long, env = "TRADOOR_MM_DAILY_LOSS_USD", default_value_t = market_maker::DEFAULT_DAILY_LOSS_USD)]
    market_maker_daily_loss_usd: f64,
    /// Daily Telegram report (top news, AI checks and leans, whale alerts, paper scorecard): `on` or `off`.
    #[arg(long, env = "TRADOOR_DAILY_REPORT", default_value = "off")]
    daily_report: String,
    /// UTC hour the daily report goes out (0-23). 12 UTC is 7:00 in Toronto in winter.
    #[arg(long, env = "TRADOOR_DAILY_REPORT_HOUR_UTC", default_value_t = 12)]
    daily_report_hour_utc: u32,
    /// Optional path to a structured, schema-validated trading policy JSON file.
    #[arg(long, env = "TRADOOR_POLICY_FILE", default_value = "")]
    policy_file: String,
    /// Night Shift read-only post-trade diagnostic review (`reports/improvements.md`): `on` or `off`. Never auto-applies.
    #[arg(long, env = "TRADOOR_NIGHTLY_REVIEW", default_value = "off")]
    nightly_review: String,
    /// Optional UTC hour override for the Night Shift diagnostic review (0-23; defaults to policy file or 02:00 UTC).
    #[arg(long, env = "TRADOOR_NIGHTLY_REVIEW_HOUR_UTC")]
    nightly_review_hour_utc: Option<u32>,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP server (the default).
    Serve,
    /// Import drawings exported from rsalianto (JSON lines; see scripts/export-rsalianto-drawings.sh).
    ImportDrawings {
        file: PathBuf,
        /// The browser id they go to (Settings → Browser id); without it they are nobody's until adopted.
        #[arg(long, default_value = "")]
        owner: String,
    },
    /// Give the drawings and workspace that have no owner — everything from
    /// before browsers had ids — to one browser id (Settings → Browser id).
    Adopt { owner: String },
    /// Replay the screener's four-hour rules over a long history of the coins
    /// it screens and write each pattern, with what was known at its entry and
    /// the bars after, as JSON lines (see research.rs). Needs no database.
    SignalResearch {
        out: PathBuf,
        #[arg(long, default_value_t = signals::COINS)]
        coins: usize,
        /// Four-hour bars read per coin: 3000 is some five hundred days.
        #[arg(long, default_value_t = 3000)]
        bars: usize,
    },
    /// Deterministic native Rust LOB replay for paper market-making strategies over recorded
    /// `.jsonl`/`.jsonl.gz` tapes (or a deterministic synthetic stress tape). Needs no database.
    MmReplay {
        /// Tape file or directory of `.jsonl`/`.jsonl.gz` files (omit to run a synthetic stress tape).
        #[arg(long)]
        tape: Option<PathBuf>,
        /// Minutes of deterministic synthetic multi-venue stress tape when `--tape` is omitted.
        #[arg(long)]
        synthetic_minutes: Option<u64>,
        /// Simulated placement/cancel latency in milliseconds.
        #[arg(long, default_value_t = market_maker::LATENCY_MS)]
        latency_ms: i64,
        /// Resting quote refresh interval in milliseconds.
        #[arg(long, default_value_t = market_maker::DEFAULT_REFRESH_MS)]
        refresh_ms: i64,
        /// Sweep Hawkes-Exp `(theta, ratio, tau_ms)` grid instead of running a single config.
        #[arg(long, default_value_t = false)]
        sweep: bool,
        /// Jointly sweep GLFT `(gamma, kappa)` x Hawkes `theta` ranked by Lighter Adv $/day.
        #[arg(long, default_value_t = false)]
        glft_sweep: bool,
        /// Run multi-config streaming ablation (GLFT OFI/gamma/kappa, Hawkes theta, Stoikov+Hawkes).
        #[arg(long, default_value_t = false)]
        ablation: bool,
        /// Optional JSON output path for the full replay report or parameter sweep.
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

/// Connections for the requests readers make, and how long one of their queries may run.
const REQUEST_CONNECTIONS: usize = 24;
const REQUEST_STATEMENT_MS: u64 = 20_000;
/// Connections for the recorders and watchers working in the background.
const WORK_CONNECTIONS: usize = 12;

/// A pool of `size` connections to Postgres. Whoever asks for one waits ten
/// seconds at most and then fails, as a statement does past `statement_ms`: the
/// defaults were two connections a core and no limit on either, and with three
/// hundred readers at once every request waited behind the one before it until
/// none was answered at all.
fn pool(url: &str, size: usize, statement_ms: Option<u64>) -> anyhow::Result<deadpool_postgres::Pool> {
    let secs = |s| Some(std::time::Duration::from_secs(s));
    deadpool_postgres::Config {
        url: Some(url.to_string()),
        // A transaction left open cannot hold its connection either.
        options: statement_ms.map(|ms| format!("-c statement_timeout={ms} -c idle_in_transaction_session_timeout={}", 3 * ms)),
        pool: Some(deadpool_postgres::PoolConfig { max_size: size, timeouts: deadpool_postgres::Timeouts { wait: secs(10), create: secs(10), recycle: secs(5) }, ..Default::default() }),
        ..Default::default()
    }
    .create_pool(Some(deadpool_postgres::Runtime::Tokio1), tokio_postgres::NoTls)
    .context("creating the connection pool")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Huge pages off for this process: with the host's THP "always", every malloc
    // arena ends up wholly resident in 2 MB pages (~950 MB held for far less in use).
    #[cfg(target_os = "linux")]
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }
    tracing_subscriber::fmt().with_target(false).init();
    let cli = Cli::parse();
    if let Some(Command::SignalResearch { out, coins, bars }) = &cli.command {
        return research::run(cli.binance_spot_rest.clone(), out, *coins, *bars).await;
    }
    if let Some(Command::MmReplay { tape, synthetic_minutes, latency_ms, refresh_ms, sweep, glft_sweep, ablation, out }) = &cli.command {
        return mm_replay::run_cli(
            tape.as_deref(),
            *synthetic_minutes,
            *latency_ms,
            *refresh_ms,
            *sweep,
            *glft_sweep,
            *ablation,
            out.as_deref(),
        );
    }
    let database_url = cli.database_url.clone().context("DATABASE_URL is required")?;

    // Migrations run on a dedicated connection before the pool opens, so every
    // pooled connection starts on the current schema.
    let mut db = Db::connect(&database_url).await.context("connecting to Postgres")?;
    db.migrate().await?;

    let pool = pool(&database_url, REQUEST_CONNECTIONS, Some(REQUEST_STATEMENT_MS))?;

    match cli.command.unwrap_or(Command::Serve) {
        Command::ImportDrawings { file, owner } => {
            if !owner.is_empty() && !api::valid_owner(&owner) {
                anyhow::bail!("--owner must be a browser id: 16 to 64 letters, digits and dashes");
            }
            import::run(&pool, &file, &owner).await
        }
        Command::SignalResearch { .. } | Command::MmReplay { .. } => unreachable!("run before the database"),
        Command::Adopt { owner } => {
            if !api::valid_owner(&owner) {
                anyhow::bail!("a browser id is 16 to 64 letters, digits and dashes — copy it from Settings");
            }
            let client = pool.get().await?;
            let drawings = client.execute("UPDATE drawing SET owner = $1 WHERE owner = ''", &[&owner]).await?;
            // The browser's own workspace, if it saved one, stays; the old shared one is dropped then.
            let workspaces = client.execute("UPDATE workspace w SET owner = $1 WHERE owner = '' AND NOT EXISTS (SELECT 1 FROM workspace o WHERE o.owner = $1 AND o.id = w.id)", &[&owner]).await?;
            tracing::info!(drawings, workspaces, owner = api::short_owner(&owner), "adopted");
            Ok(())
        }
        Command::Serve => {
            let tickers: Vec<String> = cli.liquidations.iter().map(|t| t.trim().to_string()).filter(|t| !t.is_empty()).collect();
            if let Some(bad) = tickers.iter().find(|t| !liquidations::is_ticker(t)) {
                anyhow::bail!("TRADOOR_LIQUIDATIONS: {bad:?} is not a ticker — write them like BTCUSDT,ETHUSDT");
            }
            let doh = dns::Doh::new()?;
            let coins: Vec<String> = cli.open_interest.iter().map(|c| c.trim().to_string()).filter(|c| !c.is_empty()).collect();
            if let Some(bad) = coins.iter().find(|c| open_interest::Coin::parse(c).is_none()) {
                anyhow::bail!("TRADOOR_OPEN_INTEREST: {bad:?} is not a coin — write them like BTC,ETH,1000PEPE");
            }
            // Background work has connections of its own, so a burst of readers and a
            // recorder's writes never wait on each other; its queries may run long.
            let work = self::pool(&database_url, WORK_CONNECTIONS, None)?;
            let open_interest = if coins.is_empty() { None } else { Some(open_interest::Recorder::start(work.clone(), coins, &doh).await?) };
            let token = cli.telegram_token.trim().to_string();
            let sessions = session::Sessions::load(pool.clone()).await?;
            let announcements = announce::Board::load(pool.clone()).await?;
            let messenger = messenger::Messenger::load(pool.clone()).await?;
            let telegram = if token.is_empty() { None } else { Some(telegram::Telegram::start(pool.clone(), token, &doh, sessions.clone())?) };
            let discord_keys = [&cli.discord_token, &cli.discord_client_id, &cli.discord_client_secret, &cli.discord_guild_id].map(|k| k.trim().to_string());
            let discord = if discord_keys.iter().any(|k| k.is_empty()) {
                None
            } else {
                let [token, client_id, secret, guild] = discord_keys;
                Some(discord::Discord::start(pool.clone(), token, client_id, secret, guild, &doh)?)
            };
            // Web push needs no keys of anyone's: a server that cannot start it still serves.
            let push = match push::Push::start(pool.clone(), &doh, Some(cli.site_url.trim()).filter(|s| !s.is_empty())).await {
                Ok(push) => Some(push),
                Err(e) => {
                    tracing::warn!(error = %e, "web push not started");
                    None
                }
            };
            let notify = notify::Notifier::new(telegram.clone(), discord.clone(), push.clone());
            let catalog = Arc::new(catalog::Catalog::new(cli.binance_spot_rest.clone(), &doh)?);
            let indices = indices::Indices::start(pool.clone(), &doh, &cli.data_dir)?;
            catalog.list_indices(indices.clone());
            catalog.keep_fresh();
            let econ = econ::Calendar::start(&doh)?;
            alert_watch::start(work.clone(), doh.clone(), catalog.clone(), notify.clone());
            rule_watch::start(work.clone(), &doh, catalog.clone(), notify.clone());
            let trade_hub = trade_hub::TradeHub::start(doh.clone(), catalog.clone());
            let flow_svc = flow::Flow::start(work.clone(), trade_hub.clone(), catalog.clone(), notify.clone());
            let footprint_svc = footprint::Footprint::start(work.clone(), doh.clone(), trade_hub.clone());
            let heatmap_svc = heatmap::Heatmap::start(work.clone(), doh.clone());
            heatmap_history::start(work.clone(), doh.clone());
            let history: Vec<String> = cli.footprint_history.iter().map(|h| h.trim().to_string()).filter(|h| !h.is_empty()).collect();
            footprint_history::start(work.clone(), &doh, cli.data_dir.join("footprint-archive"), history)?;
            journal::start(work.clone(), &doh, catalog.clone());
            let site = Some(cli.site_url.trim().to_string()).filter(|s| !s.is_empty());
            signals::start(work.clone(), &doh, catalog.clone(), notify.clone(), site);
            let training = training::Live::new();
            training::start(work.clone(), doh.clone(), training.clone());
            let presence = presence::Presence::start(&cli.admin_key, work.clone());
            let liquidations = (!tickers.is_empty()).then(|| liquidations::Collector::start(work.clone(), tickers, doh.clone()));
            let whales_svc = whales::Whales::start(
                work.clone(),
                doh.clone(),
                catalog.clone(),
                trade_hub.clone(),
                Some(flow_svc.clone()),
                liquidations.clone(),
                telegram.clone(),
            );
            let whale_emit = whales_svc.emitter();
            whale_onchain::start(doh.clone(), catalog.clone(), whale_emit.clone());
            whale_dex::start(doh.clone(), whale_emit.clone());
            let dex_intel = whale_dex_intel::DexIntelService::start(doh.clone());
            let hl_whales = whale_hyperliquid::HyperliquidWhales::start(work.clone(), doh.clone(), whale_emit);
            let wallet_watches = whale_wallet_watch::WalletWatches::start(work.clone(), notify.clone());
            wallet_watches.attach_hl(hl_whales.clone());
            whales_svc.attach_wallet_watches(wallet_watches.clone());
            let wallet_backtest = whale_wallet_backtest::WalletBacktestService::new(&doh);
            {
                let hl = hl_whales.clone();
                trade_hub.register(
                    "whale_hyperliquid",
                    Arc::new(move |t: &trade_hub::NormalizedTrade| hl.note_trade(t)),
                );
            }
            let long_short = long_short::LongShort::new(doh.clone());
            let funding = funding::Funding::new(doh.clone());
            let env_or = |cli_val: &str, fallback_var: &str| -> String {
                let v = cli_val.trim();
                if !v.is_empty() {
                    v.to_string()
                } else {
                    std::env::var(fallback_var).unwrap_or_default()
                }
            };
            let llm_inputs = llm::LlmEnvInputs {
                default_provider: cli.llm_provider.clone(),
                legacy_api_key: cli.llm_api_key.clone(),
                legacy_model: cli.llm_model.clone(),
                legacy_base_url: cli.llm_base_url.clone(),
                anthropic_key: env_or(&cli.anthropic_api_key, "ANTHROPIC_API_KEY"),
                anthropic_model: cli.anthropic_model.clone(),
                openai_key: env_or(&cli.openai_api_key, "OPENAI_API_KEY"),
                openai_model: cli.openai_model.clone(),
                openai_base_url: cli.openai_base_url.clone(),
                openai_reasoning_effort: cli.openai_reasoning_effort.clone(),
                openrouter_key: env_or(&cli.openrouter_api_key, "OPENROUTER_API_KEY"),
                openrouter_model: cli.openrouter_model.clone(),
                venice_key: env_or(&cli.venice_api_key, "VENICE_API_KEY"),
                venice_model: cli.venice_model.clone(),
                gemini_key: env_or(&cli.gemini_api_key, "GEMINI_API_KEY"),
                gemini_model: cli.gemini_model.clone(),
                ollama_base_url: cli.ollama_base_url.clone(),
                ollama_model: cli.ollama_model.clone(),
            };
            let llm = llm::LlmRouter::start(&llm_inputs, &doh)?;
            let decision_inputs = decisions::DecisionEnvInputs {
                mode: cli.decision_mode.clone(),
                jev_key: env_or(&cli.jev_api_key, "JEV_API_KEY"),
                jev_model: cli.jev_model.clone(),
                jev_url: cli.jev_url.clone(),
                openai_key: env_or(&cli.openai_api_key, "OPENAI_API_KEY"),
                openai_model: cli.openai_decision_model.clone(),
                openai_base_url: cli.openai_base_url.clone(),
                alert_min_p: cli.decision_alert_min_p,
                trap_min_p: cli.decision_trap_min_p,
                admin_token: cli.decision_admin_token.clone(),
            };
            let decisions = decisions::DecisionRouter::start(&decision_inputs, &doh)?;
            let news = news::News::start(
                &news::NewsEnvInputs {
                    mode: cli.news_mode.clone(),
                    context: cli.news_context.clone(),
                    wm_url: cli.wm_url.clone(),
                    wm_key: cli.wm_key.clone(),
                    wm_poll_secs: cli.wm_poll_secs,
                    feeds_path: cli.news_feeds.clone(),
                    tg_channels: cli.news_tg_channels.clone(),
                    hn_mode: cli.news_hn.clone(),
                    hn_min_points: cli.news_hn_min_points,
                    hn_min_vel: cli.news_hn_min_vel,
                    hn_bypass_points: cli.news_hn_bypass_points,
                    hn_bypass_vel: cli.news_hn_bypass_vel,
                    pm_mode: cli.news_pm.clone(),
                    pm_min_liq: cli.news_pm_min_liq,
                    pm_jump_pts: cli.news_pm_jump_pts,
                    fast_poll_secs: cli.news_poll_secs,
                    llm_max_per_hour: cli.news_llm_max_per_hour,
                    min_relevance: cli.news_min_relevance,
                    min_magnitude: cli.news_min_magnitude,
                },
                &doh,
            )?;
            let ai_trader = ai_trader::AiTrader::start(ai_trader::AiTraderEnv {
                mode: cli.ai_trader.clone(),
                coins: cli.ai_trader_coins.clone(),
                every_min: cli.ai_trader_every_min,
                min_p: cli.ai_trader_min_p,
                max_checks_per_hour: cli.ai_trader_max_per_hour,
            });
            let confluence_alerts = whale_alerts::ConfluenceAlerts::new(cli.confluence_cooldown_min);
            confluence_alerts.load(&pool).await;
            let market_maker = market_maker::MarketMaker::new(&cli.market_maker, cli.market_maker_daily_loss_usd);
            let mm_exec = mm_exec::MakerExecutor::from_env(doh.clone());
            market_maker.attach_exec(mm_exec.clone());
            market_maker.start(work.clone(), doh.clone(), confluence_alerts.clone(), trade_hub.clone(), &cli.data_dir);
            let mut loaded_policy = trading_policy::load_policy(&cli.data_dir, Some(&cli.policy_file));
            if matches!(cli.nightly_review.trim().to_ascii_lowercase().as_str(), "on" | "true" | "1" | "yes") {
                loaded_policy.policy.nightly_review.enabled = true;
            }
            if let Some(h) = cli.nightly_review_hour_utc {
                loaded_policy.policy.nightly_review.hour_utc = h.min(23);
            }
            let trading_policy = Arc::new(loaded_policy);
            let market_regime = market_regime::MarketRegimeService::new();
            let live_exec = live_exec::LiveExecutor::from_env_with_policy(&trading_policy);
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let state = api::AppState {
                econ,
                open_interest,
                flow: Some(flow_svc.clone()),
                whales: Some(whales_svc.clone()),
                hl_whales: Some(hl_whales),
                dex_intel,
                wallet_watches,
                wallet_backtest,
                long_short,
                funding,
                llm,
                decisions,
                news,
                ai_trader,
                market_maker,
                mm_exec,
                live_exec,
                trading_policy,
                market_regime,
                confluence_alerts,
                telegram,
                discord,
                push,
                notify,
                liquidations,
                pool,
                work,
                presence,
                data: DataDir::new(&cli.data_dir),
                catalog,
                relay: relay::Relay::new(doh)?,
                limits: Arc::new(limits::Limits::default()),
                indices,
                training,
                sessions,
                announcements,
                messenger,
                shutdown: shutdown_rx,
            };
            if let Some(tg) = &state.telegram {
                tg.attach_app(state.clone());
            }
            whale_alerts::start(state.clone());
            whale_wallet_shadow::spawn(state.clone());
            news::spawn(state.clone());
            ai_trader::spawn(state.clone());
            daily_report::spawn(state.clone(), daily_report::parse_schedule(&cli.daily_report, cli.daily_report_hour_utc));
            market_regime::spawn_nightly_review(state.clone());
            state.market_regime.clone().spawn_refresher(state.clone());
            retention::spawn(state.work.clone(), state.market_maker.epoch_ms(), cli.data_dir.clone());
            state.live_exec.clone().spawn_reconcile_loop();
            let app = api::router(state, cli.data_dir.clone(), cli.web_dir.clone());
            let listener = tokio::net::TcpListener::bind(cli.bind).await.with_context(|| format!("binding {}", cli.bind))?;
            tracing::info!(addr = %cli.bind, "listening");

            let flush_handle: Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>> = Arc::new(tokio::sync::Mutex::new(None));
            let flush_slot = flush_handle.clone();
            let (flow_flush, footprint_flush, heatmap_flush, whales_flush) = (
                flow_svc.clone(),
                footprint_svc.clone(),
                heatmap_svc.clone(),
                whales_svc.clone(),
            );
            let graceful = async move {
                shutdown_signal().await;
                tracing::info!("shutting down — closing SSE streams and flushing buffered streams");
                let _ = shutdown_tx.send(true);
                let handle = tokio::spawn(async move {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        futures_util::future::join4(
                            flow_flush.flush(),
                            footprint_flush.flush(),
                            heatmap_flush.flush(),
                            whales_flush.flush(),
                        ),
                    )
                    .await;
                });
                *flush_slot.lock().await = Some(handle);
            };
            let serve_result = axum::serve(listener, app)
                .with_graceful_shutdown(graceful)
                .await;
            let handle = flush_handle.lock().await.take();
            if let Some(handle) = handle {
                let _ = tokio::time::timeout(std::time::Duration::from_secs(5), handle).await;
            } else {
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    futures_util::future::join4(flow_svc.flush(), footprint_svc.flush(), heatmap_svc.flush(), whales_svc.flush()),
                )
                .await;
            }
            serve_result?;
            Ok(())
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
