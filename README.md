<p align="center">
  <a href="https://github.com/alinojoumi8/whaletape">
    <img src="web/public/whaletape-logo.png" width="160" alt="WhaleTape">
  </a>
</p>

<h1 align="center">WhaleTape</h1>

<p align="center">
  <b>An open-source crypto orderflow &amp; whale-watching terminal in the browser.</b><br>
  Cross-venue whale tape, on-chain exchange flows, perp DEX whales, multi-venue Long/Short ratios, TPO market profiles, footprints, DOM, and Rust/WebAssembly charts across fifteen+ exchanges.
</p>

<p align="center">
  <img alt="Rust and WebAssembly" src="https://img.shields.io/badge/Rust-WebAssembly-b7410e?style=flat-square&logo=rust">
  <img alt="WebGL2" src="https://img.shields.io/badge/WebGL2-OffscreenCanvas-990000?style=flat-square&logo=webgl&logoColor=white">
  <img alt="SolidJS" src="https://img.shields.io/badge/UI-SolidJS-2c4f7c?style=flat-square&logo=solid&logoColor=white">
  <img alt="PostgreSQL 18" src="https://img.shields.io/badge/PostgreSQL-18-336791?style=flat-square&logo=postgresql&logoColor=white">
  <a href="LICENSE"><img alt="License: AGPL-3.0" src="https://img.shields.io/badge/license-AGPL--3.0-22c55e?style=flat-square"></a>
</p>

<p align="center">
  <a href="#whale-watcher--orderflow-intelligence">Whale Watcher</a> ·
  <a href="#features">Features</a> ·
  <a href="#frost-script">Frost Script</a> ·
  <a href="#run-it">Run it</a> ·
  <a href="#self-hosting">Self-hosting</a> ·
  <a href="#security">Security</a> ·
  <a href="#disclaimer">Disclaimer</a> ·
  <a href="docs/architecture.md">Architecture</a>
</p>

<p align="center">
  <img src="web/public/og.png" alt="WhaleTape — multi-exchange crypto orderflow, whale watcher, on-chain exchange flows, TPO &amp; liquidations" width="100%">
</p>

**🐋 Cross-venue Whale Watcher.** Real-time whale tape prints, resting orderbook wall sweeps &amp; spoof/pull alerts across Binance, Bybit, OKX, Bitget, Kraken, Hyperliquid, Deribit, Gate, HTX, Coin/spot and more — unified with live **on-chain BTC/ETH/ARB/BASE CEX inflows &amp; outflows** and **Hyperliquid / GMX v2 / Lighter / Drift perp DEX whale positions**.

**⚖️ Multi-venue Long/Short Ratio.** Dedicated chart sub-pane synchronized to your visible time range, combining Binance Global Accounts, Binance Top Traders, Binance Positions, Bybit, OKX, and Bitget with live extreme-bias badges.

**⚡ Light and fast.** The chart engine is Rust in a Web Worker, drawing with WebGL2 on an OffscreenCanvas, so the page thread never touches a candle. A minute chart with months behind it costs what one opened today does.

**📊 Order flow and market profile.** A DOM and a tape on fifteen exchanges, TPO profiles by session, footprints with bid and ask at every price, liquidations and net taker flow.

**❄️ Your own indicators.** Frost Script, a sandboxed Rust/WASM language that can only draw on its chart, plus browser backtesting and a built-in trading journal.

**🔓 Free and open.** AGPL-3.0, self-hostable in a single Docker container, built on top of the open-source [Tradoor Terminal](https://github.com/tradoor-terminal/tradoor) engine.

> **A tool, not advice.** WhaleTape charts market data and tracks public orderflow/on-chain telemetry. It is not a financial adviser or a broker, and every trade you make is your own decision. Read the [disclaimer](#disclaimer).

---

## Whale Watcher &amp; Orderflow Intelligence

### Track 1 — Exchange Tape, Orderbook Walls &amp; Liquidations
- **Unified multi-venue whale tape:** Tracks large aggressive buys/sells, sweep clusters, and major forced liquidations across spot and perpetual markets with configurable USD thresholds and coin presets (`BTC`, `ETH`, `SOL`, `HYPE`, `XRP`, `DOGE`, plus custom watched coins).
- **Orderbook wall detector:** Detects large resting bid/ask walls (`Wall Placed`, `Wall Swept`, `Wall Pulled / Spoof`) with client-side deduplication and flash-spam suppression.
- **Persistent history &amp; live SSE stream:** Server-side ring buffer + PostgreSQL persistence (`/api/whales`, `/api/whales/live`) paired with browser IndexedDB caching (`tradoor-whales`) and floating pause/resume &amp; filter controls.

### Track 2 — On-Chain Flows &amp; Perp DEX Whales
- **On-chain CEX flow scanner (keyless):** Monitors confirmed Bitcoin (`mempool.space` full-block pagination) and EVM (`Ethereum`, `Arbitrum`, `Base` public RPCs) transfers in and out of labeled exchange hot/cold wallets (Binance, Coinbase, Kraken, OKX, Bybit, Bitfinex, Gemini, Robinhood, Wintermute, Jump, etc.).
- **Perp DEX whale tracker:** Streams and polls large perpetual trades and position changes from **Hyperliquid**, **GMX v2 (Arbitrum)**, **Lighter**, and **Drift (Solana)**.
- **Hyperliquid wallet attribution &amp; chart position levels:** Keyless Hyperliquid clearinghouse lookup showing tracked whale entry prices, liquidation prices, leverage, side, and unrealized PnL directly inside the Whale Watcher drawer and on-chart overlays.

### Multi-Venue Long/Short Ratio Sub-Pane
- Synchronized to the active chart's visible `{from, to}` time window and plot width as you pan or zoom.
- Aggregates account and position long/short ratios across **Binance**, **Bybit**, **OKX**, and **Bitget** via `/api/long-short`.

### News Radar, System-1 Decision Gate &amp; Desk Engines
- **News Radar (`bins/server/src/news.rs`):** Multi-lane ingest (fast RSS/Atom feeds with automatic fallback &amp; exponential backoff, public Telegram channels, Hacker News, Polymarket real-time odds shocks, and macro/stablecoin depeg context), story clustering, LLM direction/magnitude classification, tape confirmation (`t0` pins drawn directly on charts), denial follow-up alerts, and an automated 15m/1h/4h/24h outcome scorecard.
- **System-1 Decision Gate &amp; Visual Verify (`bins/server/src/decisions.rs`):** Deterministic orderflow confluence paired with an optional multi-provider LLM ensemble (Claude / OpenAI / OpenRouter / Venice / Gemini / Ollama with automatic 60-minute billing/auth cooldown) plus on-demand 3-hour heatmap multimodal verification (`/api/whales/visual/verify`).
- **Paper Trading &amp; Paper Market Making (`paper_trades.rs`, `ai_trader.rs`, `market_maker.rs`):** Epoch-anchored directional paper risk engine (with VIP-0 fee/slippage accounting, archetype quarantine, and +1.0R profit-lock stops), hourly AI paper trader, and three side-by-side paper market-making engines (`fixed`, `stoikov`, `flow`) running on BTC/ETH/SOL with 500ms refresh, asymmetric adverse-drift retreat, and 1s/10s/60s markout grading.
- **Telegram Desk &amp; Native MCP:** Interactive Telegram commands (`/brief`, `/scan`, `/levels`, `/eval`, `/mm`, `/ai`, `/watch`, `/model`, `/kill`, `/help`) plus a 12-tool read-only Streamable HTTP MCP server at `/api/mcp`.
- **Opt-In Micro-Capital Execution Adapter (`live_exec.rs`):** Strictly disabled by default (`TRADOOR_LIVE_EXEC=off`); supports `dry_run`, `testnet`, and explicit-confirmation `live` execution with hard per-order/total/daily-loss caps, mandatory exchange-side `STOP_MARKET` protection, position reconciliation, and an instant kill switch (`/api/live-exec/kill` &amp; Telegram `/kill`).

---

## Features

### Charts and workspace
- Up to 20 charts at once; symbol, interval, crosshair and time kept in step
- Panels split, tab and dock by drag (including the dockable **Whales** panel); layouts saved by name
- One minute to a year, linear or log, bar replay on any chart
- Drawings belong to the market and show on every chart and timeframe of it
- Watchlists, price alerts to Telegram, themes (`WhaleTape Dark`, `Salmon Paper`, and more), a US economic calendar
- Signed in with Telegram, the same workspace syncs across devices
- Thirteen languages in Settings

### Fifteen+ exchanges
Binance, Bybit, OKX, Bitget, Kraken, Hyperliquid, Lighter, Gate, Aster, HTX, Bitfinex, Deribit, Coinbase, Bitstamp, BingX, BloFin — plus on-chain BTC/EVM and GMX v2 / Drift whale telemetry, TOTAL/TOTAL2/TOTAL3/BTC.D market indices, VIX, and equity perpetuals.

### Indicators
Built-in, Community and My scripts in one searchable picker, plus New Frost Script to write your own: EMA ribbon, EMA 200, RSI, Stoch RSI, MACD, Bollinger Bands, Keltner, Ichimoku, VWAP &amp; anchored VWAP, volume delta, CVD &amp; aggregated CVD across exchanges, OBV, volume profile, key levels, swing structure map, sessions, moon phases, open interest, and Long/Short ratio.

### DOM, tape, market profile and footprint
- Live order book by price across all exchanges with bids, asks, traded volume profile, and Pull/Stack
- TPO profiles by day, week, month or session with value area, POC, single prints and poor highs/lows
- Footprints as delta, bid × ask, volume, cluster or ladder, with per-bar stats table
- Live liquidations across eleven exchanges, net taker flow per exchange, and a 200-coin three-drive pattern screener

### Journal, paper trading and strategy tester
- Every long or short position you draw becomes a journal trade settled by live price
- Paper trading on Binance BTC, ETH, and SOL perpetuals at live prices
- Browser backtester with rule builder or Frost Script strategies, exchange fee/slippage/funding simulation, optimizer, Monte Carlo, and shareable PnL cards

---

## Frost Script

```
input length = 20 min 2 max 500 "Length"
average = ema(close, length)
plot(average, "Average", blue)
mark(crossover(close, average), "Up", below, green)
```

WhaleTape's sandboxed indicator and strategy language compiled to WebAssembly:
- Draws lines, histograms, levels, fills, marks, labels, boxes, tables, background shading and candle colours
- Reads other markets inline (`cvd("bybit-perp")`, `close("okx-spot:ETH")`)
- Runs inside a zero-import WebAssembly sandbox with strict depth, memory and step caps — see [crates/frost-script](crates/frost-script/README.md) and `/doc.html`

---

## Run it

Needs Rust 1.95 with `wasm32-unknown-unknown`, `wasm-bindgen-cli` 0.2.128, Deno 2 and Docker (`wasm-opt` optional).

```sh
cp .env.example .env          # choose a database password
docker compose up -d          # PostgreSQL 18 on 127.0.0.1:5438
./scripts/build-wasm.sh       # chart engine and Frost Script module
cargo build --release

set -a; . ./.env; set +a
./target/release/tradoor-backfill binance-perp:BTCUSDT --from 2021-09-01 --track
./target/release/tradoor-recorder &
./target/release/tradoor-server

cd web && deno install && deno task dev   # http://127.0.0.1:5173
```

> **Note on internal names:** Binary names (`tradoor-server`, `tradoor-recorder`, `tradoor-backfill`), Rust crate names, and `TRADOOR_*` environment variables are intentionally preserved for schema/config compatibility and clean upstream merges.

Markets are written `venue:SYMBOL`, for example `binance-perp:BTCUSDT`. Markets not backfilled still chart directly from each exchange's REST API.

**Tests, lint &amp; bundle checks:**
```sh
cargo test --workspace --exclude tradoor-wasm --locked
cd web && deno task check && deno task lint && deno task test && deno task build && deno task size
```

**Keys:** `a–z` symbol · `← →` timeframe · `/` or `Ctrl K` commands · `?` help · `Esc` cancel · `Delete` remove a drawing.

---

## How it's built

- **Engine:** Rust to WebAssembly (~142 kB brotli) in a Web Worker, WebGL2 on an OffscreenCanvas.
- **History:** Columnar partition files (~16 bytes/minute), cached by the browser.
- **Live:** Exchange WebSockets straight to the browser; server relay fallback when a network blocks an exchange.
- **Whale engine:** Rust server-side multi-venue aggregator, on-chain BTC/EVM scanner, Perp DEX &amp; Hyperliquid wallet tracker (`bins/server/src/whales.rs`, `whale_onchain.rs`, `whale_perp_dex.rs`, `whale_hl.rs`, `long_short.rs`).
- **Frost Script:** `crates/frost-script`, isolated WASM module validated identically on client and server.
- **Server:** Rust (Axum, Tokio) and PostgreSQL 18 for metadata and whale history.
- **UI:** SolidJS (~68 kB brotli initial bundle); dialogs, panels, and engines lazy-load on demand.

```text
crates/core          candles, timeframes, indicators and studies
crates/codec         the partition format (docs/format.md)
crates/venues        the exchanges
crates/store         the data directory and PostgreSQL metadata
crates/ingest        archive and REST sync
crates/render        the chart as a pure model
crates/wasm          the browser engine
crates/frost-script  Frost Script
bins/server          API, Whale Watcher, Long/Short, /data and the web app
bins/backfill        download history
bins/recorder        keep tracked markets current
web/                 the SolidJS app (Vite, Deno)
migrations/          PostgreSQL schema
deploy/              compose, systemd and nginx
```

More in [docs/architecture.md](docs/architecture.md).

---

## Self-hosting

<details>
<summary><b>On a server (Docker + nginx)</b></summary>

<br>

One Docker image bundles the Rust binaries and the built web app; `deploy/compose.yml` runs it beside PostgreSQL, and host nginx serves the app and proxies `/api` and `/data`.

```sh
# Build and deploy
docker build -t whaletape:latest .
ssh user@server 'sudo mkdir -p /var/www/whaletape && sudo chown $USER /var/www/whaletape'
docker save whaletape:latest | gzip | ssh user@server 'gunzip | docker load'
scp deploy/compose.yml deploy/nginx/tradoor.conf deploy/nginx/security-headers.conf deploy/nginx/http.conf user@server:/var/www/whaletape/
scp deploy/env.example user@server:/var/www/whaletape/.env

# On the server
cd /var/www/whaletape
nano .env        # POSTGRES_PASSWORD: openssl rand -hex 24
docker compose up -d
docker compose run --rm server tradoor-backfill binance-perp:BTCUSDT --from 2021-09-01 --track
```

Migrations run automatically when the server starts. Without Docker, `deploy/systemd` runs the binaries directly.

</details>

<details>
<summary><b>Configuration options</b></summary>

<br>

- **`SITE_URL`** (build-time env): Canonical URL, Open Graph absolute image URL, `robots.txt` and `sitemap.xml`.
- **`TRADOOR_ADMIN_KEY`** (server `.env`, `openssl rand -hex 32`): Opens `/online.html` status page with active readers, server load, Frost Script moderation, and announcements.
- **`TRADOOR_TELEGRAM_TOKEN`**: Enables Telegram sign-in and price/signal alert delivery.
- **`TRADOOR_WHALE_COINS` / `TRADOOR_WHALE_ONCHAIN` / `TRADOOR_WHALE_PERP_DEX`**: Tune watched whale coins and Track 2 background scanners.
- **`TRADOOR_PRIVATE_DESK`** (`false` by default): Require operator auth on read-only desk dashboards (`/api/ai-trader`, `/api/market-maker`, `/api/paper-trades`, `/api/news/status`) on proxied hosts.
- **`TRADOOR_RETENTION_*` &amp; `scripts/backup-postgres.sh`**: Automatic PostgreSQL table retention (preserving open paper trades and active epochs) plus daily `pg_dump` backup/restore tooling (`deploy/systemd/tradoor-backup.timer`).
- **Analytics:** None bundled by default.

</details>

---

## Security

- **Sessions:** Telegram sign-in issues a random token; the server stores only its hash. `/signout` revokes every session.
- **Operator &amp; Desk Guards:** Cost-incurring LLM endpoints (`/api/whales/ai/ask`, `/api/whales/decisions/test`, `/api/whales/visual/verify`), private reports/MCP (`/api/daily-report`, `/api/ai-trader/sheet`, `/api/mcp`), and live-execution controls require operator/admin authentication on proxied public hosts (`TRADOOR_DECISION_ADMIN_TOKEN`, `TRADOOR_ADMIN_KEY`, or a linked Telegram/Discord session).
- **Rate limits:** Per-IP and per-endpoint token buckets, including dedicated limits for Whale Watcher, Long/Short, and exchange relays (`bins/server/src/limits.rs`).
- **Relay:** Market-data HTTPS only, no redirects.
- **Database:** Parameterized queries throughout.
- **Page:** Strict Content Security Policy with no inline scripts; all user content rendered as text.
- **Frost Script:** Hard caps on size, recursion depth, memory, and execution steps.

---

## Disclaimer

WhaleTape is open-source software that charts market data and displays public orderflow and on-chain telemetry. It is not a financial adviser, investment adviser, broker, or exchange.

- **Not advice.** Nothing WhaleTape displays is investment advice or a recommendation to buy, sell, or hold any asset.
- **Your funds stay with you.** WhaleTape never custodies funds and is never a counterparty to any trade.
- **Third-party market &amp; chain data.** Exchange feeds and public RPCs can be delayed, incomplete, or inaccurate.
- **Your risk.** Crypto trading — especially with leverage — carries substantial risk of loss. WhaleTape and its contributors are not liable for any trading losses.
- **As is.** Provided with no warranty of any kind per sections 15 and 16 of the [LICENSE](LICENSE).

---

## Credits &amp; License

WhaleTape is a fork and extension of [Tradoor Terminal](https://github.com/tradoor-terminal/tradoor), adding the cross-venue Whale Watcher (Track 1 + Track 2 on-chain &amp; perp DEX intelligence), multi-venue Long/Short ratio pane, and WhaleTape branding.

Licensed under the [GNU Affero General Public License, version 3](LICENSE) (AGPL-3.0). If you run a modified version for others over a network, you must offer them its source code.

Original Tradoor Terminal work: Copyright © 2026 rsalianto.
WhaleTape extensions &amp; branding: Copyright © 2026 WhaleTape contributors.
