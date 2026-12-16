# Whale Intelligence Suite Implementation Plan

> **For agentic workers:** Execute task-by-task using strict Test-Driven Development (RED → GREEN → REFACTOR), frequent commits, and full workspace verification at every gate. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Complete WhaleTape's dedicated Whale Intelligence Dashboard by adding the Smart Money Leaderboard, per-wallet Telegram alerts, exposure-change history, Wallet-Follow Strategy Tester, and a unified Intelligence Dashboard panel + workspace preset on top of Hyperliquid's free public feeds and existing exchange connections.

**Architecture:** Extend `whale_hyperliquid.rs` to retain full multi-window (`day`/`week`/`month`/`allTime`) PnL/ROI/volume rankings and composite Smart Money scoring from the keyless Hyperliquid leaderboard, persist position snapshots (`V68__whale_wallet_intel.sql`), add per-wallet alert subscriptions (`whale_wallet_watch.rs`) that auto-pin watched wallets into live polling and route through Telegram/Discord/Push + `/follow` & `/smart` bot commands, and add a keyless historical fill + candle backtest service (`whale_wallet_backtest.rs`) paired with an instant browser-side copy-trade simulator (`wallet-backtest.ts`). All new frontend views (`SmartMoneyView.tsx`, `WalletBacktestView.tsx`, `IntelPanel.tsx`) remain strictly lazy-loaded to protect the 72 kB core JS bundle budget.

**Tech Stack:** Rust (Axum, Tokio, PostgreSQL 18 / `refinery`), SolidJS, TypeScript, Deno 2 test runner, Biome, Vite + `size-limit`.

## Global Constraints

- Zero paid APIs or API keys required: all Hyperliquid data comes from keyless public endpoints (`stats-data.hyperliquid.xyz/Mainnet/leaderboard` and `api.hyperliquid.xyz/info`) with strict pacing and TTL caching.
- Frontend core bundle budgets (`web/package.json`): `app js <= 72 kB`, `engine worker js <= 28.5 kB`. Every new intelligence UI component MUST be lazy-loaded.
- All database SQL must be parameterized; new schema lives in `migrations/V68__whale_wallet_intel.sql` with retention pruning in `bins/server/src/retention.rs`.
- All public upstream-fetching endpoints must be rate-limited via `bins/server/src/limits.rs` and cached in memory.
- All user-supplied wallet addresses, labels, and numeric params must be strictly validated/sanitized; no `innerHTML` or unescaped HTML rendering.
- All verification gates must stay green: `cargo test --workspace --exclude tradoor-wasm --locked`, `deno task check`, `deno task lint`, `deno task test`, `deno task build`, `deno task size`.

## Review Focus

1. **Dormant or micro-account ROI gaming on leaderboard**: A $50 account with +4000% ROI or a dormant $1B bridge address with $0 trading volume must not rank #1 on Smart Money Leaderboard; require minimum account value / volume floors and dampened log-scaled PnL + multi-window consistency in `compute_smart_score`.
2. **Invalid, uppercase, or non-EVM wallet inputs**: Mixed-case `0xAbC...` addresses must normalize to lowercase; malformed hex or oversized labels must return HTTP 400 (and clean Telegram error text); valid `lighter#<id>` and Solana Drift wallets must be watchable for event alerts without crashing Hyperliquid EVM polling.
3. **Hyperliquid API throttling / partial fills / zero-candle gaps**: Backtest fill fetches must cache 5m, cap pagination (<= 3 pages), respect rate limits, and degrade cleanly when a traded coin has no candles (falling back to fill price rather than producing `NaN`/`Infinity` equity).
4. **Wallet-follow backtest edge cases**: Zero fills, fills smaller than `minWhaleUsd`, inverse direction flipping, execution lag past the last candle, 100% stop-loss / liquidation wiping equity to 0, and multi-wallet consensus deduplication must all produce finite, bounded metrics (`NaN`-free).
5. **Workspace persistence & bundle budget**: Adding panel type `intel` and layout preset `whale-intel` must round-trip cleanly through `validate()` in `web/src/workspace/model.ts`, preserve user watchlists in `presets.test.ts`, and keep `app js <= 72 kB`.

---

## File Structure

### Backend (`migrations/`, `bins/server/src/`)
- **Create** `migrations/V68__whale_wallet_intel.sql` — `whale_wallet_watch` and `whale_position_snapshot` tables + indexes.
- **Modify** `bins/server/src/retention.rs` — prune old `whale_position_snapshot` rows on retention pass.
- **Modify** `bins/server/src/whale_hyperliquid.rs` — full 4-window leaderboard parsing, `compute_smart_score`, top-250 leaderboard snapshot + query filtering, coin exposure summary + recent delta ring in `positions`, dynamic external wallet pinning (for watched wallets), on-demand cached wallet profile fetch (`fetch_wallet_profile`), and snapshot persistence hook.
- **Create** `bins/server/src/whale_wallet_watch.rs` — `WalletWatches` service, `WalletWatchGate` (per-(owner, wallet, coin) cooldown with flip/close bypass), rich Telegram alert formatting, DB CRUD handlers (`GET/PUT/DELETE /api/whales/wallet-watch`), and Telegram `/follow` + `/smart` command helpers.
- **Create** `bins/server/src/whale_wallet_backtest.rs` — cached Hyperliquid `userFillsByTime` + `candleSnapshot` fetcher (`GET /api/whales/wallets/{address}/fills`) and deterministic Rust copy-trade backtest engine (`POST /api/whales/backtest`) supporting 1–5 wallets, mirror/inverse, execution lag, sizing modes, fees/slippage, SL/TP, and full statistics.
- **Modify** `bins/server/src/whales.rs` — wire wallet-watch dispatch into `Whales` emit pipeline (alongside coin watches) so every attributed event (HL position deltas, HL prints, GMX v2, Drift, Lighter) notifies matching wallet watchers.
- **Modify** `bins/server/src/whale_alerts.rs` & `bins/server/src/telegram.rs` — wire `/follow`, `/unfollow`, and `/smart` Telegram slash commands and help text.
- **Modify** `bins/server/src/whale_brief.rs` — add read-only MCP tools `get_smart_money_leaderboard` and `get_wallet_profile`.
- **Modify** `bins/server/src/limits.rs`, `bins/server/src/api.rs`, `bins/server/src/main.rs` — register `WALLET_BACKTEST` rate limit, new routes, and startup wiring.

### Frontend (`web/src/`)
- **Create** `web/src/lib/whale-intel-types.ts` — TypeScript types for Smart Money Leaderboard, Wallet Profile, Exposure History, Wallet Watches, Wallet Fills, and Wallet Backtest config/results.
- **Create** `web/src/lib/whale-intel-api.ts` — API client wrappers for leaderboard, wallet profile, wallet watches, wallet fills, and server backtest.
- **Create** `web/src/lib/wallet-backtest.ts` & `web/src/lib/wallet-backtest.test.ts` — Pure TypeScript copy-trade backtest simulator (matching server engine) with comprehensive Deno unit tests.
- **Create** `web/src/components/SmartMoneyView.tsx` — Lazy Smart Money Leaderboard with window/sort/search controls, expandable wallet inspector (4-window stats, live positions, open orders, exposure history), 1-click Telegram Follow, and 1-click Backtest launch.
- **Create** `web/src/components/WalletBacktestView.tsx` — Lazy Wallet-Follow Strategy Tester with wallet picker (from leaderboard, tracked whales, or pasted `0x...` address, multi-wallet basket 1–5), lag/sizing/mirror-vs-inverse/SL/TP/fee/slippage controls, KPI grid, SVG equity + drawdown charts, per-coin breakdown, and clickable trade log.
- **Create** `web/src/panels/IntelPanel.tsx` & `web/src/components/intel.css` — Dedicated lazy-loaded Intelligence Dashboard panel unifying Radar, Smart Money, Positions & Exposure, Liquidity & Walls (with 1-click Heatmap toggle), Wallet Strategy Tester, and Telegram Alerts (coin + wallet watches).
- **Modify** `web/src/panels/WhalesPanel.tsx` — Add `SM` (Smart Money) and `BT` (Wallet Tester) lazy drawer tabs + 1-click wallet Follow buttons on HL positions and attributed feed rows.
- **Modify** `web/src/components/StrategyTester.tsx` — Add lazy `"Follow Wallets"` mode toggle so users opening Strategy Tester from any chart can directly test following tracked wallets.
- **Modify** `web/src/engine/worker.ts` — Forward `whaleFlow` in `copyBars` when present so Frost Script backtests can read `whale_buy` / `whale_sell` too.
- **Modify** `web/src/workspace/model.ts`, `web/src/workspace/presets.ts`, `web/src/workspace/Layout.tsx` (plus `model.test.ts` & `presets.test.ts`) — Register `intel` panel type (lazy-loaded) and add `Whale Intelligence` (`whale-intel`) recommended layout preset with Heatmap + Whale overlay + L/S Ratio enabled.

---

### Task 1: DB Migration (`V68`), Retention & Smart Money Leaderboard Engine

**Files:**
- Create: `migrations/V68__whale_wallet_intel.sql`
- Modify: `bins/server/src/retention.rs`
- Modify: `bins/server/src/whale_hyperliquid.rs`
- Modify: `bins/server/src/api.rs`

**Interfaces:**
- Produces in `whale_hyperliquid`:
  - `pub struct WindowPerf { pub pnl: f64, pub roi: f64, pub vlm: f64 }`
  - `pub struct LeaderboardWalletRow` (serializable camelCase)
  - `pub fn compute_smart_score(account_value: f64, day: &WindowPerf, week: &WindowPerf, month: &WindowPerf, all_time: &WindowPerf) -> (f64, f64)`
  - `pub fn HyperliquidWhales::leaderboard_snapshot(&self, window: &str, sort: &str, min_account_value: f64, limit: usize, query: Option<&str>) -> Value`
  - `pub fn HyperliquidWhales::set_watched_wallets(&self, wallets: Vec<String>)`
  - `pub async fn HyperliquidWhales::wallet_profile(&self, pool: &deadpool_postgres::Pool, raw_addr: &str) -> Result<Value, String>`
  - Extended `HyperliquidWhales::snapshot(&self, coin: Option<&str>) -> Value` including `coinExposure` and `recentChanges`.

- [ ] **Step 1:** Create `migrations/V68__whale_wallet_intel.sql` and update `retention.rs` with `position_snapshots` pruning + unit test.
- [ ] **Step 2:** Write failing Rust unit tests in `whale_hyperliquid.rs` for:
  - `parses_full_four_window_leaderboard_and_scores_smart_money` (verifies PnL/ROI/volume across `day`/`week`/`month`/`allTime`, penalizes micro-account ROI gaming and dormant zero-volume accounts, excludes HLP vault from trader rank).
  - `leaderboard_query_filters_sorts_and_enriches_live_exposure` (verifies `window`, `sort`, `minAccountValue`, substring `q`, and live `isTracked`/`totalExposureUsd`/`topCoin` enrichment).
  - `positions_snapshot_includes_coin_exposure_and_recent_changes` (verifies `coinExposure` long/short/net breakdown and `recentChanges` delta ring).
  - `watched_wallets_are_pinned_separately_and_evicted_cleanly` (verifies `set_watched_wallets` pins user-watched `0x...` addresses up to cap without losing seeded leaderboard wallets).
- [ ] **Step 3:** Run `cargo test -p tradoor-server whale_hyperliquid` and confirm RED.
- [ ] **Step 4:** Implement leaderboard parsing/scoring, exposure summary, watched-wallet pinning, snapshot DB persistence (`whale_position_snapshot`), and `wallet_profile` + HTTP handlers `GET /api/whales/leaderboard` and `GET /api/whales/wallets/{address}`.
- [ ] **Step 5:** Run `cargo test --workspace --exclude tradoor-wasm --locked` and verify GREEN. Commit.

---

### Task 2: Per-Wallet Telegram Alerts & Bot Commands (`/follow`, `/smart`)

**Files:**
- Create: `bins/server/src/whale_wallet_watch.rs`
- Modify: `bins/server/src/whales.rs`
- Modify: `bins/server/src/whale_alerts.rs`
- Modify: `bins/server/src/telegram.rs`
- Modify: `bins/server/src/api.rs`
- Modify: `bins/server/src/main.rs`

**Interfaces:**
- Consumes: `HyperliquidWhales::set_watched_wallets`, `HyperliquidWhales::leaderboard_snapshot`, `Notifier::send_to_owner`
- Produces in `whale_wallet_watch`:
  - `pub fn normalize_tracked_wallet(raw: &str) -> Option<(String, bool)>` (returns `(canonical, is_evm)`)
  - `pub struct WalletWatchGate` with `pub fn recipients(&mut self, watches: &[WalletWatch], ev: &WhaleEventRow, now: i64) -> Vec<(String, Option<String>)>`
  - `pub fn format_wallet_alert_text(ev: &WhaleEventRow, custom_label: Option<&str>, offset: i32) -> String`
  - `pub struct WalletWatches` service + HTTP handlers `get_wallet_watches`, `put_wallet_watch`, `delete_wallet_watch`
  - `pub async fn handle_telegram_follow(state: &AppState, owner: &str, args: &str) -> String`
  - `pub fn format_telegram_smart_leaderboard(snap: &Value) -> String`

- [ ] **Step 1:** Write failing unit tests in `whale_wallet_watch.rs` covering wallet address normalization (EVM checksummed/mixed-case, `lighter#<id>`, Solana base58, rejected garbage/too-long), `WalletWatchGate` min-USD floor ($10K), per-(owner, wallet, coin) 30s cooldown, immediate cooldown bypass on `Flipped`/`Closed`, alert formatting, and `/smart` Telegram formatting.
- [ ] **Step 2:** Run `cargo test -p tradoor-server whale_wallet_watch` and confirm RED.
- [ ] **Step 3:** Implement `whale_wallet_watch.rs`, hook into `Whales` emit loop (`whales.rs`), register `/api/whales/wallet-watch` routes (`api.rs`), wire startup sync into `HyperliquidWhales::set_watched_wallets` (`main.rs`), and add `/follow`, `/unfollow`, `/smart` to `whale_alerts.rs` and `telegram.rs`.
- [ ] **Step 4:** Run `cargo test --workspace --exclude tradoor-wasm --locked` and verify GREEN. Commit.

---

### Task 3: Wallet-Follow Strategy Tester Backend (Fills, Candles & Copy-Trade Simulator)

**Files:**
- Create: `bins/server/src/whale_wallet_backtest.rs`
- Modify: `bins/server/src/limits.rs`
- Modify: `bins/server/src/api.rs`
- Modify: `bins/server/src/main.rs`

**Interfaces:**
- Produces in `whale_wallet_backtest`:
  - `pub struct WalletFill`, `pub struct CandlePoint`, `pub struct BacktestConfig`, `pub struct WalletBacktestResult`
  - `pub fn parse_hl_user_fills(v: &Value, from_ms: i64, to_ms: i64) -> Vec<WalletFill>`
  - `pub fn simulate_wallet_copy(wallets: &[WalletFillSeries], candles: &HashMap<String, Vec<CandlePoint>>, cfg: &BacktestConfig) -> WalletBacktestResult`
  - `pub struct WalletBacktestService` with 5-minute TTL fill/candle cache + polite upstream pagination
  - HTTP handlers: `GET /api/whales/wallets/{address}/fills` and `POST /api/whales/backtest` (guarded by `limits::WALLET_BACKTEST`).

- [ ] **Step 1:** Write failing Rust unit tests in `whale_wallet_backtest.rs` covering:
  - `parses_hl_user_fills_chronologically_and_normalizes_coins` (including `kPEPE` -> `1000PEPE`, filtering spot `@107`, sorting ascending).
  - `simulates_mirror_and_inverse_wallet_copy_with_fees_and_slippage` (exact PnL, fee deduction, win rate, profit factor, inverse flipping).
  - `applies_execution_lag_and_sl_tp_using_historical_candles` (verifies lag entry price lookup, intra-candle stop-loss/take-profit hit, liquidation cap at 0 equity).
  - `simulates_multi_wallet_consensus_and_empty_inputs_safely` (2-of-2 consensus gating, zero fills / missing candles without NaN).
- [ ] **Step 2:** Run `cargo test -p tradoor-server whale_wallet_backtest` and confirm RED.
- [ ] **Step 3:** Implement `whale_wallet_backtest.rs`, add `WALLET_BACKTEST` to `limits.rs`, register routes in `api.rs`, attach service in `AppState` (`main.rs`).
- [ ] **Step 4:** Run `cargo test --workspace --exclude tradoor-wasm --locked` and verify GREEN. Commit.

---

### Task 4: Frontend Types, API Client, & Pure Client-Side Wallet-Follow Backtest Engine

**Files:**
- Create: `web/src/lib/whale-intel-types.ts`
- Create: `web/src/lib/whale-intel-api.ts`
- Create: `web/src/lib/wallet-backtest.ts`
- Create: `web/src/lib/wallet-backtest.test.ts`
- Modify: `web/src/engine/worker.ts` (`copyBars` forwards `whaleFlow` when present)

**Interfaces:**
- Produces in `wallet-backtest.ts`:
  - `DEFAULT_WALLET_BT_CONFIG: WalletBacktestConfig`
  - `simulateWalletCopy(series: readonly WalletFillSeries[], candles: Readonly<Record<string, readonly CandleTuple[]>>, cfg: WalletBacktestConfig): WalletBacktestReport`
  - `tradesToCsv(trades: readonly WalletCopyTrade[]): string`

- [ ] **Step 1:** Write failing Deno unit tests in `web/src/lib/wallet-backtest.test.ts` covering single-wallet mirror, inverse fade, execution lag against candle timestamps, stop-loss & take-profit triggers, multi-wallet consensus threshold, fixed-USD vs fixed-% vs proportional sizing, liquidation floor, and empty/malformed inputs.
- [ ] **Step 2:** Run `deno test src/lib/wallet-backtest.test.ts` and confirm RED.
- [ ] **Step 3:** Implement `whale-intel-types.ts`, `whale-intel-api.ts`, and `wallet-backtest.ts`, plus forward `whaleFlow` in `worker.ts` `copyBars`.
- [ ] **Step 4:** Run `deno task check && deno task lint && deno task test` and verify GREEN. Commit.

---

### Task 5: Smart Money Leaderboard & Wallet-Follow Strategy Tester UI Components

**Files:**
- Create: `web/src/components/SmartMoneyView.tsx`
- Create: `web/src/components/WalletBacktestView.tsx`
- Create: `web/src/components/intel.css`
- Modify: `web/src/panels/WhalesPanel.tsx`
- Modify: `web/src/components/StrategyTester.tsx`

**Interfaces:**
- `SmartMoneyView` props: `{ onJumpCoin?(coin: string): void; onBacktestWallet?(wallet: string, label?: string): void; compact?: boolean }`
- `WalletBacktestView` props: `{ initialWallets?: { wallet: string; label?: string }[]; onJumpChart?(coin: string, fromMs: number, toMs: number): void; compact?: boolean }`

- [ ] **Step 1:** Implement `SmartMoneyView.tsx` (window tabs `24h/7d/30d/All`, sort picker, min equity filter, search box, Smart Score pills, expandable live wallet inspector with 4-window grid + live positions + open orders + exposure history, 1-click Follow Telegram button, 1-click Backtest button).
- [ ] **Step 2:** Implement `WalletBacktestView.tsx` (wallet chips basket supporting 1–5 wallets from leaderboard/tracked whales/manual `0x...` paste, Lookback `7d/14d/30d/90d`, Mirror/Inverse toggle, Copy mode + size + leverage, Lag `0m/1m/5m/15m/1h`, Slippage/Fee bps, SL/TP %, Coin filter, Consensus N, KPI summary grid, SVG Equity Curve + Drawdown + Benchmark, Per-Coin PnL table, clickable Trade Log + CSV export).
- [ ] **Step 3:** Wire lazy `SM` & `BT` tabs and 1-click Follow wallet buttons into `WhalesPanel.tsx`, and wire lazy `"Follow Wallets"` mode toggle into `StrategyTester.tsx`.
- [ ] **Step 4:** Verify `deno task check && deno task lint && deno task test && deno task build && deno task size` (confirm `app js <= 72 kB`). Commit.

---

### Task 6: Dedicated Whale Intelligence Dashboard Panel & Workspace Preset + MCP Tools

**Files:**
- Create: `web/src/panels/IntelPanel.tsx`
- Modify: `web/src/workspace/model.ts`
- Modify: `web/src/workspace/model.test.ts`
- Modify: `web/src/workspace/presets.ts`
- Modify: `web/src/workspace/presets.test.ts`
- Modify: `web/src/workspace/Layout.tsx`
- Modify: `bins/server/src/whale_brief.rs`

**Interfaces:**
- Adds `'intel'` to `PanelType` (`PANEL_TITLE.intel = 'Intelligence'`), `IntelPanelState` with optional `tab?: 'radar' | 'smart' | 'positions' | 'liquidity' | 'tester' | 'alerts'`, validated in `model.ts`.
- Adds `LAYOUTS` preset `{ id: 'whale-intel', name: 'Whale Intelligence', ... }` with Heatmap (`heat: true`), Whale marks (`whales: true`), and L/S Ratio (`lsRatio: true`) active on the chart beside `intel`, `whales`, `watchlist`, and `liquidations`.
- Adds MCP tools `get_smart_money_leaderboard` and `get_wallet_profile` in `bins/server/src/whale_brief.rs`.

- [ ] **Step 1:** Write failing tests in `web/src/workspace/model.test.ts` (round-trip `intel` panel + `tab` validation), `web/src/workspace/presets.test.ts` (`whale-intel` preset includes chart with `heat: true` & `whales: true`, `intel` panel, `whales` panel, and preserves watchlists), and `bins/server/src/whale_brief.rs` (MCP tools list includes `get_smart_money_leaderboard` and `get_wallet_profile`).
- [ ] **Step 2:** Run failing tests and confirm RED.
- [ ] **Step 3:** Implement `IntelPanel.tsx` (6-tab unified Intelligence Dashboard: Pulse header + Radar / Smart Money / Positions & Exposure / Liquidity & Walls with 1-click Heatmap toggle / Wallet Strategy Tester / Telegram Alerts manager for both coins & wallets), register lazy `IntelPanel` in `Layout.tsx`, update `model.ts` & `presets.ts`, and add the 2 MCP tools to `whale_brief.rs`.
- [ ] **Step 4:** Run full backend + frontend verification suites and confirm GREEN. Commit.

---

### Task 7: Final Full Verification, Security & Quality Audit

- [ ] **Step 1:** Run full Rust test suite (`cargo test --workspace --exclude tradoor-wasm --locked`) and `cargo clippy --workspace --exclude tradoor-wasm --all-targets`.
- [ ] **Step 2:** Rebuild WASM if needed and run full web suite (`deno task check && deno task lint && deno task test && deno task build && deno task size`).
- [ ] **Step 3:** Run independent code review (Rust + TypeScript) on all diffs, fix any findings, and re-verify all suites pass with zero regressions.
