//! Paper market making: bots that keep a buy order under the price and a sell
//! order over it on Binance's perpetuals, at Binance's live best bid and ask,
//! and earn the gap when trades take both sides. Never a real order.
//!
//! Three strategies run side by side on BTC, ETH and SOL (`Model`):
//! - `fixed`: wide-spread VIP-0 control arm with vol-tiered clips and linear inventory taper.
//! - `stoikov`: infinite-horizon GLFT volatility-scaled spread, inverse-vol sizing, exponential
//!   inventory taper, cross-coin reservation skew, and 4x/2.5x vol-regime pause.
//! - `flow`: `stoikov` + microprice, muted `0.25` flow lean (strictly guarded by `half_floor`),
//!   asymmetric whale/flow widening, and BTC whale contagion defense on ETH/SOL.
//!
//! Risk engine (per strategy, anchored to reference equity `E`, default `$10,000`):
//! - Hard `half_floor_bps` invariant (`6 / 6 / 8 bp` for BTC / ETH / SOL) in normal quoting mode.
//! - Cross-coin portfolio beta-delta caps (`BTC 1.0, ETH 1.0, SOL 1.2`) with soft throttle and
//!   hard reduce-only enforcement across all 3 coins.
//! - Staged unwind ladder (`Normal -> SoftThrottle -> UnwindPassive -> UnwindTwap -> EmergencyIoc
//!   -> Halted / HwmKilled`), replacing naked cancel-on-stop.
//! - Dual VIP-0 (`2 bp` maker / `5 bp` taker unwind) AND Zero-Fee (`0 bp`) PnL reporting.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Query, State};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::time::{sleep, sleep_until, Instant};
use tokio_tungstenite::tungstenite::Message;
use tradoor_store::now_ms;
use tradoor_venues::Venue;

use crate::api::{ApiError, ApiResult, AppState};
use crate::dns::Doh;
use crate::mm_exec::{MakerExecutor, QuoteIntent, TargetQuote};
use crate::mm_guard::{CrossVenueHawkes, GuardTransition, SideExposure};
use crate::mm_quant::{
    compute_glft_quote_opts, parse_depth5, symbol_idx, CausalOfi, CovarianceTracker, Depth5Book, ImpactEstimator, MetaAllocator,
    MetaCandidate, ZeroReturnBurst, QUANT_SYMBOLS,
};
use crate::mm_replay::{utc_date_string, TapeEvent, TapeRecorder};
use crate::trade_hub::TradeHub;
use crate::trades;

/// Binance's retail maker fee (VIP 0), paid on passive fills.
pub const MAKER_FEE: f64 = 0.0002;
/// Binance's retail taker fee (VIP 0), paid on TWAP / Emergency IOC unwind fills.
pub const TAKER_FEE: f64 = 0.0005;
/// Default reference equity per strategy, in USDT (env `TRADOOR_MM_EQUITY_USD`).
pub const DEFAULT_EQUITY_USD: f64 = 10_000.0;
/// Default resting quote refresh cadence, in milliseconds (env `TRADOOR_MM_REFRESH_MS`).
/// Lowered from 1500ms -> 500ms after live fill analysis showed 27-32% negative-edge stale-quote pickoffs.
pub const DEFAULT_REFRESH_MS: i64 = 500;
/// Optional absolute UTC daily loss cap in USDT (`0` uses per-strategy % of equity ladder).
/// When explicitly set `> 0`, caps the strategy's hard daily stop at `min(equity_hard, limit)`.
pub const DEFAULT_DAILY_LOSS_USD: f64 = 0.0;

/// A new or moved quote can fill only this long after it was placed.
pub(crate) const LATENCY_MS: i64 = 150;
/// Markout horizons, in milliseconds: 1 s, 10 s and 60 s after a fill.
const MARKOUTS_MS: [i64; 3] = [1_000, 10_000, 60_000];
/// Nothing from Binance for this long means the socket is gone.
const SILENCE: Duration = Duration::from_secs(60);
const RETRY_SECS: [u64; 5] = [1, 3, 5, 10, 30];
/// Binance sends trades on `/market` and the best bid and ask on `/public`; the old `/ws` sends both.
const STREAMS: [(&str, &str); 2] = [
    ("wss://fstream.binance.com/market/ws", "wss://fstream.binance.com/public/ws"),
    ("wss://fstream.binance.com/ws", "wss://fstream.binance.com/ws"),
];

/// Volatility is sampled at most once a second, as an average over about this many samples.
const VOL_SAMPLES: f64 = 300.0;
/// Model bots wait for this many volatility samples before they quote.
const VOL_WARMUP: u64 = 30;
/// A gap longer than this (a reconnect) restarts the volatility sample, so it is not read as one huge move.
const VOL_GAP_MS: i64 = 60_000;
/// Rolling window for 24h median 1-minute volatility (used by `stoikov` vol-regime pause).
const VOL_HIST_WINDOW_MS: i64 = 24 * 3_600_000;
/// Cadence for recording a 1-minute volatility sample into the 24h median history.
const VOL_HIST_SAMPLE_MS: i64 = 60_000;
/// Minimum 1-minute history samples before `stoikov` vol pause can engage (prevents boot false triggers).
const VOL_MEDIAN_MIN_SAMPLES: usize = 30;
/// Floor on median 1m vol (bp) so flat-book noise never triggers 4x vol pause.
const VOL_MEDIAN_FLOOR_BPS: f64 = 1.0;
/// `stoikov` vol pause enters above `4.0x` 24h median and exits below `2.5x`.
const VOL_PAUSE_ENTER_MULT: f64 = 4.0;
const VOL_PAUSE_EXIT_MULT: f64 = 2.5;

/// Inverse-vol base clip target: `$0.60 / sigma_1m`, clamped to `[$200, $1,000]`.
const INV_VOL_RISK_USD_1M: f64 = 0.60;
const INV_VOL_MIN_CLIP_USD: f64 = 200.0;
const INV_VOL_MAX_CLIP_USD: f64 = 1_000.0;
/// Per-coin fractional inventory utilisation where risk-increasing quotes taper to 0 and
/// explicit reduce-only unwind begins.
const REDUCE_ONLY_U: f64 = 0.85;
/// Exponential taper decay rate for `stoikov` and `flow`.
const EXP_TAPER_K: f64 = 2.5;
/// Sanity ceiling on model half-spread, in bp.
const MAX_HALF_SPREAD_BPS: f64 = 100.0;

/// Trade flow fades with this time constant.
const FLOW_TAU_MS: f64 = 5_000.0;
/// Flow under this many order sizes reads as weak: it damps the flow signal in quiet markets.
const FLOW_FLOOR_ORDERS: f64 = 20.0;
/// How long a whale confluence alert affects the flow bot before fading to zero.
const WHALE_TTL_MS: i64 = 15 * 60_000;
/// Above this faded whale strength (e.g. |score| >= 3 in its first ~3.75 min), pull the side at risk.
const WHALE_PULL: f64 = 0.75;
/// Minimum `|score|` on BTC whale alert to widen ETH & SOL defensively on `flow`.
const BTC_WHALE_CONTAGION_SCORE: i32 = 3;
/// Defensive widening multiplier applied to ETH/SOL from BTC whale contagion.
const BTC_WHALE_CONTAGION_MULT: f64 = 0.7;

const DAY_MS: i64 = 86_400_000;
/// Residual notional under this threshold (USDT) counts as flat.
const FLAT_USD: f64 = 1.0;
pub(crate) const STRATEGIES: [&str; 4] = ["fixed", "stoikov", "flow", "glft"];

/// Binance perpetuals' price step, per coin.
fn tick(symbol: &str) -> f64 {
    match symbol {
        "BTCUSDT" => 0.1,
        _ => 0.01,
    }
}

/// Fixed V1 beta weights for cross-coin portfolio beta-delta control.
pub fn symbol_beta(symbol: &str) -> f64 {
    match symbol {
        "BTCUSDT" => 1.0,
        "ETHUSDT" => 1.0,
        "SOLUSDT" => 1.2,
        _ => 1.0,
    }
}

/// Per-symbol hard half-spread floor in bp (normal quoting mode invariant).
pub fn half_floor_bps(symbol: &str) -> f64 {
    match symbol {
        "BTCUSDT" => 6.0,
        "ETHUSDT" => 6.0,
        "SOLUSDT" => 8.0,
        _ => 6.0,
    }
}

/// Base coin name used by whale alerts (`"BTCUSDT"` -> `"BTC"`).
fn sym_coin(symbol: &str) -> &str {
    symbol.strip_suffix("USDT").unwrap_or(symbol)
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(default)
}

fn env_i64(name: &str, default: i64, min: i64) -> i64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .map(|v| v.max(min))
        .unwrap_or(default)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WhaleBias {
    Bullish,
    Bearish,
    Conflicted,
}

impl WhaleBias {
    fn name(self) -> &'static str {
        match self {
            Self::Bullish => "bullish",
            Self::Bearish => "bearish",
            Self::Conflicted => "conflicted",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WhaleAlert {
    bias: WhaleBias,
    score: i32,
    at: i64,
}

impl WhaleAlert {
    /// Active whale alert as `(directional signal in [-1, 1], conflicted strength in [0, 1])`.
    /// Linearly fades over `WHALE_TTL_MS`.
    fn signal(&self, now: i64) -> (f64, f64) {
        let age = (now - self.at).max(0);
        if age >= WHALE_TTL_MS {
            return (0.0, 0.0);
        }
        let decay = 1.0 - age as f64 / WHALE_TTL_MS as f64;
        let mag = (self.score.abs().max(1) as f64 / 3.0).min(1.0) * decay;
        match self.bias {
            WhaleBias::Bullish => (mag, 0.0),
            WhaleBias::Bearish => (-mag, 0.0),
            WhaleBias::Conflicted => (0.0, decay),
        }
    }
}

/// Risk / unwind state machine for one strategy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RiskState {
    Normal,
    SoftThrottle,
    UnwindPassive,
    UnwindTwap,
    EmergencyIoc,
    Halted,
    HwmKilled,
}

impl RiskState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::SoftThrottle => "soft_throttle",
            Self::UnwindPassive => "unwind_passive",
            Self::UnwindTwap => "unwind_twap",
            Self::EmergencyIoc => "emergency_ioc",
            Self::Halted => "halted",
            Self::HwmKilled => "hwm_killed",
        }
    }

    /// True once normal quoting has stopped (unwinding, halted for the UTC day, or HWM-killed).
    pub fn is_stopped(self) -> bool {
        !matches!(self, Self::Normal | Self::SoftThrottle)
    }
}

/// Per-strategy portfolio limits and staged unwind ladder parameters.
#[derive(Clone, Copy, Debug)]
struct StrategyConfig {
    max_gross_usd: f64,
    beta_soft_usd: f64,
    beta_hard_usd: f64,
    soft_daily_pct: f64,
    hard_daily_pct: f64,
    emerg_daily_pct: f64,
    hwm_kill_pct: f64,
    passive_unwind_ms: i64,
    twap_slices: u32,
    twap_interval_ms: i64,
}

fn strategy_config(strategy: &str) -> StrategyConfig {
    match strategy {
        "fixed" => StrategyConfig {
            max_gross_usd: 7_250.0,
            beta_soft_usd: 3_500.0,
            beta_hard_usd: 5_000.0,
            soft_daily_pct: 0.02,
            hard_daily_pct: 0.04,
            emerg_daily_pct: 0.06,
            hwm_kill_pct: 0.08,
            passive_unwind_ms: 120_000,
            twap_slices: 5,
            twap_interval_ms: 30_000,
        },
        "stoikov" => StrategyConfig {
            max_gross_usd: 10_000.0,
            beta_soft_usd: 4_000.0,
            beta_hard_usd: 6_000.0,
            soft_daily_pct: 0.02,
            hard_daily_pct: 0.04,
            emerg_daily_pct: 0.06,
            hwm_kill_pct: 0.08,
            passive_unwind_ms: 120_000,
            twap_slices: 5,
            twap_interval_ms: 30_000,
        },
        "flow" => StrategyConfig {
            max_gross_usd: 9_000.0,
            beta_soft_usd: 3_000.0,
            beta_hard_usd: 4_500.0,
            soft_daily_pct: 0.015,
            hard_daily_pct: 0.035,
            emerg_daily_pct: 0.05,
            hwm_kill_pct: 0.07,
            passive_unwind_ms: 60_000,
            twap_slices: 4,
            twap_interval_ms: 20_000,
        },
        "glft" => StrategyConfig {
            max_gross_usd: 9_500.0,
            beta_soft_usd: 3_500.0,
            beta_hard_usd: 5_000.0,
            soft_daily_pct: 0.015,
            hard_daily_pct: 0.035,
            emerg_daily_pct: 0.05,
            hwm_kill_pct: 0.07,
            passive_unwind_ms: 60_000,
            twap_slices: 4,
            twap_interval_ms: 20_000,
        },
        _ => StrategyConfig {
            max_gross_usd: 7_250.0,
            beta_soft_usd: 3_500.0,
            beta_hard_usd: 5_000.0,
            soft_daily_pct: 0.02,
            hard_daily_pct: 0.04,
            emerg_daily_pct: 0.06,
            hwm_kill_pct: 0.08,
            passive_unwind_ms: 120_000,
            twap_slices: 5,
            twap_interval_ms: 30_000,
        },
    }
}

/// Dollar thresholds resolved from `StrategyConfig`, `equity_usd`, and optional `daily_loss_override_usd`.
#[derive(Clone, Copy, Debug)]
struct ResolvedLimits {
    soft_daily_usd: f64,
    hard_daily_usd: f64,
    emerg_daily_usd: f64,
    hwm_kill_usd: f64,
}

fn resolve_limits(cfg: StrategyConfig, equity_usd: f64, daily_loss_override_usd: f64) -> ResolvedLimits {
    let eq = if equity_usd.is_finite() && equity_usd > 0.0 { equity_usd } else { DEFAULT_EQUITY_USD };
    let base_hard = eq * cfg.hard_daily_pct;
    let hard_daily_usd = if daily_loss_override_usd.is_finite() && daily_loss_override_usd > 0.0 {
        base_hard.min(daily_loss_override_usd)
    } else {
        base_hard
    };
    let soft_daily_usd = (eq * cfg.soft_daily_pct).min(hard_daily_usd * 0.5);
    let emerg_daily_usd = if hard_daily_usd < base_hard {
        (eq * cfg.emerg_daily_pct).min(hard_daily_usd * 1.5)
    } else {
        eq * cfg.emerg_daily_pct
    };
    let hwm_kill_usd = eq * cfg.hwm_kill_pct;
    ResolvedLimits { soft_daily_usd, hard_daily_usd, emerg_daily_usd, hwm_kill_usd }
}

/// Exact maker fee (in bp) at which a bot or strategy breaks even (`zero_fee_pnl / volume * 1e4`).
/// `> 0` indicates gross alpha for 0%-maker venues; `>= 2.0` clears Binance VIP-0 maker fees.
fn breakeven_fee_bps(zero_fee_pnl: f64, volume_usd: f64) -> f64 {
    if volume_usd.is_finite() && volume_usd > 0.0 && zero_fee_pnl.is_finite() {
        zero_fee_pnl / volume_usd * 1e4
    } else {
        0.0
    }
}

/// Volume-weighted realized edge vs mid, in bp (`edge / volume * 1e4`).
fn vw_edge_bps(edge: f64, volume_usd: f64) -> f64 {
    if volume_usd.is_finite() && volume_usd > 0.0 && edge.is_finite() {
        edge / volume_usd * 1e4
    } else {
        0.0
    }
}

/// Effective query lower bound for `mm_fill`, clamped to `TRADOOR_MM_EPOCH_MS`.
fn effective_since(since: i64, epoch_ms: i64) -> i64 {
    since.max(epoch_ms)
}

/// Cross-bot strategy context passed into a bot when computing target quotes.
#[derive(Clone, Copy, Debug)]
pub struct StrategyCtx {
    pub risk_state: RiskState,
    pub beta_delta_usd: f64,
    pub gross_usd: f64,
    /// Active BTC whale contagion `(dir, conflict)` for ETH/SOL on `flow` when BTC `|score| >= 3`.
    pub btc_whale_contagion: (f64, f64),
    /// Active cross-venue `FAST_PERP + BTC` Hawkes-Exp adverse-selection exposure for this symbol.
    pub hawkes_exposure: SideExposure,
    /// Paper 2 Feys `3×3` covariance multi-asset effective clip inventory (`q_eff_i`).
    pub q_eff_clips: f64,
    pub has_cov_clips: bool,
    /// Papers 3 + 5-causal: strictly causal L1–L5 delta-OFI drift in `bp / s`.
    pub mu_ofi_bps_s: f64,
    /// Paper 1 Prop 5: unconditional `@aggTrade` 2s impact estimate `\hat{\xi}` in bp.
    pub xi_bps: f64,
    /// Paper 8: State-3 zero-return burst active (L1 imbalance inverts -> zero OFI, widen defensively).
    pub burst_active: bool,
    /// Paper 4: latest Binance 8h perpetual funding rate & next settlement timestamp.
    pub funding_rate_8h: f64,
    pub next_funding_ms: i64,
}

impl Default for StrategyCtx {
    fn default() -> Self {
        Self {
            risk_state: RiskState::Normal,
            beta_delta_usd: 0.0,
            gross_usd: 0.0,
            btc_whale_contagion: (0.0, 0.0),
            hawkes_exposure: SideExposure::default(),
            q_eff_clips: 0.0,
            has_cov_clips: false,
            mu_ofi_bps_s: 0.0,
            xi_bps: 0.5,
            burst_active: false,
            funding_rate_8h: 0.0,
            next_funding_ms: 0,
        }
    }
}

/// How a bot sets its centre and spread.
#[derive(Clone, Copy, Debug)]
pub enum Model {
    /// Wide-spread VIP-0 control arm with vol-tiered clips and linear inventory taper.
    Fixed,
    /// Infinite-horizon GLFT volatility-scaled spread, inverse-vol sizing, exponential taper,
    /// cross-coin skew, 4x/2.5x vol-regime pause, and optional Hawkes guard toggle (for replay/ablation).
    Stoikov { gamma: f64, kappa: f64, horizon_s: f64, hawkes_guard: bool },
    /// `Stoikov` + microprice, muted `lean` (0.25), asymmetric whale/flow widening, BTC contagion & Hawkes guard.
    Flow { gamma: f64, kappa: f64, horizon_s: f64, lean: f64, widen: f64 },
    /// Unified Phase 2 model: exact integer-clip GLFT (Paper 1) + Feys `3×3` covariance & variance penalty
    /// (Paper 2) + strictly causal L1–L5 delta-OFI CARA drift (Papers 3 & 5) + O(1) zero-return burst
    /// defense (Paper 8) + Feys-damped funding skew (Paper 4) + `FAST_PERP+BTC` Hawkes guard (Phase 1).
    Glft { gamma: f64, kappa: f64, base_a: f64, ofi_mult: f64, ofi_defensive_only: bool },
}

impl Model {
    fn name(&self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Stoikov { .. } => "stoikov",
            Self::Flow { .. } => "flow",
            Self::Glft { .. } => "glft",
        }
    }
}

/// One strategy's settings on one coin.
#[derive(Clone, Debug)]
pub struct Params {
    pub strategy: &'static str,
    pub symbol: &'static str,
    pub model: Model,
    /// Target half spread for `fixed`, or minimum half spread floor for model bots, in bp.
    pub half_spread_bps: f64,
    /// Hard minimum half-spread floor in normal quoting mode, in bp (`6 / 6 / 8` BTC/ETH/SOL).
    pub half_floor_bps: f64,
    /// Base clip size in USDT (`fixed` static clip; model bots override with inverse-vol sizing).
    pub order_usd: f64,
    /// Base per-coin inventory cap in USDT (`fixed` static cap; model bots override with vol-scaled cap).
    pub max_pos_usd: f64,
    /// Inventory skew factor for `fixed` (strictly capped by `half - half_floor` in normal mode).
    pub skew: f64,
    /// A quote is moved only when its price is off by more than this, in basis points.
    pub requote_bps: f64,
    /// A quote rests at least this long before it is moved, unless it is off by more than a half spread.
    pub refresh_ms: i64,
}

/// The bots this server runs: each strategy on BTC, ETH and SOL (default 1,500 ms refresh).
#[cfg(test)]
pub fn default_bots() -> Vec<Params> {
    default_bots_with_refresh(DEFAULT_REFRESH_MS)
}

pub fn default_bots_with_refresh(refresh_ms: i64) -> Vec<Params> {
    // Recalibrated GLFT parameters targeting 10–16 bp half-spread in normal vol (8–18 bp/min)
    // and 20–35 bp in high vol (22–34 bp/min), using fractional inventory `u in [-1, 1]` so a
    // single fill shifts modestly rather than slamming quotes onto BBO.
    let (gamma, kappa, horizon_s) = (0.045, 0.095, 60.0);
    let models = [
        Model::Fixed,
        Model::Stoikov { gamma, kappa, horizon_s, hawkes_guard: false },
        Model::Flow { gamma, kappa, horizon_s, lean: 0.25, widen: 1.0 },
        Model::Glft { gamma: 0.08, kappa: 0.14, base_a: 0.08, ofi_mult: 1.0, ofi_defensive_only: false },
    ];
    let mut bots = Vec::new();
    for model in models {
        for symbol in ["BTCUSDT", "ETHUSDT", "SOLUSDT"] {
            let floor = half_floor_bps(symbol);
            let (half_spread_bps, order_usd, max_pos_usd) = match (model, symbol) {
                (Model::Fixed, "BTCUSDT") => (10.0, 600.0, 3_000.0),
                (Model::Fixed, "ETHUSDT") => (10.0, 500.0, 2_500.0),
                (Model::Fixed, "SOLUSDT") => (14.0, 350.0, 1_750.0),
                (Model::Fixed, _) => (10.0, 500.0, 2_500.0),
                (Model::Stoikov { .. }, _) => (floor, 500.0, 2_500.0),
                (Model::Flow { .. }, _) => (floor, 500.0, 2_000.0),
                (Model::Glft { .. }, _) => (floor, 500.0, 2_500.0),
            };
            bots.push(Params {
                strategy: model.name(),
                symbol,
                model,
                half_spread_bps,
                half_floor_bps: floor,
                order_usd,
                max_pos_usd,
                skew: 1.0,
                requote_bps: 2.0,
                refresh_ms: refresh_ms.max(100),
            });
        }
    }
    bots
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Book {
    pub bid: f64,
    pub ask: f64,
    pub bid_qty: f64,
    pub ask_qty: f64,
}

impl Book {
    fn mid(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }
    /// The middle, weighted toward the side with less size on it (where the price is likely to go next).
    fn micro(&self) -> f64 {
        let q = self.bid_qty + self.ask_qty;
        if q > 0.0 { (self.bid * self.ask_qty + self.ask * self.bid_qty) / q } else { self.mid() }
    }
    fn ok(&self) -> bool {
        self.bid > 0.0 && self.ask >= self.bid
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Quote {
    price: f64,
    qty: f64,
    /// When it reaches the exchange and can fill.
    live_at: i64,
    /// When its cancel reaches the exchange; `i64::MAX` while it stands.
    dead_at: i64,
    /// Optional resting queue volume ahead at `price` (populated by Phase 3 L2 deterministic replay).
    queue_ahead: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Fill {
    pub id: String,
    pub at: i64,
    pub strategy: &'static str,
    pub symbol: &'static str,
    pub buy: bool,
    pub price: f64,
    pub qty: f64,
    pub fee: f64,
    pub mid: f64,
    /// What the fill earned against the middle price, before fees, in USDT.
    pub edge: f64,
    pub pos_after: f64,
    /// Execution classification: `"maker"`, `"unwind_passive"`, `"unwind_twap"`, `"unwind_ioc"`.
    pub kind: &'static str,
    /// Paired A/B counterfactual tag: true if the cross-venue FAST_PERP+BTC Hawkes-Exp guard
    /// was firing against this fill's side early enough (`at - LATENCY_MS`) to cancel it.
    pub hawkes_exposed: bool,
}

/// One 8-hour Binance perpetual funding cashflow settled on an open paper position.
#[derive(Clone, Debug, PartialEq)]
pub struct FundingEvent {
    pub id: String,
    pub at: i64,
    pub strategy: &'static str,
    pub symbol: &'static str,
    pub pos: f64,
    pub mark_price: f64,
    pub rate: f64,
    pub payment_usd: f64,
}

/// Latest Binance `@markPrice@1s` snapshot for one perpetual symbol.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct MarkFunding {
    pub mark_price: f64,
    pub rate: f64,
    pub next_funding_ms: i64,
    pub last_settled_ms: i64,
}

struct Pending {
    id: String,
    at: i64,
    price: f64,
    notional: f64,
    fee: f64,
    buy: bool,
    next: usize,
}

/// One bot: a strategy on one coin.
pub struct Bot {
    pub p: Params,
    pos: f64,
    cash: f64,
    fees: f64,
    edge: f64,
    /// Cumulative 8h perpetual funding cashflows (already reflected in `cash`).
    funding_pnl: f64,
    /// Paper 9a variance decomposition: cumulative gross 60s markout USD and fees on 60s-graded fills.
    alpha60s_gross: f64,
    alpha60s_fees: f64,
    fills: u64,
    volume: f64,
    bid: Option<Quote>,
    ask: Option<Quote>,
    /// Quotes being cancelled: they can still fill until their `dead_at`.
    old_bid: Option<Quote>,
    old_ask: Option<Quote>,
    book: Book,
    seq: u64,
    pending: Vec<Pending>,
    requotes: u64,
    /// Volatility: variance of the middle's moves, in bp² per second, and its last sample.
    var_s: f64,
    vol_n: u64,
    vol_mid: f64,
    vol_at: i64,
    /// Rolling 24h history of 1-minute volatility (bp) for model 4x/2.5x vol pause.
    vol_hist_1m: VecDeque<(i64, f64)>,
    vol_hist_last_at: i64,
    vol_paused: bool,
    /// Fading sums of signed and absolute traded USDT (buyers taking = +).
    flow: f64,
    flow_abs: f64,
    flow_at: i64,
    /// Latest whale confluence alert for this coin (used by `Model::Flow`).
    whale: Option<WhaleAlert>,
    /// Last active BTC contagion state (observability for `Model::Flow` on ETH/SOL).
    btc_contagion_active: bool,
    /// Last active cross-venue Hawkes-Exp exposure mirrored for JSON observability.
    hawkes_exposure: SideExposure,
    /// Phase 2 mirrored telemetry for JSON observability.
    burst_active: bool,
    ofi_bps_per_s: f64,
    xi_bps: f64,
    funding_rate_8h: f64,
    /// The half spread last quoted, in bp.
    half_bps: f64,
    /// Last known middle price (loaded from saved fills so restarts value inventory before the first live tick).
    last_mid: f64,
    /// UTC day number (`now / DAY_MS`), equity, cumulative fees and cumulative funding at the start of that day.
    day_id: i64,
    day_start_equity: f64,
    day_start_fees: f64,
    day_start_funding: f64,
    /// Strategy's latest risk state mirrored onto the bot for quoting & JSON.
    risk_state: RiskState,
}

/// Preserves full reservation-price asymmetry even when `h` sits near `floor`:
/// the inventory-reducing side is clamped at `floor` in normal mode while the
/// inventory-accumulating side retreats by the full `raw_shift` (up to `MAX_HALF_SPREAD_BPS`).
fn asymmetric_skew_distances(h: f64, floor: f64, raw_shift: f64, reduce_only: bool) -> (f64, f64) {
    if reduce_only {
        let shift = raw_shift.clamp(-h, h);
        return (h + shift, h - shift);
    }
    if raw_shift >= 0.0 {
        let bd = (h + raw_shift).clamp(floor, MAX_HALF_SPREAD_BPS);
        let ad = (h - raw_shift).max(floor);
        (bd, ad)
    } else {
        let bd = (h + raw_shift).max(floor);
        let ad = (h - raw_shift).clamp(floor, MAX_HALF_SPREAD_BPS);
        (bd, ad)
    }
}

impl Bot {
    pub fn new(p: Params) -> Self {
        Self {
            p,
            pos: 0.0,
            cash: 0.0,
            fees: 0.0,
            edge: 0.0,
            funding_pnl: 0.0,
            alpha60s_gross: 0.0,
            alpha60s_fees: 0.0,
            fills: 0,
            volume: 0.0,
            bid: None,
            ask: None,
            old_bid: None,
            old_ask: None,
            book: Book::default(),
            seq: 0,
            pending: Vec::new(),
            requotes: 0,
            var_s: 0.0,
            vol_n: 0,
            vol_mid: 0.0,
            vol_at: 0,
            vol_hist_1m: VecDeque::new(),
            vol_hist_last_at: 0,
            vol_paused: false,
            flow: 0.0,
            flow_abs: 0.0,
            flow_at: 0,
            whale: None,
            btc_contagion_active: false,
            hawkes_exposure: SideExposure::default(),
            burst_active: false,
            ofi_bps_per_s: 0.0,
            xi_bps: 0.5,
            funding_rate_8h: 0.0,
            half_bps: 0.0,
            last_mid: 0.0,
            day_id: 0,
            day_start_equity: 0.0,
            day_start_fees: 0.0,
            day_start_funding: 0.0,
            risk_state: RiskState::Normal,
        }
    }

    fn mark(&self) -> f64 {
        if self.book.ok() { self.book.mid() } else { self.last_mid }
    }

    fn equity(&self) -> f64 {
        self.cash + self.pos * self.mark()
    }

    fn zero_fee_equity(&self) -> f64 {
        self.equity() + self.fees
    }

    fn day_pnl(&self) -> f64 {
        self.equity() - self.day_start_equity
    }

    fn day_fees(&self) -> f64 {
        (self.fees - self.day_start_fees).max(0.0)
    }

    fn day_zero_fee_pnl(&self) -> f64 {
        self.day_pnl() + self.day_fees()
    }

    fn day_funding_pnl(&self) -> f64 {
        self.funding_pnl - self.day_start_funding
    }

    /// Paper 9a net repeatable 60-second markout alpha (after fees on 60s-graded fills).
    fn alpha60s_pnl(&self) -> f64 {
        self.alpha60s_gross - self.alpha60s_fees
    }

    /// Paper 9a residual `>60s` unhedged directional inventory beta (`pnl == alpha60s_pnl + inventory_beta_pnl + funding_pnl`).
    fn inventory_beta_pnl(&self) -> f64 {
        self.equity() - self.alpha60s_pnl() - self.funding_pnl
    }

    /// Applies one Binance 8-hour perpetual funding settlement (`payment = -pos * mark * rate`).
    fn settle_funding(&mut self, mark_price: f64, rate: f64, settlement_ms: i64) -> Option<FundingEvent> {
        if !(mark_price.is_finite() && mark_price > 0.0 && rate.is_finite()) {
            return None;
        }
        if (self.pos * mark_price).abs() <= FLAT_USD {
            return None;
        }
        let payment_usd = -self.pos * mark_price * rate;
        if !payment_usd.is_finite() {
            return None;
        }
        self.cash += payment_usd;
        self.funding_pnl += payment_usd;
        Some(FundingEvent {
            id: format!("{}:{}:{settlement_ms}", self.p.strategy, self.p.symbol),
            at: settlement_ms,
            strategy: self.p.strategy,
            symbol: self.p.symbol,
            pos: self.pos,
            mark_price,
            rate,
            payment_usd,
        })
    }

    fn pos_usd(&self) -> f64 {
        self.pos * self.mark()
    }

    fn vol_1m_bps(&self) -> Option<f64> {
        (self.vol_n >= VOL_WARMUP).then(|| (self.var_s * 60.0).sqrt())
    }

    /// Rolling 24h median of 1-minute volatility (bp), once warmed up (`>= 30` minute samples).
    fn vol_median_1m_bps(&self) -> Option<f64> {
        if self.vol_hist_1m.len() < VOL_MEDIAN_MIN_SAMPLES {
            return None;
        }
        let mut vals: Vec<f64> = self.vol_hist_1m.iter().map(|(_, v)| *v).collect();
        vals.sort_by(|a, b| a.total_cmp(b));
        let mid = vals.len() / 2;
        let med = if vals.len() % 2 == 1 { vals[mid] } else { 0.5 * (vals[mid - 1] + vals[mid]) };
        Some(med.max(VOL_MEDIAN_FLOOR_BPS))
    }

    /// Effective `(base_clip_usd, per_coin_cap_usd)` before soft-throttle scaling.
    pub fn effective_sizing(&self) -> (f64, f64) {
        match self.p.model {
            Model::Fixed => (self.p.order_usd, self.p.max_pos_usd),
            Model::Stoikov { .. } | Model::Glft { .. } => {
                let q0 = self.inv_vol_clip();
                let cap = (5.0 * q0).clamp(1_250.0, 4_000.0);
                (q0, cap)
            }
            Model::Flow { .. } => {
                let q0 = self.inv_vol_clip();
                let cap = (4.0 * q0).clamp(1_000.0, 3_500.0);
                (q0, cap)
            }
        }
    }

    fn inv_vol_clip(&self) -> f64 {
        let Some(v1m_bps) = self.vol_1m_bps() else {
            return self.p.order_usd;
        };
        let sigma_1m = v1m_bps / 1e4;
        if sigma_1m <= 1e-9 {
            INV_VOL_MAX_CLIP_USD
        } else {
            (INV_VOL_RISK_USD_1M / sigma_1m).clamp(INV_VOL_MIN_CLIP_USD, INV_VOL_MAX_CLIP_USD)
        }
    }

    /// Rolls the UTC-day equity, fee & funding baselines when the clock enters a new UTC day.
    fn roll_day(&mut self, now: i64) {
        let d = now.div_euclid(DAY_MS);
        if d != self.day_id {
            if self.day_id != 0 {
                self.day_start_equity = self.equity();
                self.day_start_fees = self.fees;
                self.day_start_funding = self.funding_pnl;
            }
            self.day_id = d;
        }
    }

    /// Pulls open quotes immediately (cancels still travel for `LATENCY_MS`).
    fn cancel_quotes(&mut self, now: i64) {
        for (have, old) in [(&mut self.bid, &mut self.old_bid), (&mut self.ask, &mut self.old_ask)] {
            if let Some(q) = have.take().filter(|q| q.live_at <= now) {
                *old = Some(Quote { dead_at: now + LATENCY_MS, ..q });
            }
        }
    }

    /// Pulls only the risk-increasing resting quote (used when entering `UnwindPassive`).
    fn cancel_increasing_quote(&mut self, now: i64) {
        if self.pos > 0.0 {
            if let Some(q) = self.bid.take().filter(|q| q.live_at <= now) {
                self.old_bid = Some(Quote { dead_at: now + LATENCY_MS, ..q });
            }
        } else if self.pos < 0.0 {
            if let Some(q) = self.ask.take().filter(|q| q.live_at <= now) {
                self.old_ask = Some(Quote { dead_at: now + LATENCY_MS, ..q });
            }
        } else {
            self.cancel_quotes(now);
        }
    }

    /// Records the latest whale confluence alert for this bot's coin.
    pub fn on_whale(&mut self, bias: &str, score: i32, at: i64) {
        let Some(b) = parse_whale_bias(bias) else { return };
        if self.whale.is_none_or(|prev| at >= prev.at) {
            self.whale = Some(WhaleAlert { bias: b, score, at });
        }
    }

    fn whale_signal(&self, now: i64) -> (f64, f64) {
        self.whale.map_or((0.0, 0.0), |w| w.signal(now))
    }

    /// Adds a volatility sample when a second or more has passed, and updates `stoikov` 24h vol pause.
    fn sample_vol(&mut self, mid: f64, now: i64) {
        let dt = now - self.vol_at;
        if self.vol_at == 0 || dt > VOL_GAP_MS {
            (self.vol_mid, self.vol_at) = (mid, now);
            return;
        }
        if dt < 1_000 {
            return;
        }
        let r = (mid / self.vol_mid).ln() * 1e4;
        let sample = r * r / (dt as f64 / 1e3);
        self.var_s = if self.vol_n == 0 { sample } else { self.var_s + (sample - self.var_s) * 2.0 / (VOL_SAMPLES + 1.0) };
        self.vol_n += 1;
        (self.vol_mid, self.vol_at) = (mid, now);

        if let Some(v1m) = self.vol_1m_bps() {
            if self.vol_hist_last_at == 0 || now >= self.vol_hist_last_at + VOL_HIST_SAMPLE_MS {
                self.vol_hist_1m.push_back((now, v1m));
                self.vol_hist_last_at = now;
                let cutoff = now - VOL_HIST_WINDOW_MS;
                while self.vol_hist_1m.front().is_some_and(|(t, _)| *t < cutoff) {
                    self.vol_hist_1m.pop_front();
                }
            }
            if !matches!(self.p.model, Model::Fixed)
                && let Some(med) = self.vol_median_1m_bps()
            {
                if !self.vol_paused && v1m > VOL_PAUSE_ENTER_MULT * med {
                    self.vol_paused = true;
                    tracing::warn!(strategy = self.p.strategy, symbol = self.p.symbol, vol_1m_bps = v1m, median_bps = med, "model vol-regime pause entered");
                } else if self.vol_paused && v1m < VOL_PAUSE_EXIT_MULT * med {
                    self.vol_paused = false;
                    tracing::info!(strategy = self.p.strategy, symbol = self.p.symbol, vol_1m_bps = v1m, median_bps = med, "model vol-regime pause cleared");
                }
            }
        }
    }

    /// Adds a trade to the fading flow sums.
    fn add_flow(&mut self, usd: f64, now: i64) {
        let fade = (-((now - self.flow_at).max(0) as f64) / FLOW_TAU_MS).exp();
        self.flow = self.flow * fade + usd;
        self.flow_abs = self.flow_abs * fade + usd.abs();
        self.flow_at = now;
    }

    /// From -1 (all sellers taking) to +1 (all buyers taking); weak flow reads near 0.
    fn flow_signal(&self) -> f64 {
        let (q0, _) = self.effective_sizing();
        (self.flow / (self.flow_abs + FLOW_FLOOR_ORDERS * q0)).clamp(-1.0, 1.0)
    }

    /// Infinite-horizon GLFT/AS half-spread and unclamped inventory shift (in bp) using normalized `u in [-1, 1]`.
    fn stoikov_core(&self, gamma: f64, kappa: f64, horizon_s: f64, u: f64, spread_mult: f64) -> Option<(f64, f64)> {
        if self.vol_n < VOL_WARMUP {
            return None;
        }
        let var_t = self.var_s * horizon_s;
        let base_half = 0.5 * (gamma * var_t + 2.0 / gamma * (1.0 + gamma / kappa).ln());
        let half = (base_half * spread_mult).clamp(self.p.half_floor_bps, MAX_HALF_SPREAD_BPS);
        let raw_shift = u * gamma * var_t;
        Some((raw_shift, half))
    }

    /// Where the quotes should be now: `(bid, ask, active half spread bp, base half spread bp)`.
    fn targets(&self, book: Book, ctx: StrategyCtx, now: i64) -> (Option<Quote>, Option<Quote>, f64, f64) {
        match ctx.risk_state {
            RiskState::UnwindTwap | RiskState::EmergencyIoc | RiskState::Halted | RiskState::HwmKilled => {
                return (None, None, 0.0, 0.0);
            }
            RiskState::UnwindPassive => {
                let mid = book.mid();
                let pos_usd = self.pos * mid;
                if pos_usd > FLAT_USD {
                    let q = Quote { price: book.ask, qty: self.pos.abs(), live_at: 0, dead_at: i64::MAX, queue_ahead: 0.0 };
                    let half = ((book.ask - mid) / mid * 1e4).max(0.0);
                    return (None, Some(q), half, self.p.half_floor_bps);
                } else if pos_usd < -FLAT_USD {
                    let q = Quote { price: book.bid, qty: self.pos.abs(), live_at: 0, dead_at: i64::MAX, queue_ahead: 0.0 };
                    let half = ((mid - book.bid) / mid * 1e4).max(0.0);
                    return (Some(q), None, half, self.p.half_floor_bps);
                } else {
                    return (None, None, 0.0, 0.0);
                }
            }
            RiskState::Normal | RiskState::SoftThrottle => {}
        }

        let mid = book.mid();
        let t = tick(self.p.symbol);
        let floor = self.p.half_floor_bps;
        let cfg = strategy_config(self.p.strategy);
        let soft_throttle = ctx.risk_state == RiskState::SoftThrottle;
        let spread_mult = if soft_throttle { 1.5 } else { 1.0 };
        let size_mult = if soft_throttle { 0.5 } else { 1.0 };
        let cap_mult = if soft_throttle { 0.5 } else { 1.0 };

        let (base_q0, base_cap) = self.effective_sizing();
        let q0 = base_q0 * size_mult;
        let cap = (base_cap * cap_mult).max(FLAT_USD * 2.0);
        let pos_usd = self.pos * mid;
        let u_raw = pos_usd / cap;
        let abs_u = u_raw.abs();
        let inv = u_raw.clamp(-1.0, 1.0);
        let coin_reduce_only = abs_u >= REDUCE_ONLY_U;
        let vol_pause_ro = !matches!(self.p.model, Model::Fixed) && self.vol_paused;

        // Compute quote distances (in bp from `mid`) and flow/whale pulls.
        let (bid_bps, ask_bps, base_half, pull_bid, pull_ask, bid_tox_mult, ask_tox_mult) = match self.p.model {
            Model::Fixed => {
                let h = (self.p.half_spread_bps * spread_mult).max(floor);
                let raw_shift = self.p.skew * inv * h;
                let (bd, ad) = asymmetric_skew_distances(h, floor, raw_shift, coin_reduce_only);
                (bd, ad, h, false, false, 1.0, 1.0)
            }
            Model::Stoikov { gamma, kappa, horizon_s, hawkes_guard } => {
                let Some((inv_shift, h)) = self.stoikov_core(gamma, kappa, horizon_s, inv, spread_mult) else {
                    return (None, None, 0.0, 0.0);
                };
                // Cross-coin reservation skew from portfolio beta-delta, plus a minimum
                // inventory retreat floor (`0.55 * inv * h`) so low-vol regimes never let
                // `stoikov` accumulate directional inventory symmetrically at `floor`.
                let beta_ratio = (ctx.beta_delta_usd / cfg.beta_hard_usd).clamp(-1.0, 1.0);
                let port_skew = symbol_beta(self.p.symbol) * beta_ratio * 0.45 * h;
                let min_inv_skew = inv * 0.55 * h;
                let eff_inv_shift = if inv >= 0.0 { inv_shift.max(min_inv_skew) } else { inv_shift.min(min_inv_skew) };
                let raw_shift = eff_inv_shift + port_skew;
                let (bd, ad) = asymmetric_skew_distances(h, floor, raw_shift, coin_reduce_only);
                let pull_bid = hawkes_guard && ctx.hawkes_exposure.bid_exposed && !(pos_usd < -FLAT_USD && abs_u > 0.25) && !coin_reduce_only;
                let pull_ask = hawkes_guard && ctx.hawkes_exposure.ask_exposed && !(pos_usd > FLAT_USD && abs_u > 0.25) && !coin_reduce_only;
                (bd, ad, h, pull_bid, pull_ask, 1.0, 1.0)
            }
            Model::Flow { gamma, kappa, horizon_s, lean, widen } => {
                let Some((inv_shift, h)) = self.stoikov_core(gamma, kappa, horizon_s, inv, spread_mult) else {
                    return (None, None, 0.0, 0.0);
                };
                let f = self.flow_signal();
                let (w, conflict) = self.whale_signal(now);
                let (btc_w, btc_conflict) = ctx.btc_whale_contagion;

                // Pull endangered side on strong local whale alert OR cross-venue FAST_PERP+BTC
                // Hawkes-Exp burst, NEVER blocking inventory-reducing exits when heavily loaded.
                let hawkes_pull_bid = ctx.hawkes_exposure.bid_exposed && !(pos_usd < -FLAT_USD && abs_u > 0.25) && !coin_reduce_only;
                let hawkes_pull_ask = ctx.hawkes_exposure.ask_exposed && !(pos_usd > FLAT_USD && abs_u > 0.25) && !coin_reduce_only;
                let pull_bid = (w <= -WHALE_PULL && inv >= -0.5) || hawkes_pull_bid;
                let pull_ask = (w >= WHALE_PULL && inv <= 0.5) || hawkes_pull_ask;

                // Bug #1 & #2 fix: match Stoikov's minimum inventory retreat floor (`0.55 * inv * h`)
                // and cross-coin portfolio beta-delta reservation skew so `flow` unwinds symmetrically.
                let beta_ratio = (ctx.beta_delta_usd / cfg.beta_hard_usd).clamp(-1.0, 1.0);
                let port_skew = symbol_beta(self.p.symbol) * beta_ratio * 0.45 * h;
                let min_inv_skew = inv * 0.55 * h;
                let eff_inv_shift = if inv >= 0.0 { inv_shift.max(min_inv_skew) } else { inv_shift.min(min_inv_skew) };
                let raw_shift = eff_inv_shift + port_skew;

                // Defensive-only flow/whale model: never tighten quotes into short-term micro-bursts
                // (live 60s markouts showed chasing flow caused -3.7 to -5.4 bp adverse selection).
                let (mut bd, mut ad) = asymmetric_skew_distances(h, floor, raw_shift, coin_reduce_only);

                // Bug #3 fix: never clobber an inventory-reducing side back up to `h`. Only prevent
                // flow/whale signals from tightening a flat or accumulating side below `h`.
                if (f > 0.0 || w > 0.0 || btc_w > 0.0) && inv >= -0.05 {
                    bd = bd.max(h);
                }
                if (f < 0.0 || w < 0.0 || btc_w < 0.0) && inv <= 0.05 {
                    ad = ad.max(h);
                }

                // Asymmetric widening on the endangered side only (purely additive >= 0).
                // Bug #5 fix: damp widening & exempt conflict on the inventory-reducing side so
                // bounces (`inv > 0, f > 0` or `inv < 0, f < 0`) unwind cleanly instead of jamming shut.
                // Paper 8: zero microprice during State-3 zero-return bursts (L1 imbalance inverts!).
                let micro_bps = if !ctx.burst_active && mid > 0.0 { (book.micro() - mid) / mid * 1e4 } else { 0.0 };
                let micro_bid_p = (-micro_bps / h.max(1.0)).clamp(0.0, 1.0) * lean;
                let micro_ask_p = (micro_bps / h.max(1.0)).clamp(0.0, 1.0) * lean;
                let conflict_all = conflict + btc_conflict;
                let red_damp = (1.0 - inv.abs()).clamp(0.0, 1.0);
                let bid_reducing = pos_usd < -FLAT_USD;
                let ask_reducing = pos_usd > FLAT_USD;

                let bid_conf = if bid_reducing && inv.abs() > 0.25 { 0.0 } else { conflict_all };
                let ask_conf = if ask_reducing && inv.abs() > 0.25 { 0.0 } else { conflict_all };
                let bid_scale = if bid_reducing { red_damp } else { 1.0 };
                let ask_scale = if ask_reducing { red_damp } else { 1.0 };

                let bid_pressure =
                    ((-f).max(0.0) + (-w).max(0.0) + (-btc_w).max(0.0) + bid_conf + micro_bid_p) * bid_scale;
                let ask_pressure =
                    (f.max(0.0) + w.max(0.0) + btc_w.max(0.0) + ask_conf + micro_ask_p) * ask_scale;
                bd += h * widen * bid_pressure;
                ad += h * widen * ask_pressure;

                if !coin_reduce_only {
                    bd = bd.max(floor);
                    ad = ad.max(floor);
                }

                // Defense size throttle on endangered side under moderate flow/whale pressure.
                let bid_tox = (1.0 - 0.5 * bid_pressure.min(1.0)).max(0.25);
                let ask_tox = (1.0 - 0.5 * ask_pressure.min(1.0)).max(0.25);
                (bd, ad, h, pull_bid, pull_ask, bid_tox, ask_tox)
            }
            Model::Glft { gamma, kappa, base_a, ofi_mult, ofi_defensive_only } => {
                if self.vol_n < VOL_WARMUP {
                    return (None, None, 0.0, 0.0);
                }
                // Paper 1 exact integer clip count (`q = pos_usd / q0`, NOT normalized `u`),
                // elevated to Paper 2 Feys `3×3` covariance multi-asset effective clips when available.
                let q_local = pos_usd / q0.max(1.0);
                let q_eff = if ctx.has_cov_clips { ctx.q_eff_clips } else { q_local };
                let gq = compute_glft_quote_opts(
                    gamma,
                    kappa,
                    base_a,
                    self.var_s,
                    q_eff,
                    ctx.xi_bps,
                    ctx.mu_ofi_bps_s,
                    ctx.funding_rate_8h,
                    ctx.next_funding_ms,
                    now,
                    ctx.burst_active,
                    floor,
                    MAX_HALF_SPREAD_BPS,
                    spread_mult,
                    if ofi_defensive_only { 0.0 } else { ofi_mult },
                );
                let h = gq.base_half_bps;
                let (mut bd, mut ad) = asymmetric_skew_distances(h, floor, gq.raw_shift_bps, coin_reduce_only);

                // Optional defensive-only OFI mode: never tighten quotes into noisy L5 OFI flips;
                // only widen the endangered non-reducing side against incoming causal OFI drift.
                let bid_reducing = pos_usd < -FLAT_USD;
                let ask_reducing = pos_usd > FLAT_USD;
                if ofi_defensive_only && !ctx.burst_active && ofi_mult.abs() > 1e-9 {
                    let g = gamma.max(1e-4);
                    let vs = self.var_s.max(0.05);
                    let ofi_widen = ((ctx.mu_ofi_bps_s * ofi_mult / (g * vs)) * gq.c1_bps).clamp(-0.4 * h, 0.4 * h);
                    if ofi_widen > 0.0 && !ask_reducing {
                        ad = (ad + ofi_widen).min(MAX_HALF_SPREAD_BPS);
                    } else if ofi_widen < 0.0 && !bid_reducing {
                        bd = (bd + (-ofi_widen)).min(MAX_HALF_SPREAD_BPS);
                    }
                }

                // Paper 8: during State-3 zero-return bursts, OFI is already zeroed inside `compute_glft_quote_opts`;
                // also defensively widen non-reducing side(s) by +25% of base half-spread.
                if ctx.burst_active {
                    if !bid_reducing {
                        bd = (bd + 0.25 * h).min(MAX_HALF_SPREAD_BPS);
                    }
                    if !ask_reducing {
                        ad = (ad + 0.25 * h).min(MAX_HALF_SPREAD_BPS);
                    }
                }

                // Phase 1 `FAST_PERP + BTC` Hawkes-Exp adverse-selection pull (never blocks heavy exits).
                let pull_bid = ctx.hawkes_exposure.bid_exposed && !(pos_usd < -FLAT_USD && abs_u > 0.25) && !coin_reduce_only;
                let pull_ask = ctx.hawkes_exposure.ask_exposed && !(pos_usd > FLAT_USD && abs_u > 0.25) && !coin_reduce_only;
                (bd, ad, h, pull_bid, pull_ask, 1.0, 1.0)
            }
        };

        // Convert distances to resting maker prices; strictly enforce post-tick `half_floor` in normal mode.
        let max_normal_bid = ((mid * (1.0 - floor / 1e4)) / t).floor() * t;
        let min_normal_ask = ((mid * (1.0 + floor / 1e4)) / t).ceil() * t;

        let mut bid_px = ((mid * (1.0 - bid_bps / 1e4)) / t).floor() * t;
        let mut ask_px = ((mid * (1.0 + ask_bps / 1e4)) / t).ceil() * t;
        if !(coin_reduce_only && pos_usd < -FLAT_USD) {
            bid_px = bid_px.min(max_normal_bid);
        }
        if !(coin_reduce_only && pos_usd > FLAT_USD) {
            ask_px = ask_px.max(min_normal_ask);
        }
        // Never cross the book: a maker order sits at or behind the best price.
        bid_px = bid_px.min(book.bid);
        ask_px = ask_px.max(book.ask);

        // Asymmetric inventory size tapering.
        let taper_inc = if coin_reduce_only {
            0.0
        } else if matches!(self.p.model, Model::Fixed) {
            (1.0 - abs_u / REDUCE_ONLY_U).max(0.0)
        } else {
            (-EXP_TAPER_K * abs_u).exp()
        };
        let taper_red = (1.0 + 0.5 * abs_u.min(1.0)).min(1.5);

        let (mut buy_usd, mut sell_usd) = if pos_usd > FLAT_USD {
            (q0 * taper_inc, q0 * taper_red)
        } else if pos_usd < -FLAT_USD {
            (q0 * taper_red, q0 * taper_inc)
        } else {
            (q0, q0)
        };

        // Flow/whale endangered-side size throttle.
        buy_usd *= bid_tox_mult;
        sell_usd *= ask_tox_mult;

        // `stoikov` 4x/2.5x vol-regime pause: force reduce-only (or completely flat pause).
        if vol_pause_ro {
            if pos_usd > FLAT_USD {
                buy_usd = 0.0;
                sell_usd = sell_usd.min(pos_usd);
            } else if pos_usd < -FLAT_USD {
                sell_usd = 0.0;
                buy_usd = buy_usd.min(pos_usd.abs());
            } else {
                return (None, None, base_half, base_half);
            }
        }

        // Single-coin reduce-only caps reducing side so it cannot flip sign past 0.
        if coin_reduce_only {
            if pos_usd > FLAT_USD {
                buy_usd = 0.0;
                sell_usd = sell_usd.min(pos_usd);
            } else if pos_usd < -FLAT_USD {
                sell_usd = 0.0;
                buy_usd = buy_usd.min(pos_usd.abs());
            }
        }

        // Single-coin headroom cap.
        let room_buy = (cap - pos_usd).max(0.0);
        let room_sell = (cap + pos_usd).max(0.0);
        buy_usd = buy_usd.min(room_buy);
        sell_usd = sell_usd.min(room_sell);

        // Strategy gross cap on risk-increasing sides.
        let gross_room = (cfg.max_gross_usd - ctx.gross_usd).max(0.0);
        if pos_usd >= -FLAT_USD {
            buy_usd = buy_usd.min(gross_room);
        }
        if pos_usd <= FLAT_USD {
            sell_usd = sell_usd.min(gross_room);
        }

        // Cross-coin portfolio beta-delta cap (soft throttle + hard reduce-only across all 3 coins).
        let beta_i = symbol_beta(self.p.symbol);
        let abs_beta = ctx.beta_delta_usd.abs();
        let beta_room_usd = ((cfg.beta_hard_usd - abs_beta).max(0.0)) / beta_i;
        let beta_scale = if abs_beta >= cfg.beta_hard_usd {
            0.0
        } else if abs_beta >= cfg.beta_soft_usd {
            let span = (cfg.beta_hard_usd - cfg.beta_soft_usd).max(1.0);
            0.5 * ((cfg.beta_hard_usd - abs_beta) / span).clamp(0.0, 1.0)
        } else {
            1.0
        };
        if ctx.beta_delta_usd > FLAT_USD {
            buy_usd = (buy_usd * beta_scale).min(beta_room_usd);
        } else if ctx.beta_delta_usd < -FLAT_USD {
            sell_usd = (sell_usd * beta_scale).min(beta_room_usd);
        }

        let side = |price: f64, usd_amt: f64, pull: bool| {
            (!pull && usd_amt > FLAT_USD && mid > 0.0).then(|| Quote {
                price,
                qty: usd_amt / mid,
                live_at: 0,
                dead_at: i64::MAX,
                queue_ahead: 0.0,
            })
        };
        let (qb, qa) = (side(bid_px, buy_usd, pull_bid), side(ask_px, sell_usd, pull_ask));
        let half = match (qb.is_some(), qa.is_some()) {
            (true, true) => 0.5 * (bid_bps + ask_bps),
            (true, false) => bid_bps,
            (false, true) => ask_bps,
            (false, false) => base_half,
        };
        (qb, qa, half, base_half)
    }

    /// Convenience single-bot entry point with default `StrategyCtx::Normal` (used in isolated tests).
    #[cfg(test)]
    pub fn on_book(&mut self, book: Book, now: i64) -> Vec<(String, usize, f64)> {
        self.on_book_with_ctx(book, StrategyCtx::default(), now)
    }

    /// A new best bid and ask: move quotes that are off, and return markouts now due as `(fill id, horizon index, bps)`.
    #[cfg(test)]
    pub fn on_book_with_ctx(&mut self, book: Book, ctx: StrategyCtx, now: i64) -> Vec<(String, usize, f64)> {
        self.on_book_with_ctx_opts(book, ctx, now, LATENCY_MS, None)
    }

    /// Extended book update supporting custom placement/cancel latency and L2 depth5 queue-ahead
    /// initialization (used identically by Phase 3 deterministic LOB replay).
    pub(crate) fn on_book_with_ctx_opts(
        &mut self,
        book: Book,
        ctx: StrategyCtx,
        now: i64,
        latency_ms: i64,
        depth5: Option<&Depth5Book>,
    ) -> Vec<(String, usize, f64)> {
        if !book.ok() {
            return Vec::new();
        }
        self.book = book;
        self.last_mid = book.mid();
        self.risk_state = ctx.risk_state;
        self.btc_contagion_active = ctx.btc_whale_contagion.0 != 0.0 || ctx.btc_whale_contagion.1 > 0.0;
        self.hawkes_exposure = ctx.hawkes_exposure;
        self.burst_active = ctx.burst_active;
        self.ofi_bps_per_s = ctx.mu_ofi_bps_s;
        self.xi_bps = ctx.xi_bps;
        self.funding_rate_8h = ctx.funding_rate_8h;
        self.sample_vol(book.mid(), now);

        let (want_bid, want_ask, half, base_half) = self.targets(book, ctx, now);
        self.half_bps = half;
        let (requote, refresh) = (self.p.requote_bps, self.p.refresh_ms);
        let passive_unwind = ctx.risk_state == RiskState::UnwindPassive;
        let whale_at = matches!(self.p.model, Model::Flow { .. }).then_some(self.whale).flatten().map(|w| w.at);
        let floor = self.p.half_floor_bps;
        let mid_now = book.mid();
        let off = |have: &Option<Quote>, want: &Option<Quote>, is_bid: bool| match (have, want) {
            (Some(h), Some(w)) => {
                if passive_unwind {
                    return (h.price - w.price).abs() >= tick(self.p.symbol) * 0.5
                        || (h.qty - w.qty).abs() > h.qty.max(1e-9) * 0.25;
                }
                let bps = (h.price - w.price).abs() / w.price * 1e4;
                // Asymmetric adverse-drift guard: if mid moved TOWARD our resting quote so remaining
                // margin dropped below 65% of `half_floor_bps` (or our quote needs to retreat >= 35% of base_half),
                // cancel/replace IMMEDIATELY instead of waiting `refresh_ms` and eating negative-edge fills!
                let margin_bps = if is_bid {
                    (mid_now - h.price) / mid_now * 1e4
                } else {
                    (h.price - mid_now) / mid_now * 1e4
                };
                let retreating = if is_bid { w.price < h.price } else { w.price > h.price };
                let adverse_danger = retreating && (margin_bps < floor * 0.65 || bps > base_half * 0.45);
                let qty_shrink = w.qty < h.qty * 0.85;
                let qty_changed = (h.qty - w.qty).abs() > h.qty.max(1e-9) * 0.15;
                let placed = h.live_at - latency_ms;
                let fresh_whale = whale_at.is_some_and(|t| t > placed);
                adverse_danger || qty_shrink || ((bps > requote || qty_changed) && (now >= placed + refresh || fresh_whale)) || bps > base_half
            }
            (None, None) => false,
            _ => true,
        };
        let replace = |have: &mut Option<Quote>, old: &mut Option<Quote>, want: Option<Quote>, is_bid: bool| {
            if let Some(q) = have.take().filter(|q| q.live_at <= now) {
                *old = Some(Quote { dead_at: now + latency_ms, ..q });
            }
            *have = want.map(|q| {
                let qa = depth5.map_or(0.0, |d| d.queue_ahead(is_bid, q.price));
                Quote { live_at: now + latency_ms, queue_ahead: qa, ..q }
            });
        };
        if off(&self.bid, &want_bid, true) {
            replace(&mut self.bid, &mut self.old_bid, want_bid, true);
            self.requotes += 1;
        }
        if off(&self.ask, &want_ask, false) {
            replace(&mut self.ask, &mut self.old_ask, want_ask, false);
            self.requotes += 1;
        }
        let mid = book.mid();
        let mut due = Vec::new();
        let mut alpha60s_gross_add = 0.0;
        let mut alpha60s_fees_add = 0.0;
        self.pending.retain_mut(|f| {
            while f.next < MARKOUTS_MS.len() && now >= f.at + MARKOUTS_MS[f.next] {
                let dir = if f.buy { 1.0 } else { -1.0 };
                let bps = dir * (mid - f.price) / f.price * 1e4;
                if f.next == 2 {
                    alpha60s_gross_add += bps * f.notional / 1e4;
                    alpha60s_fees_add += f.fee;
                }
                due.push((f.id.clone(), f.next, bps));
                f.next += 1;
            }
            f.next < MARKOUTS_MS.len()
        });
        self.alpha60s_gross += alpha60s_gross_add;
        self.alpha60s_fees += alpha60s_fees_add;
        due
    }

    /// A trade printed: fill a live quote it went through.
    #[cfg(test)]
    pub fn on_trade(&mut self, price: f64, qty: f64, buyer_took: bool, now: i64) -> Option<Fill> {
        self.on_trade_opts(price, qty, buyer_took, now, false)
    }

    /// Extended trade matcher supporting Phase 3 deterministic LOB replay (`realistic_lob == true`):
    /// - **Full-fill-on-trade-through:** strictly trading past our resting quote price clears all
    ///   queue ahead and fills our full resting `q.qty` (eliminating dust-partial-fill bias!).
    /// - **Queue-depletion fill at touch:** trading exactly at `q.price` first consumes `q.queue_ahead`,
    ///   then fills our quote with any remaining trade volume.
    pub(crate) fn on_trade_opts(
        &mut self,
        price: f64,
        qty: f64,
        buyer_took: bool,
        now: i64,
        realistic_lob: bool,
    ) -> Option<Fill> {
        self.add_flow(if buyer_took { price * qty } else { -price * qty }, now);
        let mid = self.book.mid();
        if mid <= 0.0 {
            return None;
        }
        let buy = !buyer_took;
        let matches_quote = |q: &Option<Quote>| {
            q.is_some_and(|q| {
                if now < q.live_at || now >= q.dead_at {
                    return false;
                }
                if realistic_lob {
                    if buy { price <= q.price + 1e-9 } else { price >= q.price - 1e-9 }
                } else if buy {
                    price < q.price
                } else {
                    price > q.price
                }
            })
        };
        let (cur, old) = if buy { (&mut self.bid, &mut self.old_bid) } else { (&mut self.ask, &mut self.old_ask) };
        let quote = if matches_quote(cur) {
            cur
        } else if matches_quote(old) {
            old
        } else {
            return None;
        };
        let q = quote.as_mut()?;
        let fill_price = q.price;
        let traded_through = if buy { price < fill_price - 1e-9 } else { price > fill_price + 1e-9 };
        let fill_qty = if realistic_lob {
            if traded_through {
                // Price traded strictly through our level: entire resting queue at this price cleared.
                q.queue_ahead = 0.0;
                q.qty
            } else {
                // Touch print at our exact level: deplete queue ahead first, then fill remainder.
                if q.queue_ahead >= qty {
                    q.queue_ahead -= qty;
                    return None;
                }
                let avail = qty - q.queue_ahead;
                q.queue_ahead = 0.0;
                q.qty.min(avail)
            }
        } else {
            q.qty.min(qty)
        };
        if fill_qty <= 0.0 {
            return None;
        }
        q.qty -= fill_qty;
        if q.qty * fill_price < FLAT_USD {
            *quote = None;
        }
        let kind = if self.risk_state == RiskState::UnwindPassive { "unwind_passive" } else { "maker" };
        Some(self.record_fill(buy, fill_price, fill_qty, MAKER_FEE, mid, now, kind))
    }

    /// Executes a synthetic taker unwind slice (`unwind_twap` or `unwind_ioc`) crossing BBO at `TAKER_FEE`.
    fn taker_unwind(&mut self, max_qty: f64, now: i64, kind: &'static str) -> Option<Fill> {
        if !self.book.ok() || self.pos.abs() < 1e-12 || max_qty <= 0.0 {
            return None;
        }
        let mid = self.book.mid();
        if (self.pos * mid).abs() <= FLAT_USD {
            return None;
        }
        let buy = self.pos < 0.0;
        let fill_price = if buy { self.book.ask } else { self.book.bid };
        let fill_qty = self.pos.abs().min(max_qty);
        if fill_qty <= 0.0 || fill_price <= 0.0 {
            return None;
        }
        Some(self.record_fill(buy, fill_price, fill_qty, TAKER_FEE, mid, now, kind))
    }

    fn record_fill(
        &mut self,
        buy: bool,
        fill_price: f64,
        fill_qty: f64,
        fee_rate: f64,
        mid: f64,
        now: i64,
        kind: &'static str,
    ) -> Fill {
        let dir = if buy { 1.0 } else { -1.0 };
        let notional = fill_qty * fill_price;
        let fee = notional * fee_rate;
        self.pos += dir * fill_qty;
        if self.pos.abs() < 1e-12 {
            self.pos = 0.0;
        }
        self.cash -= dir * notional + fee;
        self.fees += fee;
        let edge = dir * (mid - fill_price) * fill_qty;
        self.edge += edge;
        self.fills += 1;
        self.volume += notional;
        self.seq += 1;
        let id = format!("{}:{}:{now}:{}", self.p.strategy, self.p.symbol, self.seq);
        self.pending.push(Pending { id: id.clone(), at: now, price: fill_price, notional, fee, buy, next: 0 });
        Fill {
            id,
            at: now,
            strategy: self.p.strategy,
            symbol: self.p.symbol,
            buy,
            price: fill_price,
            qty: fill_qty,
            fee,
            mid,
            edge,
            pos_after: self.pos,
            kind,
            hawkes_exposed: false,
        }
    }

    fn json(&self, now: i64, risk: &StrategyRisk) -> Value {
        let mid = self.mark();
        let equity = self.equity();
        let zero_fee_pnl = self.zero_fee_equity();
        let day_pnl = self.day_pnl();
        let day_zero_fee_pnl = self.day_zero_fee_pnl();
        let (eff_q0, eff_cap) = self.effective_sizing();
        let eff_cap_live = if risk.state == RiskState::SoftThrottle { eff_cap * 0.5 } else { eff_cap };
        let eff_q0_live = if risk.state == RiskState::SoftThrottle { eff_q0 * 0.5 } else { eff_q0 };
        let pos_usd = self.pos * mid;
        let inv_util = if eff_cap_live > 0.0 { pos_usd / eff_cap_live } else { 0.0 };
        let stopped = risk.state.is_stopped();
        let stopped_at = stopped.then_some(risk.state_since);

        let q = |o: &Option<Quote>| o.map(|q| json!({ "price": q.price, "qty": q.qty }));
        let whale = if matches!(self.p.model, Model::Flow { .. }) {
            let (w_dir, w_conf) = self.whale_signal(now);
            self.whale.filter(|_| w_dir != 0.0 || w_conf > 0.0).map(|w| {
                let inv = if eff_cap_live > 0.0 { (pos_usd / eff_cap_live).clamp(-1.0, 1.0) } else { 0.0 };
                let pulled = if w_dir >= WHALE_PULL && inv <= 0.5 {
                    Some("ask")
                } else if w_dir <= -WHALE_PULL && inv >= -0.5 {
                    Some("bid")
                } else {
                    None
                };
                json!({
                    "bias": w.bias.name(),
                    "score": w.score,
                    "signal": w_dir,
                    "conflict": w_conf,
                    "ageSec": (now - w.at).max(0) / 1_000,
                    "pulledSide": pulled,
                })
            })
        } else {
            None
        };
        let mut out = json!({
            "strategy": self.p.strategy,
            "symbol": self.p.symbol,
            "params": {
                "model": format!("{:?}", self.p.model),
                "halfSpreadBps": self.p.half_spread_bps,
                "halfFloorBps": self.p.half_floor_bps,
                "orderUsd": eff_q0_live,
                "maxPosUsd": eff_cap_live,
                "skew": self.p.skew,
                "refreshMs": self.p.refresh_ms,
                "beta": symbol_beta(self.p.symbol),
                "makerFee": MAKER_FEE,
                "takerFee": TAKER_FEE,
            },
            "halfBps": self.half_bps,
            "vol1mBps": self.vol_1m_bps(),
            "volMedian1mBps": self.vol_median_1m_bps(),
            "volPaused": self.vol_paused,
            "warmingUp": !matches!(self.p.model, Model::Fixed) && self.vol_n < VOL_WARMUP,
            "riskState": risk.state.as_str(),
            "stopped": stopped,
            "stoppedAt": stopped_at,
            "flow": self.flow_signal(),
            "whale": whale,
            "btcWhaleContagion": self.btc_contagion_active,
            "mid": (mid > 0.0).then_some(mid),
            "bid": q(&self.bid),
            "ask": q(&self.ask),
            "pos": self.pos,
            "posUsd": pos_usd,
            "effectiveCapUsd": eff_cap_live,
            "effectiveOrderUsd": eff_q0_live,
            "invUtil": inv_util,
        });
        if let Some(map) = out.as_object_mut() {
            map.insert("hawkesExposedSide".into(), json!(self.hawkes_exposure.exposed_label()));
            map.insert("hawkesFromBtc".into(), json!(self.hawkes_exposure.from_btc_contagion));
            map.insert("burstActive".into(), json!(self.burst_active));
            map.insert("ofiBpsPerS".into(), json!(self.ofi_bps_per_s));
            map.insert("xiBps".into(), json!(self.xi_bps));
            map.insert("fundingRate8h".into(), json!(self.funding_rate_8h));
            map.insert("pnl".into(), json!(equity));
            map.insert("zeroFeePnl".into(), json!(zero_fee_pnl));
            map.insert("dayPnl".into(), json!(day_pnl));
            map.insert("dayZeroFeePnl".into(), json!(day_zero_fee_pnl));
            map.insert("dayFundingPnl".into(), json!(self.day_funding_pnl()));
            map.insert("fundingPnl".into(), json!(self.funding_pnl));
            map.insert("alpha60sGrossPnl".into(), json!(self.alpha60s_gross));
            map.insert("alpha60sPnl".into(), json!(self.alpha60s_pnl()));
            map.insert("inventoryBetaPnl".into(), json!(self.inventory_beta_pnl()));
            map.insert("edge".into(), json!(self.edge));
            map.insert("vwEdgeBps".into(), json!(vw_edge_bps(self.edge, self.volume)));
            map.insert("breakevenFeeBps".into(), json!(breakeven_fee_bps(zero_fee_pnl, self.volume)));
            map.insert("fees".into(), json!(self.fees));
            map.insert("inventoryPnl".into(), json!(equity + self.fees - self.edge));
            map.insert("fills".into(), json!(self.fills));
            map.insert("volumeUsd".into(), json!(self.volume));
            map.insert("requotes".into(), json!(self.requotes));
        }
        out
    }
}

fn parse_whale_bias(bias: &str) -> Option<WhaleBias> {
    match bias.trim().to_ascii_lowercase().as_str() {
        "bullish" => Some(WhaleBias::Bullish),
        "bearish" => Some(WhaleBias::Bearish),
        "conflicted" => Some(WhaleBias::Conflicted),
        _ => None,
    }
}

/// Persisted/in-memory risk & unwind state for one strategy.
#[derive(Clone, Debug)]
struct StrategyRisk {
    state: RiskState,
    day_id: i64,
    state_since: i64,
    hwm_initialized: bool,
    hwm_equity: f64,
    hwm_killed_at: Option<i64>,
    /// True when HWM kill was triggered while open inventory still needed emergency IOC flattening.
    kill_pending: bool,
    twap_slices_done: u32,
    twap_next_at: i64,
    twap_slice_qty: HashMap<&'static str, f64>,
    /// Dirty flag for persisting `mm_risk_state` changes to Postgres.
    dirty: bool,
}

impl Default for StrategyRisk {
    fn default() -> Self {
        Self {
            state: RiskState::Normal,
            day_id: 0,
            state_since: 0,
            hwm_initialized: false,
            hwm_equity: 0.0,
            hwm_killed_at: None,
            kill_pending: false,
            twap_slices_done: 0,
            twap_next_at: 0,
            twap_slice_qty: HashMap::new(),
            dirty: false,
        }
    }
}

pub(crate) struct RiskPersist {
    pub(crate) strategy: &'static str,
    pub(crate) hwm_equity: f64,
    pub(crate) hwm_killed_at: Option<i64>,
    pub(crate) updated_at: i64,
}

enum Write {
    Fill(Fill),
    Markout(String, usize, f64),
    Funding(FundingEvent),
    RiskState(RiskPersist),
}

pub(crate) struct Engine {
    pub(crate) bots: Vec<Bot>,
    risk: HashMap<&'static str, StrategyRisk>,
    equity_usd: f64,
    daily_loss_override_usd: f64,
    /// Latest BTC whale alert for `flow` cross-coin defense on ETH & SOL.
    btc_whale: Option<WhaleAlert>,
    /// Latest Binance `@markPrice@1s` snapshot per symbol for exact 8h funding accounting & skew.
    mark_funding: HashMap<String, MarkFunding>,
    /// Latest cross-venue Hawkes-Exp exposure per symbol (pushed on transition or refreshed on book).
    pub(crate) hawkes_exposures: HashMap<String, SideExposure>,
    /// Paper 2: Feys rolling `3×3` realized covariance matrix `\Sigma_t` across BTC/ETH/SOL.
    cov: CovarianceTracker,
    /// Papers 3 & 5-causal: strictly causal top-5 `@depth5@100ms` delta-OFI per symbol.
    ofi: HashMap<String, CausalOfi>,
    /// Latest top-5 L2 depth per symbol (shared with Phase 3 deterministic replay queue-ahead).
    depth5: HashMap<String, Depth5Book>,
    /// Paper 1 Prop 5: unconditional `@aggTrade` 2s impact estimator `\hat{\xi}` per symbol.
    impact: HashMap<String, ImpactEstimator>,
    /// Paper 8: O(1) zero-return State-3 burst detector per symbol.
    burst: HashMap<String, ZeroReturnBurst>,
}

impl Engine {
    pub(crate) fn new(bots: Vec<Bot>, equity_usd: f64, daily_loss_override_usd: f64) -> Self {
        let mut risk = HashMap::new();
        for &s in &STRATEGIES {
            risk.insert(s, StrategyRisk::default());
        }
        Self {
            bots,
            risk,
            equity_usd: if equity_usd.is_finite() && equity_usd > 0.0 { equity_usd } else { DEFAULT_EQUITY_USD },
            daily_loss_override_usd: if daily_loss_override_usd.is_finite() && daily_loss_override_usd > 0.0 {
                daily_loss_override_usd
            } else {
                0.0
            },
            btc_whale: None,
            mark_funding: HashMap::new(),
            hawkes_exposures: HashMap::new(),
            cov: CovarianceTracker::default(),
            ofi: HashMap::new(),
            depth5: HashMap::new(),
            impact: HashMap::new(),
            burst: HashMap::new(),
        }
    }

    /// Processes a Binance `@depth5@100ms` snapshot, updating strictly causal L1–L5 delta-OFI
    /// and storing the latest L2 queue depths for Phase 3 deterministic replay.
    pub(crate) fn on_depth5(&mut self, symbol: &str, depth: Depth5Book, now: i64) {
        if !depth.ok() {
            return;
        }
        self.ofi.entry(symbol.to_string()).or_default().on_depth5(depth, now);
        self.depth5.insert(symbol.to_string(), depth);
    }

    /// Processes a Binance `@markPrice@1s` update, settling exact 8-hour perpetual funding
    /// across all open paper positions whenever `next_funding_ms` rolls past the prior settlement time.
    pub(crate) fn on_mark_price(&mut self, symbol: &str, mark_price: f64, rate: f64, next_funding_ms: i64, now: i64) -> Vec<FundingEvent> {
        if !(mark_price.is_finite() && mark_price > 0.0 && rate.is_finite()) {
            return Vec::new();
        }
        let mut events = Vec::new();
        let entry = self.mark_funding.entry(symbol.to_string()).or_default();
        if entry.next_funding_ms > 0
            && next_funding_ms > entry.next_funding_ms
            && entry.next_funding_ms > entry.last_settled_ms
            && now >= entry.next_funding_ms - 5_000
        {
            let settle_ms = entry.next_funding_ms;
            let settle_mark = if entry.mark_price > 0.0 { entry.mark_price } else { mark_price };
            let settle_rate = entry.rate;
            entry.last_settled_ms = settle_ms;
            for b in self.bots.iter_mut().filter(|b| b.p.symbol == symbol) {
                if let Some(ev) = b.settle_funding(settle_mark, settle_rate, settle_ms) {
                    events.push(ev);
                }
            }
        }
        entry.mark_price = mark_price;
        entry.rate = rate;
        if next_funding_ms > 0 {
            entry.next_funding_ms = next_funding_ms;
        }
        events
    }

    fn on_whale(&mut self, coin: &str, bias: &str, score: i32, now: i64) {
        if coin.eq_ignore_ascii_case("BTC") {
            if let Some(b) = parse_whale_bias(bias) {
                if self.btc_whale.is_none_or(|prev| now >= prev.at) {
                    self.btc_whale = Some(WhaleAlert { bias: b, score, at: now });
                }
            }
        }
        for b in self.bots.iter_mut().filter(|b| sym_coin(b.p.symbol).eq_ignore_ascii_case(coin)) {
            b.on_whale(bias, score, now);
        }
    }

    fn btc_contagion_signal(&self, strategy: &str, symbol: &str, now: i64) -> (f64, f64) {
        if strategy != "flow" || symbol == "BTCUSDT" {
            return (0.0, 0.0);
        }
        let Some(w) = self.btc_whale else { return (0.0, 0.0) };
        if w.score.abs() < BTC_WHALE_CONTAGION_SCORE && w.bias != WhaleBias::Conflicted {
            return (0.0, 0.0);
        }
        let (dir, conf) = w.signal(now);
        (dir * BTC_WHALE_CONTAGION_MULT, conf * BTC_WHALE_CONTAGION_MULT)
    }

    /// Computes live `(portfolio_beta_delta_usd, strategy_gross_usd)` for `strategy`.
    fn portfolio_exposure(&self, strategy: &str) -> (f64, f64) {
        let mut beta_delta = 0.0;
        let mut gross = 0.0;
        for b in self.bots.iter().filter(|b| b.p.strategy == strategy) {
            let pu = b.pos_usd();
            beta_delta += symbol_beta(b.p.symbol) * pu;
            gross += pu.abs();
        }
        (beta_delta, gross)
    }

    pub(crate) fn strategy_equity(&self, strategy: &str) -> f64 {
        self.bots.iter().filter(|b| b.p.strategy == strategy).map(Bot::equity).sum()
    }

    /// Returns `(vip0_pnl, zero_fee_pnl, funding_pnl)` across all coins for `strategy`.
    pub(crate) fn strategy_pnl_summary(&self, strategy: &str) -> (f64, f64, f64) {
        let mut pnl = 0.0;
        let mut zf = 0.0;
        let mut fund = 0.0;
        for b in self.bots.iter().filter(|b| b.p.strategy == strategy) {
            pnl += b.equity();
            zf += b.zero_fee_equity();
            fund += b.funding_pnl;
        }
        (pnl, zf, fund)
    }

    /// Portfolio integer-clip vector `[q_BTC, q_ETH, q_SOL]` for `strategy`, where `q_k = pos_usd_k / q0_k`.
    fn strategy_clip_vector(&self, strategy: &str) -> [f64; 3] {
        let mut q = [0.0f64; 3];
        for b in self.bots.iter().filter(|b| b.p.strategy == strategy) {
            if let Some(i) = symbol_idx(b.p.symbol) {
                let (q0, _) = b.effective_sizing();
                if q0 > 0.0 {
                    q[i] = b.pos_usd() / q0;
                }
            }
        }
        q
    }

    fn strategy_ctx(&self, strategy: &str, symbol: &str, now: i64) -> StrategyCtx {
        let (beta_delta_usd, gross_usd) = self.portfolio_exposure(strategy);
        let risk_state = self.risk.get(strategy).map_or(RiskState::Normal, |r| r.state);
        let btc_whale_contagion = self.btc_contagion_signal(strategy, symbol, now);
        let hawkes_exposure = self.hawkes_exposures.get(symbol).copied().unwrap_or_default();
        let (q_eff_clips, has_cov_clips) = if let Some(idx) = symbol_idx(symbol) {
            let clips = self.strategy_clip_vector(strategy);
            let betas = [symbol_beta("BTCUSDT"), symbol_beta("ETHUSDT"), symbol_beta("SOLUSDT")];
            (self.cov.effective_clips(idx, clips, betas), true)
        } else {
            (0.0, false)
        };
        let mu_ofi_bps_s = self.ofi.get(symbol).map_or(0.0, |o| o.drift_bps_per_s(now));
        let xi_bps = self.impact.get(symbol).map_or(0.5, ImpactEstimator::xi_bps);
        let burst_active = self.burst.get(symbol).is_some_and(|b| b.is_active(now));
        let mf = self.mark_funding.get(symbol).copied().unwrap_or_default();
        StrategyCtx {
            risk_state,
            beta_delta_usd,
            gross_usd,
            btc_whale_contagion,
            hawkes_exposure,
            q_eff_clips,
            has_cov_clips,
            mu_ofi_bps_s,
            xi_bps,
            burst_active,
            funding_rate_8h: mf.rate,
            next_funding_ms: mf.next_funding_ms,
        }
    }

    /// Applies an immediate cross-venue Hawkes-Exp guard state transition for `symbol`,
    /// pulling/restoring quotes immediately on guarded bots without waiting for the next book tick.
    #[cfg(test)]
    pub(crate) fn on_guard_exposure(&mut self, symbol: &str, exposure: SideExposure, now: i64) -> Vec<(String, usize, f64)> {
        self.on_guard_exposure_opts(symbol, exposure, now, LATENCY_MS, false)
    }

    pub(crate) fn on_guard_exposure_opts(
        &mut self,
        symbol: &str,
        exposure: SideExposure,
        now: i64,
        latency_ms: i64,
        use_depth5_queue: bool,
    ) -> Vec<(String, usize, f64)> {
        self.hawkes_exposures.insert(symbol.to_string(), exposure);
        let latest_book = self
            .bots
            .iter()
            .find(|b| b.p.symbol == symbol && b.book.ok())
            .map(|b| b.book);
        let Some(book) = latest_book else {
            return Vec::new();
        };
        let d5 = use_depth5_queue.then(|| self.depth5.get(symbol).copied()).flatten();
        let mut due = Vec::new();
        for &s in &STRATEGIES {
            let ctx = self.strategy_ctx(s, symbol, now);
            for b in self.bots.iter_mut().filter(|b| b.p.strategy == s && b.p.symbol == symbol) {
                due.extend(b.on_book_with_ctx_opts(book, ctx, now, latency_ms, d5.as_ref()));
            }
        }
        due
    }

    /// Processes a book update across all strategies on `symbol`, returning due markouts.
    #[cfg(test)]
    pub(crate) fn on_book(&mut self, symbol: &str, book: Book, now: i64) -> Vec<(String, usize, f64)> {
        self.on_book_opts(symbol, book, now, LATENCY_MS, false)
    }

    pub(crate) fn on_book_opts(
        &mut self,
        symbol: &str,
        book: Book,
        now: i64,
        latency_ms: i64,
        use_depth5_queue: bool,
    ) -> Vec<(String, usize, f64)> {
        if book.ok() {
            let mid = book.mid();
            self.cov.on_mid(symbol, mid, now);
            self.impact.entry(symbol.to_string()).or_default().on_mid(mid, now);
            self.burst.entry(symbol.to_string()).or_default().on_book(mid, now);
        }
        let d5 = use_depth5_queue.then(|| self.depth5.get(symbol).copied()).flatten();
        let mut due = Vec::new();
        for &s in &STRATEGIES {
            let ctx = self.strategy_ctx(s, symbol, now);
            for b in self.bots.iter_mut().filter(|b| b.p.strategy == s && b.p.symbol == symbol) {
                due.extend(b.on_book_with_ctx_opts(book, ctx, now, latency_ms, d5.as_ref()));
            }
        }
        due
    }

    /// Processes a live trade print across all strategies on `symbol`, updating the unconditional
    /// Paper 1 Prop 5 impact estimator and tagging each fill with paired `hawkes_exposed`.
    #[cfg(test)]
    pub(crate) fn on_trade_with_guard(
        &mut self,
        symbol: &str,
        price: f64,
        qty: f64,
        buyer_took: bool,
        now: i64,
        hawkes: Option<&CrossVenueHawkes>,
    ) -> Vec<Fill> {
        self.on_trade_opts(symbol, price, qty, buyer_took, now, hawkes, LATENCY_MS, false)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_trade_opts(
        &mut self,
        symbol: &str,
        price: f64,
        qty: f64,
        buyer_took: bool,
        now: i64,
        hawkes: Option<&CrossVenueHawkes>,
        latency_ms: i64,
        realistic_lob: bool,
    ) -> Vec<Fill> {
        let mid_ref = self
            .bots
            .iter()
            .find(|b| b.p.symbol == symbol && b.book.ok())
            .map(|b| b.book.mid())
            .unwrap_or(price);
        self.impact
            .entry(symbol.to_string())
            .or_default()
            .on_trade(mid_ref, price * qty, buyer_took, now);
        let mut fills = Vec::new();
        for b in self.bots.iter_mut().filter(|b| b.p.symbol == symbol) {
            if let Some(mut f) = b.on_trade_opts(price, qty, buyer_took, now, realistic_lob) {
                if let Some(h) = hawkes {
                    f.hawkes_exposed = h.was_fill_exposed_at(symbol, f.buy, now - latency_ms);
                }
                fills.push(f);
            }
        }
        fills
    }

    /// JSON summary of Phase 2 quant state (Feys covariance, causal OFI, impact, burst, funding).
    fn quant_status_json(&self, now: i64) -> Value {
        let per_symbol: Vec<Value> = QUANT_SYMBOLS
            .iter()
            .map(|&sym| {
                let ofi = self.ofi.get(sym);
                let burst = self.burst.get(sym);
                let mf = self.mark_funding.get(sym).copied().unwrap_or_default();
                json!({
                    "symbol": sym,
                    "ofiNormalized": ofi.map_or(0.0, |o| o.normalized_ofi(now)),
                    "ofiBpsPerS": ofi.map_or(0.0, |o| o.drift_bps_per_s(now)),
                    "xiBps": self.impact.get(sym).map_or(0.5, ImpactEstimator::xi_bps),
                    "burstActive": burst.is_some_and(|b| b.is_active(now)),
                    "burstTriggers": burst.map_or(0, ZeroReturnBurst::triggers),
                    "fundingRate8h": mf.rate,
                    "nextFundingMs": mf.next_funding_ms,
                    "hasDepth5": self.depth5.contains_key(sym),
                })
            })
            .collect();
        json!({
            "covariance": self.cov.status_json(),
            "symbols": per_symbol,
        })
    }

    #[cfg(test)]
    fn on_trade(&mut self, symbol: &str, price: f64, qty: f64, buyer_took: bool, now: i64) -> Vec<Fill> {
        self.on_trade_with_guard(symbol, price, qty, buyer_took, now, None)
    }

    /// Evaluates UTC day rolls, HWM tracking, risk state transitions, and executes due TWAP/IOC
    /// unwind fills. Returns `(synthetic_unwind_fills, risk_state_snapshots_to_persist)`.
    pub(crate) fn eval_risk(&mut self, now: i64) -> (Vec<Fill>, Vec<RiskPersist>) {
        let today = now.div_euclid(DAY_MS);
        for b in &mut self.bots {
            b.roll_day(now);
        }

        let mut unwind_fills = Vec::new();
        let mut to_persist = Vec::new();

        for &s in &STRATEGIES {
            let cfg = strategy_config(s);
            let lim = resolve_limits(cfg, self.equity_usd, self.daily_loss_override_usd);

            let priced = self
                .bots
                .iter()
                .filter(|b| b.p.strategy == s)
                .all(|b| b.pos.abs() < 1e-12 || b.mark() > 0.0);
            if !priced {
                continue;
            }

            let mut risk = self.risk.get(s).cloned().unwrap_or_default();

            // UTC midnight day roll: clear daily Halted / SoftThrottle, NEVER clear HwmKilled.
            if risk.day_id != 0 && today != risk.day_id {
                match risk.state {
                    RiskState::Halted | RiskState::SoftThrottle => {
                        risk.state = RiskState::Normal;
                        risk.state_since = now;
                    }
                    RiskState::HwmKilled
                    | RiskState::Normal
                    | RiskState::UnwindPassive
                    | RiskState::UnwindTwap
                    | RiskState::EmergencyIoc => {}
                }
            }
            risk.day_id = today;

            let cur_equity: f64 = self.bots.iter().filter(|b| b.p.strategy == s).map(Bot::equity).sum();
            let day_pnl: f64 = self.bots.iter().filter(|b| b.p.strategy == s).map(Bot::day_pnl).sum();

            if !risk.hwm_initialized {
                risk.hwm_equity = cur_equity;
                risk.hwm_initialized = true;
                risk.dirty = true;
            } else if cur_equity > risk.hwm_equity + 1e-6 {
                risk.hwm_equity = cur_equity;
                risk.dirty = true;
            }
            let hwm_dd = cur_equity - risk.hwm_equity;
            let has_open_pos = |bots: &[Bot]| {
                bots.iter().filter(|b| b.p.strategy == s).any(|b| b.pos_usd().abs() > FLAT_USD)
            };

            // 1. HWM kill check (highest severity — unwinds & permanently halts).
            if risk.state != RiskState::HwmKilled && !risk.kill_pending && hwm_dd <= -lim.hwm_kill_usd {
                risk.kill_pending = true;
                risk.hwm_killed_at = Some(now);
                risk.state_since = now;
                risk.dirty = true;
                for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                    b.cancel_quotes(now);
                }
                tracing::warn!(strategy = s, hwm_dd, limit = lim.hwm_kill_usd, "market maker HWM kill tripped");
                if has_open_pos(&self.bots) {
                    risk.state = RiskState::EmergencyIoc;
                } else {
                    risk.state = RiskState::HwmKilled;
                    risk.kill_pending = false;
                }
            }

            // 2. Emergency IOC check (immediate taker flatten).
            if !matches!(risk.state, RiskState::HwmKilled | RiskState::Halted) && day_pnl <= -lim.emerg_daily_usd {
                if risk.state != RiskState::EmergencyIoc {
                    risk.state = RiskState::EmergencyIoc;
                    risk.state_since = now;
                    for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                        b.cancel_quotes(now);
                    }
                    tracing::warn!(strategy = s, day_pnl, limit = lim.emerg_daily_usd, "market maker emergency IOC flatten triggered");
                }
            }

            // Execute EmergencyIoc flattening if active.
            if risk.state == RiskState::EmergencyIoc {
                for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                    b.cancel_quotes(now);
                    if let Some(f) = b.taker_unwind(b.pos.abs(), now, "unwind_ioc") {
                        unwind_fills.push(f);
                    }
                }
                if !has_open_pos(&self.bots) {
                    risk.state = if risk.kill_pending {
                        risk.kill_pending = false;
                        RiskState::HwmKilled
                    } else {
                        RiskState::Halted
                    };
                    risk.state_since = now;
                }
            }

            // 3. Hard daily stop check: Normal / SoftThrottle -> UnwindPassive (or Halted if already flat).
            if matches!(risk.state, RiskState::Normal | RiskState::SoftThrottle) && day_pnl <= -lim.hard_daily_usd {
                for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                    b.cancel_increasing_quote(now);
                }
                if has_open_pos(&self.bots) {
                    risk.state = RiskState::UnwindPassive;
                    risk.state_since = now;
                    tracing::warn!(strategy = s, day_pnl, limit = lim.hard_daily_usd, "market maker hard daily stop -> UnwindPassive");
                } else {
                    risk.state = RiskState::Halted;
                    risk.state_since = now;
                    tracing::warn!(strategy = s, day_pnl, limit = lim.hard_daily_usd, "market maker hard daily stop -> Halted (flat)");
                }
            }

            // 4. Advance UnwindPassive -> Halted (if flat) or UnwindTwap (after passive_unwind_ms).
            if risk.state == RiskState::UnwindPassive {
                if !has_open_pos(&self.bots) {
                    for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                        b.cancel_quotes(now);
                    }
                    risk.state = if risk.kill_pending {
                        risk.kill_pending = false;
                        RiskState::HwmKilled
                    } else {
                        RiskState::Halted
                    };
                    risk.state_since = now;
                } else if now >= risk.state_since + cfg.passive_unwind_ms {
                    risk.state = RiskState::UnwindTwap;
                    risk.state_since = now;
                    risk.twap_slices_done = 0;
                    risk.twap_next_at = now;
                    risk.twap_slice_qty.clear();
                    for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                        b.cancel_quotes(now);
                        if b.pos_usd().abs() > FLAT_USD {
                            risk.twap_slice_qty.insert(b.p.symbol, b.pos.abs() / cfg.twap_slices as f64);
                        }
                    }
                    tracing::warn!(strategy = s, slices = cfg.twap_slices, "market maker UnwindPassive expired -> UnwindTwap");
                }
            }

            // 5. Execute scheduled UnwindTwap slices.
            if risk.state == RiskState::UnwindTwap {
                if !has_open_pos(&self.bots) {
                    risk.state = if risk.kill_pending {
                        risk.kill_pending = false;
                        RiskState::HwmKilled
                    } else {
                        RiskState::Halted
                    };
                    risk.state_since = now;
                } else if now >= risk.twap_next_at {
                    let rem_slices = cfg.twap_slices.saturating_sub(risk.twap_slices_done);
                    let mut executed_any = false;
                    for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                        b.cancel_quotes(now);
                        if b.pos_usd().abs() <= FLAT_USD {
                            continue;
                        }
                        let qty = if rem_slices <= 1 {
                            b.pos.abs()
                        } else {
                            risk.twap_slice_qty
                                .get(b.p.symbol)
                                .copied()
                                .unwrap_or_else(|| b.pos.abs() / rem_slices as f64)
                                .min(b.pos.abs())
                        };
                        if let Some(f) = b.taker_unwind(qty, now, "unwind_twap") {
                            unwind_fills.push(f);
                            executed_any = true;
                        }
                    }
                    if executed_any {
                        risk.twap_slices_done += 1;
                        risk.twap_next_at = now + cfg.twap_interval_ms;
                    }
                    if !has_open_pos(&self.bots) {
                        risk.state = if risk.kill_pending {
                            risk.kill_pending = false;
                            RiskState::HwmKilled
                        } else {
                            RiskState::Halted
                        };
                        risk.state_since = now;
                    }
                }
            }

            // 6. Soft throttle check with 50% recovery hysteresis.
            if matches!(risk.state, RiskState::Normal | RiskState::SoftThrottle) {
                if day_pnl <= -lim.soft_daily_usd {
                    if risk.state != RiskState::SoftThrottle {
                        risk.state = RiskState::SoftThrottle;
                        risk.state_since = now;
                        tracing::info!(strategy = s, day_pnl, limit = lim.soft_daily_usd, "market maker SoftThrottle engaged");
                    }
                } else if risk.state == RiskState::SoftThrottle && day_pnl > -lim.soft_daily_usd * 0.5 {
                    risk.state = RiskState::Normal;
                    risk.state_since = now;
                    tracing::info!(strategy = s, day_pnl, "market maker SoftThrottle cleared");
                }
            }

            for b in self.bots.iter_mut().filter(|b| b.p.strategy == s) {
                b.risk_state = risk.state;
            }

            if risk.dirty {
                risk.dirty = false;
                to_persist.push(RiskPersist {
                    strategy: s,
                    hwm_equity: risk.hwm_equity,
                    hwm_killed_at: risk.hwm_killed_at,
                    updated_at: now,
                });
            }
            self.risk.insert(s, risk);
        }

        (unwind_fills, to_persist)
    }
}

/// Restores persisted `mm_risk_state` for one strategy, ignoring pre-epoch rows
/// (`updated_at < epoch_ms`) so a fresh `TRADOOR_MM_EPOCH_MS` re-anchors HWM cleanly
/// and never inherits stale HWM/kill state.
fn restore_strategy_risk(
    entry: &mut StrategyRisk,
    saved: Option<(f64, Option<i64>, i64)>,
    cur_eq: f64,
    today: i64,
    now: i64,
    epoch_ms: i64,
) {
    entry.day_id = today;
    if let Some((hwm, killed, _updated_at)) = saved.filter(|&(_, _, updated_at)| updated_at >= epoch_ms) {
        entry.hwm_equity = hwm.max(cur_eq);
        entry.hwm_initialized = true;
        entry.hwm_killed_at = killed;
        if cur_eq > hwm + 1e-6 {
            entry.dirty = true;
        }
        if let Some(killed_at) = killed {
            entry.state = RiskState::HwmKilled;
            entry.state_since = killed_at;
        }
    } else {
        // First boot with risk engine or fresh MM epoch: re-anchor HWM cleanly and clear stale kill state.
        entry.hwm_equity = cur_eq;
        entry.hwm_initialized = true;
        entry.hwm_killed_at = None;
        entry.kill_pending = false;
        entry.state = RiskState::Normal;
        entry.state_since = now;
        entry.dirty = true;
    }
}

pub struct MarketMaker {
    engine: Mutex<Engine>,
    hawkes: Arc<CrossVenueHawkes>,
    meta_allocator: Mutex<MetaAllocator>,
    recorder: Mutex<Option<TapeRecorder>>,
    exec: Mutex<Option<Arc<MakerExecutor>>>,
    on: bool,
    realistic_lob: bool,
    equity_usd: f64,
    refresh_ms: i64,
    daily_loss_limit_usd: f64,
    epoch_ms: i64,
}

impl MarketMaker {
    pub fn epoch_ms(&self) -> i64 {
        self.epoch_ms
    }

    /// Lightweight in-memory status snapshot for `/api/admin/status`.
    pub fn health_summary(&self) -> Value {
        let strategies: Vec<Value> = self
            .engine
            .lock()
            .map(|eng| {
                STRATEGIES
                    .iter()
                    .map(|&s| {
                        let r = eng.risk.get(s).cloned().unwrap_or_default();
                        let bots: Vec<&Bot> = eng.bots.iter().filter(|b| b.p.strategy == s).collect();
                        let pnl: f64 = bots.iter().map(|b| b.equity()).sum();
                        let zf: f64 = bots.iter().map(|b| b.equity() + b.fees).sum();
                        let fills: u64 = bots.iter().map(|b| b.fills).sum();
                        let (beta_delta, gross) = eng.portfolio_exposure(s);
                        json!({
                            "strategy": s,
                            "riskState": r.state.as_str(),
                            "pnl": pnl,
                            "zeroFeePnl": zf,
                            "fills": fills,
                            "betaDeltaUsd": beta_delta,
                            "grossUsd": gross,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        json!({
            "on": self.on,
            "realisticLob": self.realistic_lob,
            "epochMs": self.epoch_ms,
            "refreshMs": self.refresh_ms,
            "strategies": strategies,
        })
    }

    pub fn new(mode: &str, daily_loss_limit_usd: f64) -> Arc<Self> {
        let on = matches!(mode.trim().to_ascii_lowercase().as_str(), "paper" | "on" | "true" | "1");
        let realistic_lob = std::env::var("TRADOOR_MM_REALISTIC_LOB")
            .ok()
            .is_none_or(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "off" | "false" | "0" | "no"));
        let equity_usd = env_f64("TRADOOR_MM_EQUITY_USD", DEFAULT_EQUITY_USD);
        let refresh_ms = env_i64("TRADOOR_MM_REFRESH_MS", DEFAULT_REFRESH_MS, 100);
        let epoch_ms = env_i64("TRADOOR_MM_EPOCH_MS", 0, 0);
        let limit = if daily_loss_limit_usd.is_finite() && daily_loss_limit_usd > 0.0 {
            daily_loss_limit_usd
        } else {
            0.0
        };
        let bots = default_bots_with_refresh(refresh_ms).into_iter().map(Bot::new).collect();
        Arc::new(Self {
            engine: Mutex::new(Engine::new(bots, equity_usd, limit)),
            hawkes: CrossVenueHawkes::from_env(),
            meta_allocator: Mutex::new(MetaAllocator::default()),
            recorder: Mutex::new(None),
            exec: Mutex::new(None),
            on,
            realistic_lob,
            equity_usd,
            refresh_ms,
            daily_loss_limit_usd: limit,
            epoch_ms,
        })
    }

    /// Attaches the Phase 4 dedicated `POST_ONLY`/`GTX` maker execution adapter (strictly `off` by default).
    pub fn attach_exec(&self, exec: Arc<MakerExecutor>) {
        if let Ok(mut slot) = self.exec.lock() {
            *slot = Some(exec);
        }
    }

    fn emit_exec_intents(&self, eng: &Engine, symbol: &str, now: i64, urgent: bool) {
        let Some(exec) = self.exec.lock().ok().and_then(|g| g.clone()) else { return };
        if !exec.is_armed() {
            return;
        }
        for b in eng.bots.iter().filter(|b| b.p.symbol == symbol) {
            let mid = b.mark();
            if mid <= 0.0 {
                continue;
            }
            let (_, cap) = b.effective_sizing();
            let reduce_only = b.risk_state == RiskState::UnwindPassive
                || b.vol_paused
                || (cap > 0.0 && (b.pos_usd().abs() / cap) >= REDUCE_ONLY_U);
            exec.submit_intent(QuoteIntent {
                strategy: b.p.strategy,
                symbol: b.p.symbol,
                bid: b.bid.map(|q| TargetQuote { price: q.price, qty: q.qty }),
                ask: b.ask.map(|q| TargetQuote { price: q.price, qty: q.qty }),
                mid,
                reduce_only,
                urgent,
                at: now,
            });
        }
    }

    /// Passes a fired whale confluence alert to the bots on that coin (and BTC contagion for `flow`).
    pub fn on_whale_alert(&self, coin: &str, bias: &str, score: i32, now: i64) {
        if !self.on {
            return;
        }
        let Ok(mut eng) = self.engine.lock() else { return };
        eng.on_whale(coin, bias, score, now);
    }

    /// Starts the bots: loads saved fills, risk state, and recent whale alerts, registers the
    /// lock-free `TradeHub` FAST_PERP+BTC Hawkes-Exp adverse-selection guard (and optional Phase 3
    /// L2/trade tape recorder), and follows Binance.
    pub fn start(
        self: &Arc<Self>,
        pool: deadpool_postgres::Pool,
        doh: Arc<Doh>,
        whales: Arc<crate::whale_alerts::ConfluenceAlerts>,
        trade_hub: Arc<TradeHub>,
        data_dir: &std::path::Path,
    ) {
        if !self.on {
            return;
        }
        let rec = TapeRecorder::from_env(data_dir);
        if let Ok(mut slot) = self.recorder.lock() {
            *slot = rec.clone();
        }
        trade_hub.set_markets("market_maker", crate::mm_guard::required_hub_markets());
        {
            let guard = self.hawkes.clone();
            let rec_hub = rec;
            trade_hub.register(
                "mm_hawkes_guard",
                Arc::new(move |t| {
                    let recv_now = now_ms();
                    guard.on_trade(t, recv_now);
                    if let Some(ref r) = rec_hub
                        && let Some(sym) = crate::mm_guard::canonical_guard_symbol(&t.market)
                        && crate::mm_guard::is_fast_perp_venue(t.venue)
                    {
                        r.record(TapeEvent::XTrade {
                            at: recv_now,
                            exch_at: t.at,
                            venue: t.venue.id().to_string(),
                            sym: sym.to_string(),
                            usd: t.usd,
                            buy: t.buy,
                        });
                    }
                }),
            );
        }
        if let Ok(mut eng) = self.engine.lock() {
            for coin in ["BTC", "ETH", "SOL"] {
                if let Some(rec) = whales.recent(Some(coin), 1).into_iter().next() {
                    eng.on_whale(coin, &rec.bias, rec.raw_score.unwrap_or(rec.score), rec.at);
                }
            }
        }
        let mm = self.clone();
        tokio::spawn(async move {
            let (tx, rx) = mpsc::unbounded_channel();
            tokio::spawn(writer(pool.clone(), rx));
            mm.load(&pool, &tx).await;
            let (mut attempt, mut at) = (0usize, 0usize);
            loop {
                let started = Instant::now();
                match mm.session(STREAMS[at % STREAMS.len()], &doh, &tx).await {
                    Ok(()) => attempt = 0,
                    Err(e) => {
                        if started.elapsed() >= Duration::from_secs(60) {
                            attempt = 0;
                        }
                        tracing::warn!(error = %e, uptime_s = started.elapsed().as_secs(), "market maker stream lost");
                        sleep(Duration::from_secs(RETRY_SECS[attempt.min(RETRY_SECS.len() - 1)])).await;
                        (attempt, at) = (attempt + 1, at + 1);
                    }
                }
                // A gap in the stream: the quotes were not watched, so they are gone.
                if let Ok(mut eng) = mm.engine.lock() {
                    for b in &mut eng.bots {
                        b.bid = None;
                        b.ask = None;
                        b.old_bid = None;
                        b.old_ask = None;
                    }
                }
            }
        });
    }

    async fn load(&self, pool: &deadpool_postgres::Pool, tx: &mpsc::UnboundedSender<Write>) {
        let Ok(c) = pool.get().await else { return };
        let now = now_ms();
        let today = now.div_euclid(DAY_MS);
        let day_start = today * DAY_MS;
        let rows = c
            .query(
                "SELECT strategy, symbol,
                        COALESCE(SUM(CASE WHEN side = 'buy' THEN qty ELSE -qty END), 0),
                        COALESCE(SUM(CASE WHEN side = 'buy' THEN -qty * price ELSE qty * price END) - SUM(fee), 0),
                        COALESCE(SUM(fee), 0), COALESCE(SUM(edge), 0), COUNT(*), COALESCE(SUM(qty * price), 0),
                        (SELECT f2.mid FROM mm_fill f2 WHERE f2.strategy = mm_fill.strategy AND f2.symbol = mm_fill.symbol AND f2.at >= $1 ORDER BY f2.at DESC LIMIT 1),
                        COALESCE(SUM(mo_60s * qty * price / 10000.0) FILTER (WHERE mo_60s IS NOT NULL), 0.0)::double precision,
                        COALESCE(SUM(fee) FILTER (WHERE mo_60s IS NOT NULL), 0.0)::double precision
                 FROM mm_fill WHERE at >= $1 GROUP BY strategy, symbol",
                &[&self.epoch_ms],
            )
            .await
            .unwrap_or_default();
        let prev_rows = c
            .query(
                "SELECT strategy, symbol,
                        COALESCE(SUM(CASE WHEN side = 'buy' THEN qty ELSE -qty END), 0),
                        COALESCE(SUM(CASE WHEN side = 'buy' THEN -qty * price ELSE qty * price END) - SUM(fee), 0),
                        COALESCE(SUM(fee), 0),
                        (SELECT f2.mid FROM mm_fill f2 WHERE f2.strategy = mm_fill.strategy AND f2.symbol = mm_fill.symbol AND f2.at >= $1 AND f2.at < $2 ORDER BY f2.at DESC LIMIT 1)
                 FROM mm_fill WHERE at >= $1 AND at < $2 GROUP BY strategy, symbol",
                &[&self.epoch_ms, &day_start],
            )
            .await
            .unwrap_or_default();
        let funding_rows = c
            .query(
                "SELECT strategy, symbol,
                        COALESCE(SUM(payment_usd), 0.0)::double precision,
                        COALESCE(SUM(payment_usd) FILTER (WHERE at < $2), 0.0)::double precision,
                        COALESCE(MAX(at), 0)
                 FROM mm_funding WHERE at >= $1 GROUP BY strategy, symbol",
                &[&self.epoch_ms, &day_start],
            )
            .await
            .unwrap_or_default();
        let risk_rows = c
            .query("SELECT strategy, hwm_equity, hwm_killed_at, updated_at FROM mm_risk_state", &[])
            .await
            .unwrap_or_default();

        let mut prev_state: HashMap<(String, String), (f64, f64)> = HashMap::new();
        for r in prev_rows {
            let (s, sym): (String, String) = (r.get(0), r.get(1));
            let (pos, cash, fees, mid): (f64, f64, f64, Option<f64>) = (r.get(2), r.get(3), r.get(4), r.get(5));
            prev_state.insert((s, sym), (cash + pos * mid.unwrap_or(0.0), fees));
        }

        let mut funding_state: HashMap<(String, String), (f64, f64)> = HashMap::new();
        let mut last_settled_by_sym: HashMap<String, i64> = HashMap::new();
        for r in funding_rows {
            let (s, sym): (String, String) = (r.get(0), r.get(1));
            let (total_f, prev_f, max_at): (f64, f64, i64) = (r.get(2), r.get(3), r.get(4));
            funding_state.insert((s, sym.clone()), (total_f, prev_f));
            last_settled_by_sym
                .entry(sym)
                .and_modify(|cur| *cur = (*cur).max(max_at))
                .or_insert(max_at);
        }

        let mut saved_risk: HashMap<String, (f64, Option<i64>, i64)> = HashMap::new();
        for r in risk_rows {
            let s: String = r.get(0);
            let hwm: f64 = r.get(1);
            let killed: Option<i64> = r.get(2);
            let updated_at: i64 = r.get(3);
            saved_risk.insert(s, (hwm, killed, updated_at));
        }

        let Ok(mut eng) = self.engine.lock() else { return };
        for (sym, settled_at) in last_settled_by_sym {
            eng.mark_funding.entry(sym).or_default().last_settled_ms = settled_at;
        }
        for b in &mut eng.bots {
            b.day_id = today;
            let key = (b.p.strategy.to_string(), b.p.symbol.to_string());
            let (eq0, fees0) = prev_state.get(&key).copied().unwrap_or((0.0, 0.0));
            let (_, prev_f) = funding_state.get(&key).copied().unwrap_or((0.0, 0.0));
            b.day_start_equity = eq0 + prev_f;
            b.day_start_fees = fees0;
            b.day_start_funding = prev_f;
        }
        for r in rows {
            let (s, sym): (String, String) = (r.get(0), r.get(1));
            if let Some(b) = eng.bots.iter_mut().find(|b| b.p.strategy == s && b.p.symbol == sym) {
                b.pos = r.get(2);
                b.cash = r.get(3);
                b.fees = r.get(4);
                b.edge = r.get(5);
                b.fills = r.get::<_, i64>(6) as u64;
                b.volume = r.get(7);
                b.last_mid = r.get::<_, Option<f64>>(8).unwrap_or(0.0);
                b.alpha60s_gross = r.get(9);
                b.alpha60s_fees = r.get(10);
            }
        }
        for b in &mut eng.bots {
            let key = (b.p.strategy.to_string(), b.p.symbol.to_string());
            if let Some((total_f, _)) = funding_state.get(&key).copied() {
                b.funding_pnl = total_f;
                b.cash += total_f;
            }
        }
        for &s in &STRATEGIES {
            let cur_eq: f64 = eng.bots.iter().filter(|b| b.p.strategy == s).map(Bot::equity).sum();
            let entry = eng.risk.entry(s).or_default();
            restore_strategy_risk(entry, saved_risk.get(s).copied(), cur_eq, today, now, self.epoch_ms);
        }
        let (fills, persists) = eng.eval_risk(now);
        for f in fills {
            let _ = tx.send(Write::Fill(f));
        }
        for p in persists {
            let _ = tx.send(Write::RiskState(p));
        }
        tracing::info!(
            bots = eng.bots.len(),
            equity_usd = self.equity_usd,
            refresh_ms = self.refresh_ms,
            daily_loss_override_usd = self.daily_loss_limit_usd,
            epoch_ms = self.epoch_ms,
            "market maker loaded"
        );
    }

    async fn session(&self, (trade_url, book_url): (&'static str, &'static str), doh: &Doh, tx: &mpsc::UnboundedSender<Write>) -> anyhow::Result<()> {
        let symbols: Vec<String> = {
            let eng = self.engine.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
            let mut s: Vec<String> = eng.bots.iter().map(|b| b.p.symbol.to_string()).collect();
            s.sort();
            s.dedup();
            s
        };
        let connect = |url: &'static str| async move {
            tokio::time::timeout(Duration::from_secs(15), doh.connect_ws(url)).await.map_err(|_| anyhow::anyhow!("connecting timed out"))?
        };
        let mut tws = connect(trade_url).await?;
        for frame in trades::subscribe(Venue::BinancePerp, &symbols) {
            tws.send(Message::text(frame)).await?;
        }
        let marks: Vec<String> = symbols.iter().map(|s| format!("\"{}@markPrice@1s\"", s.to_lowercase())).collect();
        tws.send(Message::text(format!("{{\"method\":\"SUBSCRIBE\",\"params\":[{}],\"id\":2}}", marks.join(",")))).await?;
        let mut bws = connect(book_url).await?;
        let mut book_params: Vec<String> = symbols.iter().map(|s| format!("\"{}@bookTicker\"", s.to_lowercase())).collect();
        book_params.extend(symbols.iter().map(|s| format!("\"{}@depth5@100ms\"", s.to_lowercase())));
        bws.send(Message::text(format!("{{\"method\":\"SUBSCRIBE\",\"params\":[{}],\"id\":3}}", book_params.join(",")))).await?;
        tracing::info!(trade_url, book_url, "market maker quoting on Binance's live book (paper)");
        let (mut heard_t, mut heard_b) = (Instant::now(), Instant::now());
        let mut risk_tick = tokio::time::interval(Duration::from_secs(1));
        risk_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut ping_tick = tokio::time::interval(Duration::from_secs(60));
        ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping_tick.tick().await; // skip immediate t=0 tick before subscribe ACKs arrive
        let mut guard_rx = self.hawkes.subscribe();
        let mut decay_tick = tokio::time::interval(Duration::from_millis(250));
        decay_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                Some(tr) = guard_rx.recv() => {
                    self.on_guard_transition(tr, tx)?;
                }
                _ = decay_tick.tick() => {
                    let now = now_ms();
                    for tr in self.hawkes.sweep_decay(now) {
                        self.on_guard_transition(tr, tx)?;
                    }
                }
                frame = tws.next() => {
                    let Some(frame) = frame else { return Ok(()) };
                    heard_t = Instant::now();
                    let text = match frame? {
                        Message::Text(t) => t.to_string(),
                        Message::Ping(p) => {
                            tws.send(Message::Pong(p)).await?;
                            continue;
                        }
                        Message::Close(_) => return Ok(()),
                        _ => continue,
                    };
                    self.on_frame(&text, tx)?;
                }
                frame = bws.next() => {
                    let Some(frame) = frame else { return Ok(()) };
                    heard_b = Instant::now();
                    let text = match frame? {
                        Message::Text(t) => t.to_string(),
                        Message::Ping(p) => {
                            bws.send(Message::Pong(p)).await?;
                            continue;
                        }
                        Message::Close(_) => return Ok(()),
                        _ => continue,
                    };
                    self.on_frame(&text, tx)?;
                }
                _ = ping_tick.tick() => {
                    tws.send(Message::Ping(Vec::new().into())).await?;
                    bws.send(Message::Ping(Vec::new().into())).await?;
                }
                _ = risk_tick.tick() => {
                    self.on_tick(tx)?;
                }
                () = sleep_until(heard_t.min(heard_b) + SILENCE) => anyhow::bail!("nothing heard for {} seconds", SILENCE.as_secs()),
            }
        }
    }

    /// Immediate non-blocking cross-venue Hawkes-Exp state transition handler.
    fn on_guard_transition(&self, tr: GuardTransition, tx: &mpsc::UnboundedSender<Write>) -> anyhow::Result<()> {
        let mut eng = self.engine.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
        for (id, i, bps) in eng.on_guard_exposure_opts(tr.symbol, tr.exposure, tr.at, LATENCY_MS, self.realistic_lob) {
            let _ = tx.send(Write::Markout(id, i, bps));
        }
        self.emit_exec_intents(&eng, tr.symbol, tr.at, true);
        Ok(())
    }

    /// Periodic 1-second risk timer so passive->TWAP unwind schedules advance even on quiet seconds.
    fn on_tick(&self, tx: &mpsc::UnboundedSender<Write>) -> anyhow::Result<()> {
        let now = now_ms();
        let mut eng = self.engine.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
        let (fills, persists) = eng.eval_risk(now);
        for f in fills {
            let _ = tx.send(Write::Fill(f));
        }
        for p in persists {
            let _ = tx.send(Write::RiskState(p));
        }
        Ok(())
    }

    /// One frame from either socket: a best bid and ask, mark price, or trades.
    fn on_frame(&self, text: &str, tx: &mpsc::UnboundedSender<Write>) -> anyhow::Result<()> {
        let now = now_ms();
        let mut eng = self.engine.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
        let (pre_fills, pre_persists) = eng.eval_risk(now);
        for f in pre_fills {
            let _ = tx.send(Write::Fill(f));
        }
        for p in pre_persists {
            let _ = tx.send(Write::RiskState(p));
        }
        let rec = self.recorder.lock().ok().and_then(|g| g.clone());
        if let Some((sym, book)) = book_ticker(text) {
            if let Some(ref r) = rec {
                r.record(TapeEvent::Book {
                    at: now,
                    sym: sym.clone(),
                    bid: book.bid,
                    ask: book.ask,
                    bq: book.bid_qty,
                    aq: book.ask_qty,
                });
            }
            let exp = self.hawkes.exposure(&sym, now);
            eng.hawkes_exposures.insert(sym.clone(), exp);
            for (id, i, bps) in eng.on_book_opts(&sym, book, now, LATENCY_MS, self.realistic_lob) {
                let _ = tx.send(Write::Markout(id, i, bps));
            }
            self.emit_exec_intents(&eng, &sym, now, false);
        }
        if let Some((sym, d5)) = parse_depth5(text) {
            if let Some(ref r) = rec {
                r.record(TapeEvent::Depth5 { at: now, sym: sym.clone(), d: d5 });
            }
            eng.on_depth5(&sym, d5, now);
        }
        if let Some((sym, mark_price, rate, next_funding_ms)) = mark_price_update(text) {
            if let Some(ref r) = rec {
                r.record(TapeEvent::Mark { at: now, sym: sym.clone(), mark: mark_price, rate, next: next_funding_ms });
            }
            for ev in eng.on_mark_price(&sym, mark_price, rate, next_funding_ms, now) {
                let _ = tx.send(Write::Funding(ev));
            }
        }
        for (sym, price, qty, buyer_took) in trades::prints(Venue::BinancePerp, text) {
            if let Some(ref r) = rec {
                r.record(TapeEvent::Trade { at: now, sym: sym.clone(), px: price, qty, buy: buyer_took });
            }
            for f in eng.on_trade_opts(&sym, price, qty, buyer_took, now, Some(&self.hawkes), LATENCY_MS, self.realistic_lob) {
                let _ = tx.send(Write::Fill(f));
            }
        }
        let (post_fills, post_persists) = eng.eval_risk(now);
        for f in post_fills {
            let _ = tx.send(Write::Fill(f));
        }
        for p in post_persists {
            let _ = tx.send(Write::RiskState(p));
        }
        Ok(())
    }
}

/// `{"e":"bookTicker","s":"BTCUSDT","b":"84000.1","B":"3","a":"84000.2","A":"1"}`
fn book_ticker(text: &str) -> Option<(String, Book)> {
    let v: Value = serde_json::from_str(text).ok()?;
    let v = v.get("data").unwrap_or(&v);
    (v["e"].as_str()? == "bookTicker").then_some(())?;
    let num = |k: &str| v[k].as_str().and_then(|s| s.parse::<f64>().ok());
    let book = Book { bid: num("b")?, ask: num("a")?, bid_qty: num("B").unwrap_or(0.0), ask_qty: num("A").unwrap_or(0.0) };
    Some((v["s"].as_str()?.to_owned(), book))
}

/// `{"e":"markPriceUpdate","s":"BTCUSDT","p":"84000.10","r":"0.00010000","T":1792569600000}`
pub(crate) fn mark_price_update(text: &str) -> Option<(String, f64, f64, i64)> {
    let v: Value = serde_json::from_str(text).ok()?;
    let v = v.get("data").unwrap_or(&v);
    (v["e"].as_str()? == "markPriceUpdate").then_some(())?;
    let num = |k: &str| v[k].as_str().and_then(|s| s.parse::<f64>().ok());
    Some((v["s"].as_str()?.to_owned(), num("p")?, num("r").unwrap_or(0.0), v["T"].as_i64().unwrap_or(0)))
}

/// Saves fills, markouts, funding cashflows and risk state in order, off the stream's path.
async fn writer(pool: deadpool_postgres::Pool, mut rx: mpsc::UnboundedReceiver<Write>) {
    while let Some(w) = rx.recv().await {
        let res = async {
            let c = pool.get().await?;
            match w {
                Write::Fill(f) => {
                    c.execute(
                        "INSERT INTO mm_fill (id, at, strategy, symbol, side, price, qty, fee, mid, edge, pos_after, kind, hawkes_exposed)
                         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT (id) DO NOTHING",
                        &[
                            &f.id,
                            &f.at,
                            &f.strategy,
                            &f.symbol,
                            &(if f.buy { "buy" } else { "sell" }),
                            &f.price,
                            &f.qty,
                            &f.fee,
                            &f.mid,
                            &f.edge,
                            &f.pos_after,
                            &f.kind,
                            &f.hawkes_exposed,
                        ],
                    )
                    .await?;
                }
                Write::Markout(id, i, bps) => {
                    let sql = [
                        "UPDATE mm_fill SET mo_1s = $2 WHERE id = $1",
                        "UPDATE mm_fill SET mo_10s = $2 WHERE id = $1",
                        "UPDATE mm_fill SET mo_60s = $2 WHERE id = $1",
                    ];
                    c.execute(sql[i.min(2)], &[&id, &bps]).await?;
                }
                Write::Funding(ev) => {
                    c.execute(
                        "INSERT INTO mm_funding (id, at, strategy, symbol, pos, mark_price, rate, payment_usd)
                         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (id) DO NOTHING",
                        &[&ev.id, &ev.at, &ev.strategy, &ev.symbol, &ev.pos, &ev.mark_price, &ev.rate, &ev.payment_usd],
                    )
                    .await?;
                }
                Write::RiskState(p) => {
                    c.execute(
                        "INSERT INTO mm_risk_state (strategy, hwm_equity, hwm_killed_at, updated_at)
                         VALUES ($1, $2, $3, $4)
                         ON CONFLICT (strategy) DO UPDATE
                         SET hwm_equity = EXCLUDED.hwm_equity,
                             hwm_killed_at = EXCLUDED.hwm_killed_at,
                             updated_at = EXCLUDED.updated_at",
                        &[&p.strategy, &p.hwm_equity, &p.hwm_killed_at, &p.updated_at],
                    )
                    .await?;
                }
            }
            anyhow::Ok(())
        }
        .await;
        if let Err(e) = res {
            tracing::warn!(error = %e, "market maker: could not save");
        }
    }
}

fn db_error(e: impl std::fmt::Display) -> ApiError {
    tracing::warn!(error = %e, "market maker query failed");
    ApiError(axum::http::StatusCode::SERVICE_UNAVAILABLE, "market maker data is not available right now".to_string())
}

#[derive(Deserialize)]
pub struct MmQuery {
    pub hours: Option<i64>,
}

/// Combines per-coin inventory series into a single strategy series `[at, netPosUsd, grossPosUsd]`.
fn merge_strategy_inventory(coin_series: &[&Vec<(i64, f64)>], now: i64, cur_net: f64, cur_gross: f64) -> Vec<Value> {
    let mut times: Vec<i64> = coin_series.iter().flat_map(|s| s.iter().map(|(t, _)| *t)).collect();
    times.sort_unstable();
    times.dedup();
    if times.is_empty() {
        return if cur_gross > 0.0 { vec![json!([now, cur_net, cur_gross])] } else { Vec::new() };
    }
    let mut idx = vec![0usize; coin_series.len()];
    let mut last = vec![0.0f64; coin_series.len()];
    let mut out = Vec::with_capacity(times.len() + 1);
    for t in times {
        let (mut net, mut gross) = (0.0, 0.0);
        for (i, s) in coin_series.iter().enumerate() {
            while idx[i] < s.len() && s[idx[i]].0 <= t {
                last[i] = s[idx[i]].1;
                idx[i] += 1;
            }
            net += last[i];
            gross += last[i].abs();
        }
        out.push(json!([t, net, gross]));
    }
    out.push(json!([now, cur_net, cur_gross]));
    out
}

/// Shared `mm_fill` window aggregate projection: total fills/volume/edge/fees + maker-only
/// fill breakdown, maker `vwEdgeBps`, volume-weighted maker markouts (`1s`/`10s`/`60s`),
/// and Paper 9a 60s repeatable alpha (`alpha60sGrossPnl`, `alpha60sPnl`, `alpha60sSharpe`).
macro_rules! window_agg_cols {
    () => {
        "COUNT(*),
         COALESCE(SUM(qty * price), 0.0)::double precision,
         COALESCE(SUM(edge), 0.0)::double precision,
         COALESCE(SUM(fee), 0.0)::double precision,
         COUNT(*) FILTER (WHERE kind = 'maker'),
         COUNT(*) FILTER (WHERE kind <> 'maker'),
         COALESCE(SUM(qty * price) FILTER (WHERE kind = 'maker'), 0.0)::double precision,
         (SUM(edge) FILTER (WHERE kind = 'maker')
             / NULLIF(SUM(qty * price) FILTER (WHERE kind = 'maker'), 0.0) * 10000.0)::double precision,
         (SUM(mo_1s * qty * price) FILTER (WHERE kind = 'maker' AND mo_1s IS NOT NULL)
             / NULLIF(SUM(qty * price) FILTER (WHERE kind = 'maker' AND mo_1s IS NOT NULL), 0.0))::double precision,
         (SUM(mo_10s * qty * price) FILTER (WHERE kind = 'maker' AND mo_10s IS NOT NULL)
             / NULLIF(SUM(qty * price) FILTER (WHERE kind = 'maker' AND mo_10s IS NOT NULL), 0.0))::double precision,
         (SUM(mo_60s * qty * price) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL)
             / NULLIF(SUM(qty * price) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL), 0.0))::double precision,
         COUNT(mo_60s) FILTER (WHERE kind = 'maker'),
         COALESCE(SUM(mo_60s * qty * price / 10000.0) FILTER (WHERE mo_60s IS NOT NULL), 0.0)::double precision,
         COALESCE(SUM(mo_60s * qty * price / 10000.0 - fee) FILTER (WHERE mo_60s IS NOT NULL), 0.0)::double precision,
         (AVG(mo_60s) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL)
             / NULLIF(STDDEV_SAMP(mo_60s) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL), 0.0))::double precision"
    };
}

fn window_json_from_row(r: &deadpool_postgres::tokio_postgres::Row, off: usize, funding_pnl: f64) -> Value {
    json!({
        "fills": r.get::<_, i64>(off),
        "makerFills": r.get::<_, i64>(off + 4),
        "unwindFills": r.get::<_, i64>(off + 5),
        "volumeUsd": r.get::<_, f64>(off + 1),
        "makerVolumeUsd": r.get::<_, f64>(off + 6),
        "edge": r.get::<_, f64>(off + 2),
        "vwEdgeBps": r.get::<_, Option<f64>>(off + 7),
        "fees": r.get::<_, f64>(off + 3),
        "markoutBps": {
            "1s": r.get::<_, Option<f64>>(off + 8),
            "10s": r.get::<_, Option<f64>>(off + 9),
            "60s": r.get::<_, Option<f64>>(off + 10),
        },
        "graded60s": r.get::<_, i64>(off + 11),
        "alpha60sGrossPnl": r.get::<_, f64>(off + 12),
        "alpha60sPnl": r.get::<_, f64>(off + 13),
        "alpha60sSharpe": r.get::<_, Option<f64>>(off + 14),
        "fundingPnl": funding_pnl,
    })
}

/// `GET /api/market-maker?hours=24`: each strategy and bot now, with dual VIP-0/Zero-Fee PnL,
/// risk/unwind state, beta-delta exposure, fills, markouts and inventory history over the window.
pub async fn get_market_maker(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Query(q): Query<MmQuery>,
) -> ApiResult<Json<Value>> {
    crate::decisions::require_desk_read_auth(&state, &headers, "read market maker state").await?;
    let hours = q.hours.unwrap_or(24).clamp(1, 24 * 90);
    let now = now_ms();
    let since = now - hours * 3_600_000;
    let mm = &state.market_maker;
    let eff_since = effective_since(since, mm.epoch_ms);
    let bucket_ms = ((now - eff_since).max(1) / 60).max(10_000);
    let (mut bots, risk_snap, beta_snap, quant_snap): (
        Vec<Value>,
        HashMap<&'static str, StrategyRisk>,
        HashMap<&'static str, f64>,
        Value,
    ) = mm
        .engine
        .lock()
        .map(|eng| {
            let risks = eng.risk.clone();
            let mut betas = HashMap::new();
            for &s in &STRATEGIES {
                let (bd, _) = eng.portfolio_exposure(s);
                betas.insert(s, bd);
            }
            let list = eng
                .bots
                .iter()
                .map(|b| {
                    let r = risks.get(b.p.strategy).cloned().unwrap_or_default();
                    b.json(now, &r)
                })
                .collect();
            let quant = eng.quant_status_json(now);
            (list, risks, betas, quant)
        })
        .unwrap_or_default();
    let c = state.pool.get().await.map_err(db_error)?;
    let fund_rows = c
        .query(
            "SELECT strategy, symbol, COALESCE(SUM(payment_usd), 0.0)::double precision
             FROM mm_funding WHERE at >= $1 GROUP BY strategy, symbol",
            &[&eff_since],
        )
        .await
        .unwrap_or_default();
    let mut win_funding_bot: HashMap<(String, String), f64> = HashMap::new();
    let mut win_funding_strat: HashMap<String, f64> = HashMap::new();
    for r in fund_rows {
        let (s, sym, amt): (String, String, f64) = (r.get(0), r.get(1), r.get(2));
        *win_funding_strat.entry(s.clone()).or_insert(0.0) += amt;
        win_funding_bot.insert((s, sym), amt);
    }
    let rows = c
        .query(
            concat!(
                "SELECT strategy, symbol, ",
                window_agg_cols!(),
                " FROM mm_fill WHERE at >= $1 GROUP BY strategy, symbol"
            ),
            &[&eff_since],
        )
        .await
        .map_err(db_error)?;
    let mut window: HashMap<(String, String), Value> = HashMap::new();
    for r in rows {
        let key: (String, String) = (r.get(0), r.get(1));
        let fp = win_funding_bot.get(&key).copied().unwrap_or(0.0);
        window.insert(key, window_json_from_row(&r, 2, fp));
    }
    let strat_rows = c
        .query(
            concat!(
                "SELECT strategy, ",
                window_agg_cols!(),
                " FROM mm_fill WHERE at >= $1 GROUP BY strategy"
            ),
            &[&eff_since],
        )
        .await
        .map_err(db_error)?;
    let mut strat_window: HashMap<String, Value> = HashMap::new();
    for r in strat_rows {
        let s: String = r.get(0);
        let fp = win_funding_strat.get(&s).copied().unwrap_or(0.0);
        strat_window.insert(s, window_json_from_row(&r, 1, fp));
    }
    let ab_rows = c
        .query(
            "SELECT strategy, hawkes_exposed,
                    COUNT(*),
                    COALESCE(SUM(qty * price), 0.0)::double precision,
                    COALESCE(SUM(mo_60s * qty * price / 10000.0), 0.0)::double precision,
                    (SUM(mo_60s * qty * price) / NULLIF(SUM(qty * price), 0.0))::double precision
             FROM mm_fill
             WHERE at >= $1 AND kind = 'maker' AND mo_60s IS NOT NULL
             GROUP BY strategy, hawkes_exposed",
            &[&eff_since],
        )
        .await
        .unwrap_or_default();
    let mut ab_by_strat: HashMap<String, ((i64, f64, f64, Option<f64>), (i64, f64, f64, Option<f64>))> = HashMap::new();
    for r in ab_rows {
        let s: String = r.get(0);
        let exposed: bool = r.get(1);
        let tup = (r.get::<_, i64>(2), r.get::<_, f64>(3), r.get::<_, f64>(4), r.get::<_, Option<f64>>(5));
        let entry = ab_by_strat.entry(s).or_insert(((0, 0.0, 0.0, None), (0, 0.0, 0.0, None)));
        if exposed {
            entry.1 = tup;
        } else {
            entry.0 = tup;
        }
    }
    let ab_json = |s: &str| -> Value {
        let ((cf, cv, cpnl, cmo), (ef, ev, epnl, emo)) =
            ab_by_strat.get(s).copied().unwrap_or(((0, 0.0, 0.0, None), (0, 0.0, 0.0, None)));
        let all_vol = cv + ev;
        let all_mo = (all_vol > 0.0).then(|| (cpnl + epnl) / all_vol * 1e4);
        let delta_bps = match (cmo, all_mo) {
            (Some(c), Some(a)) => Some(c - a),
            _ => None,
        };
        json!({
            "cleanFills": cf,
            "cleanVolumeUsd": cv,
            "cleanMo60sBps": cmo,
            "exposedFills": ef,
            "exposedVolumeUsd": ev,
            "exposedMo60sBps": emo,
            "allMo60sBps": all_mo,
            "deltaBps": delta_bps,
            "savedUsdEstimate": -epnl,
        })
    };
    let inv_rows = c
        .query(
            "SELECT strategy, symbol, at, pos_after * mid
             FROM (
                 SELECT DISTINCT ON (strategy, symbol, at / $2)
                        strategy, symbol, at, pos_after, mid
                 FROM mm_fill
                 WHERE at >= $1
                 ORDER BY strategy, symbol, at / $2, at DESC
             ) s
             ORDER BY strategy, symbol, at ASC",
            &[&eff_since, &bucket_ms],
        )
        .await
        .map_err(db_error)?;
    let mut inv_series: HashMap<(String, String), Vec<(i64, f64)>> = HashMap::new();
    for r in inv_rows {
        inv_series.entry((r.get(0), r.get(1))).or_default().push((r.get(2), r.get(3)));
    }
    for b in &mut bots {
        let key = (b["strategy"].as_str().unwrap_or("").to_string(), b["symbol"].as_str().unwrap_or("").to_string());
        b["window"] = window.remove(&key).unwrap_or(Value::Null);
        let cur_pos = b["posUsd"].as_f64().unwrap_or(0.0);
        let mut pts: Vec<Value> = inv_series.get(&key).map(|v| v.iter().map(|(t, p)| json!([t, p])).collect()).unwrap_or_default();
        if !pts.is_empty() || cur_pos.abs() > 0.01 {
            pts.push(json!([now, cur_pos]));
        }
        b["inventorySeries"] = Value::Array(pts);
    }
    let mut top_daily_limit = 0.0f64;
    let strategies: Vec<Value> = STRATEGIES
        .iter()
        .map(|&s| {
            let members: Vec<&Value> = bots.iter().filter(|b| b["strategy"].as_str() == Some(s)).collect();
            let sum_f = |k: &str| members.iter().map(|b| b[k].as_f64().unwrap_or(0.0)).sum::<f64>();
            let fills: u64 = members.iter().map(|b| b["fills"].as_u64().unwrap_or(0)).sum();
            let pnl = sum_f("pnl");
            let fees = sum_f("fees");
            let zero_fee_pnl = pnl + fees;
            let edge = sum_f("edge");
            let volume_usd = sum_f("volumeUsd");
            let day_pnl = sum_f("dayPnl");
            let day_zero_fee_pnl = sum_f("dayZeroFeePnl");
            let pos_usd = sum_f("posUsd");
            let gross_pos_usd: f64 = members.iter().map(|b| b["posUsd"].as_f64().unwrap_or(0.0).abs()).sum();
            let max_pos_usd: f64 = members.iter().map(|b| b["params"]["maxPosUsd"].as_f64().unwrap_or(0.0)).sum();
            let coin_refs: Vec<&Vec<(i64, f64)>> = members
                .iter()
                .filter_map(|b| inv_series.get(&(s.to_string(), b["symbol"].as_str().unwrap_or("").to_string())))
                .collect();
            let series = merge_strategy_inventory(&coin_refs, now, pos_usd, gross_pos_usd);
            let cfg = strategy_config(s);
            let lim = resolve_limits(cfg, mm.equity_usd, mm.daily_loss_limit_usd);
            top_daily_limit = top_daily_limit.max(lim.hard_daily_usd);
            let risk = risk_snap.get(s).cloned().unwrap_or_default();
            let stopped = risk.state.is_stopped();
            let stopped_at = stopped.then_some(risk.state_since);
            let hwm_dd = if risk.hwm_initialized { (pnl - risk.hwm_equity).min(0.0) } else { 0.0 };
            let beta_delta_usd = beta_snap.get(s).copied().unwrap_or(0.0);
            let starting_balance_usd = mm.equity_usd;
            let ending_balance_usd = starting_balance_usd + pnl;
            let zero_fee_ending_balance_usd = starting_balance_usd + zero_fee_pnl;
            let return_pct = if starting_balance_usd > 0.0 { pnl / starting_balance_usd * 100.0 } else { 0.0 };
            let zero_fee_return_pct = if starting_balance_usd > 0.0 { zero_fee_pnl / starting_balance_usd * 100.0 } else { 0.0 };
            json!({
                "strategy": s,
                "pnl": pnl,
                "zeroFeePnl": zero_fee_pnl,
                "startingBalanceUsd": starting_balance_usd,
                "endingBalanceUsd": ending_balance_usd,
                "zeroFeeEndingBalanceUsd": zero_fee_ending_balance_usd,
                "returnPct": return_pct,
                "zeroFeeReturnPct": zero_fee_return_pct,
                "dayPnl": day_pnl,
                "dayZeroFeePnl": day_zero_fee_pnl,
                "dayFundingPnl": sum_f("dayFundingPnl"),
                "fundingPnl": sum_f("fundingPnl"),
                "alpha60sGrossPnl": sum_f("alpha60sGrossPnl"),
                "alpha60sPnl": sum_f("alpha60sPnl"),
                "inventoryBetaPnl": sum_f("inventoryBetaPnl"),
                "edge": edge,
                "vwEdgeBps": vw_edge_bps(edge, volume_usd),
                "breakevenFeeBps": breakeven_fee_bps(zero_fee_pnl, volume_usd),
                "fees": fees,
                "inventoryPnl": sum_f("inventoryPnl"),
                "fills": fills,
                "volumeUsd": volume_usd,
                "posUsd": pos_usd,
                "grossPosUsd": gross_pos_usd,
                "maxPosUsd": max_pos_usd,
                "maxGrossUsd": cfg.max_gross_usd,
                "betaDeltaUsd": beta_delta_usd,
                "betaSoftUsd": cfg.beta_soft_usd,
                "betaHardUsd": cfg.beta_hard_usd,
                "equityUsd": mm.equity_usd,
                "hwmEquity": risk.hwm_equity,
                "hwmDdUsd": hwm_dd,
                "dailyLossLimitUsd": lim.hard_daily_usd,
                "limits": {
                    "softDailyUsd": lim.soft_daily_usd,
                    "hardDailyUsd": lim.hard_daily_usd,
                    "emergencyDailyUsd": lim.emerg_daily_usd,
                    "hwmKillUsd": lim.hwm_kill_usd,
                },
                "riskState": risk.state.as_str(),
                "riskStateSince": risk.state_since,
                "stopped": stopped,
                "stoppedAt": stopped_at,
                "window": strat_window.remove(s).unwrap_or(Value::Null),
                "hawkesAb": ab_json(s),
                "inventorySeries": series,
            })
        })
        .collect();
    let btc_bot = bots.iter().find(|b| b["symbol"].as_str() == Some("BTCUSDT") && b["strategy"].as_str() == Some("glft"));
    let regime = MetaAllocator::classify_regime(
        btc_bot.and_then(|b| b["vol1mBps"].as_f64()),
        btc_bot.and_then(|b| b["volMedian1mBps"].as_f64()),
    );
    let meta_cands: Vec<MetaCandidate> = STRATEGIES
        .iter()
        .map(|&s| {
            let st_json = strategies.iter().find(|x| x["strategy"].as_str() == Some(s));
            let win = st_json.and_then(|x| x.get("window"));
            let graded_60s = win.and_then(|w| w["graded60s"].as_u64()).unwrap_or(0) as usize;
            let vw_mo60s_bps = win.and_then(|w| w["markoutBps"]["60s"].as_f64()).unwrap_or(0.0);
            let sharpe_60s = win.and_then(|w| w["alpha60sSharpe"].as_f64());
            let healthy = st_json.is_some_and(|x| x["riskState"].as_str() == Some("normal"));
            MetaCandidate { strategy: s, graded_60s, vw_mo60s_bps, sharpe_60s, healthy }
        })
        .collect();
    let meta_json = mm
        .meta_allocator
        .lock()
        .map(|mut ma| ma.evaluate(&meta_cands, regime, now))
        .unwrap_or(Value::Null);

    // 7-Day Go/No-Go Soak Scorecard (trailing 7 UTC days clamped to `mm.epoch_ms`).
    let soak_since = (now - 7 * DAY_MS).max(mm.epoch_ms);
    let soak_fill_rows = c
        .query(
            "SELECT strategy,
                    (at / 86400000)::bigint AS day_id,
                    COUNT(*)::bigint AS fills,
                    COUNT(*) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL)::bigint AS graded_60s,
                    COALESCE(SUM(qty * price), 0.0)::double precision AS vol_usd,
                    COALESCE(SUM(qty * price) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL), 0.0)::double precision AS maker_graded_vol,
                    COALESCE(SUM(mo_60s * qty * price / 10000.0) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL), 0.0)::double precision AS a60_gross,
                    COALESCE(SUM(fee) FILTER (WHERE kind = 'maker' AND mo_60s IS NOT NULL), 0.0)::double precision AS a60_fees
             FROM mm_fill
             WHERE at >= $1
             GROUP BY strategy, day_id
             ORDER BY day_id ASC",
            &[&soak_since],
        )
        .await
        .unwrap_or_default();
    let soak_fund_rows = c
        .query(
            "SELECT strategy,
                    (at / 86400000)::bigint AS day_id,
                    COALESCE(SUM(payment_usd), 0.0)::double precision
             FROM mm_funding
             WHERE at >= $1
             GROUP BY strategy, day_id",
            &[&soak_since],
        )
        .await
        .unwrap_or_default();
    let mut soak_inputs: Vec<SoakDayAgg> = Vec::with_capacity(soak_fill_rows.len());
    for r in soak_fill_rows {
        soak_inputs.push(SoakDayAgg {
            strategy: r.get(0),
            day_id: r.get(1),
            fills: r.get::<_, i64>(2).max(0) as u64,
            graded_60s: r.get::<_, i64>(3).max(0) as u64,
            volume_usd: r.get(4),
            maker_graded_vol_usd: r.get(5),
            alpha60s_gross_usd: r.get(6),
            alpha60s_fees_usd: r.get(7),
        });
    }
    let mut soak_fund_map: HashMap<(String, i64), f64> = HashMap::new();
    for r in soak_fund_rows {
        soak_fund_map.insert((r.get(0), r.get(1)), r.get(2));
    }
    let soak_scorecard = build_soak_scorecard(&soak_inputs, &soak_fund_map, now, mm.epoch_ms);

    Ok(Json(json!({
        "on": mm.on,
        "realisticLob": mm.realistic_lob,
        "hours": hours,
        "now": now,
        "mmEpochMs": mm.epoch_ms,
        "equityUsd": mm.equity_usd,
        "refreshMs": mm.refresh_ms,
        "takerFee": TAKER_FEE,
        "dailyLossLimitUsd": top_daily_limit,
        "dailyLossOverrideUsd": mm.daily_loss_limit_usd,
        "hawkesGuard": mm.hawkes.status_json(now),
        "quant": quant_snap,
        "metaAllocator": meta_json,
        "makerExec": state.mm_exec.status_json(),
        "soakScorecard": soak_scorecard,
        "strategies": strategies,
        "bots": bots,
        "paperOnly": true,
    })))
}

const SOAK_GATE_MO60_BPS: f64 = 2.5;
const SOAK_GATE_MIN_FILLS_PER_DAY: u64 = 10;
const SOAK_GATE_REQUIRED_DAYS: u64 = 5;
const LIGHTER_ADV_MAKER_FEE_BPS: f64 = 0.40;

#[derive(Clone, Debug)]
struct SoakDayAgg {
    strategy: String,
    day_id: i64,
    fills: u64,
    graded_60s: u64,
    volume_usd: f64,
    maker_graded_vol_usd: f64,
    alpha60s_gross_usd: f64,
    alpha60s_fees_usd: f64,
}

/// Computes the 7-day Go/No-Go graduation scorecard across all strategies:
/// - Gate passes on a UTC day iff `graded_60s >= 10` and `vw_mo60s_bps > +2.5 bp`.
/// - Strategy verdict is `"GO"` iff `passingDays >= 5` and 7d Lighter Advanced (`+0.40 bp`) 60s α PnL `> 0`,
///   `"NO_GO"` once `elapsedDays >= 7.0` without passing, otherwise `"SOAKING"`.
fn build_soak_scorecard(
    rows: &[SoakDayAgg],
    funding_by_day: &HashMap<(String, i64), f64>,
    now: i64,
    epoch_ms: i64,
) -> Value {
    let elapsed_days = if epoch_ms > 0 && now >= epoch_ms {
        ((now - epoch_ms) as f64) / (DAY_MS as f64)
    } else if let Some(min_day) = rows.iter().map(|r| r.day_id).min() {
        (((now - min_day * DAY_MS).max(0)) as f64) / (DAY_MS as f64)
    } else {
        0.0
    };

    let mut strat_cards = Vec::with_capacity(STRATEGIES.len());
    for &s in &STRATEGIES {
        let mut s_rows: Vec<&SoakDayAgg> = rows.iter().filter(|r| r.strategy == s).collect();
        s_rows.sort_by_key(|r| r.day_id);
        let mut active_days = 0u64;
        let mut passing_days = 0u64;
        let mut tot_graded_vol = 0.0f64;
        let mut tot_a60_gross = 0.0f64;
        let mut tot_a60_fees = 0.0f64;
        let mut tot_fund = 0.0f64;
        let mut days_json = Vec::with_capacity(s_rows.len());

        for r in s_rows {
            let fund = funding_by_day.get(&(s.to_string(), r.day_id)).copied().unwrap_or(0.0);
            let vw_mo = (r.maker_graded_vol_usd > 0.0)
                .then(|| r.alpha60s_gross_usd / r.maker_graded_vol_usd * 1e4);
            let active = r.graded_60s >= SOAK_GATE_MIN_FILLS_PER_DAY;
            let passed = active && vw_mo.is_some_and(|m| m > SOAK_GATE_MO60_BPS);
            if active {
                active_days += 1;
            }
            if passed {
                passing_days += 1;
            }
            let a60_ltr = r.alpha60s_gross_usd - r.maker_graded_vol_usd * (LIGHTER_ADV_MAKER_FEE_BPS / 1e4);
            let a60_vip0 = r.alpha60s_gross_usd - r.alpha60s_fees_usd;
            tot_graded_vol += r.maker_graded_vol_usd;
            tot_a60_gross += r.alpha60s_gross_usd;
            tot_a60_fees += r.alpha60s_fees_usd;
            tot_fund += fund;
            days_json.push(json!({
                "date": utc_date_string(r.day_id * DAY_MS),
                "fills": r.fills,
                "graded60s": r.graded_60s,
                "volumeUsd": r.volume_usd,
                "vwMo60sBps": vw_mo,
                "alpha60sGrossUsd": r.alpha60s_gross_usd,
                "alpha60sLighterAdvUsd": a60_ltr,
                "alpha60sVip0Usd": a60_vip0,
                "fundingUsd": fund,
                "passed": passed,
            }));
        }

        let vw_mo_7d = (tot_graded_vol > 0.0).then(|| tot_a60_gross / tot_graded_vol * 1e4);
        let a60_ltr_7d = tot_a60_gross - tot_graded_vol * (LIGHTER_ADV_MAKER_FEE_BPS / 1e4);
        let a60_vip0_7d = tot_a60_gross - tot_a60_fees;
        let verdict = if passing_days >= SOAK_GATE_REQUIRED_DAYS && a60_ltr_7d > 0.0 {
            "GO"
        } else if elapsed_days >= 7.0 {
            "NO_GO"
        } else {
            "SOAKING"
        };
        strat_cards.push(json!({
            "strategy": s,
            "activeDays": active_days,
            "passingDays": passing_days,
            "requiredDays": SOAK_GATE_REQUIRED_DAYS,
            "vwMo60sBps7d": vw_mo_7d,
            "alpha60sGross7dUsd": tot_a60_gross,
            "alpha60sLighterAdv7dUsd": a60_ltr_7d,
            "alpha60sVip07dUsd": a60_vip0_7d,
            "funding7dUsd": tot_fund,
            "verdict": verdict,
            "days": days_json,
        }));
    }

    json!({
        "gateMo60sBps": SOAK_GATE_MO60_BPS,
        "minFillsPerDay": SOAK_GATE_MIN_FILLS_PER_DAY,
        "requiredDays": SOAK_GATE_REQUIRED_DAYS,
        "elapsedDays": elapsed_days,
        "strategies": strat_cards,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bot_for(strategy: &str, symbol: &str) -> Bot {
        Bot::new(default_bots().into_iter().find(|p| p.strategy == strategy && p.symbol == symbol).unwrap())
    }

    fn bot() -> Bot {
        bot_for("fixed", "BTCUSDT")
    }

    fn bk(bid: f64, ask: f64) -> Book {
        Book { bid, ask, bid_qty: 1.0, ask_qty: 1.0 }
    }

    /// Feeds `n` one-second book updates that wiggle by `step` bp, starting at `t0`; returns the time after.
    fn warm(b: &mut Bot, n: i64, step: f64, t0: i64) -> i64 {
        for i in 0..n {
            let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            let m = 100_000.0 * (1.0 + sign * step / 1e4);
            b.on_book(bk(m - 0.05, m + 0.05), t0 + i * 1_000);
        }
        t0 + n * 1_000
    }

    #[test]
    fn default_params_match_vip0_v1_spec() {
        let bots = default_bots();
        assert_eq!(bots.len(), 12);
        for b in &bots {
            assert_eq!(b.refresh_ms, 500);
            let floor = match b.symbol {
                "SOLUSDT" => 8.0,
                _ => 6.0,
            };
            assert_eq!(b.half_floor_bps, floor);
        }
        let fb = bots.iter().find(|p| p.strategy == "fixed" && p.symbol == "BTCUSDT").unwrap();
        let fe = bots.iter().find(|p| p.strategy == "fixed" && p.symbol == "ETHUSDT").unwrap();
        let fs = bots.iter().find(|p| p.strategy == "fixed" && p.symbol == "SOLUSDT").unwrap();
        assert_eq!((fb.half_spread_bps, fb.order_usd, fb.max_pos_usd), (10.0, 600.0, 3_000.0));
        assert_eq!((fe.half_spread_bps, fe.order_usd, fe.max_pos_usd), (10.0, 500.0, 2_500.0));
        assert_eq!((fs.half_spread_bps, fs.order_usd, fs.max_pos_usd), (14.0, 350.0, 1_750.0));
        let fl = bots.iter().find(|p| p.strategy == "flow" && p.symbol == "BTCUSDT").unwrap();
        match fl.model {
            Model::Flow { lean, .. } => assert!((lean - 0.25).abs() < 1e-9),
            _ => panic!("expected Flow"),
        }
    }

    #[test]
    fn quotes_sit_around_the_middle_and_never_cross() {
        let mut b = bot();
        b.on_book(bk(100_000.0, 100_000.1), 0);
        let (bid, ask) = (b.bid.unwrap(), b.ask.unwrap());
        assert!(bid.price < 100_000.0 && ask.price > 100_000.1);
        // 10 bp from the middle each side ($100 at $100k).
        assert!((100_000.05 - bid.price - 100.0).abs() < 0.2, "bid {}", bid.price);
        assert!((ask.price - 100_000.05 - 100.0).abs() < 0.2, "ask {}", ask.price);
        assert!((bid.qty * bid.price - 600.0).abs() < 2.0, "qty*px {}", bid.qty * bid.price);
    }

    #[test]
    fn half_floor_invariant_holds_under_extreme_skew_and_lean() {
        // Test fixed, stoikov, and flow on BTC (6 bp floor) and SOL (8 bp floor) up to |u| = 0.84.
        for (strat, sym, floor) in [
            ("fixed", "BTCUSDT", 6.0),
            ("fixed", "SOLUSDT", 8.0),
            ("stoikov", "BTCUSDT", 6.0),
            ("stoikov", "SOLUSDT", 8.0),
            ("flow", "BTCUSDT", 6.0),
            ("flow", "SOLUSDT", 8.0),
        ] {
            let mut b = bot_for(strat, sym);
            let px = if sym == "BTCUSDT" { 100_000.0 } else { 100.0 };
            let half_t = tick(sym) * 0.5;
            let mut t = 1_000;
            if strat != "fixed" {
                for i in 0..40 {
                    let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
                    let m = px * (1.0 + sign * 2.0 / 1e4);
                    b.on_book(bk(m - half_t, m + half_t), t + i * 1_000);
                }
                t += 45_000;
            }
            let (_, cap) = b.effective_sizing();
            // Load 80% of cap (< 0.85 normal mode) + extreme skewed book + strong opposing flow + portfolio beta delta.
            b.pos = (0.80 * cap) / px;
            for i in 0..30 {
                b.on_trade(px, 50.0, false, t + i * 50);
            }
            let skewed_book = Book { bid: px - half_t, ask: px + half_t, bid_qty: 0.01, ask_qty: 100.0 };
            let ctx = StrategyCtx {
                risk_state: RiskState::Normal,
                beta_delta_usd: 2_500.0,
                gross_usd: 3_000.0,
                btc_whale_contagion: (0.0, 0.0),
                ..Default::default()
            };
            b.on_book_with_ctx(skewed_book, ctx, t + 10_000);
            let mid = skewed_book.mid();
            if let Some(bid) = b.bid {
                let d_bp = (mid - bid.price) / mid * 1e4;
                assert!(d_bp >= floor - 1e-6, "{strat} {sym} bid violated floor: {d_bp:.3} < {floor}");
            }
            if let Some(ask) = b.ask {
                let d_bp = (ask.price - mid) / mid * 1e4;
                assert!(d_bp >= floor - 1e-6, "{strat} {sym} ask violated floor: {d_bp:.3} < {floor}");
            }
        }
    }

    #[test]
    fn flow_lean_025_never_chases_bbo_and_whale_widens_without_tightening_safe_side() {
        let mut quiet = bot_for("flow", "BTCUSDT");
        let mut hot = bot_for("flow", "BTCUSDT");
        let t = warm(&mut quiet, 40, 1.0, 1_000);
        warm(&mut hot, 40, 1.0, 1_000);
        let book = bk(100_000.0, 100_000.1);
        quiet.on_book(book, t + 5_000);
        hot.on_book(book, t + 5_000);
        let (qb, qa) = (quiet.bid.unwrap().price, quiet.ask.unwrap().price);

        // Heavy buyer flow: ask widens aggressively; bid still respects 6 bp floor (never slams BBO).
        for i in 0..25 {
            hot.on_trade(100_000.0, 2.0, true, t + 5_100 + i * 50);
        }
        hot.on_book(book, t + 10_000);
        let mid = book.mid();
        let bid_dist = (mid - hot.bid.unwrap().price) / mid * 1e4;
        assert!(bid_dist >= 6.0 - 1e-6, "flow bid must stay >= 6 bp floor, got {bid_dist:.2}");
        assert!(hot.ask.unwrap().price > qa, "flow ask widens away from buyers");
        assert!(hot.ask.unwrap().qty < quiet.ask.unwrap().qty, "endangered ask size throttled");

        // Strong bullish whale (score +3): pulls ask completely and does NOT tighten safe bid past quiet baseline.
        let mut whale_bot = bot_for("flow", "BTCUSDT");
        warm(&mut whale_bot, 40, 1.0, 1_000);
        whale_bot.on_book(book, t + 5_000);
        whale_bot.on_whale("bullish", 3, t + 6_000);
        whale_bot.on_book(book, t + 6_500);
        assert!(whale_bot.ask.is_none(), "strong bullish whale pulls endangered ask");
        let wb = whale_bot.bid.unwrap().price;
        assert!(wb <= qb + 0.11, "safe bid must not tighten closer than quiet baseline: wb={wb} qb={qb}");
    }

    #[test]
    fn inverse_vol_sizing_and_linear_vs_exp_inventory_tapering() {
        // 1. Fixed linear taper hits 0 at |u| >= 0.85 and expands reducing side up to 1.5x.
        let mut f = bot_for("fixed", "BTCUSDT");
        let book = bk(100_000.0, 100_000.1);
        f.on_book(book, 0);
        let flat_qty = f.bid.unwrap().qty;
        assert!((flat_qty * 100_000.05 - 600.0).abs() < 2.0);
        // At u = 0.425 (half of 0.85): increasing bid tapers to ~50% ($300), reducing ask expands to 1.2125x ($727.5).
        f.pos = 1_275.0 / 100_000.05;
        f.on_book(book, 5_000);
        assert!((f.bid.unwrap().qty * 100_000.05 - 300.0).abs() < 5.0, "linear taper at half");
        assert!(f.ask.unwrap().qty > flat_qty * 1.15, "reducing side grows");
        // At u = 0.85 ($2,550): increasing bid is None (reduce-only), reducing ask stays open.
        f.pos = 2_550.0 / 100_000.05;
        f.on_book(book, 10_000);
        assert!(f.bid.is_none(), "fixed linear taper hits 0 at |u| >= 0.85");
        assert!(f.ask.is_some());

        // 2. Stoikov inverse-vol sizing + exponential taper.
        let mut calm = bot_for("stoikov", "BTCUSDT");
        let mut wild = bot_for("stoikov", "BTCUSDT");
        let tc = warm(&mut calm, 40, 0.5, 1_000); // ~7.7 bp/min -> q0 ~ $774
        let tw = warm(&mut wild, 40, 4.0, 1_000); // ~62 bp/min -> q0 clamped $200
        let (q_calm, cap_calm) = calm.effective_sizing();
        let (q_wild, cap_wild) = wild.effective_sizing();
        assert!(q_calm > q_wild * 2.0, "calm q0 {q_calm} should exceed wild q0 {q_wild}");
        assert!((q_wild - 200.0).abs() < 1.0, "wild q0 clamps to $200, got {q_wild}");
        assert!((cap_wild - 1_250.0).abs() < 1.0, "wild cap clamps to $1,250, got {cap_wild}");
        assert!(cap_calm <= 4_000.0 && cap_calm >= 1_250.0);

        // Exponential taper: at u = 0.5, exp(-1.25) ~= 0.2865; at exact u = 0.85, hard 0.
        calm.on_book(book, tc + 5_000);
        let (q_now, cap_now) = calm.effective_sizing();
        calm.pos = (0.50 * cap_now) / 100_000.05;
        calm.on_book(book, tc + 5_500);
        let inc_usd = calm.bid.unwrap().qty * 100_000.05;
        let expected = q_now * (-2.5 * 0.50_f64).exp();
        assert!((inc_usd - expected).abs() < 5.0, "exp taper got {inc_usd:.1} expected {expected:.1}");
        calm.pos = (0.85 * cap_now) / 100_000.05;
        calm.on_book(book, tc + 5_900);
        assert!(calm.bid.is_none(), "stoikov exp taper hits 0 at |u| >= 0.85");
        assert!(calm.ask.is_some());
        let _ = tw;
    }

    #[test]
    fn stoikov_single_fill_does_not_slam_quotes_to_bbo() {
        let mut s = bot_for("stoikov", "BTCUSDT");
        // Live-like 12 bp/min volatility (~1.55 bp/sec step => var_s ~= 2.4 -> vol_1m ~= 12 bp).
        let t = warm(&mut s, 40, 0.78, 1_000);
        let book = bk(100_000.0, 100_000.1);
        s.on_book(book, t + 5_000);
        assert!(s.half_bps >= 10.0 && s.half_bps <= 16.0, "normal vol half_bps {} should be 10-16 bp", s.half_bps);
        // Simulate 1 base-clip long fill.
        let (q0, _) = s.effective_sizing();
        s.pos = q0 / 100_000.05;
        s.on_book(book, t + 10_000);
        let ask_dist = (s.ask.unwrap().price - book.mid()) / book.mid() * 1e4;
        assert!(ask_dist >= 8.0, "single fill must not slam ask onto BBO, got {ask_dist:.2} bp");
    }

    #[test]
    fn cross_coin_beta_delta_soft_throttle_and_hard_reduce_only() {
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        let btc_bk = bk(100_000.0, 100_000.1);
        let eth_bk = bk(2_000.0, 2_000.02);
        let sol_bk = bk(100.0, 100.02);
        eng.on_book("BTCUSDT", btc_bk, 1_000);
        eng.on_book("ETHUSDT", eth_bk, 1_000);
        eng.on_book("SOLUSDT", sol_bk, 1_000);

        // Baseline SOL bid qty on `fixed` when portfolio beta-delta is 0.
        let flat_sol_bid = eng
            .bots
            .iter()
            .find(|b| b.p.strategy == "fixed" && b.p.symbol == "SOLUSDT")
            .unwrap()
            .bid
            .unwrap()
            .qty;

        // Load BTC +$2,500 and ETH +$1,750 on `fixed` -> beta_delta = +$4,250 (midway between Soft $3,500 and Hard $5,000).
        // SOL itself is flat, yet its delta-increasing BUY must be throttled!
        for b in &mut eng.bots {
            if b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT" {
                b.pos = 2_500.0 / 100_000.05;
            } else if b.p.strategy == "fixed" && b.p.symbol == "ETHUSDT" {
                b.pos = 1_750.0 / 2_000.01;
            }
        }
        eng.on_book("SOLUSDT", sol_bk, 5_000);
        let soft_sol_bid = eng
            .bots
            .iter()
            .find(|b| b.p.strategy == "fixed" && b.p.symbol == "SOLUSDT")
            .unwrap()
            .bid
            .unwrap()
            .qty;
        assert!(soft_sol_bid < flat_sol_bid * 0.4, "soft beta throttle cuts flat SOL bid: {soft_sol_bid} vs {flat_sol_bid}");

        // Push beta_delta to +$5,200 (>= Hard $5,000): ALL 3 coins block buys (even flat SOL!).
        for b in &mut eng.bots {
            if b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT" {
                b.pos = 2_900.0 / 100_000.05;
            } else if b.p.strategy == "fixed" && b.p.symbol == "ETHUSDT" {
                b.pos = 2_300.0 / 2_000.01;
            }
        }
        eng.on_book("BTCUSDT", btc_bk, 10_000);
        eng.on_book("ETHUSDT", eth_bk, 10_000);
        eng.on_book("SOLUSDT", sol_bk, 10_000);
        for b in eng.bots.iter().filter(|b| b.p.strategy == "fixed") {
            assert!(b.bid.is_none(), "{} bid must be blocked at Hard beta-delta cap", b.p.symbol);
            assert!(b.ask.is_some(), "{} ask must stay open to reduce portfolio beta-delta", b.p.symbol);
        }
    }

    #[test]
    fn btc_whale_contagion_widens_eth_and_sol_on_flow_without_tightening_safe_side() {
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        // Warm up model bots on ETH and SOL.
        for i in 0..40 {
            let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            let em = 2_000.0 * (1.0 + sign * 1.0 / 1e4);
            let sm = 100.0 * (1.0 + sign * 1.0 / 1e4);
            eng.on_book("ETHUSDT", bk(em - 0.01, em + 0.01), 1_000 + i * 1_000);
            eng.on_book("SOLUSDT", bk(sm - 0.01, sm + 0.01), 1_000 + i * 1_000);
        }
        let eth_bk = bk(2_000.0, 2_000.02);
        let sol_bk = bk(100.0, 100.02);
        eng.on_book("ETHUSDT", eth_bk, 50_000);
        eng.on_book("SOLUSDT", sol_bk, 50_000);
        let eth_base = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "ETHUSDT").unwrap();
        let sol_base = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "SOLUSDT").unwrap();
        let (eth_b0, eth_a0) = (eth_base.bid.unwrap().price, eth_base.ask.unwrap().price);
        let (sol_b0, sol_a0) = (sol_base.bid.unwrap().price, sol_base.ask.unwrap().price);

        // Fire BTC bullish whale |score| >= 3 -> widens ETH & SOL asks, never tightens bids.
        eng.on_whale("BTC", "bullish", 3, 55_000);
        eng.on_book("ETHUSDT", eth_bk, 60_000);
        eng.on_book("SOLUSDT", sol_bk, 60_000);
        let eth_after = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "ETHUSDT").unwrap();
        let sol_after = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "SOLUSDT").unwrap();
        assert!(eth_after.btc_contagion_active && sol_after.btc_contagion_active);
        assert!(eth_after.ask.unwrap().price > eth_a0, "ETH ask must widen on BTC bullish whale");
        assert!(sol_after.ask.unwrap().price > sol_a0, "SOL ask must widen on BTC bullish whale");
        assert!(eth_after.bid.unwrap().price <= eth_b0 + 0.01, "ETH safe bid must not tighten");
        assert!(sol_after.bid.unwrap().price <= sol_b0 + 0.01, "SOL safe bid must not tighten");
    }

    #[test]
    fn stoikov_vol_regime_pause_warmup_guard_and_4x_25x_hysteresis() {
        let mut s = bot_for("stoikov", "BTCUSDT");
        // Seed 29 minute samples (below 30-sample warm-up guard): extreme vol spike must NOT false-trigger.
        let mut t = 1_000;
        t = warm(&mut s, 35, 0.5, t);
        for m in 0..28 {
            t += 60_000;
            s.vol_at = t - 1_000;
            s.vol_mid = 100_000.0;
            s.on_book(bk(100_005.0, 100_005.1), t);
            let _ = m;
        }
        assert!(s.vol_hist_1m.len() < VOL_MEDIAN_MIN_SAMPLES);
        s.var_s = 1000.0; // huge spike
        s.vol_at = t;
        s.vol_mid = 100_000.0;
        s.on_book(bk(100_000.0, 100_000.1), t + 1_000);
        assert!(!s.vol_paused, "must not false-trigger before 30-sample warm-up");

        // Now build a clean 35-sample history at ~10 bp/min median.
        let mut s = bot_for("stoikov", "BTCUSDT");
        s.vol_n = 100;
        let base_t = 10_000_000;
        for i in 0..35 {
            s.vol_hist_1m.push_back((base_t + i * 60_000, 10.0));
        }
        s.vol_hist_last_at = base_t + 34 * 60_000;
        // Inject 45 bp/min (> 4.0x median = 40 bp): enters pause.
        s.var_s = (45.0_f64 * 45.0) / 60.0;
        s.vol_at = s.vol_hist_last_at + 1_000;
        s.vol_mid = 100_000.0;
        s.pos = 0.01; // $1,000 long
        s.on_book(bk(100_000.0, 100_000.1), s.vol_at + 1_000);
        assert!(s.vol_paused, "should enter vol pause above 4x median");
        assert!(s.bid.is_none(), "paused long bot must be reduce-only (no bid)");
        assert!(s.ask.is_some(), "paused long bot keeps exit ask open");

        // Drop vol to 30 bp/min (3.0x median, between 2.5x and 4.0x): hysteresis keeps it paused!
        s.var_s = (30.0_f64 * 30.0) / 60.0;
        s.vol_at += 2_000;
        s.on_book(bk(100_000.0, 100_000.1), s.vol_at + 1_000);
        assert!(s.vol_paused, "hysteresis must keep paused at 3.0x median");

        // Drop vol to 20 bp/min (< 2.5x median = 25 bp): clears pause and resumes two-sided quoting!
        s.var_s = (20.0_f64 * 20.0) / 60.0;
        s.vol_at += 2_000;
        s.on_book(bk(100_000.0, 100_000.1), s.vol_at + 1_000);
        assert!(!s.vol_paused, "should clear pause below 2.5x median");
        assert!(s.bid.is_some() && s.ask.is_some());
    }

    #[test]
    fn staged_unwind_state_machine_and_hwm_kill() {
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), 10_000.0, 0.0);
        let day1 = 10 * DAY_MS + 3_600_000;
        let book = bk(100_000.0, 100_000.2);
        for sym in ["BTCUSDT", "ETHUSDT", "SOLUSDT"] {
            eng.on_book(sym, if sym == "BTCUSDT" { book } else { bk(1_000.0, 1_000.02) }, day1);
        }
        eng.eval_risk(day1);
        assert_eq!(eng.risk["fixed"].state, RiskState::Normal);

        // Give `fixed` BTC a $1,000 long position (0.01 BTC) and -$210 loss (-2.1% > Soft -2%): SoftThrottle.
        {
            let fb = eng.bots.iter_mut().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
            fb.pos = 0.01;
            fb.cash = -1_000.0 - 210.0;
        }
        let (fills, _) = eng.eval_risk(day1 + 1_000);
        assert!(fills.is_empty());
        assert_eq!(eng.risk["fixed"].state, RiskState::SoftThrottle);
        eng.on_book("BTCUSDT", book, day1 + 2_000);
        let fb = eng.bots.iter().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
        // SoftThrottle widens fixed base spread 1.5x (10 -> 15 bp); with 67% long inventory,
        // asymmetric retreat pushes bid to 25 bp while ask holds 6 bp floor -> 15.5 bp effective half.
        assert!(fb.half_bps >= 14.9 && fb.half_bps <= 16.0, "SoftThrottle widens fixed spread >= 15 bp, got {}", fb.half_bps);

        // Push daily loss to -$410 (-4.1% > Hard -4%): enters UnwindPassive with reduce-only BBO ask.
        {
            let fb = eng.bots.iter_mut().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
            fb.cash = -1_000.0 - 410.0;
        }
        eng.eval_risk(day1 + 5_000);
        assert_eq!(eng.risk["fixed"].state, RiskState::UnwindPassive);
        eng.on_book("BTCUSDT", book, day1 + 6_000);
        let fb = eng.bots.iter().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
        assert!(fb.bid.is_none(), "UnwindPassive cancels risk-increasing bid");
        assert_eq!(fb.ask.unwrap().price, book.ask, "UnwindPassive posts reduce-only passive ask at BBO");

        // Advance 120s without fill -> transitions to UnwindTwap and executes 5 slices every 30s at TAKER_FEE.
        let mut total_twap_fills = 0;
        let t_twap = day1 + 5_000 + 120_000;
        for slice in 0..5 {
            let (f, _) = eng.eval_risk(t_twap + slice * 30_000);
            assert_eq!(f.len(), 1, "slice {slice} should emit 1 TWAP unwind fill");
            assert_eq!(f[0].kind, "unwind_twap");
            assert!((f[0].fee - f[0].qty * f[0].price * TAKER_FEE).abs() < 1e-9, "TWAP pays 5 bp taker fee");
            assert_eq!(f[0].price, book.bid, "selling TWAP crosses bid");
            total_twap_fills += 1;
        }
        assert_eq!(total_twap_fills, 5);
        assert_eq!(eng.risk["fixed"].state, RiskState::Halted, "once flat, TWAP settles into Halted");
        let fb = eng.bots.iter().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
        assert!(fb.pos.abs() < 1e-9, "position fully flattened after 5 TWAP slices");

        // Next UTC day clears daily Halted -> Normal.
        let day2 = 11 * DAY_MS + 1_000;
        eng.eval_risk(day2);
        assert_eq!(eng.risk["fixed"].state, RiskState::Normal);

        // Test Emergency IOC (-5% on `flow` = -$500) + HWM Kill (-7% on `flow` = -$700).
        {
            let fl = eng.bots.iter_mut().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
            fl.pos = -0.02; // $2,000 short
            fl.cash = 2_000.0 - 520.0; // -$520 today (> 5% Emergency on flow)
        }
        let (ef, _) = eng.eval_risk(day2 + 1_000);
        assert_eq!(ef.len(), 1);
        assert_eq!(ef[0].kind, "unwind_ioc");
        assert!(ef[0].buy && ef[0].price == book.ask, "covering short IOC crosses ask");
        assert!((ef[0].fee - ef[0].qty * ef[0].price * TAKER_FEE).abs() < 1e-9);
        assert_eq!(eng.risk["flow"].state, RiskState::Halted);

        // Next UTC day `flow` resets, then suffers HWM drawdown >= -$700 (-7% of $10k) -> HwmKilled persists across UTC midnight!
        let day3 = 12 * DAY_MS + 1_000;
        eng.eval_risk(day3);
        assert_eq!(eng.risk["flow"].state, RiskState::Normal);
        {
            let fl = eng.bots.iter_mut().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
            fl.pos = 0.01;
            fl.cash -= 1_000.0 + 300.0; // total equity now ~-$820 below HWM $0 -> breaches -$700 HWM kill
        }
        let (kf, persists) = eng.eval_risk(day3 + 1_000);
        assert_eq!(kf.len(), 1, "HWM kill must immediately IOC-unwind open inventory");
        assert_eq!(kf[0].kind, "unwind_ioc");
        assert_eq!(eng.risk["flow"].state, RiskState::HwmKilled);
        assert!(persists.iter().any(|p| p.strategy == "flow" && p.hwm_killed_at.is_some()));

        // Crossing UTC midnight must NOT revive an HwmKilled strategy.
        let day4 = 13 * DAY_MS + 1_000;
        eng.eval_risk(day4);
        assert_eq!(eng.risk["flow"].state, RiskState::HwmKilled);
    }

    #[test]
    fn flow_passive_unwind_transitions_after_60s_into_4x20s_twap_and_passive_fill_can_settle_early() {
        // 1. Flow passive timeout = 60s -> 4x20s TWAP.
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), 10_000.0, 0.0);
        let day1 = 20 * DAY_MS + 3_600_000;
        let book = bk(100_000.0, 100_000.2);
        eng.on_book("BTCUSDT", book, day1);
        eng.on_book("ETHUSDT", bk(2_000.0, 2_000.02), day1);
        eng.on_book("SOLUSDT", bk(100.0, 100.02), day1);
        eng.eval_risk(day1);
        {
            let fl = eng.bots.iter_mut().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
            fl.pos = 0.01; // $1,000 long
            fl.cash = -1_000.0 - 360.0; // -3.6% > flow Hard -3.5%
        }
        eng.eval_risk(day1 + 1_000);
        assert_eq!(eng.risk["flow"].state, RiskState::UnwindPassive);
        // At +59s still UnwindPassive; at +60s transitions to UnwindTwap and executes 4 slices at 20s intervals.
        eng.eval_risk(day1 + 60_000);
        assert_eq!(eng.risk["flow"].state, RiskState::UnwindPassive);
        let t_twap = day1 + 61_000;
        for slice in 0..4 {
            let (f, _) = eng.eval_risk(t_twap + slice * 20_000);
            assert_eq!(f.len(), 1, "flow TWAP slice {slice}");
            assert_eq!(f[0].kind, "unwind_twap");
        }
        assert_eq!(eng.risk["flow"].state, RiskState::Halted);

        // 2. Passive reduce-only fill during UnwindPassive settles straight into Halted with maker 2 bp fee.
        let mut eng2 = Engine::new(default_bots().into_iter().map(Bot::new).collect(), 10_000.0, 0.0);
        eng2.on_book("BTCUSDT", book, day1);
        eng2.on_book("ETHUSDT", bk(2_000.0, 2_000.02), day1);
        eng2.on_book("SOLUSDT", bk(100.0, 100.02), day1);
        eng2.eval_risk(day1);
        {
            let fb = eng2.bots.iter_mut().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
            fb.pos = 0.01;
            fb.cash = -1_000.0 - 410.0;
        }
        eng2.eval_risk(day1 + 1_000);
        assert_eq!(eng2.risk["fixed"].state, RiskState::UnwindPassive);
        eng2.on_book("BTCUSDT", book, day1 + 1_500);
        let pf = eng2.on_trade("BTCUSDT", book.ask + 1.0, 1.0, true, day1 + 2_000);
        let fixed_fill = pf.iter().find(|f| f.strategy == "fixed").expect("passive unwind fill");
        assert_eq!(fixed_fill.kind, "unwind_passive");
        assert!((fixed_fill.fee - fixed_fill.qty * fixed_fill.price * MAKER_FEE).abs() < 1e-9);
        eng2.eval_risk(day1 + 2_100);
        assert_eq!(eng2.risk["fixed"].state, RiskState::Halted);
    }

    #[test]
    fn stoikov_cross_coin_reservation_skew_shifts_flat_coin_quotes() {
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        for i in 0..40 {
            let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            let bm = 100_000.0 * (1.0 + sign * 1.0 / 1e4);
            let sm = 100.0 * (1.0 + sign * 1.0 / 1e4);
            eng.on_book("BTCUSDT", bk(bm - 0.05, bm + 0.05), 1_000 + i * 1_000);
            eng.on_book("SOLUSDT", bk(sm - 0.01, sm + 0.01), 1_000 + i * 1_000);
        }
        let sol_bk = bk(100.0, 100.02);
        eng.on_book("SOLUSDT", sol_bk, 50_000);
        let base_sol_ask = eng
            .bots
            .iter()
            .find(|b| b.p.strategy == "stoikov" && b.p.symbol == "SOLUSDT")
            .unwrap()
            .ask
            .unwrap()
            .price;

        // Load BTC +$3,500 long on stoikov while SOL stays flat -> cross-coin skew lowers flat SOL ask to shed delta.
        {
            let sb = eng.bots.iter_mut().find(|b| b.p.strategy == "stoikov" && b.p.symbol == "BTCUSDT").unwrap();
            sb.pos = 3_500.0 / 100_000.0;
        }
        eng.on_book("SOLUSDT", sol_bk, 55_000);
        let skewed_sol = eng.bots.iter().find(|b| b.p.strategy == "stoikov" && b.p.symbol == "SOLUSDT").unwrap();
        let skewed_ask = skewed_sol.ask.unwrap().price;
        assert!(skewed_ask < base_sol_ask, "cross-coin beta skew should lower flat SOL ask: {skewed_ask} < {base_sol_ask}");
        let dist_bp = (skewed_ask - sol_bk.mid()) / sol_bk.mid() * 1e4;
        assert!(dist_bp >= 8.0 - 1e-6, "cross-coin skew must still obey SOL 8 bp half_floor, got {dist_bp:.2}");
    }

    #[test]
    fn dual_vip0_and_zero_fee_pnl_math_holds_across_days() {
        let mut b = bot_for("fixed", "BTCUSDT");
        let day1 = 10 * DAY_MS + 1_000;
        b.roll_day(day1);
        b.on_book(bk(100_000.0, 100_000.1), day1);
        let (bid, ask) = (b.bid.unwrap().price, b.ask.unwrap().price);
        b.on_trade(bid - 1.0, 0.005, false, day1 + 1_000).unwrap();
        b.on_trade(ask + 1.0, 0.005, true, day1 + 1_000).unwrap();

        let risk = StrategyRisk::default();
        let v = b.json(day1 + 1_000, &risk);
        let pnl = v["pnl"].as_f64().unwrap();
        let zf = v["zeroFeePnl"].as_f64().unwrap();
        let fees = v["fees"].as_f64().unwrap();
        let edge = v["edge"].as_f64().unwrap();
        let inv = v["inventoryPnl"].as_f64().unwrap();
        assert!((zf - (pnl + fees)).abs() < 1e-9);
        assert!((zf - (edge + inv)).abs() < 1e-9);
        assert!((v["dayZeroFeePnl"].as_f64().unwrap() - (v["dayPnl"].as_f64().unwrap() + fees)).abs() < 1e-9);
        assert!(pnl > 0.0 && zf > pnl, "10 bp round-trip beats 2 bp maker fee");

        // Roll to UTC day 2 and execute a 1-leg taker unwind -> dayZeroFeePnl tracks only day 2 fees.
        let day2 = 11 * DAY_MS + 1_000;
        b.roll_day(day2);
        b.on_book(bk(100_000.0, 100_000.1), day2);
        let bid2 = b.bid.unwrap().price;
        let f2 = b.on_trade(bid2 - 1.0, 0.005, false, day2 + 1_000).unwrap();
        let v2 = b.json(day2 + 1_000, &risk);
        assert!((v2["dayZeroFeePnl"].as_f64().unwrap() - (v2["dayPnl"].as_f64().unwrap() + f2.fee)).abs() < 1e-9);
    }

    #[test]
    fn fills_only_through_the_price_and_after_latency() {
        let mut b = bot();
        b.on_book(bk(100_000.0, 100_000.1), 0);
        let bid = b.bid.unwrap().price;
        assert!(b.on_trade(bid - 1.0, 1.0, false, 10).is_none());
        assert!(b.on_trade(bid, 1.0, false, 1_000).is_none());
        assert!(b.on_trade(bid - 1.0, 1.0, true, 1_000).is_none());
        let f = b.on_trade(bid - 1.0, 0.004, false, 1_000).unwrap();
        assert!(f.buy && f.price == bid && (f.qty - 0.004).abs() < 1e-12 && f.kind == "maker");
        assert!((f.fee - 0.004 * bid * MAKER_FEE).abs() < 1e-9);
        assert!(f.edge > 0.0);
    }

    #[test]
    fn quotes_rest_until_refresh_and_cancelled_quote_can_fill_during_latency() {
        let mut b = bot();
        b.on_book(bk(100_000.0, 100_000.1), 0);
        let first = b.bid.unwrap().price;
        // 3 bp later, 250 ms on: rests (refresh is 500 ms, 3 bp is under 0.45 * 10 bp adverse trigger,
        // and remaining ask margin is 7 bp >= 0.65 * 6 bp floor).
        b.on_book(bk(100_030.0, 100_030.1), 250);
        assert_eq!(b.bid.unwrap().price, first);
        // After 500 ms it refreshes; the old one can still fill during 150 ms cancel latency.
        b.on_book(bk(100_030.0, 100_030.1), 600);
        assert!(b.bid.unwrap().price > first);
        let f = b.on_trade(first - 1.0, 1.0, false, 650).unwrap();
        assert_eq!(f.price, first);
    }

    #[test]
    fn markouts_come_due_at_1_10_and_60_seconds() {
        let mut b = bot();
        let book = bk(100_000.0, 100_000.1);
        b.on_book(book, 0);
        let bid = b.bid.unwrap().price;
        b.on_trade(bid - 1.0, 1.0, false, 1_000).unwrap();
        assert!(b.on_book(book, 1_500).is_empty());
        let due = b.on_book(book, 2_000);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].1, 0);
        assert!(due[0].2 > 0.0);
        assert_eq!(b.on_book(book, 61_000).len(), 2);
        assert!(b.on_book(book, 100_000).is_empty());
    }

    #[test]
    fn reads_binance_book_ticker_and_microprice() {
        let t = r#"{"e":"bookTicker","u":1,"s":"BTCUSDT","b":"84000.10","B":"3.1","a":"84000.20","A":"1.2","T":1,"E":1}"#;
        assert_eq!(book_ticker(t), Some(("BTCUSDT".into(), Book { bid: 84_000.1, ask: 84_000.2, bid_qty: 3.1, ask_qty: 1.2 })));
        assert_eq!(book_ticker(r#"{"e":"aggTrade","s":"BTCUSDT"}"#), None);
        let b = Book { bid: 100.0, ask: 101.0, bid_qty: 9.0, ask_qty: 1.0 };
        assert!(b.micro() > b.mid());
    }

    #[test]
    fn explicit_daily_loss_override_caps_hard_limit_without_loosening_equity_ladder() {
        let cfg = strategy_config("fixed"); // 4% of $10k = $400
        // Legacy $5,000 override never loosens the $400 equity ladder.
        let l_legacy = resolve_limits(cfg, 10_000.0, 5_000.0);
        assert!((l_legacy.hard_daily_usd - 400.0).abs() < 1e-9);
        // Tighter $250 override is honored and keeps Soft < Hard < Emergency.
        let l_tight = resolve_limits(cfg, 10_000.0, 250.0);
        assert!((l_tight.hard_daily_usd - 250.0).abs() < 1e-9);
        assert!((l_tight.soft_daily_usd - 125.0).abs() < 1e-9);
        assert!((l_tight.emerg_daily_usd - 375.0).abs() < 1e-9);
    }

    #[test]
    fn merges_per_coin_inventory_series_chronologically() {
        let btc = vec![(100, 1_000.0), (300, -500.0)];
        let eth = vec![(200, 2_000.0)];
        let merged = merge_strategy_inventory(&[&btc, &eth], 400, 1_500.0, 2_500.0);
        assert_eq!(
            merged,
            vec![
                json!([100, 1_000.0, 1_000.0]),
                json!([200, 3_000.0, 3_000.0]),
                json!([300, 1_500.0, 2_500.0]),
                json!([400, 1_500.0, 2_500.0]),
            ]
        );
    }

    #[test]
    fn breakeven_fee_bps_and_vw_edge_bps_math() {
        assert_eq!(breakeven_fee_bps(10.0, 0.0), 0.0);
        assert_eq!(breakeven_fee_bps(10.0, -100.0), 0.0);
        assert_eq!(breakeven_fee_bps(f64::NAN, 10_000.0), 0.0);
        assert!((breakeven_fee_bps(25.0, 100_000.0) - 2.5).abs() < 1e-9);
        assert!((breakeven_fee_bps(10.0, 100_000.0) - 1.0).abs() < 1e-9);
        assert!((breakeven_fee_bps(-15.0, 100_000.0) - (-1.5)).abs() < 1e-9);

        assert_eq!(vw_edge_bps(50.0, 0.0), 0.0);
        assert!((vw_edge_bps(120.0, 100_000.0) - 12.0).abs() < 1e-9);

        // Verify Bot::json exposes matching breakevenFeeBps & vwEdgeBps on live fills.
        let mut b = bot_for("fixed", "BTCUSDT");
        let day1 = 10 * DAY_MS + 1_000;
        b.roll_day(day1);
        b.on_book(bk(100_000.0, 100_000.1), day1);
        let (bid, ask) = (b.bid.unwrap().price, b.ask.unwrap().price);
        b.on_trade(bid - 1.0, 0.005, false, day1 + 1_000).unwrap();
        b.on_trade(ask + 1.0, 0.005, true, day1 + 1_000).unwrap();
        let v = b.json(day1 + 1_000, &StrategyRisk::default());
        let vol = v["volumeUsd"].as_f64().unwrap();
        let zf = v["zeroFeePnl"].as_f64().unwrap();
        let edge = v["edge"].as_f64().unwrap();
        assert!(vol > 0.0);
        assert!((v["breakevenFeeBps"].as_f64().unwrap() - zf / vol * 1e4).abs() < 1e-9);
        assert!((v["vwEdgeBps"].as_f64().unwrap() - edge / vol * 1e4).abs() < 1e-9);
        assert!(v["breakevenFeeBps"].as_f64().unwrap() >= 2.0, "10 bp round-trip clears VIP-0 2 bp fee");
    }

    #[test]
    fn mm_risk_state_reanchors_when_updated_at_before_epoch_ms() {
        let epoch_ms = 1_770_000_000_000_i64;
        let now = epoch_ms + 5_000;
        let today = now.div_euclid(DAY_MS);

        // 1. Pre-epoch saved row (updated_at < epoch_ms) with stale HWM & kill -> ignored and re-anchored cleanly.
        let mut stale = StrategyRisk {
            state: RiskState::HwmKilled,
            hwm_equity: 900.0,
            hwm_killed_at: Some(epoch_ms - 60_000),
            kill_pending: true,
            ..Default::default()
        };
        restore_strategy_risk(&mut stale, Some((900.0, Some(epoch_ms - 60_000), epoch_ms - 1)), 0.0, today, now, epoch_ms);
        assert_eq!(stale.state, RiskState::Normal);
        assert_eq!(stale.hwm_equity, 0.0);
        assert!(stale.hwm_initialized);
        assert_eq!(stale.hwm_killed_at, None);
        assert!(!stale.kill_pending);
        assert!(stale.dirty, "re-anchored clean epoch must persist fresh risk row");

        // 2. Post-epoch saved row (updated_at >= epoch_ms) -> honored (including HwmKilled).
        let mut killed = StrategyRisk::default();
        restore_strategy_risk(&mut killed, Some((250.0, Some(epoch_ms + 1_000), epoch_ms + 1_000)), -600.0, today, now, epoch_ms);
        assert_eq!(killed.state, RiskState::HwmKilled);
        assert_eq!(killed.hwm_equity, 250.0);
        assert_eq!(killed.hwm_killed_at, Some(epoch_ms + 1_000));
        assert_eq!(killed.state_since, epoch_ms + 1_000);
        assert!(!killed.dirty);

        // 3. Post-epoch healthy row at exact boundary (updated_at == epoch_ms) -> honored.
        let mut active = StrategyRisk::default();
        restore_strategy_risk(&mut active, Some((120.0, None, epoch_ms)), 80.0, today, now, epoch_ms);
        assert_eq!(active.state, RiskState::Normal);
        assert_eq!(active.hwm_equity, 120.0);
        assert_eq!(active.hwm_killed_at, None);
        assert!(!active.dirty);

        // 4. End-to-end Engine::eval_risk after clean-slate re-anchor persists fresh HWM=0 and stays Normal.
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        for &s in &STRATEGIES {
            let entry = eng.risk.entry(s).or_default();
            restore_strategy_risk(entry, Some((500.0, Some(epoch_ms - 10_000), epoch_ms - 10)), 0.0, today, now, epoch_ms);
        }
        let (fills, persists) = eng.eval_risk(now);
        assert!(fills.is_empty());
        assert_eq!(persists.len(), STRATEGIES.len());
        for p in &persists {
            assert_eq!(p.hwm_equity, 0.0);
            assert_eq!(p.hwm_killed_at, None);
            assert_eq!(p.updated_at, now);
            assert_eq!(eng.risk[p.strategy].state, RiskState::Normal);
        }
    }

    #[test]
    fn effective_since_clamps_window_to_epoch_ms() {
        let epoch_ms = 1_770_000_000_000_i64;
        assert_eq!(effective_since(epoch_ms - 86_400_000, 0), epoch_ms - 86_400_000);
        assert_eq!(effective_since(epoch_ms - 86_400_000, epoch_ms), epoch_ms);
        assert_eq!(effective_since(epoch_ms, epoch_ms), epoch_ms);
        assert_eq!(effective_since(epoch_ms + 3_600_000, epoch_ms), epoch_ms + 3_600_000);
    }

    #[test]
    fn adverse_drift_forces_immediate_requote_before_mid_reaches_resting_quote() {
        assert_eq!(DEFAULT_REFRESH_MS, 500);
        let mut b = bot_for("fixed", "BTCUSDT");
        // Place quotes around mid = 100,000.0 (fixed BTC half_spread = 10 bp => bid at 99,900.0, floor = 6 bp).
        b.on_book(bk(99_999.9, 100_000.1), 10_000);
        let bid0 = b.bid.unwrap().price;
        assert!((bid0 - 99_900.0).abs() < 1.0, "initial bid {bid0}");
        let req0 = b.requotes;

        // 100ms later (well inside refresh_ms=500ms!), mid drops 6.5 bp toward our bid -> remaining margin 3.5 bp < 0.65 * 6 bp (3.9 bp).
        // Must cancel/requote IMMEDIATELY so sweepers cannot fill us at negative edge!
        b.on_book(bk(99_934.9, 99_935.1), 10_100);
        assert!(b.requotes > req0, "adverse drift within refresh window must immediately retreat bid");
        assert!(b.bid.unwrap().price < bid0 - 50.0, "retreated bid must restore full 10 bp margin");
    }

    #[test]
    fn flow_model_defends_endangered_side_without_tightening_into_micro_bursts() {
        let mut f = bot_for("flow", "ETHUSDT");
        let t = warm(&mut f, 40, 0.78, 1_000);
        let book = bk(2_000.0, 2_000.02);
        f.on_book(book, t + 5_000);
        let base_bid = f.bid.unwrap().price;
        let base_ask = f.ask.unwrap().price;

        // Strong positive buying burst: ask MUST widen defensively, while bid MUST NOT tighten above base_bid.
        for i in 0..30 {
            f.add_flow(50_000.0, t + 6_000 + i * 50);
        }
        f.on_book(book, t + 8_000);
        assert!(f.ask.unwrap().price > base_ask, "flow must widen endangered ask");
        assert!(f.bid.unwrap().price <= base_bid + 0.01, "flow must NOT tighten bid into micro-top: {} vs {}", f.bid.unwrap().price, base_bid);
    }

    #[test]
    fn inventory_skew_retreats_accumulating_side_even_when_half_equals_floor() {
        // When h == floor (6 bp), long inventory (raw_shift = +4 bp) must keep ask at 6 bp
        // and retreat bid to 10 bp instead of throwing away the skew.
        let (bd, ad) = asymmetric_skew_distances(6.0, 6.0, 4.0, false);
        assert!((bd - 10.0).abs() < 1e-9);
        assert!((ad - 6.0).abs() < 1e-9);

        // Short inventory (raw_shift = -5 bp) keeps bid at 6 bp and retreats ask to 11 bp.
        let (bd_s, ad_s) = asymmetric_skew_distances(6.0, 6.0, -5.0, false);
        assert!((bd_s - 6.0).abs() < 1e-9);
        assert!((ad_s - 11.0).abs() < 1e-9);

        // Live stoikov bot holding 50% long inventory in a calm market (h ≈ floor) retreats bid > ask.
        let mut s = bot_for("stoikov", "BTCUSDT");
        let t = warm(&mut s, 40, 0.5, 1_000);
        let book = bk(100_000.0, 100_000.1);
        s.pos = 0.0125; // +$1,250 long (~50% of $2,500 cap)
        s.on_book(book, t + 5_000);
        let mid = book.mid();
        let bid_dist_bp = (mid - s.bid.unwrap().price) / mid * 1e4;
        let ask_dist_bp = (s.ask.unwrap().price - mid) / mid * 1e4;
        assert!(ask_dist_bp >= 6.0 - 0.05, "ask must honor floor: {ask_dist_bp}");
        assert!(bid_dist_bp > ask_dist_bp + 1.5, "long stoikov must retreat bid: bid={bid_dist_bp:.2}bp vs ask={ask_dist_bp:.2}bp");
    }

    #[test]
    fn phase0_flow_bugs_1_to_5_fixed_min_skew_port_skew_no_exit_clobber_vol_pause_and_no_bounce_jam() {
        // Bugs #1 & #2: Flow now applies min_inv_skew (0.55*inv*h) and cross-coin port_skew just like Stoikov.
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        for i in 0..40 {
            let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            let bm = 100_000.0 * (1.0 + sign * 0.5 / 1e4);
            let sm = 100.0 * (1.0 + sign * 1.0 / 1e4);
            eng.on_book("BTCUSDT", bk(bm - 0.05, bm + 0.05), 1_000 + i * 1_000);
            eng.on_book("SOLUSDT", bk(sm - 0.01, sm + 0.01), 1_000 + i * 1_000);
        }
        let btc_bk = bk(100_000.0, 100_000.1);
        let sol_bk = bk(100.0, 100.02);
        eng.on_book("BTCUSDT", btc_bk, 50_000);
        eng.on_book("SOLUSDT", sol_bk, 50_000);
        let base_sol_ask = eng
            .bots
            .iter()
            .find(|b| b.p.strategy == "flow" && b.p.symbol == "SOLUSDT")
            .unwrap()
            .ask
            .unwrap()
            .price;

        // Load BTC 75% long on `flow`: BTC bid retreats via min_inv_skew even in calm vol, and
        // flat SOL ask lowers via cross-coin port_skew (> requote_bps = 2 bp).
        {
            let fb = eng.bots.iter_mut().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
            let (_, cap) = fb.effective_sizing();
            fb.pos = (0.75 * cap) / 100_000.05;
        }
        eng.on_book("BTCUSDT", btc_bk, 55_000);
        eng.on_book("SOLUSDT", sol_bk, 55_000);
        let fb = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
        let bid_d = (btc_bk.mid() - fb.bid.unwrap().price) / btc_bk.mid() * 1e4;
        let ask_d = (fb.ask.unwrap().price - btc_bk.mid()) / btc_bk.mid() * 1e4;
        assert!(bid_d > ask_d + 2.0, "Bug #1: long flow must retreat bid via min_inv_skew: bid={bid_d:.2} vs ask={ask_d:.2}");
        let sol_after = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "SOLUSDT").unwrap();
        assert!(
            sol_after.ask.unwrap().price < base_sol_ask,
            "Bug #2: flow must apply cross-coin port_skew to lower flat SOL ask: {} < {}",
            sol_after.ask.unwrap().price,
            base_sol_ask
        );

        // Bug #3: Opposing tiny flow (`f < 0`) must NOT clobber a long bot's reducing ask back up to `h`.
        let mut f = bot_for("flow", "BTCUSDT");
        let t = warm(&mut f, 40, 1.0, 1_000); // h > floor (~12-16 bp)
        f.on_book(btc_bk, t + 5_000);
        let (_, cap) = f.effective_sizing();
        f.pos = (0.75 * cap) / 100_000.05; // heavy long -> reducing ask should sit near floor, well below h
        f.on_book(btc_bk, t + 6_000);
        let ask_before_tick = f.ask.unwrap().price;
        let ask_d_before = (ask_before_tick - btc_bk.mid()) / btc_bk.mid() * 1e4;
        f.add_flow(-500.0, t + 6_500); // tiny negative flow tick
        f.on_book(btc_bk, t + 7_000);
        let ask_d_after = (f.ask.unwrap().price - btc_bk.mid()) / btc_bk.mid() * 1e4;
        assert!(
            (ask_d_after - ask_d_before).abs() < 0.5,
            "Bug #3: tiny opposing flow must not clobber reducing ask: before={ask_d_before:.2}bp after={ask_d_after:.2}bp"
        );

        // Bug #5: When heavily long (75% cap) and buyers bounce (`f > 0`) + conflicted whale fires,
        // reducing ask must be damped (`red_damp = 0.25`, conflict exempted) instead of jamming wide!
        let mut f_long = bot_for("flow", "BTCUSDT");
        let mut f_flat = bot_for("flow", "BTCUSDT");
        let t2 = warm(&mut f_long, 40, 1.0, 1_000);
        warm(&mut f_flat, 40, 1.0, 1_000);
        let (_, cap2) = f_long.effective_sizing();
        f_long.pos = (0.75 * cap2) / 100_000.05;
        for b in [&mut f_long, &mut f_flat] {
            for i in 0..20 {
                b.add_flow(40_000.0, t2 + 5_000 + i * 50);
            }
            b.on_whale("conflicted", 3, t2 + 6_000);
            b.on_book(btc_bk, t2 + 6_500);
        }
        let long_ask_d = (f_long.ask.unwrap().price - btc_bk.mid()) / btc_bk.mid() * 1e4;
        let flat_ask_d = (f_flat.ask.unwrap().price - btc_bk.mid()) / btc_bk.mid() * 1e4;
        assert!(
            long_ask_d < flat_ask_d * 0.55,
            "Bug #5: heavily long reducing ask must not be jammed by bounce/conflict: long={long_ask_d:.2}bp vs flat={flat_ask_d:.2}bp"
        );

        // Bug #4: Flow now enters 4x/2.5x vol-regime pause just like Stoikov!
        let mut fv = bot_for("flow", "BTCUSDT");
        fv.vol_n = 100;
        let base_t = 20_000_000;
        for i in 0..35 {
            fv.vol_hist_1m.push_back((base_t + i * 60_000, 10.0));
        }
        fv.vol_hist_last_at = base_t + 34 * 60_000;
        fv.var_s = (45.0_f64 * 45.0) / 60.0;
        fv.vol_at = fv.vol_hist_last_at + 1_000;
        fv.vol_mid = 100_000.0;
        fv.pos = 0.01;
        fv.on_book(btc_bk, fv.vol_at + 1_000);
        assert!(fv.vol_paused, "Bug #4: flow must enter 4x vol-regime pause");
        assert!(fv.bid.is_none() && fv.ask.is_some(), "Bug #4: paused long flow must be reduce-only");
    }

    #[test]
    fn phase0_paper9a_alpha_vs_beta_decomposition_and_paper4_8h_funding_settlement() {
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        let t0 = 1_797_000_000_000_i64;
        let book0 = bk(100_000.0, 100_000.1);
        eng.on_book("BTCUSDT", book0, t0);
        let bid0 = eng.bots.iter().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap().bid.unwrap().price;

        // Fill `fixed` BTC buy at bid0 (0.005 BTC = ~$500).
        let fills = eng.on_trade("BTCUSDT", bid0 - 1.0, 0.005, false, t0 + 1_000);
        assert!(fills.iter().any(|f| f.strategy == "fixed"));

        // 60s later mid moves UP +20 bp to 100,200 -> 60s markout matures positively.
        eng.on_book("BTCUSDT", bk(100_200.0, 100_200.1), t0 + 61_000);
        // 5 minutes later mid rallies another +100 bp to 101,200 (pure >60s directional inventory beta!).
        eng.on_book("BTCUSDT", bk(101_200.0, 101_200.1), t0 + 360_000);

        // First @markPrice@1s establishes next_funding_ms = t0 + 400_000 at rate = +0.0001 (+1 bp).
        let settle_at = t0 + 400_000;
        assert!(eng.on_mark_price("BTCUSDT", 101_200.0, 0.0001, settle_at, t0 + 390_000).is_empty());

        // Settlement rollover: next_funding_ms advances by 8h -> long pays `0.005 * 101_200 * 0.0001 = $0.0506`.
        let evs = eng.on_mark_price("BTCUSDT", 101_205.0, 0.0001, settle_at + 8 * 3_600_000, settle_at + 500);
        let fev = evs.iter().find(|e| e.strategy == "fixed" && e.symbol == "BTCUSDT").expect("funding settled");
        assert!((fev.payment_usd - (-0.005 * 101_200.0 * 0.0001)).abs() < 1e-9, "long pays positive funding");
        assert_eq!(fev.id, format!("fixed:BTCUSDT:{settle_at}"));

        // Duplicate tick after settlement must NOT double-charge.
        assert!(eng.on_mark_price("BTCUSDT", 101_210.0, 0.0001, settle_at + 8 * 3_600_000, settle_at + 1_500).is_empty());

        // Exact Paper 9a identity: `pnl == alpha60sPnl + inventoryBetaPnl + fundingPnl`.
        let fb = eng.bots.iter().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
        let v = fb.json(settle_at + 1_500, &StrategyRisk::default());
        let pnl = v["pnl"].as_f64().unwrap();
        let a60 = v["alpha60sPnl"].as_f64().unwrap();
        let beta = v["inventoryBetaPnl"].as_f64().unwrap();
        let fund = v["fundingPnl"].as_f64().unwrap();
        assert!((pnl - (a60 + beta + fund)).abs() < 1e-9, "pnl={pnl} != a60({a60})+beta({beta})+fund({fund})");
        assert!(a60 > 0.0 && beta > 4.0 && fund < 0.0, "positive 60s alpha, +$5 beta rally, negative long funding");

        // Verify markPriceUpdate frame parser.
        let parsed = mark_price_update(
            r#"{"e":"markPriceUpdate","E":1,"s":"ETHUSDT","p":"2500.50","r":"-0.0002","T":1792569600000}"#,
        );
        assert_eq!(parsed, Some(("ETHUSDT".to_string(), 2500.5, -0.0002, 1_792_569_600_000)));
    }

    #[test]
    fn phase1_cross_venue_hawkes_guard_pulls_flow_endangered_side_never_blocks_exit_and_tags_ab() {
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        let guard = CrossVenueHawkes::new(crate::mm_guard::HawkesConfig::default());
        let mut t = 1_000;
        for i in 0..40 {
            let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            let bm = 100_000.0 * (1.0 + sign * 1.0 / 1e4);
            let em = 2_000.0 * (1.0 + sign * 1.0 / 1e4);
            eng.on_book("BTCUSDT", bk(bm - 0.05, bm + 0.05), t + i * 1_000);
            eng.on_book("ETHUSDT", bk(em - 0.01, em + 0.01), t + i * 1_000);
        }
        t += 50_000;
        let btc_bk = bk(100_000.0, 100_000.1);
        let eth_bk = bk(2_000.0, 2_000.02);
        eng.on_book("BTCUSDT", btc_bk, t);
        eng.on_book("ETHUSDT", eth_bk, t);

        // OKX-perp $350k buy sweep on BTC at t + 500ms -> transitions BTC, ETH, SOL ask_exposed!
        let trs = guard.on_raw_trade(Venue::OkxPerp, "BTCUSDT", 350_000.0, true, t + 420, t + 500);
        assert_eq!(trs.len(), 3);
        for tr in trs {
            eng.on_guard_exposure(tr.symbol, tr.exposure, tr.at);
        }

        // Guarded `flow` immediately pulls ASK on BTC AND ETH (via contagion) while keeping BID open;
        // unguarded `fixed` and `stoikov` remain open as paired control arms!
        let flow_btc = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
        let flow_eth = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "ETHUSDT").unwrap();
        let fixed_btc = eng.bots.iter().find(|b| b.p.strategy == "fixed" && b.p.symbol == "BTCUSDT").unwrap();
        assert!(flow_btc.ask.is_none() && flow_btc.bid.is_some(), "flow BTC pulls endangered ask");
        assert!(flow_eth.ask.is_none() && flow_eth.bid.is_some(), "flow ETH pulls ask via BTC contagion");
        assert!(fixed_btc.ask.is_some(), "fixed control arm remains quoted for paired A/B");

        // 200ms later (>= LATENCY_MS = 150ms), buyers sweep Binance BTC ask -> `fixed` fills and is tagged `hawkes_exposed = true`!
        let ask_px = fixed_btc.ask.unwrap().price;
        let fills = eng.on_trade_with_guard("BTCUSDT", ask_px + 5.0, 0.005, true, t + 700, Some(&guard));
        let ff = fills.iter().find(|f| f.strategy == "fixed").expect("fixed fill");
        assert!(ff.hawkes_exposed, "control fill during active guard must be tagged hawkes_exposed=true");
        // Flow's old ask was already cancelled (`dead_at = t + 650 <= t + 700`), so flow dodged the toxic sweep!
        assert!(fills.iter().all(|f| f.strategy != "flow"), "flow dodged the toxic sweep after 150ms cancel");

        // Heavy inventory exit protection: when `flow` BTC is 50% long, `ask_exposed` must NOT block reducing ask!
        {
            let fb = eng.bots.iter_mut().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
            let (_, cap) = fb.effective_sizing();
            fb.pos = (0.50 * cap) / 100_000.05;
        }
        eng.on_book("BTCUSDT", btc_bk, t + 720);
        let flow_btc_long = eng.bots.iter().find(|b| b.p.strategy == "flow" && b.p.symbol == "BTCUSDT").unwrap();
        assert!(flow_btc_long.ask.is_some(), "Hawkes guard must NEVER block heavy-inventory reducing exit ask");
    }

    #[test]
    fn phase2_glft_unifies_integer_clips_feys_cov_causal_ofi_burst_funding_and_hawkes() {
        let mut eng = Engine::new(default_bots().into_iter().map(Bot::new).collect(), DEFAULT_EQUITY_USD, 0.0);
        let (mut btc, mut eth, mut sol) = (100_000.0, 2_000.0, 100.0);
        let mut t = 1_000;
        // Warm up volatility & 3×3 Feys covariance across 45 correlated 1-second steps.
        for i in 0..45 {
            let step = if i % 2 == 0 { 0.0008 } else { -0.0007 };
            btc *= 1.0 + step;
            eth *= 1.0 + step * 1.0;
            sol *= 1.0 + step * 1.4;
            eng.on_book("BTCUSDT", bk(btc - 0.05, btc + 0.05), t);
            eng.on_book("ETHUSDT", bk(eth - 0.01, eth + 0.01), t);
            eng.on_book("SOLUSDT", bk(sol - 0.01, sol + 0.01), t);
            t += 1_000;
        }
        assert!(eng.cov.ready(), "3x3 covariance should be ready after 45 joint samples");

        let btc_bk = bk(100_000.0, 100_000.1);
        let sol_bk = bk(100.0, 100.02);
        eng.on_book("BTCUSDT", btc_bk, t);
        eng.on_book("SOLUSDT", sol_bk, t);

        let g_btc_0 = eng.bots.iter().find(|b| b.p.strategy == "glft" && b.p.symbol == "BTCUSDT").unwrap();
        let g_sol_0 = eng.bots.iter().find(|b| b.p.strategy == "glft" && b.p.symbol == "SOLUSDT").unwrap();
        let base_btc_ask = g_btc_0.ask.unwrap().price;
        let base_sol_ask = g_sol_0.ask.unwrap().price;
        assert!((btc_bk.mid() - g_btc_0.bid.unwrap().price) / btc_bk.mid() * 1e4 >= 6.0 - 1e-6);

        // 1. Causal @depth5@100ms bullish OFI lifts GLFT BTC ask (protects ask against incoming buyers!).
        let d1 = parse_depth5(r#"{"e":"depthUpdate","s":"BTCUSDT","b":[["100000.0","5"],["99999.9","3"],["99999.8","2"],["99999.7","1"],["99999.6","1"]],"a":[["100000.1","5"],["100000.2","3"],["100000.3","2"],["100000.4","1"],["100000.5","1"]]}"#).unwrap().1;
        let d2 = parse_depth5(r#"{"e":"depthUpdate","s":"BTCUSDT","b":[["100000.0","30"],["99999.9","15"],["99999.8","5"],["99999.7","2"],["99999.6","2"]],"a":[["100000.1","0.5"],["100000.2","0.5"],["100000.3","1"],["100000.4","1"],["100000.5","1"]]}"#).unwrap().1;
        eng.on_depth5("BTCUSDT", d1, t + 100);
        eng.on_depth5("BTCUSDT", d2, t + 200);
        eng.on_book("BTCUSDT", btc_bk, t + 800);
        let lifted_btc_ask = eng.bots.iter().find(|b| b.p.strategy == "glft" && b.p.symbol == "BTCUSDT").unwrap().ask.unwrap().price;
        assert!(lifted_btc_ask > base_btc_ask, "bullish causal L5 OFI must lift GLFT ask: {lifted_btc_ask} > {base_btc_ask}");

        // 2. Paper 2 Feys 3×3 covariance: loading +2 clips long on GLFT BTC lowers flat GLFT SOL ask!
        {
            let gb = eng.bots.iter_mut().find(|b| b.p.strategy == "glft" && b.p.symbol == "BTCUSDT").unwrap();
            let (q0, _) = gb.effective_sizing();
            gb.pos = (2.5 * q0) / 100_000.05;
        }
        eng.on_book("SOLUSDT", sol_bk, t + 1_500);
        let skewed_sol_ask = eng.bots.iter().find(|b| b.p.strategy == "glft" && b.p.symbol == "SOLUSDT").unwrap().ask.unwrap().price;
        assert!(skewed_sol_ask < base_sol_ask, "Feys 3x3 covariance must skew flat SOL ask down: {skewed_sol_ask} < {base_sol_ask}");

        // 3. Paper 8 State-3 zero-return burst disables OFI tightening and widens non-reducing side defensively!
        let mut t_b = t + 2_000;
        // Reset BTC flat first to see pure burst widening on both sides.
        eng.bots.iter_mut().find(|b| b.p.strategy == "glft" && b.p.symbol == "BTCUSDT").unwrap().pos = 0.0;
        eng.on_book("BTCUSDT", btc_bk, t_b);
        let pre_burst_half = eng.bots.iter().find(|b| b.p.strategy == "glft" && b.p.symbol == "BTCUSDT").unwrap().half_bps;
        for _ in 0..30 {
            t_b += 10;
            eng.on_book("BTCUSDT", btc_bk, t_b);
        }
        let post_burst = eng.bots.iter().find(|b| b.p.strategy == "glft" && b.p.symbol == "BTCUSDT").unwrap();
        assert!(post_burst.burst_active, "30 zero-return ticks in 300ms must trigger Paper 8 burst");
        assert!(post_burst.half_bps > pre_burst_half * 1.15, "Paper 8 burst must widen defensively: {} > {}", post_burst.half_bps, pre_burst_half);

        // 4. Phase 1 Hawkes guard also protects GLFT!
        let exp = SideExposure { bid_exposed: false, ask_exposed: true, from_btc_contagion: false };
        eng.on_guard_exposure("BTCUSDT", exp, t_b + 100);
        let g_pulled = eng.bots.iter().find(|b| b.p.strategy == "glft" && b.p.symbol == "BTCUSDT").unwrap();
        assert!(g_pulled.ask.is_none() && g_pulled.bid.is_some(), "Hawkes guard must pull GLFT endangered ask");
    }

    #[test]
    fn soak_scorecard_enforces_five_of_seven_days_mo60_and_lighter_fee_gate() {
        let base_day = 20_800_i64;
        let epoch_ms = base_day * DAY_MS;
        let mut rows = Vec::new();
        // `glft`: 5 passing days (>2.5bp, >=10 fills) + 1 low-fill day (ignored) -> GO!
        for d in 0..5 {
            rows.push(SoakDayAgg {
                strategy: "glft".into(),
                day_id: base_day + d,
                fills: 40,
                graded_60s: 35,
                volume_usd: 50_000.0,
                maker_graded_vol_usd: 50_000.0,
                alpha60s_gross_usd: 20.0, // +4.0 bp (> 2.5 bp)
                alpha60s_fees_usd: 10.0,
            });
        }
        rows.push(SoakDayAgg {
            strategy: "glft".into(),
            day_id: base_day + 5,
            fills: 5,
            graded_60s: 5, // below 10 min fills -> does NOT count as passing day
            volume_usd: 5_000.0,
            maker_graded_vol_usd: 5_000.0,
            alpha60s_gross_usd: 5.0,
            alpha60s_fees_usd: 1.0,
        });
        // `flow`: 2 passing days, 3 failing days -> SOAKING at day 5, NO_GO at day 7!
        for d in 0..5 {
            rows.push(SoakDayAgg {
                strategy: "flow".into(),
                day_id: base_day + d,
                fills: 25,
                graded_60s: 20,
                volume_usd: 20_000.0,
                maker_graded_vol_usd: 20_000.0,
                alpha60s_gross_usd: if d < 2 { 8.0 } else { 1.0 },
                alpha60s_fees_usd: 4.0,
            });
        }
        let fund = HashMap::from([(("glft".to_string(), base_day), 0.75)]);
        let sc_day5 = build_soak_scorecard(&rows, &fund, epoch_ms + 5 * DAY_MS, epoch_ms);
        let find = |sc: &Value, name: &str| sc["strategies"].as_array().unwrap().iter().find(|x| x["strategy"] == name).unwrap().clone();
        let gl = find(&sc_day5, "glft");
        assert_eq!(gl["passingDays"], 5);
        assert_eq!(gl["activeDays"], 5);
        assert_eq!(gl["verdict"], "GO");
        // Lighter Adv net = 105.0 gross - 255_000 * 0.00004 (10.2) = 94.8
        assert!((gl["alpha60sLighterAdv7dUsd"].as_f64().unwrap() - 94.8).abs() < 1e-6);
        assert!((gl["funding7dUsd"].as_f64().unwrap() - 0.75).abs() < 1e-6);
        assert_eq!(find(&sc_day5, "flow")["verdict"], "SOAKING");

        let sc_day7 = build_soak_scorecard(&rows, &fund, epoch_ms + 7 * DAY_MS + 1_000, epoch_ms);
        assert_eq!(find(&sc_day7, "flow")["verdict"], "NO_GO");
        assert_eq!(find(&sc_day7, "glft")["verdict"], "GO");
    }
}
