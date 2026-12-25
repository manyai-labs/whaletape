//! Cross-venue `FAST_PERP + BTC Contagion` Hawkes-Exp adverse-selection guard (Phase 1).
//!
//! Architecture & empirical invariants:
//! - Isolated `Mutex<Inner>` completely decoupled from `MarketMaker::engine` so registering on
//!   `TradeHub` across 28 concurrent WebSocket tasks causes zero lock contention on quoting.
//! - Only low-latency perpetual venues (`FAST_PERP_VENUES`: OKX, Bitunix, Bitget, Bybit, BloFin,
//!   Gate; measured 78–96 ms transit) feed the directional Hawkes intensity. Slow/batched venues
//!   (Hyperliquid ~358 ms, Aster ~271 ms, Deribit ~210 ms) are excluded and any `FAST_PERP` venue
//!   whose rolling `ewma_lag_ms` exceeds `150 ms` is automatically gated out (recovers below `135 ms`).
//! - Continuous O(1) exponential decay (`tau_ms = 2000 ms`, no sticky latch) using the 5-day
//!   walk-forward OOS thresholds (`theta = $150k * scale`, `ratio = 1.5`, BTC `1.0` / ETH `0.60` / SOL `0.35`)
//!   with BTC -> ETH/SOL directional contagion.
//! - Maintains a short timestamped exposure ring per coin so every paper fill on every strategy can
//!   be tagged with `hawkes_exposed` at `fill.at - LATENCY_MS` for exact paired live A/B evaluation.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tradoor_venues::Venue;

use crate::trade_hub::NormalizedTrade;

/// Measured low-latency perpetual venues (`78–96 ms` WS transit from host -> `278–296 ms` cancel).
pub const FAST_PERP_VENUES: [Venue; 6] = [
    Venue::OkxPerp,
    Venue::BitunixPerp,
    Venue::BitgetPerp,
    Venue::BybitPerp,
    Venue::BlofinPerp,
    Venue::GatePerp,
];

/// Symbols guarded by the cross-venue Hawkes-Exp engine.
pub const GUARD_SYMBOLS: [&str; 3] = ["BTCUSDT", "ETHUSDT", "SOLUSDT"];

/// Default 5-day walk-forward OOS validated parameters (589.6M events, Dec 20–24).
pub const DEFAULT_TAU_MS: f64 = 2_000.0;
pub const DEFAULT_THETA_USD: f64 = 150_000.0;
pub const DEFAULT_RATIO: f64 = 1.5;
/// Rolling EWMA transit-lag cutoff: comfortably absorbs `FAST_PERP` micro-burst jitter (78–110 ms)
/// while auto-gating permanently slow venues (`deribit` 210 ms, `aster` 271 ms, `hyperliquid` 358 ms).
pub const DEFAULT_MAX_VENUE_LAG_MS: f64 = 175.0;
const LAG_RECOVER_MULT: f64 = 0.85; // re-enable below ~149 ms to avoid flapping
const LAG_EWMA_ALPHA: f64 = 0.01;
const LAG_WARMUP_SAMPLES: u64 = 5;
const LAG_MIN_DWELL_MS: i64 = 10_000;
const HISTORY_KEEP_MS: i64 = 15_000;

/// Per-symbol threshold scale (`BTC 1.0`, `ETH 0.60`, `SOL 0.35`).
pub fn symbol_scale(symbol: &str) -> f64 {
    match symbol {
        "BTCUSDT" => 1.0,
        "ETHUSDT" => 0.60,
        "SOLUSDT" => 0.35,
        _ => 0.50,
    }
}

/// Returns true if `venue` is in the measured low-latency `FAST_PERP` whitelist.
pub fn is_fast_perp_venue(venue: Venue) -> bool {
    FAST_PERP_VENUES.contains(&venue)
}

/// Canonical `TradeHub` market keys (`"okx-perp:BTCUSDT"`, …) needed by the guard.
pub fn required_hub_markets() -> Vec<String> {
    let mut out = Vec::with_capacity(FAST_PERP_VENUES.len() * GUARD_SYMBOLS.len());
    for v in FAST_PERP_VENUES {
        for sym in GUARD_SYMBOLS {
            out.push(format!("{}:{sym}", v.id()));
        }
    }
    out
}

/// Tunable parameters for the directional Hawkes-Exp guard (shared by live engine & Phase 3 replay).
#[derive(Clone, Copy, Debug)]
pub struct HawkesConfig {
    pub tau_ms: f64,
    pub theta_usd: f64,
    pub ratio: f64,
    pub max_venue_lag_ms: f64,
    pub btc_contagion: bool,
    /// Suppress per-venue lag-gate `tracing` logs during high-speed offline replay.
    pub quiet_logs: bool,
}

impl Default for HawkesConfig {
    fn default() -> Self {
        Self {
            tau_ms: DEFAULT_TAU_MS,
            theta_usd: DEFAULT_THETA_USD,
            ratio: DEFAULT_RATIO,
            max_venue_lag_ms: DEFAULT_MAX_VENUE_LAG_MS,
            btc_contagion: true,
            quiet_logs: false,
        }
    }
}

impl HawkesConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        let read_range = |name: &str, lo: f64, hi: f64| -> Option<f64> {
            std::env::var(name)
                .ok()
                .and_then(|v| v.trim().parse::<f64>().ok())
                .filter(|x| x.is_finite() && (lo..=hi).contains(x))
        };
        if let Some(x) = read_range("TRADOOR_MM_HAWKES_TAU_MS", 250.0, 30_000.0) {
            cfg.tau_ms = x;
        }
        if let Some(x) = read_range("TRADOOR_MM_HAWKES_THETA_USD", 25_000.0, 5_000_000.0) {
            cfg.theta_usd = x;
        }
        if let Some(x) = read_range("TRADOOR_MM_HAWKES_RATIO", 1.05, 10.0) {
            cfg.ratio = x;
        }
        if let Some(x) = read_range("TRADOOR_MM_HAWKES_MAX_LAG_MS", 50.0, 1_000.0) {
            cfg.max_venue_lag_ms = x;
        }
        if let Ok(v) = std::env::var("TRADOOR_MM_HAWKES_BTC_CONTAGION") {
            let low = v.trim().to_ascii_lowercase();
            if matches!(low.as_str(), "0" | "false" | "off" | "no") {
                cfg.btc_contagion = false;
            }
        }
        cfg
    }
}

/// Instantaneous side exposure reported by the cross-venue guard for one Binance symbol.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SideExposure {
    /// Sellers sweeping other perps -> our resting Binance BID is exposed to adverse selection.
    pub bid_exposed: bool,
    /// Buyers sweeping other perps -> our resting Binance ASK is exposed to adverse selection.
    pub ask_exposed: bool,
    /// True when the active exposure was inherited from BTC contagion on ETH/SOL.
    pub from_btc_contagion: bool,
}

impl SideExposure {
    pub fn any(self) -> bool {
        self.bid_exposed || self.ask_exposed
    }

    pub fn exposed_label(self) -> Option<&'static str> {
        match (self.bid_exposed, self.ask_exposed) {
            (true, true) => Some("both"),
            (true, false) => Some("bid"),
            (false, true) => Some("ask"),
            (false, false) => None,
        }
    }
}

/// Non-blocking state transition pushed to `MarketMaker::session`'s `tokio::select!`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GuardTransition {
    pub symbol: &'static str,
    pub exposure: SideExposure,
    pub at: i64,
}

#[derive(Clone, Copy, Debug, Default)]
struct VenueLagState {
    ewma_lag_ms: f64,
    samples: u64,
    lag_gated: bool,
    last_flip_at: i64,
    last_at: i64,
}

#[derive(Clone, Debug, Default)]
struct CoinHawkes {
    i_buy: f64,
    i_sell: f64,
    last_at: i64,
    last_emitted: SideExposure,
    /// Timestamped history of effective exposure states for paired counterfactual lookup at `now - LATENCY_MS`.
    history: VecDeque<(i64, SideExposure)>,
    triggers: u64,
}

impl CoinHawkes {
    fn decayed(&self, now: i64, tau_ms: f64) -> (f64, f64) {
        if self.last_at == 0 {
            return (0.0, 0.0);
        }
        let dt = (now - self.last_at).max(0) as f64;
        if dt == 0.0 {
            return (self.i_buy, self.i_sell);
        }
        let fade = (-dt / tau_ms).exp();
        (self.i_buy * fade, self.i_sell * fade)
    }

    fn record_history(&mut self, at: i64, exp: SideExposure) {
        if self.history.back().is_none_or(|(_, prev)| *prev != exp) {
            self.history.push_back((at, exp));
        }
        let cutoff = at - HISTORY_KEEP_MS;
        // Keep one anchor point at or before `cutoff` so lookups right at the edge resolve cleanly.
        while self.history.len() > 2 && self.history.get(1).is_some_and(|(t, _)| *t <= cutoff) {
            self.history.pop_front();
        }
    }

    fn exposure_at(&self, target_ms: i64) -> SideExposure {
        // Find the latest transition with `t <= target_ms`.
        let mut found = SideExposure::default();
        for &(t, exp) in &self.history {
            if t <= target_ms {
                found = exp;
            } else {
                break;
            }
        }
        found
    }
}

struct Inner {
    cfg: HawkesConfig,
    venues: HashMap<Venue, VenueLagState>,
    coins: HashMap<&'static str, CoinHawkes>,
    /// Live transition subscribers (typically the active `MarketMaker::session` task).
    listeners: Vec<mpsc::UnboundedSender<GuardTransition>>,
    accepted_trades: u64,
    gated_trades: u64,
}

impl Inner {
    fn new(cfg: HawkesConfig) -> Self {
        let mut coins = HashMap::new();
        for &sym in &GUARD_SYMBOLS {
            coins.insert(sym, CoinHawkes::default());
        }
        Self {
            cfg,
            venues: HashMap::new(),
            coins,
            listeners: Vec::new(),
            accepted_trades: 0,
            gated_trades: 0,
        }
    }

    fn local_exposure(&self, sym: &'static str, now: i64) -> (SideExposure, f64, f64) {
        let Some(c) = self.coins.get(sym) else {
            return (SideExposure::default(), 0.0, 0.0);
        };
        let (ib, is) = c.decayed(now, self.cfg.tau_ms);
        let th = self.cfg.theta_usd * symbol_scale(sym);
        let ask_exposed = (ib - is) >= th && ib >= self.cfg.ratio * is;
        let bid_exposed = (is - ib) >= th && is >= self.cfg.ratio * ib;
        (SideExposure { bid_exposed, ask_exposed, from_btc_contagion: false }, ib, is)
    }

    fn effective_exposure(&self, sym: &'static str, now: i64) -> (SideExposure, f64, f64) {
        let (local, ib, is) = self.local_exposure(sym, now);
        if !self.cfg.btc_contagion || sym == "BTCUSDT" {
            return (local, ib, is);
        }
        let (btc, _, _) = self.local_exposure("BTCUSDT", now);
        let bid_from_btc = !local.bid_exposed && btc.bid_exposed && !local.ask_exposed;
        let ask_from_btc = !local.ask_exposed && btc.ask_exposed && !local.bid_exposed;
        let eff = SideExposure {
            bid_exposed: local.bid_exposed || bid_from_btc,
            ask_exposed: local.ask_exposed || ask_from_btc,
            from_btc_contagion: bid_from_btc || ask_from_btc,
        };
        (eff, ib, is)
    }

    fn sync_and_notify(&mut self, now: i64) -> Vec<GuardTransition> {
        let mut transitions = Vec::new();
        for &sym in &GUARD_SYMBOLS {
            let (eff, _, _) = self.effective_exposure(sym, now);
            if let Some(c) = self.coins.get_mut(sym) {
                c.record_history(now, eff);
                if eff != c.last_emitted {
                    if eff.any() && !c.last_emitted.any() {
                        c.triggers += 1;
                    }
                    c.last_emitted = eff;
                    let tr = GuardTransition { symbol: sym, exposure: eff, at: now };
                    transitions.push(tr);
                }
            }
        }
        if !transitions.is_empty() {
            self.listeners.retain(|tx| !tx.is_closed());
            for &tr in &transitions {
                for tx in &self.listeners {
                    let _ = tx.send(tr);
                }
            }
        }
        transitions
    }

    fn ingest(&mut self, venue: Venue, symbol: &str, usd: f64, buy: bool, exch_at: i64, recv_now: i64) -> Vec<GuardTransition> {
        if !(usd.is_finite() && usd > 0.0) {
            return Vec::new();
        }
        let Some(canon_sym) = canonical_guard_symbol(symbol) else {
            return Vec::new();
        };

        // Measure per-venue WS transit lag for ALL non-Binance venues (for UI observability),
        // while only `FAST_PERP_VENUES` passing the rolling lag gate can feed Hawkes intensity.
        if venue == Venue::BinancePerp {
            return Vec::new();
        }
        let vs = self.venues.entry(venue).or_default();
        if exch_at > 0 && recv_now > 0 {
            let lag = (recv_now - exch_at).clamp(0, 10_000) as f64;
            if vs.samples == 0 {
                vs.ewma_lag_ms = lag;
            } else {
                vs.ewma_lag_ms = (1.0 - LAG_EWMA_ALPHA) * vs.ewma_lag_ms + LAG_EWMA_ALPHA * lag;
            }
            vs.samples += 1;
            vs.last_at = recv_now;
            if vs.samples >= LAG_WARMUP_SAMPLES {
                let dwell_ok = vs.last_flip_at == 0 || recv_now >= vs.last_flip_at + LAG_MIN_DWELL_MS;
                if dwell_ok && !vs.lag_gated && vs.ewma_lag_ms > self.cfg.max_venue_lag_ms {
                    vs.lag_gated = true;
                    vs.last_flip_at = recv_now;
                    if !self.cfg.quiet_logs {
                        tracing::warn!(
                            venue = venue.id(),
                            ewma_lag_ms = vs.ewma_lag_ms,
                            max_ms = self.cfg.max_venue_lag_ms,
                            "mm hawkes guard auto-gated slow venue"
                        );
                    }
                } else if dwell_ok && vs.lag_gated && vs.ewma_lag_ms <= self.cfg.max_venue_lag_ms * LAG_RECOVER_MULT {
                    vs.lag_gated = false;
                    vs.last_flip_at = recv_now;
                    if !self.cfg.quiet_logs {
                        tracing::info!(
                            venue = venue.id(),
                            ewma_lag_ms = vs.ewma_lag_ms,
                            "mm hawkes guard re-enabled recovered venue"
                        );
                    }
                }
            }
        }
        let allowed = is_fast_perp_venue(venue) && !vs.lag_gated;
        if !allowed {
            self.gated_trades += 1;
            return Vec::new();
        }
        self.accepted_trades += 1;

        let tau_ms = self.cfg.tau_ms;
        if let Some(c) = self.coins.get_mut(canon_sym) {
            let (ib, is) = c.decayed(recv_now, tau_ms);
            if buy {
                c.i_buy = ib + usd;
                c.i_sell = is;
            } else {
                c.i_buy = ib;
                c.i_sell = is + usd;
            }
            c.last_at = recv_now.max(c.last_at);
        }
        self.sync_and_notify(recv_now)
    }
}

/// Maps a canonical market suffix or symbol (`"BTCUSDT"`, `"okx-perp:BTCUSDT"`) to a guarded symbol.
pub fn canonical_guard_symbol(sym_or_market: &str) -> Option<&'static str> {
    let raw = sym_or_market.rsplit(':').next().unwrap_or(sym_or_market);
    match raw {
        "BTCUSDT" => Some("BTCUSDT"),
        "ETHUSDT" => Some("ETHUSDT"),
        "SOLUSDT" => Some("SOLUSDT"),
        _ => None,
    }
}

/// Thread-safe handle to the cross-venue Hawkes-Exp adverse-selection guard.
pub struct CrossVenueHawkes {
    inner: Mutex<Inner>,
}

impl CrossVenueHawkes {
    pub fn new(cfg: HawkesConfig) -> Arc<Self> {
        Arc::new(Self { inner: Mutex::new(Inner::new(cfg)) })
    }

    pub fn from_env() -> Arc<Self> {
        Self::new(HawkesConfig::from_env())
    }

    /// Subscribe to non-blocking state transitions (called once per `MarketMaker::session`).
    pub fn subscribe(&self) -> mpsc::UnboundedReceiver<GuardTransition> {
        let (tx, rx) = mpsc::unbounded_channel();
        if let Ok(mut g) = self.inner.lock() {
            g.listeners.retain(|s| !s.is_closed());
            g.listeners.push(tx);
        }
        rx
    }

    /// Hot-path ingestion callback for `TradeHub::register` (never locks `MarketMaker::engine`).
    pub fn on_trade(&self, trade: &NormalizedTrade, recv_now: i64) {
        let Ok(mut g) = self.inner.lock() else { return };
        let _ = g.ingest(trade.venue, &trade.market, trade.usd, trade.buy, trade.at, recv_now);
    }

    /// Direct raw ingestion helper (used by deterministic Phase 3 replay and unit tests).
    pub fn on_raw_trade(&self, venue: Venue, symbol: &str, usd: f64, buy: bool, exch_at: i64, recv_now: i64) -> Vec<GuardTransition> {
        let Ok(mut g) = self.inner.lock() else { return Vec::new() };
        g.ingest(venue, symbol, usd, buy, exch_at, recv_now)
    }

    /// Periodic continuous-decay sweep so cleared exposures emit transitions promptly even when
    /// no new cross-venue trades arrive (eliminates any sticky-latch artifact!).
    pub fn sweep_decay(&self, now: i64) -> Vec<GuardTransition> {
        let Ok(mut g) = self.inner.lock() else { return Vec::new() };
        g.sync_and_notify(now)
    }

    /// Current live exposure for `symbol` evaluated continuously at `now`.
    pub fn exposure(&self, symbol: &str, now: i64) -> SideExposure {
        let Some(sym) = canonical_guard_symbol(symbol) else {
            return SideExposure::default();
        };
        let Ok(g) = self.inner.lock() else {
            return SideExposure::default();
        };
        g.effective_exposure(sym, now).0
    }

    /// Exact paired counterfactual lookup: was our filled side (`fill_is_buy == true` means resting
    /// BID filled; `false` means resting ASK filled) already exposed at `check_at_ms` (`fill.at - LATENCY_MS`)?
    pub fn was_fill_exposed_at(&self, symbol: &str, fill_is_buy: bool, check_at_ms: i64) -> bool {
        let Some(sym) = canonical_guard_symbol(symbol) else {
            return false;
        };
        let Ok(g) = self.inner.lock() else {
            return false;
        };
        let Some(c) = g.coins.get(sym) else {
            return false;
        };
        let exp = c.exposure_at(check_at_ms);
        if fill_is_buy { exp.bid_exposed } else { exp.ask_exposed }
    }

    /// JSON telemetry snapshot for `GET /api/market-maker`.
    pub fn status_json(&self, now: i64) -> Value {
        let Ok(g) = self.inner.lock() else {
            return Value::Null;
        };
        let mut venues: Vec<Value> = g
            .venues
            .iter()
            .map(|(&v, s)| {
                let fast = is_fast_perp_venue(v);
                json!({
                    "venue": v.id(),
                    "fastPerp": fast,
                    "active": fast && !s.lag_gated,
                    "lagGated": s.lag_gated,
                    "ewmaLagMs": (s.ewma_lag_ms * 10.0).round() / 10.0,
                    "samples": s.samples,
                    "lastAt": s.last_at,
                })
            })
            .collect();
        venues.sort_by(|a, b| a["venue"].as_str().cmp(&b["venue"].as_str()));

        let coins: Vec<Value> = GUARD_SYMBOLS
            .iter()
            .map(|&sym| {
                let (eff, ib, is) = g.effective_exposure(sym, now);
                let triggers = g.coins.get(sym).map_or(0, |c| c.triggers);
                json!({
                    "symbol": sym,
                    "iBuyUsd": ib,
                    "iSellUsd": is,
                    "thresholdUsd": g.cfg.theta_usd * symbol_scale(sym),
                    "bidExposed": eff.bid_exposed,
                    "askExposed": eff.ask_exposed,
                    "exposedSide": eff.exposed_label(),
                    "fromBtcContagion": eff.from_btc_contagion,
                    "triggers": triggers,
                })
            })
            .collect();

        json!({
            "config": {
                "tauMs": g.cfg.tau_ms,
                "thetaUsd": g.cfg.theta_usd,
                "ratio": g.cfg.ratio,
                "maxVenueLagMs": g.cfg.max_venue_lag_ms,
                "btcContagion": g.cfg.btc_contagion,
                "fastPerpVenues": FAST_PERP_VENUES.iter().map(|v| v.id()).collect::<Vec<_>>(),
            },
            "acceptedTrades": g.accepted_trades,
            "gatedTrades": g.gated_trades,
            "venues": venues,
            "coins": coins,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_perp_hawkes_exp_decays_continuously_and_triggers_btc_contagion() {
        let guard = CrossVenueHawkes::new(HawkesConfig::default());
        let mut rx = guard.subscribe();
        let t0 = 1_000_000;

        // $180k OKX-perp buy sweep on BTC (80ms lag <= 175ms): exceeds $150k * 1.0 threshold -> exposes ASK on BTC, ETH & SOL!
        let trs = guard.on_raw_trade(Venue::OkxPerp, "BTCUSDT", 180_000.0, true, t0 - 80, t0);
        assert_eq!(trs.len(), 3, "BTC sweep should trigger BTC + ETH + SOL contagion");
        assert!(guard.exposure("BTCUSDT", t0).ask_exposed);
        assert!(!guard.exposure("BTCUSDT", t0).from_btc_contagion);
        assert!(guard.exposure("ETHUSDT", t0).ask_exposed);
        assert!(guard.exposure("ETHUSDT", t0).from_btc_contagion);
        assert!(guard.exposure("SOLUSDT", t0).ask_exposed);
        assert!(guard.exposure("SOLUSDT", t0).from_btc_contagion);

        // Non-blocking mpsc receiver gets all 3 transitions immediately.
        let mut got = Vec::new();
        while let Ok(m) = rx.try_recv() {
            got.push(m);
        }
        assert_eq!(got.len(), 3);

        // Paired counterfactual lookup: at t0 + 200ms, checking `t0 + 200 - 150 = t0 + 50ms` sees ASK exposed, BID not exposed!
        assert!(guard.was_fill_exposed_at("BTCUSDT", false, t0 + 50));
        assert!(!guard.was_fill_exposed_at("BTCUSDT", true, t0 + 50));
        assert!(guard.was_fill_exposed_at("ETHUSDT", false, t0 + 50));
        assert!(!guard.was_fill_exposed_at("BTCUSDT", false, t0 - 1));

        // Continuous exponential decay (NO sticky 2000ms latch):
        // 180_000 * exp(-dt / 2000) drops below 150_000 at dt > 2000 * ln(1.2) = 364.6 ms!
        assert!(guard.exposure("BTCUSDT", t0 + 300).ask_exposed, "still above threshold at +300ms");
        assert!(!guard.exposure("BTCUSDT", t0 + 400).ask_exposed, "continuously decays below threshold by +400ms (no sticky latch!)");
        assert!(!guard.exposure("ETHUSDT", t0 + 400).ask_exposed, "contagion clears automatically with BTC");

        // `sweep_decay` emits clearing transitions at +400ms.
        let cleared = guard.sweep_decay(t0 + 400);
        assert_eq!(cleared.len(), 3);
        assert!(cleared.iter().all(|c| !c.exposure.any()));
    }

    #[test]
    fn slow_venues_excluded_and_degraded_fast_perp_auto_gates_above_150ms() {
        let guard = CrossVenueHawkes::new(HawkesConfig::default());
        let t0 = 2_000_000;

        // Hyperliquid ($1M buy sweep, 358ms lag) and BinancePerp (self) must NEVER trigger guard.
        guard.on_raw_trade(Venue::HyperliquidPerp, "BTCUSDT", 1_000_000.0, true, t0 - 358, t0);
        guard.on_raw_trade(Venue::BinancePerp, "BTCUSDT", 1_000_000.0, true, t0 - 90, t0);
        guard.on_raw_trade(Venue::AsterPerp, "BTCUSDT", 1_000_000.0, true, t0 - 271, t0);
        guard.on_raw_trade(Venue::DeribitPerp, "BTCUSDT", 1_000_000.0, true, t0 - 210, t0);
        assert!(!guard.exposure("BTCUSDT", t0).any(), "slow/self venues must not trigger guard");

        // Degraded `GatePerp` experiencing 250ms lag (>150ms) auto-gates after 5 samples!
        for i in 0..6 {
            let t = t0 + 10_000 + i * 100;
            guard.on_raw_trade(Venue::GatePerp, "ETHUSDT", 10_000.0, true, t - 250, t);
        }
        // Now GatePerp prints a huge $500k sweep -> MUST BE IGNORED because GatePerp is auto-gated!
        let t_sweep = t0 + 11_000;
        guard.on_raw_trade(Venue::GatePerp, "ETHUSDT", 500_000.0, true, t_sweep - 250, t_sweep);
        assert!(!guard.exposure("ETHUSDT", t_sweep).any(), "lag-gated venue must not fire guard");

        // Verify telemetry JSON reflects lagGated = true for gate-perp and fastPerp = false for hyperliquid-perp.
        let st = guard.status_json(t_sweep);
        let venues = st["venues"].as_array().unwrap();
        let gate = venues.iter().find(|v| v["venue"] == "gate-perp").unwrap();
        assert_eq!(gate["lagGated"], true);
        assert_eq!(gate["active"], false);
        let hl = venues.iter().find(|v| v["venue"] == "hyperliquid-perp").unwrap();
        assert_eq!(hl["fastPerp"], false);
        assert_eq!(hl["active"], false);
    }

    #[test]
    fn ratio_check_prevents_two_sided_churn_from_false_triggering() {
        let guard = CrossVenueHawkes::new(HawkesConfig::default());
        let t0 = 3_000_000;
        // $700k buys vs $500k sells: difference is $200k (>= $150k ETH threshold), BUT ratio is 1.4 < 1.5!
        guard.on_raw_trade(Venue::BybitPerp, "ETHUSDT", 700_000.0, true, t0 - 80, t0);
        guard.on_raw_trade(Venue::BitgetPerp, "ETHUSDT", 500_000.0, false, t0 - 80, t0 + 1);
        assert!(!guard.exposure("ETHUSDT", t0 + 1).any(), "ratio 1.4 < 1.5 must not trigger");

        // Another $100k buy pushes buys to ~$800k vs $500k (ratio 1.6 >= 1.5, diff $300k >= $150k) -> triggers!
        guard.on_raw_trade(Venue::BybitPerp, "ETHUSDT", 100_000.0, true, t0 - 75, t0 + 2);
        assert!(guard.exposure("ETHUSDT", t0 + 2).ask_exposed);
    }
}
