//! Phase 3 — Live L2/Trade/TradeHub Tape Recorder & Native Deterministic Rust LOB Replay.
//!
//! Eliminates the `97–99%` `<=150 ms` dust-partial-fill bias of simple trade-through logs by:
//! - Recording Binance `@bookTicker`, `@depth5@100ms`, `@aggTrade`, `@markPrice@1s`, and
//!   cross-venue `TradeHub` `FAST_PERP` prints as compact daily gzipped JSONL tapes
//!   (`<data_dir>/mm-tape/YYYY-MM-DD.jsonl.gz`) off the hot quoting path.
//! - Replaying any `.jsonl` / `.jsonl.gz` tape file or directory deterministically through the
//!   **exact** production `market_maker::Engine` + `CrossVenueHawkes` + `mm_quant` stack with:
//!   - **Full-fill-on-trade-through** (wiping the resting quote when aggressive prints trade strictly through it),
//!   - **L2 queue-ahead tracking** initialized from `@depth5@100ms` and depleted by touch prints,
//!   - Configurable cancel/place latency, continuous Hawkes decay, and parameter grid sweeps (`--sweep`),
//!   - Full Paper 9a (`alpha60sPnl` vs `inventoryBetaPnl` vs `fundingPnl`) & multi-venue fee-tier
//!     scorecard (Zero-Fee, Lighter Advanced +0.4bp, Hyperliquid T0 +1.5bp, Binance VIP-0+BNB +1.8bp, VIP-0 +2.0bp).

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tradoor_venues::Venue;

use crate::market_maker::{
    default_bots_with_refresh, Book, Bot, Engine, Fill, Model, DEFAULT_EQUITY_USD, DEFAULT_REFRESH_MS, LATENCY_MS, MAKER_FEE,
    STRATEGIES,
};
use crate::mm_guard::{CrossVenueHawkes, HawkesConfig};
use crate::mm_quant::Depth5Book;

const DAY_MS: i64 = 86_400_000;
const RECORDER_QUEUE_CAP: usize = 32_768;

/// One canonical market-data event written to / replayed from a tape file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "k", rename_all = "snake_case")]
pub enum TapeEvent {
    Book { at: i64, sym: String, bid: f64, ask: f64, bq: f64, aq: f64 },
    Depth5 { at: i64, sym: String, d: Depth5Book },
    Trade { at: i64, sym: String, px: f64, qty: f64, buy: bool },
    Mark { at: i64, sym: String, mark: f64, rate: f64, next: i64 },
    XTrade { at: i64, exch_at: i64, venue: String, sym: String, usd: f64, buy: bool },
}

impl TapeEvent {
    pub fn at(&self) -> i64 {
        match self {
            Self::Book { at, .. }
            | Self::Depth5 { at, .. }
            | Self::Trade { at, .. }
            | Self::Mark { at, .. }
            | Self::XTrade { at, .. } => *at,
        }
    }
}

/// Non-blocking daily-rotating gzipped JSONL tape recorder for live market data.
#[derive(Clone)]
pub struct TapeRecorder {
    tx: mpsc::Sender<TapeEvent>,
}

impl TapeRecorder {
    /// Starts the recorder only when `TRADOOR_MM_RECORD` is truthy (`on`, `1`, `true`).
    pub fn from_env(data_dir: &Path) -> Option<Self> {
        let on = std::env::var("TRADOOR_MM_RECORD")
            .ok()
            .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "on" | "true" | "1" | "yes"));
        if !on {
            return None;
        }
        let dir = std::env::var("TRADOOR_MM_RECORD_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("mm-tape"));
        Some(Self::start(dir))
    }

    pub fn start(dir: PathBuf) -> Self {
        let (tx, mut rx) = mpsc::channel::<TapeEvent>(RECORDER_QUEUE_CAP);
        tokio::spawn(async move {
            if let Err(e) = fs::create_dir_all(&dir) {
                tracing::warn!(error = %e, dir = %dir.display(), "mm tape recorder: cannot create dir");
                return;
            }
            tracing::info!(dir = %dir.display(), "mm L2/trade tape recorder started");
            let mut cur_day: i64 = -1;
            let mut cur_path: Option<PathBuf> = None;
            let mut writer: Option<GzEncoder<BufWriter<File>>> = None;
            let mut pending_lines: usize = 0;
            let mut flush_tick = tokio::time::interval(Duration::from_secs(5));
            flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    ev = rx.recv() => {
                        let Some(ev) = ev else { break };
                        let day = ev.at().div_euclid(DAY_MS);
                        if day != cur_day || writer.is_none() {
                            if let Some(old) = writer.take() {
                                let _ = old.finish();
                            }
                            let path = dir.join(format!("{}.jsonl.gz", utc_date_string(ev.at())));
                            match OpenOptions::new().create(true).append(true).open(&path) {
                                Ok(f) => {
                                    writer = Some(GzEncoder::new(BufWriter::new(f), Compression::fast()));
                                    cur_day = day;
                                    cur_path = Some(path);
                                    pending_lines = 0;
                                }
                                Err(e) => {
                                    tracing::warn!(error = %e, path = %path.display(), "mm tape recorder: open failed");
                                    continue;
                                }
                            }
                        }
                        if let Some(w) = writer.as_mut()
                            && let Ok(line) = serde_json::to_string(&ev)
                            && writeln!(w, "{line}").is_ok()
                        {
                            pending_lines += 1;
                        }
                    }
                    _ = flush_tick.tick() => {
                        // Seal each 5-second batch as a complete gzip member so live replay can read
                        // the actively-growing `.jsonl.gz` file cleanly at any moment (and restarts
                        // never leave a corrupted deflate stream).
                        if pending_lines > 0
                            && let Some(old) = writer.take()
                        {
                            let _ = old.finish();
                            pending_lines = 0;
                            if let Some(ref path) = cur_path
                                && let Ok(f) = OpenOptions::new().create(true).append(true).open(path)
                            {
                                writer = Some(GzEncoder::new(BufWriter::new(f), Compression::fast()));
                            }
                        }
                    }
                }
            }
            if let Some(old) = writer.take() {
                let _ = old.finish();
            }
        });
        Self { tx }
    }

    /// Best-effort non-blocking enqueue; silently drops under extreme disk backpressure so live quoting never stalls.
    pub fn record(&self, ev: TapeEvent) {
        let _ = self.tx.try_send(ev);
    }
}

pub(crate) fn utc_date_string(ms: i64) -> String {
    // Civil date from Unix epoch days (Howard Hinnant's algorithm — zero chrono dependency).
    let z = ms.div_euclid(DAY_MS) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}

/// Configuration for a deterministic LOB replay run.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayConfig {
    pub label: String,
    pub latency_ms: i64,
    pub refresh_ms: i64,
    pub equity_usd: f64,
    pub realistic_lob: bool,
    pub hawkes_tau_ms: f64,
    pub hawkes_theta_usd: f64,
    pub hawkes_ratio: f64,
    pub hawkes_max_lag_ms: f64,
    pub hawkes_btc_contagion: bool,
    pub glft_gamma: f64,
    pub glft_kappa: f64,
    pub glft_base_a: f64,
    pub glft_ofi_mult: f64,
    pub glft_ofi_defensive_only: bool,
    pub stoikov_hawkes: bool,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        let hc = HawkesConfig::default();
        Self {
            label: "baseline".to_string(),
            latency_ms: LATENCY_MS,
            refresh_ms: DEFAULT_REFRESH_MS,
            equity_usd: DEFAULT_EQUITY_USD,
            realistic_lob: true,
            hawkes_tau_ms: hc.tau_ms,
            hawkes_theta_usd: hc.theta_usd,
            hawkes_ratio: hc.ratio,
            hawkes_max_lag_ms: hc.max_venue_lag_ms,
            hawkes_btc_contagion: hc.btc_contagion,
            glft_gamma: 0.08,
            glft_kappa: 0.14,
            glft_base_a: 0.08,
            glft_ofi_mult: 1.0,
            glft_ofi_defensive_only: false,
            stoikov_hawkes: false,
        }
    }
}

/// Full Paper 9a + multi-venue fee-tier replay scorecard for one strategy.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyReplayReport {
    pub strategy: String,
    pub fills: usize,
    pub maker_fills: usize,
    pub unwind_fills: usize,
    pub volume_usd: f64,
    pub maker_volume_usd: f64,
    pub edge_usd: f64,
    pub vw_edge_bps: f64,
    pub vw_mo_1s_bps: Option<f64>,
    pub vw_mo_10s_bps: Option<f64>,
    pub vw_mo_60s_bps: Option<f64>,
    pub graded_60s: usize,
    pub sharpe_60s: Option<f64>,
    pub total_pnl_vip0: f64,
    pub total_pnl_zero_fee: f64,
    pub alpha60s_gross_usd: f64,
    pub alpha60s_vip0_usd: f64,
    pub inventory_beta_usd: f64,
    pub funding_pnl_usd: f64,
    pub max_drawdown_usd: f64,
    /// Net 60s repeatable alpha (USD) across realistic venue maker fee tiers:
    pub venue_net_60s_usd: VenueFeeNet,
    /// Paired A/B breakdown of fills tagged `hawkes_exposed` vs clean:
    pub ab_clean_fills: usize,
    pub ab_clean_mo60s_bps: Option<f64>,
    pub ab_exposed_fills: usize,
    pub ab_exposed_mo60s_bps: Option<f64>,
    pub ab_saved_usd_est: f64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VenueFeeNet {
    pub zero_fee: f64,
    pub lighter_adv_0_4bp: f64,
    pub hyperliquid_t0_1_5bp: f64,
    pub binance_bnb_1_8bp: f64,
    pub binance_vip0_2_0bp: f64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayReport {
    pub events: usize,
    pub duration_sec: f64,
    pub config: ReplayConfig,
    pub strategies: Vec<StrategyReplayReport>,
}

struct FillRec {
    fill: Fill,
    mo: [Option<f64>; 3],
}

fn parse_venue(id: &str) -> Option<Venue> {
    Venue::ALL.into_iter().find(|v| v.id() == id)
}

/// Stateful constant-memory streaming replay engine driving one `ReplayConfig` over any number of events.
pub struct ReplaySession {
    cfg: ReplayConfig,
    eng: Engine,
    hawkes: std::sync::Arc<CrossVenueHawkes>,
    fills: Vec<FillRec>,
    fill_idx: HashMap<String, usize>,
    hwm: HashMap<&'static str, f64>,
    max_dd: HashMap<&'static str, f64>,
    last_risk_at: i64,
    last_decay_at: i64,
    events: usize,
    first_at: Option<i64>,
    last_at: Option<i64>,
}

impl ReplaySession {
    pub fn new(cfg: ReplayConfig) -> Self {
        let mut params = default_bots_with_refresh(cfg.refresh_ms);
        for p in &mut params {
            match &mut p.model {
                Model::Glft { gamma, kappa, base_a, ofi_mult, ofi_defensive_only } => {
                    *gamma = cfg.glft_gamma;
                    *kappa = cfg.glft_kappa;
                    *base_a = cfg.glft_base_a;
                    *ofi_mult = cfg.glft_ofi_mult;
                    *ofi_defensive_only = cfg.glft_ofi_defensive_only;
                }
                Model::Stoikov { hawkes_guard, .. } => {
                    *hawkes_guard = cfg.stoikov_hawkes;
                }
                _ => {}
            }
        }
        let eng = Engine::new(params.into_iter().map(Bot::new).collect(), cfg.equity_usd, 0.0);
        let hawkes = CrossVenueHawkes::new(HawkesConfig {
            tau_ms: cfg.hawkes_tau_ms,
            theta_usd: cfg.hawkes_theta_usd,
            ratio: cfg.hawkes_ratio,
            max_venue_lag_ms: cfg.hawkes_max_lag_ms,
            btc_contagion: cfg.hawkes_btc_contagion,
            quiet_logs: true,
        });
        Self {
            cfg,
            eng,
            hawkes,
            fills: Vec::new(),
            fill_idx: HashMap::new(),
            hwm: STRATEGIES.iter().map(|&s| (s, 0.0)).collect(),
            max_dd: STRATEGIES.iter().map(|&s| (s, 0.0)).collect(),
            last_risk_at: 0,
            last_decay_at: 0,
            events: 0,
            first_at: None,
            last_at: None,
        }
    }

    fn record_fills(&mut self, new_fills: Vec<Fill>) {
        for f in new_fills {
            let pos = self.fills.len();
            self.fill_idx.insert(f.id.clone(), pos);
            self.fills.push(FillRec { fill: f, mo: [None; 3] });
        }
    }

    fn apply_markouts(&mut self, due: Vec<(String, usize, f64)>) {
        for (id, h, bps) in due {
            if let Some(&pos) = self.fill_idx.get(&id)
                && h < 3
            {
                self.fills[pos].mo[h] = Some(bps);
            }
        }
    }

    fn update_drawdowns(&mut self) {
        for &s in &STRATEGIES {
            let eq = self.eng.strategy_equity(s);
            let peak = self.hwm.entry(s).or_insert(0.0);
            if eq > *peak {
                *peak = eq;
            }
            let dd = *peak - eq;
            let m = self.max_dd.entry(s).or_insert(0.0);
            if dd > *m {
                *m = dd;
            }
        }
    }

    pub fn on_event(&mut self, ev: &TapeEvent) {
        let now = ev.at();
        self.events += 1;
        if self.first_at.is_none() {
            self.first_at = Some(now);
        }
        self.last_at = Some(now);

        if self.last_decay_at == 0 || now >= self.last_decay_at + 250 {
            for tr in self.hawkes.sweep_decay(now) {
                let due = self.eng.on_guard_exposure_opts(
                    tr.symbol,
                    tr.exposure,
                    tr.at,
                    self.cfg.latency_ms,
                    self.cfg.realistic_lob,
                );
                self.apply_markouts(due);
            }
            self.last_decay_at = now;
        }
        if self.last_risk_at == 0 || now >= self.last_risk_at + 1_000 {
            let (uf, _) = self.eng.eval_risk(now);
            self.record_fills(uf);
            self.update_drawdowns();
            self.last_risk_at = now;
        }

        match ev {
            TapeEvent::XTrade { at, exch_at, venue, sym, usd, buy } => {
                if let Some(v) = parse_venue(venue) {
                    for tr in self.hawkes.on_raw_trade(v, sym, *usd, *buy, *exch_at, *at) {
                        let due = self.eng.on_guard_exposure_opts(
                            tr.symbol,
                            tr.exposure,
                            tr.at,
                            self.cfg.latency_ms,
                            self.cfg.realistic_lob,
                        );
                        self.apply_markouts(due);
                    }
                }
            }
            TapeEvent::Depth5 { at, sym, d } => {
                self.eng.on_depth5(sym, *d, *at);
            }
            TapeEvent::Book { at, sym, bid, ask, bq, aq } => {
                let exp = self.hawkes.exposure(sym, *at);
                self.eng.hawkes_exposures.insert(sym.clone(), exp);
                let book = Book { bid: *bid, ask: *ask, bid_qty: *bq, ask_qty: *aq };
                let due = self.eng.on_book_opts(sym, book, *at, self.cfg.latency_ms, self.cfg.realistic_lob);
                self.apply_markouts(due);
            }
            TapeEvent::Trade { at, sym, px, qty, buy } => {
                let fs = self.eng.on_trade_opts(
                    sym,
                    *px,
                    *qty,
                    *buy,
                    *at,
                    Some(self.hawkes.as_ref()),
                    self.cfg.latency_ms,
                    self.cfg.realistic_lob,
                );
                let had_fills = !fs.is_empty();
                self.record_fills(fs);
                if had_fills {
                    self.update_drawdowns();
                }
            }
            TapeEvent::Mark { at, sym, mark, rate, next } => {
                let _ = self.eng.on_mark_price(sym, *mark, *rate, *next, *at);
            }
        }
    }

    pub fn finish(self) -> ReplayReport {
        let duration_sec = match (self.first_at, self.last_at) {
            (Some(a), Some(b)) => ((b - a).max(0) as f64) / 1_000.0,
            _ => 0.0,
        };
        let strategies = STRATEGIES
            .iter()
            .map(|&s| {
                let s_fills: Vec<&FillRec> = self.fills.iter().filter(|r| r.fill.strategy == s).collect();
                let maker_fills: Vec<&FillRec> = s_fills.iter().copied().filter(|r| r.fill.kind == "maker").collect();
                let volume_usd: f64 = s_fills.iter().map(|r| r.fill.qty * r.fill.price).sum();
                let maker_volume_usd: f64 = maker_fills.iter().map(|r| r.fill.qty * r.fill.price).sum();
                let edge_usd: f64 = s_fills.iter().map(|r| r.fill.edge).sum();
                let vw_edge_bps = if volume_usd > 0.0 { edge_usd / volume_usd * 1e4 } else { 0.0 };

                let vw_mo = |h: usize| -> Option<f64> {
                    let (mut num, mut den) = (0.0, 0.0);
                    for r in &maker_fills {
                        if let Some(bps) = r.mo[h] {
                            let v = r.fill.qty * r.fill.price;
                            num += bps * v;
                            den += v;
                        }
                    }
                    (den > 0.0).then(|| num / den)
                };

                let mo60_vals: Vec<f64> = maker_fills.iter().filter_map(|r| r.mo[2]).collect();
                let graded_60s = mo60_vals.len();
                let sharpe_60s = if graded_60s >= 2 {
                    let mean = mo60_vals.iter().sum::<f64>() / (graded_60s as f64);
                    let var = mo60_vals.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / ((graded_60s - 1) as f64);
                    let sd = var.sqrt();
                    (sd > 1e-9).then(|| mean / sd)
                } else {
                    None
                };

                let (mut a60_gross, mut a60_vol, mut a60_fees) = (0.0, 0.0, 0.0);
                for r in &s_fills {
                    if let Some(bps) = r.mo[2] {
                        let v = r.fill.qty * r.fill.price;
                        a60_gross += bps * v / 1e4;
                        a60_vol += v;
                        a60_fees += r.fill.fee;
                    }
                }
                let a60_vip0 = a60_gross - a60_fees;
                let (total_pnl_vip0, total_pnl_zero_fee, funding_pnl_usd) = self.eng.strategy_pnl_summary(s);
                let inventory_beta_usd = total_pnl_vip0 - a60_vip0 - funding_pnl_usd;

                let fee_net = |bps: f64| a60_gross - a60_vol * (bps / 1e4);
                let venue_net_60s_usd = VenueFeeNet {
                    zero_fee: a60_gross,
                    lighter_adv_0_4bp: fee_net(0.40),
                    hyperliquid_t0_1_5bp: fee_net(1.50),
                    binance_bnb_1_8bp: fee_net(1.80),
                    binance_vip0_2_0bp: fee_net(MAKER_FEE * 1e4),
                };

                let (mut cf, mut cv, mut cn, mut ef, mut ev_vol, mut en) = (0usize, 0.0, 0.0, 0usize, 0.0, 0.0);
                for r in &maker_fills {
                    if let Some(bps) = r.mo[2] {
                        let v = r.fill.qty * r.fill.price;
                        if r.fill.hawkes_exposed {
                            ef += 1;
                            ev_vol += v;
                            en += bps * v / 1e4;
                        } else {
                            cf += 1;
                            cv += v;
                            cn += bps * v / 1e4;
                        }
                    }
                }

                StrategyReplayReport {
                    strategy: s.to_string(),
                    fills: s_fills.len(),
                    maker_fills: maker_fills.len(),
                    unwind_fills: s_fills.len().saturating_sub(maker_fills.len()),
                    volume_usd,
                    maker_volume_usd,
                    edge_usd,
                    vw_edge_bps,
                    vw_mo_1s_bps: vw_mo(0),
                    vw_mo_10s_bps: vw_mo(1),
                    vw_mo_60s_bps: vw_mo(2),
                    graded_60s,
                    sharpe_60s,
                    total_pnl_vip0,
                    total_pnl_zero_fee,
                    alpha60s_gross_usd: a60_gross,
                    alpha60s_vip0_usd: a60_vip0,
                    inventory_beta_usd,
                    funding_pnl_usd,
                    max_drawdown_usd: self.max_dd.get(s).copied().unwrap_or(0.0),
                    venue_net_60s_usd,
                    ab_clean_fills: cf,
                    ab_clean_mo60s_bps: (cv > 0.0).then(|| cn / cv * 1e4),
                    ab_exposed_fills: ef,
                    ab_exposed_mo60s_bps: (ev_vol > 0.0).then(|| en / ev_vol * 1e4),
                    ab_saved_usd_est: -en,
                }
            })
            .collect();

        ReplayReport { events: self.events, duration_sec, config: self.cfg, strategies }
    }
}

/// Deterministically replays a slice of chronologically ordered `TapeEvent`s through the exact
/// live `Engine` + `CrossVenueHawkes` + `mm_quant` stack.
pub fn replay_events(events: &[TapeEvent], cfg: &ReplayConfig) -> ReplayReport {
    let mut session = ReplaySession::new(cfg.clone());
    for ev in events {
        session.on_event(ev);
    }
    session.finish()
}

fn collect_tape_files(path: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    if path.is_dir() {
        for ent in fs::read_dir(path).with_context(|| format!("reading {}", path.display()))? {
            let p = ent?.path();
            if p.is_file() {
                let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if name.ends_with(".jsonl") || name.ends_with(".jsonl.gz") {
                    files.push(p);
                }
            }
        }
        files.sort();
    } else {
        files.push(path.to_path_buf());
    }
    Ok(files)
}

/// Constant-memory parallel streaming replay: decompresses and parses `.jsonl`/`.jsonl.gz` once in
/// 4,096-event batches, fanning each batch across every `ReplayConfig` concurrently across CPU cores.
pub fn replay_tape_streaming(path: &Path, configs: &[ReplayConfig]) -> anyhow::Result<Vec<ReplayReport>> {
    if configs.is_empty() {
        return Ok(Vec::new());
    }
    let files = collect_tape_files(path)?;
    let mut sessions: Vec<ReplaySession> = configs.iter().cloned().map(ReplaySession::new).collect();
    let mut batch: Vec<TapeEvent> = Vec::with_capacity(4_096);

    let flush_batch = |batch: &mut Vec<TapeEvent>, sessions: &mut [ReplaySession]| {
        if batch.is_empty() {
            return;
        }
        if sessions.len() == 1 {
            let s = &mut sessions[0];
            for ev in batch.iter() {
                s.on_event(ev);
            }
        } else {
            let slice = batch.as_slice();
            std::thread::scope(|scope| {
                for s in sessions.iter_mut() {
                    scope.spawn(move || {
                        for ev in slice {
                            s.on_event(ev);
                        }
                    });
                }
            });
        }
        batch.clear();
    };

    for file in files {
        let f = File::open(&file).with_context(|| format!("opening {}", file.display()))?;
        let is_gz = file.extension().and_then(|s| s.to_str()) == Some("gz");
        let reader: Box<dyn BufRead> = if is_gz {
            Box::new(BufReader::with_capacity(256 * 1024, MultiGzDecoder::new(f)))
        } else {
            Box::new(BufReader::with_capacity(256 * 1024, f))
        };
        for line in reader.lines() {
            let Ok(line) = line else {
                break;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(ev) = serde_json::from_str::<TapeEvent>(trimmed) {
                batch.push(ev);
                if batch.len() >= 4_096 {
                    flush_batch(&mut batch, &mut sessions);
                }
            }
        }
    }
    flush_batch(&mut batch, &mut sessions);
    Ok(sessions.into_iter().map(ReplaySession::finish).collect())
}

/// Loads all `.jsonl` and `.jsonl.gz` tape files from a single file or directory in chronological order.
#[cfg(test)]
pub fn load_tape(path: &Path) -> anyhow::Result<Vec<TapeEvent>> {
    let mut files = Vec::new();
    if path.is_dir() {
        for ent in fs::read_dir(path).with_context(|| format!("reading {}", path.display()))? {
            let p = ent?.path();
            if p.is_file() {
                let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if name.ends_with(".jsonl") || name.ends_with(".jsonl.gz") {
                    files.push(p);
                }
            }
        }
        files.sort();
    } else {
        files.push(path.to_path_buf());
    }

    let mut events = Vec::new();
    for file in files {
        let f = File::open(&file).with_context(|| format!("opening {}", file.display()))?;
        let is_gz = file.extension().and_then(|s| s.to_str()) == Some("gz");
        let reader: Box<dyn BufRead> = if is_gz {
            Box::new(BufReader::new(MultiGzDecoder::new(f)))
        } else {
            Box::new(BufReader::new(f))
        };
        for line in reader.lines() {
            let Ok(line) = line else {
                // Actively-recording `.jsonl.gz` files may have a trailing partial gzip member
                // before the next 5s flush boundary; stop cleanly at the last complete line.
                break;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(ev) = serde_json::from_str::<TapeEvent>(trimmed) {
                events.push(ev);
            }
        }
    }
    events.sort_by_key(TapeEvent::at);
    Ok(events)
}

/// Generates a deterministic synthetic multi-venue stress tape (BTC/ETH/SOL with L2 depth5,
/// calm oscillation, toxic cross-venue lead-lag sweeps preceded by OKX/Bybit prints by 250ms,
/// and periodic mean-reverting prints) for offline replay verification & smoke benchmarks.
pub fn generate_synthetic_tape(minutes: u64) -> Vec<TapeEvent> {
    let mut out = Vec::new();
    let total_secs = minutes.max(3) * 60;
    let t0 = 1_797_600_000_000_i64;
    let mut mids = [100_000.0_f64, 2_000.0_f64, 100.0_f64];
    let syms = ["BTCUSDT", "ETHUSDT", "SOLUSDT"];
    let ticks = [0.1_f64, 0.01_f64, 0.01_f64];

    // Simple deterministic LCG PRNG (zero extra crate dependencies).
    let mut seed: u64 = 0x5EED_CAFE_1234_5678;
    let mut next_u64 = || -> u64 {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        seed
    };
    let mut rand_signed = || -> f64 {
        let u = ((next_u64() >> 11) as f64) / ((1u64 << 53) as f64);
        u * 2.0 - 1.0
    };

    for sec in 0..total_secs {
        let t = t0 + (sec as i64) * 1_000;
        let common = rand_signed() * 0.00025; // ~2.5 bp/s common market factor
        for i in 0..3 {
            let beta = if i == 2 { 1.3 } else { 1.0 };
            let idio = rand_signed() * 0.00010;
            mids[i] *= 1.0 + common * beta + idio;
            let m = mids[i];
            let tk = ticks[i];
            let bid = (m / tk).floor() * tk;
            let ask = bid + tk;
            let q = if i == 0 { 2.0 } else if i == 1 { 20.0 } else { 200.0 };
            let mut bids = [(0.0, 0.0); 5];
            let mut asks = [(0.0, 0.0); 5];
            for l in 0..5 {
                bids[l] = (bid - (l as f64) * tk, q * (1.0 + l as f64));
                asks[l] = (ask + (l as f64) * tk, q * (1.0 + l as f64));
            }
            out.push(TapeEvent::Depth5 {
                at: t,
                sym: syms[i].to_string(),
                d: Depth5Book { bids, asks, n_bids: 5, n_asks: 5 },
            });
            out.push(TapeEvent::Book { at: t, sym: syms[i].to_string(), bid, ask, bq: q, aq: q });
            // Periodic benign mean-reverting prints around +/- 11 bp after warmup.
            if sec >= 40 && sec % 8 == (i as u64 * 2) {
                let buy = (sec / 8) % 2 == 0;
                let px = if buy { m * 1.0014 } else { m * 0.9986 };
                out.push(TapeEvent::Trade { at: t + 200, sym: syms[i].to_string(), px, qty: 0.01 * (if i == 0 { 1.0 } else if i == 1 { 50.0 } else { 1_000.0 }), buy });
            }
        }

        // Every 75 seconds (> 60s markout horizon!) after warmup, inject a toxic cross-venue
        // lead-lag breakout: OKX-perp & Bybit-perp sweep BTC +$420k 230ms BEFORE Binance jumps
        // +/-25 bp across BTC/ETH/SOL and stays displaced past the 60s markout window!
        if sec >= 50 && sec % 75 == 0 {
            let up = (sec / 75) % 2 == 0;
            out.push(TapeEvent::XTrade {
                at: t + 300,
                exch_at: t + 220,
                venue: "okx-perp".to_string(),
                sym: "BTCUSDT".to_string(),
                usd: 220_000.0,
                buy: up,
            });
            out.push(TapeEvent::XTrade {
                at: t + 320,
                exch_at: t + 240,
                venue: "bybit-perp".to_string(),
                sym: "BTCUSDT".to_string(),
                usd: 200_000.0,
                buy: up,
            });
            // 230ms later (enough time for 150ms cancel!), aggressive sweep prints through resting quotes,
            // followed immediately by a +25 bp adverse mid jump that persists for >60s.
            for i in 0..3 {
                let mult = if up { 1.0025 } else { 0.9975 };
                let sweep_px = mids[i] * mult;
                let qty = if i == 0 { 0.5 } else if i == 1 { 15.0 } else { 300.0 };
                out.push(TapeEvent::Trade {
                    at: t + 550,
                    sym: syms[i].to_string(),
                    px: sweep_px,
                    qty,
                    buy: up,
                });
                mids[i] = sweep_px;
                let tk = ticks[i];
                let bid = (mids[i] / tk).floor() * tk;
                out.push(TapeEvent::Book { at: t + 560, sym: syms[i].to_string(), bid, ask: bid + tk, bq: 2.0, aq: 2.0 });
            }
        }
    }
    out.sort_by_key(TapeEvent::at);
    out
}

/// Scientific ablation & tuning battery evaluated in one parallel streaming pass.
fn ablation_configs(base: &ReplayConfig) -> Vec<ReplayConfig> {
    let mk = |label: &str, f: fn(&mut ReplayConfig)| -> ReplayConfig {
        let mut c = base.clone();
        c.label = label.to_string();
        f(&mut c);
        c
    };
    vec![
        mk("baseline", |_| {}),
        mk("glft_ofi_off", |c| { c.glft_ofi_mult = 0.0; }),
        mk("glft_ofi_0.35", |c| { c.glft_ofi_mult = 0.35; }),
        mk("glft_ofi_def_1.0", |c| { c.glft_ofi_defensive_only = true; c.glft_ofi_mult = 1.0; }),
        mk("glft_ofi_def_0.5", |c| { c.glft_ofi_defensive_only = true; c.glft_ofi_mult = 0.5; }),
        mk("glft_g12_k14", |c| { c.glft_gamma = 0.12; c.glft_kappa = 0.14; }),
        mk("glft_g12_k14_def", |c| { c.glft_gamma = 0.12; c.glft_kappa = 0.14; c.glft_ofi_defensive_only = true; }),
        mk("glft_g12_k14_noofi", |c| { c.glft_gamma = 0.12; c.glft_kappa = 0.14; c.glft_ofi_mult = 0.0; }),
        mk("glft_g16_k14_def", |c| { c.glft_gamma = 0.16; c.glft_kappa = 0.14; c.glft_ofi_defensive_only = true; }),
        mk("glft_g08_k10_def", |c| { c.glft_gamma = 0.08; c.glft_kappa = 0.10; c.glft_ofi_defensive_only = true; }),
        mk("glft_g12_k10_def", |c| { c.glft_gamma = 0.12; c.glft_kappa = 0.10; c.glft_ofi_defensive_only = true; }),
        mk("glft_th250k", |c| { c.hawkes_theta_usd = 250_000.0; }),
        mk("glft_th400k", |c| { c.hawkes_theta_usd = 400_000.0; }),
        mk("stoikov_hawkes_250k", |c| { c.stoikov_hawkes = true; c.hawkes_theta_usd = 250_000.0; }),
        mk("stoikov_hawkes_150k", |c| { c.stoikov_hawkes = true; c.hawkes_theta_usd = 150_000.0; }),
    ]
}

fn run_configs(
    tape: Option<&Path>,
    synthetic_minutes: Option<u64>,
    configs: &[ReplayConfig],
) -> anyhow::Result<Vec<ReplayReport>> {
    if let Some(path) = tape {
        let reps = replay_tape_streaming(path, configs)?;
        if reps.first().is_none_or(|r| r.events == 0) {
            anyhow::bail!("tape contains zero events");
        }
        Ok(reps)
    } else {
        let mins = synthetic_minutes.unwrap_or(15);
        println!("No --tape provided; generating deterministic {mins}-minute multi-venue stress tape...");
        let events = generate_synthetic_tape(mins);
        if events.is_empty() {
            anyhow::bail!("tape contains zero events");
        }
        Ok(configs.iter().map(|c| replay_events(&events, c)).collect())
    }
}

/// CLI entrypoint for `tradoor-server mm-replay`.
#[allow(clippy::too_many_arguments)]
pub fn run_cli(
    tape: Option<&Path>,
    synthetic_minutes: Option<u64>,
    latency_ms: i64,
    refresh_ms: i64,
    sweep: bool,
    glft_sweep: bool,
    ablation: bool,
    out_json: Option<&Path>,
) -> anyhow::Result<()> {
    let base = ReplayConfig { latency_ms, refresh_ms, ..ReplayConfig::default() };

    if !sweep && !glft_sweep && !ablation {
        let reps = run_configs(tape, synthetic_minutes, &[base])?;
        let rep = &reps[0];
        print_report(rep);
        if let Some(p) = out_json {
            fs::write(p, serde_json::to_string_pretty(rep)?)?;
            println!("Wrote JSON replay report to {}", p.display());
        }
        return Ok(());
    }

    if ablation {
        let cfgs = ablation_configs(&base);
        let reps = run_configs(tape, synthetic_minutes, &cfgs)?;
        let dur_days = (reps[0].duration_sec / 86_400.0).max(1.0 / 1_440.0);
        println!(
            "\nStreaming Ablation Study ({} events, {:.1} min, latency={}ms, realistic_lob=true):\n",
            reps[0].events,
            reps[0].duration_sec / 60.0,
            latency_ms
        );
        // Print baseline 4 strategies first.
        print_report(&reps[0]);
        println!(
            "\n{:<22} {:<8} | {:>5} {:>9} {:>8} {:>8} {:>9} {:>9} {:>9}",
            "Config", "Target", "Fills", "Vol$", "MO60bp", "Sh60", "VIP0$/d", "Ltr0.4/d", "0Fee$"
        );
        println!("{}", "-".repeat(98));
        let mut json_rows = Vec::new();
        for rep in &reps {
            let target = if rep.config.label.starts_with("stoikov_") { "stoikov" } else { "glft" };
            if let Some(st) = rep.strategies.iter().find(|s| s.strategy == target) {
                let vip0_d = st.venue_net_60s_usd.binance_vip0_2_0bp / dur_days;
                let ltr_d = st.venue_net_60s_usd.lighter_adv_0_4bp / dur_days;
                println!(
                    "{:<22} {:<8} | {:>5} {:>9.0} {:>+7.2}bp {:>+8.2} {:>+8.2}$ {:>+8.2}$ {:>+8.2}$",
                    rep.config.label,
                    target,
                    st.fills,
                    st.volume_usd,
                    st.vw_mo_60s_bps.unwrap_or(0.0),
                    st.sharpe_60s.unwrap_or(0.0),
                    vip0_d,
                    ltr_d,
                    st.venue_net_60s_usd.zero_fee,
                );
            }
            json_rows.push(rep);
        }
        if let Some(p) = out_json {
            fs::write(p, serde_json::to_string_pretty(&json!({ "ablation": json_rows }))?)?;
            println!("\nWrote ablation JSON report to {}", p.display());
        }
        return Ok(());
    }

    if glft_sweep {
        let mut cfgs = Vec::new();
        for gamma in [0.05, 0.08, 0.12] {
            for kappa in [0.10, 0.14, 0.20] {
                for theta in [250_000.0, 400_000.0] {
                    let mut c = base.clone();
                    c.label = format!("g{gamma:.2}_k{kappa:.2}_th{:.0}k", theta / 1_000.0);
                    c.glft_gamma = gamma;
                    c.glft_kappa = kappa;
                    c.hawkes_theta_usd = theta;
                    cfgs.push(c);
                }
            }
        }
        let reps = run_configs(tape, synthetic_minutes, &cfgs)?;
        let dur_days = (reps[0].duration_sec / 86_400.0).max(1.0 / 1_440.0);
        let mut rows: Vec<(ReplayConfig, StrategyReplayReport, f64, f64)> = Vec::new();
        for rep in reps {
            if let Some(gl) = rep.strategies.into_iter().find(|s| s.strategy == "glft") {
                let vip0_d = gl.venue_net_60s_usd.binance_vip0_2_0bp / dur_days;
                let ltr_d = gl.venue_net_60s_usd.lighter_adv_0_4bp / dur_days;
                rows.push((rep.config, gl, vip0_d, ltr_d));
            }
        }
        rows.sort_by(|a, b| b.3.total_cmp(&a.3));
        println!(
            "\nJoint GLFT x Hawkes Sweep ({:.1} min), ranked by Lighter Adv $/day:\n",
            dur_days * 1_440.0
        );
        println!(
            "{:<6} {:<6} {:<8} | {:>6} {:>9} {:>8} {:>9} {:>10} {:>10}",
            "gamma", "kappa", "theta", "fills", "vol$", "MO60bp", "Sharpe60", "VIP0$/d", "Ltr0.4$/d"
        );
        println!("{}", "-".repeat(86));
        let mut json_rows = Vec::new();
        for (c, gl, vip0_d, ltr_d) in &rows {
            println!(
                "{:<6.2} {:<6.2} ${:<7.0} | {:>6} {:>9.0} {:>+7.2}bp {:>+9.2} {:>+9.2}$ {:>+9.2}$",
                c.glft_gamma,
                c.glft_kappa,
                c.hawkes_theta_usd / 1_000.0,
                gl.fills,
                gl.volume_usd,
                gl.vw_mo_60s_bps.unwrap_or(0.0),
                gl.sharpe_60s.unwrap_or(0.0),
                vip0_d,
                ltr_d,
            );
            json_rows.push(json!({
                "config": c,
                "glft": gl,
                "vip0UsdPerDay": vip0_d,
                "lighterAdvUsdPerDay": ltr_d,
            }));
        }
        if let Some(p) = out_json {
            fs::write(p, serde_json::to_string_pretty(&json!({ "glftSweep": json_rows }))?)?;
            println!("\nWrote joint GLFT sweep JSON report to {}", p.display());
        }
        return Ok(());
    }

    // Streaming parallel Hawkes-Exp grid sweep.
    let mut cfgs = Vec::new();
    for theta in [150_000.0, 250_000.0, 500_000.0] {
        for ratio in [1.5, 2.0] {
            for tau in [2_000.0, 3_000.0] {
                let mut c = base.clone();
                c.label = format!("th{:.0}k_r{ratio:.1}_t{tau:.0}", theta / 1_000.0);
                c.hawkes_theta_usd = theta;
                c.hawkes_ratio = ratio;
                c.hawkes_tau_ms = tau;
                cfgs.push(c);
            }
        }
    }
    let reps = run_configs(tape, synthetic_minutes, &cfgs)?;
    let dur_days = (reps[0].duration_sec / 86_400.0).max(1.0 / 1_440.0);
    let mut results: Vec<Value> = Vec::new();
    println!(
        "\nSweeping Hawkes-Exp grid over {} events ({:.1} min), latency={}ms, realistic_lob=true:\n",
        reps[0].events,
        dur_days * 1_440.0,
        latency_ms
    );
    println!(
        "{:<8} {:<6} {:<6} | {:>6} {:>9} {:>9} {:>9} | {:>6} {:>9} {:>9} {:>9}",
        "theta", "ratio", "tau", "fl_n", "fl_mo60", "fl_VIP0/d", "fl_Ltr/d", "gl_n", "gl_mo60", "gl_VIP0/d", "gl_Ltr/d"
    );
    println!("{}", "-".repeat(108));
    for rep in reps {
        let find = |name: &str| rep.strategies.iter().find(|s| s.strategy == name).cloned();
        let fl = find("flow").unwrap();
        let gl = find("glft").unwrap();
        println!(
            "${:<7.0} {:<6.1} {:<6.0} | {:>6} {:>+8.2}bp {:>+8.2}$ {:>+8.2}$ | {:>6} {:>+8.2}bp {:>+8.2}$ {:>+8.2}$",
            rep.config.hawkes_theta_usd / 1_000.0,
            rep.config.hawkes_ratio,
            rep.config.hawkes_tau_ms,
            fl.fills,
            fl.vw_mo_60s_bps.unwrap_or(0.0),
            fl.venue_net_60s_usd.binance_vip0_2_0bp / dur_days,
            fl.venue_net_60s_usd.lighter_adv_0_4bp / dur_days,
            gl.fills,
            gl.vw_mo_60s_bps.unwrap_or(0.0),
            gl.venue_net_60s_usd.binance_vip0_2_0bp / dur_days,
            gl.venue_net_60s_usd.lighter_adv_0_4bp / dur_days,
        );
        results.push(json!({ "config": rep.config, "strategies": rep.strategies }));
    }
    if let Some(p) = out_json {
        fs::write(p, serde_json::to_string_pretty(&json!({ "sweep": results }))?)?;
        println!("\nWrote sweep JSON report to {}", p.display());
    }
    Ok(())
}

fn print_report(rep: &ReplayReport) {
    println!(
        "\nDeterministic LOB Replay ({} events, {:.1} min, latency={}ms, realistic_lob={}):\n",
        rep.events,
        rep.duration_sec / 60.0,
        rep.config.latency_ms,
        rep.config.realistic_lob
    );
    println!(
        "{:<8} {:>6} {:>10} {:>7} {:>8} {:>9} {:>9} {:>9} {:>9} {:>9}",
        "Strat", "Fills", "Volume$", "Edge", "MO60bp", "a60_VIP0", "InvBeta", "0-Fee", "Ltr0.4", "AB_Sav$"
    );
    println!("{}", "-".repeat(98));
    for s in &rep.strategies {
        println!(
            "{:<8} {:>6} {:>10.0} {:>+6.2} {:>+7.2} {:>+9.2} {:>+9.2} {:>+9.2} {:>+9.2} {:>+9.2}",
            s.strategy,
            s.fills,
            s.volume_usd,
            s.vw_edge_bps,
            s.vw_mo_60s_bps.unwrap_or(0.0),
            s.alpha60s_vip0_usd,
            s.inventory_beta_usd,
            s.venue_net_60s_usd.zero_fee,
            s.venue_net_60s_usd.lighter_adv_0_4bp,
            s.ab_saved_usd_est,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_lob_replay_fixes_dust_fill_bias_and_verifies_hawkes_and_glft_alpha() {
        let tape = generate_synthetic_tape(10);
        let cfg = ReplayConfig::default();

        // 1. Determinism: two independent replays produce bit-identical scorecards.
        let r1 = replay_events(&tape, &cfg);
        let r2 = replay_events(&tape, &cfg);
        assert_eq!(serde_json::to_string(&r1).unwrap(), serde_json::to_string(&r2).unwrap());

        // 2. Compare guarded strategies (`flow`, `glft`) vs unguarded controls (`fixed`, `stoikov`)
        //    on the toxic cross-venue lead-lag sweeps: guarded strategies must beat unguarded controls on MO60!
        let by = |name: &str| r1.strategies.iter().find(|s| s.strategy == name).unwrap();
        let fixed = by("fixed");
        let stoikov = by("stoikov");
        let flow = by("flow");
        let glft = by("glft");

        assert!(fixed.fills > 0 && stoikov.fills > 0 && flow.fills > 0 && glft.fills > 0, "all 4 strategies must trade");
        assert!(
            fixed.ab_exposed_fills > 0 && fixed.ab_exposed_mo60s_bps.unwrap_or(0.0) < 0.0,
            "unguarded fixed control must catch negative-markout exposed fills: fills={} mo60={:?}",
            fixed.ab_exposed_fills,
            fixed.ab_exposed_mo60s_bps
        );
        assert!(
            glft.vw_mo_60s_bps.unwrap_or(-99.0) > fixed.vw_mo_60s_bps.unwrap_or(99.0),
            "guarded GLFT MO60 ({:?}) must beat unguarded fixed ({:?})",
            glft.vw_mo_60s_bps,
            fixed.vw_mo_60s_bps
        );
        assert!(
            flow.vw_mo_60s_bps.unwrap_or(-99.0) > fixed.vw_mo_60s_bps.unwrap_or(99.0),
            "guarded Flow MO60 ({:?}) must beat unguarded fixed ({:?})",
            flow.vw_mo_60s_bps,
            fixed.vw_mo_60s_bps
        );
        // Lighter Advanced (+0.4bp) strictly beats Binance VIP-0 (+2.0bp) whenever volume > 0.
        assert!(glft.venue_net_60s_usd.lighter_adv_0_4bp > glft.venue_net_60s_usd.binance_vip0_2_0bp);
    }

    #[test]
    fn realistic_lob_full_fill_on_trade_through_and_queue_depletion_at_touch() {
        let mut b = Bot::new(
            default_bots_with_refresh(500)
                .into_iter()
                .find(|p| p.strategy == "fixed" && p.symbol == "BTCUSDT")
                .unwrap(),
        );
        let d5 = Depth5Book {
            bids: [(100_000.0, 2.0), (99_900.0, 3.0), (99_800.0, 1.0), (99_700.0, 1.0), (99_600.0, 1.0)],
            asks: [(100_000.1, 2.0), (100_100.1, 3.0), (100_200.1, 1.0), (100_300.1, 1.0), (100_400.1, 1.0)],
            n_bids: 5,
            n_asks: 5,
        };
        b.on_book_with_ctx_opts(Book { bid: 100_000.0, ask: 100_000.1, bid_qty: 2.0, ask_qty: 2.0 }, Default::default(), 0, 150, Some(&d5));
        // Bid sits at 99,900.0 ($600 -> 0.006 BTC), queue_ahead = 2.0 + 3.0 = 5.0 BTC!
        // 1. Touch print at 99,900.0 for 2.0 BTC only depletes queue_ahead (5.0 -> 3.0), NO fill yet!
        assert!(b.on_trade_opts(99_900.0, 2.0, false, 1_000, true).is_none(), "queue ahead blocks touch fill");
        // 2. Trade strictly through at 99,899.0 with even a tiny 0.0001 BTC dust print fills FULL 0.006 BTC quote!
        let f = b.on_trade_opts(99_899.0, 0.0001, false, 1_100, true).expect("trade-through full fill");
        assert!((f.qty * f.price - 600.0).abs() < 2.0, "trade-through fills full clip instead of 0.0001 dust: qty={}", f.qty);
    }

    #[test]
    fn utc_date_string_formats_known_epochs() {
        assert_eq!(utc_date_string(0), "1970-01-01");
        assert_eq!(utc_date_string(1_797_600_000_000), "2026-12-18");
    }

    #[test]
    fn load_tape_reads_concatenated_multi_member_gzip_and_handles_active_partial_tail() {
        let dir = std::env::temp_dir().join(format!("tradoor_mm_replay_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("2026-12-20.jsonl.gz");

        // Write 2 complete concatenated gzip members + 1 truncated in-progress tail.
        let ev1 = TapeEvent::Book { at: 1_000, sym: "BTCUSDT".into(), bid: 100_000.0, ask: 100_000.1, bq: 1.0, aq: 1.0 };
        let ev2 = TapeEvent::Book { at: 2_000, sym: "BTCUSDT".into(), bid: 100_001.0, ask: 100_001.1, bq: 1.0, aq: 1.0 };
        {
            let f = OpenOptions::new().create(true).append(true).open(&path).unwrap();
            let mut gz = GzEncoder::new(f, Compression::fast());
            writeln!(gz, "{}", serde_json::to_string(&ev1).unwrap()).unwrap();
            gz.finish().unwrap();
        }
        {
            let f = OpenOptions::new().create(true).append(true).open(&path).unwrap();
            let mut gz = GzEncoder::new(f, Compression::fast());
            writeln!(gz, "{}", serde_json::to_string(&ev2).unwrap()).unwrap();
            gz.finish().unwrap();
        }
        {
            let mut f = OpenOptions::new().create(true).append(true).open(&path).unwrap();
            // Append an incomplete gzip header simulating an unsealed live write buffer.
            f.write_all(&[0x1f, 0x8b, 0x08, 0x00]).unwrap();
        }

        let loaded = load_tape(&path).unwrap();
        assert_eq!(loaded.len(), 2, "must read all complete concatenated gzip members and stop cleanly at partial tail");
        assert_eq!(loaded[0].at(), 1_000);
        assert_eq!(loaded[1].at(), 2_000);

        // Verify constant-memory parallel streaming matches in-memory `replay_events` bit-for-bit!
        let syn = generate_synthetic_tape(5);
        let syn_path = dir.join("2026-12-21.jsonl.gz");
        {
            let f = File::create(&syn_path).unwrap();
            let mut gz = GzEncoder::new(BufWriter::new(f), Compression::fast());
            for ev in &syn {
                writeln!(gz, "{}", serde_json::to_string(ev).unwrap()).unwrap();
            }
            gz.finish().unwrap();
        }
        let syn_loaded = load_tape(&syn_path).unwrap();
        let cfg1 = ReplayConfig::default();
        let mut cfg2 = ReplayConfig { label: "def_ofi".into(), ..Default::default() };
        cfg2.glft_ofi_defensive_only = true;
        let streamed = replay_tape_streaming(&syn_path, &[cfg1.clone(), cfg2.clone()]).unwrap();
        assert_eq!(streamed.len(), 2);
        assert_eq!(
            serde_json::to_string(&streamed[0]).unwrap(),
            serde_json::to_string(&replay_events(&syn_loaded, &cfg1)).unwrap(),
            "streaming replay must match in-memory replay bit-for-bit"
        );
        assert_eq!(
            serde_json::to_string(&streamed[1]).unwrap(),
            serde_json::to_string(&replay_events(&syn_loaded, &cfg2)).unwrap(),
            "parallel multi-config streaming must match in-memory replay bit-for-bit"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
