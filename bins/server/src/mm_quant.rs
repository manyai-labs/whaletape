//! Quantitative market-making primitives (Phase 2 — Papers 1, 2, 3, 4, 5-causal, 8).
//!
//! Strictly enforces every mathematical & empirical guardrail:
//! - **Paper 1 (GLFT, 1105.3115v5):** Exact closed-form bounded-inventory half-spread `\delta_0` and
//!   inventory slope `c_1` using **integer clip counts** (`q = pos_usd / q0`, NOT normalized `u`).
//!   Impact `\hat{\xi}` is estimated **unconditionally** from Binance `@aggTrade` 2s mid response —
//!   NEVER from fill-conditioned `mo_60s` (preventing the quote-starvation widening death spiral).
//! - **Paper 2 (Feys, 2606.01477v3):** Variance-scaled running penalty `\phi_t = 0.5 * \gamma * \sigma_t^2`
//!   and regularized rolling `3×3` realized covariance matrix `\Sigma_t` across BTC/ETH/SOL, giving
//!   exact multi-asset marginal clip risk `q_eff_i = q_i + sum_{j!=i} (\Sigma_{ij}/\Sigma_{ii}) q_j`.
//! - **Papers 3 & 5 (Fodra–Labadie 1206.4810v1 + strictly causal CKS OFI):** Top-5 `@depth5@100ms`
//!   Cont–Kukanov–Stoikov delta-OFI with strictly causal exponential smoothing (ZERO Savitzky–Golay
//!   or centered filters!) mapped via dimensionally consistent CARA shift
//!   `\Delta r_\alpha = clamp((\mu_OFI / (\gamma \sigma_s^2)) * c_1, -0.4 h, +0.4 h)`.
//! - **Paper 8 (Fabre & Muni Toke, 2502.04027v1):** O(1) `<5 µs` zero-return burst detector;
//!   when active (State-3 bursts where L1 book imbalance inverts), disables OFI tightening and widens defensively.
//! - **Paper 4 (Le, 2605.06405v1 + Feys damping):** Volatility-damped 8h funding reservation skew
//!   strictly clamped to `|\Delta r_fund| <= 1.5 bp`.

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const QUANT_SYMBOLS: [&str; 3] = ["BTCUSDT", "ETHUSDT", "SOLUSDT"];
const EIGHT_HOURS_MS: f64 = 8.0 * 3_600_000.0;
const COV_ALPHA: f64 = 2.0 / (300.0 + 1.0);
const COV_SHRINKAGE: f64 = 0.15;
const COV_MIN_SAMPLES: u64 = 30;
const COV_GAP_MS: i64 = 60_000;

/// Maps symbol to index `0..3` for the `3×3` BTC/ETH/SOL covariance matrix.
pub fn symbol_idx(symbol: &str) -> Option<usize> {
    match symbol {
        "BTCUSDT" => Some(0),
        "ETHUSDT" => Some(1),
        "SOLUSDT" => Some(2),
        _ => None,
    }
}

/// Top-5 order-book snapshot from Binance `@depth5@100ms` (sorted best-first on each side).
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Depth5Book {
    pub bids: [(f64, f64); 5],
    pub asks: [(f64, f64); 5],
    pub n_bids: usize,
    pub n_asks: usize,
}

impl Depth5Book {
    pub fn ok(&self) -> bool {
        self.n_bids > 0 && self.n_asks > 0 && self.bids[0].0 > 0.0 && self.asks[0].0 >= self.bids[0].0
    }

    pub fn mid(&self) -> f64 {
        if self.ok() { 0.5 * (self.bids[0].0 + self.asks[0].0) } else { 0.0 }
    }

    /// Total resting quantity on the book at or strictly better than `price` for a passive order
    /// (`is_bid == true`: bids with `p >= price`; `false`: asks with `p <= price`).
    /// Used by Phase 3 deterministic LOB replay for realistic queue-ahead modeling.
    pub fn queue_ahead(&self, is_bid: bool, price: f64) -> f64 {
        if is_bid {
            self.bids[..self.n_bids]
                .iter()
                .filter(|&&(p, _)| p >= price - 1e-9)
                .map(|&(_, q)| q)
                .sum()
        } else {
            self.asks[..self.n_asks]
                .iter()
                .filter(|&&(p, _)| p <= price + 1e-9)
                .map(|&(_, q)| q)
                .sum()
        }
    }
}

/// Parses Binance Futures `<sym>@depth5@100ms` frame (`"e":"depthUpdate"`, `"s":"BTCUSDT"`, `"b":[...]`, `"a":[...]`).
pub fn parse_depth5(text: &str) -> Option<(String, Depth5Book)> {
    let v: Value = serde_json::from_str(text).ok()?;
    let v = v.get("data").unwrap_or(&v);
    let is_depth = v["e"].as_str() == Some("depthUpdate");
    let sym = v["s"].as_str()?;
    let raw_b = v.get("b").or_else(|| v.get("bids"))?.as_array()?;
    let raw_a = v.get("a").or_else(|| v.get("asks"))?.as_array()?;
    if !is_depth && (raw_b.is_empty() || raw_a.is_empty()) {
        return None;
    }
    let parse_side = |arr: &[Value]| -> ([(f64, f64); 5], usize) {
        let mut out = [(0.0, 0.0); 5];
        let mut n = 0usize;
        for row in arr.iter().take(5) {
            let Some(pair) = row.as_array() else { continue };
            if pair.len() < 2 {
                continue;
            }
            let p = pair[0].as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| pair[0].as_f64());
            let q = pair[1].as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| pair[1].as_f64());
            if let (Some(p), Some(q)) = (p, q)
                && p.is_finite()
                && p > 0.0
                && q.is_finite()
                && q >= 0.0
            {
                out[n] = (p, q);
                n += 1;
            }
        }
        (out, n)
    };
    let (bids, n_bids) = parse_side(raw_b);
    let (asks, n_asks) = parse_side(raw_a);
    let book = Depth5Book { bids, asks, n_bids, n_asks };
    book.ok().then(|| (sym.to_owned(), book))
}

/// Strictly causal multi-level Cont–Kukanov–Stoikov delta-OFI tracker (Papers 3 & 5-causal).
///
/// Zero Savitzky–Golay or centered smoothing: every feature and online ridge weight uses only
/// observations at `t <= now`.
#[derive(Clone, Debug)]
pub struct CausalOfi {
    prev: Option<Depth5Book>,
    /// Exponentially smoothed multi-level delta-OFI (`tau = 1500 ms`).
    ofi_ewma: f64,
    /// Exponentially smoothed scale (sum of depth volume) for dimensionless normalization.
    vol_ewma: f64,
    last_at: i64,
    /// Pending causal observations `(at, mid_0, z_ofi)` awaiting 2s mid-price outcome for online ridge slope.
    pending: VecDeque<(i64, f64, f64)>,
    /// Online causal EWMA regression `E[z * r_2s] / (E[z^2] + lambda)` in `(bp/s) per unit z_ofi`.
    ewma_xz: f64,
    ewma_zz: f64,
    samples: u64,
    /// Prior slope (bp/s per unit normalized OFI) blended until online calibration warms up.
    prior_slope_bps_s: f64,
}

impl Default for CausalOfi {
    fn default() -> Self {
        Self {
            prev: None,
            ofi_ewma: 0.0,
            vol_ewma: 0.0,
            last_at: 0,
            pending: VecDeque::new(),
            ewma_xz: 0.0,
            ewma_zz: 0.0,
            samples: 0,
            prior_slope_bps_s: 0.35,
        }
    }
}

impl CausalOfi {
    const TAU_MS: f64 = 1_500.0;
    const HORIZON_MS: i64 = 2_000;
    const RIDGE_LAMBDA: f64 = 0.25;
    const SLOPE_ALPHA: f64 = 0.01;
    const LEVEL_WEIGHTS: [f64; 5] = [1.0, 0.5, 0.25, 0.125, 0.0625];

    /// Updates strictly causal L1–L5 delta-OFI from a new top-5 depth snapshot at `now`.
    pub fn on_depth5(&mut self, cur: Depth5Book, now: i64) {
        if !cur.ok() {
            return;
        }
        let mid = cur.mid();
        self.grade_pending(mid, now);

        let dt = (now - self.last_at).max(0) as f64;
        let fade = if self.last_at > 0 && dt < 60_000.0 { (-dt / Self::TAU_MS).exp() } else { 0.0 };

        if let Some(prev) = self.prev {
            let levels = cur.n_bids.min(prev.n_bids).min(cur.n_asks).min(prev.n_asks).min(5);
            let mut delta_ofi = 0.0;
            let mut level_vol = 0.0;
            for l in 0..levels {
                let w = Self::LEVEL_WEIGHTS[l];
                let (bp, bq) = cur.bids[l];
                let (pbp, pbq) = prev.bids[l];
                let e_b = if bp > pbp {
                    bq
                } else if (bp - pbp).abs() < 1e-12 {
                    bq - pbq
                } else {
                    -pbq
                };

                let (ap, aq) = cur.asks[l];
                let (pap, paq) = prev.asks[l];
                let e_a = if ap < pap {
                    aq
                } else if (ap - pap).abs() < 1e-12 {
                    aq - paq
                } else {
                    -paq
                };

                delta_ofi += w * (e_b - e_a);
                level_vol += w * 0.5 * (bq + aq + pbq + paq);
            }
            self.ofi_ewma = self.ofi_ewma * fade + delta_ofi;
            self.vol_ewma = if self.vol_ewma <= 0.0 {
                level_vol
            } else {
                self.vol_ewma * fade + level_vol * (1.0 - fade).max(0.05)
            };
        } else {
            let mut init_vol = 0.0;
            let levels = cur.n_bids.min(cur.n_asks).min(5);
            for l in 0..levels {
                init_vol += Self::LEVEL_WEIGHTS[l] * (cur.bids[l].1 + cur.asks[l].1);
            }
            self.vol_ewma = init_vol;
        }
        self.prev = Some(cur);
        self.last_at = now;

        // Sample causal observation at most every 500ms for online ridge slope updates.
        let z = self.normalized_ofi(now);
        if self.pending.back().is_none_or(|(t, _, _)| now >= *t + 500) {
            self.pending.push_back((now, mid, z));
            while self.pending.len() > 64 {
                self.pending.pop_front();
            }
        }
    }

    fn grade_pending(&mut self, mid_now: f64, now: i64) {
        while let Some(&(t0, mid0, z0)) = self.pending.front() {
            if now < t0 + Self::HORIZON_MS {
                break;
            }
            self.pending.pop_front();
            if mid0 <= 0.0 || mid_now <= 0.0 {
                continue;
            }
            let dt_s = ((now - t0).max(1) as f64) / 1_000.0;
            let ret_bps_s = (((mid_now - mid0) / mid0) * 1e4 / dt_s).clamp(-25.0, 25.0);
            if self.samples == 0 {
                self.ewma_xz = z0 * ret_bps_s;
                self.ewma_zz = z0 * z0;
            } else {
                self.ewma_xz = (1.0 - Self::SLOPE_ALPHA) * self.ewma_xz + Self::SLOPE_ALPHA * (z0 * ret_bps_s);
                self.ewma_zz = (1.0 - Self::SLOPE_ALPHA) * self.ewma_zz + Self::SLOPE_ALPHA * (z0 * z0);
            }
            self.samples += 1;
        }
    }

    /// Dimensionless strictly causal OFI in `[-1, +1]`, continuously decayed to `now`.
    pub fn normalized_ofi(&self, now: i64) -> f64 {
        if self.last_at == 0 || self.vol_ewma <= 1e-12 {
            return 0.0;
        }
        let dt = (now - self.last_at).max(0) as f64;
        let decayed = self.ofi_ewma * (-dt / Self::TAU_MS).exp();
        (decayed / (self.vol_ewma + 1e-9)).clamp(-1.0, 1.0)
    }

    /// Online causal ridge slope `(bp/s per unit z_ofi)`, clamped non-negative (`[0.0, 2.0]`).
    pub fn slope_bps_s(&self) -> f64 {
        let est = (self.ewma_xz / (self.ewma_zz + Self::RIDGE_LAMBDA)).clamp(0.0, 2.0);
        let w = (self.samples as f64 / 60.0).min(1.0);
        (1.0 - w) * self.prior_slope_bps_s + w * est
    }

    /// Strictly causal expected mid drift `\mu_OFI` in `bp / s`.
    pub fn drift_bps_per_s(&self, now: i64) -> f64 {
        self.normalized_ofi(now) * self.slope_bps_s()
    }
}

/// Paper 1 Prop 5 — **Unconditional** trade-impact estimator `\hat{\xi}` (in bp).
///
/// Estimated strictly from public Binance `@aggTrade` prints and their 2s mid-price response,
/// NEVER from fill-conditioned `mo_60s` (which causes a quote-starvation widening death spiral).
#[derive(Clone, Debug)]
pub struct ImpactEstimator {
    pending: VecDeque<(i64, f64, f64)>,
    xi_ewma_bps: f64,
    samples: u64,
}

impl Default for ImpactEstimator {
    fn default() -> Self {
        Self { pending: VecDeque::new(), xi_ewma_bps: 0.5, samples: 0 }
    }
}

impl ImpactEstimator {
    const HORIZON_MS: i64 = 2_000;
    const ALPHA: f64 = 0.02;

    pub fn on_trade(&mut self, mid: f64, usd: f64, buyer_took: bool, now: i64) {
        if !(mid.is_finite() && mid > 0.0 && usd.is_finite() && usd >= 1_000.0) {
            return;
        }
        let dir = if buyer_took { 1.0 } else { -1.0 };
        // Subsample at most every 250ms to bound memory and avoid counting one sweep 20x.
        if self.pending.back().is_none_or(|(t, _, _)| now >= *t + 250) {
            self.pending.push_back((now, mid, dir));
            while self.pending.len() > 64 {
                self.pending.pop_front();
            }
        }
    }

    pub fn on_mid(&mut self, mid_now: f64, now: i64) {
        if !(mid_now.is_finite() && mid_now > 0.0) {
            return;
        }
        while let Some(&(t0, mid0, dir)) = self.pending.front() {
            if now < t0 + Self::HORIZON_MS {
                break;
            }
            self.pending.pop_front();
            if mid0 <= 0.0 {
                continue;
            }
            let resp = (dir * (mid_now - mid0) / mid0 * 1e4).clamp(-20.0, 20.0);
            self.xi_ewma_bps = (1.0 - Self::ALPHA) * self.xi_ewma_bps + Self::ALPHA * resp.max(0.0);
            self.samples += 1;
        }
    }

    /// Unconditional estimated adverse trade impact `\hat{\xi}` in bp, clamped to `[0.0, 4.0]`.
    pub fn xi_bps(&self) -> f64 {
        self.xi_ewma_bps.clamp(0.0, 4.0)
    }
}

/// Paper 8 — `<5 µs` O(1) Zero-Return Burst Detector (Fabre & Muni Toke, `2502.04027v1`).
///
/// Detects high-intensity State-3 zero-return book churn clusters where L1 order-book imbalance
/// **inverts** (Fig. 9). When active, quoting disables microprice/OFI tightening and widens defensively.
#[derive(Clone, Debug, Default)]
pub struct ZeroReturnBurst {
    prev_mid: f64,
    last_at: i64,
    fast_zero: f64,
    slow_zero: f64,
    fast_move: f64,
    samples: u64,
    active: bool,
    triggers: u64,
}

impl ZeroReturnBurst {
    const TAU_FAST_MS: f64 = 500.0;
    const TAU_SLOW_MS: f64 = 30_000.0;
    const MIN_SAMPLES: u64 = 50;

    pub fn on_book(&mut self, mid: f64, now: i64) -> bool {
        if !(mid.is_finite() && mid > 0.0) {
            return self.active;
        }
        if self.last_at == 0 || now - self.last_at > 60_000 {
            self.prev_mid = mid;
            self.last_at = now;
            self.fast_zero = 0.0;
            self.fast_move = 0.0;
            self.active = false;
            return false;
        }
        let dt = (now - self.last_at).max(0) as f64;
        let f_fast = (-dt / Self::TAU_FAST_MS).exp();
        let f_slow = (-dt / Self::TAU_SLOW_MS).exp();
        self.fast_zero *= f_fast;
        self.slow_zero *= f_slow;
        self.fast_move *= f_fast;

        let zero_return = (mid - self.prev_mid).abs() <= 1e-12;
        if zero_return {
            self.fast_zero += 1.0;
            self.slow_zero += 1.0;
        } else {
            self.fast_move += 1.0;
        }
        self.prev_mid = mid;
        self.last_at = now;
        self.samples += 1;

        let rate_fast = self.fast_zero / (Self::TAU_FAST_MS / 1_000.0);
        let rate_slow = (self.slow_zero / (Self::TAU_SLOW_MS / 1_000.0)).max(2.0);
        let zero_frac = self.fast_zero / (self.fast_zero + self.fast_move + 1.0);

        if self.samples >= Self::MIN_SAMPLES {
            if !self.active && rate_fast >= 4.0 * rate_slow && self.fast_zero >= 8.0 && zero_frac >= 0.75 {
                self.active = true;
                self.triggers += 1;
            } else if self.active && (rate_fast < 2.0 * rate_slow || zero_frac < 0.55) {
                self.active = false;
            }
        }
        self.active
    }

    /// Evaluates whether a burst is still active after continuous decay to `now`.
    pub fn is_active(&self, now: i64) -> bool {
        if !self.active || self.last_at == 0 {
            return false;
        }
        let dt = (now - self.last_at).max(0) as f64;
        let fast = self.fast_zero * (-dt / Self::TAU_FAST_MS).exp();
        let slow = self.slow_zero * (-dt / Self::TAU_SLOW_MS).exp();
        let rate_fast = fast / (Self::TAU_FAST_MS / 1_000.0);
        let rate_slow = (slow / (Self::TAU_SLOW_MS / 1_000.0)).max(2.0);
        rate_fast >= 2.0 * rate_slow
    }

    pub fn triggers(&self) -> u64 {
        self.triggers
    }
}

/// Paper 2 (Feys `2606.01477v3`, Theorem 49) — Rolling regularized `3×3` realized covariance `\Sigma_t`
/// in `bp² / s` across `(BTCUSDT, ETHUSDT, SOLUSDT)`.
///
/// Uses synchronized 1-second wall-clock buckets so asynchronous arrivals across BTC/ETH/SOL never
/// introduce 1-tick phase-lag sign inversions in cross-asset covariance.
#[derive(Clone, Debug)]
pub struct CovarianceTracker {
    bucket_id: i64,
    bucket_mid: [f64; 3],
    prev_bucket_id: i64,
    prev_bucket_mid: [f64; 3],
    cov: [[f64; 3]; 3],
    samples: u64,
}

impl Default for CovarianceTracker {
    fn default() -> Self {
        Self {
            bucket_id: -1,
            bucket_mid: [0.0; 3],
            prev_bucket_id: -1,
            prev_bucket_mid: [0.0; 3],
            cov: [[0.0; 3]; 3],
            samples: 0,
        }
    }
}

impl CovarianceTracker {
    /// Updates live mid for `symbol` and flushes synchronized 1-second buckets into the `3×3` covariance matrix.
    pub fn on_mid(&mut self, symbol: &str, mid: f64, now: i64) {
        let Some(idx) = symbol_idx(symbol) else { return };
        if !(mid.is_finite() && mid > 0.0) {
            return;
        }
        let b = now.div_euclid(1_000);
        if self.bucket_id >= 0 && b > self.bucket_id {
            // Finalize the completed synchronized bucket BEFORE writing the new second's price!
            if self.bucket_mid.iter().all(|&m| m > 0.0) {
                let dt_ms = (self.bucket_id - self.prev_bucket_id) * 1_000;
                if self.prev_bucket_id >= 0 && dt_ms > 0 && dt_ms <= COV_GAP_MS {
                    let dt_s = (dt_ms as f64) / 1_000.0;
                    let mut r = [0.0f64; 3];
                    for ((slot, &cur), &prev) in r.iter_mut().zip(self.bucket_mid.iter()).zip(self.prev_bucket_mid.iter()) {
                        *slot = ((cur / prev).ln() * 1e4).clamp(-200.0, 200.0);
                    }
                    for (i, row) in self.cov.iter_mut().enumerate() {
                        for (j, cell) in row.iter_mut().enumerate() {
                            let sample = (r[i] * r[j]) / dt_s;
                            *cell = if self.samples == 0 {
                                sample
                            } else {
                                *cell + (sample - *cell) * COV_ALPHA
                            };
                        }
                    }
                    self.samples += 1;
                }
                self.prev_bucket_mid = self.bucket_mid;
                self.prev_bucket_id = self.bucket_id;
            }
            self.bucket_id = b;
        } else if self.bucket_id < 0 {
            self.bucket_id = b;
        }
        self.bucket_mid[idx] = mid;
    }

    pub fn ready(&self) -> bool {
        self.samples >= COV_MIN_SAMPLES
    }

    /// Shrinkage-regularized `3×3` covariance matrix `\Sigma_t` (`bp²/s`, guaranteed PSD).
    pub fn matrix(&self) -> [[f64; 3]; 3] {
        let mut out = self.cov;
        for (i, row) in out.iter_mut().enumerate() {
            for (j, cell) in row.iter_mut().enumerate() {
                if i == j {
                    *cell = cell.max(1e-6);
                } else {
                    *cell *= 1.0 - COV_SHRINKAGE;
                }
            }
        }
        out
    }

    /// Paper 2 Theorem 49 multi-asset effective clip inventory for asset `idx` given the portfolio
    /// integer-clip vector `q_clips = [q_BTC, q_ETH, q_SOL]`:
    /// `q_eff_i = q_i + sum_{j != i} (\Sigma_{ij} / \Sigma_{ii}) * q_j`.
    /// Falls back smoothly to static beta ratios before 30 joint samples.
    pub fn effective_clips(&self, idx: usize, q_clips: [f64; 3], static_betas: [f64; 3]) -> f64 {
        let mut q_eff = q_clips[idx];
        if !self.ready() {
            let bi = static_betas[idx].max(0.1);
            for j in 0..3 {
                if j != idx {
                    // Conservative 0.5x prior correlation fallback before covariance warms up.
                    q_eff += 0.5 * (static_betas[j] / bi) * q_clips[j];
                }
            }
            return q_eff;
        }
        let sig = self.matrix();
        let var_i = sig[idx][idx].max(1e-4);
        for j in 0..3 {
            if j != idx {
                let hedge_ratio = (sig[idx][j] / var_i).clamp(-2.0, 2.0);
                q_eff += hedge_ratio * q_clips[j];
            }
        }
        q_eff
    }

    /// JSON summary of realized volatilities & pairwise correlations for observability.
    pub fn status_json(&self) -> Value {
        let sig = self.matrix();
        let corr = |i: usize, j: usize| -> f64 {
            let d = (sig[i][i] * sig[j][j]).sqrt();
            if d > 1e-9 { (sig[i][j] / d).clamp(-1.0, 1.0) } else { 0.0 }
        };
        json!({
            "ready": self.ready(),
            "samples": self.samples,
            "corrBtcEth": corr(0, 1),
            "corrBtcSol": corr(0, 2),
            "corrEthSol": corr(1, 2),
            "varBps2PerSec": [sig[0][0], sig[1][1], sig[2][2]],
        })
    }
}

/// Paper 1 (GLFT) + Paper 2 (Feys) + Paper 3 (CARA drift) + Paper 4 (Feys-damped funding) + Paper 8 (burst)
/// closed-form quote computation output.
#[derive(Clone, Copy, Debug)]
#[allow(dead_code)]
pub struct GlftQuote {
    /// Optimal symmetric half-spread `\delta_0 + 0.5 * c_1 + 0.5 * \hat{\xi}` (in bp, clamped >= floor).
    pub base_half_bps: f64,
    /// Inventory slope `c_1` in bp per integer clip.
    pub c1_bps: f64,
    /// Feys variance-scaled running penalty `\phi_t = 0.5 * \gamma * \sigma_s^2` (bp/s per clip).
    pub phi_t: f64,
    /// Total reservation shift in bp (`> 0` shifts quotes DOWN to shed long / pay funding; `< 0` shifts UP).
    pub raw_shift_bps: f64,
    /// Bounded CARA OFI drift adjustment `\Delta r_\alpha` (in bp; positive = bullish lift).
    pub ofi_shift_bps: f64,
    /// Feys-damped funding reservation shift `\Delta r_fund` (in bp; positive = longs pay -> shift quotes down).
    pub funding_shift_bps: f64,
}

/// Paper 4 + Paper 2: Feys-damped perpetual funding reservation skew, strictly clamped to `[-1.5, +1.5]` bp.
///
/// Positive `funding_rate_8h` (longs pay shorts) produces a positive shift (lowers quotes to lean short
/// and collect carry); volatility damping `1 / (1 + var_s / 4)` prevents constant-`\phi` stress blowups.
pub fn feys_funding_skew_bps(funding_rate_8h: f64, next_funding_ms: i64, now: i64, var_s: f64) -> f64 {
    if !(funding_rate_8h.is_finite() && var_s.is_finite()) {
        return 0.0;
    }
    let rem_ms = if next_funding_ms > now {
        ((next_funding_ms - now) as f64).clamp(0.0, EIGHT_HOURS_MS)
    } else {
        EIGHT_HOURS_MS * 0.5
    };
    let progress = 1.0 - rem_ms / EIGHT_HOURS_MS;
    let countdown_w = 0.35 + 0.65 * progress * progress;
    let vol_damp = 1.0 / (1.0 + var_s.max(0.0) / 4.0);
    (funding_rate_8h * 1e4 * countdown_w * vol_damp).clamp(-1.5, 1.5)
}

/// Computes exact bounded-inventory GLFT spread & skew using **integer clip counts** `q_eff_clips`,
/// Paper 1 Prop 5 unconditional impact `xi_bps`, Paper 3 dimensional-safe CARA OFI drift,
/// Paper 4 Feys-damped funding skew, and Paper 8 zero-return burst protection.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn compute_glft_quote(
    gamma: f64,
    kappa: f64,
    arrival_a: f64,
    var_s: f64,
    q_eff_clips: f64,
    xi_bps: f64,
    mu_ofi_bps_s: f64,
    funding_rate_8h: f64,
    next_funding_ms: i64,
    now: i64,
    burst_active: bool,
    floor_bps: f64,
    max_half_bps: f64,
    spread_mult: f64,
) -> GlftQuote {
    compute_glft_quote_opts(
        gamma,
        kappa,
        arrival_a,
        var_s,
        q_eff_clips,
        xi_bps,
        mu_ofi_bps_s,
        funding_rate_8h,
        next_funding_ms,
        now,
        burst_active,
        floor_bps,
        max_half_bps,
        spread_mult,
        1.0,
    )
}

/// Extended GLFT quote computation with explicit CARA OFI multiplier `ofi_mult` (`0.0` disables OFI shift).
#[allow(clippy::too_many_arguments)]
pub fn compute_glft_quote_opts(
    gamma: f64,
    kappa: f64,
    arrival_a: f64,
    var_s: f64,
    q_eff_clips: f64,
    xi_bps: f64,
    mu_ofi_bps_s: f64,
    funding_rate_8h: f64,
    next_funding_ms: i64,
    now: i64,
    burst_active: bool,
    floor_bps: f64,
    max_half_bps: f64,
    spread_mult: f64,
    ofi_mult: f64,
) -> GlftQuote {
    let g = gamma.max(1e-4);
    let k = kappa.max(1e-4);
    let a = arrival_a.clamp(0.01, 2.0);
    let vs = var_s.max(0.05);

    // Paper 1 exact asymptotic GLFT constants:
    // delta_0 = (1 / gamma) * ln(1 + gamma / kappa)
    // c_1     = sqrt((sigma_s^2 * gamma / (2 * kappa * A)) * (1 + gamma / kappa)^(1 + kappa / gamma))
    let ratio = 1.0 + g / k;
    let delta_0 = (1.0 / g) * ratio.ln();
    let c1_bps = ((vs * g) / (2.0 * k * a) * ratio.powf(1.0 + k / g)).sqrt().clamp(0.5, 40.0);

    // Paper 2 Feys variance-scaled running penalty: phi_t = 0.5 * gamma * sigma_s^2.
    let phi_t = 0.5 * g * vs;

    // Paper 1 Prop 5: unconditional trade impact buffer `0.5 * xi_bps`.
    let base_raw = (delta_0 + 0.5 * c1_bps + 0.5 * xi_bps.clamp(0.0, 4.0)) * spread_mult;
    let base_half_bps = base_raw.clamp(floor_bps, max_half_bps);

    // Paper 3 dimensionally consistent CARA drift adjustment:
    //   Delta r_alpha = clamp((mu_OFI * ofi_mult / (gamma * sigma_s^2)) * c_1, -0.4 h, +0.4 h)
    // Paper 8: ZERO OUT OFI tightening during State-3 zero-return bursts (L1 imbalance inverts!).
    let ofi_shift_bps = if burst_active || ofi_mult.abs() < 1e-9 {
        0.0
    } else {
        ((mu_ofi_bps_s * ofi_mult / (g * vs)) * c1_bps).clamp(-0.4 * base_half_bps, 0.4 * base_half_bps)
    };

    // Paper 4 + Paper 2 Feys-damped funding skew (<= 1.5 bp).
    let funding_shift_bps = feys_funding_skew_bps(funding_rate_8h, next_funding_ms, now, vs);

    // Inventory skew in exact clip units: `q_eff_clips * c_1`
    // Positive shift moves quotes DOWN (shed long / pay funding); bullish OFI shifts UP (`-ofi_shift_bps`).
    let raw_shift_bps = q_eff_clips * c1_bps - ofi_shift_bps + funding_shift_bps;

    GlftQuote {
        base_half_bps,
        c1_bps,
        phi_t,
        raw_shift_bps,
        ofi_shift_bps,
        funding_shift_bps,
    }
}

/// Paper 7 (Raheman et al. `2204.13265`, redesigned to eliminate trailing-ROI whipsaw):
/// Regime-aware meta-allocator that ranks strategies strictly on **beta-hedged 60s markout Sharpe**
/// (after VIP-0 maker fee) with `min_fills >= 20`, observable volatility regime awareness,
/// **>= 30-minute switch hysteresis**, and **>= +0.15 Sharpe lead** required to dethrone the champion.
#[derive(Clone, Debug)]
pub struct MetaCandidate {
    pub strategy: &'static str,
    pub graded_60s: usize,
    pub vw_mo60s_bps: f64,
    pub sharpe_60s: Option<f64>,
    pub healthy: bool,
}

#[derive(Clone, Debug)]
pub struct MetaAllocator {
    champion: &'static str,
    last_switch_at: i64,
    switches: u64,
}

impl Default for MetaAllocator {
    fn default() -> Self {
        Self { champion: "glft", last_switch_at: 0, switches: 0 }
    }
}

impl MetaAllocator {
    pub const HYSTERESIS_MS: i64 = 30 * 60_000;
    pub const MIN_GRADED_FILLS: usize = 20;
    pub const MIN_SHARPE_LEAD: f64 = 0.15;

    /// Classifies observable volatility regime from BTC 1m vol and optional 24h median.
    pub fn classify_regime(vol_1m_bps: Option<f64>, median_1m_bps: Option<f64>) -> &'static str {
        let Some(v) = vol_1m_bps else { return "warming" };
        let ratio = median_1m_bps.filter(|&m| m > 0.5).map_or(v / 10.0, |m| v / m);
        if ratio >= 3.0 {
            "stressed"
        } else if ratio >= 1.75 {
            "elevated"
        } else if ratio <= 0.70 {
            "calm"
        } else {
            "normal"
        }
    }

    /// Evaluates candidates (in advisory/shadow mode), returning `(champion, weights_json, summary_json)`.
    pub fn evaluate(&mut self, candidates: &[MetaCandidate], regime: &'static str, now: i64) -> Value {
        // Score each candidate strictly by risk-adjusted net-of-fee 60s markout Sharpe (NEVER raw ROI).
        let score_of = |c: &MetaCandidate| -> Option<f64> {
            if !c.healthy || c.graded_60s < Self::MIN_GRADED_FILLS {
                return None;
            }
            let s = c.sharpe_60s?;
            if !s.is_finite() {
                return None;
            }
            // Adjust raw mo_60s Sharpe slightly by whether VW mo_60s clears VIP-0 (2.0 bp)
            // so negative-edge strategies never win purely on tight variance around a negative mean.
            let fee_bonus = ((c.vw_mo60s_bps - 2.0) / 10.0).clamp(-0.5, 0.5);
            Some(s + fee_bonus)
        };

        let scored: Vec<(&'static str, Option<f64>, &MetaCandidate)> =
            candidates.iter().map(|c| (c.strategy, score_of(c), c)).collect();

        let best = scored
            .iter()
            .filter_map(|&(st, sc, _)| sc.map(|v| (st, v)))
            .max_by(|a, b| a.1.total_cmp(&b.1));

        let cur_entry = scored.iter().find(|&&(st, _, _)| st == self.champion);
        let cur_healthy = cur_entry.is_some_and(|(_, _, c)| c.healthy);
        let cur_score = cur_entry.and_then(|(_, sc, _)| *sc);

        let dwell_elapsed = self.last_switch_at == 0 || now >= self.last_switch_at + Self::HYSTERESIS_MS;
        let mut reason = "holding_champion";

        if let Some((best_st, best_sc)) = best {
            if best_st != self.champion {
                if !cur_healthy {
                    self.champion = best_st;
                    self.last_switch_at = now;
                    self.switches += 1;
                    reason = "prior_champion_unhealthy";
                } else if dwell_elapsed {
                    let lead = cur_score.map_or(best_sc, |cs| best_sc - cs);
                    if lead >= Self::MIN_SHARPE_LEAD && best_sc > 0.0 {
                        self.champion = best_st;
                        self.last_switch_at = now;
                        self.switches += 1;
                        reason = "sharpe_lead_switch";
                    } else {
                        reason = "lead_below_hysteresis_margin";
                    }
                } else {
                    reason = "hysteresis_cooldown";
                }
            }
        } else {
            reason = "warming_min_fills";
        }

        // Advisory weights: positive-score healthy strategies receive proportional weight;
        // if none are warmed up / positive yet, 100% stays on the current champion.
        let pos_sum: f64 = scored.iter().filter_map(|(_, sc, _)| sc.filter(|&v| v > 0.0)).sum();
        let mut weights = serde_json::Map::new();
        for &(st, sc, _) in &scored {
            let w = if pos_sum > 0.0 {
                sc.filter(|&v| v > 0.0).unwrap_or(0.0) / pos_sum
            } else if st == self.champion {
                1.0
            } else {
                0.0
            };
            weights.insert(st.to_string(), json!((w * 1000.0).round() / 1000.0));
        }
        let cooldown_rem_sec = if self.last_switch_at > 0 && now < self.last_switch_at + Self::HYSTERESIS_MS {
            (self.last_switch_at + Self::HYSTERESIS_MS - now) / 1_000
        } else {
            0
        };

        json!({
            "mode": "advisory",
            "regime": regime,
            "champion": self.champion,
            "reason": reason,
            "switches": self.switches,
            "cooldownRemSec": cooldown_rem_sec,
            "minFills": Self::MIN_GRADED_FILLS,
            "minSharpeLead": Self::MIN_SHARPE_LEAD,
            "hysteresisMin": Self::HYSTERESIS_MS / 60_000,
            "weights": Value::Object(weights),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glft_integer_clip_units_and_dimensional_sanity_across_vol_regimes() {
        // Normal vol: 12 bp/min -> var_s = 2.4 bp²/s
        let calm = compute_glft_quote(0.08, 0.14, 0.08, 0.6, 0.0, 0.5, 0.0, 0.0, 0, 1_000, false, 6.0, 100.0, 1.0);
        let norm = compute_glft_quote(0.08, 0.14, 0.08, 2.4, 0.0, 0.5, 0.0, 0.0, 0, 1_000, false, 6.0, 100.0, 1.0);
        let stress = compute_glft_quote(0.08, 0.14, 0.08, 15.0, 0.0, 0.5, 0.0, 0.0, 0, 1_000, false, 6.0, 100.0, 1.0);

        assert!(calm.base_half_bps >= 6.0 && calm.base_half_bps < norm.base_half_bps);
        assert!(norm.base_half_bps > 7.5 && norm.base_half_bps < 12.0, "norm half = {}", norm.base_half_bps);
        assert!(norm.phi_t > calm.phi_t && stress.phi_t > norm.phi_t, "Feys phi_t scales linearly with variance");
        assert!((norm.funding_shift_bps).abs() < 1e-12);
        assert!(stress.base_half_bps > norm.base_half_bps + 3.0, "stress widens cleanly: {}", stress.base_half_bps);

        // Integer clip count q = +1 vs q = +3 produces 3x stronger reservation shift (never 5x under-skewed).
        let q1 = compute_glft_quote(0.08, 0.14, 0.08, 2.4, 1.0, 0.5, 0.0, 0.0, 0, 1_000, false, 6.0, 100.0, 1.0);
        let q3 = compute_glft_quote(0.08, 0.14, 0.08, 2.4, 3.0, 0.5, 0.0, 0.0, 0, 1_000, false, 6.0, 100.0, 1.0);
        assert!((q3.raw_shift_bps - 3.0 * q1.raw_shift_bps).abs() < 1e-9);
        assert!(q1.c1_bps > 4.0 && q1.c1_bps < 7.0, "c1 = {:.2} bp/clip", q1.c1_bps);

        // Paper 3 OFI drift clamp: extreme mu_ofi never exceeds +/- 0.4 * base_half_bps.
        let extreme_ofi = compute_glft_quote(0.08, 0.14, 0.08, 2.4, 0.0, 0.5, 50.0, 0.0, 0, 1_000, false, 6.0, 100.0, 1.0);
        assert!((extreme_ofi.ofi_shift_bps - 0.4 * extreme_ofi.base_half_bps).abs() < 1e-9);
        assert!(extreme_ofi.raw_shift_bps < 0.0, "bullish OFI lifts quotes (negative raw_shift)");

        // Paper 8 burst active: MUST zero out OFI drift to avoid L1 imbalance inversion!
        let burst = compute_glft_quote(0.08, 0.14, 0.08, 2.4, 0.0, 0.5, 50.0, 0.0, 0, 1_000, true, 6.0, 100.0, 1.0);
        assert_eq!(burst.ofi_shift_bps, 0.0);
    }

    #[test]
    fn feys_3x3_covariance_computes_live_cross_asset_hedge_clips() {
        let mut cov = CovarianceTracker::default();
        let (mut btc, mut eth, mut sol) = (100_000.0, 2_000.0, 100.0);
        // Feed 40 joint 1s samples where ETH moves 1.0x BTC and SOL moves 1.5x BTC (highly correlated).
        for i in 0..45 {
            let t = 1_000 + i * 1_000;
            let step = if i % 2 == 0 { 0.0010 } else { -0.0008 };
            btc *= 1.0 + step;
            eth *= 1.0 + step * 1.0;
            sol *= 1.0 + step * 1.5;
            cov.on_mid("BTCUSDT", btc, t);
            cov.on_mid("ETHUSDT", eth, t);
            cov.on_mid("SOLUSDT", sol, t);
        }
        assert!(cov.ready());
        // Holding +2 clips BTC while SOL is flat (`q = [2, 0, 0]`) yields positive effective clip risk on SOL!
        let q_sol_eff = cov.effective_clips(2, [2.0, 0.0, 0.0], [1.0, 1.0, 1.2]);
        assert!(q_sol_eff > 0.8 && q_sol_eff < 2.0, "correlated BTC long induces SOL effective clips: {q_sol_eff:.3}");
    }

    #[test]
    fn strictly_causal_depth5_ofi_and_zero_return_burst_detector() {
        let frame1 = r#"{"e":"depthUpdate","s":"BTCUSDT","b":[["100000.0","5.0"],["99999.9","3.0"],["99999.8","2.0"],["99999.7","1.0"],["99999.6","1.0"]],"a":[["100000.1","5.0"],["100000.2","3.0"],["100000.3","2.0"],["100000.4","1.0"],["100000.5","1.0"]]}"#;
        let frame2 = r#"{"e":"depthUpdate","s":"BTCUSDT","b":[["100000.0","15.0"],["99999.9","8.0"],["99999.8","2.0"],["99999.7","1.0"],["99999.6","1.0"]],"a":[["100000.1","1.0"],["100000.2","1.0"],["100000.3","2.0"],["100000.4","1.0"],["100000.5","1.0"]]}"#;
        let (s1, d1) = parse_depth5(frame1).expect("depth5 frame1");
        let (_, d2) = parse_depth5(frame2).expect("depth5 frame2");
        assert_eq!(s1, "BTCUSDT");
        assert!((d1.queue_ahead(true, 99_999.9) - 8.0).abs() < 1e-9);

        let mut ofi = CausalOfi::default();
        ofi.on_depth5(d1, 10_000);
        ofi.on_depth5(d2, 10_100);
        assert!(ofi.normalized_ofi(10_100) > 0.3, "bid reload + ask depletion => strong positive causal OFI");
        assert!(ofi.drift_bps_per_s(10_100) > 0.1);
        // Decays cleanly with zero future leakage.
        assert!(ofi.normalized_ofi(20_000).abs() < 0.01);

        // Paper 8 zero-return burst detector: calm baseline -> sudden 25 zero-return ticks in 250ms triggers!
        let mut burst = ZeroReturnBurst::default();
        let mut t = 1_000;
        for i in 0..60 {
            let m = 100_000.0 + (i % 2) as f64 * 0.1;
            burst.on_book(m, t);
            t += 500;
        }
        assert!(!burst.is_active(t), "calm alternating ticks should not trigger burst");
        for _ in 0..25 {
            t += 10;
            burst.on_book(100_000.0, t);
        }
        assert!(burst.is_active(t), "25 zero-return ticks in 250ms must trigger State-3 burst");
        assert!(!burst.is_active(t + 3_000), "burst clears continuously after quiet decay");
    }

    #[test]
    fn feys_funding_skew_is_bounded_and_vol_damped() {
        let now = 10_000_000;
        // Extreme +0.10% (10 bp / 8h) funding right before settlement -> still strictly clamped <= 1.5 bp!
        let near = feys_funding_skew_bps(0.0010, now + 60_000, now, 1.0);
        assert!((near - 1.5).abs() < 1e-9, "must clamp at 1.5 bp, got {near}");

        // High-vol damping: same +0.02% funding produces much smaller skew in stress (var_s = 25) than calm (var_s = 1).
        let calm_s = feys_funding_skew_bps(0.0002, now + 60_000, now, 1.0);
        let stress_s = feys_funding_skew_bps(0.0002, now + 60_000, now, 25.0);
        assert!(calm_s > stress_s * 3.0, "Feys vol damping cuts funding skew in stress: calm={calm_s:.3} stress={stress_s:.3}");

        // Negative funding (shorts pay longs) produces negative skew (lifts quotes to lean long).
        let neg = feys_funding_skew_bps(-0.0002, now + 60_000, now, 1.0);
        assert!((-1.5..-0.5).contains(&neg));
    }

    #[test]
    fn unconditional_impact_estimator_tracks_positive_trade_impact() {
        let mut imp = ImpactEstimator::default();
        // Buyers sweep -> 2s later mid is +3 bp higher -> xi_ewma moves up from 0.5 bp toward 3 bp.
        for i in 0..50 {
            let t = 1_000 + i * 3_000;
            imp.on_trade(100_000.0, 25_000.0, true, t);
            imp.on_mid(100_030.0, t + 2_100);
        }
        assert!(imp.xi_bps() > 1.5 && imp.xi_bps() <= 4.0, "unconditional xi_bps = {}", imp.xi_bps());
    }

    #[test]
    fn paper7_meta_allocator_enforces_30m_hysteresis_and_sharpe_lead() {
        let mut ma = MetaAllocator::default();
        let t0 = 10_000_000;
        let cands = |glft_s: f64, flow_s: f64| {
            vec![
                MetaCandidate { strategy: "fixed", graded_60s: 50, vw_mo60s_bps: 0.2, sharpe_60s: Some(0.02), healthy: true },
                MetaCandidate { strategy: "stoikov", graded_60s: 40, vw_mo60s_bps: 1.0, sharpe_60s: Some(0.10), healthy: true },
                MetaCandidate { strategy: "flow", graded_60s: 30, vw_mo60s_bps: 3.5, sharpe_60s: Some(flow_s), healthy: true },
                MetaCandidate { strategy: "glft", graded_60s: 30, vw_mo60s_bps: 3.0, sharpe_60s: Some(glft_s), healthy: true },
            ]
        };

        // Small lead (+0.05 < +0.15 margin): keeps champion `glft` (no whipsaw!).
        let r1 = ma.evaluate(&cands(0.40, 0.45), "normal", t0);
        assert_eq!(r1["champion"], "glft");
        assert_eq!(r1["switches"], 0);

        // Decisive lead (+0.40 >= +0.15): switches to `flow`.
        let r2 = ma.evaluate(&cands(0.30, 0.80), "normal", t0 + 1_000);
        assert_eq!(r2["champion"], "flow");
        assert_eq!(r2["switches"], 1);

        // 10 minutes later (< 30m hysteresis), `glft` surges ahead -> MUST stay in cooldown (zero whipsaw)!
        let r3 = ma.evaluate(&cands(1.10, 0.20), "normal", t0 + 10 * 60_000);
        assert_eq!(r3["champion"], "flow");
        assert_eq!(r3["reason"], "hysteresis_cooldown");

        // After 30 minutes elapsed -> switches cleanly back to `glft`!
        let r4 = ma.evaluate(&cands(1.10, 0.20), "normal", t0 + 31 * 60_000);
        assert_eq!(r4["champion"], "glft");
        assert_eq!(r4["switches"], 2);
    }
}
