//! Structured, schema-validated Trading Policy & Plain-English Rules renderer.
//!
//! Replaces ambiguous free-form prompt rules with strictly typed, bounds-checked JSON config
//! (`TRADOOR_POLICY_FILE` or `<data_dir>/trading-policy.json`, falling back to hardened defaults
//! merged with `TRADOOR_LIVE_*` env overrides). Clearly separates:
//! - **Human-permissioned actions:** enabling/promoting strategies, changing risk caps, going live.
//! - **Autonomous 24/7 safety actions:** exchange-side stops, drawdown kill switch, emergency flatten,
//!   and free-fall new-entry pause.

use std::io::Read;
use std::path::Path;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::api::{ApiResult, AppState};
use crate::decisions::require_strict_admin_auth;

const MAX_POLICY_FILE_BYTES: u64 = 256 * 1024;

pub const DEFAULT_MAX_DRAWDOWN_PCT: f64 = 15.0;
pub const DEFAULT_MAX_QUOTE_AGE_MS: i64 = 30_000;
pub const DEFAULT_FUNDING_BPS_8H: f64 = 1.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RiskPolicy {
    pub max_order_usd: f64,
    pub max_total_usd: f64,
    pub max_daily_loss_usd: f64,
    /// Peak-to-trough account drawdown % that trips the permanent Shield kill switch (1%..=35%).
    pub max_drawdown_pct: f64,
    /// Minimum stop distance from entry price in % (0.1%..=2.0%).
    pub min_stop_dist_pct: f64,
    /// Maximum stop distance from entry price in % (0.5%..=10.0%).
    pub max_stop_dist_pct: f64,
    /// Maximum allowed age of entry quote timestamp in milliseconds (1_000..=300_000).
    pub max_quote_age_ms: i64,
    /// Require startup position + protective-stop reconciliation before live entries.
    pub require_startup_reconcile: bool,
    /// Block new entries automatically when coin regime is `free_fall` (protective closes remain allowed).
    pub block_entries_in_free_fall: bool,
}

impl Default for RiskPolicy {
    fn default() -> Self {
        Self {
            max_order_usd: 100.0,
            max_total_usd: 300.0,
            max_daily_loss_usd: 50.0,
            max_drawdown_pct: DEFAULT_MAX_DRAWDOWN_PCT,
            min_stop_dist_pct: 0.1,
            max_stop_dist_pct: 5.0,
            max_quote_age_ms: DEFAULT_MAX_QUOTE_AGE_MS,
            require_startup_reconcile: true,
            block_entries_in_free_fall: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PermissionBoundary {
    /// Actions that strictly require explicit human approval / admin auth.
    pub human_permission_required: Vec<String>,
    /// Risk-protection actions permitted to execute autonomously 24/7 without waiting for human reply.
    pub autonomous_24_7_allowed: Vec<String>,
    /// Hard architectural invariant: offline AI/nightly diagnostics NEVER auto-apply rule mutations.
    pub nightly_auto_apply: bool,
}

impl Default for PermissionBoundary {
    fn default() -> Self {
        Self {
            human_permission_required: vec![
                "promote_strategy_to_live".into(),
                "change_risk_caps_or_policy".into(),
                "enable_live_execution_mode".into(),
                "apply_nightly_review_proposals".into(),
            ],
            autonomous_24_7_allowed: vec![
                "exchange_side_protective_stop_loss".into(),
                "daily_loss_cap_kill_switch".into(),
                "max_drawdown_hwm_kill_switch".into(),
                "emergency_flatten_on_unconfirmed_stop".into(),
                "reconcile_drift_kill_switch".into(),
                "free_fall_regime_entry_pause".into(),
            ],
            nightly_auto_apply: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegimePlaybook {
    pub size_mult: f64,
    pub extra_consensus: usize,
    pub max_stop_pct: f64,
    pub block_new_entries: bool,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegimePlaybooks {
    pub calm: RegimePlaybook,
    pub ranging: RegimePlaybook,
    pub nervous: RegimePlaybook,
    pub free_fall: RegimePlaybook,
}

impl Default for RegimePlaybooks {
    fn default() -> Self {
        Self {
            calm: RegimePlaybook {
                size_mult: 1.0,
                extra_consensus: 0,
                max_stop_pct: 5.0,
                block_new_entries: false,
                summary: "Standard sizing (1.0x), normal trend/breakout copy execution with exchange SL.".into(),
            },
            ranging: RegimePlaybook {
                size_mult: 0.75,
                extra_consensus: 0,
                max_stop_pct: 3.5,
                block_new_entries: false,
                summary: "Trimmed sizing (0.75x) and tighter stops (<=3.5%) to avoid range chop.".into(),
            },
            nervous: RegimePlaybook {
                size_mult: 0.5,
                extra_consensus: 1,
                max_stop_pct: 2.5,
                block_new_entries: false,
                summary: "Half size (0.5x), +1 wallet consensus filter, tight SL (<=2.5%) during elevated volatility.".into(),
            },
            free_fall: RegimePlaybook {
                size_mult: 0.0,
                extra_consensus: 2,
                max_stop_pct: 2.0,
                block_new_entries: true,
                summary: "New entries paused (0.0x) during liquidation cascade/crash; exchange stops & closes stay active.".into(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuantExamGates {
    /// Minimum total closed trades across the out-of-sample walk-forward exam.
    pub min_total_trades: usize,
    /// Minimum distinct chronological test windows that must contain trades.
    pub min_active_periods: usize,
    /// Minimum fraction of active windows with positive net return (0.0..=1.0).
    pub min_positive_period_ratio: f64,
    /// Maximum acceptable strategy drawdown % (1.0..=50.0).
    pub max_drawdown_pct: f64,
    /// Require either strictly lower max drawdown than buy-and-hold OR higher risk-adjusted Sharpe/Calmar.
    pub require_benchmark_risk_edge: bool,
    /// Minimum +1m lag retention score or positive +1m return so HFT illusions are flagged.
    pub min_lag_1m_net_pct: f64,
}

impl Default for QuantExamGates {
    fn default() -> Self {
        Self {
            min_total_trades: 8,
            min_active_periods: 2,
            min_positive_period_ratio: 0.50,
            max_drawdown_pct: 20.0,
            require_benchmark_risk_edge: true,
            min_lag_1m_net_pct: 0.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NightlyReviewConfig {
    pub enabled: bool,
    pub hour_utc: u32,
    pub write_markdown_report: bool,
}

impl Default for NightlyReviewConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            hour_utc: 2,
            write_markdown_report: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TradingPolicy {
    pub version: u32,
    pub risk: RiskPolicy,
    pub permissions: PermissionBoundary,
    pub regimes: RegimePlaybooks,
    pub quant_gates: QuantExamGates,
    pub nightly_review: NightlyReviewConfig,
}

impl Default for TradingPolicy {
    fn default() -> Self {
        Self {
            version: 1,
            risk: RiskPolicy::default(),
            permissions: PermissionBoundary::default(),
            regimes: RegimePlaybooks::default(),
            quant_gates: QuantExamGates::default(),
            nightly_review: NightlyReviewConfig::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LoadedTradingPolicy {
    pub policy: TradingPolicy,
    pub source: String,
    pub validation_warnings: Vec<String>,
    /// True when an operator explicitly set `TRADOOR_POLICY_FILE` and it failed to load or validate.
    /// LiveExecutor treats this as fail-closed (refuses to arm Testnet/Live).
    pub explicit_policy_failed: bool,
}

impl TradingPolicy {
    /// Strict schema & safety-bounds validation. Refuses unsafe caps or auto-apply mutations.
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errs = Vec::new();
        if self.version == 0 || self.version > 10 {
            errs.push(format!("version {} out of supported range 1..=10", self.version));
        }
        let r = &self.risk;
        if !r.max_order_usd.is_finite() || !(5.0..=50_000.0).contains(&r.max_order_usd) {
            errs.push("risk.maxOrderUsd must be within $5..=$50,000".into());
        }
        if !r.max_total_usd.is_finite() || r.max_total_usd < r.max_order_usd || r.max_total_usd > 250_000.0 {
            errs.push("risk.maxTotalUsd must be >= maxOrderUsd and <= $250,000".into());
        }
        if !r.max_daily_loss_usd.is_finite() || !(1.0..=50_000.0).contains(&r.max_daily_loss_usd) {
            errs.push("risk.maxDailyLossUsd must be within $1..=$50,000".into());
        }
        if !r.max_drawdown_pct.is_finite() || !(1.0..=35.0).contains(&r.max_drawdown_pct) {
            errs.push("risk.maxDrawdownPct must be within 1%..=35%".into());
        }
        if !r.min_stop_dist_pct.is_finite() || !(0.05..=2.0).contains(&r.min_stop_dist_pct) {
            errs.push("risk.minStopDistPct must be within 0.05%..=2.0%".into());
        }
        if !r.max_stop_dist_pct.is_finite()
            || r.max_stop_dist_pct <= r.min_stop_dist_pct
            || r.max_stop_dist_pct > 10.0
        {
            errs.push("risk.maxStopDistPct must be > minStopDistPct and <= 10%".into());
        }
        if !(1_000..=300_000).contains(&r.max_quote_age_ms) {
            errs.push("risk.maxQuoteAgeMs must be within 1,000..=300,000 ms".into());
        }
        if self.permissions.nightly_auto_apply {
            errs.push("permissions.nightlyAutoApply MUST be false (proposals require explicit human approval)".into());
        }
        if self.permissions.human_permission_required.is_empty() {
            errs.push("permissions.humanPermissionRequired cannot be empty".into());
        }
        if self.permissions.autonomous_24_7_allowed.is_empty() {
            errs.push("permissions.autonomous247Allowed cannot be empty".into());
        }
        for (name, pb) in [
            ("calm", &self.regimes.calm),
            ("ranging", &self.regimes.ranging),
            ("nervous", &self.regimes.nervous),
            ("free_fall", &self.regimes.free_fall),
        ] {
            if !pb.size_mult.is_finite() || !(0.0..=1.5).contains(&pb.size_mult) {
                errs.push(format!("regimes.{name}.sizeMult must be within 0.0..=1.5"));
            }
            if !pb.max_stop_pct.is_finite() || !(0.2..=10.0).contains(&pb.max_stop_pct) {
                errs.push(format!("regimes.{name}.maxStopPct must be within 0.2%..=10%"));
            }
            if pb.extra_consensus > 4 {
                errs.push(format!("regimes.{name}.extraConsensus must be <= 4"));
            }
        }
        if !self.regimes.free_fall.block_new_entries && self.regimes.free_fall.size_mult > 0.25 {
            errs.push("regimes.free_fall must either blockNewEntries=true or cap sizeMult <= 0.25".into());
        }
        let g = &self.quant_gates;
        if g.min_total_trades < 3 || g.min_total_trades > 500 {
            errs.push("quantGates.minTotalTrades must be within 3..=500".into());
        }
        if g.min_active_periods < 1 || g.min_active_periods > 12 {
            errs.push("quantGates.minActivePeriods must be within 1..=12".into());
        }
        if !g.min_positive_period_ratio.is_finite() || !(0.0..=1.0).contains(&g.min_positive_period_ratio) {
            errs.push("quantGates.minPositivePeriodRatio must be within 0.0..=1.0".into());
        }
        if !g.max_drawdown_pct.is_finite() || !(1.0..=50.0).contains(&g.max_drawdown_pct) {
            errs.push("quantGates.maxDrawdownPct must be within 1%..=50%".into());
        }
        if !g.min_lag_1m_net_pct.is_finite() || !(-100.0..=100.0).contains(&g.min_lag_1m_net_pct) {
            errs.push("quantGates.minLag1mNetPct must be finite within -100%..=100%".into());
        }
        if self.nightly_review.hour_utc > 23 {
            errs.push("nightlyReview.hourUtc must be within 0..=23".into());
        }
        if errs.is_empty() { Ok(()) } else { Err(errs) }
    }

    pub fn playbook_for(&self, regime: &str) -> &RegimePlaybook {
        match regime {
            "calm" => &self.regimes.calm,
            "ranging" => &self.regimes.ranging,
            "nervous" => &self.regimes.nervous,
            "free_fall" => &self.regimes.free_fall,
            _ => &self.regimes.ranging,
        }
    }
}

/// Parses and validates a structured JSON policy string (rejects unknown fields and unsafe bounds).
pub fn parse_and_validate_policy(raw_json: &str) -> Result<TradingPolicy, Vec<String>> {
    let parsed: TradingPolicy = serde_json::from_str(raw_json)
        .map_err(|e| vec![format!("invalid trading policy JSON schema: {e}")])?;
    parsed.validate()?;
    Ok(parsed)
}

fn read_bounded_policy_file(path: &Path) -> Result<String, String> {
    let meta = std::fs::metadata(path).map_err(|e| format!("could not stat {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!("{} is not a regular file", path.display()));
    }
    if meta.len() > MAX_POLICY_FILE_BYTES {
        return Err(format!(
            "{} exceeds {} byte limit",
            path.display(),
            MAX_POLICY_FILE_BYTES
        ));
    }
    let file = std::fs::File::open(path).map_err(|e| format!("could not open {}: {e}", path.display()))?;
    let mut raw = String::new();
    file.take(MAX_POLICY_FILE_BYTES + 1)
        .read_to_string(&mut raw)
        .map_err(|e| format!("could not read {}: {e}", path.display()))?;
    if (raw.len() as u64) > MAX_POLICY_FILE_BYTES {
        return Err(format!("{} exceeds {} byte limit", path.display(), MAX_POLICY_FILE_BYTES));
    }
    Ok(raw)
}

/// Loads `TRADOOR_POLICY_FILE` (if set) or `<data_dir>/trading-policy.json` (if present),
/// falling back cleanly to validated defaults synced with `live_exec` env caps.
/// If an explicit `TRADOOR_POLICY_FILE` fails to read/validate, `explicit_policy_failed` is set so
/// `LiveExecutor` fails closed and refuses to arm Testnet/Live.
pub fn load_policy(data_dir: &Path, explicit_path: Option<&str>) -> LoadedTradingPolicy {
    let mut warnings = Vec::new();
    let explicit_given = explicit_path
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(std::path::PathBuf::from);
    let is_explicit = explicit_given.is_some();
    let candidate = explicit_given.or_else(|| {
        let p = data_dir.join("trading-policy.json");
        p.exists().then_some(p)
    });

    let mut explicit_policy_failed = false;
    let (mut policy, source) = if let Some(path) = candidate {
        match read_bounded_policy_file(&path) {
            Ok(raw) => match parse_and_validate_policy(&raw) {
                Ok(p) => (p, format!("file:{}", path.display())),
                Err(errs) => {
                    tracing::error!(path = %path.display(), errors = ?errs, "invalid trading policy file; falling back to hardened defaults");
                    warnings.extend(errs);
                    if is_explicit {
                        explicit_policy_failed = true;
                    }
                    (TradingPolicy::default(), "defaults (invalid file rejected)".into())
                }
            },
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "could not read trading policy file; using defaults");
                warnings.push(e);
                if is_explicit {
                    explicit_policy_failed = true;
                }
                (TradingPolicy::default(), "defaults (file unreadable)".into())
            }
        }
    } else {
        (TradingPolicy::default(), "built-in defaults + env".into())
    };

    // Sync runtime env overrides so structured policy and LiveExecutor share a single clamped source of truth.
    let env_f64 = |k: &str| -> Option<f64> {
        std::env::var(k)
            .ok()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v > 0.0)
    };
    if let Some(v) = env_f64("TRADOOR_LIVE_MAX_ORDER_USD") {
        policy.risk.max_order_usd = v.clamp(5.0, 50_000.0);
    }
    if let Some(v) = env_f64("TRADOOR_LIVE_MAX_TOTAL_USD") {
        policy.risk.max_total_usd = v.clamp(policy.risk.max_order_usd, 250_000.0);
    } else {
        policy.risk.max_total_usd = policy.risk.max_total_usd.max(policy.risk.max_order_usd).min(250_000.0);
    }
    if let Some(v) = env_f64("TRADOOR_LIVE_MAX_DAILY_LOSS_USD") {
        policy.risk.max_daily_loss_usd = v.clamp(1.0, 50_000.0);
    }
    if let Some(v) = env_f64("TRADOOR_LIVE_MAX_DRAWDOWN_PCT") {
        policy.risk.max_drawdown_pct = v.clamp(1.0, 35.0);
    }
    if let Ok(raw) = std::env::var("TRADOOR_LIVE_MAX_QUOTE_AGE_MS")
        && let Ok(ms) = raw.trim().parse::<i64>()
    {
        policy.risk.max_quote_age_ms = ms.clamp(1_000, 300_000);
    }
    if let Ok(raw) = std::env::var("TRADOOR_NIGHTLY_REVIEW") {
        policy.nightly_review.enabled = matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "on" | "true" | "1" | "yes"
        );
    }
    if let Ok(raw) = std::env::var("TRADOOR_NIGHTLY_REVIEW_HOUR_UTC")
        && let Ok(h) = raw.trim().parse::<u32>()
    {
        policy.nightly_review.hour_utc = h.min(23);
    }
    if let Err(errs) = policy.validate() {
        warnings.extend(errs);
        if is_explicit {
            explicit_policy_failed = true;
        }
    }

    LoadedTradingPolicy {
        policy,
        source,
        validation_warnings: warnings,
        explicit_policy_failed,
    }
}

/// Renders the structured, validated policy into unambiguous plain English for operators.
pub fn render_plain_english(policy: &TradingPolicy) -> String {
    let r = &policy.risk;
    let g = &policy.quant_gates;
    let mut lines = vec![
        format!("WhaleTape Deterministic Trading Policy (v{})", policy.version),
        String::new(),
        "1. Hard Shield Risk Caps (Deterministic Rust Runtime — No LLM on Hot Path)".into(),
        format!(
            "   - Max single order notional: ${:.0} | Max total live exposure: ${:.0}",
            r.max_order_usd, r.max_total_usd
        ),
        format!(
            "   - Daily realized loss kill switch: -${:.0} UTC/day | Peak-to-trough drawdown shutdown: -{:.1}% HWM",
            r.max_daily_loss_usd, r.max_drawdown_pct
        ),
        format!(
            "   - Mandatory exchange-side Stop-Loss bounds: {:.2}% to {:.2}% from entry",
            r.min_stop_dist_pct, r.max_stop_dist_pct
        ),
        format!(
            "   - Stale quote protection: block entries older than {}s | Startup exchange reconciliation: {}",
            r.max_quote_age_ms / 1_000,
            if r.require_startup_reconcile { "REQUIRED" } else { "optional" }
        ),
        String::new(),
        "2. Explicit Permission Boundary".into(),
        format!(
            "   - Requires YOUR explicit approval: {}",
            policy.permissions.human_permission_required.join(", ")
        ),
        format!(
            "   - Autonomous 24/7 capital protection (never waits for reply): {}",
            policy.permissions.autonomous_24_7_allowed.join(", ")
        ),
        "   - Nightly post-trade AI/diagnostic review: strictly READ-ONLY proposals (auto_apply = false).".into(),
        String::new(),
        "3. Deterministic Market Regime Playbooks".into(),
        format!(
            "   - CALM:      {:.2}x size, +{} consensus, SL <= {:.1}% — {}",
            policy.regimes.calm.size_mult,
            policy.regimes.calm.extra_consensus,
            policy.regimes.calm.max_stop_pct,
            policy.regimes.calm.summary
        ),
        format!(
            "   - RANGING:   {:.2}x size, +{} consensus, SL <= {:.1}% — {}",
            policy.regimes.ranging.size_mult,
            policy.regimes.ranging.extra_consensus,
            policy.regimes.ranging.max_stop_pct,
            policy.regimes.ranging.summary
        ),
        format!(
            "   - NERVOUS:   {:.2}x size, +{} consensus, SL <= {:.1}% — {}",
            policy.regimes.nervous.size_mult,
            policy.regimes.nervous.extra_consensus,
            policy.regimes.nervous.max_stop_pct,
            policy.regimes.nervous.summary
        ),
        format!(
            "   - FREE FALL: {:.2}x size, entries {} — {}",
            policy.regimes.free_fall.size_mult,
            if policy.regimes.free_fall.block_new_entries { "BLOCKED" } else { "throttled" },
            policy.regimes.free_fall.summary
        ),
        String::new(),
        "4. Realistic Walk-Forward Quant Exam Gates (Before Shadow/Live Promotion)".into(),
        format!(
            "   - Min sample: {} trades across >= {} chronological test periods (positive after fees, slippage & funding)",
            g.min_total_trades, g.min_active_periods
        ),
        format!(
            "   - Window consistency: >= {:.0}% of active windows positive | Strategy max DD <= {:.1}%",
            g.min_positive_period_ratio * 100.0,
            g.max_drawdown_pct
        ),
        format!(
            "   - Benchmark edge: {} | Min +1m lag return: {:+.1}%",
            if g.require_benchmark_risk_edge {
                "must beat buy-and-hold on drawdown OR Sharpe/Calmar"
            } else {
                "informational only"
            },
            g.min_lag_1m_net_pct
        ),
    ];
    if policy.nightly_review.enabled {
        lines.push(String::new());
        lines.push(format!(
            "5. Night Shift Schedule: runs daily at {:02}:00 UTC -> writes reports/improvements.md (never auto-applies).",
            policy.nightly_review.hour_utc
        ));
    }
    lines.join("\n")
}

/// `GET /api/live-exec/policy` — structured schema-validated policy + plain-English summary (strict admin on proxied hosts).
pub async fn get_policy(State(state): State<AppState>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    require_strict_admin_auth(&state, &headers, "read trading policy")?;
    let loaded = &state.trading_policy;
    Ok(Json(json!({
        "valid": loaded.validation_warnings.is_empty(),
        "explicitPolicyFailed": loaded.explicit_policy_failed,
        "source": loaded.source,
        "warnings": loaded.validation_warnings,
        "policy": loaded.policy,
        "plainEnglish": render_plain_english(&loaded.policy),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_validates_and_renders_plain_english() {
        let p = TradingPolicy::default();
        assert!(p.validate().is_ok());
        let text = render_plain_english(&p);
        assert!(text.contains("Peak-to-trough drawdown shutdown: -15.0% HWM"));
        assert!(text.contains("auto_apply = false"));
        assert!(text.contains("FREE FALL"));
        assert!(text.contains("Walk-Forward Quant Exam"));
    }

    #[test]
    fn schema_rejects_unknown_fields_and_unsafe_bounds() {
        let bad_unknown = r#"{"version":1,"bogusField":true}"#;
        assert!(parse_and_validate_policy(bad_unknown).is_err());

        let mut bad = TradingPolicy::default();
        bad.permissions.nightly_auto_apply = true;
        bad.risk.max_drawdown_pct = 80.0;
        bad.risk.max_total_usd = 50.0; // < max_order_usd (100)
        bad.regimes.free_fall.block_new_entries = false;
        bad.regimes.free_fall.size_mult = 1.0;
        let errs = bad.validate().expect_err("must reject unsafe policy");
        assert!(errs.iter().any(|e| e.contains("nightlyAutoApply")));
        assert!(errs.iter().any(|e| e.contains("maxDrawdownPct")));
        assert!(errs.iter().any(|e| e.contains("maxTotalUsd")));
        assert!(errs.iter().any(|e| e.contains("free_fall")));
    }

    #[test]
    fn valid_custom_json_round_trips() {
        let p = TradingPolicy::default();
        let raw = serde_json::to_string_pretty(&p).unwrap();
        let reparsed = parse_and_validate_policy(&raw).expect("valid policy must parse");
        assert_eq!(reparsed, p);
    }
}
