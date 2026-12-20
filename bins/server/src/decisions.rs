//! System-1 Decision API Router & Shadow Calibration Ledger.
//!
//! Runs low-latency, zero-prose structured decision models in parallel over WhaleTape's
//! compact Markdown microstructure brief:
//! - **TypeSafe AI Jev** (`POST https://api.typesafe.ai/v1/systemone`, default `jev-latest`)
//! - **OpenAI Decisions API** (`POST https://api.openai.com/v1/decisions`, default `gpt-6-luna`)
//!
//! Supports 5 operating modes (runtime-switchable via Telegram `/eval mode` or HTTP API):
//! - `gate` (default): calls both models in parallel (with automatic failover) and suppresses low-quality
//!   alerts when `consensus_alert_p < alert_min_p` and `consensus_trap_p < trap_min_p` (or on
//!   direct `bullish` vs `bearish` model opposition or `wait` consensus unless `trap_risk >= trap_min_p`).
//! - `shadow`: calls both configured models in parallel, logs calibrated probabilities
//!   into Postgres (`whale_decision_eval`), attaches System-1 telemetry to alerts & `/scan`,
//!   and never suppresses alerts while collecting calibration data.
//! - `jev`: active gate using Jev primary (failover to OpenAI on error).
//! - `openai`: active gate using OpenAI Decisions primary (failover to Jev on error).
//! - `off`: disabled.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_store::now_ms;

use crate::api::{ApiError, ApiResult, AppState};
use crate::dns::Doh;
use crate::heatmap_vision;
use crate::limits::{self, AI_ASK, AI_GLOBAL};
use crate::whale_brief::{build_coin_brief, render_brief_markdown};
use crate::whales::valid_coin;

const DECISION_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_JEV_MODEL: &str = "jev-latest";
pub const DEFAULT_JEV_URL: &str = "https://api.typesafe.ai/v1/systemone";
pub const DEFAULT_OPENAI_DECISION_MODEL: &str = "gpt-6-luna";
pub const DEFAULT_OPENAI_BASE_URL: &str = "https://api.openai.com/v1";
pub const DEFAULT_ALERT_MIN_P: f64 = 0.50;
pub const DEFAULT_TRAP_MIN_P: f64 = 0.80;
const LATEST_TTL_MS: i64 = 20 * 60_000;

const ARCHETYPES: [(&str, &str); 7] = [
    ("spot_led_breakout", "Aggressive spot whale buying driving price higher with supportive perp/OI flow."),
    ("short_squeeze_primed", "Elevated short positioning, negative funding, or perp selling absorbed by spot bids/short covering risking an upside squeeze."),
    ("long_squeeze_primed", "Crowded longs, elevated positive funding, or perp buying failing into ask supply/unwinding risking a downside flush."),
    ("passive_absorption", "Passive bid/ask icebergs or walls absorbing aggressive opposite market orders near a key level."),
    ("distribution_top", "Whale spot selling into retail/perp buying or weak rallies near resistance."),
    ("trap_or_spoof", "Conflicting or misleading flow (pulled walls, HL whales fading breakout, shallow/short book coverage)."),
    ("noisy_chop", "Mixed, low-conviction, or normal background flow with no clean institutional edge."),
];

const BIASES: [(&str, &str); 3] = [
    ("bullish", "Net orderflow, funding, liq magnets, and positioning favor upside continuation or squeeze."),
    ("bearish", "Net orderflow, funding, liq magnets, and positioning favor downside continuation or flush."),
    ("wait", "Conflicting, weak, or low-coverage signals — no clear directional edge right now."),
];

const CONVICTION_LEVELS: [(&str, &str); 5] = [
    ("0", "Noise / untradeable or insufficient coverage."),
    ("1", "Weak single-pillar hint; not worth an alert."),
    ("2", "Moderate setup with notable friction or conflicting signals."),
    ("3", "Clean multi-pillar institutional alignment worth alerting a trader."),
    ("4", "High-conviction, rare institutional confluence with tight invalidation."),
];

const Q_ALERT_WORTHY: &str = "Should an active trader receive an immediate Telegram alert on this live microstructure snapshot? Answer TRUE when 2+ independent pillars align cleanly in ONE clear direction (e.g., whale CVD anomaly or active TWAP paired with confirming OI regime, funding extreme, standing liq magnet, or non-short-coverage book skew), OR when a severe whale trap/squeeze is actively triggering at a key level. Answer FALSE when signals are neutral, routine background noise, balanced/conflicted without clear edge, or rely primarily on [COVERAGE SHORT] orderbook depth.";
const Q_ARCHETYPE: &str = "Which single orderflow regime archetype best fits this live snapshot?";
const Q_BIAS: &str = "What is the best immediate directional stance based on whale flow, OI regime, depth, funding, liq magnets, and positioning?";
const Q_CONVICTION: &str = "Rate the overall institutional setup quality and cleanliness of this orderflow snapshot.";
const Q_TRAP_RISK: &str = "Answer TRUE ONLY if there is strong, active evidence of a false breakout or whale trap that directly contradicts the primary price/confluence direction: specifically (a) whale Spot CVD opposes Perp/Retail flow by >=2 sigma, OR (b) heavy passive icebergs/walls are visibly absorbing the breakout direction while OI builds into the wall, OR (c) major resting walls were just pulled/spoofed directly ahead of price. Answer FALSE for routine counter-liquidity, normal two-way market making, mild spot/perp noise, or clean single-direction trends.";

// --- Phase 5.1: System-1 Chat Intent Router rubrics ---
const CHAT_INTENTS: [(&str, &str); 5] = [
    ("single_coin_analysis", "Full orderflow read, directional thesis, or trade/invalidation framing for one coin."),
    ("multi_coin_compare", "Comparing two or more coins, scanning the market, ranking setups, or asking which coin looks best."),
    ("levels_and_invalidation", "Asking specifically for support/resistance, Whale VWAPs, orderbook walls, OI buildup zones, or liquidation magnets."),
    ("squeeze_or_trap_check", "Asking about short/long squeeze risk, crowded funding, fakeouts, absorption, or whether whales are trapping traders."),
    ("quick_snapshot", "Brief casual status check like 'what is BTC doing?' or 'quick update on ETH'."),
];

const CHAT_COMPLEXITY_LEVELS: [(&str, &str); 3] = [
    ("0", "Simple status check or single-metric lookup — fast lightweight answer suffices."),
    ("1", "Standard trader question on one coin requiring concise synthesis of orderflow pillars."),
    ("2", "Complex multi-coin comparison, trap/divergence diagnosis, or conditional trade planning requiring flagship reasoning."),
];

const Q_CHAT_INTENT: &str = "Classify the trader's primary intent in this message.";
const Q_CHAT_NEEDS_SCAN: &str = "Does answering this message well require scanning/comparing multiple coins across the watchlist (not just one single coin)?";
const Q_CHAT_NEEDS_VISUAL: &str = "Is the trader asking about visual orderbook heatmap structure, liquidity wall sweeps/reclaims, resting bid/ask bands, or chart inflection structure?";
const Q_CHAT_COMPLEXITY: &str = "Rate the reasoning depth needed to answer this trader message accurately.";

// --- Phase 5.2: Multimodal 3h Heatmap Structure Verification rubrics ---
const VISUAL_REGIMES: [(&str, &str); 6] = [
    ("sweep_and_reclaim", "White price trace visibly wicked into a bright bid/ask liquidity band or gold liq magnet and snapped back inside."),
    ("breakout_above_liquidity", "White price trace cleared a major overhead ask/liq band with bright green bid support stacking underneath."),
    ("breakdown_below_liquidity", "White price trace broke below a major green bid/VWAP shelf with heavy orange/yellow ask liquidity capping bounces."),
    ("pinned_between_walls", "White price trace is visibly compressed/trapped horizontally between thick bright bid and ask bands."),
    ("wall_rejection", "White price trace tagged a dense bright ask or bid band and visibly rejected away from it."),
    ("open_air_chop", "Thin or diffuse heatmap liquidity with sideways price drift and no clear structural inflection."),
];

const VISUAL_STRUCT_LEVELS: [(&str, &str); 5] = [
    ("0", "Contradicts brief or featureless open-air noise."),
    ("1", "Weak visual structure; mid-range with diffuse liquidity."),
    ("2", "Moderate structure with competing bid/ask shelves nearby."),
    ("3", "Clean structural inflection at a visible VWAP, wall, or liquidity sweep aligning with the brief."),
    ("4", "Textbook high-asymmetry liquidity sweep/reclaim or clean wall breakout with crisp invalidation."),
];

const Q_VISUAL_REGIME: &str = "Looking at the 3-hour orderbook heatmap image and white price trace, which structural visual regime best describes price interaction with resting liquidity?";
const Q_VISUAL_SWEEP: &str = "Does the white price trace visibly show a sweep into a bright resting liquidity band or gold liquidation magnet followed by an immediate reaction/reclaim?";
const Q_VISUAL_ALIGN: &str = "How strongly does the 3-hour visual heatmap and price path confirm the attached microstructure brief?";
const Q_VISUAL_CLEAN: &str = "Visually, is price currently at a clean, asymmetric structural inflection point (VWAP, wall, or post-sweep) rather than stuck mid-range in open air?";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DecisionMode {
    Shadow,
    Gate,
    Jev,
    OpenAi,
    Off,
}

impl DecisionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shadow => "shadow",
            Self::Gate => "gate",
            Self::Jev => "jev",
            Self::OpenAi => "openai",
            Self::Off => "off",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "shadow" | "bakeoff" | "compare" => Some(Self::Shadow),
            "gate" | "ensemble" | "consensus" => Some(Self::Gate),
            "jev" | "typesafe" => Some(Self::Jev),
            "openai" | "oai" | "luna" => Some(Self::OpenAi),
            "off" | "disabled" | "none" => Some(Self::Off),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct DecisionEnvInputs {
    pub mode: String,
    pub jev_key: String,
    pub jev_model: String,
    pub jev_url: String,
    pub openai_key: String,
    pub openai_model: String,
    pub openai_base_url: String,
    pub alert_min_p: Option<f64>,
    pub trap_min_p: Option<f64>,
    pub admin_token: String,
}

#[derive(Clone, Debug)]
struct JevConfig {
    api_key: String,
    model: String,
    url: String,
}

#[derive(Clone, Debug)]
struct OpenAiDecisionConfig {
    api_key: String,
    model: String,
    url: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelVerdict {
    pub provider: &'static str,
    pub model: String,
    pub latency_ms: u64,
    pub input_tokens: u64,
    pub alert_worthy: f64,
    pub archetype: String,
    pub archetype_p: f64,
    pub bias: String,
    pub bull_p: f64,
    pub bear_p: f64,
    pub wait_p: f64,
    pub conviction: f64,
    pub trap_risk: f64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsensusVerdict {
    pub alert_worthy: f64,
    pub archetype: String,
    pub archetype_p: f64,
    pub bias: String,
    pub bull_p: f64,
    pub bear_p: f64,
    pub wait_p: f64,
    pub conviction: f64,
    pub trap_risk: f64,
    pub models_agreed: Option<bool>,
    pub label: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionBundle {
    pub evaluated_at: i64,
    pub mode: &'static str,
    pub gate_passed: bool,
    pub gate_reason: String,
    pub consensus: ConsensusVerdict,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jev: Option<ModelVerdict>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub openai: Option<ModelVerdict>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatRoute {
    pub provider: &'static str,
    pub model: String,
    pub latency_ms: u64,
    pub intent: String,
    pub intent_p: f64,
    pub needs_scan: f64,
    pub needs_visual: f64,
    pub complexity: f64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VisualVerdict {
    pub provider: &'static str,
    pub model: String,
    pub latency_ms: u64,
    pub input_tokens: u64,
    pub columns_rendered: usize,
    pub visual_regime: String,
    pub visual_regime_p: f64,
    pub liquidity_sweep_detected: f64,
    pub structure_alignment: f64,
    pub clean_visual_setup: f64,
}

pub struct DecisionRouter {
    http: reqwest::Client,
    jev: Option<JevConfig>,
    openai: Option<OpenAiDecisionConfig>,
    mode: RwLock<DecisionMode>,
    alert_min_p: f64,
    trap_min_p: f64,
    admin_token: Option<String>,
    latest: Mutex<HashMap<String, DecisionBundle>>,
}

fn ct_eq(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn non_empty<'a>(primary: &'a str, fallback: &'a str) -> &'a str {
    let p = primary.trim();
    if !p.is_empty() { p } else { fallback.trim() }
}

fn redact_secrets(msg: &str, secrets: &[&str]) -> String {
    let mut out = msg.to_string();
    for s in secrets {
        if !s.is_empty() {
            out = out.replace(s, "…");
        }
    }
    out
}

pub(crate) fn clamp_prob(v: f64) -> f64 {
    if v.is_finite() { v.clamp(0.0, 1.0) } else { 0.0 }
}

pub fn humanize_archetype(raw: &str) -> String {
    raw.split('_')
        .filter(|s| !s.is_empty())
        .map(|w| {
            let mut chars = w.chars();
            match chars.next() {
                Some(first) => format!("{}{}", first.to_ascii_uppercase(), chars.as_str()),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

impl DecisionRouter {
    pub fn start(inp: &DecisionEnvInputs, doh: &Arc<Doh>) -> anyhow::Result<Arc<Self>> {
        let http = reqwest::Client::builder()
            .dns_resolver(doh.resolver())
            .timeout(DECISION_TIMEOUT)
            .build()?;

        let jev_key = inp.jev_key.trim();
        let jev = (!jev_key.is_empty()).then(|| JevConfig {
            api_key: jev_key.to_string(),
            model: non_empty(&inp.jev_model, DEFAULT_JEV_MODEL).to_string(),
            url: non_empty(&inp.jev_url, DEFAULT_JEV_URL).to_string(),
        });

        let oai_key = inp.openai_key.trim();
        let openai = (!oai_key.is_empty()).then(|| {
            let base = non_empty(&inp.openai_base_url, DEFAULT_OPENAI_BASE_URL).trim_end_matches('/');
            OpenAiDecisionConfig {
                api_key: oai_key.to_string(),
                model: non_empty(&inp.openai_model, DEFAULT_OPENAI_DECISION_MODEL).to_string(),
                url: format!("{base}/decisions"),
            }
        });

        let configured = jev.is_some() || openai.is_some();
        let mode = if !configured {
            DecisionMode::Off
        } else {
            DecisionMode::parse(&inp.mode).unwrap_or(DecisionMode::Gate)
        };
        let alert_min_p = inp.alert_min_p.unwrap_or(DEFAULT_ALERT_MIN_P).clamp(0.05, 0.99);
        let trap_min_p = inp.trap_min_p.unwrap_or(DEFAULT_TRAP_MIN_P).clamp(0.05, 0.99);

        if configured {
            tracing::info!(
                mode = mode.as_str(),
                jev = jev.as_ref().map(|c| c.model.as_str()).unwrap_or("off"),
                openai = openai.as_ref().map(|c| c.model.as_str()).unwrap_or("off"),
                alert_min_p,
                trap_min_p,
                "system-1 decision router configured"
            );
        } else {
            tracing::info!("system-1 decision router inactive (no Jev or OpenAI key)");
        }

        let admin_token = {
            let t = inp.admin_token.trim();
            (!t.is_empty()).then(|| t.to_string())
        };

        Ok(Arc::new(Self {
            http,
            jev,
            openai,
            mode: RwLock::new(mode),
            alert_min_p,
            trap_min_p,
            admin_token,
            latest: Mutex::new(HashMap::new()),
        }))
    }

    pub fn is_configured(&self) -> bool {
        self.jev.is_some() || self.openai.is_some()
    }

    pub fn jev_configured(&self) -> bool {
        self.jev.is_some()
    }

    pub fn openai_configured(&self) -> bool {
        self.openai.is_some()
    }

    pub fn mode(&self) -> DecisionMode {
        if !self.is_configured() {
            return DecisionMode::Off;
        }
        self.mode.read().map(|m| *m).unwrap_or(DecisionMode::Gate)
    }

    pub fn alert_min_p(&self) -> f64 {
        self.alert_min_p
    }

    pub fn set_mode(&self, next: DecisionMode) -> DecisionMode {
        let effective = if !self.is_configured() { DecisionMode::Off } else { next };
        if let Ok(mut g) = self.mode.write() {
            *g = effective;
        }
        effective
    }

    pub fn has_admin_token(&self) -> bool {
        self.admin_token.is_some()
    }

    pub fn verify_admin_token(&self, provided: Option<&str>) -> bool {
        match (&self.admin_token, provided) {
            (Some(expected), Some(got)) => ct_eq(expected, got.trim()),
            (Some(_), None) => false,
            (None, _) => true,
        }
    }

    pub fn status_json(&self) -> Value {
        json!({
            "configured": self.is_configured(),
            "mode": self.mode().as_str(),
            "alertMinP": self.alert_min_p,
            "trapMinP": self.trap_min_p,
            "adminTokenProtected": self.admin_token.is_some(),
            "chatRouting": self.is_configured(),
            "visualSupported": self.openai.is_some(),
            "jev": {
                "configured": self.jev.is_some(),
                "model": self.jev.as_ref().map(|c| c.model.as_str()).unwrap_or(DEFAULT_JEV_MODEL),
            },
            "openai": {
                "configured": self.openai.is_some(),
                "model": self.openai.as_ref().map(|c| c.model.as_str()).unwrap_or(DEFAULT_OPENAI_DECISION_MODEL),
            },
        })
    }

    pub fn latest_for(&self, coin: &str) -> Option<DecisionBundle> {
        let now = now_ms();
        let guard = self.latest.lock().ok()?;
        guard
            .get(&coin.to_ascii_uppercase())
            .filter(|b| now - b.evaluated_at <= LATEST_TTL_MS)
            .cloned()
    }

    fn cache_latest(&self, coin: &str, bundle: &DecisionBundle) {
        if let Ok(mut guard) = self.latest.lock() {
            if guard.len() > 64 {
                let cutoff = now_ms() - LATEST_TTL_MS;
                guard.retain(|_, v| v.evaluated_at >= cutoff);
            }
            guard.insert(coin.to_ascii_uppercase(), bundle.clone());
        }
    }

    fn secret_slice(&self) -> Vec<&str> {
        let mut s = Vec::new();
        if let Some(j) = &self.jev {
            s.push(j.api_key.as_str());
        }
        if let Some(o) = &self.openai {
            s.push(o.api_key.as_str());
        }
        s
    }

    /// Evaluate a compact Markdown microstructure brief using the active mode (or an explicit override).
    pub async fn evaluate(&self, coin: &str, brief_md: &str, mode_override: Option<DecisionMode>) -> Option<DecisionBundle> {
        if !self.is_configured() {
            return None;
        }
        let mode = mode_override.unwrap_or_else(|| self.mode());
        if mode == DecisionMode::Off {
            return None;
        }

        let (jev_res, oai_res) = match mode {
            DecisionMode::Shadow | DecisionMode::Gate => {
                let (j, o) = tokio::join!(self.call_jev(brief_md), self.call_openai(brief_md));
                (j, o)
            }
            DecisionMode::Jev => {
                let j = self.call_jev(brief_md).await;
                let o = if j.is_none() { self.call_openai(brief_md).await } else { None };
                (j, o)
            }
            DecisionMode::OpenAi => {
                let o = self.call_openai(brief_md).await;
                let j = if o.is_none() { self.call_jev(brief_md).await } else { None };
                (j, o)
            }
            DecisionMode::Off => (None, None),
        };

        let bundle = combine_verdicts(jev_res, oai_res, mode, self.alert_min_p, self.trap_min_p, now_ms())?;
        self.cache_latest(coin, &bundle);
        Some(bundle)
    }

    async fn call_jev(&self, brief_md: &str) -> Option<ModelVerdict> {
        let cfg = self.jev.as_ref()?;
        let body = build_jev_body(&cfg.model, brief_md);
        let t0 = Instant::now();
        let resp = match self
            .http
            .post(&cfg.url)
            .header("authorization", format!("Bearer {}", cfg.api_key))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let clean = redact_secrets(&e.to_string(), &self.secret_slice());
                tracing::warn!(provider = "jev", error = %clean, "decision API request failed");
                return None;
            }
        };
        let status = resp.status();
        let bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(provider = "jev", error = %e, "reading jev response body");
                return None;
            }
        };
        let ms = t0.elapsed().as_millis() as u64;
        if !status.is_success() {
            let preview = String::from_utf8_lossy(&bytes);
            let clean = redact_secrets(&preview.chars().take(280).collect::<String>(), &self.secret_slice());
            tracing::warn!(provider = "jev", status = status.as_u16(), ms, body = %clean, "jev decision API error");
            return None;
        }
        let val: Value = match serde_json::from_slice(&bytes) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(provider = "jev", error = %e, "invalid jev JSON");
                return None;
            }
        };
        parse_jev_response(&val, &cfg.model, ms)
    }

    async fn call_openai(&self, brief_md: &str) -> Option<ModelVerdict> {
        let cfg = self.openai.as_ref()?;
        let body = build_openai_decisions_body(&cfg.model, brief_md);
        let t0 = Instant::now();
        let resp = match self
            .http
            .post(&cfg.url)
            .header("authorization", format!("Bearer {}", cfg.api_key))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let clean = redact_secrets(&e.to_string(), &self.secret_slice());
                tracing::warn!(provider = "openai-decisions", error = %clean, "decision API request failed");
                return None;
            }
        };
        let status = resp.status();
        let bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(provider = "openai-decisions", error = %e, "reading openai decisions body");
                return None;
            }
        };
        let ms = t0.elapsed().as_millis() as u64;
        if !status.is_success() {
            let preview = String::from_utf8_lossy(&bytes);
            let clean = redact_secrets(&preview.chars().take(280).collect::<String>(), &self.secret_slice());
            tracing::warn!(provider = "openai-decisions", status = status.as_u16(), ms, body = %clean, "openai decisions API error");
            return None;
        }
        let val: Value = match serde_json::from_slice(&bytes) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(provider = "openai-decisions", error = %e, "invalid openai decisions JSON");
                return None;
            }
        };
        parse_openai_decisions_response(&val, &cfg.model, ms)
    }

    /// Post any question set to one decision provider (`"jev"` or `"openai"`) and return the raw
    /// answer JSON, the model name and the latency. `build` receives the configured model name.
    /// Used by the News Radar classifier, which has its own questions and parsers.
    pub(crate) async fn ask_raw(&self, provider: &str, build: &(dyn Fn(&str) -> Value + Sync)) -> Option<(Value, String, u64)> {
        let (url, key, model) = match provider {
            "jev" => {
                let c = self.jev.as_ref()?;
                (c.url.clone(), c.api_key.clone(), c.model.clone())
            }
            "openai" => {
                let c = self.openai.as_ref()?;
                (c.url.clone(), c.api_key.clone(), c.model.clone())
            }
            _ => return None,
        };
        let body = build(&model);
        let t0 = Instant::now();
        let resp = match self
            .http
            .post(&url)
            .header("authorization", format!("Bearer {key}"))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let clean = redact_secrets(&e.to_string(), &self.secret_slice());
                tracing::warn!(provider, error = %clean, "decision API request failed (raw ask)");
                return None;
            }
        };
        let status = resp.status();
        let bytes = resp.bytes().await.ok()?;
        let ms = t0.elapsed().as_millis() as u64;
        if !status.is_success() {
            let preview = String::from_utf8_lossy(&bytes);
            let clean = redact_secrets(&preview.chars().take(280).collect::<String>(), &self.secret_slice());
            tracing::warn!(provider, status = status.as_u16(), ms, body = %clean, "decision API error (raw ask)");
            return None;
        }
        let val: Value = serde_json::from_slice(&bytes).ok()?;
        let model = val["model"].as_str().unwrap_or(&model).to_string();
        Some((val, model, ms))
    }

    /// Phase 5.1: Sub-200ms System-1 chat intent & complexity router (Jev primary, OpenAI failover).
    pub async fn route_chat(&self, message: &str, default_coin: &str) -> Option<ChatRoute> {
        if !self.is_configured() {
            return None;
        }
        let state_text = format!("Active default coin: {default_coin}. Trader message: {message}");
        if let Some(route) = self.call_jev_chat_route(&state_text).await {
            return Some(route);
        }
        self.call_openai_chat_route(&state_text).await
    }

    async fn call_jev_chat_route(&self, state_text: &str) -> Option<ChatRoute> {
        let cfg = self.jev.as_ref()?;
        let body = build_jev_chat_route_body(&cfg.model, state_text);
        let t0 = Instant::now();
        let resp = self
            .http
            .post(&cfg.url)
            .header("authorization", format!("Bearer {}", cfg.api_key))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .ok()?;
        let status = resp.status();
        let bytes = resp.bytes().await.ok()?;
        let ms = t0.elapsed().as_millis() as u64;
        if !status.is_success() {
            tracing::debug!(provider = "jev", status = status.as_u16(), "chat route failed");
            return None;
        }
        let val: Value = serde_json::from_slice(&bytes).ok()?;
        parse_jev_chat_route(&val, &cfg.model, ms)
    }

    async fn call_openai_chat_route(&self, state_text: &str) -> Option<ChatRoute> {
        let cfg = self.openai.as_ref()?;
        let body = build_openai_chat_route_body(&cfg.model, state_text);
        let t0 = Instant::now();
        let resp = self
            .http
            .post(&cfg.url)
            .header("authorization", format!("Bearer {}", cfg.api_key))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .ok()?;
        let status = resp.status();
        let bytes = resp.bytes().await.ok()?;
        let ms = t0.elapsed().as_millis() as u64;
        if !status.is_success() {
            tracing::debug!(provider = "openai-decisions", status = status.as_u16(), "chat route failed");
            return None;
        }
        let val: Value = serde_json::from_slice(&bytes).ok()?;
        parse_openai_chat_route(&val, &cfg.model, ms)
    }

    /// Phase 5.2: Multimodal 3-hour Orderbook Heatmap + Brief visual verification via OpenAI Decisions (`gpt-6-luna`).
    pub async fn verify_heatmap_visual(
        &self,
        brief_md: &str,
        png_bytes: &[u8],
        columns_rendered: usize,
    ) -> Option<VisualVerdict> {
        let cfg = self.openai.as_ref()?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(png_bytes);
        let body = build_openai_visual_body(&cfg.model, brief_md, &b64);
        let t0 = Instant::now();
        let resp = match self
            .http
            .post(&cfg.url)
            .header("authorization", format!("Bearer {}", cfg.api_key))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let clean = redact_secrets(&e.to_string(), &self.secret_slice());
                tracing::warn!(provider = "openai-visual", error = %clean, "multimodal decision request failed");
                return None;
            }
        };
        let status = resp.status();
        let bytes = resp.bytes().await.ok()?;
        let ms = t0.elapsed().as_millis() as u64;
        if !status.is_success() {
            let preview = String::from_utf8_lossy(&bytes);
            let clean = redact_secrets(&preview.chars().take(280).collect::<String>(), &self.secret_slice());
            tracing::warn!(provider = "openai-visual", status = status.as_u16(), ms, body = %clean, "multimodal decision API error");
            return None;
        }
        let val: Value = serde_json::from_slice(&bytes).ok()?;
        parse_openai_visual_response(&val, &cfg.model, ms, columns_rendered)
    }
}

// ---------------------------------------------------------------- Payload Builders & Parsers

pub fn build_jev_body(model: &str, brief_md: &str) -> Value {
    let mut arch_criteria = serde_json::Map::new();
    for (k, v) in ARCHETYPES {
        arch_criteria.insert(k.to_string(), Value::String(v.to_string()));
    }
    let mut bias_criteria = serde_json::Map::new();
    for (k, v) in BIASES {
        bias_criteria.insert(k.to_string(), Value::String(v.to_string()));
    }
    let conv_criteria: Vec<Value> = CONVICTION_LEVELS
        .iter()
        .map(|(_, desc)| Value::String((*desc).to_string()))
        .collect();

    json!({
        "model": model,
        "state": brief_md,
        "questions": {
            "alert_worthy": {
                "type": "noul",
                "instructions": Q_ALERT_WORTHY,
            },
            "archetype": {
                "type": "choice",
                "instructions": Q_ARCHETYPE,
                "criteria": Value::Object(arch_criteria),
            },
            "bias": {
                "type": "choice",
                "instructions": Q_BIAS,
                "criteria": Value::Object(bias_criteria),
            },
            "conviction": {
                "type": "score",
                "instructions": Q_CONVICTION,
                "criteria": conv_criteria,
            },
            "trap_risk": {
                "type": "noul",
                "instructions": Q_TRAP_RISK,
            },
        },
    })
}

pub fn build_openai_decisions_body(model: &str, brief_md: &str) -> Value {
    let arch_choices: Vec<Value> = ARCHETYPES
        .iter()
        .map(|(k, v)| json!({ "value": k, "description": v }))
        .collect();
    let bias_choices: Vec<Value> = BIASES
        .iter()
        .map(|(k, v)| json!({ "value": k, "description": v }))
        .collect();
    let conv_levels: Vec<Value> = CONVICTION_LEVELS
        .iter()
        .map(|(lbl, desc)| json!({ "label": lbl, "description": desc }))
        .collect();

    json!({
        "model": model,
        "input": brief_md,
        "questions": [
            { "type": "predicate", "name": "alert_worthy", "instructions": Q_ALERT_WORTHY },
            { "type": "choice", "name": "archetype", "instructions": Q_ARCHETYPE, "choices": arch_choices },
            { "type": "choice", "name": "bias", "instructions": Q_BIAS, "choices": bias_choices },
            { "type": "score", "name": "conviction", "instructions": Q_CONVICTION, "levels": conv_levels },
            { "type": "predicate", "name": "trap_risk", "instructions": Q_TRAP_RISK },
        ],
    })
}

pub fn build_jev_chat_route_body(model: &str, state_text: &str) -> Value {
    let mut intent_criteria = serde_json::Map::new();
    for (k, v) in CHAT_INTENTS {
        intent_criteria.insert(k.to_string(), Value::String(v.to_string()));
    }
    let comp_criteria: Vec<Value> = CHAT_COMPLEXITY_LEVELS
        .iter()
        .map(|(_, desc)| Value::String((*desc).to_string()))
        .collect();

    json!({
        "model": model,
        "state": state_text,
        "questions": {
            "intent": { "type": "choice", "instructions": Q_CHAT_INTENT, "criteria": Value::Object(intent_criteria) },
            "needs_scan": { "type": "noul", "instructions": Q_CHAT_NEEDS_SCAN },
            "needs_visual": { "type": "noul", "instructions": Q_CHAT_NEEDS_VISUAL },
            "complexity": { "type": "score", "instructions": Q_CHAT_COMPLEXITY, "criteria": comp_criteria },
        },
    })
}

pub fn build_openai_chat_route_body(model: &str, state_text: &str) -> Value {
    let intent_choices: Vec<Value> = CHAT_INTENTS
        .iter()
        .map(|(k, v)| json!({ "value": k, "description": v }))
        .collect();
    let comp_levels: Vec<Value> = CHAT_COMPLEXITY_LEVELS
        .iter()
        .map(|(lbl, desc)| json!({ "label": lbl, "description": desc }))
        .collect();

    json!({
        "model": model,
        "input": state_text,
        "questions": [
            { "type": "choice", "name": "intent", "instructions": Q_CHAT_INTENT, "choices": intent_choices },
            { "type": "predicate", "name": "needs_scan", "instructions": Q_CHAT_NEEDS_SCAN },
            { "type": "predicate", "name": "needs_visual", "instructions": Q_CHAT_NEEDS_VISUAL },
            { "type": "score", "name": "complexity", "instructions": Q_CHAT_COMPLEXITY, "levels": comp_levels },
        ],
    })
}

pub fn parse_jev_chat_route(val: &Value, fallback_model: &str, latency_ms: u64) -> Option<ChatRoute> {
    let ans = val.get("answers")?.as_object()?;
    let model = val["model"].as_str().unwrap_or(fallback_model).to_string();
    let intent_obj = ans.get("intent")?;
    let intent = intent_obj["choice"].as_str().unwrap_or("single_coin_analysis").to_string();
    let probs = extract_prob_map(&intent_obj["probabilities"]);
    let intent_p = probs
        .get(&intent)
        .copied()
        .unwrap_or_else(|| clamp_prob(intent_obj["confidence"].as_f64().unwrap_or(0.0)));
    let needs_scan = clamp_prob(ans.get("needs_scan")?.get("noul")?.as_f64()?);
    let needs_visual = clamp_prob(ans.get("needs_visual")?.get("noul")?.as_f64()?);
    let complexity = ans
        .get("complexity")
        .and_then(|c| c["score"].as_f64())
        .filter(|v| v.is_finite())
        .unwrap_or(1.0)
        .clamp(0.0, 2.0);

    Some(ChatRoute {
        provider: "jev",
        model,
        latency_ms,
        intent,
        intent_p,
        needs_scan,
        needs_visual,
        complexity,
    })
}

pub fn parse_openai_chat_route(val: &Value, fallback_model: &str, latency_ms: u64) -> Option<ChatRoute> {
    let arr = val.get("answers")?.as_array()?;
    let mut by_name: HashMap<&str, &Value> = HashMap::new();
    for item in arr {
        if let Some(name) = item["name"].as_str() {
            by_name.insert(name, item);
        }
    }
    let model = val["model"].as_str().unwrap_or(fallback_model).to_string();
    let intent_obj = by_name.get("intent")?;
    let intent = intent_obj["choice"].as_str().unwrap_or("single_coin_analysis").to_string();
    let probs = extract_prob_map(&intent_obj["probabilities"]);
    let intent_p = probs
        .get(&intent)
        .copied()
        .unwrap_or_else(|| clamp_prob(intent_obj["confidence"].as_f64().unwrap_or(0.0)));
    let pred = |name: &str| -> Option<f64> {
        let obj = by_name.get(name)?;
        obj["probability"]
            .as_f64()
            .or_else(|| obj["predicate"].as_f64())
            .map(clamp_prob)
    };
    let needs_scan = pred("needs_scan")?;
    let needs_visual = pred("needs_visual")?;
    let complexity = by_name
        .get("complexity")
        .and_then(|c| c["score"].as_f64())
        .filter(|v| v.is_finite())
        .unwrap_or(1.0)
        .clamp(0.0, 2.0);

    Some(ChatRoute {
        provider: "openai",
        model,
        latency_ms,
        intent,
        intent_p,
        needs_scan,
        needs_visual,
        complexity,
    })
}

pub fn build_openai_visual_body(model: &str, brief_md: &str, png_base64: &str) -> Value {
    let regime_choices: Vec<Value> = VISUAL_REGIMES
        .iter()
        .map(|(k, v)| json!({ "value": k, "description": v }))
        .collect();
    let align_levels: Vec<Value> = VISUAL_STRUCT_LEVELS
        .iter()
        .map(|(lbl, desc)| json!({ "label": lbl, "description": desc }))
        .collect();
    let text = format!("{}\n\n{brief_md}", heatmap_vision::VISUAL_LEGEND_TEXT);

    json!({
        "model": model,
        "input": [{
            "role": "user",
            "content": [
                { "type": "input_text", "text": text },
                { "type": "input_image", "image_url": format!("data:image/png;base64,{png_base64}") }
            ]
        }],
        "questions": [
            { "type": "choice", "name": "visual_regime", "instructions": Q_VISUAL_REGIME, "choices": regime_choices },
            { "type": "predicate", "name": "liquidity_sweep_detected", "instructions": Q_VISUAL_SWEEP },
            { "type": "score", "name": "structure_alignment", "instructions": Q_VISUAL_ALIGN, "levels": align_levels },
            { "type": "predicate", "name": "clean_visual_setup", "instructions": Q_VISUAL_CLEAN },
        ],
    })
}

pub fn parse_openai_visual_response(
    val: &Value,
    fallback_model: &str,
    latency_ms: u64,
    columns_rendered: usize,
) -> Option<VisualVerdict> {
    let arr = val.get("answers")?.as_array()?;
    let mut by_name: HashMap<&str, &Value> = HashMap::new();
    for item in arr {
        if let Some(name) = item["name"].as_str() {
            by_name.insert(name, item);
        }
    }
    let model = val["model"].as_str().unwrap_or(fallback_model).to_string();
    let input_tokens = val["usage"]["input_tokens"].as_u64().unwrap_or(0);
    let reg_obj = by_name.get("visual_regime")?;
    let visual_regime = reg_obj["choice"].as_str().unwrap_or("open_air_chop").to_string();
    let reg_probs = extract_prob_map(&reg_obj["probabilities"]);
    let visual_regime_p = reg_probs
        .get(&visual_regime)
        .copied()
        .unwrap_or_else(|| clamp_prob(reg_obj["confidence"].as_f64().unwrap_or(0.0)));
    let pred = |name: &str| -> Option<f64> {
        let obj = by_name.get(name)?;
        obj["probability"]
            .as_f64()
            .or_else(|| obj["predicate"].as_f64())
            .map(clamp_prob)
    };
    let liquidity_sweep_detected = pred("liquidity_sweep_detected")?;
    let clean_visual_setup = pred("clean_visual_setup")?;
    let structure_alignment = by_name
        .get("structure_alignment")
        .and_then(|c| c["score"].as_f64())
        .filter(|v| v.is_finite())
        .unwrap_or(0.0)
        .clamp(0.0, 4.0);

    Some(VisualVerdict {
        provider: "openai",
        model,
        latency_ms,
        input_tokens,
        columns_rendered,
        visual_regime,
        visual_regime_p,
        liquidity_sweep_detected,
        structure_alignment,
        clean_visual_setup,
    })
}

pub fn format_visual_line(v: &VisualVerdict) -> String {
    format!(
        "Visual (3h Heatmap): {} ({:.0}%) · Struct {:.1}/4 · Sweep {:.0}% · Clean {:.0}% ({} {}ms)",
        humanize_archetype(&v.visual_regime),
        v.visual_regime_p * 100.0,
        v.structure_alignment,
        v.liquidity_sweep_detected * 100.0,
        v.clean_visual_setup * 100.0,
        v.model,
        v.latency_ms,
    )
}

pub fn format_visual_context_markdown(v: &VisualVerdict) -> String {
    format!(
        "\n## Visual 3h Orderbook Heatmap Verification ({}, {}m bars, {}ms)\n\
         - **Visual Regime:** `{}` ({:.0}%)\n\
         - **Structure Alignment:** `{:.2} / 4.0`\n\
         - **Liquidity Sweep & Reclaim Detected:** `{:.0}%`\n\
         - **Clean Asymmetric Structural Inflection:** `{:.0}%`\n",
        v.model,
        v.columns_rendered,
        v.latency_ms,
        v.visual_regime,
        v.visual_regime_p * 100.0,
        v.structure_alignment,
        v.liquidity_sweep_detected * 100.0,
        v.clean_visual_setup * 100.0,
    )
}

pub(crate) fn extract_prob_map(val: &Value) -> HashMap<String, f64> {
    let mut map = HashMap::new();
    if let Some(obj) = val.as_object() {
        for (k, v) in obj {
            if let Some(p) = v.as_f64() {
                map.insert(k.clone(), clamp_prob(p));
            }
        }
    } else if let Some(arr) = val.as_array() {
        for item in arr {
            if let (Some(k), Some(p)) = (
                item["value"].as_str().or_else(|| item["label"].as_str()),
                item["probability"].as_f64(),
            ) {
                map.insert(k.to_string(), clamp_prob(p));
            }
        }
    }
    map
}

pub fn parse_jev_response(val: &Value, fallback_model: &str, latency_ms: u64) -> Option<ModelVerdict> {
    let ans = val.get("answers")?.as_object()?;
    let model = val["model"].as_str().unwrap_or(fallback_model).to_string();
    let input_tokens = val["usage"]["input_tokens"].as_u64().unwrap_or(0);

    let alert_worthy = clamp_prob(ans.get("alert_worthy")?.get("noul")?.as_f64()?);
    let trap_risk = clamp_prob(ans.get("trap_risk")?.get("noul")?.as_f64()?);

    let arch_obj = ans.get("archetype")?;
    let archetype = arch_obj["choice"].as_str().unwrap_or("noisy_chop").to_string();
    let arch_probs = extract_prob_map(&arch_obj["probabilities"]);
    let archetype_p = arch_probs.get(&archetype).copied().unwrap_or_else(|| clamp_prob(arch_obj["confidence"].as_f64().unwrap_or(0.0)));

    let bias_obj = ans.get("bias")?;
    let bias = bias_obj["choice"].as_str().unwrap_or("wait").to_string();
    let bias_probs = extract_prob_map(&bias_obj["probabilities"]);
    let bull_p = bias_probs.get("bullish").copied().unwrap_or(0.0);
    let bear_p = bias_probs.get("bearish").copied().unwrap_or(0.0);
    let wait_p = bias_probs.get("wait").copied().unwrap_or_else(|| (1.0 - bull_p - bear_p).max(0.0));

    let conviction = ans
        .get("conviction")
        .and_then(|c| c["score"].as_f64())
        .filter(|v| v.is_finite())
        .unwrap_or(0.0)
        .clamp(0.0, 4.0);

    Some(ModelVerdict {
        provider: "jev",
        model,
        latency_ms,
        input_tokens,
        alert_worthy,
        archetype,
        archetype_p,
        bias,
        bull_p,
        bear_p,
        wait_p,
        conviction,
        trap_risk,
    })
}

pub fn parse_openai_decisions_response(val: &Value, fallback_model: &str, latency_ms: u64) -> Option<ModelVerdict> {
    let arr = val.get("answers")?.as_array()?;
    let mut by_name: HashMap<&str, &Value> = HashMap::new();
    for item in arr {
        if let Some(name) = item["name"].as_str() {
            by_name.insert(name, item);
        }
    }
    let model = val["model"].as_str().unwrap_or(fallback_model).to_string();
    let input_tokens = val["usage"]["input_tokens"].as_u64().unwrap_or(0);

    let pred = |name: &str| -> Option<f64> {
        let obj = by_name.get(name)?;
        obj["probability"]
            .as_f64()
            .or_else(|| obj["predicate"].as_f64())
            .map(clamp_prob)
    };
    let alert_worthy = pred("alert_worthy")?;
    let trap_risk = pred("trap_risk")?;

    let arch_obj = by_name.get("archetype")?;
    let archetype = arch_obj["choice"].as_str().unwrap_or("noisy_chop").to_string();
    let arch_probs = extract_prob_map(&arch_obj["probabilities"]);
    let archetype_p = arch_probs.get(&archetype).copied().unwrap_or_else(|| clamp_prob(arch_obj["confidence"].as_f64().unwrap_or(0.0)));

    let bias_obj = by_name.get("bias")?;
    let bias = bias_obj["choice"].as_str().unwrap_or("wait").to_string();
    let bias_probs = extract_prob_map(&bias_obj["probabilities"]);
    let bull_p = bias_probs.get("bullish").copied().unwrap_or(0.0);
    let bear_p = bias_probs.get("bearish").copied().unwrap_or(0.0);
    let wait_p = bias_probs.get("wait").copied().unwrap_or_else(|| (1.0 - bull_p - bear_p).max(0.0));

    let conviction = by_name
        .get("conviction")
        .and_then(|c| c["score"].as_f64())
        .filter(|v| v.is_finite())
        .unwrap_or(0.0)
        .clamp(0.0, 4.0);

    Some(ModelVerdict {
        provider: "openai",
        model,
        latency_ms,
        input_tokens,
        alert_worthy,
        archetype,
        archetype_p,
        bias,
        bull_p,
        bear_p,
        wait_p,
        conviction,
        trap_risk,
    })
}

pub fn combine_verdicts(
    jev: Option<ModelVerdict>,
    openai: Option<ModelVerdict>,
    mode: DecisionMode,
    alert_min_p: f64,
    trap_min_p: f64,
    evaluated_at: i64,
) -> Option<DecisionBundle> {
    let consensus = match (&jev, &openai) {
        (Some(j), Some(o)) => {
            let alert_worthy = 0.5 * (j.alert_worthy + o.alert_worthy);
            let bull_p = 0.5 * (j.bull_p + o.bull_p);
            let bear_p = 0.5 * (j.bear_p + o.bear_p);
            let wait_p = 0.5 * (j.wait_p + o.wait_p);
            let conviction = 0.5 * (j.conviction + o.conviction);
            let trap_risk = 0.5 * (j.trap_risk + o.trap_risk);
            let bias = if bull_p >= bear_p && bull_p >= wait_p {
                "bullish".to_string()
            } else if bear_p >= bull_p && bear_p >= wait_p {
                "bearish".to_string()
            } else {
                "wait".to_string()
            };
            let (archetype, archetype_p) = if j.archetype == o.archetype {
                (j.archetype.clone(), 0.5 * (j.archetype_p + o.archetype_p))
            } else if j.archetype_p >= o.archetype_p {
                (j.archetype.clone(), j.archetype_p)
            } else {
                (o.archetype.clone(), o.archetype_p)
            };
            let agreed = j.bias == o.bias;
            let label = if agreed { "2/2 Consensus" } else { "Split Decision" }.to_string();
            ConsensusVerdict {
                alert_worthy,
                archetype,
                archetype_p,
                bias,
                bull_p,
                bear_p,
                wait_p,
                conviction,
                trap_risk,
                models_agreed: Some(agreed),
                label,
            }
        }
        (Some(j), None) => ConsensusVerdict {
            alert_worthy: j.alert_worthy,
            archetype: j.archetype.clone(),
            archetype_p: j.archetype_p,
            bias: j.bias.clone(),
            bull_p: j.bull_p,
            bear_p: j.bear_p,
            wait_p: j.wait_p,
            conviction: j.conviction,
            trap_risk: j.trap_risk,
            models_agreed: None,
            label: "Jev only".to_string(),
        },
        (None, Some(o)) => ConsensusVerdict {
            alert_worthy: o.alert_worthy,
            archetype: o.archetype.clone(),
            archetype_p: o.archetype_p,
            bias: o.bias.clone(),
            bull_p: o.bull_p,
            bear_p: o.bear_p,
            wait_p: o.wait_p,
            conviction: o.conviction,
            trap_risk: o.trap_risk,
            models_agreed: None,
            label: "OpenAI only".to_string(),
        },
        (None, None) => return None,
    };

    let direct_opposition = matches!(
        (jev.as_ref().map(|v| v.bias.as_str()), openai.as_ref().map(|v| v.bias.as_str())),
        (Some("bullish"), Some("bearish")) | (Some("bearish"), Some("bullish"))
    );

    let (gate_passed, gate_reason) = match mode {
        DecisionMode::Shadow => (true, "shadow mode (logging both models)".to_string()),
        DecisionMode::Off => (true, "decision gate off".to_string()),
        DecisionMode::Gate | DecisionMode::Jev | DecisionMode::OpenAi => {
            if consensus.trap_risk >= trap_min_p {
                (
                    true,
                    format!(
                        "high trap risk ({:.0}% >= {:.0}%)",
                        consensus.trap_risk * 100.0,
                        trap_min_p * 100.0
                    ),
                )
            } else if direct_opposition && mode == DecisionMode::Gate {
                (false, "suppressed: Jev vs OpenAI directional opposition".to_string())
            } else if consensus.bias == "wait" {
                (
                    false,
                    format!(
                        "suppressed: consensus bias is wait (alert {:.0}%, trap {:.0}%)",
                        consensus.alert_worthy * 100.0,
                        consensus.trap_risk * 100.0
                    ),
                )
            } else if consensus.alert_worthy >= alert_min_p {
                (
                    true,
                    format!(
                        "alert_worthy {:.0}% >= {:.0}%",
                        consensus.alert_worthy * 100.0,
                        alert_min_p * 100.0
                    ),
                )
            } else {
                (
                    false,
                    format!(
                        "suppressed: alert {:.0}% < {:.0}%, trap {:.0}% < {:.0}%",
                        consensus.alert_worthy * 100.0,
                        alert_min_p * 100.0,
                        consensus.trap_risk * 100.0,
                        trap_min_p * 100.0
                    ),
                )
            }
        }
    };

    Some(DecisionBundle {
        evaluated_at,
        mode: mode.as_str(),
        gate_passed,
        gate_reason,
        consensus,
        jev,
        openai,
    })
}

/// Compact 2-line System-1 readout for Telegram alerts.
pub fn format_alert_decision_lines(b: &DecisionBundle) -> String {
    let c = &b.consensus;
    let mode_tag = if b.mode == "shadow" { " · Shadow" } else { "" };
    let line1 = format!(
        "System-1: {} · {} ({:.0}% alert · {:.0}% trap · {:.1}/4) [{}{mode_tag}]",
        humanize_archetype(&c.archetype),
        c.bias.to_uppercase(),
        c.alert_worthy * 100.0,
        c.trap_risk * 100.0,
        c.conviction,
        c.label,
    );
    let mut parts = Vec::new();
    if let Some(j) = &b.jev {
        let bp = match j.bias.as_str() {
            "bullish" => j.bull_p,
            "bearish" => j.bear_p,
            _ => j.wait_p,
        };
        parts.push(format!(
            "Jev {}ms: {:.0}%/{} {:.0}%",
            j.latency_ms,
            j.alert_worthy * 100.0,
            j.bias,
            bp * 100.0
        ));
    }
    if let Some(o) = &b.openai {
        let bp = match o.bias.as_str() {
            "bullish" => o.bull_p,
            "bearish" => o.bear_p,
            _ => o.wait_p,
        };
        parts.push(format!(
            "OpenAI {}ms: {:.0}%/{} {:.0}%",
            o.latency_ms,
            o.alert_worthy * 100.0,
            o.bias,
            bp * 100.0
        ));
    }
    if parts.is_empty() {
        line1
    } else {
        format!("{line1}\n({})", parts.join(" · "))
    }
}

/// Ultra-compact single tag for `/scan` rows.
pub fn format_scan_decision_tag(b: &DecisionBundle) -> String {
    let c = &b.consensus;
    format!(
        "S1: {} ({:.0}% alert, {:.0}% trap, {})",
        humanize_archetype(&c.archetype),
        c.alert_worthy * 100.0,
        c.trap_risk * 100.0,
        c.label,
    )
}

// ---------------------------------------------------------------- Postgres Shadow Ledger & Grader

pub async fn record_decision_eval(
    pool: &deadpool_postgres::Pool,
    coin: &str,
    source: &str,
    price_t0: f64,
    det_bias: &str,
    det_score: i32,
    det_anomalies: usize,
    bundle: &DecisionBundle,
) {
    if !price_t0.is_finite() || price_t0 <= 0.0 {
        return;
    }
    let Ok(client) = pool.get().await else { return };
    let j = bundle.jev.as_ref();
    let o = bundle.openai.as_ref();
    let c = &bundle.consensus;

    let jev_ok = j.is_some();
    let jev_model = j.map(|v| v.model.as_str());
    let jev_ms = j.map(|v| v.latency_ms as i32);
    let jev_alert_p = j.map(|v| v.alert_worthy);
    let jev_arch = j.map(|v| v.archetype.as_str());
    let jev_arch_p = j.map(|v| v.archetype_p);
    let jev_bias = j.map(|v| v.bias.as_str());
    let jev_bull = j.map(|v| v.bull_p);
    let jev_bear = j.map(|v| v.bear_p);
    let jev_wait = j.map(|v| v.wait_p);
    let jev_conv = j.map(|v| v.conviction);
    let jev_trap = j.map(|v| v.trap_risk);

    let oai_ok = o.is_some();
    let oai_model = o.map(|v| v.model.as_str());
    let oai_ms = o.map(|v| v.latency_ms as i32);
    let oai_alert_p = o.map(|v| v.alert_worthy);
    let oai_arch = o.map(|v| v.archetype.as_str());
    let oai_arch_p = o.map(|v| v.archetype_p);
    let oai_bias = o.map(|v| v.bias.as_str());
    let oai_bull = o.map(|v| v.bull_p);
    let oai_bear = o.map(|v| v.bear_p);
    let oai_wait = o.map(|v| v.wait_p);
    let oai_conv = o.map(|v| v.conviction);
    let oai_trap = o.map(|v| v.trap_risk);

    let anomalies_i32 = det_anomalies as i32;
    let sql = "INSERT INTO whale_decision_eval (
            at, coin, source, price_t0, det_bias, det_score, det_anomalies,
            jev_ok, jev_model, jev_ms, jev_alert_p, jev_archetype, jev_archetype_p,
            jev_bias, jev_bull_p, jev_bear_p, jev_wait_p, jev_conviction, jev_trap_p,
            oai_ok, oai_model, oai_ms, oai_alert_p, oai_archetype, oai_archetype_p,
            oai_bias, oai_bull_p, oai_bear_p, oai_wait_p, oai_conviction, oai_trap_p,
            consensus_alert_p, consensus_archetype, consensus_bias,
            consensus_bull_p, consensus_bear_p, consensus_wait_p,
            consensus_conviction, consensus_trap_p, models_agreed, gate_mode, gate_passed
        ) VALUES (
            $1, $2, $3, $4, $5, $6, $7,
            $8, $9, $10, $11, $12, $13,
            $14, $15, $16, $17, $18, $19,
            $20, $21, $22, $23, $24, $25,
            $26, $27, $28, $29, $30, $31,
            $32, $33, $34,
            $35, $36, $37,
            $38, $39, $40, $41, $42
        )";

    if let Err(e) = client
        .execute(
            sql,
            &[
                &bundle.evaluated_at,
                &coin,
                &source,
                &price_t0,
                &det_bias,
                &det_score,
                &anomalies_i32,
                &jev_ok,
                &jev_model,
                &jev_ms,
                &jev_alert_p,
                &jev_arch,
                &jev_arch_p,
                &jev_bias,
                &jev_bull,
                &jev_bear,
                &jev_wait,
                &jev_conv,
                &jev_trap,
                &oai_ok,
                &oai_model,
                &oai_ms,
                &oai_alert_p,
                &oai_arch,
                &oai_arch_p,
                &oai_bias,
                &oai_bull,
                &oai_bear,
                &oai_wait,
                &oai_conv,
                &oai_trap,
                &c.alert_worthy,
                &c.archetype,
                &c.bias,
                &c.bull_p,
                &c.bear_p,
                &c.wait_p,
                &c.conviction,
                &c.trap_risk,
                &c.models_agreed,
                &bundle.mode,
                &bundle.gate_passed,
            ],
        )
        .await
    {
        tracing::warn!(coin, error = %e, "recording whale_decision_eval row");
    }
}

/// Pure window predicate for eval horizon grading: due only when `age_ms` is inside `[min_ms, max_ms]`.
/// Enforcing the upper bound in SQL prevents expired stale rows from starving `LIMIT`.
pub fn eval_horizon_in_window(age_ms: i64, min_ms: i64, max_ms: i64) -> bool {
    age_ms >= min_ms && age_ms <= max_ms
}

/// Backfill realized +15m, +1h, +4h, +24h outcomes and rolling 24h MFE/MAE price extremes.
pub async fn grade_pending_outcomes(state: &AppState) -> usize {
    let Ok(client) = state.work.get().await else { return 0 };
    let now = now_ms();
    let min_15m = now - 45 * 60_000;
    let max_15m = now - 15 * 60_000;
    let min_1h = now - 2 * 60 * 60_000;
    let max_1h = now - 60 * 60_000;
    let min_4h = now - 8 * 60 * 60_000;
    let max_4h = now - 4 * 60 * 60_000;
    let min_24h = now - 36 * 60 * 60_000;
    let max_24h = now - 24 * 60 * 60_000;

    let mut price_cache: HashMap<String, f64> = HashMap::new();

    // 1. Bulk-update rolling 24h MFE/MAE extremes per active coin so excursion tracking
    // covers ALL rows in the last 24h without starving horizon grading.
    if let Ok(active_coins) = client
        .query("SELECT DISTINCT coin FROM whale_decision_eval WHERE at >= $1", &[&max_24h])
        .await
    {
        for r in active_coins {
            let coin: String = r.get(0);
            let brief = build_coin_brief(state, &coin, 5, false).await;
            let Some(p) = brief["price"].as_f64().filter(|v| v.is_finite() && *v > 0.0) else {
                continue;
            };
            price_cache.insert(coin.clone(), p);
            let _ = client
                .execute(
                    "UPDATE whale_decision_eval
                     SET max_price_24h = GREATEST(COALESCE(max_price_24h, price_t0), $2),
                         min_price_24h = LEAST(COALESCE(min_price_24h, price_t0), $2)
                     WHERE coin = $1 AND at >= $3",
                    &[&coin, &p, &max_24h],
                )
                .await;
        }
    }

    // 2. Select ONLY rows whose ungraded horizons are still inside their valid lag window.
    let Ok(rows) = client
        .query(
            "SELECT id, coin, at, price_t0,
                    graded_15m_at IS NULL AND at BETWEEN $1 AND $2 AS need_15m,
                    graded_1h_at  IS NULL AND at BETWEEN $3 AND $4 AS need_1h,
                    graded_4h_at  IS NULL AND at BETWEEN $5 AND $6 AS need_4h,
                    graded_24h_at IS NULL AND at BETWEEN $7 AND $8 AS need_24h
             FROM whale_decision_eval
             WHERE (graded_15m_at IS NULL AND at BETWEEN $1 AND $2)
                OR (graded_1h_at  IS NULL AND at BETWEEN $3 AND $4)
                OR (graded_4h_at  IS NULL AND at BETWEEN $5 AND $6)
                OR (graded_24h_at IS NULL AND at BETWEEN $7 AND $8)
             ORDER BY at DESC
             LIMIT 500",
            &[&min_15m, &max_15m, &min_1h, &max_1h, &min_4h, &max_4h, &min_24h, &max_24h],
        )
        .await
    else {
        return 0;
    };

    if rows.is_empty() {
        return 0;
    }

    let mut graded = 0usize;

    for row in rows {
        let id: i64 = row.get(0);
        let coin: String = row.get(1);
        let at: i64 = row.get(2);
        let p0: f64 = row.get(3);
        let need_15m: bool = row.get(4);
        let need_1h: bool = row.get(5);
        let need_4h: bool = row.get(6);
        let need_24h: bool = row.get(7);
        if !p0.is_finite() || p0 <= 0.0 {
            continue;
        }
        let current_px = if let Some(&p) = price_cache.get(&coin) {
            p
        } else {
            let brief = build_coin_brief(state, &coin, 5, false).await;
            let Some(p) = brief["price"].as_f64().filter(|v| v.is_finite() && *v > 0.0) else {
                continue;
            };
            price_cache.insert(coin.clone(), p);
            p
        };

        let ret_pct = ((current_px - p0) / p0) * 100.0;
        let age_ms = now - at;

        if need_15m && eval_horizon_in_window(age_ms, 15 * 60_000, 45 * 60_000) {
            let _ = client
                .execute(
                    "UPDATE whale_decision_eval SET price_15m = $2, ret_15m_pct = $3, graded_15m_at = $4 WHERE id = $1",
                    &[&id, &current_px, &ret_pct, &now],
                )
                .await;
            graded += 1;
        }
        if need_1h && eval_horizon_in_window(age_ms, 60 * 60_000, 2 * 60 * 60_000) {
            let _ = client
                .execute(
                    "UPDATE whale_decision_eval SET price_1h = $2, ret_1h_pct = $3, graded_1h_at = $4 WHERE id = $1",
                    &[&id, &current_px, &ret_pct, &now],
                )
                .await;
            graded += 1;
        }
        if need_4h && eval_horizon_in_window(age_ms, 4 * 60 * 60_000, 8 * 60 * 60_000) {
            let _ = client
                .execute(
                    "UPDATE whale_decision_eval SET price_4h = $2, ret_4h_pct = $3, graded_4h_at = $4 WHERE id = $1",
                    &[&id, &current_px, &ret_pct, &now],
                )
                .await;
            graded += 1;
        }
        if need_24h && eval_horizon_in_window(age_ms, 24 * 60 * 60_000, 36 * 60 * 60_000) {
            let _ = client
                .execute(
                    "UPDATE whale_decision_eval
                     SET price_24h = $2,
                         ret_24h_pct = $3,
                         graded_24h_at = $4,
                         max_price_24h = GREATEST(COALESCE(max_price_24h, price_t0), $2),
                         min_price_24h = LEAST(COALESCE(min_price_24h, price_t0), $2)
                     WHERE id = $1",
                    &[&id, &current_px, &ret_pct, &now],
                )
                .await;
            graded += 1;
        }
    }
    graded
}

/// Sample BTC/ETH/SOL periodically in shadow mode to build unbiased calibration coverage
/// and keep System-1 regime badges warm for `/scan`.
pub async fn sample_baseline_coins(state: &AppState) {
    if !state.decisions.is_configured() || state.decisions.mode() == DecisionMode::Off {
        return;
    }
    for coin in ["BTC", "ETH", "SOL"] {
        let brief = build_coin_brief(state, coin, 15, true).await;
        let Some(price) = brief["price"].as_f64().filter(|v| v.is_finite() && *v > 0.0) else {
            continue;
        };
        let conf = &brief["confluence"];
        let det_bias = conf["bias"].as_str().unwrap_or("neutral");
        let det_score = conf["score"].as_i64().unwrap_or(0) as i32;
        let det_anomalies = conf["anomalyCount"].as_u64().unwrap_or(0) as usize;
        let md = render_brief_markdown(&brief);
        // Baseline samples always evaluate BOTH configured models in shadow mode so head-to-head
        // data is never skewed by a single-provider gate setting.
        if let Some(bundle) = state.decisions.evaluate(coin, &md, Some(DecisionMode::Shadow)).await {
            record_decision_eval(
                &state.work,
                coin,
                "periodic_sample",
                price,
                det_bias,
                det_score,
                det_anomalies,
                &bundle,
            )
            .await;
        }
    }
}

// ---------------------------------------------------------------- Pure Calibration Aggregator

#[derive(Clone, Debug)]
pub struct EvalRow {
    pub at: i64,
    pub coin: String,
    pub source: String,
    pub price_t0: f64,
    pub det_bias: String,
    pub det_score: i32,
    pub jev_ok: bool,
    pub jev_ms: Option<i32>,
    pub jev_alert_p: Option<f64>,
    pub jev_bias: Option<String>,
    pub jev_bull_p: Option<f64>,
    pub jev_bear_p: Option<f64>,
    pub jev_trap_p: Option<f64>,
    pub oai_ok: bool,
    pub oai_ms: Option<i32>,
    pub oai_alert_p: Option<f64>,
    pub oai_bias: Option<String>,
    pub oai_bull_p: Option<f64>,
    pub oai_bear_p: Option<f64>,
    pub oai_trap_p: Option<f64>,
    pub consensus_alert_p: Option<f64>,
    pub consensus_archetype: Option<String>,
    pub consensus_bias: Option<String>,
    pub consensus_bull_p: Option<f64>,
    pub consensus_bear_p: Option<f64>,
    pub consensus_trap_p: Option<f64>,
    pub models_agreed: Option<bool>,
    pub gate_passed: bool,
    pub ret_15m_pct: Option<f64>,
    pub ret_1h_pct: Option<f64>,
    pub ret_4h_pct: Option<f64>,
    pub ret_24h_pct: Option<f64>,
    pub max_price_24h: Option<f64>,
    pub min_price_24h: Option<f64>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineStats {
    pub calls_total: usize,
    pub directional_calls: usize,
    pub graded_15m: usize,
    pub hit_rate_15m: Option<f64>,
    pub avg_signed_ret_15m_pct: Option<f64>,
    pub brier_15m: Option<f64>,
    pub graded_1h: usize,
    pub hit_rate_1h: Option<f64>,
    pub avg_signed_ret_1h_pct: Option<f64>,
    pub brier_1h: Option<f64>,
    pub graded_4h: usize,
    pub hit_rate_4h: Option<f64>,
    pub graded_24h: usize,
    pub hit_rate_24h: Option<f64>,
    pub avg_signed_ret_24h_pct: Option<f64>,
    pub avg_mfe_pct: Option<f64>,
    pub avg_mae_pct: Option<f64>,
    pub high_conf_1h_n: usize,
    pub high_conf_hit_rate_1h: Option<f64>,
    pub trap_flagged_1h_n: usize,
    pub trap_precision_1h: Option<f64>,
    pub median_latency_ms: Option<i32>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EvalReport {
    pub hours: i64,
    pub total_rows: usize,
    pub alert_candidates: usize,
    pub both_ok_rows: usize,
    pub agreement_rate: Option<f64>,
    pub deterministic: EngineStats,
    pub jev: EngineStats,
    pub openai: EngineStats,
    pub consensus_all: EngineStats,
    pub consensus_agreed: EngineStats,
}

fn signed_return(bias: &str, ret_pct: f64) -> Option<f64> {
    match bias {
        "bullish" => Some(ret_pct),
        "bearish" => Some(-ret_pct),
        _ => None,
    }
}

/// Compute directional Maximum Favorable Excursion (`>= 0`) and Maximum Adverse Excursion (`<= 0`)
/// as percentages of `price_t0` from rolling `[min_px, max_px]`.
pub fn directional_mfe_mae(bias: &str, price_t0: f64, max_px: Option<f64>, min_px: Option<f64>) -> Option<(f64, f64)> {
    if !(price_t0.is_finite() && price_t0 > 0.0) {
        return None;
    }
    let hi = max_px.filter(|v| v.is_finite() && *v > 0.0)?;
    let lo = min_px.filter(|v| v.is_finite() && *v > 0.0)?;
    let up = ((hi - price_t0) / price_t0) * 100.0;
    let dn = ((lo - price_t0) / price_t0) * 100.0;
    match bias {
        "bullish" => Some((up.max(0.0), dn.min(0.0))),
        "bearish" => Some(((-dn).max(0.0), (-up).min(0.0))),
        _ => None,
    }
}

fn dir_prob(bias: &str, bull_p: Option<f64>, bear_p: Option<f64>) -> Option<f64> {
    match bias {
        "bullish" => bull_p,
        "bearish" => bear_p,
        _ => None,
    }
}

fn median_i32(vals: &mut [i32]) -> Option<i32> {
    if vals.is_empty() {
        return None;
    }
    vals.sort_unstable();
    Some(vals[vals.len() / 2])
}

struct Acc {
    calls: usize,
    dir_calls: usize,
    n15: usize,
    hits15: usize,
    sum_ret15: f64,
    brier15_sum: f64,
    brier15_n: usize,
    n1h: usize,
    hits1h: usize,
    sum_ret1h: f64,
    brier1h_sum: f64,
    brier1h_n: usize,
    n4h: usize,
    hits4h: usize,
    n24h: usize,
    hits24h: usize,
    sum_ret24h: f64,
    excursion_n: usize,
    sum_mfe: f64,
    sum_mae: f64,
    hc1h_n: usize,
    hc1h_hits: usize,
    trap1h_n: usize,
    trap1h_hits: usize,
    latencies: Vec<i32>,
}

impl Acc {
    fn new() -> Self {
        Self {
            calls: 0,
            dir_calls: 0,
            n15: 0,
            hits15: 0,
            sum_ret15: 0.0,
            brier15_sum: 0.0,
            brier15_n: 0,
            n1h: 0,
            hits1h: 0,
            sum_ret1h: 0.0,
            brier1h_sum: 0.0,
            brier1h_n: 0,
            n4h: 0,
            hits4h: 0,
            n24h: 0,
            hits24h: 0,
            sum_ret24h: 0.0,
            excursion_n: 0,
            sum_mfe: 0.0,
            sum_mae: 0.0,
            hc1h_n: 0,
            hc1h_hits: 0,
            trap1h_n: 0,
            trap1h_hits: 0,
            latencies: Vec::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        bias: &str,
        prob: Option<f64>,
        trap_p: Option<f64>,
        det_bias: &str,
        latency_ms: Option<i32>,
        price_t0: f64,
        ret_15m: Option<f64>,
        ret_1h: Option<f64>,
        ret_4h: Option<f64>,
        ret_24h: Option<f64>,
        max_px_24h: Option<f64>,
        min_px_24h: Option<f64>,
    ) {
        self.calls += 1;
        if let Some(ms) = latency_ms {
            self.latencies.push(ms);
        }
        if let (Some(tp), Some(r1h)) = (trap_p.filter(|p| *p >= 0.70), ret_1h) {
            let _ = tp;
            if let Some(det_signed) = signed_return(det_bias, r1h) {
                self.trap1h_n += 1;
                if det_signed <= 0.0 {
                    self.trap1h_hits += 1;
                }
            }
        }
        if !matches!(bias, "bullish" | "bearish") {
            return;
        }
        self.dir_calls += 1;
        if let Some(sr) = ret_15m.and_then(|r| signed_return(bias, r)) {
            self.n15 += 1;
            self.sum_ret15 += sr;
            let hit = sr > 0.0;
            if hit {
                self.hits15 += 1;
            }
            if let Some(p) = prob {
                let y = if hit { 1.0 } else { 0.0 };
                self.brier15_sum += (p - y).powi(2);
                self.brier15_n += 1;
            }
        }
        if let Some(sr) = ret_1h.and_then(|r| signed_return(bias, r)) {
            self.n1h += 1;
            self.sum_ret1h += sr;
            let hit = sr > 0.0;
            if hit {
                self.hits1h += 1;
            }
            if let Some(p) = prob {
                let y = if hit { 1.0 } else { 0.0 };
                self.brier1h_sum += (p - y).powi(2);
                self.brier1h_n += 1;
                if p >= 0.65 {
                    self.hc1h_n += 1;
                    if hit {
                        self.hc1h_hits += 1;
                    }
                }
            }
        }
        if let Some(sr) = ret_4h.and_then(|r| signed_return(bias, r)) {
            self.n4h += 1;
            if sr > 0.0 {
                self.hits4h += 1;
            }
        }
        if let Some(sr) = ret_24h.and_then(|r| signed_return(bias, r)) {
            self.n24h += 1;
            self.sum_ret24h += sr;
            if sr > 0.0 {
                self.hits24h += 1;
            }
        }
        if let Some((mfe, mae)) = directional_mfe_mae(bias, price_t0, max_px_24h, min_px_24h) {
            self.excursion_n += 1;
            self.sum_mfe += mfe;
            self.sum_mae += mae;
        }
    }

    fn finish(mut self) -> EngineStats {
        EngineStats {
            calls_total: self.calls,
            directional_calls: self.dir_calls,
            graded_15m: self.n15,
            hit_rate_15m: (self.n15 > 0).then(|| self.hits15 as f64 / self.n15 as f64),
            avg_signed_ret_15m_pct: (self.n15 > 0).then(|| self.sum_ret15 / self.n15 as f64),
            brier_15m: (self.brier15_n > 0).then(|| self.brier15_sum / self.brier15_n as f64),
            graded_1h: self.n1h,
            hit_rate_1h: (self.n1h > 0).then(|| self.hits1h as f64 / self.n1h as f64),
            avg_signed_ret_1h_pct: (self.n1h > 0).then(|| self.sum_ret1h / self.n1h as f64),
            brier_1h: (self.brier1h_n > 0).then(|| self.brier1h_sum / self.brier1h_n as f64),
            graded_4h: self.n4h,
            hit_rate_4h: (self.n4h > 0).then(|| self.hits4h as f64 / self.n4h as f64),
            graded_24h: self.n24h,
            hit_rate_24h: (self.n24h > 0).then(|| self.hits24h as f64 / self.n24h as f64),
            avg_signed_ret_24h_pct: (self.n24h > 0).then(|| self.sum_ret24h / self.n24h as f64),
            avg_mfe_pct: (self.excursion_n > 0).then(|| self.sum_mfe / self.excursion_n as f64),
            avg_mae_pct: (self.excursion_n > 0).then(|| self.sum_mae / self.excursion_n as f64),
            high_conf_1h_n: self.hc1h_n,
            high_conf_hit_rate_1h: (self.hc1h_n > 0).then(|| self.hc1h_hits as f64 / self.hc1h_n as f64),
            trap_flagged_1h_n: self.trap1h_n,
            trap_precision_1h: (self.trap1h_n > 0).then(|| self.trap1h_hits as f64 / self.trap1h_n as f64),
            median_latency_ms: median_i32(&mut self.latencies),
        }
    }
}

pub fn compute_eval_report(rows: &[EvalRow], hours: i64) -> EvalReport {
    let mut det = Acc::new();
    let mut jev = Acc::new();
    let mut oai = Acc::new();
    let mut cons_all = Acc::new();
    let mut cons_agreed = Acc::new();

    let mut alert_candidates = 0usize;
    let mut both_ok = 0usize;
    let mut agreed_n = 0usize;

    for r in rows {
        if r.source == "alert_candidate" {
            alert_candidates += 1;
        }
        if r.jev_ok && r.oai_ok {
            both_ok += 1;
            if r.models_agreed == Some(true) {
                agreed_n += 1;
            }
        }
        det.push(
            &r.det_bias,
            None,
            None,
            &r.det_bias,
            None,
            r.price_t0,
            r.ret_15m_pct,
            r.ret_1h_pct,
            r.ret_4h_pct,
            r.ret_24h_pct,
            r.max_price_24h,
            r.min_price_24h,
        );

        if r.jev_ok {
            let b = r.jev_bias.as_deref().unwrap_or("wait");
            let p = dir_prob(b, r.jev_bull_p, r.jev_bear_p);
            jev.push(
                b,
                p,
                r.jev_trap_p,
                &r.det_bias,
                r.jev_ms,
                r.price_t0,
                r.ret_15m_pct,
                r.ret_1h_pct,
                r.ret_4h_pct,
                r.ret_24h_pct,
                r.max_price_24h,
                r.min_price_24h,
            );
        }
        if r.oai_ok {
            let b = r.oai_bias.as_deref().unwrap_or("wait");
            let p = dir_prob(b, r.oai_bull_p, r.oai_bear_p);
            oai.push(
                b,
                p,
                r.oai_trap_p,
                &r.det_bias,
                r.oai_ms,
                r.price_t0,
                r.ret_15m_pct,
                r.ret_1h_pct,
                r.ret_4h_pct,
                r.ret_24h_pct,
                r.max_price_24h,
                r.min_price_24h,
            );
        }
        if let Some(cb) = r.consensus_bias.as_deref() {
            let p = dir_prob(cb, r.consensus_bull_p, r.consensus_bear_p);
            let max_lat = match (r.jev_ms, r.oai_ms) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            cons_all.push(
                cb,
                p,
                r.consensus_trap_p,
                &r.det_bias,
                max_lat,
                r.price_t0,
                r.ret_15m_pct,
                r.ret_1h_pct,
                r.ret_4h_pct,
                r.ret_24h_pct,
                r.max_price_24h,
                r.min_price_24h,
            );
            if r.models_agreed == Some(true) {
                cons_agreed.push(
                    cb,
                    p,
                    r.consensus_trap_p,
                    &r.det_bias,
                    max_lat,
                    r.price_t0,
                    r.ret_15m_pct,
                    r.ret_1h_pct,
                    r.ret_4h_pct,
                    r.ret_24h_pct,
                    r.max_price_24h,
                    r.min_price_24h,
                );
            }
        }
    }

    EvalReport {
        hours,
        total_rows: rows.len(),
        alert_candidates,
        both_ok_rows: both_ok,
        agreement_rate: (both_ok > 0).then(|| agreed_n as f64 / both_ok as f64),
        deterministic: det.finish(),
        jev: jev.finish(),
        openai: oai.finish(),
        consensus_all: cons_all.finish(),
        consensus_agreed: cons_agreed.finish(),
    }
}

pub async fn load_eval_rows(
    pool: &deadpool_postgres::Pool,
    hours: i64,
    coin: Option<&str>,
) -> anyhow::Result<Vec<EvalRow>> {
    let client = pool.get().await?;
    let since = now_ms() - hours.clamp(1, 24 * 30) * 3_600_000;
    let rows = if let Some(c) = coin {
        client
            .query(
                "SELECT at, coin, source, price_t0, det_bias, det_score,
                        jev_ok, jev_ms, jev_alert_p, jev_bias, jev_bull_p, jev_bear_p, jev_trap_p,
                        oai_ok, oai_ms, oai_alert_p, oai_bias, oai_bull_p, oai_bear_p, oai_trap_p,
                        consensus_alert_p, consensus_archetype, consensus_bias, consensus_bull_p, consensus_bear_p, consensus_trap_p,
                        models_agreed, gate_passed, ret_15m_pct, ret_1h_pct, ret_4h_pct,
                        ret_24h_pct, max_price_24h, min_price_24h
                 FROM whale_decision_eval
                 WHERE at >= $1 AND coin = $2
                 ORDER BY at DESC
                 LIMIT 2000",
                &[&since, &c],
            )
            .await?
    } else {
        client
            .query(
                "SELECT at, coin, source, price_t0, det_bias, det_score,
                        jev_ok, jev_ms, jev_alert_p, jev_bias, jev_bull_p, jev_bear_p, jev_trap_p,
                        oai_ok, oai_ms, oai_alert_p, oai_bias, oai_bull_p, oai_bear_p, oai_trap_p,
                        consensus_alert_p, consensus_archetype, consensus_bias, consensus_bull_p, consensus_bear_p, consensus_trap_p,
                        models_agreed, gate_passed, ret_15m_pct, ret_1h_pct, ret_4h_pct,
                        ret_24h_pct, max_price_24h, min_price_24h
                 FROM whale_decision_eval
                 WHERE at >= $1
                 ORDER BY at DESC
                 LIMIT 2000",
                &[&since],
            )
            .await?
    };

    Ok(rows
        .into_iter()
        .map(|r| EvalRow {
            at: r.get(0),
            coin: r.get(1),
            source: r.get(2),
            price_t0: r.get(3),
            det_bias: r.get(4),
            det_score: r.get(5),
            jev_ok: r.get(6),
            jev_ms: r.get(7),
            jev_alert_p: r.get(8),
            jev_bias: r.get(9),
            jev_bull_p: r.get(10),
            jev_bear_p: r.get(11),
            jev_trap_p: r.get(12),
            oai_ok: r.get(13),
            oai_ms: r.get(14),
            oai_alert_p: r.get(15),
            oai_bias: r.get(16),
            oai_bull_p: r.get(17),
            oai_bear_p: r.get(18),
            oai_trap_p: r.get(19),
            consensus_alert_p: r.get(20),
            consensus_archetype: r.get(21),
            consensus_bias: r.get(22),
            consensus_bull_p: r.get(23),
            consensus_bear_p: r.get(24),
            consensus_trap_p: r.get(25),
            models_agreed: r.get(26),
            gate_passed: r.get(27),
            ret_15m_pct: r.get(28),
            ret_1h_pct: r.get(29),
            ret_4h_pct: r.get(30),
            ret_24h_pct: r.get(31),
            max_price_24h: r.get(32),
            min_price_24h: r.get(33),
        })
        .collect())
}

pub fn format_telegram_eval_report(report: &EvalReport, mode: DecisionMode, jev_on: bool, oai_on: bool) -> String {
    let pct = |o: Option<f64>| o.map_or_else(|| "n/a".into(), |v| format!("{:.0}%", v * 100.0));
    let brier = |o: Option<f64>| o.map_or_else(|| "n/a".into(), |v| format!("{v:.3}"));
    let ms = |o: Option<i32>| o.map_or_else(|| "n/a".into(), |v| format!("{v}ms"));
    let ret = |o: Option<f64>| o.map_or_else(|| "n/a".into(), |v| format!("{v:+.2}%"));

    let mut lines = vec![
        format!("System-1 Decision Bake-Off ({}h)", report.hours),
        format!(
            "Mode: {} · Jev: {} · OpenAI: {}",
            mode.as_str().to_uppercase(),
            if jev_on { "ON" } else { "OFF" },
            if oai_on { "ON" } else { "OFF" },
        ),
        format!(
            "Samples: {} total ({} alert candidates · {} paired · agreement {})",
            report.total_rows,
            report.alert_candidates,
            report.both_ok_rows,
            pct(report.agreement_rate)
        ),
        String::new(),
    ];

    if report.total_rows == 0 {
        lines.push("No samples recorded yet. Baseline samples run every 10m + on every alert candidate.".into());
        lines.push("Run /eval test BTC right now to run a live side-by-side test.".into());
        return lines.join("\n");
    }

    let fmt_eng = |name: &str, s: &EngineStats| -> String {
        let exc = match (s.avg_mfe_pct, s.avg_mae_pct) {
            (Some(mfe), Some(mae)) => format!(" | MFE/MAE {mfe:+.2}%/{mae:+.2}%"),
            _ => String::new(),
        };
        let d24 = if s.graded_24h > 0 {
            format!(" | 24h {} (n={})", pct(s.hit_rate_24h), s.graded_24h)
        } else {
            String::new()
        };
        format!(
            "• {name}: dir={} | 15m {} ({}, n={}) | 1h {} ({}, brier {}, n={}){d24}{exc} | lat {}",
            s.directional_calls,
            pct(s.hit_rate_15m),
            ret(s.avg_signed_ret_15m_pct),
            s.graded_15m,
            pct(s.hit_rate_1h),
            ret(s.avg_signed_ret_1h_pct),
            brier(s.brier_1h),
            s.graded_1h,
            ms(s.median_latency_ms),
        )
    };

    lines.push("Directional Accuracy & Calibration (lower Brier = better):".into());
    lines.push(fmt_eng("Deterministic", &report.deterministic));
    lines.push(fmt_eng("Jev", &report.jev));
    lines.push(fmt_eng("OpenAI Luna", &report.openai));
    lines.push(fmt_eng("Consensus", &report.consensus_all));
    lines.push(fmt_eng("2/2 Agreed", &report.consensus_agreed));

    if report.jev.trap_flagged_1h_n > 0 || report.openai.trap_flagged_1h_n > 0 {
        lines.push(String::new());
        lines.push(format!(
            "Trap Risk ≥70% Precision (1h): Jev {} (n={}) · OpenAI {} (n={})",
            pct(report.jev.trap_precision_1h),
            report.jev.trap_flagged_1h_n,
            pct(report.openai.trap_precision_1h),
            report.openai.trap_flagged_1h_n,
        ));
    }

    lines.push(String::new());
    lines.push("Commands: /eval test BTC · /eval mode shadow|gate|jev|openai".into());
    lines.join("\n")
}

// ---------------------------------------------------------------- HTTP Handlers

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvalQuery {
    pub hours: Option<i64>,
    pub coin: Option<String>,
}

/// `GET /api/whales/decisions/eval?hours=72&coin=BTC`
pub async fn get_eval(State(state): State<AppState>, Query(q): Query<EvalQuery>) -> ApiResult<Json<Value>> {
    let hours = q.hours.unwrap_or(72).clamp(1, 24 * 30);
    let coin = q
        .coin
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_uppercase);
    if let Some(c) = coin.as_deref() {
        if !valid_coin(c) {
            return Err(ApiError::bad_request("invalid coin"));
        }
    }
    let rows = load_eval_rows(&state.pool, hours, coin.as_deref()).await?;
    let report = compute_eval_report(&rows, hours);
    let paper = crate::paper_trades::compact_summary_json(&state.pool, hours, coin.as_deref()).await;
    let recent: Vec<Value> = rows
        .iter()
        .take(20)
        .map(|r| {
            let mfe_mae = r
                .consensus_bias
                .as_deref()
                .and_then(|b| directional_mfe_mae(b, r.price_t0, r.max_price_24h, r.min_price_24h))
                .or_else(|| directional_mfe_mae(&r.det_bias, r.price_t0, r.max_price_24h, r.min_price_24h));
            json!({
                "at": r.at,
                "coin": r.coin,
                "source": r.source,
                "priceT0": r.price_t0,
                "detBias": r.det_bias,
                "detScore": r.det_score,
                "jev": r.jev_ok.then(|| json!({ "ms": r.jev_ms, "alertP": r.jev_alert_p, "bias": r.jev_bias, "trapP": r.jev_trap_p })),
                "openai": r.oai_ok.then(|| json!({ "ms": r.oai_ms, "alertP": r.oai_alert_p, "bias": r.oai_bias, "trapP": r.oai_trap_p })),
                "consensus": {
                    "alertP": r.consensus_alert_p,
                    "archetype": r.consensus_archetype,
                    "bias": r.consensus_bias,
                    "trapP": r.consensus_trap_p,
                    "agreed": r.models_agreed,
                    "gatePassed": r.gate_passed,
                },
                "ret15mPct": r.ret_15m_pct,
                "ret1hPct": r.ret_1h_pct,
                "ret4hPct": r.ret_4h_pct,
                "ret24hPct": r.ret_24h_pct,
                "mfePct": mfe_mae.map(|(mfe, _)| mfe),
                "maePct": mfe_mae.map(|(_, mae)| mae),
            })
        })
        .collect();

    Ok(Json(json!({
        "now": now_ms(),
        "status": state.decisions.status_json(),
        "report": report,
        "paper": paper,
        "recent": recent,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestDecisionBody {
    pub coin: Option<String>,
    pub window_min: Option<i64>,
    pub record: Option<bool>,
}

/// Manual decision tests default to `record = false` so ad-hoc probes do not pollute `whale_decision_eval`.
pub fn should_record_manual_test(body: &TestDecisionBody) -> bool {
    body.record.unwrap_or(false)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthDecision {
    Allow,
    RequireLinkedOwner,
    Deny(&'static str),
}

/// Pure policy check for operator-grade / cost-incurring endpoints.
/// - Valid `TRADOOR_ADMIN_KEY` or `TRADOOR_DECISION_ADMIN_TOKEN` always allows.
/// - Direct non-proxied localhost requests are allowed in dev (unless `strict_admin` + token configured).
/// - Proxied/public requests require a linked owner (or strict admin token when `strict_admin == true`).
pub fn evaluate_operator_auth(
    headers: &HeaderMap,
    presence_admin_ok: bool,
    decision_admin_configured: bool,
    decision_admin_ok: bool,
    strict_admin: bool,
) -> AuthDecision {
    if presence_admin_ok || (decision_admin_configured && decision_admin_ok) {
        return AuthDecision::Allow;
    }
    if strict_admin {
        if decision_admin_configured || is_proxied_request(headers) {
            return AuthDecision::Deny("valid admin bearer token (TRADOOR_ADMIN_KEY or TRADOOR_DECISION_ADMIN_TOKEN) required");
        }
        return AuthDecision::Allow;
    }
    if !is_proxied_request(headers) {
        return AuthDecision::Allow;
    }
    AuthDecision::RequireLinkedOwner
}

/// Whether `TRADOOR_PRIVATE_DESK` is set (`true`/`1`/`yes`/`on`), gating read-only desk dashboards on public hosts.
pub fn private_desk_enabled() -> bool {
    std::env::var("TRADOOR_PRIVATE_DESK")
        .ok()
        .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

/// Guard cost-incurring or private desk endpoints on proxied/public deployments.
pub async fn require_operator_auth(state: &AppState, headers: &HeaderMap, action: &str) -> ApiResult<()> {
    let presence_ok = state.presence.admits(headers);
    let dec_cfg = state.decisions.has_admin_token();
    let dec_ok = dec_cfg && state.decisions.verify_admin_token(extract_bearer_or_admin_token(headers));
    match evaluate_operator_auth(headers, presence_ok, dec_cfg, dec_ok, false) {
        AuthDecision::Allow => Ok(()),
        AuthDecision::Deny(msg) => Err(ApiError(StatusCode::FORBIDDEN, format!("{msg} to {action}"))),
        AuthDecision::RequireLinkedOwner => {
            let own = crate::api::owner(headers).map_err(|_| {
                ApiError(
                    StatusCode::FORBIDDEN,
                    format!("link Telegram/Discord in Settings or provide an admin bearer token to {action}"),
                )
            })?;
            let linked = match &state.notify {
                Some(n) => n.linked(&own).await.unwrap_or(false),
                None => false,
            };
            if !linked {
                return Err(ApiError(
                    StatusCode::FORBIDDEN,
                    format!("link Telegram/Discord in Settings or provide an admin bearer token to {action}"),
                ));
            }
            Ok(())
        }
    }
}

/// Strict admin guard for high-risk mutations (e.g. live execution kill-switch).
pub fn require_strict_admin_auth(state: &AppState, headers: &HeaderMap, action: &str) -> ApiResult<()> {
    let presence_ok = state.presence.admits(headers);
    let dec_cfg = state.decisions.has_admin_token();
    let dec_ok = dec_cfg && state.decisions.verify_admin_token(extract_bearer_or_admin_token(headers));
    match evaluate_operator_auth(headers, presence_ok, dec_cfg, dec_ok, true) {
        AuthDecision::Allow => Ok(()),
        AuthDecision::Deny(msg) => Err(ApiError(StatusCode::FORBIDDEN, format!("{msg} to {action}"))),
        AuthDecision::RequireLinkedOwner => Err(ApiError(StatusCode::FORBIDDEN, format!("admin token required to {action}"))),
    }
}

/// Optional read guard for desk dashboards (active only when `TRADOOR_PRIVATE_DESK=true`).
pub async fn require_desk_read_auth(state: &AppState, headers: &HeaderMap, action: &str) -> ApiResult<()> {
    if private_desk_enabled() {
        require_operator_auth(state, headers, action).await
    } else {
        Ok(())
    }
}

/// `POST /api/whales/decisions/test` — live side-by-side Jev vs OpenAI Decisions test on one coin.
pub async fn post_test(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TestDecisionBody>,
) -> ApiResult<Json<Value>> {
    require_operator_auth(&state, &headers, "run System-1 decision tests").await?;
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(AI_ASK, &client_key) || !state.limits.take(AI_GLOBAL, "global") {
        return Err(ApiError(StatusCode::TOO_MANY_REQUESTS, "rate limit reached — wait a moment".into()));
    }
    if !state.decisions.is_configured() {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "neither TRADOOR_JEV_API_KEY nor TRADOOR_OPENAI_API_KEY is configured".into(),
        ));
    }
    let coin = body.coin.as_deref().unwrap_or("BTC").trim().to_ascii_uppercase();
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("invalid coin"));
    }
    let w_min = body.window_min.unwrap_or(15).clamp(1, 1_440);
    let brief = build_coin_brief(&state, &coin, w_min, true).await;
    let md = render_brief_markdown(&brief);
    let conf = &brief["confluence"];
    let det_bias = conf["bias"].as_str().unwrap_or("neutral");
    let det_score = conf["score"].as_i64().unwrap_or(0) as i32;
    let det_anomalies = conf["anomalyCount"].as_u64().unwrap_or(0) as usize;

    let Some(bundle) = state.decisions.evaluate(&coin, &md, Some(DecisionMode::Shadow)).await else {
        return Err(ApiError(StatusCode::BAD_GATEWAY, "both decision providers failed".into()));
    };

    if should_record_manual_test(&body) {
        if let Some(px) = brief["price"].as_f64() {
            record_decision_eval(&state.work, &coin, "manual", px, det_bias, det_score, det_anomalies, &bundle).await;
        }
    }

    Ok(Json(json!({
        "coin": coin,
        "windowMin": w_min,
        "price": brief["price"],
        "deterministic": { "bias": det_bias, "score": det_score, "anomalyCount": det_anomalies },
        "decision": bundle,
        "summary": format_alert_decision_lines(&bundle),
    })))
}

#[derive(Deserialize)]
pub struct SetModeBody {
    pub mode: String,
}

fn extract_bearer_or_admin_token(headers: &HeaderMap) -> Option<&str> {
    if let Some(auth) = headers.get(axum::http::header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        if let Some(tok) = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer ")) {
            let t = tok.trim();
            if !t.is_empty() {
                return Some(t);
            }
        }
    }
    headers
        .get("x-admin-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn is_proxied_request(headers: &HeaderMap) -> bool {
    headers.contains_key("cf-connecting-ip")
        || headers.contains_key("x-forwarded-for")
        || headers.contains_key("x-real-ip")
}

/// `PATCH /api/whales/decisions/mode` — live switch between `shadow`, `gate`, `jev`, `openai`, `off`.
/// Guarded:
/// - If `TRADOOR_DECISION_ADMIN_TOKEN` is set, requires matching `Authorization: Bearer <token>` or `X-Admin-Token`.
/// - Otherwise requires valid `X-Tradoor-Owner` and, on proxied/public deployments (Cloudflare/nginx),
///   requires that owner to be linked to Telegram/Discord/Push notifications.
pub async fn patch_mode(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SetModeBody>,
) -> ApiResult<Json<Value>> {
    if state.decisions.has_admin_token() {
        if !state.decisions.verify_admin_token(extract_bearer_or_admin_token(&headers)) {
            return Err(ApiError(
                StatusCode::FORBIDDEN,
                "valid TRADOOR_DECISION_ADMIN_TOKEN bearer token required".into(),
            ));
        }
    } else {
        let own = crate::api::owner(&headers)?;
        if is_proxied_request(&headers) {
            let linked = match &state.notify {
                Some(n) => n.linked(&own).await.unwrap_or(false),
                None => false,
            };
            if !linked {
                return Err(ApiError(
                    StatusCode::FORBIDDEN,
                    "link Telegram/Discord in Settings or configure TRADOOR_DECISION_ADMIN_TOKEN to change decision mode remotely".into(),
                ));
            }
        }
    }
    let Some(mode) = DecisionMode::parse(&body.mode) else {
        return Err(ApiError::bad_request("mode must be shadow, gate, jev, openai, or off"));
    };
    let active = state.decisions.set_mode(mode);
    Ok(Json(json!({ "mode": active.as_str(), "status": state.decisions.status_json() })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VisualVerifyBody {
    pub coin: Option<String>,
    pub minutes: Option<i64>,
}

/// `POST /api/whales/visual/verify` — renders live 3h orderbook heatmap PNG & evaluates via OpenAI Decisions (`gpt-6-luna`).
pub async fn post_visual_verify(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<VisualVerifyBody>,
) -> ApiResult<Json<Value>> {
    require_operator_auth(&state, &headers, "run visual heatmap verification").await?;
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(AI_ASK, &client_key) || !state.limits.take(AI_GLOBAL, "global") {
        return Err(ApiError(StatusCode::TOO_MANY_REQUESTS, "rate limit reached — wait a moment".into()));
    }
    if !state.decisions.openai_configured() {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "TRADOOR_OPENAI_API_KEY is required for multimodal heatmap verification".into(),
        ));
    }
    let coin = body.coin.as_deref().unwrap_or("BTC").trim().to_ascii_uppercase();
    if !valid_coin(&coin) {
        return Err(ApiError::bad_request("invalid coin"));
    }
    if crate::heatmap::market_for_coin(&coin).is_none() {
        return Err(ApiError::bad_request("heatmap vision is currently recorded for BTC, ETH, and SOL"));
    }
    let minutes = body.minutes.unwrap_or(180).clamp(15, 720);
    let brief = build_coin_brief(&state, &coin, 15, true).await;
    let Some((png, cols)) = heatmap_vision::build_coin_heatmap_png(&state, &coin, &brief, minutes).await else {
        return Err(ApiError::not_found("not enough heatmap history recorded for this coin yet"));
    };
    let md = render_brief_markdown(&brief);
    let Some(verdict) = state.decisions.verify_heatmap_visual(&md, &png, cols).await else {
        return Err(ApiError(StatusCode::BAD_GATEWAY, "multimodal visual decision request failed".into()));
    };
    let conf = &brief["confluence"];
    Ok(Json(json!({
        "coin": coin,
        "minutes": minutes,
        "price": brief["price"],
        "pngBytes": png.len(),
        "heatmapUrl": format!("/api/whales/visual/heatmap.png?coin={coin}&minutes={minutes}"),
        "deterministic": {
            "bias": conf["bias"],
            "score": conf["score"],
            "anomalyCount": conf["anomalyCount"],
        },
        "visual": verdict,
        "summary": format_visual_line(&verdict),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_live_openai_decisions_response() {
        let sample = json!({
            "model": "gpt-6-luna",
            "usage": { "input_tokens": 1871, "output_tokens": 0 },
            "answers": [
                { "type": "predicate", "name": "alert_worthy", "probability": 0.31 },
                {
                    "type": "choice",
                    "name": "archetype",
                    "choice": "passive_absorption",
                    "confidence": 0.58,
                    "probabilities": [
                        { "value": "passive_absorption", "probability": 0.64 },
                        { "value": "trap_or_spoof", "probability": 0.22 }
                    ]
                },
                {
                    "type": "choice",
                    "name": "bias",
                    "choice": "wait",
                    "confidence": 1.0,
                    "probabilities": [
                        { "value": "bullish", "probability": 0.0 },
                        { "value": "bearish", "probability": 0.0 },
                        { "value": "wait", "probability": 1.0 }
                    ]
                },
                { "type": "score", "name": "conviction", "score": 2.0, "confidence": 1.0 },
                { "type": "predicate", "name": "trap_risk", "probability": 0.72 }
            ]
        });
        let v = parse_openai_decisions_response(&sample, "gpt-6-luna", 240).expect("parsed");
        assert_eq!(v.provider, "openai");
        assert_eq!(v.model, "gpt-6-luna");
        assert_eq!(v.latency_ms, 240);
        assert!((v.alert_worthy - 0.31).abs() < 1e-6);
        assert_eq!(v.archetype, "passive_absorption");
        assert!((v.archetype_p - 0.64).abs() < 1e-6);
        assert_eq!(v.bias, "wait");
        assert!((v.wait_p - 1.0).abs() < 1e-6);
        assert!((v.trap_risk - 0.72).abs() < 1e-6);
    }

    #[test]
    fn parses_live_jev_systemone_response() {
        let sample = json!({
            "model": "jev-1.14.0",
            "usage": { "input_tokens": 1879, "output_tokens": 193 },
            "answers": {
                "alert_worthy": { "type": "noul", "noul": 0.42 },
                "archetype": {
                    "type": "choice",
                    "choice": "passive_absorption",
                    "confidence": 0.43,
                    "probabilities": { "passive_absorption": 0.51, "trap_or_spoof": 0.20 }
                },
                "bias": {
                    "type": "choice",
                    "choice": "wait",
                    "confidence": 0.60,
                    "probabilities": { "bullish": 0.10, "bearish": 0.17, "wait": 0.73 }
                },
                "conviction": { "type": "score", "score": 2.0, "confidence": 0.96 },
                "trap_risk": { "type": "noul", "noul": 0.74 }
            }
        });
        let v = parse_jev_response(&sample, "jev-latest", 140).expect("parsed");
        assert_eq!(v.provider, "jev");
        assert_eq!(v.model, "jev-1.14.0");
        assert!((v.alert_worthy - 0.42).abs() < 1e-6);
        assert!((v.bull_p - 0.10).abs() < 1e-6);
        assert!((v.bear_p - 0.17).abs() < 1e-6);
        assert!((v.wait_p - 0.73).abs() < 1e-6);
        assert!((v.trap_risk - 0.74).abs() < 1e-6);
    }

    #[test]
    fn ensemble_combines_probabilities_and_gates_noise_vs_traps() {
        let mk = |provider: &'static str, alert: f64, bias: &str, bull: f64, bear: f64, wait: f64, trap: f64| ModelVerdict {
            provider,
            model: provider.to_string(),
            latency_ms: 150,
            input_tokens: 1800,
            alert_worthy: alert,
            archetype: "passive_absorption".into(),
            archetype_p: 0.6,
            bias: bias.into(),
            bull_p: bull,
            bear_p: bear,
            wait_p: wait,
            conviction: 2.0,
            trap_risk: trap,
        };

        // Low alert + sub-threshold trap -> passes in shadow, suppressed in gate.
        let j_low = mk("jev", 0.42, "wait", 0.10, 0.17, 0.73, 0.74);
        let o_low = mk("openai", 0.31, "wait", 0.0, 0.0, 1.0, 0.72);
        let shadow = combine_verdicts(Some(j_low.clone()), Some(o_low.clone()), DecisionMode::Shadow, 0.55, 0.80, 1000).unwrap();
        assert!(shadow.gate_passed);
        assert_eq!(shadow.consensus.models_agreed, Some(true));
        let gated = combine_verdicts(Some(j_low), Some(o_low), DecisionMode::Gate, 0.55, 0.80, 1000).unwrap();
        assert!(!gated.gate_passed);

        // Direct bullish vs bearish opposition suppressed in gate mode unless trap >= 0.80.
        let j_bull = mk("jev", 0.75, "bullish", 0.75, 0.10, 0.15, 0.30);
        let o_bear = mk("openai", 0.70, "bearish", 0.10, 0.75, 0.15, 0.35);
        let opp = combine_verdicts(Some(j_bull), Some(o_bear), DecisionMode::Gate, 0.55, 0.80, 1000).unwrap();
        assert!(!opp.gate_passed);
        assert_eq!(opp.consensus.label, "Split Decision");

        // Borderline alert_worthy with consensus `wait` and low trap_risk is suppressed in gate mode.
        let j_wait = mk("jev", 0.56, "wait", 0.15, 0.15, 0.70, 0.22);
        let o_wait = mk("openai", 0.52, "wait", 0.05, 0.05, 0.90, 0.14);
        let wait_sup = combine_verdicts(Some(j_wait), Some(o_wait), DecisionMode::Gate, 0.50, 0.80, 1000).unwrap();
        assert!(!wait_sup.gate_passed);
        assert!(wait_sup.gate_reason.contains("wait"));

        // Strong consensus setup passes gate.
        let j_ok = mk("jev", 0.82, "bullish", 0.80, 0.05, 0.15, 0.18);
        let o_ok = mk("openai", 0.78, "bullish", 0.88, 0.02, 0.10, 0.15);
        let pass = combine_verdicts(Some(j_ok), Some(o_ok), DecisionMode::Gate, 0.50, 0.80, 1000).unwrap();
        assert!(pass.gate_passed);
        assert_eq!(pass.consensus.bias, "bullish");
        assert_eq!(pass.consensus.label, "2/2 Consensus");
    }

    #[test]
    fn eval_report_computes_hit_rate_brier_and_trap_precision() {
        let rows = vec![
            EvalRow {
                at: 1000,
                coin: "BTC".into(),
                source: "alert_candidate".into(),
                price_t0: 50000.0,
                det_bias: "bullish".into(),
                det_score: 4,
                jev_ok: true,
                jev_ms: Some(150),
                jev_alert_p: Some(0.80),
                jev_bias: Some("bullish".into()),
                jev_bull_p: Some(0.80),
                jev_bear_p: Some(0.05),
                jev_trap_p: Some(0.20),
                oai_ok: true,
                oai_ms: Some(200),
                oai_alert_p: Some(0.90),
                oai_bias: Some("bullish".into()),
                oai_bull_p: Some(0.95),
                oai_bear_p: Some(0.01),
                oai_trap_p: Some(0.15),
                consensus_alert_p: Some(0.85),
                consensus_archetype: Some("spot_led_breakout".into()),
                consensus_bias: Some("bullish".into()),
                consensus_bull_p: Some(0.875),
                consensus_bear_p: Some(0.03),
                consensus_trap_p: Some(0.175),
                models_agreed: Some(true),
                gate_passed: true,
                ret_15m_pct: Some(0.60),
                ret_1h_pct: Some(1.20),
                ret_4h_pct: Some(2.00),
                ret_24h_pct: Some(3.50),
                max_price_24h: Some(52_000.0),
                min_price_24h: Some(49_500.0),
            },
            EvalRow {
                at: 2000,
                coin: "ETH".into(),
                source: "alert_candidate".into(),
                price_t0: 1500.0,
                det_bias: "bullish".into(),
                det_score: 3,
                jev_ok: true,
                jev_ms: Some(180),
                jev_alert_p: Some(0.35),
                jev_bias: Some("wait".into()),
                jev_bull_p: Some(0.20),
                jev_bear_p: Some(0.10),
                jev_trap_p: Some(0.82),
                oai_ok: true,
                oai_ms: Some(220),
                oai_alert_p: Some(0.75),
                oai_bias: Some("bullish".into()),
                oai_bull_p: Some(0.90),
                oai_bear_p: Some(0.02),
                oai_trap_p: Some(0.25),
                consensus_alert_p: Some(0.55),
                consensus_archetype: Some("passive_absorption".into()),
                consensus_bias: Some("bullish".into()),
                consensus_bull_p: Some(0.55),
                consensus_bear_p: Some(0.06),
                consensus_trap_p: Some(0.535),
                models_agreed: Some(false),
                gate_passed: true,
                ret_15m_pct: Some(-0.40),
                ret_1h_pct: Some(-0.90),
                ret_4h_pct: Some(-1.50),
                ret_24h_pct: Some(-2.00),
                max_price_24h: Some(1515.0),
                min_price_24h: Some(1440.0),
            },
        ];
        let rep = compute_eval_report(&rows, 72);
        assert_eq!(rep.total_rows, 2);
        assert_eq!(rep.agreement_rate, Some(0.5));
        assert_eq!(rep.jev.hit_rate_1h, Some(1.0));
        assert_eq!(rep.jev.hit_rate_24h, Some(1.0));
        assert!((rep.jev.avg_mfe_pct.unwrap() - 4.0).abs() < 1e-6);
        assert!((rep.jev.avg_mae_pct.unwrap() + 1.0).abs() < 1e-6);
        assert_eq!(rep.openai.hit_rate_1h, Some(0.5));
        assert_eq!(rep.openai.hit_rate_24h, Some(0.5));
        assert_eq!(rep.consensus_agreed.hit_rate_1h, Some(1.0));
        assert_eq!(rep.jev.trap_precision_1h, Some(1.0));
        assert!(rep.jev.brier_1h.unwrap() < rep.openai.brier_1h.unwrap());

        // Bearish MFE/MAE: drop is favorable (+), bounce is adverse (-).
        let (mfe, mae) = directional_mfe_mae("bearish", 100.0, Some(103.0), Some(92.0)).unwrap();
        assert!((mfe - 8.0).abs() < 1e-6);
        assert!((mae + 3.0).abs() < 1e-6);
    }

    #[test]
    fn parses_chat_route_and_multimodal_visual_responses() {
        let jev_route = json!({
            "model": "jev-1.14.0",
            "answers": {
                "intent": { "type": "choice", "choice": "multi_coin_compare", "confidence": 0.91, "probabilities": { "multi_coin_compare": 0.92, "quick_snapshot": 0.08 } },
                "needs_scan": { "type": "noul", "noul": 0.94 },
                "needs_visual": { "type": "noul", "noul": 0.12 },
                "complexity": { "type": "score", "score": 1.85 }
            }
        });
        let jr = parse_jev_chat_route(&jev_route, "jev-latest", 95).expect("jev route");
        assert_eq!(jr.intent, "multi_coin_compare");
        assert!(jr.needs_scan > 0.9);
        assert!(jr.complexity > 1.5);

        let oai_route = json!({
            "model": "gpt-6-luna",
            "answers": [
                { "type": "choice", "name": "intent", "choice": "squeeze_or_trap_check", "confidence": 0.88, "probabilities": [{ "value": "squeeze_or_trap_check", "probability": 0.89 }] },
                { "type": "predicate", "name": "needs_scan", "probability": 0.15 },
                { "type": "predicate", "name": "needs_visual", "probability": 0.82 },
                { "type": "score", "name": "complexity", "score": 1.6 }
            ]
        });
        let or = parse_openai_chat_route(&oai_route, "gpt-6-luna", 150).expect("oai route");
        assert_eq!(or.intent, "squeeze_or_trap_check");
        assert!(or.needs_visual > 0.8);

        let vis_body = build_openai_visual_body("gpt-6-luna", "# Brief", "AAAA");
        assert_eq!(vis_body["input"][0]["content"][1]["type"], "input_image");
        assert_eq!(vis_body["input"][0]["content"][1]["image_url"], "data:image/png;base64,AAAA");

        let vis_resp = json!({
            "model": "gpt-6-luna",
            "usage": { "input_tokens": 2100, "output_tokens": 0 },
            "answers": [
                { "type": "choice", "name": "visual_regime", "choice": "sweep_and_reclaim", "confidence": 0.81, "probabilities": [{ "value": "sweep_and_reclaim", "probability": 0.83 }] },
                { "type": "predicate", "name": "liquidity_sweep_detected", "probability": 0.86 },
                { "type": "score", "name": "structure_alignment", "score": 3.4 },
                { "type": "predicate", "name": "clean_visual_setup", "probability": 0.79 }
            ]
        });
        let vv = parse_openai_visual_response(&vis_resp, "gpt-6-luna", 280, 180).expect("visual");
        assert_eq!(vv.visual_regime, "sweep_and_reclaim");
        assert!((vv.liquidity_sweep_detected - 0.86).abs() < 1e-6);
        assert!(format_visual_line(&vv).contains("Sweep And Reclaim (83%)"));
    }

    #[test]
    fn redacts_both_api_keys_from_errors() {
        let msg = "failed auth with ts_secret_123 and sk_oai_999";
        let clean = redact_secrets(msg, &["ts_secret_123", "sk_oai_999"]);
        assert!(!clean.contains("ts_secret_123"));
        assert!(!clean.contains("sk_oai_999"));
        assert!(ct_eq("abc123", "abc123"));
        assert!(!ct_eq("abc123", "abc124"));
        assert!(!ct_eq("abc", "abcd"));
    }

    #[test]
    fn operator_auth_allows_local_and_admin_tokens_but_guards_proxied_requests() {
        let local = HeaderMap::new();
        assert_eq!(evaluate_operator_auth(&local, false, false, false, false), AuthDecision::Allow);
        assert_eq!(evaluate_operator_auth(&local, false, true, false, false), AuthDecision::Allow);

        let mut proxied = HeaderMap::new();
        proxied.insert("cf-connecting-ip", "203.0.113.5".parse().unwrap());
        assert_eq!(evaluate_operator_auth(&proxied, false, false, false, false), AuthDecision::RequireLinkedOwner);
        assert_eq!(evaluate_operator_auth(&proxied, true, false, false, false), AuthDecision::Allow);
        assert_eq!(evaluate_operator_auth(&proxied, false, true, true, false), AuthDecision::Allow);
        // Strict admin mode (e.g. live kill switch or explicit admin token on proxied host) never accepts unauthenticated callers.
        assert!(matches!(evaluate_operator_auth(&proxied, false, true, false, true), AuthDecision::Deny(_)));
        assert!(matches!(evaluate_operator_auth(&proxied, false, false, false, true), AuthDecision::Deny(_)));
        assert_eq!(evaluate_operator_auth(&proxied, true, false, false, true), AuthDecision::Allow);

        // Manual decision test defaults `record` to false so casual calls never pollute evals.
        let body: TestDecisionBody = serde_json::from_str(r#"{"coin":"BTC"}"#).unwrap();
        assert!(!should_record_manual_test(&body));
        let body_rec: TestDecisionBody = serde_json::from_str(r#"{"coin":"BTC","record":true}"#).unwrap();
        assert!(should_record_manual_test(&body_rec));
    }

    #[test]
    fn eval_horizon_windows_exclude_stale_expired_rows_from_grader_selection() {
        // 15m window: [15m, 45m]
        assert!(!eval_horizon_in_window(10 * 60_000, 15 * 60_000, 45 * 60_000));
        assert!(eval_horizon_in_window(20 * 60_000, 15 * 60_000, 45 * 60_000));
        assert!(!eval_horizon_in_window(25 * 3_600_000, 15 * 60_000, 45 * 60_000), "expired 25h-old rows must NOT re-enter 15m grader query");
        // 24h window: [24h, 36h]
        assert!(eval_horizon_in_window(25 * 3_600_000, 24 * 3_600_000, 36 * 3_600_000));
        assert!(!eval_horizon_in_window(40 * 3_600_000, 24 * 3_600_000, 36 * 3_600_000));
    }

    /// Applies all embedded migrations (`V1..V67`) against a fresh or existing Postgres at
    /// `DATABASE_URL` and verifies `whale_decision_eval`, `whale_paper_trade` (V66 net-R),
    /// `news_*` (V60/V65), `ai_trade_decision` (V61/V63), and `mm_fill`/`mm_risk_state` (V64/V67).
    #[tokio::test]
    #[ignore = "needs a Postgres at DATABASE_URL"]
    async fn db_migrations_and_decision_eval_schema_apply_cleanly() {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let mut db = tradoor_store::Db::connect(&url).await.expect("connect db");
        db.migrate().await.expect("apply all V1..V67 migrations");

        let pool = deadpool_postgres::Config { url: Some(url), ..Default::default() }
            .create_pool(Some(deadpool_postgres::Runtime::Tokio1), tokio_postgres::NoTls)
            .expect("create pool");
        let rows = load_eval_rows(&pool, 24, Some("ZZTEST")).await.expect("query whale_decision_eval with V58 columns");
        assert!(rows.is_empty());

        // Verify V60..V67 schemas exist and match expected column sets.
        let client = pool.get().await.expect("pool client");
        for q in [
            "SELECT id, net_r, gross_r, fee_r, slippage_r, funding_r, risk_mult, risk_note, story_id FROM whale_paper_trade WHERE coin = 'ZZTEST' LIMIT 1",
            "SELECT id, bypass_prefilter, reclass_count, meta_json FROM news_story WHERE id = -1 LIMIT 1",
            "SELECT id, story_id, primary_coin FROM news_event_eval WHERE coin = 'ZZTEST' LIMIT 1",
            "SELECT id, jev_lean_p, oai_lean_p, jev_edge_p, oai_edge_p FROM ai_trade_decision WHERE coin = 'ZZTEST' LIMIT 1",
            "SELECT id, strategy, kind, mo_1s, mo_10s, mo_60s, hawkes_exposed FROM mm_fill WHERE symbol = 'ZZTEST' LIMIT 1",
            "SELECT id, strategy, symbol, pos, mark_price, rate, payment_usd FROM mm_funding WHERE symbol = 'ZZTEST' LIMIT 1",
            "SELECT strategy, hwm_equity, hwm_killed_at, updated_at FROM mm_risk_state WHERE strategy = 'zztest' LIMIT 1",
        ] {
            let r = client.query(q, &[]).await.unwrap_or_else(|e| panic!("schema check failed for `{q}`: {e}"));
            assert!(r.is_empty());
        }
    }
}
