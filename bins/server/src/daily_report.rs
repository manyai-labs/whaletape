//! Daily report: once a day, one Telegram message with the top news, the AI paper trader's checks and
//! leans, whale alerts with their news tags, the paper-trade scorecard, and market-making bots.
//! `/digest` sends it on demand.
//!
//! It only reads what the other parts already store; it calls no model.

use std::time::Duration;

use axum::extract::{Query, State};
use axum::Json;
use serde_json::{json, Value};

use crate::api::{ApiResult, AppState};
use tradoor_store::now_ms;

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
/// Stories below this score stay out of the report.
const MIN_STORY_SCORE: i32 = 20;
const TOP_STORIES: usize = 5;

/// When the report goes out: `None` is off, else the UTC hour (0-23).
pub fn parse_schedule(mode: &str, hour_utc: u32) -> Option<u32> {
    match mode.trim().to_ascii_lowercase().as_str() {
        "on" | "true" | "1" | "yes" => Some(hour_utc.min(23)),
        _ => None,
    }
}

/// Starts the daily sender when a schedule is set and Telegram or another notifier exists.
pub fn spawn(state: AppState, hour_utc: Option<u32>) {
    let Some(hour) = hour_utc else { return };
    if state.notify.is_none() {
        tracing::info!("daily report is on but no notifier is set up; nothing will be sent");
        return;
    }
    tracing::info!(hour_utc = hour, "daily report scheduled");
    tokio::spawn(async move {
        let mut last_day: Option<i64> = None;
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
            let now = now_ms();
            let day = now.div_euclid(DAY);
            let hour_now = (now.rem_euclid(DAY) / HOUR) as u32;
            if hour_now != hour || last_day == Some(day) {
                continue;
            }
            last_day = Some(day);
            let owners = recipients(&state).await;
            if let Some(notify) = &state.notify {
                for own in &owners {
                    let text = build_for_owner(&state, Some(own)).await;
                    notify.send_to_owner(own, move |_| text.clone()).await;
                }
            }
            tracing::info!(owners = owners.len(), "daily report sent");
        }
    });
}

/// Owners with at least one Telegram chat that is not muted.
async fn recipients(state: &AppState) -> Vec<String> {
    let Ok(client) = state.pool.get().await else { return Vec::new() };
    client
        .query("SELECT DISTINCT owner FROM telegram_chat WHERE NOT muted", &[])
        .await
        .map(|rows| rows.iter().map(|r| r.get(0)).collect())
        .unwrap_or_default()
}

fn pct(v: &Value) -> String {
    v.as_f64().map_or_else(|| "–".to_string(), |x| format!("{}{x:.2}%", if x > 0.0 { "+" } else { "" }))
}

fn rate(v: &Value) -> String {
    v.as_f64().map_or_else(|| "–".to_string(), |x| format!("{:.0}%", x * 100.0))
}

fn signed_usd(x: f64) -> String {
    if x >= 0.0 { format!("+${x:.2}") } else { format!("-${:.2}", -x) }
}

fn bp_opt(v: &Value) -> String {
    v.as_f64().map_or_else(|| "–".to_string(), |x| format!("{x:+.1}"))
}

fn mm_state_tag(s: &Value) -> &'static str {
    match s["riskState"].as_str() {
        Some("normal") => "",
        Some("soft_throttle") => " · SOFT",
        Some("unwind_passive") => " · UNWIND-PASSIVE",
        Some("unwind_twap") => " · UNWIND-TWAP",
        Some("emergency_ioc") => " · EMERGENCY-IOC",
        Some("halted") => " · HALTED",
        Some("hwm_killed") => " · HWM-KILLED",
        _ => {
            if s["stopped"].as_bool().unwrap_or(false) { " · STOPPED" } else { "" }
        }
    }
}

fn mm_line(s: &Value) -> String {
    let name = s["strategy"].as_str().unwrap_or("?");
    let pnl = s["pnl"].as_f64().unwrap_or(0.0);
    let fees = s["fees"].as_f64().unwrap_or(0.0);
    let zero_fee = s["zeroFeePnl"].as_f64().unwrap_or(pnl + fees);
    let day = s["dayPnl"].as_f64().unwrap_or(0.0);
    let edge = s["edge"].as_f64().unwrap_or(0.0);
    let inv = s["inventoryPnl"].as_f64().unwrap_or(0.0);
    let a60 = s["alpha60sPnl"].as_f64();
    let beta_pnl = s["inventoryBetaPnl"].as_f64();
    let fund = s["fundingPnl"].as_f64().unwrap_or(0.0);
    let vol = s["volumeUsd"].as_f64().unwrap_or(0.0);
    let state_tag = mm_state_tag(s);
    let bal_note = s["endingBalanceUsd"]
        .as_f64()
        .map(|end| {
            let ret = s["returnPct"].as_f64().unwrap_or(0.0);
            format!(" · bal ${end:.2} ({ret:+.2}%)")
        })
        .unwrap_or_default();
    let beta_note = s["betaDeltaUsd"].as_f64().map_or_else(String::new, |bd| format!(" · βΔ {}", signed_usd(bd)));
    let decomp_note = match (a60, beta_pnl) {
        (Some(a), Some(b)) => format!(" · 60sα {} / β {} / fund {}", signed_usd(a), signed_usd(b), signed_usd(fund)),
        _ => String::new(),
    };
    let be_note = if vol > 0.0 {
        let be = s["breakevenFeeBps"].as_f64().unwrap_or(zero_fee / vol * 1e4);
        format!(" · BE {be:+.1}bp")
    } else {
        String::new()
    };
    let w = &s["window"];
    let fills_24h = w["fills"].as_u64().unwrap_or(0);
    let mo = &w["markoutBps"];
    format!(
        "  {name}: {} [0-fee {}]{bal_note} (day {}{state_tag}){beta_note}{decomp_note} · edge {} · inv {} · fees -${fees:.2} · {fills_24h} fills (24h) · mo 1/10/60s {}/{}/{} bp{be_note}",
        signed_usd(pnl),
        signed_usd(zero_fee),
        signed_usd(day),
        signed_usd(edge),
        signed_usd(inv),
        bp_opt(&mo["1s"]),
        bp_opt(&mo["10s"]),
        bp_opt(&mo["60s"]),
    )
}

/// Paper market-making bots: per-strategy VIP-0 & zero-fee PnL split, risk/unwind state, beta-delta, 24h fills, and markouts.
async fn market_maker_section(state: &AppState) -> Vec<String> {
    let q = crate::market_maker::MmQuery { hours: Some(24) };
    let Ok(Json(v)) = crate::market_maker::get_market_maker(State(state.clone()), axum::http::HeaderMap::new(), Query(q)).await else {
        return vec!["⚖️ Market maker: not available".into()];
    };
    let on = v["on"].as_bool().unwrap_or(false);
    let strats = v["strategies"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    if !on && strats.iter().all(|s| s["fills"].as_u64().unwrap_or(0) == 0) {
        return vec!["⚖️ Market maker: off".into()];
    }
    let eq = v["equityUsd"].as_f64().unwrap_or(0.0);
    let limit = v["dailyLossLimitUsd"].as_f64().unwrap_or(0.0);
    let meta = match (eq > 0.0, limit > 0.0) {
        (true, true) => format!(" · eq ${eq:.0} · daily hard ${limit:.0}"),
        (true, false) => format!(" · eq ${eq:.0}"),
        (false, true) => format!(" · daily stop ${limit:.0}"),
        (false, false) => String::new(),
    };
    let mut out = vec![format!(
        "⚖️ Market maker ({}{}{meta}):",
        if on { "paper" } else { "off" },
        if v["realisticLob"].as_bool() == Some(true) { " · L2 queue" } else { "" },
    )];
    for s in strats {
        out.push(mm_line(s));
    }
    if let Some(sc_line) = mm_soak_gate_line(&v["soakScorecard"]) {
        out.push(sc_line);
    }
    out
}

fn mm_soak_gate_line(sc: &Value) -> Option<String> {
    let list = sc["strategies"].as_array()?;
    if list.is_empty() {
        return None;
    }
    let req = sc["requiredDays"].as_u64().unwrap_or(5);
    let gate_bp = sc["gateMo60sBps"].as_f64().unwrap_or(2.5);
    let elapsed = sc["elapsedDays"].as_f64().unwrap_or(0.0);
    let parts: Vec<String> = list
        .iter()
        .map(|s| {
            let name = s["strategy"].as_str().unwrap_or("?");
            let pass = s["passingDays"].as_u64().unwrap_or(0);
            let active = s["activeDays"].as_u64().unwrap_or(0);
            let verdict = s["verdict"].as_str().unwrap_or("SOAKING");
            let ltr = s["alpha60sLighterAdv7dUsd"].as_f64().unwrap_or(0.0);
            format!("{name} {pass}/{active}d [{verdict}, Ltr {}]", signed_usd(ltr))
        })
        .collect();
    Some(format!(
        "  🎯 7d Go/No-Go (≥{req}/7d MO60>{gate_bp:.1}bp · {elapsed:.1}d): {}",
        parts.join(" · ")
    ))
}

fn arrow(direction: &str) -> &'static str {
    match direction {
        "bullish" => "▲",
        "bearish" => "▼",
        _ => "•",
    }
}

/// The top stories of the last 24h, highest score first.
async fn news_section(state: &AppState) -> Vec<String> {
    let q = crate::news::NewsQuery { coin: None, since: None, limit: Some(200), hours: Some(24), min_score: Some(MIN_STORY_SCORE) };
    let Ok(Json(v)) = crate::news::get_stories(State(state.clone()), Query(q)).await else {
        return vec!["📰 News: not available".into()];
    };
    let mut stories: Vec<&Value> = v["stories"].as_array().map(|a| a.iter().collect()).unwrap_or_default();
    stories.sort_by_key(|s| -s["score"].as_i64().unwrap_or(0));
    let mut out = vec![format!("📰 Top news (24h, score {MIN_STORY_SCORE}+): {} stories", stories.len())];
    for s in stories.iter().take(TOP_STORIES) {
        let coins: Vec<&str> = s["coins"].as_array().map(|a| a.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
        let headline: String = s["headline"].as_str().unwrap_or("").chars().take(110).collect();
        let moved = &s["event"]["ret1hPct"];
        let moved = if moved.is_null() { String::new() } else { format!(" · 1h {}", pct(moved)) };
        out.push(format!(
            "{} {} [{}] {}{moved}",
            arrow(s["direction"].as_str().unwrap_or("")),
            s["score"].as_i64().unwrap_or(0),
            if coins.is_empty() { "macro".to_string() } else { coins.join(",") },
            headline
        ));
    }
    out
}

fn lean_line(name: &str, m: &Value) -> String {
    let a = &m["all"];
    let s = &m["strong"];
    format!(
        "  {name}: {} leans · 1h hit {} · 4h hit {} ({} graded, avg {}) · strong 4h {} (n={})",
        a["count"].as_u64().unwrap_or(0),
        rate(&a["hitRate1h"]),
        rate(&a["hitRate4h"]),
        a["graded4h"].as_u64().unwrap_or(0),
        pct(&a["avgRet4hPct"]),
        rate(&s["hitRate4h"]),
        s["count"].as_u64().unwrap_or(0),
    )
}

fn track_risk_tag(tr: &Value) -> String {
    if tr.is_null() {
        return String::new();
    }
    if let Some(lbl) = tr["shadowLabel"].as_str() {
        let cal_note = tr["calibration"]["overconfidenceGap"]
            .as_f64()
            .map(|gap| {
                let n = tr["calibration"]["sampleCount"].as_u64().unwrap_or(0);
                format!(" · cal gap {:+.0}pp (n={n})", gap * 100.0)
            })
            .unwrap_or_default();
        return format!(" · [{lbl}]{cal_note}");
    }
    if tr["halted"].as_bool().unwrap_or(false) {
        let reasons: Vec<&str> = tr["haltReasons"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let why = if reasons.is_empty() { "risk".to_string() } else { reasons.join(", ") };
        return format!(" · HALTED ({why})");
    }
    let mult = tr["effectiveMult"].as_f64().unwrap_or(1.0);
    if mult < 0.999 {
        let tier = tr["ddTier"].as_str().unwrap_or("throttled");
        return format!(" · risk {mult:.2}x ({tier})");
    }
    String::new()
}

fn portfolio_risk_line(risk: &Value) -> Option<String> {
    if risk.is_null() {
        return None;
    }
    let net_dir = risk["netDirectionalR"].as_f64().unwrap_or(0.0);
    let max_dir = risk["maxNetDirectionalR"].as_f64().unwrap_or(1.75);
    let day_r = risk["dailyNetR"].as_f64().unwrap_or(0.0);
    let day_stop = risk["dailyStopR"].as_f64().unwrap_or(-2.0);
    let dd = risk["currentDrawdownR"].as_f64().unwrap_or(0.0);
    let mult = risk["ddMult"].as_f64().unwrap_or(1.0);
    let tier = risk["ddTier"].as_str().unwrap_or("normal");
    let state = if risk["halted"].as_bool().unwrap_or(false) {
        let reasons: Vec<&str> = risk["haltReasons"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        format!(" · HALTED ({})", reasons.join(", "))
    } else {
        format!(" · mult {mult:.2}x ({tier})")
    };
    Some(format!(
        "  Dir risk: net {net_dir:+.2}R/{max_dir:.2}R cap · day {day_r:+.2}R/{day_stop:.1}R · DD -{dd:.2}R{state}"
    ))
}

fn report_line(name: &str, r: &Value, track_risk: &Value) -> String {
    let net_r = r["netTotalR"].as_f64().unwrap_or_else(|| r["totalR"].as_f64().unwrap_or(0.0));
    let gross_r = r["grossTotalR"].as_f64().unwrap_or(net_r);
    let cost_note = r["avgCostR"].as_f64().map_or_else(String::new, |c| format!(" · cost -{c:.2}R/t"));
    let bal_note = r["endingBalanceUsd"]
        .as_f64()
        .map(|end| {
            let ret = r["returnPct"].as_f64().unwrap_or(0.0);
            format!(" · bal ${end:.0} ({ret:+.2}%)")
        })
        .unwrap_or_default();
    let risk_tag = track_risk_tag(track_risk);
    format!(
        "  {name}: {} trades ({} open) · win {} · net {net_r:+.2}R (gross {gross_r:+.2}R{cost_note}) · exp {}{bal_note}{risk_tag}",
        r["totalTrades"].as_u64().unwrap_or(0),
        r["openCount"].as_u64().unwrap_or(0),
        rate(&r["winRate"]),
        r["expectancyR"].as_f64().map_or_else(|| "–".to_string(), |x| format!("{x:+.2}R")),
    )
}

fn ai_mode_label(mode: &str, risk: &Value) -> String {
    let ai_probation = risk["aiLiveBudget"].as_bool() == Some(false)
        || risk["tracks"]["ai"]["shadowLabel"].as_str() == Some("shadow_ai_probation");
    if mode != "off" && ai_probation {
        format!("{mode} · shadow_ai_probation")
    } else {
        mode.to_string()
    }
}

/// AI checks of the last 24h, leans over 7 days, and the paper scorecard per source.
async fn ai_section(state: &AppState) -> Vec<String> {
    let q = |hours| crate::ai_trader::AiQuery { hours: Some(hours), coin: None, limit: Some(1) };
    let day = crate::ai_trader::get_ai_trader(State(state.clone()), axum::http::HeaderMap::new(), Query(q(24))).await;
    let week = crate::ai_trader::get_ai_trader(State(state.clone()), axum::http::HeaderMap::new(), Query(q(24 * 7))).await;
    let (Ok(Json(day)), Ok(Json(week))) = (day, week) else {
        return vec!["🤖 AI trader: not available".into()];
    };
    let mode = day["status"]["mode"].as_str().unwrap_or("off");
    let mode_label = ai_mode_label(mode, &week["risk"]);
    let picks = &day["picks"];
    let n = |k: &str| picks[k]["count"].as_u64().unwrap_or(0);
    let mut out = vec![format!(
        "🤖 AI paper trader ({mode_label}) 24h: {} checks · {} long · {} short · {} skip",
        n("long") + n("short") + n("skip"),
        n("long"),
        n("short"),
        n("skip")
    )];
    out.push("  Leans, 7 days (side each model tilted to, graded even on skips):".into());
    for (k, name) in [("jev", "Jev"), ("openai", "OpenAI"), ("both", "Both same side")] {
        let m = &week["leans"]["models"][k];
        if !m.is_null() {
            out.push(lean_line(name, m));
        }
    }
    if let Some(reports) = week["reports"].as_object().filter(|r| !r.is_empty()) {
        out.push("📒 Paper trades, 7 days (net of VIP-0 costs):".into());
        if let Some(line) = portfolio_risk_line(&week["risk"]) {
            out.push(line);
        }
        let mut keys: Vec<&String> = reports.keys().collect();
        keys.sort();
        for k in keys {
            out.push(report_line(k, &reports[k], &week["risk"]["tracks"][k]));
        }
    }
    out
}

/// Whale alerts of the last 24h and how many had big news on the same or the other side.
async fn alerts_section(state: &AppState) -> Vec<String> {
    let since = now_ms() - DAY;
    let alerts = match crate::whale_alerts::alerts_since(&state.pool, since).await {
        Some(a) => a,
        None => state.confluence_alerts.recent(None, 50).into_iter().filter(|a| a.at >= since).collect(),
    };
    let agree = alerts.iter().filter(|a| a.news.as_ref().and_then(|n| n.agrees) == Some(true)).count();
    let against = alerts.iter().filter(|a| a.news.as_ref().and_then(|n| n.agrees) == Some(false)).count();
    let mut coins: Vec<String> = alerts.iter().map(|a| a.coin.clone()).collect();
    coins.sort();
    coins.dedup();
    vec![format!(
        "🐋 Whale alerts 24h: {}{} · news agrees {agree} · news disagrees {against}",
        alerts.len(),
        if coins.is_empty() { String::new() } else { format!(" ({})", coins.join(" ")) }
    )]
}

/// Smart Money Consensus Flips (24h) and Live Forward Shadow basket scorecard (scoped by owner when set).
async fn smart_money_shadow_section(state: &AppState, owner_filter: Option<&str>) -> Vec<String> {
    let since = now_ms() - DAY;
    let mut out = Vec::new();
    let flips = crate::whale_alerts::query_consensus_flips(&state.pool, since, None, 10)
        .await
        .unwrap_or_default();
    if flips.is_empty() {
        out.push("🔄 Smart Money flips 24h: 0".into());
    } else {
        let top: Vec<String> = flips
            .iter()
            .take(4)
            .map(|f| {
                format!(
                    "{} {} ({}w)",
                    f["coin"].as_str().unwrap_or("?"),
                    f["direction"].as_str().unwrap_or("long").to_ascii_uppercase(),
                    f["walletCount"].as_i64().unwrap_or(0)
                )
            })
            .collect();
        out.push(format!("🔄 Smart Money flips 24h: {} ({})", flips.len(), top.join(", ")));
    }
    out.extend(crate::whale_wallet_shadow::daily_digest_summary(state, owner_filter).await);
    out
}

/// Deterministic Market Regime (BTC/ETH/SOL) + Shield Guardrail & 24h Block audit + Night Shift summary.
async fn regime_and_shield_section(state: &AppState, owner_filter: Option<&str>) -> Vec<String> {
    let mut out = Vec::new();
    let (dom, coins) = state.market_regime.assess_majors(state).await;
    let pb = state.trading_policy.policy.playbook_for(dom.as_str());
    let per_coin: Vec<String> = coins
        .iter()
        .map(|a| format!("{} {}", a.coin, a.label))
        .collect();
    out.push(format!(
        "🌡️ Market Regime: {} ({}) · Playbook: {:.2}x size{}",
        dom.label(),
        per_coin.join(" · "),
        pb.size_mult,
        if pb.block_new_entries { " [NEW ENTRIES PAUSED]" } else { "" }
    ));

    // Global operator Shield status & 24h blocks are ONLY included in admin/global reports (`owner_filter.is_none()`).
    if owner_filter.is_none() {
        let st = state.live_exec.status_json();
        let blocks_24h = st["shieldBlockCount24h"].as_u64().unwrap_or(0);
        let dd_pct = st["drawdown"]["currentDrawdownPct"].as_f64().unwrap_or(0.0);
        let dd_cap = st["drawdown"]["maxDrawdownCapPct"].as_f64().unwrap_or(15.0);
        let killed = st["killed"].as_bool().unwrap_or(false);
        let state_tag = if killed {
            format!("KILLED ({})", st["killReason"].as_str().unwrap_or("engaged"))
        } else if st["armed"].as_bool().unwrap_or(false) {
            format!("ARMED ({}/{})", st["mode"].as_str().unwrap_or("off"), st["venue"].as_str().unwrap_or("binance"))
        } else {
            format!("PAPER/OFF ({})", st["mode"].as_str().unwrap_or("off"))
        };
        out.push(format!(
            "🛡️ Shield: {state_tag} · HWM DD -{dd_pct:.1}%/-{dd_cap:.0}% · 24h blocked: {blocks_24h}"
        ));
        if blocks_24h > 0
            && let Some(arr) = st["shieldBlocks"].as_array()
        {
            for b in arr.iter().take(2) {
                out.push(format!(
                    "  blocked [{}] {} {}: {}",
                    b["rule"].as_str().unwrap_or("guard"),
                    b["symbol"].as_str().unwrap_or("?"),
                    b["side"].as_str().unwrap_or(""),
                    b["detail"].as_str().unwrap_or("").chars().take(90).collect::<String>()
                ));
            }
        }
    }

    let rev = crate::market_regime::build_nightly_review(state, owner_filter, 24).await;
    if let Some(top) = rev.proposals.first() {
        out.push(format!(
            "🌙 Night Shift (read-only, auto_apply=false): [{}] {}",
            top.severity.to_ascii_uppercase(),
            top.finding
        ));
    }
    out
}

/// The whole report as plain text (operator/admin global view).
pub async fn build(state: &AppState) -> String {
    build_for_owner(state, None).await
}

/// Tenant-isolated daily report: scopes private shadow strategy metrics to `owner_filter` when provided.
pub async fn build_for_owner(state: &AppState, owner_filter: Option<&str>) -> String {
    let mut lines = vec!["☀️ Tradoor daily report".to_string()];
    lines.extend(regime_and_shield_section(state, owner_filter).await);
    lines.push(String::new());
    lines.extend(news_section(state).await);
    lines.push(String::new());
    lines.extend(alerts_section(state).await);
    lines.push(String::new());
    lines.extend(smart_money_shadow_section(state, owner_filter).await);
    lines.push(String::new());
    lines.extend(ai_section(state).await);
    lines.push(String::new());
    lines.extend(market_maker_section(state).await);
    lines.push(String::new());
    let mode = state.live_exec.mode();
    let footer = match mode {
        crate::live_exec::ExecMode::Off | crate::live_exec::ExecMode::DryRun => {
            "Paper only. No real orders.".to_string()
        }
        crate::live_exec::ExecMode::Testnet => {
            "Live execution mode: TESTNET (micro-capital caps & kill switch armed).".to_string()
        }
        crate::live_exec::ExecMode::Live => {
            "Live execution mode: LIVE (opt-in micro-capital caps & kill switch active).".to_string()
        }
    };
    lines.push(footer);
    lines.join("\n")
}

/// `GET /api/daily-report`: the report text as it would be sent now.
pub async fn get_daily_report(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> ApiResult<Json<Value>> {
    crate::decisions::require_operator_auth(&state, &headers, "read the daily desk report").await?;
    Ok(Json(json!({ "text": build(&state).await, "now": now_ms() })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_parses() {
        assert_eq!(parse_schedule("on", 12), Some(12));
        assert_eq!(parse_schedule("ON", 30), Some(23));
        assert_eq!(parse_schedule("off", 12), None);
        assert_eq!(parse_schedule("", 12), None);
    }

    #[test]
    fn formats_numbers() {
        assert_eq!(pct(&json!(1.234)), "+1.23%");
        assert_eq!(pct(&json!(-0.5)), "-0.50%");
        assert_eq!(pct(&Value::Null), "–");
        assert_eq!(rate(&json!(0.58)), "58%");
        let m = json!({ "all": { "count": 3, "hitRate1h": 0.5, "hitRate4h": null, "graded4h": 0, "avgRet4hPct": null }, "strong": { "count": 1, "hitRate4h": null } });
        assert!(lean_line("Jev", &m).contains("3 leans · 1h hit 50%"));
        let mm = json!({
            "strategy": "flow", "pnl": -12.5, "zeroFeePnl": -2.5, "dayPnl": -12.5,
            "edge": 1.25, "inventoryPnl": -3.75, "fees": 10.0,
            "betaDeltaUsd": 1200.0, "riskState": "unwind_twap", "stopped": true,
            "window": { "fills": 42, "markoutBps": { "1s": -0.5, "10s": 0.4, "60s": 2.3 } }
        });
        let line = mm_line(&mm);
        assert!(line.contains("flow: -$12.50 [0-fee -$2.50] (day -$12.50 · UNWIND-TWAP) · βΔ +$1200.00"), "{line}");
        assert!(line.contains("42 fills (24h) · mo 1/10/60s -0.5/+0.4/+2.3 bp"), "{line}");
        assert!(!line.contains("BE "), "zero-volume line should omit BE tag: {line}");
        let mm_vol = json!({
            "strategy": "stoikov", "pnl": 2.0, "zeroFeePnl": 12.0, "dayPnl": 2.0,
            "edge": 15.0, "inventoryPnl": -3.0, "fees": 10.0,
            "volumeUsd": 50_000.0, "breakevenFeeBps": 2.4,
            "riskState": "normal", "stopped": false,
            "window": { "fills": 10, "markoutBps": { "1s": 0.2, "10s": 0.5, "60s": 1.1 } }
        });
        let line_be = mm_line(&mm_vol);
        assert!(line_be.ends_with(" · BE +2.4bp"), "{line_be}");

        let rep = json!({
            "totalTrades": 45, "openCount": 2, "winRate": 0.356,
            "totalR": -2.04, "netTotalR": -2.04, "grossTotalR": 3.00,
            "avgCostR": 0.112, "expectancyR": -0.045
        });
        let tr = json!({ "halted": false, "effectiveMult": 0.5, "ddTier": "halved" });
        let rl = report_line("gate_alert", &rep, &tr);
        assert!(rl.contains("net -2.04R (gross +3.00R · cost -0.11R/t)"), "{rl}");
        assert!(rl.contains("risk 0.50x (halved)"), "{rl}");

        let no_tr = json!({ "shadowLabel": "shadow_do_not_deploy" });
        let nl = report_line("news_only", &rep, &no_tr);
        assert!(nl.contains("[shadow_do_not_deploy]"), "{nl}");

        let pr = json!({
            "netDirectionalR": -1.5, "maxNetDirectionalR": 1.75,
            "dailyNetR": -0.8, "dailyStopR": -2.0,
            "currentDrawdownR": 5.2, "ddMult": 0.5, "ddTier": "halved",
            "halted": false, "haltReasons": []
        });
        let pl = portfolio_risk_line(&pr).unwrap();
        assert!(pl.contains("net -1.50R/1.75R cap · day -0.80R/-2.0R · DD -5.20R · mult 0.50x (halved)"), "{pl}");
    }

    #[test]
    fn formats_ai_shadow_probation_tags() {
        let rep = json!({
            "totalTrades": 18, "openCount": 1, "winRate": 0.35,
            "totalR": -1.40, "netTotalR": -1.40, "grossTotalR": -0.20,
            "avgCostR": 0.11, "expectancyR": -0.08
        });
        let ai_prob_empty = json!({
            "shadowLabel": "shadow_ai_probation",
            "calibration": { "sampleCount": 0, "overconfidenceGap": null }
        });
        let line1 = report_line("ai", &rep, &ai_prob_empty);
        assert!(line1.contains("[shadow_ai_probation]"), "{line1}");
        assert!(!line1.contains("cal gap"), "{line1}");

        let ai_prob_cal = json!({
            "shadowLabel": "shadow_ai_probation",
            "calibration": { "sampleCount": 12, "overconfidenceGap": 0.32 }
        });
        let line2 = report_line("ai", &rep, &ai_prob_cal);
        assert!(line2.contains("[shadow_ai_probation] · cal gap +32pp (n=12)"), "{line2}");

        assert_eq!(ai_mode_label("paper", &json!({ "aiLiveBudget": false })), "paper · shadow_ai_probation");
        assert_eq!(ai_mode_label("paper", &json!({ "aiLiveBudget": true })), "paper");
        assert_eq!(ai_mode_label("off", &json!({ "aiLiveBudget": false })), "off");
    }
}
