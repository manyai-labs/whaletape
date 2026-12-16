//! Live Forward Shadow Paper-Trading for Wallet-Follow Strategy Baskets (`V69`).
//!
//! Lets any trader save a backtested 1–5 wallet basket (mirror or inverse, sizing, leverage,
//! slippage/fees, optional SL/TP, coin allowlist, multi-wallet consensus) as a live forward
//! shadow strategy. A polite 30-second background loop mirrors live Hyperliquid position changes
//! with honest entry/exit slippage + taker fees and grades realized & unrealized PnL / R-multiples.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tradoor_store::now_ms;

use crate::api::{owner, ApiError, ApiResult, AppState};
use crate::whale_hyperliquid::{canonical_coin, normalize_wallet};
use crate::whale_wallet_watch::sanitize_watch_label;

pub const MAX_SHADOW_STRATEGIES_PER_OWNER: i64 = 5;
pub const MAX_SHADOW_WALLETS: usize = 5;
const MAX_OPEN_SHADOW_TRADES: usize = 6;
const TICK_INTERVAL: Duration = Duration::from_secs(30);
const INITIAL_DELAY: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShadowStrategyRow {
    pub id: i64,
    pub owner: String,
    pub name: String,
    pub wallets: Vec<String>,
    pub mode: String,
    pub sizing: String,
    pub size_value: f64,
    pub leverage: f64,
    pub slippage_bps: f64,
    pub fee_bps: f64,
    pub stop_loss_pct: Option<f64>,
    pub take_profit_pct: Option<f64>,
    pub coins: Vec<String>,
    pub min_consensus: i32,
    pub initial_capital: f64,
    pub equity: f64,
    pub active: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShadowTradeRow {
    pub id: i64,
    pub strategy_id: i64,
    pub coin: String,
    pub side: String,
    pub status: String,
    pub opened_at: i64,
    pub closed_at: Option<i64>,
    pub entry_px: f64,
    pub exit_px: Option<f64>,
    pub notional_usd: f64,
    pub margin_usd: f64,
    pub fees_usd: f64,
    pub slippage_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub r_multiple: Option<f64>,
    pub exit_reason: Option<String>,
    pub source_wallets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ShadowCloseOutcome {
    pub exit_px: f64,
    pub fees_usd: f64,
    pub slippage_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub r_multiple: f64,
    pub exit_reason: &'static str,
}

/// Evaluate multi-wallet directional consensus from live Hyperliquid positions.
/// Input map: `wallet -> coin -> (dir: +1|-1, mark_px, notional_usd)`.
/// Output map: `coin -> (target_dir: +1|-1, mark_px, agreeing_wallets)`.
pub fn evaluate_basket_consensus(
    positions_by_wallet: &HashMap<String, HashMap<String, (i8, f64, f64)>>,
    wallets: &[String],
    mode: &str,
    min_consensus: usize,
    coin_allowlist: &[String],
) -> HashMap<String, (i8, f64, Vec<String>)> {
    let filter: HashSet<String> = coin_allowlist
        .iter()
        .map(|c| canonical_coin(c))
        .filter(|c| !c.is_empty())
        .collect();
    let req = min_consensus.clamp(1, wallets.len().max(1));
    let inverse = mode.eq_ignore_ascii_case("inverse");

    let mut per_coin: HashMap<String, (Vec<String>, Vec<String>, f64)> = HashMap::new();
    for w in wallets {
        let Some(pos_map) = positions_by_wallet.get(w) else { continue };
        for (coin, &(dir, mark_px, _ntl)) in pos_map {
            if !filter.is_empty() && !filter.contains(coin) {
                continue;
            }
            if !(mark_px.is_finite() && mark_px > 0.0) {
                continue;
            }
            let entry = per_coin
                .entry(coin.clone())
                .or_insert_with(|| (Vec::new(), Vec::new(), mark_px));
            entry.2 = mark_px;
            if dir > 0 {
                entry.0.push(w.clone());
            } else if dir < 0 {
                entry.1.push(w.clone());
            }
        }
    }

    let mut out = HashMap::new();
    for (coin, (longs, shorts, mark_px)) in per_coin {
        let (raw_dir, agreeing) = if longs.len() >= req && longs.len() > shorts.len() {
            (1i8, longs)
        } else if shorts.len() >= req && shorts.len() > longs.len() {
            (-1i8, shorts)
        } else {
            continue;
        };
        let target_dir = if inverse { -raw_dir } else { raw_dir };
        out.insert(coin, (target_dir, mark_px, agreeing));
    }
    out
}

/// Evaluate whether an open shadow trade should close on current mark price & basket consensus.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_open_trade_exit(
    trade: &ShadowTradeRow,
    mark_px: f64,
    target_dir: i8,
    sl_pct: Option<f64>,
    tp_pct: Option<f64>,
    leverage: f64,
    slip_bps: f64,
    fee_bps: f64,
) -> Option<ShadowCloseOutcome> {
    if !(mark_px.is_finite() && mark_px > 0.0 && trade.entry_px.is_finite() && trade.entry_px > 0.0) {
        return None;
    }
    let dir: f64 = if trade.side == "long" { 1.0 } else { -1.0 };
    let cur_dir: i8 = if trade.side == "long" { 1 } else { -1 };
    let lev = leverage.clamp(1.0, 20.0);
    let slip = slip_bps.clamp(0.0, 200.0) / 10_000.0;
    let fee_rate = fee_bps.clamp(0.0, 100.0) / 10_000.0;

    let liq_px = if cur_dir > 0 {
        trade.entry_px * (1.0 - 0.9 / lev)
    } else {
        trade.entry_px * (1.0 + 0.9 / lev)
    };
    let sl_px = sl_pct
        .filter(|v| v.is_finite() && *v > 0.0 && *v < 95.0)
        .map(|pct| {
            if cur_dir > 0 {
                trade.entry_px * (1.0 - pct / 100.0)
            } else {
                trade.entry_px * (1.0 + pct / 100.0)
            }
        });
    let tp_px = tp_pct
        .filter(|v| v.is_finite() && *v > 0.0 && *v < 10_000.0)
        .map(|pct| {
            if cur_dir > 0 {
                trade.entry_px * (1.0 + pct / 100.0)
            } else {
                trade.entry_px * (1.0 - pct / 100.0)
            }
        });

    let (raw_exit, apply_slip, reason): (f64, bool, &'static str) =
        if (cur_dir > 0 && mark_px <= liq_px) || (cur_dir < 0 && mark_px >= liq_px) {
            (liq_px.max(1e-9), false, "liquidation")
        } else if let Some(sl) = sl_px.filter(|&s| (cur_dir > 0 && mark_px <= s) || (cur_dir < 0 && mark_px >= s)) {
            (sl, true, "stop_loss")
        } else if let Some(tp) = tp_px.filter(|&t| (cur_dir > 0 && mark_px >= t) || (cur_dir < 0 && mark_px <= t)) {
            (tp, false, "take_profit")
        } else if target_dir != cur_dir {
            (mark_px, true, if target_dir == 0 { "signal_close" } else { "signal_flip" })
        } else {
            return None;
        };

    let exec_exit = if apply_slip {
        if cur_dir > 0 {
            raw_exit * (1.0 - slip)
        } else {
            raw_exit * (1.0 + slip)
        }
    } else {
        raw_exit
    };
    let qty = trade.notional_usd / trade.entry_px;
    let gross_pnl = (exec_exit - trade.entry_px) * qty * dir;
    let exit_fee = (exec_exit * qty) * fee_rate;
    let exit_slip = (exec_exit - raw_exit).abs() * qty;
    let total_fees = trade.fees_usd + exit_fee;
    let total_slip = trade.slippage_usd + exit_slip;
    // Note: entry slippage is already baked into `trade.entry_px` on open; deduct entry+exit fees now.
    let net_pnl = (gross_pnl - total_fees).max(-trade.margin_usd);
    let return_pct = if trade.margin_usd > 0.0 {
        (net_pnl / trade.margin_usd) * 100.0
    } else {
        0.0
    };
    let risk_usd = sl_pct
        .filter(|v| v.is_finite() && *v > 0.0)
        .map(|pct| (trade.notional_usd * pct / 100.0).max(1.0))
        .unwrap_or_else(|| (trade.margin_usd * 0.05).max(1.0));
    let r_multiple = (net_pnl / risk_usd).clamp(-50.0, 50.0);

    Some(ShadowCloseOutcome {
        exit_px: exec_exit,
        fees_usd: total_fees,
        slippage_usd: total_slip,
        net_pnl_usd: net_pnl,
        return_pct,
        r_multiple,
        exit_reason: reason,
    })
}

fn unrealized_pnl_of(trade: &ShadowTradeRow, mark_px: f64) -> f64 {
    if !(mark_px.is_finite() && mark_px > 0.0 && trade.entry_px > 0.0) {
        return 0.0;
    }
    let dir = if trade.side == "long" { 1.0 } else { -1.0 };
    let qty = trade.notional_usd / trade.entry_px;
    ((mark_px - trade.entry_px) * qty * dir - trade.fees_usd).max(-trade.margin_usd)
}

// ---------------------------------------------------------------- Background Forward Evaluator

pub fn spawn(state: AppState) {
    tokio::spawn(async move {
        let mut shutdown = state.shutdown.clone();
        tokio::select! {
            () = tokio::time::sleep(INITIAL_DELAY) => {}
            _ = shutdown.changed() => return,
        }
        let mut ticker = tokio::time::interval(TICK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(e) = evaluate_once(&state).await {
                        tracing::debug!(error = %e, "wallet shadow strategy tick");
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    });
}

async fn load_strategies_sql(
    pool: &deadpool_postgres::Pool,
    owner_filter: Option<&str>,
    active_only: bool,
) -> anyhow::Result<Vec<ShadowStrategyRow>> {
    let client = pool.get().await?;
    let rows = match (owner_filter, active_only) {
        (Some(own), false) => {
            client
                .query(
                    "SELECT id, owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                            stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, created_at, updated_at
                     FROM whale_shadow_strategy
                     WHERE owner = $1
                     ORDER BY updated_at DESC",
                    &[&own],
                )
                .await?
        }
        (None, true) => {
            client
                .query(
                    "SELECT id, owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                            stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, created_at, updated_at
                     FROM whale_shadow_strategy
                     WHERE active = TRUE
                     ORDER BY updated_at DESC
                     LIMIT 200",
                    &[],
                )
                .await?
        }
        _ => {
            client
                .query(
                    "SELECT id, owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
                            stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, created_at, updated_at
                     FROM whale_shadow_strategy
                     ORDER BY updated_at DESC
                     LIMIT 200",
                    &[],
                )
                .await?
        }
    };
    Ok(rows
        .into_iter()
        .map(|r| ShadowStrategyRow {
            id: r.get(0),
            owner: r.get(1),
            name: r.get(2),
            wallets: r.get(3),
            mode: r.get(4),
            sizing: r.get(5),
            size_value: r.get(6),
            leverage: r.get(7),
            slippage_bps: r.get(8),
            fee_bps: r.get(9),
            stop_loss_pct: r.get(10),
            take_profit_pct: r.get(11),
            coins: r.get(12),
            min_consensus: r.get(13),
            initial_capital: r.get(14),
            equity: r.get(15),
            active: r.get(16),
            created_at: r.get(17),
            updated_at: r.get(18),
        })
        .collect())
}

async fn load_trades_for_strategies(
    pool: &deadpool_postgres::Pool,
    strat_ids: &[i64],
    open_only: bool,
) -> anyhow::Result<Vec<ShadowTradeRow>> {
    if strat_ids.is_empty() {
        return Ok(Vec::new());
    }
    let client = pool.get().await?;
    let sql = if open_only {
        "SELECT id, strategy_id, coin, side, status, opened_at, closed_at, entry_px, exit_px,
                notional_usd, margin_usd, fees_usd, slippage_usd, net_pnl_usd, return_pct, r_multiple, exit_reason, source_wallets
         FROM whale_shadow_trade
         WHERE strategy_id = ANY($1) AND status = 'open'
         ORDER BY opened_at DESC"
    } else {
        "SELECT id, strategy_id, coin, side, status, opened_at, closed_at, entry_px, exit_px,
                notional_usd, margin_usd, fees_usd, slippage_usd, net_pnl_usd, return_pct, r_multiple, exit_reason, source_wallets
         FROM whale_shadow_trade
         WHERE strategy_id = ANY($1)
         ORDER BY opened_at DESC
         LIMIT 500"
    };
    let rows = client.query(sql, &[&strat_ids]).await?;
    Ok(rows
        .into_iter()
        .map(|r| ShadowTradeRow {
            id: r.get(0),
            strategy_id: r.get(1),
            coin: r.get(2),
            side: r.get(3),
            status: r.get(4),
            opened_at: r.get(5),
            closed_at: r.get(6),
            entry_px: r.get(7),
            exit_px: r.get(8),
            notional_usd: r.get(9),
            margin_usd: r.get(10),
            fees_usd: r.get(11),
            slippage_usd: r.get(12),
            net_pnl_usd: r.get(13),
            return_pct: r.get(14),
            r_multiple: r.get(15),
            exit_reason: r.get(16),
            source_wallets: r.get(17),
        })
        .collect())
}

async fn evaluate_once(state: &AppState) -> anyhow::Result<()> {
    let Some(hl) = state.hl_whales.as_ref() else {
        return Ok(());
    };
    let strategies = load_strategies_sql(&state.work, None, true).await?;
    // Pin unique EVM wallets of active shadow strategies into Hyperliquid poller.
    let mut all_wallets: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for s in &strategies {
        for w in &s.wallets {
            if seen.insert(w.clone()) {
                all_wallets.push(w.clone());
            }
        }
    }
    hl.set_shadow_wallets(all_wallets.clone());
    if strategies.is_empty() {
        return Ok(());
    }

    let pos_by_wallet = hl.active_positions_by_wallet(&all_wallets);
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let open_trades = load_trades_for_strategies(&state.work, &ids, true).await?;
    let mut open_by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in open_trades {
        open_by_strat.entry(t.strategy_id).or_default().push(t);
    }

    let now = now_ms();
    let mut client = state.work.get().await?;

    for strat in strategies {
        let all_baselined = strat
            .wallets
            .iter()
            .all(|w| pos_by_wallet.contains_key(w));
        let consensus = if all_baselined {
            evaluate_basket_consensus(
                &pos_by_wallet,
                &strat.wallets,
                &strat.mode,
                strat.min_consensus.max(1) as usize,
                &strat.coins,
            )
        } else {
            HashMap::new()
        };
        let mut opens = open_by_strat.remove(&strat.id).unwrap_or_default();
        let mut equity = strat.equity;
        let mut changed = false;

        // 1. Evaluate exits on existing open trades.
        // While waiting for basket wallets to complete their initial Hyperliquid baseline poll
        // (e.g. immediately after server restart), preserve signal continuity and still enforce SL/TP/liq.
        let mut still_open: Vec<ShadowTradeRow> = Vec::new();
        for trade in opens.drain(..) {
            let cur_dir: i8 = if trade.side == "long" { 1 } else { -1 };
            let target_dir = if all_baselined {
                consensus.get(&trade.coin).map_or(0, |(d, _, _)| *d)
            } else {
                cur_dir
            };
            let mark_px = state
                .whales
                .as_ref()
                .and_then(|w| w.latest_price(&trade.coin, now))
                .or_else(|| consensus.get(&trade.coin).map(|(_, px, _)| *px))
                .or_else(|| hl.latest_mark_px(&trade.coin))
                .unwrap_or(trade.entry_px);

            if let Some(out) = evaluate_open_trade_exit(
                &trade,
                mark_px,
                target_dir,
                strat.stop_loss_pct,
                strat.take_profit_pct,
                strat.leverage,
                strat.slippage_bps,
                strat.fee_bps,
            ) {
                let tx = client.transaction().await?;
                let updated = tx
                    .execute(
                        "UPDATE whale_shadow_trade
                         SET status = 'closed', closed_at = $2, exit_px = $3, fees_usd = $4, slippage_usd = $5,
                             net_pnl_usd = $6, return_pct = $7, r_multiple = $8, exit_reason = $9
                         WHERE id = $1 AND status = 'open'",
                        &[
                            &trade.id,
                            &now,
                            &out.exit_px,
                            &out.fees_usd,
                            &out.slippage_usd,
                            &out.net_pnl_usd,
                            &out.return_pct,
                            &out.r_multiple,
                            &out.exit_reason,
                        ],
                    )
                    .await?;
                if updated == 1 {
                    equity = (equity + out.net_pnl_usd).max(0.0);
                    changed = true;
                    tx.execute(
                        "UPDATE whale_shadow_strategy SET equity = $2, updated_at = $3 WHERE id = $1",
                        &[&strat.id, &equity, &now],
                    )
                    .await?;
                }
                tx.commit().await?;
            } else {
                still_open.push(trade);
            }
        }

        if !all_baselined {
            continue;
        }

        // 2. Open new shadow trades where basket consensus is active and coin isn't open.
        let open_coins: HashSet<String> = still_open.iter().map(|t| t.coin.clone()).collect();
        let mut locked_margin: f64 = still_open.iter().map(|t| t.margin_usd).sum();
        let mut open_count = still_open.len();
        let slip = strat.slippage_bps.clamp(0.0, 200.0) / 10_000.0;
        let fee_rate = strat.fee_bps.clamp(0.0, 100.0) / 10_000.0;
        let lev = strat.leverage.clamp(1.0, 20.0);

        for (coin, (dir, mark_px, agreeing)) in consensus {
            if open_count >= MAX_OPEN_SHADOW_TRADES || open_coins.contains(&coin) {
                continue;
            }
            let free_equity = (equity - locked_margin).max(0.0);
            if free_equity <= 10.0 {
                break;
            }
            let (margin_usd, notional_usd) = if strat.sizing == "fixed_usd" {
                let max_ntl = free_equity * lev;
                if max_ntl < 10.0 {
                    continue;
                }
                let ntl = strat.size_value.clamp(10.0, max_ntl);
                (ntl / lev, ntl)
            } else {
                let pct = strat.size_value.clamp(1.0, 100.0) / 100.0;
                let margin = free_equity * pct;
                (margin, margin * lev)
            };
            if notional_usd < 10.0 || mark_px <= 0.0 {
                continue;
            }
            let raw_px = state
                .whales
                .as_ref()
                .and_then(|w| w.latest_price(&coin, now))
                .unwrap_or(mark_px);
            let exec_entry = if dir > 0 { raw_px * (1.0 + slip) } else { raw_px * (1.0 - slip) };
            let qty = notional_usd / exec_entry;
            let entry_fee = notional_usd * fee_rate;
            let entry_slip = (exec_entry - raw_px).abs() * qty;
            let side = if dir > 0 { "long" } else { "short" };
            let _ = client
                .execute(
                    "INSERT INTO whale_shadow_trade
                     (strategy_id, coin, side, status, opened_at, entry_px, notional_usd, margin_usd, fees_usd, slippage_usd, source_wallets)
                     VALUES ($1, $2, $3, 'open', $4, $5, $6, $7, $8, $9, $10)",
                    &[
                        &strat.id,
                        &coin,
                        &side,
                        &now,
                        &exec_entry,
                        &notional_usd,
                        &margin_usd,
                        &entry_fee,
                        &entry_slip,
                        &agreeing,
                    ],
                )
                .await?;
            locked_margin += margin_usd;
            open_count += 1;
            changed = true;
        }
        if changed {
            let _ = client
                .execute(
                    "UPDATE whale_shadow_strategy SET updated_at = $2 WHERE id = $1",
                    &[&strat.id, &now],
                )
                .await;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- Summary & HTTP Handlers

fn build_strategy_summary(
    strat: &ShadowStrategyRow,
    trades: &[ShadowTradeRow],
    state: &AppState,
    now: i64,
) -> Value {
    let mut open_n = 0usize;
    let mut closed_n = 0usize;
    let mut wins = 0usize;
    let mut realized_pnl = 0.0f64;
    let mut unrealized_pnl = 0.0f64;
    let mut total_r = 0.0f64;
    for t in trades {
        if t.status == "open" {
            open_n += 1;
            let mark = state
                .whales
                .as_ref()
                .and_then(|w| w.latest_price(&t.coin, now))
                .or_else(|| state.hl_whales.as_ref().and_then(|h| h.latest_mark_px(&t.coin)))
                .unwrap_or(t.entry_px);
            unrealized_pnl += unrealized_pnl_of(t, mark);
        } else {
            closed_n += 1;
            if t.net_pnl_usd > 0.0 {
                wins += 1;
            }
            realized_pnl += t.net_pnl_usd;
            total_r += t.r_multiple.unwrap_or(0.0);
        }
    }
    let mtm_equity = (strat.equity + unrealized_pnl).max(0.0);
    let return_pct = if strat.initial_capital > 0.0 {
        ((mtm_equity - strat.initial_capital) / strat.initial_capital) * 100.0
    } else {
        0.0
    };
    let win_rate = if closed_n > 0 { (wins as f64) / (closed_n as f64) } else { 0.0 };
    json!({
        "id": strat.id,
        "name": strat.name,
        "wallets": strat.wallets,
        "mode": strat.mode,
        "sizing": strat.sizing,
        "sizeValue": strat.size_value,
        "leverage": strat.leverage,
        "slippageBps": strat.slippage_bps,
        "feeBps": strat.fee_bps,
        "stopLossPct": strat.stop_loss_pct,
        "takeProfitPct": strat.take_profit_pct,
        "coins": strat.coins,
        "minConsensus": strat.min_consensus,
        "initialCapital": strat.initial_capital,
        "equity": strat.equity,
        "mtmEquity": mtm_equity,
        "realizedPnlUsd": realized_pnl,
        "unrealizedPnlUsd": unrealized_pnl,
        "returnPct": return_pct,
        "totalR": total_r,
        "openTrades": open_n,
        "closedTrades": closed_n,
        "winRate": win_rate,
        "active": strat.active,
        "createdAt": strat.created_at,
        "updatedAt": strat.updated_at,
    })
}

/// Read-only aggregate scorecard for MCP `get_wallet_shadow_strategies`.
pub async fn mcp_shadow_summary(state: &AppState) -> Value {
    let now = now_ms();
    let strategies = load_strategies_sql(&state.pool, None, false).await.unwrap_or_default();
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let all_trades = load_trades_for_strategies(&state.pool, &ids, false).await.unwrap_or_default();
    let mut by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in all_trades {
        by_strat.entry(t.strategy_id).or_default().push(t);
    }
    let items: Vec<Value> = strategies
        .iter()
        .take(25)
        .map(|s| {
            let list = by_strat.get(&s.id).map(Vec::as_slice).unwrap_or(&[]);
            build_strategy_summary(s, list, state, now)
        })
        .collect();
    json!({
        "now": now,
        "count": items.len(),
        "strategies": items,
    })
}

/// `GET /api/whales/shadow-strategies`
pub async fn list_shadow_strategies(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let now = now_ms();
    let strategies = load_strategies_sql(&state.pool, Some(&own), false).await?;
    let ids: Vec<i64> = strategies.iter().map(|s| s.id).collect();
    let trades = load_trades_for_strategies(&state.pool, &ids, false).await?;
    let mut by_strat: HashMap<i64, Vec<ShadowTradeRow>> = HashMap::new();
    for t in trades {
        by_strat.entry(t.strategy_id).or_default().push(t);
    }
    let items: Vec<Value> = strategies
        .iter()
        .map(|s| {
            let list = by_strat.get(&s.id).map(Vec::as_slice).unwrap_or(&[]);
            build_strategy_summary(s, list, &state, now)
        })
        .collect();
    Ok(Json(json!({
        "maxStrategies": MAX_SHADOW_STRATEGIES_PER_OWNER,
        "strategies": items,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateShadowRequest {
    pub name: Option<String>,
    pub wallets: Vec<String>,
    pub mode: Option<String>,
    pub sizing: Option<String>,
    pub size_value: Option<f64>,
    pub leverage: Option<f64>,
    pub slippage_bps: Option<f64>,
    pub fee_bps: Option<f64>,
    pub stop_loss_pct: Option<f64>,
    pub take_profit_pct: Option<f64>,
    #[serde(default)]
    pub coins: Vec<String>,
    pub min_consensus: Option<i32>,
    pub initial_capital: Option<f64>,
}

/// `POST /api/whales/shadow-strategies`
pub async fn create_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateShadowRequest>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    if req.wallets.is_empty() || req.wallets.len() > MAX_SHADOW_WALLETS {
        return Err(ApiError::bad_request(format!(
            "provide between 1 and {MAX_SHADOW_WALLETS} 0x wallet addresses"
        )));
    }
    let mut wallets: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for raw in &req.wallets {
        let Some(addr) = normalize_wallet(raw) else {
            return Err(ApiError::bad_request(format!("invalid 0x wallet: {raw}")));
        };
        if seen.insert(addr.clone()) {
            wallets.push(addr);
        }
    }
    let name = req
        .name
        .as_deref()
        .and_then(sanitize_watch_label)
        .unwrap_or_else(|| format!("Wallet Basket ({})", wallets.len()));
    let mode = if req.mode.as_deref().is_some_and(|m| m.eq_ignore_ascii_case("inverse")) {
        "inverse".to_string()
    } else {
        "mirror".to_string()
    };
    let sizing = if req.sizing.as_deref() == Some("fixed_usd") {
        "fixed_usd".to_string()
    } else {
        "fixed_pct".to_string()
    };
    let initial_capital = req
        .initial_capital
        .filter(|v| v.is_finite())
        .unwrap_or(10_000.0)
        .clamp(100.0, 1e8);
    let size_value = req
        .size_value
        .filter(|v| v.is_finite())
        .unwrap_or(20.0)
        .clamp(1.0, 1e7);
    let leverage = req
        .leverage
        .filter(|v| v.is_finite())
        .unwrap_or(2.0)
        .clamp(1.0, 20.0);
    let slippage_bps = req
        .slippage_bps
        .filter(|v| v.is_finite())
        .unwrap_or(5.0)
        .clamp(0.0, 200.0);
    let fee_bps = req
        .fee_bps
        .filter(|v| v.is_finite())
        .unwrap_or(4.5)
        .clamp(0.0, 100.0);
    let sl_pct = req.stop_loss_pct.filter(|v| v.is_finite() && *v > 0.0 && *v < 95.0);
    let tp_pct = req.take_profit_pct.filter(|v| v.is_finite() && *v > 0.0 && *v < 10_000.0);
    let coins: Vec<String> = req
        .coins
        .iter()
        .map(|c| canonical_coin(c))
        .filter(|c| !c.is_empty())
        .take(20)
        .collect();
    let min_consensus = req.min_consensus.unwrap_or(1).clamp(1, wallets.len() as i32);
    let now = now_ms();

    let mut client = state.pool.get().await?;
    let tx = client.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock(hashtext($1))", &[&own])
        .await?;
    let count_row = tx
        .query_one(
            "SELECT COUNT(*) FROM whale_shadow_strategy WHERE owner = $1",
            &[&own],
        )
        .await?;
    let existing: i64 = count_row.get(0);
    if existing == 0 && !crate::limits::new_owner(&state, &headers) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many new shadow strategy owners; wait a moment".into(),
        ));
    }
    if existing >= MAX_SHADOW_STRATEGIES_PER_OWNER {
        return Err(ApiError::bad_request(format!(
            "at most {MAX_SHADOW_STRATEGIES_PER_OWNER} live shadow strategies per owner"
        )));
    }
    let row = tx
        .query_one(
            "INSERT INTO whale_shadow_strategy
             (owner, name, wallets, mode, sizing, size_value, leverage, slippage_bps, fee_bps,
              stop_loss_pct, take_profit_pct, coins, min_consensus, initial_capital, equity, active, created_at, updated_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$14,TRUE,$15,$15)
             RETURNING id",
            &[
                &own,
                &name,
                &wallets,
                &mode,
                &sizing,
                &size_value,
                &leverage,
                &slippage_bps,
                &fee_bps,
                &sl_pct,
                &tp_pct,
                &coins,
                &min_consensus,
                &initial_capital,
                &now,
            ],
        )
        .await?;
    let id: i64 = row.get(0);
    tx.commit().await?;
    sync_shadow_pins(&state).await;

    let created = ShadowStrategyRow {
        id,
        owner: own,
        name,
        wallets,
        mode,
        sizing,
        size_value,
        leverage,
        slippage_bps,
        fee_bps,
        stop_loss_pct: sl_pct,
        take_profit_pct: tp_pct,
        coins,
        min_consensus,
        initial_capital,
        equity: initial_capital,
        active: true,
        created_at: now,
        updated_at: now,
    };
    Ok(Json(build_strategy_summary(&created, &[], &state, now)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchShadowRequest {
    pub active: Option<bool>,
    pub name: Option<String>,
}

/// `PATCH /api/whales/shadow-strategies/{id}`
pub async fn patch_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Json(req): Json<PatchShadowRequest>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let now = now_ms();
    let name_opt = req.name.as_deref().and_then(sanitize_watch_label);
    let client = state.pool.get().await?;
    let updated = client
        .execute(
            "UPDATE whale_shadow_strategy
             SET active = COALESCE($3, active),
                 name = COALESCE($4, name),
                 updated_at = $5
             WHERE id = $1 AND owner = $2",
            &[&id, &own, &req.active, &name_opt, &now],
        )
        .await?;
    if updated == 0 {
        return Err(ApiError::not_found("shadow strategy not found"));
    }
    if req.active.is_some() {
        sync_shadow_pins(&state).await;
    }
    Ok(Json(json!({ "id": id, "updated": true })))
}

async fn sync_shadow_pins(state: &AppState) {
    let Some(hl) = state.hl_whales.as_ref() else { return };
    if let Ok(strategies) = load_strategies_sql(&state.pool, None, true).await {
        let mut all_wallets: Vec<String> = Vec::new();
        let mut seen = HashSet::new();
        for s in &strategies {
            for w in &s.wallets {
                if seen.insert(w.clone()) {
                    all_wallets.push(w.clone());
                }
            }
        }
        hl.set_shadow_wallets(all_wallets);
    }
}

/// `DELETE /api/whales/shadow-strategies/{id}`
pub async fn delete_shadow_strategy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let client = state.pool.get().await?;
    let deleted = client
        .execute(
            "DELETE FROM whale_shadow_strategy WHERE id = $1 AND owner = $2",
            &[&id, &own],
        )
        .await?;
    if deleted == 0 {
        return Err(ApiError::not_found("shadow strategy not found"));
    }
    sync_shadow_pins(&state).await;
    Ok(Json(json!({ "id": id, "removed": true })))
}

/// `GET /api/whales/shadow-strategies/{id}/trades`
pub async fn list_shadow_trades(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    let own = owner(&headers)?;
    let client = state.pool.get().await?;
    let exists = client
        .query_opt(
            "SELECT id FROM whale_shadow_strategy WHERE id = $1 AND owner = $2",
            &[&id, &own],
        )
        .await?;
    if exists.is_none() {
        return Err(ApiError::not_found("shadow strategy not found"));
    }
    let trades = load_trades_for_strategies(&state.pool, &[id], false).await?;
    Ok(Json(json!({ "strategyId": id, "trades": trades })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_open_trade(side: &str, entry_px: f64, notional_usd: f64, margin_usd: f64) -> ShadowTradeRow {
        ShadowTradeRow {
            id: 1,
            strategy_id: 1,
            coin: "BTC".into(),
            side: side.into(),
            status: "open".into(),
            opened_at: 1_000,
            closed_at: None,
            entry_px,
            exit_px: None,
            notional_usd,
            margin_usd,
            fees_usd: 0.0,
            slippage_usd: 0.0,
            net_pnl_usd: 0.0,
            return_pct: 0.0,
            r_multiple: None,
            exit_reason: None,
            source_wallets: vec!["0x1111111111111111111111111111111111111111".into()],
        }
    }

    #[test]
    fn evaluates_basket_consensus_for_mirror_and_inverse_modes() {
        let w1 = "0x1111111111111111111111111111111111111111".to_string();
        let w2 = "0x2222222222222222222222222222222222222222".to_string();
        let mut map: HashMap<String, HashMap<String, (i8, f64, f64)>> = HashMap::new();
        map.insert(
            w1.clone(),
            HashMap::from([
                ("BTC".into(), (1, 100_000.0, 2_000_000.0)),
                ("ETH".into(), (-1, 3_000.0, 500_000.0)),
            ]),
        );
        map.insert(
            w2.clone(),
            HashMap::from([("BTC".into(), (1, 100_000.0, 1_000_000.0))]),
        );

        let wallets = vec![w1, w2];
        let mirror = evaluate_basket_consensus(&map, &wallets, "mirror", 2, &[]);
        assert_eq!(mirror.len(), 1);
        assert_eq!(mirror["BTC"].0, 1);
        assert_eq!(mirror["BTC"].2.len(), 2);

        let inv = evaluate_basket_consensus(&map, &wallets, "inverse", 2, &[]);
        assert_eq!(inv["BTC"].0, -1);

        let filtered = evaluate_basket_consensus(&map, &wallets, "mirror", 1, &["ETH".into()]);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered["ETH"].0, -1);
    }

    #[test]
    fn evaluates_stop_loss_take_profit_liquidation_and_signal_close_honestly() {
        let trade = sample_open_trade("long", 100.0, 2_000.0, 1_000.0);

        // No exit while target_dir stays +1 and price is between SL (95) and TP (110).
        assert!(evaluate_open_trade_exit(&trade, 102.0, 1, Some(5.0), Some(10.0), 2.0, 5.0, 4.5).is_none());

        // Stop-loss at 95 (-5% on 2x -> -$100 gross minus fees/slippage, ~-1.0R)
        let sl = evaluate_open_trade_exit(&trade, 94.0, 1, Some(5.0), Some(10.0), 2.0, 0.0, 0.0).unwrap();
        assert_eq!(sl.exit_reason, "stop_loss");
        assert!((sl.exit_px - 95.0).abs() < 1e-6);
        assert!((sl.net_pnl_usd - (-100.0)).abs() < 1e-6);
        assert!((sl.r_multiple - (-1.0)).abs() < 1e-6);

        // Take-profit at 110 (+10% -> +$200 -> +2.0R)
        let tp = evaluate_open_trade_exit(&trade, 112.0, 1, Some(5.0), Some(10.0), 2.0, 0.0, 0.0).unwrap();
        assert_eq!(tp.exit_reason, "take_profit");
        assert!((tp.r_multiple - 2.0).abs() < 1e-6);

        // Signal flip closes at mark with slippage & fees
        let flip = evaluate_open_trade_exit(&trade, 105.0, -1, Some(5.0), Some(10.0), 2.0, 10.0, 5.0).unwrap();
        assert_eq!(flip.exit_reason, "signal_flip");
        assert!(flip.fees_usd > 0.0 && flip.slippage_usd > 0.0);

        // Liquidation caps loss to isolated margin
        let liq = evaluate_open_trade_exit(&trade, 40.0, 1, None, None, 2.0, 0.0, 0.0).unwrap();
        assert_eq!(liq.exit_reason, "liquidation");
        assert!(liq.net_pnl_usd >= -trade.margin_usd);
    }
}
