//! Binance USD-M Futures `POST_ONLY` (`timeInForce=GTX`) wire adapter,
//! User Data Stream (`listenKey`) listener, startup cleanup, and 30s REST reconciler.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use ring::hmac;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;
use tradoor_store::now_ms;

use crate::dns::Doh;

use super::{
    symbol_spec, MakerExecutor, MakerWireAction, OrderStatus, BINANCE_FAPI_MAINNET,
    BINANCE_FAPI_TESTNET, BINANCE_FWS_MAINNET, BINANCE_FWS_TESTNET, MM_CLIENT_ID_PREFIX,
    RECONCILE_STALE_GRACE_MS,
};

pub fn rest_base_for_mode(mode: super::MmExecMode) -> Option<&'static str> {
    match mode {
        super::MmExecMode::Testnet => Some(BINANCE_FAPI_TESTNET),
        super::MmExecMode::Live => Some(BINANCE_FAPI_MAINNET),
        super::MmExecMode::Off | super::MmExecMode::DryRun => None,
    }
}

pub fn ws_base_for_mode(mode: super::MmExecMode) -> Option<&'static str> {
    match mode {
        super::MmExecMode::Testnet => Some(BINANCE_FWS_TESTNET),
        super::MmExecMode::Live => Some(BINANCE_FWS_MAINNET),
        super::MmExecMode::Off | super::MmExecMode::DryRun => None,
    }
}

pub(crate) fn sign_hmac_sha256(secret: &str, payload: &str) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let tag = hmac::sign(&key, payload.as_bytes());
    tag.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Builds the exact Binance Futures HMAC-SHA256 signed query string for a `POST_ONLY` (`timeInForce=GTX`) limit order.
#[allow(clippy::too_many_arguments)]
pub fn build_binance_gtx_query(
    symbol: &str,
    client_order_id: &str,
    buy: bool,
    price: f64,
    qty: f64,
    reduce_only: bool,
    timestamp_ms: i64,
    secret: &str,
) -> String {
    let (_, pdec, _, qdec, _) = symbol_spec(symbol);
    let side = if buy { "BUY" } else { "SELL" };
    let mut qs = format!(
        "symbol={symbol}&side={side}&type=LIMIT&timeInForce=GTX&quantity={qty:.qdec$}&price={price:.pdec$}&newClientOrderId={client_order_id}&recvWindow=5000&timestamp={timestamp_ms}"
    );
    if reduce_only {
        qs.push_str("&reduceOnly=true");
    }
    let sig = sign_hmac_sha256(secret, &qs);
    format!("{qs}&signature={sig}")
}

/// Parses Binance `GET /fapi/v1/openOrders` JSON into our own `tdmm_*` open orders `(symbol, clientOrderId, is_buy)`.
pub fn parse_binance_mm_open_orders(
    raw: &Value,
    symbols: &HashSet<String>,
) -> Vec<(String, String, bool)> {
    let Some(list) = raw.as_array() else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|o| {
            let sym = o["symbol"].as_str()?;
            if !symbols.is_empty() && !symbols.contains(sym) {
                return None;
            }
            let cid = o["clientOrderId"].as_str()?;
            if !cid.starts_with(MM_CLIENT_ID_PREFIX) {
                return None;
            }
            let buy = o["side"].as_str().unwrap_or("") == "BUY";
            Some((sym.to_string(), cid.to_string(), buy))
        })
        .collect()
}

/// Parses Binance `GET /fapi/v2/positionRisk` JSON into `(symbol, positionAmt, markPrice, unRealizedProfit)`.
pub fn parse_binance_position_risk(
    raw: &Value,
    symbols: &HashSet<String>,
) -> Vec<(String, f64, f64, f64)> {
    let Some(list) = raw.as_array() else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|p| {
            let sym = p["symbol"].as_str()?;
            if !symbols.is_empty() && !symbols.contains(sym) {
                return None;
            }
            let amt = parse_num(&p["positionAmt"])?;
            let mark = parse_num(&p["markPrice"]).unwrap_or(0.0);
            let upnl = parse_num(&p["unRealizedProfit"]).unwrap_or(0.0);
            Some((sym.to_string(), amt, mark, upnl))
        })
        .collect()
}

fn parse_num(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        .filter(|x| x.is_finite())
}

impl MakerExecutor {
    pub(crate) async fn dispatch_binance(&self, action: MakerWireAction) {
        let Some(base) = self.cfg.binance_rest_base() else { return };
        let ts = now_ms();
        match action {
            MakerWireAction::Cancel { symbol, client_order_id } => {
                let ok = self.cancel_binance_order(base, &symbol, &client_order_id).await;
                if let Ok(mut st) = self.state.lock() {
                    st.canceled_count += 1;
                    st.push_event(&symbol, "binance_cancel", &format!("{client_order_id} ok={ok}"));
                }
            }
            MakerWireAction::PlacePostOnly { symbol, client_order_id, buy, price, qty, reduce_only } => {
                let qs = build_binance_gtx_query(
                    &symbol,
                    &client_order_id,
                    buy,
                    price,
                    qty,
                    reduce_only,
                    ts,
                    &self.cfg.binance_secret,
                );
                let url = format!("{base}/fapi/v1/order?{qs}");
                let res = self.http.post(&url).header("X-MBX-APIKEY", &self.cfg.binance_key).send().await;
                let text = match res {
                    Ok(r) => r.text().await.unwrap_or_default(),
                    Err(e) => format!("err:{e}"),
                };
                if let Ok(mut st) = self.state.lock() {
                    if text.contains("-5022") {
                        st.rejected_post_only += 1;
                        if st.resting.get(&(symbol.clone(), buy)).is_some_and(|r| r.client_order_id == client_order_id) {
                            st.resting.remove(&(symbol.clone(), buy));
                        }
                        st.push_event(&symbol, "gtx_rejected", &client_order_id);
                    } else if text.contains("\"orderId\"") {
                        st.placed_count += 1;
                        if let Some(o) = st.resting.get_mut(&(symbol.clone(), buy))
                            && o.client_order_id == client_order_id
                        {
                            o.status = OrderStatus::Open;
                        }
                        st.push_event(&symbol, "binance_gtx_open", &client_order_id);
                    } else {
                        if st.resting.get(&(symbol.clone(), buy)).is_some_and(|r| r.client_order_id == client_order_id) {
                            st.resting.remove(&(symbol.clone(), buy));
                        }
                        st.push_event(&symbol, "binance_order_err", &text.chars().take(120).collect::<String>());
                    }
                }
            }
        }
    }

    pub(crate) async fn cancel_binance_order(&self, base: &str, symbol: &str, client_order_id: &str) -> bool {
        let ts = now_ms();
        let qs = format!(
            "symbol={symbol}&origClientOrderId={client_order_id}&recvWindow=5000&timestamp={ts}"
        );
        let sig = sign_hmac_sha256(&self.cfg.binance_secret, &qs);
        let url = format!("{base}/fapi/v1/order?{qs}&signature={sig}");
        match self.http.delete(&url).header("X-MBX-APIKEY", &self.cfg.binance_key).send().await {
            Ok(r) => r.status().is_success(),
            Err(_) => false,
        }
    }

    /// Emergency kill-switch cancel-all across every configured symbol on Binance Futures.
    pub(crate) async fn cancel_all_binance(&self) -> usize {
        let Some(base) = self.cfg.binance_rest_base() else { return 0 };
        let syms: Vec<String> = self.cfg.symbols.iter().cloned().collect();
        let mut canceled_symbols = 0usize;
        for sym in &syms {
            let ts = now_ms();
            let qs = format!("symbol={sym}&recvWindow=5000&timestamp={ts}");
            let sig = sign_hmac_sha256(&self.cfg.binance_secret, &qs);
            let url = format!("{base}/fapi/v1/allOpenOrders?{qs}&signature={sig}");
            if let Ok(r) = self.http.delete(&url).header("X-MBX-APIKEY", &self.cfg.binance_key).send().await
                && r.status().is_success()
            {
                canceled_symbols += 1;
            }
        }
        canceled_symbols
    }

    /// Startup clean-slate pass on Binance: cancels any leftover `tdmm_*` maker orders from a previous
    /// run (without touching non-`tdmm_` manual/directional orders) and loads initial positions/uPnL.
    pub(crate) async fn startup_cleanup_binance(&self) {
        let Some(base) = self.cfg.binance_rest_base() else { return };
        if let Some(open_raw) = self.fetch_binance_signed(base, "/fapi/v1/openOrders").await {
            let stale = parse_binance_mm_open_orders(&open_raw, &self.cfg.symbols);
            let mut canceled = 0u64;
            for (sym, cid, _) in stale {
                if self.cancel_binance_order(base, &sym, &cid).await {
                    canceled += 1;
                }
            }
            if let Ok(mut st) = self.state.lock() {
                st.orphans_canceled += canceled;
                st.canceled_count += canceled;
                st.push_event("ALL", "binance_startup_clean", &format!("canceled {canceled} stale tdmm orders"));
            }
        }
        self.reconcile_binance_once().await;
    }

    /// Periodic 30s REST reconciliation loop for Binance Futures (`openOrders` + `positionRisk`).
    pub(crate) async fn run_binance_reconcile_loop(self: Arc<Self>) {
        let period = Duration::from_secs(self.cfg.reconcile_secs.max(5));
        let mut tick = tokio::time::interval(period);
        tick.tick().await;
        loop {
            tick.tick().await;
            if self.killed.load(Ordering::Relaxed) {
                return;
            }
            self.reconcile_binance_once().await;
        }
    }

    pub(crate) async fn reconcile_binance_once(&self) {
        let Some(base) = self.cfg.binance_rest_base() else { return };
        let now = now_ms();

        // 1. Reconcile open `tdmm_*` orders (cancel orphans, prune stale dead local entries).
        if let Some(open_raw) = self.fetch_binance_signed(base, "/fapi/v1/openOrders").await {
            let open_orders = parse_binance_mm_open_orders(&open_raw, &self.cfg.symbols);
            let orphans = self.reconcile_open_orders_state(&open_orders, now, RECONCILE_STALE_GRACE_MS);
            for (sym, cid) in orphans {
                let ok = self.cancel_binance_order(base, &sym, &cid).await;
                if let Ok(mut st) = self.state.lock() {
                    if ok {
                        st.orphans_canceled += 1;
                    }
                    st.canceled_count += 1;
                    st.push_event(&sym, "reconcile_cancel_orphan", &format!("{cid} ok={ok}"));
                }
            }
        }

        // 2. Reconcile live exchange positions, mark prices, and unrealized PnL.
        if let Some(pos_raw) = self.fetch_binance_signed(base, "/fapi/v2/positionRisk").await {
            let rows = parse_binance_position_risk(&pos_raw, &self.cfg.symbols);
            if let Ok(mut st) = self.state.lock() {
                for (sym, amt, mark, upnl) in rows {
                    st.exchange_pos.insert(sym.clone(), amt);
                    if mark > 0.0 {
                        st.last_mid.insert(sym.clone(), mark);
                    }
                    st.daily_pnl.set_unrealized(&sym, upnl, now);
                }
                st.last_reconcile_at = now;
                st.reconcile_runs += 1;
            }
            if let Some(reason) = self.check_and_trip_daily_loss(now) {
                self.cancel_all_on_exchange(&reason).await;
            }
        }
    }

    async fn fetch_binance_signed(&self, base: &str, path: &str) -> Option<Value> {
        let ts = now_ms();
        let qs = format!("recvWindow=5000&timestamp={ts}");
        let sig = sign_hmac_sha256(&self.cfg.binance_secret, &qs);
        let url = format!("{base}{path}?{qs}&signature={sig}");
        let resp = self
            .http
            .get(&url)
            .header("X-MBX-APIKEY", &self.cfg.binance_key)
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let text = resp.text().await.ok()?;
        serde_json::from_str::<Value>(&text).ok()
    }

    pub(crate) async fn run_binance_uds(&self, rest_base: &'static str, ws_base: &'static str, doh: Arc<Doh>) {
        loop {
            if self.killed.load(Ordering::Relaxed) {
                return;
            }
            let key_res = self
                .http
                .post(format!("{rest_base}/fapi/v1/listenKey"))
                .header("X-MBX-APIKEY", &self.cfg.binance_key)
                .send()
                .await;
            let listen_key = match key_res {
                Ok(r) => r
                    .text()
                    .await
                    .ok()
                    .and_then(|t| serde_json::from_str::<Value>(&t).ok())
                    .and_then(|v| v["listenKey"].as_str().map(String::from)),
                Err(_) => None,
            };
            let Some(lk) = listen_key else {
                tokio::time::sleep(Duration::from_secs(10)).await;
                continue;
            };
            let ws_url = format!("{ws_base}/{lk}");
            if let Ok(mut ws) = doh.connect_ws(&ws_url).await {
                if let Ok(mut st) = self.state.lock() {
                    st.uds_connected = true;
                }
                let mut keepalive = tokio::time::interval(Duration::from_secs(25 * 60));
                keepalive.tick().await;
                loop {
                    tokio::select! {
                        _ = keepalive.tick() => {
                            let _ = self.http.put(format!("{rest_base}/fapi/v1/listenKey"))
                                .header("X-MBX-APIKEY", &self.cfg.binance_key)
                                .send()
                                .await;
                        }
                        frame = ws.next() => {
                            match frame {
                                Some(Ok(Message::Text(txt))) => {
                                    if let Some(reason) = self.on_binance_uds_frame(&txt) {
                                        self.cancel_all_on_exchange(&reason).await;
                                        return;
                                    }
                                }
                                Some(Ok(Message::Ping(payload))) => {
                                    let _ = ws.send(Message::Pong(payload)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {}
                                _ => break,
                            }
                        }
                    }
                }
                if let Ok(mut st) = self.state.lock() {
                    st.uds_connected = false;
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    /// Processes Binance Futures User Data Stream `ORDER_TRADE_UPDATE` & `ACCOUNT_UPDATE` frames.
    /// Returns `Some(reason)` if the frame caused the hard `max_daily_loss_usd` cap to trip.
    pub fn on_binance_uds_frame(&self, text: &str) -> Option<String> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return None;
        };
        let ev = v["e"].as_str().unwrap_or("");
        let now = v["E"].as_i64().filter(|t| *t > 0).unwrap_or_else(now_ms);
        {
            let Ok(mut st) = self.state.lock() else {
                return None;
            };
            match ev {
                "ORDER_TRADE_UPDATE" => {
                    let o = &v["o"];
                    let sym = o["s"].as_str().unwrap_or("");
                    let side = o["S"].as_str().unwrap_or("");
                    let status = o["X"].as_str().unwrap_or("");
                    let exec_type = o["x"].as_str().unwrap_or("");
                    let cid = o["c"].as_str().unwrap_or("");
                    let buy = side == "BUY";
                    let key = (sym.to_string(), buy);

                    // Track live incremental realized PnL minus USD-quoted commission on every fill event.
                    if exec_type == "TRADE" || matches!(status, "FILLED" | "PARTIALLY_FILLED") {
                        let rp = parse_num(&o["rp"]).unwrap_or(0.0);
                        let comm_asset = o["N"].as_str().unwrap_or("");
                        let comm = if matches!(comm_asset, "USDT" | "USDC" | "BUSD" | "FDUSD") {
                            parse_num(&o["n"]).unwrap_or(0.0)
                        } else {
                            0.0
                        };
                        let delta = rp - comm;
                        if delta.abs() > 0.0 {
                            if let Some(tid) = o["t"].as_i64().filter(|t| *t > 0) {
                                st.daily_pnl.add_realized_once(tid, delta, now);
                            } else {
                                st.daily_pnl.add_realized(delta, now);
                            }
                        }
                        if let Some(last_px) = parse_num(&o["L"]).filter(|p| *p > 0.0) {
                            st.last_mid.insert(sym.to_string(), last_px);
                        }
                    }

                    if status == "FILLED" {
                        st.fills_count += 1;
                        if st.resting.get(&key).is_some_and(|r| r.client_order_id == cid) {
                            st.resting.remove(&key);
                        }
                        st.push_event(sym, "uds_filled", cid);
                    } else if status == "PARTIALLY_FILLED" {
                        if let Some(cum) = parse_num(&o["z"])
                            && let Some(r) = st.resting.get_mut(&key)
                            && r.client_order_id == cid
                        {
                            r.filled_qty = cum;
                            r.updated_at = now;
                        }
                    } else if matches!(status, "CANCELED" | "EXPIRED") {
                        if st.resting.get(&key).is_some_and(|r| r.client_order_id == cid) {
                            st.resting.remove(&key);
                        }
                        st.push_event(sym, "uds_closed", &format!("{cid} ({status})"));
                    }
                }
                "ACCOUNT_UPDATE" => {
                    if let Some(positions) = v["a"]["P"].as_array() {
                        for p in positions {
                            let Some(sym) = p["s"].as_str() else { continue };
                            if let Some(amt) = parse_num(&p["pa"]) {
                                st.exchange_pos.insert(sym.to_string(), amt);
                            }
                            if let Some(ep) = parse_num(&p["ep"]).filter(|x| *x > 0.0) {
                                st.last_mid.entry(sym.to_string()).or_insert(ep);
                            }
                            if let Some(upnl) = parse_num(&p["up"]) {
                                st.daily_pnl.set_unrealized(sym, upnl, now);
                            }
                        }
                        st.last_reconcile_at = now;
                    }
                }
                _ => {}
            }
        }
        self.check_and_trip_daily_loss(now)
    }
}
