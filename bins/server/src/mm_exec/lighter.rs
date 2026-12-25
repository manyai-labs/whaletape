//! Lighter Advanced (`+0.40 bp` maker, `0 ms` cancel latency) wire adapter:
//! - Monotonic serialized `nextNonce` manager (`GET /api/v1/nextNonce`, reset on any refusal)
//! - Native Go loopback signer sidecar (`op: "order"`, `"cancel"`, `"cancelAll"`, `"auth"`)
//! - Private WebSocket (`account_all/{idx}` + authenticated `account_all_orders/{idx}`)
//! - Startup stale-order cleanup & 30s REST reconciliation (`/api/v1/account`, `/api/v1/accountActiveOrders`).

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;
use tradoor_store::now_ms;

use crate::dns::Doh;

use super::{
    symbol_spec, url_encode, MakerExecutor, MakerWireAction, MmExecConfig, MmExecMode, OrderStatus,
    LIGHTER_MAINNET_API, LIGHTER_MAINNET_WS, LIGHTER_TESTNET_API, LIGHTER_TESTNET_WS,
    RECONCILE_STALE_GRACE_MS,
};

/// Reserved Lighter `client_order_index` namespace (`[77e12, 78e12)`, strictly `< 2^47`)
/// so MM reconciliation and startup cleanup only touch Tradoor MM orders.
pub const LIGHTER_MM_CLOID_BASE: i64 = 77_000_000_000_000;
pub const LIGHTER_MM_CLOID_SPAN: i64 = 1_000_000_000_000;
/// Lighter sentinel `cancelMarket` value cancelling across all markets.
pub const LIGHTER_CANCEL_ALL_MARKETS: i64 = 255;

#[derive(Clone, Copy, Debug)]
pub struct LighterMarketSpec {
    pub market_id: i64,
    pub price_dec: usize,
    pub size_dec: usize,
}

struct LighterOrderEvent {
    sym: String,
    buy: bool,
    cloid: i64,
    status: String,
    filled_qty: f64,
}

impl LighterMarketSpec {
    pub fn fallback(symbol: &str) -> Self {
        let (_, pdec, _, qdec, market_id) = symbol_spec(symbol);
        Self { market_id, price_dec: pdec, size_dec: qdec }
    }
}

pub fn rest_base_for_mode(mode: MmExecMode) -> Option<&'static str> {
    match mode {
        MmExecMode::Testnet => Some(LIGHTER_TESTNET_API),
        MmExecMode::Live => Some(LIGHTER_MAINNET_API),
        MmExecMode::Off | MmExecMode::DryRun => None,
    }
}

pub fn ws_url_for_mode(mode: MmExecMode) -> Option<&'static str> {
    match mode {
        MmExecMode::Testnet => Some(LIGHTER_TESTNET_WS),
        MmExecMode::Live => Some(LIGHTER_MAINNET_WS),
        MmExecMode::Off | MmExecMode::DryRun => None,
    }
}

pub fn is_lighter_mm_cloid(idx: i64) -> bool {
    (LIGHTER_MM_CLOID_BASE..LIGHTER_MM_CLOID_BASE + LIGHTER_MM_CLOID_SPAN).contains(&idx)
}

/// Maps Lighter coin symbol (`"BTC"`, `"ETH"`, `"SOL"`) to Tradoor's canonical USDT symbol (`"BTCUSDT"`).
pub fn lighter_coin_to_symbol(coin: &str) -> String {
    let up = coin.trim().to_ascii_uppercase();
    if up.ends_with("USDT") {
        up
    } else {
        format!("{up}USDT")
    }
}

/// Extracts the numeric Lighter `client_order_index` from `tdmm_<sym>_<b|a>_<idx>`.
pub fn client_order_index_from_id(client_order_id: &str) -> Option<i64> {
    client_order_id.rsplit('_').next()?.parse::<i64>().ok()
}

/// Builds the JSON signing request for the native Go Lighter signer sidecar (`op = "order"`, `tif = 2` = POST_ONLY).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn build_lighter_post_only_sign_req(
    cfg: &MmExecConfig,
    symbol: &str,
    client_order_idx: i64,
    buy: bool,
    price: f64,
    qty: f64,
    reduce_only: bool,
    nonce: i64,
) -> Value {
    build_lighter_post_only_sign_req_with_spec(
        cfg,
        LighterMarketSpec::fallback(symbol),
        client_order_idx,
        buy,
        price,
        qty,
        reduce_only,
        nonce,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_lighter_post_only_sign_req_with_spec(
    cfg: &MmExecConfig,
    spec: LighterMarketSpec,
    client_order_idx: i64,
    buy: bool,
    price: f64,
    qty: f64,
    reduce_only: bool,
    nonce: i64,
) -> Value {
    let price_int = (price * 10_f64.powi(spec.price_dec as i32)).round().max(1.0) as u32;
    let base_int = (qty * 10_f64.powi(spec.size_dec as i32) + 1e-9).floor().max(1.0) as i64;
    json!({
        "op": "order",
        "key": cfg.lighter_api_key_priv,
        "chain": cfg.lighter_chain_id,
        "account": cfg.lighter_account_index,
        "apiKey": cfg.lighter_api_key_index,
        "nonce": nonce,
        "order": {
            "market": spec.market_id,
            "clientOrder": client_order_idx,
            "base": base_int,
            "price": price_int,
            "ask": if buy { 0 } else { 1 },
            "type": 0,      // LIMIT
            "tif": 2,       // POST_ONLY (Lighter Advanced +0.4bp maker / 0ms cancel)
            "reduce": if reduce_only { 1 } else { 0 },
            "trigger": 0,
            "expiry": -1,
        }
    })
}

/// Builds the JSON signing request for Lighter `op = "cancelAll"`.
/// Pass `market = LIGHTER_CANCEL_ALL_MARKETS` (`255`) to cancel across all markets.
pub fn build_lighter_cancel_all_sign_req(cfg: &MmExecConfig, nonce: i64, cancel_market: i64) -> Value {
    json!({
        "op": "cancelAll",
        "key": cfg.lighter_api_key_priv,
        "chain": cfg.lighter_chain_id,
        "account": cfg.lighter_account_index,
        "apiKey": cfg.lighter_api_key_index,
        "nonce": nonce,
        "cancelTif": 0,
        "cancelTime": 0,
        "cancelMarket": cancel_market,
    })
}

/// Pure nonce state-transition helper: advances monotonic nonce on `code == 200`, resets to `None` on refusal.
pub fn advance_nonce_after_send(current: Option<i64>, used_nonce: i64, accepted: bool) -> Option<i64> {
    if accepted {
        Some(current.unwrap_or(used_nonce).max(used_nonce) + 1)
    } else {
        None
    }
}

/// Parses Lighter `GET /api/v1/accountActiveOrders` JSON into our own MM open orders
/// `(symbol, client_order_id_or_numeric, is_buy, order_index)`.
pub fn parse_lighter_mm_active_orders(
    raw: &Value,
    fallback_symbol: &str,
) -> Vec<(String, String, bool, i64)> {
    let Some(list) = raw["orders"].as_array() else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|o| {
            let cloid = o["client_order_index"]
                .as_i64()
                .or_else(|| o["client_order_index"].as_str().and_then(|s| s.parse().ok()))?;
            if !is_lighter_mm_cloid(cloid) {
                return None;
            }
            let oid = o["order_index"]
                .as_i64()
                .or_else(|| o["order_index"].as_str().and_then(|s| s.parse().ok()))
                .unwrap_or(cloid);
            let sym = o["market_symbol"]
                .as_str()
                .map(lighter_coin_to_symbol)
                .unwrap_or_else(|| fallback_symbol.to_string());
            let buy = !o["is_ask"].as_bool().unwrap_or(false);
            let side_tag = if buy { "b" } else { "a" };
            let cid = format!("tdmm_{}_{side_tag}_{cloid}", sym.to_ascii_lowercase());
            Some((sym, cid, buy, oid))
        })
        .collect()
}

fn parse_num(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        .filter(|x| x.is_finite())
}

impl MakerExecutor {
    fn lighter_spec(&self, symbol: &str) -> LighterMarketSpec {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.lighter_specs.get(symbol).copied())
            .unwrap_or_else(|| LighterMarketSpec::fallback(symbol))
    }

    fn lighter_symbol_for_market_id(&self, market_id: i64) -> Option<String> {
        if let Ok(st) = self.state.lock() {
            for (sym, sp) in &st.lighter_specs {
                if sp.market_id == market_id {
                    return Some(sym.clone());
                }
            }
        }
        match market_id {
            0 => Some("ETHUSDT".to_string()),
            1 => Some("BTCUSDT".to_string()),
            2 => Some("SOLUSDT".to_string()),
            _ => None,
        }
    }

    /// Loads live market IDs and tick/lot decimals from Lighter's `/api/v1/orderBookDetails?filter=perp`.
    pub(crate) async fn refresh_lighter_market_specs(&self) {
        let Some(base) = self.cfg.lighter_rest_base() else { return };
        let url = format!("{base}/api/v1/orderBookDetails?filter=perp");
        let Ok(resp) = self.http.get(&url).send().await else { return };
        let Ok(text) = resp.text().await else { return };
        let Ok(v) = serde_json::from_str::<Value>(&text) else { return };
        let Some(list) = v["order_book_details"].as_array() else { return };
        if let Ok(mut st) = self.state.lock() {
            for m in list {
                if m["status"].as_str() != Some("active") {
                    continue;
                }
                let Some(coin) = m["symbol"].as_str() else { continue };
                let Some(id) = m["market_id"].as_i64() else { continue };
                let Some(pdec) = m["price_decimals"].as_u64() else { continue };
                let Some(sdec) = m["size_decimals"].as_u64() else { continue };
                let sym = lighter_coin_to_symbol(coin);
                st.lighter_specs.insert(
                    sym.clone(),
                    LighterMarketSpec {
                        market_id: id,
                        price_dec: pdec as usize,
                        size_dec: sdec as usize,
                    },
                );
                if let Some(mark) = parse_num(&m["mark_price"]).filter(|x| *x > 0.0) {
                    st.last_mid.entry(sym).or_insert(mark);
                }
            }
        }
    }

    /// Fetches or reuses a cached 7h Lighter auth token signed by the local Go sidecar.
    async fn lighter_auth_token(&self) -> Option<String> {
        let now = now_ms();
        {
            let guard = self.lighter_auth.lock().await;
            if let Some((ref tok, until_ms)) = *guard
                && until_ms > now + 60_000
            {
                return Some(tok.clone());
            }
        }
        let deadline_sec = (now / 1000) + 7 * 3600;
        let req = json!({
            "op": "auth",
            "key": self.cfg.lighter_api_key_priv,
            "chain": self.cfg.lighter_chain_id,
            "account": self.cfg.lighter_account_index,
            "apiKey": self.cfg.lighter_api_key_index,
            "deadline": deadline_sec,
        });
        let resp = self.call_lighter_signer(&req).await?;
        let tok = resp["authToken"].as_str()?.to_string();
        let mut guard = self.lighter_auth.lock().await;
        *guard = Some((tok.clone(), deadline_sec * 1000));
        Some(tok)
    }

    async fn call_lighter_signer(&self, sign_req: &Value) -> Option<Value> {
        let body = serde_json::to_string(sign_req).ok()?;
        let r = self
            .http
            .post(&self.cfg.lighter_signer_url)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .ok()?;
        let text = r.text().await.ok()?;
        let parsed = serde_json::from_str::<Value>(&text).ok()?;
        if parsed.get("error").is_some() {
            return None;
        }
        Some(parsed)
    }

    /// Serializes Lighter nonce acquisition, local Go sidecar signing, and `/api/v1/sendTx` submission.
    /// Guarantees strict nonce ordering and forces a fresh `nextNonce` fetch after any error/refusal.
    async fn send_lighter_signed_tx(
        &self,
        make_req: impl FnOnce(i64) -> Value,
    ) -> Result<Value, String> {
        let Some(base) = self.cfg.lighter_rest_base() else {
            return Err("lighter rest base unavailable".to_string());
        };
        let mut nonce_guard = self.lighter_nonce.lock().await;
        let nonce = match *nonce_guard {
            Some(n) => n,
            None => {
                let url = format!(
                    "{base}/api/v1/nextNonce?account_index={}&api_key_index={}",
                    self.cfg.lighter_account_index, self.cfg.lighter_api_key_index
                );
                let resp = self.http.get(&url).send().await.map_err(|e| format!("nextNonce http: {e}"))?;
                let txt = resp.text().await.map_err(|e| format!("nextNonce read: {e}"))?;
                let v: Value = serde_json::from_str(&txt).map_err(|e| format!("nextNonce json: {e}"))?;
                if let Some(code) = v["code"].as_i64()
                    && code != 200
                {
                    return Err(format!("nextNonce refused ({code}): {}", v["message"].as_str().unwrap_or("")));
                }
                v["nonce"].as_i64().ok_or_else(|| format!("nextNonce missing nonce: {txt}"))?
            }
        };

        let sign_req = make_req(nonce);
        let Some(signed) = self.call_lighter_signer(&sign_req).await else {
            *nonce_guard = None;
            return Err("lighter signer sidecar unavailable or rejected".to_string());
        };
        let (Some(tx_type), Some(tx_info)) = (signed["txType"].as_u64(), signed["txInfo"].as_str()) else {
            *nonce_guard = None;
            return Err("lighter signer response missing txType/txInfo".to_string());
        };

        let form_body = format!("tx_type={tx_type}&tx_info={}", url_encode(tx_info));
        let send_res = self
            .http
            .post(format!("{base}/api/v1/sendTx"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(form_body)
            .send()
            .await;

        let text = match send_res {
            Ok(r) => r.text().await.unwrap_or_default(),
            Err(e) => {
                *nonce_guard = advance_nonce_after_send(*nonce_guard, nonce, false);
                return Err(format!("sendTx http: {e}"));
            }
        };
        let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({"code": 0, "message": text}));
        let accepted = parsed["code"].as_i64() == Some(200);
        *nonce_guard = advance_nonce_after_send(*nonce_guard, nonce, accepted);
        if accepted {
            Ok(parsed)
        } else {
            Err(parsed["message"]
                .as_str()
                .map(String::from)
                .unwrap_or_else(|| format!("sendTx refused ({})", parsed["code"])))
        }
    }

    pub(crate) async fn dispatch_lighter(&self, action: MakerWireAction) {
        match action {
            MakerWireAction::Cancel { symbol, client_order_id } => {
                let spec = self.lighter_spec(&symbol);
                let idx = client_order_index_from_id(&client_order_id).unwrap_or(0);
                let cfg = self.cfg.clone();
                let res = self
                    .send_lighter_signed_tx(|nonce| {
                        json!({
                            "op": "cancel",
                            "key": cfg.lighter_api_key_priv,
                            "chain": cfg.lighter_chain_id,
                            "account": cfg.lighter_account_index,
                            "apiKey": cfg.lighter_api_key_index,
                            "nonce": nonce,
                            "market": spec.market_id,
                            "index": idx,
                        })
                    })
                    .await;
                if let Ok(mut st) = self.state.lock() {
                    st.canceled_count += 1;
                    let detail = match res {
                        Ok(_) => format!("{client_order_id} ok"),
                        Err(e) => format!("{client_order_id} err: {}", e.chars().take(100).collect::<String>()),
                    };
                    st.push_event(&symbol, "lighter_cancel", &detail);
                }
            }
            MakerWireAction::PlacePostOnly { symbol, client_order_id, buy, price, qty, reduce_only } => {
                let spec = self.lighter_spec(&symbol);
                let idx = client_order_index_from_id(&client_order_id).unwrap_or(LIGHTER_MM_CLOID_BASE + 1);
                let cfg = self.cfg.clone();
                let res = self
                    .send_lighter_signed_tx(|nonce| {
                        build_lighter_post_only_sign_req_with_spec(
                            &cfg,
                            spec,
                            idx,
                            buy,
                            price,
                            qty,
                            reduce_only,
                            nonce,
                        )
                    })
                    .await;
                if let Ok(mut st) = self.state.lock() {
                    let key = (symbol.clone(), buy);
                    match res {
                        Ok(_) => {
                            st.placed_count += 1;
                            if let Some(o) = st.resting.get_mut(&key)
                                && o.client_order_id == client_order_id
                            {
                                o.status = OrderStatus::Open;
                            }
                            st.push_event(&symbol, "lighter_post_only_open", &client_order_id);
                        }
                        Err(e) => {
                            let low = e.to_ascii_lowercase();
                            if low.contains("post-only") || low.contains("post only") {
                                st.rejected_post_only += 1;
                            }
                            if st.resting.get(&key).is_some_and(|r| r.client_order_id == client_order_id) {
                                st.resting.remove(&key);
                            }
                            st.push_event(
                                &symbol,
                                "lighter_order_err",
                                &e.chars().take(120).collect::<String>(),
                            );
                        }
                    }
                }
            }
        }
    }

    /// Emergency kill-switch `cancelAll` across every market on Lighter Advanced (`cancelMarket = 255`).
    pub(crate) async fn cancel_all_lighter(&self) -> bool {
        let cfg = self.cfg.clone();
        match self
            .send_lighter_signed_tx(|nonce| {
                build_lighter_cancel_all_sign_req(&cfg, nonce, LIGHTER_CANCEL_ALL_MARKETS)
            })
            .await
        {
            Ok(_) => {
                if let Ok(mut st) = self.state.lock() {
                    st.canceled_count += 1;
                    st.push_event("ALL", "lighter_cancel_all", "accepted");
                }
                true
            }
            Err(e) => {
                if let Ok(mut st) = self.state.lock() {
                    st.push_event("ALL", "lighter_cancel_all_err", &e.chars().take(120).collect::<String>());
                }
                false
            }
        }
    }

    /// Startup clean-slate pass on Lighter: loads live market decimals, cancels any stale MM orders
    /// in our `LIGHTER_MM_CLOID_BASE` namespace, and syncs live account positions/uPnL.
    pub(crate) async fn startup_cleanup_lighter(&self) {
        self.refresh_lighter_market_specs().await;
        let Some(base) = self.cfg.lighter_rest_base() else { return };
        if let Some(auth) = self.lighter_auth_token().await {
            let syms: Vec<String> = self.cfg.symbols.iter().cloned().collect();
            let mut canceled = 0u64;
            for sym in syms {
                let spec = self.lighter_spec(&sym);
                let url = format!(
                    "{base}/api/v1/accountActiveOrders?account_index={}&market_id={}",
                    self.cfg.lighter_account_index, spec.market_id
                );
                let Ok(resp) = self.http.get(&url).header("Authorization", &auth).send().await else {
                    continue;
                };
                let Ok(txt) = resp.text().await else { continue };
                let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
                for (_, _, _, oid) in parse_lighter_mm_active_orders(&v, &sym) {
                    let cfg = self.cfg.clone();
                    if self
                        .send_lighter_signed_tx(|nonce| {
                            json!({
                                "op": "cancel",
                                "key": cfg.lighter_api_key_priv,
                                "chain": cfg.lighter_chain_id,
                                "account": cfg.lighter_account_index,
                                "apiKey": cfg.lighter_api_key_index,
                                "nonce": nonce,
                                "market": spec.market_id,
                                "index": oid,
                            })
                        })
                        .await
                        .is_ok()
                    {
                        canceled += 1;
                    }
                }
            }
            if let Ok(mut st) = self.state.lock() {
                st.orphans_canceled += canceled;
                st.canceled_count += canceled;
                st.push_event("ALL", "lighter_startup_clean", &format!("canceled {canceled} stale MM orders"));
            }
        }
        self.reconcile_lighter_once().await;
    }

    /// Periodic 30s REST reconciliation loop for Lighter Advanced.
    pub(crate) async fn run_lighter_reconcile_loop(self: Arc<Self>) {
        let period = Duration::from_secs(self.cfg.reconcile_secs.max(5));
        let mut tick = tokio::time::interval(period);
        tick.tick().await;
        loop {
            tick.tick().await;
            if self.killed.load(Ordering::Relaxed) {
                return;
            }
            self.reconcile_lighter_once().await;
        }
    }

    pub(crate) async fn reconcile_lighter_once(&self) {
        let Some(base) = self.cfg.lighter_rest_base() else { return };
        let now = now_ms();

        // 1. Reconcile active MM orders across configured markets.
        if let Some(auth) = self.lighter_auth_token().await {
            let syms: Vec<String> = self.cfg.symbols.iter().cloned().collect();
            let mut open_orders: Vec<(String, String, bool)> = Vec::new();
            let mut oid_by_cid: std::collections::HashMap<String, (i64, i64)> = std::collections::HashMap::new();
            for sym in syms {
                let spec = self.lighter_spec(&sym);
                let url = format!(
                    "{base}/api/v1/accountActiveOrders?account_index={}&market_id={}",
                    self.cfg.lighter_account_index, spec.market_id
                );
                let Ok(resp) = self.http.get(&url).header("Authorization", &auth).send().await else {
                    continue;
                };
                let Ok(txt) = resp.text().await else { continue };
                let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
                for (osym, cid, buy, oid) in parse_lighter_mm_active_orders(&v, &sym) {
                    oid_by_cid.insert(cid.clone(), (spec.market_id, oid));
                    open_orders.push((osym, cid, buy));
                }
            }
            let orphans = self.reconcile_open_orders_state(&open_orders, now, RECONCILE_STALE_GRACE_MS);
            for (sym, cid) in orphans {
                let Some(&(market_id, oid)) = oid_by_cid.get(&cid) else { continue };
                let cfg = self.cfg.clone();
                let ok = self
                    .send_lighter_signed_tx(|nonce| {
                        json!({
                            "op": "cancel",
                            "key": cfg.lighter_api_key_priv,
                            "chain": cfg.lighter_chain_id,
                            "account": cfg.lighter_account_index,
                            "apiKey": cfg.lighter_api_key_index,
                            "nonce": nonce,
                            "market": market_id,
                            "index": oid,
                        })
                    })
                    .await
                    .is_ok();
                if let Ok(mut st) = self.state.lock() {
                    if ok {
                        st.orphans_canceled += 1;
                    }
                    st.canceled_count += 1;
                    st.push_event(&sym, "lighter_reconcile_cancel_orphan", &format!("{cid} ok={ok}"));
                }
            }
        }

        // 2. Reconcile positions and unrealized PnL via `/api/v1/account`.
        let acc_url = format!("{base}/api/v1/account?by=index&value={}", self.cfg.lighter_account_index);
        if let Ok(resp) = self.http.get(&acc_url).send().await
            && resp.status().is_success()
            && let Ok(txt) = resp.text().await
            && let Ok(v) = serde_json::from_str::<Value>(&txt)
        {
            if let Some(accounts) = v["accounts"].as_array()
                && let Some(acc) = accounts.first()
                && let Some(positions) = acc["positions"].as_array()
            {
                let mut seen_syms = HashSet::new();
                if let Ok(mut st) = self.state.lock() {
                    for p in positions {
                        let Some(coin) = p["symbol"].as_str() else { continue };
                        let sym = lighter_coin_to_symbol(coin);
                        if !self.cfg.symbols.contains(&sym) {
                            continue;
                        }
                        let raw_qty = parse_num(&p["position"]).unwrap_or(0.0);
                        let sign = if p["sign"].as_i64().unwrap_or(1) < 0 { -1.0 } else { 1.0 };
                        let qty = raw_qty * sign;
                        let entry = parse_num(&p["avg_entry_price"]).unwrap_or(0.0);
                        let upnl = parse_num(&p["unrealized_pnl"]).unwrap_or(0.0);
                        st.exchange_pos.insert(sym.clone(), qty);
                        if entry > 0.0 {
                            st.last_mid.entry(sym.clone()).or_insert(entry);
                        }
                        st.daily_pnl.set_unrealized(&sym, upnl, now);
                        seen_syms.insert(sym);
                    }
                    for sym in &self.cfg.symbols {
                        if !seen_syms.contains(sym) {
                            st.exchange_pos.insert(sym.clone(), 0.0);
                            st.daily_pnl.set_unrealized(sym, 0.0, now);
                        }
                    }
                    st.last_reconcile_at = now;
                    st.reconcile_runs += 1;
                }
            }
            if let Some(reason) = self.check_and_trip_daily_loss(now) {
                self.cancel_all_on_exchange(&reason).await;
            }
        }
    }

    /// Lighter Advanced private account & order WebSocket loop:
    /// subscribes to `account_all/{idx}` (positions/trades/PnL) and authenticated `account_all_orders/{idx}`.
    pub(crate) async fn run_lighter_ws(&self, ws_url: &'static str, doh: Arc<Doh>) {
        loop {
            if self.killed.load(Ordering::Relaxed) {
                return;
            }
            if let Ok(mut ws) = doh.connect_ws(ws_url).await {
                let idx = self.cfg.lighter_account_index;
                let sub_all = json!({ "type": "subscribe", "channel": format!("account_all/{idx}") }).to_string();
                let _ = ws.send(Message::Text(sub_all.into())).await;
                if let Some(auth) = self.lighter_auth_token().await {
                    let sub_orders = json!({
                        "type": "subscribe",
                        "channel": format!("account_all_orders/{idx}"),
                        "auth": auth,
                    })
                    .to_string();
                    let _ = ws.send(Message::Text(sub_orders.into())).await;
                }
                if let Ok(mut st) = self.state.lock() {
                    st.uds_connected = true;
                }
                let mut ping = tokio::time::interval(Duration::from_secs(50));
                let mut auth_renew = tokio::time::interval(Duration::from_secs(6 * 3600));
                ping.tick().await;
                auth_renew.tick().await;
                loop {
                    tokio::select! {
                        _ = ping.tick() => {
                            if ws.send(Message::Text(r#"{"type":"ping"}"#.into())).await.is_err() {
                                break;
                            }
                        }
                        _ = auth_renew.tick() => {
                            if let Some(auth) = self.lighter_auth_token().await {
                                let sub_orders = json!({
                                    "type": "subscribe",
                                    "channel": format!("account_all_orders/{idx}"),
                                    "auth": auth,
                                }).to_string();
                                let _ = ws.send(Message::Text(sub_orders.into())).await;
                            }
                        }
                        frame = ws.next() => {
                            match frame {
                                Some(Ok(Message::Text(txt))) => {
                                    if let Some(reason) = self.on_lighter_ws_frame(&txt) {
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

    /// Processes Lighter WebSocket `account_all` and `account_all_orders` messages.
    /// Returns `Some(reason)` if the update caused the hard `max_daily_loss_usd` cap to trip.
    pub fn on_lighter_ws_frame(&self, text: &str) -> Option<String> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return None;
        };
        let channel = v["channel"].as_str().unwrap_or("");
        let name = channel.split(':').next().unwrap_or("");
        let now = now_ms();
        let idx = self.cfg.lighter_account_index;

        match name {
            "account_all" => {
                let is_snapshot = v["type"].as_str().unwrap_or("").starts_with("subscribed");
                let Ok(mut st) = self.state.lock() else { return None };
                if let Some(positions) = v["positions"].as_object() {
                    if is_snapshot {
                        for sym in &self.cfg.symbols {
                            st.exchange_pos.insert(sym.clone(), 0.0);
                            st.daily_pnl.set_unrealized(sym, 0.0, now);
                        }
                    }
                    for p in positions.values() {
                        let Some(coin) = p["symbol"].as_str() else { continue };
                        let sym = lighter_coin_to_symbol(coin);
                        if !self.cfg.symbols.contains(&sym) {
                            continue;
                        }
                        let raw_qty = parse_num(&p["position"]).unwrap_or(0.0);
                        let sign = if p["sign"].as_i64().unwrap_or(1) < 0 { -1.0 } else { 1.0 };
                        st.exchange_pos.insert(sym.clone(), raw_qty * sign);
                        if let Some(entry) = parse_num(&p["avg_entry_price"]).filter(|x| *x > 0.0) {
                            st.last_mid.entry(sym.clone()).or_insert(entry);
                        }
                        if let Some(upnl) = parse_num(&p["unrealized_pnl"]) {
                            st.daily_pnl.set_unrealized(&sym, upnl, now);
                        }
                    }
                    st.last_reconcile_at = now;
                }
                if let Some(trades_by_market) = v["trades"].as_object() {
                    for list in trades_by_market.values() {
                        let Some(arr) = list.as_array() else { continue };
                        for t in arr {
                            let tid = t["trade_id"].as_i64().unwrap_or(0);
                            let buy = t["bid_account_id"].as_i64() == Some(idx);
                            let rp = parse_num(if buy { &t["bid_account_pnl"] } else { &t["ask_account_pnl"] })
                                .unwrap_or(0.0);
                            let fresh = if tid > 0 {
                                st.daily_pnl.add_realized_once(tid, rp, now)
                            } else {
                                if rp.abs() > 0.0 {
                                    st.daily_pnl.add_realized(rp, now);
                                }
                                !is_snapshot
                            };
                            if fresh && !is_snapshot {
                                st.fills_count += 1;
                                if let Some(px) = parse_num(&t["price"]).filter(|x| *x > 0.0) {
                                    let sym = t["market_symbol"]
                                        .as_str()
                                        .map(lighter_coin_to_symbol)
                                        .or_else(|| t["market_id"].as_i64().and_then(|id| match id {
                                            0 => Some("ETHUSDT".to_string()),
                                            1 => Some("BTCUSDT".to_string()),
                                            2 => Some("SOLUSDT".to_string()),
                                            _ => None,
                                        }));
                                    if let Some(sym) = sym {
                                        st.last_mid.insert(sym.clone(), px);
                                        st.push_event(&sym, "lighter_ws_fill", &format!("tid={tid} rp={rp:+.2}"));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "account_all_orders" => {
                let Some(orders_by_market) = v["orders"].as_object() else { return None };
                let mut resolved: Vec<LighterOrderEvent> = Vec::new();
                for (mkt_str, list) in orders_by_market {
                    let mkt_id = mkt_str.parse::<i64>().ok();
                    let Some(arr) = list.as_array() else { continue };
                    for o in arr {
                        let cloid = o["client_order_index"]
                            .as_i64()
                            .or_else(|| o["client_order_index"].as_str().and_then(|s| s.parse().ok()))
                            .unwrap_or(0);
                        let sym = o["market_symbol"]
                            .as_str()
                            .map(lighter_coin_to_symbol)
                            .or_else(|| mkt_id.and_then(|id| self.lighter_symbol_for_market_id(id)))
                            .unwrap_or_default();
                        if sym.is_empty() {
                            continue;
                        }
                        let buy = !o["is_ask"].as_bool().unwrap_or(false);
                        let status = o["status"].as_str().unwrap_or("").to_string();
                        let init_sz = parse_num(&o["initial_base_amount"]).unwrap_or(0.0);
                        let rem_sz = parse_num(&o["remaining_base_amount"]).unwrap_or(0.0);
                        resolved.push(LighterOrderEvent {
                            sym,
                            buy,
                            cloid,
                            status,
                            filled_qty: (init_sz - rem_sz).max(0.0),
                        });
                    }
                }
                let Ok(mut st) = self.state.lock() else { return None };
                for ev in resolved {
                    let LighterOrderEvent { sym, buy, cloid, status, filled_qty } = ev;
                    let key = (sym.clone(), buy);
                    let matches_resting = st
                        .resting
                        .get(&key)
                        .and_then(|r| client_order_index_from_id(&r.client_order_id))
                        .is_some_and(|c| c == cloid);
                    if matches!(status.as_str(), "open" | "pending" | "in-progress") {
                        if matches_resting && let Some(r) = st.resting.get_mut(&key) {
                            r.status = OrderStatus::Open;
                            r.filled_qty = filled_qty;
                            r.updated_at = now;
                        }
                    } else {
                        if matches_resting {
                            st.resting.remove(&key);
                        }
                        if status == "canceled-post-only" {
                            st.rejected_post_only += 1;
                            st.push_event(&sym, "lighter_post_only_rejected", &format!("cloid={cloid}"));
                        } else if status == "filled" {
                            st.push_event(&sym, "lighter_order_filled", &format!("cloid={cloid}"));
                        } else if status.starts_with("canceled") {
                            st.push_event(&sym, "lighter_order_closed", &format!("cloid={cloid} ({status})"));
                        }
                    }
                }
            }
            _ => return None,
        }
        self.check_and_trip_daily_loss(now)
    }
}
