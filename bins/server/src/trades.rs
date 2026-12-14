//! The exchanges' public trades: where they come from, how to ask, and how to
//! read one. Two things here listen — the alert watcher for the price, the flow
//! collector for which side was the aggressor — so the wire talk lives in one
//! place and both see the same trade.

use std::collections::HashMap;

use serde_json::{json, Value};
use tradoor_venues::{Kind, Venue};

/// The public streams each venue's trades come on, best first. A venue with
/// more than one is tried in turn: an address that answers but then says
/// nothing is as useless as one that refuses, and which is which moves with the
/// network — the page carries the same lists for the same reason.
pub fn stream_urls(venue: Venue) -> &'static [&'static str] {
    match venue {
        Venue::BinanceSpot => &["wss://stream.binance.com:9443/ws", "wss://data-stream.binance.vision/ws"],
        Venue::BinancePerp => &["wss://fstream.binance.com/market/ws", "wss://fstream.binance.com/ws"],
        Venue::BybitSpot => &["wss://stream.bybit.com/v5/public/spot"],
        Venue::BybitPerp => &["wss://stream.bybit.com/v5/public/linear"],
        Venue::OkxSpot | Venue::OkxPerp => &["wss://ws.okx.com/ws/v5/public"],
        Venue::HyperliquidPerp => &["wss://api.hyperliquid.xyz/ws"],
        Venue::BitgetSpot | Venue::BitgetPerp => &["wss://ws.bitget.com/v2/ws/public"],
        Venue::KrakenSpot => &["wss://ws.kraken.com/v2"],
        Venue::KrakenPerp => &["wss://futures.kraken.com/ws/v1"],
        Venue::LighterPerp => &["wss://mainnet.zklighter.elliot.ai/stream?readonly=true"],
        Venue::GateSpot => &["wss://api.gateio.ws/ws/v4/"],
        Venue::GatePerp => &["wss://fx-ws.gateio.ws/v4/ws/usdt"],
        Venue::AsterSpot => &["wss://sstream.asterdex.com/ws"],
        Venue::AsterPerp => &["wss://fstream.asterdex.com/ws"],
        Venue::HtxSpot => &["wss://api.huobi.pro/ws"],
        Venue::HtxPerp => &["wss://api.hbdm.com/linear-swap-ws"],
        Venue::BitfinexSpot | Venue::BitfinexPerp => &["wss://api-pub.bitfinex.com/ws/2"],
        Venue::DeribitPerp => &["wss://www.deribit.com/ws/api/v2"],
        Venue::CoinbaseSpot => &["wss://ws-feed.exchange.coinbase.com"],
        Venue::BitstampSpot | Venue::BitstampPerp => &["wss://ws.bitstamp.net"],
        Venue::BingxSpot => &["wss://open-api-ws.bingx.com/market"],
        Venue::BingxPerp => &["wss://open-api-swap.bingx.com/swap-market"],
        Venue::BlofinPerp => &["wss://openapi.blofin.com/ws/public"],
        Venue::BitunixPerp => &["wss://fapi.bitunix.com/public/"],
        // An index is worked out here: nothing trades on it.
        Venue::Index => &[],
    }
}

/// Whether a venue calls its markets something other than we do, so the names
/// asked for and the names answered with have to be translated. Binance and
/// Bybit use ours; the rest have their own — `BTC-USDT-SWAP`, `BTC`, `BTC/USD`,
/// `PI_XBTUSD`, or a market number.
pub fn renames(venue: Venue) -> bool {
    !matches!(venue, Venue::BinanceSpot | Venue::BinancePerp | Venue::BybitSpot | Venue::BybitPerp)
}

/// What to send to ask for these markets' trades, in the exchange's own names.
/// Most take one frame for the lot; Hyperliquid takes one subscription each.
pub fn subscribe(venue: Venue, symbols: &[String]) -> Vec<String> {
    match venue {
        Venue::BybitSpot | Venue::BybitPerp => {
            let args: Vec<String> = symbols.iter().map(|s| format!("\"publicTrade.{s}\"")).collect();
            vec![format!("{{\"op\":\"subscribe\",\"args\":[{}]}}", args.join(","))]
        }
        Venue::OkxSpot | Venue::OkxPerp | Venue::BlofinPerp => {
            let args: Vec<String> = symbols.iter().map(|s| format!("{{\"channel\":\"trades\",\"instId\":\"{s}\"}}")).collect();
            vec![format!("{{\"op\":\"subscribe\",\"args\":[{}]}}", args.join(","))]
        }
        Venue::HyperliquidPerp => symbols.iter().map(|s| format!("{{\"method\":\"subscribe\",\"subscription\":{{\"type\":\"trades\",\"coin\":\"{s}\"}}}}")).collect(),
        Venue::BitgetSpot | Venue::BitgetPerp => {
            let inst = if venue.kind() == Kind::Perp { "USDT-FUTURES" } else { "SPOT" };
            let args: Vec<String> = symbols.iter().map(|s| format!("{{\"instType\":\"{inst}\",\"channel\":\"trade\",\"instId\":\"{s}\"}}")).collect();
            vec![format!("{{\"op\":\"subscribe\",\"args\":[{}]}}", args.join(","))]
        }
        Venue::KrakenSpot => vec![format!("{{\"method\":\"subscribe\",\"params\":{{\"channel\":\"trade\",\"symbol\":[{}]}}}}", quoted(symbols))],
        Venue::KrakenPerp => vec![format!("{{\"event\":\"subscribe\",\"feed\":\"trade\",\"product_ids\":[{}]}}", quoted(symbols))],
        // Lighter is asked with a slash and answers with a colon.
        Venue::LighterPerp => symbols.iter().map(|s| format!("{{\"type\":\"subscribe\",\"channel\":\"market_stats/{s}\"}}")).collect(),
        Venue::GateSpot | Venue::GatePerp => {
            let channel = if venue == Venue::GateSpot { "spot.trades" } else { "futures.trades" };
            vec![format!("{{\"time\":{},\"channel\":\"{channel}\",\"event\":\"subscribe\",\"payload\":[{}]}}", tradoor_store::now_ms() / 1000, quoted(symbols))]
        }
        Venue::HtxSpot | Venue::HtxPerp => symbols.iter().map(|s| format!("{{\"sub\":\"market.{s}.trade.detail\",\"id\":\"{s}\"}}")).collect(),
        Venue::BitfinexSpot | Venue::BitfinexPerp => symbols.iter().map(|s| format!("{{\"event\":\"subscribe\",\"channel\":\"trades\",\"symbol\":\"{s}\"}}")).collect(),
        Venue::DeribitPerp => {
            let channels: Vec<String> = symbols.iter().map(|s| format!("\"trades.{s}.100ms\"")).collect();
            vec![format!("{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"public/subscribe\",\"params\":{{\"channels\":[{}]}}}}", channels.join(","))]
        }
        // The heartbeat is what keeps a socket on a quiet product from looking dead.
        Venue::CoinbaseSpot => vec![format!("{{\"type\":\"subscribe\",\"product_ids\":[{}],\"channels\":[\"matches\",\"heartbeat\"]}}", quoted(symbols))],
        Venue::BitstampSpot | Venue::BitstampPerp => symbols.iter().map(|s| format!("{{\"event\":\"bts:subscribe\",\"data\":{{\"channel\":\"live_trades_{s}\"}}}}")).collect(),
        Venue::BingxSpot | Venue::BingxPerp => symbols.iter().map(|s| format!("{{\"id\":\"{s}\",\"reqType\":\"sub\",\"dataType\":\"{s}@trade\"}}")).collect(),
        Venue::BitunixPerp => {
            let args: Vec<String> = symbols.iter().map(|s| format!("{{\"symbol\":\"{s}\",\"ch\":\"trade\"}}")).collect();
            vec![format!("{{\"op\":\"subscribe\",\"args\":[{}]}}", args.join(","))]
        }
        // Binance, and Aster, which speaks as Binance does.
        _ => {
            let params: Vec<String> = symbols.iter().map(|s| format!("\"{}@aggTrade\"", s.to_lowercase())).collect();
            vec![format!("{{\"method\":\"SUBSCRIBE\",\"params\":[{}],\"id\":1}}", params.join(","))]
        }
    }
}

/// What keeps a socket open where the exchange asks for it, or shows it is still
/// answering where a market may say nothing for minutes. Binance does not need it.
pub fn ping(venue: Venue) -> Option<String> {
    let word = match venue {
        Venue::BybitSpot | Venue::BybitPerp => "{\"op\":\"ping\"}",
        // OKX, Bitget and BloFin want the bare word, and close a socket that says
        // nothing for thirty seconds.
        Venue::OkxSpot | Venue::OkxPerp | Venue::BitgetSpot | Venue::BitgetPerp | Venue::BlofinPerp => "ping",
        Venue::HyperliquidPerp | Venue::KrakenSpot => "{\"method\":\"ping\"}",
        Venue::KrakenPerp => "{\"event\":\"ping\"}",
        // Gate leaves a ping without the time unanswered.
        Venue::GateSpot => return Some(format!("{{\"time\":{},\"channel\":\"spot.ping\"}}", tradoor_store::now_ms() / 1000)),
        Venue::GatePerp => return Some(format!("{{\"time\":{},\"channel\":\"futures.ping\"}}", tradoor_store::now_ms() / 1000)),
        Venue::AsterSpot | Venue::AsterPerp => "{\"method\":\"LIST_SUBSCRIPTIONS\",\"id\":0}",
        Venue::DeribitPerp => "{\"jsonrpc\":\"2.0\",\"id\":0,\"method\":\"public/test\"}",
        // Bitunix closes a socket that says nothing for a minute; any number is answered.
        Venue::BitunixPerp => "{\"op\":\"ping\",\"ping\":1}",
        Venue::BitstampSpot | Venue::BitstampPerp => "{\"event\":\"bts:heartbeat\"}",
        // BingX's perpetuals close a socket that sends no Pong for half a minute;
        // one unasked every fifteen seconds is taken, as is the answer to each Ping.
        Venue::BingxPerp => "Pong",
        _ => return None,
    };
    Some(word.to_string())
}

/// Whether a venue's frames arrive gzipped, as binary.
pub fn gzipped(venue: Venue) -> bool {
    matches!(venue, Venue::HtxSpot | Venue::HtxPerp | Venue::BingxSpot | Venue::BingxPerp)
}

/// The answer to a frame of the exchange's own. HTX pings, and closes a socket
/// that does not answer; BingX's perpetuals say `Ping`, its spot a ping with the time.
pub fn reply(venue: Venue, text: &str) -> Option<String> {
    if venue == Venue::BingxPerp && text == "Ping" {
        return Some("Pong".to_string());
    }
    if !gzipped(venue) || !text.starts_with("{\"ping\"") {
        return None;
    }
    let frame: Value = serde_json::from_str(text).ok()?;
    if venue == Venue::BingxSpot {
        return Some(json!({ "pong": frame.get("ping")?, "time": frame.get("time")? }).to_string());
    }
    Some(json!({ "pong": frame.get("ping")? }).to_string())
}

/// Markets one socket can follow: Bitfinex allows 25 channels on a connection,
/// and the rest of a longer list would simply be refused.
pub fn most_symbols(venue: Venue) -> usize {
    if matches!(venue, Venue::BitfinexSpot | Venue::BitfinexPerp) { 25 } else { usize::MAX }
}

/// Bitfinex numbers a subscription when it answers, and sends only that number
/// after, so this keeps which is which and puts the name back. Every trade comes
/// twice, `te` and then `tu`, and the last few on subscribing; only `te` passes,
/// so a price is heard once and an old one not at all.
#[derive(Default)]
pub struct Channels(HashMap<i64, String>);

impl Channels {
    pub fn named(&mut self, venue: Venue, text: String) -> String {
        if !matches!(venue, Venue::BitfinexSpot | Venue::BitfinexPerp) {
            return text;
        }
        let Ok(frame) = serde_json::from_str::<Value>(&text) else { return text };
        if frame["event"] == "subscribed" {
            if let (Some(id), Some(symbol)) = (frame["chanId"].as_i64(), frame["symbol"].as_str()) {
                self.0.insert(id, symbol.to_string());
            }
        } else if frame[1] == "te" {
            if let Some(symbol) = frame[0].as_i64().and_then(|id| self.0.get(&id)) {
                return json!({ "symbol": symbol, "trade": frame[2] }).to_string();
            }
        }
        String::new()
    }
}

fn quoted(symbols: &[String]) -> String {
    symbols.iter().map(|s| format!("\"{s}\"")).collect::<Vec<_>>().join(",")
}

/// Exchange-provided aggressor order/tx identifier when a venue splits one
/// aggressive market order across multiple passive fill messages (Coinbase
/// `taker_order_id`, Bybit `seq`, Hyperliquid non-zero `hash`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderKey<'a> {
    Str(&'a str),
    Int(i64),
}

impl OrderKey<'_> {
    pub fn into_owned_string(self) -> String {
        match self {
            OrderKey::Str(s) => s.to_string(),
            OrderKey::Int(n) => n.to_string(),
        }
    }
}

/// Reject empty strings and Hyperliquid's all-zero system/vault hash (`0x000…000`).
fn non_zero_hash(raw: Option<&str>) -> Option<&str> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let hex = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if hex.is_empty() || hex.bytes().all(|b| b == b'0') {
        return None;
    }
    Some(s)
}

fn bybit_seq_key(v: &Value) -> Option<OrderKey<'_>> {
    if let Some(n) = v.as_i64().filter(|&n| n > 0) {
        return Some(OrderKey::Int(n));
    }
    let s = v.as_str()?.trim();
    (!s.is_empty() && s != "0").then_some(OrderKey::Str(s))
}

/// One trade as both readers need it: what it cost, how much, and whether the
/// aggressor was buying — the taker's side, which is what flow counts.
/// Venues that publish trade participants (currently Hyperliquid) also attach
/// `taker` and `maker` wallet addresses borrowed from the JSON frame, and
/// multi-fill venues attach `order_key` for exact order reconstruction.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Print<'a> {
    pub symbol: &'a str,
    pub price: f64,
    pub qty: f64,
    pub buy: bool,
    pub at: i64,
    pub taker: Option<&'a str>,
    pub maker: Option<&'a str>,
    pub order_key: Option<OrderKey<'a>>,
}

fn plain_print<'a>(symbol: &'a str, price: f64, qty: f64, buy: bool, at: i64) -> Print<'a> {
    Print { symbol, price, qty, buy, at, taker: None, maker: None, order_key: None }
}

/// A time an exchange writes as a string of milliseconds, which Gate takes to six decimals.
fn millis(v: &Value) -> i64 {
    v.as_str().and_then(|t| t.parse::<f64>().ok()).map(|t| t as i64).or_else(|| v.as_i64()).unwrap_or_default()
}

/// Parse an ISO-8601 UTC timestamp with optional fractional seconds
/// (`2026-11-05T15:54:35.753678Z` or `2026-09-25T08:10:49.1Z`) into epoch ms.
pub fn parse_iso_ms(s: &str) -> i64 {
    let trimmed = s.strip_suffix('Z').unwrap_or(s);
    let (base, frac) = match trimmed.split_once('.') {
        Some((b, f)) => (b, Some(f)),
        None => (trimmed, None),
    };
    let Some(secs_ms) = tradoor_core::time::parse_iso(base) else { return 0 };
    let extra = frac.map_or(0, |f| {
        let mut ms = 0i64;
        let mut scale = 100i64;
        for b in f.bytes().take(3) {
            if !b.is_ascii_digit() {
                break;
            }
            ms += i64::from(b - b'0') * scale;
            scale /= 10;
        }
        ms
    });
    secs_ms + extra
}

/// Whether a Deribit perpetual instrument is inverse (USD-denominated `amount`,
/// e.g. `BTC-PERPETUAL`, `ETH-PERPETUAL`) vs linear coin-quoted (`SOL_USDC-PERPETUAL`,
/// `BTC_USDC-PERPETUAL`).
fn deribit_is_inverse(symbol: &str) -> bool {
    let upper = symbol.to_ascii_uppercase();
    if upper.contains("_USDC") || upper.contains("_USDT") || upper.ends_with("USDC") || upper.ends_with("USDT") {
        return false;
    }
    !upper.contains('_')
}

/// Normalize raw trade `qty` into base coins for notional USD calculation.
/// Fails closed (`None`) on contract-quoted venues when the contract multiplier is absent.
pub fn normalized_coins(venue: Venue, symbol: &str, price: f64, qty: f64, contract: Option<f64>) -> Option<f64> {
    if !(price.is_finite() && price > 0.0 && qty.is_finite() && qty > 0.0) {
        return None;
    }
    match venue {
        Venue::OkxPerp | Venue::GatePerp | Venue::BlofinPerp => {
            let c = contract.filter(|c| c.is_finite() && *c > 0.0)?;
            Some(qty * c)
        }
        Venue::DeribitPerp => {
            if deribit_is_inverse(symbol) {
                Some(qty / price)
            } else {
                Some(qty)
            }
        }
        _ => Some(qty),
    }
}

/// Whether `venue` reports trade sizes in contracts and requires a multiplier before computing USD.
pub fn needs_contract_size(venue: Venue) -> bool {
    matches!(venue, Venue::OkxPerp | Venue::GatePerp | Venue::BlofinPerp)
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        _ => v.as_f64(),
    }
    .filter(|p: &f64| p.is_finite() && *p > 0.0)
}

/// The trades in one frame. Anything else — a subscription answer, a heartbeat
/// — carries no trade and is skipped. The frame is parsed into `into` so the
/// borrowed symbols stay alive as long as the caller needs them.
pub fn read_prints<'a>(venue: Venue, frame: &'a Value, into: &mut Vec<Print<'a>>) {
    into.clear();
    match venue {
        Venue::OkxSpot | Venue::OkxPerp => {
            if frame["arg"]["channel"] != "trades" {
                return;
            }
            let Some(rows) = frame["data"].as_array() else { return };
            for r in rows {
                let (Some(symbol), Some(price), Some(qty)) = (r["instId"].as_str(), num(&r["px"]), num(&r["sz"])) else { continue };
                into.push(plain_print(symbol, price, qty, r["side"] == "buy", millis(&r["ts"])));
            }
        }
        // OKX's frames, with BloFin's names: sizes are contracts, as OKX's swaps' are.
        // A trade's own time is to the second; the frame's, to the millisecond.
        Venue::BitunixPerp => {
            if frame["ch"] != "trade" {
                return;
            }
            let (Some(symbol), Some(rows)) = (frame["symbol"].as_str(), frame["data"].as_array()) else { return };
            for r in rows {
                let (Some(price), Some(qty)) = (num(&r["p"]), num(&r["v"])) else { continue };
                into.push(plain_print(symbol, price, qty, r["s"] == "buy", millis(&frame["ts"])));
            }
        }
        Venue::BlofinPerp => {
            if frame["arg"]["channel"] != "trades" {
                return;
            }
            let Some(rows) = frame["data"].as_array() else { return };
            for r in rows {
                let (Some(symbol), Some(price), Some(qty)) = (r["instId"].as_str(), num(&r["price"]), num(&r["size"])) else { continue };
                into.push(plain_print(symbol, price, qty, r["side"] == "buy", millis(&r["ts"])));
            }
        }
        Venue::HyperliquidPerp => {
            if frame["channel"] != "trades" {
                return;
            }
            let Some(rows) = frame["data"].as_array() else { return };
            for r in rows {
                let (Some(symbol), Some(price), Some(qty)) = (r["coin"].as_str(), num(&r["px"]), num(&r["sz"])) else { continue };
                // `B` is the aggressor buying, `A` taking the ask away.
                // `users` is `[buyer, seller]`, so taker/maker flips with `buy`.
                let buy = r["side"] == "B";
                let users = r["users"].as_array();
                let buyer = users.and_then(|u| u.first()).and_then(Value::as_str).filter(|s| !s.is_empty());
                let seller = users.and_then(|u| u.get(1)).and_then(Value::as_str).filter(|s| !s.is_empty());
                let (taker, maker) = if buy { (buyer, seller) } else { (seller, buyer) };
                into.push(Print {
                    symbol,
                    price,
                    qty,
                    buy,
                    at: r["time"].as_i64().unwrap_or_default(),
                    taker,
                    maker,
                    order_key: non_zero_hash(r["hash"].as_str()).map(OrderKey::Str),
                });
            }
        }
        Venue::BitgetSpot | Venue::BitgetPerp => {
            if frame["arg"]["channel"] != "trade" {
                return;
            }
            let (Some(symbol), Some(rows)) = (frame["arg"]["instId"].as_str(), frame["data"].as_array()) else { return };
            for r in rows {
                let (Some(price), Some(qty)) = (num(&r["price"]), num(&r["size"])) else { continue };
                into.push(plain_print(symbol, price, qty, r["side"] == "buy", millis(&r["ts"])));
            }
        }
        Venue::KrakenSpot => {
            if frame["channel"] != "trade" {
                return;
            }
            let Some(rows) = frame["data"].as_array() else { return };
            for r in rows {
                let (Some(symbol), Some(price), Some(qty)) = (r["symbol"].as_str(), num(&r["price"]), num(&r["qty"])) else { continue };
                let at = r["timestamp"].as_str().map(parse_iso_ms).unwrap_or_default();
                into.push(plain_print(symbol, price, qty, r["side"] == "buy", at));
            }
        }
        Venue::KrakenPerp => {
            // One trade a frame, or a snapshot of the last few on subscribing.
            let rows: Vec<&Value> = match frame["feed"].as_str() {
                Some("trade") => vec![frame],
                Some("trade_snapshot") => frame["trades"].as_array().map(|r| r.iter().collect()).unwrap_or_default(),
                _ => return,
            };
            for r in rows {
                let (Some(symbol), Some(price), Some(qty)) = (r["product_id"].as_str().or_else(|| frame["product_id"].as_str()), num(&r["price"]), num(&r["qty"])) else { continue };
                into.push(plain_print(symbol, price, qty, r["side"] == "buy", r["time"].as_i64().unwrap_or_default()));
            }
        }
        Venue::LighterPerp => {
            // Lighter streams the market rather than each trade: the last price
            // is there, which is what an alert reads; flow is not followed here.
            let Some(market) = frame["channel"].as_str().and_then(|c| c.strip_prefix("market_stats:")) else { return };
            let Some(price) = num(&frame["market_stats"]["last_trade_price"]) else { return };
            into.push(plain_print(market, price, 0.0, false, 0));
        }
        Venue::GateSpot => {
            let r = &frame["result"];
            if frame["channel"] != "spot.trades" || frame["event"] != "update" {
                return;
            }
            let (Some(symbol), Some(price), Some(qty)) = (r["currency_pair"].as_str(), num(&r["price"]), num(&r["amount"])) else { return };
            into.push(plain_print(symbol, price, qty, r["side"] == "buy", millis(&r["create_time_ms"])));
        }
        Venue::GatePerp => {
            if frame["channel"] != "futures.trades" || frame["event"] != "update" {
                return;
            }
            let Some(rows) = frame["result"].as_array() else { return };
            for r in rows {
                let (Some(symbol), Some(price), Some(size)) = (r["contract"].as_str(), num(&r["price"]), r["size"].as_f64()) else { continue };
                // In contracts; a negative size is a sale. It is the price that is read here.
                into.push(plain_print(symbol, price, size.abs(), size > 0.0, millis(&r["create_time_ms"])));
            }
        }
        // A perpetual's trades come as a list, a spot pair's one at a time; `m` is a sale.
        Venue::BingxSpot | Venue::BingxPerp => {
            if !frame["dataType"].as_str().is_some_and(|t| t.ends_with("@trade")) {
                return;
            }
            let data = &frame["data"];
            for r in data.as_array().map_or_else(|| std::slice::from_ref(data), Vec::as_slice) {
                let (Some(symbol), Some(price), Some(qty)) = (r["s"].as_str(), num(&r["p"]), num(&r["q"])) else { continue };
                into.push(plain_print(symbol, price, qty, r["m"] != true, millis(&r["T"])));
            }
        }
        Venue::HtxSpot | Venue::HtxPerp => {
            let Some(symbol) = frame["ch"].as_str().and_then(|c| c.strip_prefix("market.")).and_then(|c| c.strip_suffix(".trade.detail")) else { return };
            let Some(rows) = frame["tick"]["data"].as_array() else { return };
            for r in rows {
                // HTX perp `amount` is in contracts while `quantity` is in base coins; fail closed when `quantity` is absent.
                let qty = if venue == Venue::HtxPerp { num(&r["quantity"]) } else { num(&r["amount"]) };
                let (Some(price), Some(qty)) = (num(&r["price"]), qty) else { continue };
                into.push(plain_print(symbol, price, qty, r["direction"] == "buy", millis(&r["ts"])));
            }
        }
        // As `Channels` leaves it: `[id, time, amount, price]`, a negative amount a sale.
        Venue::BitfinexSpot | Venue::BitfinexPerp => {
            let t = &frame["trade"];
            let (Some(symbol), Some(price), Some(amount)) = (frame["symbol"].as_str(), num(&t[3]), t[2].as_f64()) else { return };
            into.push(plain_print(symbol, price, amount.abs(), amount > 0.0, millis(&t[1])));
        }
        Venue::DeribitPerp => {
            if !frame["params"]["channel"].as_str().is_some_and(|c| c.starts_with("trades.")) {
                return;
            }
            let Some(rows) = frame["params"]["data"].as_array() else { return };
            for r in rows {
                let (Some(symbol), Some(price), Some(qty)) = (r["instrument_name"].as_str(), num(&r["price"]), num(&r["amount"])) else { continue };
                into.push(plain_print(symbol, price, qty, r["direction"] == "buy", millis(&r["timestamp"])));
            }
        }
        Venue::CoinbaseSpot => {
            if frame["type"] != "match" {
                return;
            }
            let (Some(symbol), Some(price), Some(qty)) = (frame["product_id"].as_str(), num(&frame["price"]), num(&frame["size"])) else { return };
            let at = frame["time"].as_str().map(parse_iso_ms).unwrap_or_default();
            // `side` is the maker's, so the taker bought when it is a sell.
            let mut p = plain_print(symbol, price, qty, frame["side"] == "sell", at);
            p.order_key = frame["taker_order_id"].as_str().map(str::trim).filter(|s| !s.is_empty()).map(OrderKey::Str);
            into.push(p);
        }
        Venue::BitstampSpot | Venue::BitstampPerp => {
            if frame["event"] != "trade" {
                return;
            }
            let Some(symbol) = frame["channel"].as_str().and_then(|c| c.strip_prefix("live_trades_")) else { return };
            let d = &frame["data"];
            let (Some(price), Some(qty)) = (num(&d["price"]), num(&d["amount"])) else { return };
            // `type` 0 is a buy. Spot's `timestamp` is in seconds and a perpetual's in milliseconds.
            into.push(plain_print(symbol, price, qty, d["type"] == 0, millis(&d["microtimestamp"]) / 1000));
        }
        Venue::BybitSpot | Venue::BybitPerp => {
            if !frame["topic"].as_str().is_some_and(|t| t.starts_with("publicTrade.")) {
                return;
            }
            let Some(rows) = frame["data"].as_array() else { return };
            for r in rows {
                let (Some(symbol), Some(price), Some(qty)) = (r["s"].as_str(), num(&r["p"]), num(&r["v"])) else { continue };
                let mut p = plain_print(symbol, price, qty, r["S"] == "Buy", r["T"].as_i64().unwrap_or_default());
                p.order_key = bybit_seq_key(&r["seq"]);
                into.push(p);
            }
        }
        _ => {
            if frame["e"] != "aggTrade" {
                return;
            }
            let (Some(symbol), Some(price), Some(qty)) = (frame["s"].as_str(), num(&frame["p"]), num(&frame["q"])) else { return };
            // `m` is whether the BUYER was the maker, so the taker bought when it is false.
            into.push(plain_print(symbol, price, qty, frame["m"] == false, frame["T"].as_i64().unwrap_or_default()));
        }
    }
}

/// The trades in one frame, allocated — for a caller with no buffer to lend.
pub fn prints(venue: Venue, text: &str) -> Vec<(String, f64, f64, bool)> {
    timed_prints(venue, text).into_iter().map(|(symbol, price, qty, buy, _)| (symbol, price, qty, buy)).collect()
}

/// The same with each trade's time, 0 where the frame's is not read.
pub fn timed_prints(venue: Venue, text: &str) -> Vec<(String, f64, f64, bool, i64)> {
    let Ok(frame) = serde_json::from_str::<Value>(text) else { return Vec::new() };
    let mut buffer = Vec::new();
    read_prints(venue, &frame, &mut buffer);
    buffer.iter().map(|p| (p.symbol.to_string(), p.price, p.qty, p.buy, p.at)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trade_says_its_size_and_which_side_took_it() {
        let binance = r#"{"e":"aggTrade","E":1,"s":"BTCUSDT","p":"84250.10","q":"0.5","m":false,"T":7}"#;
        assert_eq!(prints(Venue::BinancePerp, binance), [("BTCUSDT".to_string(), 84_250.10, 0.5, true)], "the buyer took it");
        let sold = binance.replace("\"m\":false", "\"m\":true");
        assert_eq!(prints(Venue::BinancePerp, &sold)[0].3, false, "the buyer made it, so the seller took it");
        assert!(prints(Venue::BinancePerp, r#"{"result":null,"id":1}"#).is_empty());

        let bybit = r#"{"topic":"publicTrade.BTCUSDT","data":[{"s":"BTCUSDT","p":"84251.5","v":"0.2","S":"Buy","T":9},{"s":"BTCUSDT","p":"84252","v":"0.1","S":"Sell","T":9}]}"#;
        let read = prints(Venue::BybitSpot, bybit);
        assert_eq!(read.len(), 2);
        assert_eq!((read[0].2, read[0].3), (0.2, true));
        assert_eq!((read[1].2, read[1].3), (0.1, false));
        assert!(prints(Venue::BybitSpot, r#"{"success":true}"#).is_empty());
    }

    #[test]
    fn a_trade_carries_its_price_and_size() {
        let frame: Value = serde_json::from_str(r#"{"e":"aggTrade","s":"BTCUSDT","p":"80000","q":"0.25","m":false}"#).unwrap();
        let mut into = Vec::new();
        read_prints(Venue::BinancePerp, &frame, &mut into);
        assert_eq!((into[0].price, into[0].qty, into[0].buy), (80_000.0, 0.25, true));
    }

    #[test]
    fn okx_and_hyperliquid_are_read_in_their_own_names() {
        let okx = r#"{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","px":"84100.5","sz":"3","side":"buy","ts":"1790000000000"}]}"#;
        assert_eq!(prints(Venue::OkxPerp, okx), [("BTC-USDT-SWAP".to_string(), 84_100.5, 3.0, true)]);
        assert_eq!(prints(Venue::OkxPerp, &okx.replace("\"side\":\"buy\"", "\"side\":\"sell\""))[0].3, false);
        assert!(prints(Venue::OkxPerp, r#"{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT-SWAP"}}"#).is_empty());
        assert!(prints(Venue::OkxPerp, "pong").is_empty(), "the answer to a ping is not a trade");

        let hl = r#"{"channel":"trades","data":[{"coin":"BTC","side":"B","px":"84120.0","sz":"0.5","time":1790000000000},{"coin":"BTC","side":"A","px":"84119.0","sz":"0.1","time":1790000000001}]}"#;
        let read = prints(Venue::HyperliquidPerp, hl);
        assert_eq!(read.len(), 2);
        assert_eq!((read[0].0.as_str(), read[0].3), ("BTC", true), "B is the aggressor buying");
        assert_eq!(read[1].3, false);
        assert!(prints(Venue::HyperliquidPerp, r#"{"channel":"subscriptionResponse","data":{}}"#).is_empty());
    }

    #[test]
    fn the_smaller_exchanges_are_read_too() {
        let bitget = r#"{"action":"snapshot","arg":{"instType":"USDT-FUTURES","channel":"trade","instId":"BTCUSDT"},"data":[{"ts":"1790000000000","price":"84100","size":"0.3","side":"buy"}]}"#;
        assert_eq!(prints(Venue::BitgetPerp, bitget), [("BTCUSDT".to_string(), 84_100.0, 0.3, true)]);
        assert!(prints(Venue::BitgetPerp, r#"{"event":"subscribe","arg":{"channel":"trade"}}"#).is_empty());

        let kraken = r#"{"channel":"trade","data":[{"symbol":"BTC/USD","side":"sell","price":84090.1,"qty":0.02,"timestamp":"2026-09-25T08:10:49.1Z"}]}"#;
        let read = prints(Venue::KrakenSpot, kraken);
        assert_eq!((read[0].0.as_str(), read[0].1, read[0].3), ("BTC/USD", 84_090.1, false));

        let futures = r#"{"feed":"trade","product_id":"PI_XBTUSD","side":"buy","price":84080.0,"qty":100,"time":1790000000000}"#;
        assert_eq!(prints(Venue::KrakenPerp, futures), [("PI_XBTUSD".to_string(), 84_080.0, 100.0, true)]);
        let snapshot = r#"{"feed":"trade_snapshot","product_id":"PI_XBTUSD","trades":[{"price":84070.0,"qty":5,"side":"sell","time":1}]}"#;
        assert_eq!(prints(Venue::KrakenPerp, snapshot).len(), 1, "the trades it opens with are trades too");
        assert!(prints(Venue::KrakenPerp, r#"{"feed":"heartbeat","time":1}"#).is_empty());

        // Lighter gives the market, not each trade: the last price is the alert's.
        let lighter = r#"{"type":"update/market_stats","channel":"market_stats:1","market_stats":{"last_trade_price":"84050.5"}}"#;
        let read = prints(Venue::LighterPerp, lighter);
        assert_eq!((read[0].0.as_str(), read[0].1), ("1", 84_050.5));
        assert!(prints(Venue::LighterPerp, r#"{"type":"connected"}"#).is_empty());
    }

    #[test]
    fn each_exchange_is_asked_in_its_own_words() {
        let symbols = ["BTCUSDT".to_string(), "ETHUSDT".to_string()];
        assert_eq!(subscribe(Venue::BinanceSpot, &symbols), [r#"{"method":"SUBSCRIBE","params":["btcusdt@aggTrade","ethusdt@aggTrade"],"id":1}"#]);
        assert_eq!(subscribe(Venue::BybitPerp, &symbols), [r#"{"op":"subscribe","args":["publicTrade.BTCUSDT","publicTrade.ETHUSDT"]}"#]);
        let okx = ["BTC-USDT-SWAP".to_string()];
        assert_eq!(subscribe(Venue::OkxPerp, &okx), [r#"{"op":"subscribe","args":[{"channel":"trades","instId":"BTC-USDT-SWAP"}]}"#]);
        let coins = ["BTC".to_string(), "kPEPE".to_string()];
        assert_eq!(
            subscribe(Venue::HyperliquidPerp, &coins),
            [r#"{"method":"subscribe","subscription":{"type":"trades","coin":"BTC"}}"#, r#"{"method":"subscribe","subscription":{"type":"trades","coin":"kPEPE"}}"#],
            "Hyperliquid takes one subscription at a time"
        );

        assert_eq!(subscribe(Venue::KrakenSpot, &["BTC/USD".to_string()]), [r#"{"method":"subscribe","params":{"channel":"trade","symbol":["BTC/USD"]}}"#]);
        assert_eq!(subscribe(Venue::KrakenPerp, &["PI_XBTUSD".to_string()]), [r#"{"event":"subscribe","feed":"trade","product_ids":["PI_XBTUSD"]}"#]);
        assert_eq!(subscribe(Venue::BitgetSpot, &["BTCUSDT".to_string()]), [r#"{"op":"subscribe","args":[{"instType":"SPOT","channel":"trade","instId":"BTCUSDT"}]}"#]);
        assert!(subscribe(Venue::BitgetPerp, &["BTCUSDT".to_string()])[0].contains("USDT-FUTURES"), "a perpetual is another instrument type there");
        assert_eq!(subscribe(Venue::LighterPerp, &["1".to_string()]), [r#"{"type":"subscribe","channel":"market_stats/1"}"#], "asked with a slash, answered with a colon");
        assert!(stream_urls(Venue::BinancePerp).len() > 1, "an address that goes quiet is retried on the next one");
        assert!(ping(Venue::BybitSpot).is_some() && ping(Venue::BinanceSpot).is_none());
        assert_eq!(ping(Venue::OkxPerp).as_deref(), Some("ping"), "OKX wants the bare word");
        assert!(renames(Venue::OkxPerp) && renames(Venue::HyperliquidPerp) && !renames(Venue::BinancePerp));
    }

    // Captured 2026-11-05, trimmed.
    #[test]
    fn gate_says_a_sale_two_ways() {
        let spot = r#"{"time":1793894074,"channel":"spot.trades","event":"update","result":{"id":227221453,"create_time_ms":"1793894074848.662000","side":"sell","currency_pair":"BTC_USDT","amount":"0.380575","price":"75588.6"}}"#;
        assert_eq!(timed_prints(Venue::GateSpot, spot), [("BTC_USDT".to_string(), 75_588.6, 0.380575, false, 1_793_894_074_848)]);
        let perp = r#"{"time":1793894074,"channel":"futures.trades","event":"update","result":[{"id":869573784,"size":6881,"create_time_ms":1793893971399,"price":"75651.6","contract":"BTC_USDT"},{"id":869573785,"size":-20,"create_time_ms":1793893971400,"price":"75651.5","contract":"BTC_USDT"}]}"#;
        let read = prints(Venue::GatePerp, perp);
        assert_eq!((read[0].2, read[0].3), (6881.0, true));
        assert_eq!((read[1].2, read[1].3), (20.0, false), "a negative size is a sale");
        assert!(prints(Venue::GateSpot, r#"{"channel":"spot.trades","event":"subscribe","result":{"status":"success"}}"#).is_empty());
        assert!(prints(Venue::GatePerp, r#"{"channel":"futures.pong","event":"","result":null}"#).is_empty());
        let ask = subscribe(Venue::GatePerp, &["BTC_USDT".to_string()]);
        assert!(ask[0].contains(r#""channel":"futures.trades","event":"subscribe","payload":["BTC_USDT"]"#), "{ask:?}");
        assert!(ping(Venue::GateSpot).unwrap().contains("\"time\":17"), "a ping without the time goes unanswered");
    }

    #[test]
    fn htx_is_answered_and_read_by_its_channel() {
        let spot = r#"{"ch":"market.btcusdt.trade.detail","ts":1,"tick":{"id":9,"ts":1,"data":[{"id":1,"ts":1793894074053,"tradeId":103668665080,"amount":6.75E-4,"price":75595.79,"direction":"buy"}]}}"#;
        assert_eq!(timed_prints(Venue::HtxSpot, spot), [("btcusdt".to_string(), 75_595.79, 6.75e-4, true, 1_793_894_074_053)]);
        let perp = r#"{"ch":"market.BTC-USDT.trade.detail","ts":1,"tick":{"id":9,"ts":1,"data":[{"amount":132,"quantity":0.132,"ts":1,"id":1,"price":75578.5,"direction":"sell"}]}}"#;
        assert_eq!(prints(Venue::HtxPerp, perp), [("BTC-USDT".to_string(), 75_578.5, 0.132, false)], "HTX perp reads coin quantity");
        let perp_missing_qty = r#"{"ch":"market.BTC-USDT.trade.detail","ts":1,"tick":{"id":9,"ts":1,"data":[{"amount":132,"ts":1,"id":1,"price":75578.5,"direction":"sell"}]}}"#;
        assert!(prints(Venue::HtxPerp, perp_missing_qty).is_empty(), "HTX perp fails closed when coin quantity is missing instead of falling back to contracts");
        assert!(prints(Venue::HtxPerp, r#"{"ch":"market.BTC-USDT.depth.step0","tick":{"bids":[]}}"#).is_empty());
        assert_eq!(reply(Venue::HtxPerp, r#"{"ping":1793894075239}"#).as_deref(), Some(r#"{"pong":1793894075239}"#));
        assert_eq!(reply(Venue::HtxPerp, r#"{"id":"a","status":"ok"}"#), None);
        assert_eq!(reply(Venue::BinancePerp, r#"{"ping":1}"#), None);
        assert_eq!(subscribe(Venue::HtxSpot, &["btcusdt".to_string()]), [r#"{"sub":"market.btcusdt.trade.detail","id":"btcusdt"}"#]);
        assert!(gzipped(Venue::HtxSpot) && !gzipped(Venue::GateSpot));
    }

    // Captured 2026-11-18.
    #[test]
    fn bingx_trades_and_pings() {
        let perp = r#"{"code":0,"dataType":"BTC-USDT@trade","data":[{"t":"763380908","q":"0.0008","p":"64053.8","T":1795006913084,"m":true,"s":"BTC-USDT"}]}"#;
        assert_eq!(timed_prints(Venue::BingxPerp, perp), [("BTC-USDT".to_string(), 64_053.8, 0.0008, false, 1_795_006_913_084)]);
        let spot = r#"{"code":0,"data":{"E":1795007347321,"T":1795007347307,"e":"trade","m":false,"p":"64047.03","q":"0.109742","s":"BTC-USDT","t":"248479918"},"dataType":"BTC-USDT@trade","success":true}"#;
        assert_eq!(timed_prints(Venue::BingxSpot, spot), [("BTC-USDT".to_string(), 64_047.03, 0.109742, true, 1_795_007_347_307)]);
        assert!(prints(Venue::BingxPerp, r#"{"code":0,"dataType":"BTC-USDT@depth20@500ms","data":{"bids":[]}}"#).is_empty());
        assert_eq!(reply(Venue::BingxPerp, "Ping").as_deref(), Some("Pong"));
        assert_eq!(reply(Venue::BingxSpot, r#"{"ping":"21cdde74","time":"2026-11-18T21:09:56.293+0800"}"#).as_deref(), Some(r#"{"pong":"21cdde74","time":"2026-11-18T21:09:56.293+0800"}"#));
        assert_eq!(subscribe(Venue::BingxPerp, &["BTC-USDT".to_string()]), [r#"{"id":"BTC-USDT","reqType":"sub","dataType":"BTC-USDT@trade"}"#]);
        assert!(gzipped(Venue::BingxSpot) && gzipped(Venue::BingxPerp));
    }

    // Captured 2026-11-27.
    // Captured 2026-12-02.
    #[test]
    fn bitunix_trades_and_pings() {
        let frame = r#"{"ch":"trade","symbol":"BTCUSDT","ts":1796219858159,"data":[{"t":"2026-12-02T13:57:37Z","p":"59855","v":"0.0073","s":"sell"},{"t":"2026-12-02T13:57:37Z","p":"59855.1","v":"0.0375","s":"buy"}]}"#;
        assert_eq!(timed_prints(Venue::BitunixPerp, frame), [("BTCUSDT".to_string(), 59_855.0, 0.0073, false, 1_796_219_858_159), ("BTCUSDT".to_string(), 59_855.1, 0.0375, true, 1_796_219_858_159)]);
        assert!(prints(Venue::BitunixPerp, r#"{"op":"ping","ts":1796220063015,"pong":1796220063,"ping":1}"#).is_empty());
        assert_eq!(subscribe(Venue::BitunixPerp, &["BTCUSDT".to_string()]), [r#"{"op":"subscribe","args":[{"symbol":"BTCUSDT","ch":"trade"}]}"#]);
        assert_eq!(ping(Venue::BitunixPerp).as_deref(), Some(r#"{"op":"ping","ping":1}"#));
    }

    #[test]
    fn blofin_trades_and_pings() {
        let frame = r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"51792032918","price":"60493.5","size":"7","side":"buy","ts":"1795714410337"}]}"#;
        assert_eq!(timed_prints(Venue::BlofinPerp, frame), [("BTC-USDT".to_string(), 60_493.5, 7.0, true, 1_795_714_410_337)]);
        assert!(prints(Venue::BlofinPerp, r#"{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT"}}"#).is_empty());
        assert!(prints(Venue::BlofinPerp, "pong").is_empty());
        assert_eq!(subscribe(Venue::BlofinPerp, &["BTC-USDT".to_string()]), [r#"{"op":"subscribe","args":[{"channel":"trades","instId":"BTC-USDT"}]}"#]);
        assert_eq!(ping(Venue::BlofinPerp).as_deref(), Some("ping"));
    }

    #[test]
    fn bitfinex_gets_its_names_back_and_each_trade_once() {
        let mut channels = Channels::default();
        let venue = Venue::BitfinexSpot;
        assert_eq!(channels.named(venue, r#"{"event":"subscribed","channel":"trades","chanId":118,"symbol":"tBTCUSD","pair":"BTCUSD"}"#.to_string()), "");
        assert_eq!(channels.named(venue, "[118,[[2006727740,1793894074662,0.1,70000]]]".to_string()), "", "the last few on subscribing are old");
        assert_eq!(channels.named(venue, "[118,\"hb\"]".to_string()), "");
        assert_eq!(channels.named(venue, "[118,\"tu\",[2006727741,1793894076402,0.03,75620]]".to_string()), "", "the second telling of a trade");
        assert_eq!(channels.named(venue, "[999,\"te\",[1,2,3,4]]".to_string()), "", "a channel never named");
        let trade = channels.named(venue, "[118,\"te\",[2006727741,1793894076402,-0.03,75620]]".to_string());
        assert_eq!(timed_prints(venue, &trade), [("tBTCUSD".to_string(), 75_620.0, 0.03, false, 1_793_894_076_402)]);
        assert_eq!(channels.named(Venue::OkxSpot, "pong".to_string()), "pong", "everyone else passes through");
        assert_eq!(most_symbols(venue), 25);
    }

    #[test]
    fn deribit_coinbase_bitstamp_and_aster_are_read_too() {
        let deribit = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1793894074575,"price":75502.5,"direction":"buy","instrument_name":"BTC-PERPETUAL","amount":1320.0}]}}"#;
        assert_eq!(timed_prints(Venue::DeribitPerp, deribit), [("BTC-PERPETUAL".to_string(), 75_502.5, 1320.0, true, 1_793_894_074_575)]);
        assert!(prints(Venue::DeribitPerp, r#"{"jsonrpc":"2.0","id":0,"result":{"version":"1"}}"#).is_empty());

        let coinbase = r#"{"type":"match","trade_id":1,"side":"sell","size":"0.0008","price":"75479","product_id":"BTC-USD","time":"2026-11-05T15:54:35.753678Z"}"#;
        assert_eq!(prints(Venue::CoinbaseSpot, coinbase), [("BTC-USD".to_string(), 75_479.0, 0.0008, true)], "a maker selling is a taker buying");
        assert!(prints(Venue::CoinbaseSpot, &coinbase.replace("\"match\"", "\"last_match\"")).is_empty(), "the one it opens with is old");
        assert!(prints(Venue::CoinbaseSpot, r#"{"type":"heartbeat","product_id":"BTC-USD"}"#).is_empty());

        let spot = r#"{"data":{"id":667973520,"timestamp":"1793894075","amount":0.007044,"price":75482.9,"type":1,"microtimestamp":"1793894075583000"},"channel":"live_trades_btcusd","event":"trade"}"#;
        assert_eq!(timed_prints(Venue::BitstampSpot, spot), [("btcusd".to_string(), 75_482.9, 0.007044, false, 1_793_894_075_583)]);
        let perp = r#"{"data":{"id":2020552592496541696,"type":0,"amount":0.00026,"price":75537,"microtimestamp":"1793894078103000","timestamp":"1793894078103"},"channel":"live_trades_btcusd-perp","event":"trade"}"#;
        assert_eq!(timed_prints(Venue::BitstampPerp, perp), [("btcusd-perp".to_string(), 75_537.0, 0.00026, true, 1_793_894_078_103)]);
        assert!(prints(Venue::BitstampSpot, r#"{"event":"bts:heartbeat","channel":"","data":{"status":"success"}}"#).is_empty());

        let aster = r#"{"e":"aggTrade","E":1,"a":1,"s":"BTCUSDT","p":"75568.1","q":"0.331","T":1793894074800,"m":false}"#;
        assert_eq!(prints(Venue::AsterPerp, aster), [("BTCUSDT".to_string(), 75_568.1, 0.331, true)]);
        assert_eq!(subscribe(Venue::AsterSpot, &["BTCUSDT".to_string()]), [r#"{"method":"SUBSCRIBE","params":["btcusdt@aggTrade"],"id":1}"#]);
    }

    #[test]
    fn every_venue_but_the_index_has_somewhere_to_listen() {
        for venue in Venue::ALL {
            assert_eq!(stream_urls(venue).is_empty(), venue == Venue::Index, "{}", venue.id());
        }
    }

    #[test]
    fn iso_timestamps_and_contract_normalization_fail_closed() {
        let kraken = r#"{"channel":"trade","data":[{"symbol":"BTC/USD","side":"sell","price":84090.1,"qty":0.02,"timestamp":"2026-09-25T08:10:49.1Z"}]}"#;
        let kt = timed_prints(Venue::KrakenSpot, kraken);
        assert_eq!(kt[0].4, tradoor_core::time::parse_iso("2026-09-25T08:10:49").unwrap() + 100);

        let coinbase = r#"{"type":"match","trade_id":1,"side":"sell","size":"0.5","price":"75479","product_id":"BTC-USD","time":"2026-11-05T15:54:35.753678Z"}"#;
        let ct = timed_prints(Venue::CoinbaseSpot, coinbase);
        assert_eq!(ct[0].4, tradoor_core::time::parse_iso("2026-11-05T15:54:35").unwrap() + 753);

        // Contract-quoted venues must fail closed when multiplier is missing.
        assert_eq!(normalized_coins(Venue::OkxPerp, "BTC-USDT-SWAP", 80_000.0, 10.0, None), None);
        assert_eq!(normalized_coins(Venue::OkxPerp, "BTC-USDT-SWAP", 80_000.0, 10.0, Some(0.01)), Some(0.1));
        assert_eq!(normalized_coins(Venue::GatePerp, "BTC_USDT", 80_000.0, 100.0, None), None);
        assert_eq!(normalized_coins(Venue::GatePerp, "BTC_USDT", 80_000.0, 100.0, Some(0.0001)), Some(0.01));
        assert_eq!(normalized_coins(Venue::BlofinPerp, "BTC-USDT", 80_000.0, 5.0, None), None);
        // Deribit inverse perpetuals quote `amount` in USD; linear USDC perpetuals quote `amount` in base coins.
        assert_eq!(normalized_coins(Venue::DeribitPerp, "BTC-PERPETUAL", 80_000.0, 80_000.0, None), Some(1.0));
        assert_eq!(normalized_coins(Venue::DeribitPerp, "ETH-PERPETUAL", 2_500.0, 5_000.0, None), Some(2.0));
        assert_eq!(normalized_coins(Venue::DeribitPerp, "SOL_USDC-PERPETUAL", 150.0, 42.5, None), Some(42.5));
        assert_eq!(normalized_coins(Venue::DeribitPerp, "BTC_USDC-PERPETUAL", 80_000.0, 1.25, None), Some(1.25));
        assert_eq!(normalized_coins(Venue::LighterPerp, "1", 80_000.0, 0.0, None), None);
    }

    #[test]
    fn hyperliquid_attributes_taker_and_maker_wallets_from_users() {
        let buyer = "0x1111111111111111111111111111111111111111";
        let seller = "0x2222222222222222222222222222222222222222";
        let frame: Value = serde_json::from_str(&format!(
            r#"{{"channel":"trades","data":[
                {{"coin":"BTC","side":"B","px":"84120.0","sz":"2.5","time":1790000000000,"users":["{buyer}","{seller}"]}},
                {{"coin":"BTC","side":"A","px":"84119.0","sz":"1.5","time":1790000000001,"users":["{buyer}","{seller}"]}},
                {{"coin":"ETH","side":"B","px":"2500.0","sz":"10.0","time":1790000000002}},
                {{"coin":"SOL","side":"A","px":"150.0","sz":"50.0","time":1790000000003,"users":["","{seller}"]}}
            ]}}"#
        ))
        .unwrap();
        let mut into = Vec::new();
        read_prints(Venue::HyperliquidPerp, &frame, &mut into);
        assert_eq!(into.len(), 4);

        // side == "B" -> buyer is taker, seller is maker.
        assert!(into[0].buy);
        assert_eq!(into[0].taker, Some(buyer));
        assert_eq!(into[0].maker, Some(seller));

        // side == "A" -> seller is taker, buyer is maker.
        assert!(!into[1].buy);
        assert_eq!(into[1].taker, Some(seller));
        assert_eq!(into[1].maker, Some(buyer));

        // Missing users array stays None without dropping the print.
        assert_eq!(into[2].taker, None);
        assert_eq!(into[2].maker, None);

        // Empty buyer entry becomes None while non-empty seller still maps to taker on side "A".
        assert_eq!(into[3].taker, Some(seller));
        assert_eq!(into[3].maker, None);

        // Non-Hyperliquid venues leave taker/maker as None.
        let binance: Value = serde_json::from_str(r#"{"e":"aggTrade","s":"BTCUSDT","p":"80000","q":"0.25","m":false}"#).unwrap();
        read_prints(Venue::BinancePerp, &binance, &mut into);
        assert_eq!(into.len(), 1);
        assert_eq!(into[0].taker, None);
        assert_eq!(into[0].maker, None);
        assert_eq!(into[0].order_key, None);
    }

    #[test]
    fn extracts_venue_order_keys_and_rejects_zero_hyperliquid_hash() {
        let mut into = Vec::new();
        let cb: Value = serde_json::from_str(
            r#"{"type":"match","trade_id":1,"side":"sell","size":"0.5","price":"75479","product_id":"BTC-USD","time":"2026-11-05T15:54:35.753Z","taker_order_id":"ord-uuid-1"}"#,
        )
        .unwrap();
        read_prints(Venue::CoinbaseSpot, &cb, &mut into);
        assert_eq!(into[0].order_key, Some(OrderKey::Str("ord-uuid-1")));

        let bybit: Value = serde_json::from_str(
            r#"{"topic":"publicTrade.BTCUSDT","data":[{"s":"BTCUSDT","p":"84251.5","v":"0.2","S":"Buy","T":9,"seq":987654321},{"s":"BTCUSDT","p":"84252","v":"0.1","S":"Buy","T":9,"seq":"987654322"}]}"#,
        )
        .unwrap();
        read_prints(Venue::BybitPerp, &bybit, &mut into);
        assert_eq!(into[0].order_key, Some(OrderKey::Int(987_654_321)));
        assert_eq!(into[1].order_key, Some(OrderKey::Str("987654322")));

        let hl: Value = serde_json::from_str(
            r#"{"channel":"trades","data":[
                {"coin":"BTC","side":"B","px":"84120.0","sz":"2.5","time":1790000000000,"hash":"0x0000000000000000000000000000000000000000000000000000000000000000"},
                {"coin":"BTC","side":"B","px":"84121.0","sz":"1.5","time":1790000000001,"hash":"0xabcdef123456"}
            ]}"#,
        )
        .unwrap();
        read_prints(Venue::HyperliquidPerp, &hl, &mut into);
        assert_eq!(into[0].order_key, None, "all-zero HL hash must be rejected");
        assert_eq!(into[1].order_key, Some(OrderKey::Str("0xabcdef123456")));
    }
}
