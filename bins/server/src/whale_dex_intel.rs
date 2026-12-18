//! Cross-DEX Positions & Realized PnL Intelligence (GMX v2, Lighter, Drift).
//!
//! 100% keyless public APIs with strict pacing and bounded in-memory caching:
//! - **GMX v2 (`gmx-perp`, Arbitrum + Avalanche Subsquid):** periodically caches top
//!   all-time `accountStats` (realized PnL, wins/losses, volume) and live open `positions`
//!   (>= $50K) every 5 minutes, plus on-demand per-wallet profile lookups.
//! - **Lighter (`lighter-perp`):** on-demand `GET /api/v1/account?by=index&value={id}`
//!   returning live collateral, L1 address, open positions, entry/liq prices, and uPnL/rPnL.
//! - **Drift (`drift-perp`, Solana Velocity Data API):** on-demand `/user/{addr}/settlePnl`
//!   and `/user/{addr}/trades` returning settled realized PnL, win rate, and inferred live positions.

use std::collections::HashMap;
use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use flate2::read::GzDecoder;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::time::sleep;
use tradoor_store::now_ms;

use crate::api::{ApiError, ApiResult, AppState};
use crate::dns::Doh;
use crate::limits;
use crate::whale_hyperliquid::normalize_wallet;

pub(crate) const GMX_ARB_URL: &str = "https://gmx.squids.live/gmx-synthetics-arbitrum:prod/api/graphql";
pub(crate) const GMX_AVAX_URL: &str = "https://gmx.squids.live/gmx-synthetics-avalanche:prod/api/graphql";
const LIGHTER_ACCOUNT_URL: &str = "https://mainnet.zklighter.elliot.ai/api/v1/account";
pub(crate) const DRIFT_REST: &str = "https://data.velocity.exchange";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(12);
const GMX_REFRESH: Duration = Duration::from_secs(5 * 60);
const PROFILE_CACHE_TTL: Duration = Duration::from_secs(60);
const PROFILE_CACHE_MAX: usize = 128;
const MAX_HTTP_BYTES: usize = 4 * 1024 * 1024;
const MAX_DECOMPRESSED_BYTES: usize = 16 * 1024 * 1024;
const GMX_MIN_POS_E30: &str = "50000000000000000000000000000000000"; // $50,000 * 1e30

#[derive(Clone, Copy)]
struct GmxPool {
    address: &'static str,
    coin: &'static str,
    token_decimals: i32,
}

const GMX_POOLS: &[GmxPool] = &[
    // Arbitrum BTC/ETH/SOL/ARB/LINK/DOGE/AVAX/UNI
    GmxPool { address: "0x47c031236e19d024b42f8AE6780E44A573170703", coin: "BTC", token_decimals: 8 },
    GmxPool { address: "0x7C11F78Ce78768518D743E81Fdfa2F860C6b9A77", coin: "BTC", token_decimals: 8 },
    GmxPool { address: "0xd62068697bCc92AF253225676D618B0C9f17C663", coin: "BTC", token_decimals: 8 },
    GmxPool { address: "0xe57B97F2f83F39E74Ec83f3e039FD370884784fF", coin: "BTC", token_decimals: 8 },
    GmxPool { address: "0x70d95587d40A2caf56bd97485aB3Eec10Bee6336", coin: "ETH", token_decimals: 18 },
    GmxPool { address: "0x450bb6774Dd8a756274E0ab4107953259d2ac541", coin: "ETH", token_decimals: 18 },
    GmxPool { address: "0x0Cf1fb4d1FF67A3D8Ca92c9d6643F8F9be8e03E5", coin: "ETH", token_decimals: 18 },
    GmxPool { address: "0x6f095F58e9Eb2c583A1828202712c03962491d7e", coin: "ETH", token_decimals: 18 },
    GmxPool { address: "0x09400D9DB990D5ed3f35D7be61DfAEB900Af03C9", coin: "SOL", token_decimals: 9 },
    GmxPool { address: "0xf22CFFA7B4174554FF9dBf7B5A8c01FaaDceA722", coin: "SOL", token_decimals: 9 },
    GmxPool { address: "0xcf083d35AD306A042d4Fb312fCdd8228b52b82f8", coin: "SOL", token_decimals: 9 },
    GmxPool { address: "0xfF63B0f938772e2b4fFD1A1b340Afe49616c95f2", coin: "SOL", token_decimals: 9 },
    GmxPool { address: "0xC25cEf6061Cf5dE5eb761b50E4743c1F5D7E5407", coin: "ARB", token_decimals: 18 },
    GmxPool { address: "0x7f1fa204bb700853D36994DA19F830b6Ad18455C", coin: "LINK", token_decimals: 18 },
    GmxPool { address: "0x6853EA96FF216fAb11D2d930CE3C508556A4bdc4", coin: "DOGE", token_decimals: 8 },
    GmxPool { address: "0xc7Abb2C5f3BF3CEB389dF0Eecd6120D451170B50", coin: "UNI", token_decimals: 18 },
    // Avalanche BTC/ETH/SOL/AVAX
    GmxPool { address: "0xFb02132333A79C8B5Bd0b64E3AbccA5f7fAf2937", coin: "BTC", token_decimals: 8 },
    GmxPool { address: "0x3ce7BCDB37Bf587d1C17B930Fa0A7000A0648D12", coin: "BTC", token_decimals: 8 },
    GmxPool { address: "0xB7e69749E3d2EDd90ea59A4932EFEa2D41E245d7", coin: "ETH", token_decimals: 18 },
    GmxPool { address: "0x2A3Cf4ad7db715DF994393e4482D6f1e58a1b533", coin: "ETH", token_decimals: 18 },
    GmxPool { address: "0xd2eFd1eA687CD78c41ac262B3Bc9B53889ff1F70", coin: "SOL", token_decimals: 9 },
    GmxPool { address: "0xD996ff47A1F763E1e55415BC4437c59292D1F415", coin: "AVAX", token_decimals: 18 },
];

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DexPosition {
    pub coin: String,
    pub side: String, // "long" | "short"
    pub notional_usd: f64,
    pub entry_px: f64,
    pub liquidation_px: Option<f64>,
    pub leverage: Option<f64>,
    pub unrealized_pnl: f64,
    pub realized_pnl: f64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DexWalletProfile {
    pub venue: String,
    pub wallet: String,
    pub updated_at: i64,
    pub account_value_usd: Option<f64>,
    pub realized_pnl_usd: Option<f64>,
    pub unrealized_pnl_usd: f64,
    pub total_volume_usd: Option<f64>,
    pub wins: Option<u64>,
    pub losses: Option<u64>,
    pub win_rate: Option<f64>,
    pub positions: Vec<DexPosition>,
    pub note: Option<String>,
}

/// Compact enrichment summary attached to `GET /api/whales/leaderboard/multi` rows.
#[derive(Clone, Debug, Default)]
pub struct DexWalletEnrichment {
    pub wallet: String,
    pub realized_pnl_usd: Option<f64>,
    pub unrealized_pnl_usd: f64,
    pub total_volume_usd: f64,
    pub win_rate: Option<f64>,
    pub open_positions: usize,
    pub open_exposure_usd: f64,
    pub top_coin: Option<String>,
}

pub(crate) fn parse_scaled_f64(v: &Value, decimals: i32) -> Option<f64> {
    let raw = match v {
        Value::String(s) => s.trim().parse::<f64>().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    if !raw.is_finite() {
        return None;
    }
    let out = raw / 10_f64.powi(decimals);
    out.is_finite().then_some(out)
}

pub(crate) fn parse_f64(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
        _ => None,
    }
}

pub(crate) fn decode_json_bytes(bytes: &[u8]) -> anyhow::Result<Value> {
    if bytes.len() > MAX_HTTP_BYTES {
        anyhow::bail!("upstream payload exceeds {MAX_HTTP_BYTES} byte cap");
    }
    if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut dec = GzDecoder::new(bytes).take((MAX_DECOMPRESSED_BYTES + 1) as u64);
        let mut out = Vec::new();
        dec.read_to_end(&mut out)?;
        if out.len() > MAX_DECOMPRESSED_BYTES {
            anyhow::bail!("decompressed upstream payload exceeds {MAX_DECOMPRESSED_BYTES} byte cap");
        }
        Ok(serde_json::from_slice(&out)?)
    } else {
        Ok(serde_json::from_slice(bytes)?)
    }
}

fn gmx_pool_for(market_addr: &str) -> Option<&'static GmxPool> {
    GMX_POOLS.iter().find(|p| p.address.eq_ignore_ascii_case(market_addr))
}

pub(crate) fn gmx_known_pool(market_addr: &str) -> Option<(String, i32)> {
    gmx_pool_for(market_addr).map(|p| (p.coin.to_string(), p.token_decimals))
}

pub(crate) fn gmx_coin_label(market_addr: &str) -> (String, i32) {
    match gmx_pool_for(market_addr) {
        Some(p) => (p.coin.to_string(), p.token_decimals),
        None => (
            market_addr
                .get(..8)
                .map(|s| s.to_ascii_uppercase())
                .unwrap_or_else(|| "PERP".to_string()),
            18,
        ),
    }
}

/// Parse GMX v2 Subsquid `positions` array into `DexPosition` rows keyed by normalized wallet.
pub fn parse_gmx_positions(body: &Value) -> Vec<(String, DexPosition)> {
    let Some(rows) = body
        .get("data")
        .and_then(|d| d.get("positions"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for r in rows {
        let Some(acct) = r.get("account").and_then(Value::as_str).and_then(normalize_wallet) else {
            continue;
        };
        let Some(market) = r.get("market").and_then(Value::as_str) else { continue };
        let Some(notional_usd) = r.get("sizeInUsd").and_then(|v| parse_scaled_f64(v, 30)).filter(|v| *v > 0.0) else {
            continue;
        };
        let (coin, tok_dec) = gmx_coin_label(market);
        let entry_px = r
            .get("entryPrice")
            .and_then(|v| parse_scaled_f64(v, 30 - tok_dec))
            .filter(|v| *v > 0.0)
            .unwrap_or(0.0);
        let leverage = r
            .get("leverage")
            .and_then(|v| parse_scaled_f64(v, 4))
            .filter(|v| *v > 0.0 && *v <= 200.0);
        let unrealized_pnl = r
            .get("unrealizedPnl")
            .and_then(|v| parse_scaled_f64(v, 30))
            .unwrap_or(0.0);
        let realized_pnl = r
            .get("realizedPnl")
            .and_then(|v| parse_scaled_f64(v, 30))
            .unwrap_or(0.0);
        let side = if r.get("isLong").and_then(Value::as_bool).unwrap_or(true) {
            "long".to_string()
        } else {
            "short".to_string()
        };
        out.push((
            acct,
            DexPosition {
                coin,
                side,
                notional_usd,
                entry_px,
                liquidation_px: None,
                leverage,
                unrealized_pnl,
                realized_pnl,
            },
        ));
    }
    out
}

#[derive(Clone, Debug)]
pub struct GmxAccountStat {
    pub wallet: String,
    pub wins: u64,
    pub losses: u64,
    pub realized_pnl_usd: f64,
    pub volume_usd: f64,
    pub max_capital_usd: f64,
}

/// Parse GMX v2 Subsquid `accountStats` array (`period == "total"`).
pub fn parse_gmx_account_stats(body: &Value) -> Vec<GmxAccountStat> {
    let Some(rows) = body
        .get("data")
        .and_then(|d| d.get("accountStats"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for r in rows {
        let Some(wallet) = r.get("account").and_then(Value::as_str).and_then(normalize_wallet) else {
            continue;
        };
        let wins = r.get("wins").and_then(Value::as_u64).unwrap_or(0);
        let losses = r.get("losses").and_then(Value::as_u64).unwrap_or(0);
        let realized_pnl_usd = r
            .get("realizedPnl")
            .and_then(|v| parse_scaled_f64(v, 30))
            .unwrap_or(0.0);
        let volume_usd = r
            .get("volume")
            .and_then(|v| parse_scaled_f64(v, 30))
            .unwrap_or(0.0)
            .max(0.0);
        let max_capital_usd = r
            .get("maxCapital")
            .and_then(|v| parse_scaled_f64(v, 30))
            .unwrap_or(0.0)
            .max(0.0);
        out.push(GmxAccountStat {
            wallet,
            wins,
            losses,
            realized_pnl_usd,
            volume_usd,
            max_capital_usd,
        });
    }
    out
}

/// Parse Lighter `GET /api/v1/account?by=index&value={id}` JSON into `DexWalletProfile`.
pub fn parse_lighter_account(body: &Value, canonical_wallet: &str, now: i64) -> Option<DexWalletProfile> {
    let acct = body.get("accounts")?.as_array()?.first()?;
    let collateral = acct.get("collateral").and_then(parse_f64);
    let mut positions = Vec::new();
    let mut total_upnl = 0.0f64;
    let mut total_rpnl = 0.0f64;
    if let Some(arr) = acct.get("positions").and_then(Value::as_array) {
        for p in arr {
            let sz = p.get("position").and_then(parse_f64).unwrap_or(0.0).abs();
            let notional_usd = p.get("position_value").and_then(parse_f64).unwrap_or(0.0).abs();
            if sz <= 0.0 || notional_usd < 1.0 {
                continue;
            }
            let coin = p
                .get("symbol")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "PERP".to_string());
            let sign = p.get("sign").and_then(Value::as_i64).unwrap_or(1);
            let side = if sign >= 0 { "long" } else { "short" }.to_string();
            let entry_px = p.get("avg_entry_price").and_then(parse_f64).unwrap_or(0.0);
            let liquidation_px = p
                .get("liquidation_price")
                .and_then(parse_f64)
                .filter(|v| *v > 0.0);
            let leverage = p
                .get("initial_margin_fraction")
                .and_then(parse_f64)
                .filter(|imf| *imf > 0.0 && *imf <= 100.0)
                .map(|imf| (100.0 / imf).clamp(1.0, 100.0));
            let unrealized_pnl = p.get("unrealized_pnl").and_then(parse_f64).unwrap_or(0.0);
            let realized_pnl = p.get("realized_pnl").and_then(parse_f64).unwrap_or(0.0);
            total_upnl += unrealized_pnl;
            total_rpnl += realized_pnl;
            positions.push(DexPosition {
                coin,
                side,
                notional_usd,
                entry_px,
                liquidation_px,
                leverage,
                unrealized_pnl,
                realized_pnl,
            });
        }
    }
    positions.sort_by(|a, b| b.notional_usd.total_cmp(&a.notional_usd));
    let l1 = acct
        .get("l1_address")
        .and_then(Value::as_str)
        .filter(|s| s.starts_with("0x") && !s.eq_ignore_ascii_case("0x0000000000000000000000000000000000000000"))
        .map(|s| format!("L1 {}", s));

    Some(DexWalletProfile {
        venue: "lighter-perp".to_string(),
        wallet: canonical_wallet.to_string(),
        updated_at: now,
        account_value_usd: collateral,
        realized_pnl_usd: Some(total_rpnl),
        unrealized_pnl_usd: total_upnl,
        total_volume_usd: None,
        wins: None,
        losses: None,
        win_rate: None,
        positions,
        note: l1,
    })
}

/// Parse Drift / Velocity `/user/{addr}/settlePnl` and `/user/{addr}/trades` into `DexWalletProfile`.
pub fn parse_drift_wallet(
    settle_body: &Value,
    trades_body: &Value,
    wallet: &str,
    now: i64,
) -> DexWalletProfile {
    let mut realized_pnl = 0.0f64;
    let mut wins = 0u64;
    let mut losses = 0u64;
    if let Some(records) = settle_body.get("records").and_then(Value::as_array) {
        for r in records {
            let Some(pnl) = r.get("pnl").and_then(parse_f64) else { continue };
            realized_pnl += pnl;
            if pnl > 0.01 {
                wins += 1;
            } else if pnl < -0.01 {
                losses += 1;
            }
        }
    }
    let closed_n = wins + losses;
    let win_rate = (closed_n > 0).then(|| (wins as f64) / (closed_n as f64));

    // Reconstruct latest inferred perp position per coin from most recent fills (`taker/makerExistingBaseAssetAmount`).
    let mut latest_by_coin: HashMap<String, (i64, f64, f64, f64)> = HashMap::new();
    let mut volume_usd = 0.0f64;
    if let Some(records) = trades_body.get("records").and_then(Value::as_array) {
        for r in records {
            let quote = r.get("quoteAssetAmountFilled").and_then(parse_f64).map(f64::abs).unwrap_or(0.0);
            volume_usd += quote;
            let Some(sym) = r.get("symbol").and_then(Value::as_str) else { continue };
            let coin = sym.trim().to_ascii_uppercase();
            let coin = coin.strip_suffix("-PERP").unwrap_or(&coin).to_string();
            let ts = r.get("ts").and_then(Value::as_i64).unwrap_or(0);
            let oracle = r.get("oraclePrice").and_then(parse_f64).unwrap_or(0.0);
            let is_taker = r.get("taker").and_then(Value::as_str) == Some(wallet);
            let is_maker = r.get("maker").and_then(Value::as_str) == Some(wallet);
            let (base_before, quote_entry, dir_str) = if is_taker {
                (
                    r.get("takerExistingBaseAssetAmount").and_then(parse_f64).unwrap_or(0.0),
                    r.get("takerExistingQuoteEntryAmount").and_then(parse_f64).unwrap_or(0.0),
                    r.get("takerOrderDirection").and_then(Value::as_str).unwrap_or(""),
                )
            } else if is_maker {
                (
                    r.get("makerExistingBaseAssetAmount").and_then(parse_f64).unwrap_or(0.0),
                    r.get("makerExistingQuoteEntryAmount").and_then(parse_f64).unwrap_or(0.0),
                    r.get("makerOrderDirection").and_then(Value::as_str).unwrap_or(""),
                )
            } else {
                continue;
            };
            let filled = r.get("baseAssetAmountFilled").and_then(parse_f64).map(f64::abs).unwrap_or(0.0);
            let signed_fill = match dir_str {
                "long" => filled,
                "short" => -filled,
                _ => 0.0,
            };
            let base_after = base_before + signed_fill;
            let entry_px = if base_before.abs() > 1e-8 && quote_entry.abs() > 0.0 {
                (quote_entry.abs() / base_before.abs()).max(0.0)
            } else {
                oracle
            };
            let slot = latest_by_coin.entry(coin).or_insert((i64::MIN, 0.0, 0.0, 0.0));
            if ts >= slot.0 {
                *slot = (ts, base_after, entry_px, oracle);
            }
        }
    }

    let mut positions = Vec::new();
    let mut total_upnl = 0.0f64;
    for (coin, (_, base_after, entry_px, oracle)) in latest_by_coin {
        let notional_usd = base_after.abs() * oracle;
        if notional_usd < 100.0 || oracle <= 0.0 {
            continue;
        }
        let side = if base_after > 0.0 { "long" } else { "short" }.to_string();
        let upnl = if entry_px > 0.0 {
            (oracle - entry_px) * base_after
        } else {
            0.0
        };
        total_upnl += upnl;
        positions.push(DexPosition {
            coin,
            side,
            notional_usd,
            entry_px: if entry_px > 0.0 { entry_px } else { oracle },
            liquidation_px: None,
            leverage: None,
            unrealized_pnl: upnl,
            realized_pnl: 0.0,
        });
    }
    positions.sort_by(|a, b| b.notional_usd.total_cmp(&a.notional_usd));

    DexWalletProfile {
        venue: "drift-perp".to_string(),
        wallet: wallet.to_string(),
        updated_at: now,
        account_value_usd: None,
        realized_pnl_usd: (closed_n > 0).then_some(realized_pnl),
        unrealized_pnl_usd: total_upnl,
        total_volume_usd: (volume_usd > 0.0).then_some(volume_usd),
        wins: (closed_n > 0).then_some(wins),
        losses: (closed_n > 0).then_some(losses),
        win_rate,
        positions,
        note: Some("Positions inferred from recent Drift Velocity fills; PnL from settled records.".into()),
    }
}

pub(crate) fn valid_solana_pubkey(s: &str) -> bool {
    (32..=44).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() && b != b'0' && b != b'O' && b != b'I' && b != b'l')
}

/// Pure-Rust Keccak-256 (Ethereum padding 0x01..0x80) for EIP-55 EVM address checksumming.
fn keccak256(input: &[u8]) -> [u8; 32] {
    const RC: [u64; 24] = [
        0x0000_0000_0000_0001, 0x0000_0000_0000_8082, 0x8000_0000_0000_808a, 0x8000_0000_8000_8000,
        0x0000_0000_0000_808b, 0x0000_0000_8000_0001, 0x8000_0000_8000_8081, 0x8000_0000_0000_8009,
        0x0000_0000_0000_008a, 0x0000_0000_0000_0088, 0x0000_0000_8000_8009, 0x0000_0000_8000_000a,
        0x0000_0000_8000_808b, 0x8000_0000_0000_008b, 0x8000_0000_0000_8089, 0x8000_0000_0000_8003,
        0x8000_0000_0000_8002, 0x8000_0000_0000_0080, 0x0000_0000_0000_800a, 0x8000_0000_8000_000a,
        0x8000_0000_8000_8081, 0x8000_0000_0000_8080, 0x0000_0000_8000_0001, 0x8000_0000_8000_8008,
    ];
    const RHO: [u32; 24] = [
        1, 3, 6, 10, 15, 21, 28, 36, 45, 55, 2, 14, 27, 41, 56, 8, 25, 43, 62, 18, 39, 61, 20, 44,
    ];
    const PI: [usize; 24] = [
        10, 7, 11, 17, 18, 3, 5, 16, 8, 21, 24, 4, 15, 23, 19, 13, 12, 2, 20, 14, 22, 9, 6, 1,
    ];
    const RATE: usize = 136;

    let mut state = [0u64; 25];
    let mut padded = input.to_vec();
    padded.push(0x01);
    while !padded.len().is_multiple_of(RATE) {
        padded.push(0x00);
    }
    if let Some(last) = padded.last_mut() {
        *last |= 0x80;
    }

    for chunk in padded.as_chunks::<RATE>().0 {
        for (i, w) in chunk.as_chunks::<8>().0.iter().enumerate() {
            state[i] ^= u64::from_le_bytes(*w);
        }
        for &rc in &RC {
            let mut c = [0u64; 5];
            for x in 0..5 {
                c[x] = state[x] ^ state[x + 5] ^ state[x + 10] ^ state[x + 15] ^ state[x + 20];
            }
            for x in 0..5 {
                let d = c[(x + 4) % 5] ^ c[(x + 1) % 5].rotate_left(1);
                for y in 0..5 {
                    state[x + 5 * y] ^= d;
                }
            }
            let mut cur = state[1];
            for i in 0..24 {
                let j = PI[i];
                let tmp = state[j];
                state[j] = cur.rotate_left(RHO[i]);
                cur = tmp;
            }
            for y in (0..25).step_by(5) {
                let t = [state[y], state[y + 1], state[y + 2], state[y + 3], state[y + 4]];
                for x in 0..5 {
                    state[y + x] = t[x] ^ ((!t[(x + 1) % 5]) & t[(x + 2) % 5]);
                }
            }
            state[0] ^= rc;
        }
    }

    let mut out = [0u8; 32];
    for (i, lane) in state.iter().take(4).enumerate() {
        out[i * 8..(i + 1) * 8].copy_from_slice(&lane.to_le_bytes());
    }
    out
}

/// Convert a normalized lowercase `0x...` EVM address into EIP-55 mixed-case checksum format.
pub fn eip55_checksum(lower_addr: &str) -> String {
    let hex = lower_addr.strip_prefix("0x").unwrap_or(lower_addr).to_ascii_lowercase();
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return lower_addr.to_string();
    }
    let hash = keccak256(hex.as_bytes());
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (i, ch) in hex.chars().enumerate() {
        let nibble = if i % 2 == 0 { hash[i / 2] >> 4 } else { hash[i / 2] & 0x0f };
        if ch.is_ascii_alphabetic() && nibble >= 8 {
            out.push(ch.to_ascii_uppercase());
        } else {
            out.push(ch);
        }
    }
    out
}

fn parse_lighter_account_index(raw: &str) -> Option<(u64, String)> {
    let trimmed = raw.trim();
    let digits = trimmed
        .strip_prefix("lighter#")
        .or_else(|| trimmed.strip_prefix("LIGHTER#"))
        .unwrap_or(trimmed);
    let idx: u64 = digits.parse().ok()?;
    Some((idx, format!("lighter#{idx}")))
}

// ---------------------------------------------------------------- Service & Background GMX Cache

pub struct DexIntelService {
    http: reqwest::Client,
    gmx_enrichment: Mutex<HashMap<String, DexWalletEnrichment>>,
    profile_cache: Mutex<HashMap<String, (Instant, DexWalletProfile)>>,
}

impl DexIntelService {
    pub fn start(doh: Arc<Doh>) -> Arc<Self> {
        let http = reqwest::Client::builder()
            .dns_resolver(doh.resolver())
            .timeout(REQUEST_TIMEOUT)
            .user_agent("tradoor-terminal/1.0")
            .build()
            .unwrap_or_default();
        let svc = Arc::new(Self {
            http,
            gmx_enrichment: Mutex::new(HashMap::new()),
            profile_cache: Mutex::new(HashMap::new()),
        });
        let bg = svc.clone();
        tokio::spawn(async move {
            loop {
                bg.refresh_gmx_cache().await;
                sleep(GMX_REFRESH).await;
            }
        });
        svc
    }

    /// Snapshot of cached GMX v2 wallet PnL & live position metrics for multi-venue enrichment.
    pub fn gmx_enrichment_snapshot(&self) -> HashMap<String, DexWalletEnrichment> {
        self.gmx_enrichment
            .lock()
            .map(|m| m.clone())
            .unwrap_or_default()
    }

    async fn post_graphql(&self, url: &str, query: &str) -> anyhow::Result<Value> {
        let body = json!({ "query": query }).to_string();
        let resp = self
            .http
            .post(url)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await?
            .error_for_status()?;
        if resp.content_length().is_some_and(|n| n as usize > MAX_HTTP_BYTES) {
            anyhow::bail!("upstream GraphQL content-length exceeds {MAX_HTTP_BYTES} byte cap");
        }
        let res = resp.bytes().await?;
        let parsed = decode_json_bytes(&res)?;
        if let Some(errs) = parsed.get("errors").and_then(Value::as_array).filter(|e| !e.is_empty()) {
            anyhow::bail!("graphql error: {}", errs[0]);
        }
        Ok(parsed)
    }

    async fn refresh_gmx_cache(&self) {
        let stats_q = "{ accountStats(limit: 100, orderBy: realizedPnl_DESC, where: { period_eq: \"total\" }) { account wins losses realizedPnl volume maxCapital } }";
        let pos_q = format!(
            "{{ positions(limit: 120, orderBy: sizeInUsd_DESC, where: {{ isSnapshot_eq: false, sizeInUsd_gt: \"{GMX_MIN_POS_E30}\" }}) {{ account market isLong sizeInUsd entryPrice leverage realizedPnl unrealizedPnl }} }}"
        );
        let (arb_stats, avax_stats, arb_pos, avax_pos) = tokio::join!(
            self.post_graphql(GMX_ARB_URL, stats_q),
            self.post_graphql(GMX_AVAX_URL, stats_q),
            self.post_graphql(GMX_ARB_URL, &pos_q),
            self.post_graphql(GMX_AVAX_URL, &pos_q),
        );
        let mut map: HashMap<String, DexWalletEnrichment> = HashMap::new();
        let mut win_loss: HashMap<String, (u64, u64)> = HashMap::new();
        for body in [arb_stats, avax_stats].into_iter().flatten() {
            for s in parse_gmx_account_stats(&body) {
                let wl = win_loss.entry(s.wallet.clone()).or_insert((0, 0));
                wl.0 = wl.0.saturating_add(s.wins);
                wl.1 = wl.1.saturating_add(s.losses);
                let closed = wl.0.saturating_add(wl.1);
                let win_rate = (closed > 0).then(|| (wl.0 as f64) / (closed as f64));
                map.entry(s.wallet.clone())
                    .and_modify(|e| {
                        e.realized_pnl_usd = Some(e.realized_pnl_usd.unwrap_or(0.0) + s.realized_pnl_usd);
                        e.total_volume_usd += s.volume_usd;
                        e.win_rate = win_rate;
                    })
                    .or_insert(DexWalletEnrichment {
                        wallet: s.wallet,
                        realized_pnl_usd: Some(s.realized_pnl_usd),
                        unrealized_pnl_usd: 0.0,
                        total_volume_usd: s.volume_usd,
                        win_rate,
                        open_positions: 0,
                        open_exposure_usd: 0.0,
                        top_coin: None,
                    });
            }
        }
        for body in [arb_pos, avax_pos].into_iter().flatten() {
            for (wallet, pos) in parse_gmx_positions(&body) {
                let e = map.entry(wallet.clone()).or_insert_with(|| DexWalletEnrichment {
                    wallet,
                    ..Default::default()
                });
                e.open_positions += 1;
                e.open_exposure_usd += pos.notional_usd;
                e.unrealized_pnl_usd += pos.unrealized_pnl;
                if e.top_coin.is_none() {
                    e.top_coin = Some(pos.coin);
                }
            }
        }
        if !map.is_empty() && let Ok(mut guard) = self.gmx_enrichment.lock() {
            *guard = map;
        }
    }

    async fn fetch_gmx_profile(&self, addr: &str, now: i64) -> (DexWalletProfile, bool) {
        // GMX Subsquid stores EIP-55 checksummed addresses; query both EIP-55 and lowercase via `account_in`
        // in a single combined GraphQL call across Arbitrum + Avalanche.
        let checksummed = eip55_checksum(addr);
        let query = format!(
            "{{ accountStats(limit: 5, where: {{ account_in: [\"{checksummed}\", \"{addr}\"], period_eq: \"total\" }}) {{ account wins losses realizedPnl volume maxCapital }} positions(limit: 40, orderBy: sizeInUsd_DESC, where: {{ account_in: [\"{checksummed}\", \"{addr}\"], isSnapshot_eq: false, sizeInUsd_gt: \"1000000000000000000000000000000\" }}) {{ account market isLong sizeInUsd entryPrice leverage realizedPnl unrealizedPnl }} }}"
        );
        let (arb, avax) = tokio::join!(
            self.post_graphql(GMX_ARB_URL, &query),
            self.post_graphql(GMX_AVAX_URL, &query),
        );
        let upstream_ok = arb.is_ok() || avax.is_ok();
        let mut wins = 0u64;
        let mut losses = 0u64;
        let mut realized_pnl = 0.0f64;
        let mut volume = 0.0f64;
        let mut max_cap = 0.0f64;
        let mut has_stats = false;
        let mut positions = Vec::new();
        for body in [arb, avax].into_iter().flatten() {
            for st in parse_gmx_account_stats(&body) {
                has_stats = true;
                wins = wins.saturating_add(st.wins);
                losses = losses.saturating_add(st.losses);
                realized_pnl += st.realized_pnl_usd;
                volume += st.volume_usd;
                max_cap = max_cap.max(st.max_capital_usd);
            }
            for (_, pos) in parse_gmx_positions(&body) {
                positions.push(pos);
            }
        }
        // Fallback to cached enrichment if Subsquid temporarily timed out.
        if !has_stats
            && let Some(cached) = self.gmx_enrichment.lock().ok().and_then(|m| m.get(addr).cloned())
            && let Some(rp) = cached.realized_pnl_usd
        {
            has_stats = true;
            realized_pnl = rp;
            volume = cached.total_volume_usd;
        }
        positions.sort_by(|a, b| b.notional_usd.total_cmp(&a.notional_usd));
        let unrealized_pnl: f64 = positions.iter().map(|p| p.unrealized_pnl).sum();
        let closed = wins.saturating_add(losses);
        let note = if upstream_ok {
            "Live GMX v2 Arbitrum + Avalanche Subsquid state"
        } else {
            "GMX v2 Subsquid temporarily unavailable (showing cached fallback if present)"
        };
        (
            DexWalletProfile {
                venue: "gmx-perp".to_string(),
                wallet: addr.to_string(),
                updated_at: now,
                account_value_usd: (max_cap > 0.0).then_some(max_cap),
                realized_pnl_usd: has_stats.then_some(realized_pnl),
                unrealized_pnl_usd: unrealized_pnl,
                total_volume_usd: (volume > 0.0).then_some(volume),
                wins: (closed > 0).then_some(wins),
                losses: (closed > 0).then_some(losses),
                win_rate: (closed > 0).then(|| (wins as f64) / (closed as f64)),
                positions,
                note: Some(note.into()),
            },
            upstream_ok,
        )
    }

    async fn fetch_lighter_profile(&self, idx: u64, canonical: &str, now: i64) -> (DexWalletProfile, bool) {
        let url = format!("{LIGHTER_ACCOUNT_URL}?by=index&value={idx}");
        if let Ok(resp) = self.http.get(&url).send().await
            && resp.status().is_success()
            && !resp.content_length().is_some_and(|n| n as usize > MAX_HTTP_BYTES)
            && let Ok(bytes) = resp.bytes().await
            && let Ok(body) = decode_json_bytes(&bytes)
            && let Some(prof) = parse_lighter_account(&body, canonical, now)
        {
            return (prof, true);
        }
        (
            DexWalletProfile {
                venue: "lighter-perp".to_string(),
                wallet: canonical.to_string(),
                updated_at: now,
                account_value_usd: None,
                realized_pnl_usd: None,
                unrealized_pnl_usd: 0.0,
                total_volume_usd: None,
                wins: None,
                losses: None,
                win_rate: None,
                positions: Vec::new(),
                note: Some("Lighter account state temporarily unavailable".into()),
            },
            false,
        )
    }

    async fn fetch_drift_profile(&self, addr: &str, now: i64) -> (DexWalletProfile, bool) {
        let settle_url = format!("{DRIFT_REST}/user/{addr}/settlePnl?limit=100");
        let trades_url = format!("{DRIFT_REST}/user/{addr}/trades?limit=100");
        let fetch = |url: String| {
            let http = self.http.clone();
            async move {
                let resp = http
                    .get(&url)
                    .header("accept-encoding", "gzip")
                    .send()
                    .await
                    .ok()?
                    .error_for_status()
                    .ok()?;
                if resp.content_length().is_some_and(|n| n as usize > MAX_HTTP_BYTES) {
                    return None;
                }
                let bytes = resp.bytes().await.ok()?;
                decode_json_bytes(&bytes).ok()
            }
        };
        let (settle, trades) = tokio::join!(fetch(settle_url), fetch(trades_url));
        let upstream_ok = settle.is_some() || trades.is_some();
        let mut prof = parse_drift_wallet(
            &settle.unwrap_or_else(|| json!({})),
            &trades.unwrap_or_else(|| json!({})),
            addr,
            now,
        );
        if !upstream_ok {
            prof.note = Some("Drift Velocity API temporarily unavailable".into());
        }
        (prof, upstream_ok)
    }

    pub async fn wallet_profile(
        &self,
        pool: &deadpool_postgres::Pool,
        venue: &str,
        raw_address: &str,
    ) -> ApiResult<Value> {
        let v = venue.trim().to_ascii_lowercase();
        let (cache_key, normalized_wallet, lighter_idx) = match v.as_str() {
            "gmx-perp" => {
                let Some(addr) = normalize_wallet(raw_address) else {
                    return Err(ApiError::bad_request("GMX wallet must be a 42-char 0x EVM address"));
                };
                (format!("gmx:{addr}"), addr, None)
            }
            "lighter-perp" => {
                let Some((idx, canon)) = parse_lighter_account_index(raw_address) else {
                    return Err(ApiError::bad_request("Lighter wallet must be lighter#<id> or numeric account index"));
                };
                (format!("lighter:{idx}"), canon, Some(idx))
            }
            "drift-perp" => {
                let addr = raw_address.trim();
                if !valid_solana_pubkey(addr) {
                    return Err(ApiError::bad_request("Drift wallet must be a valid Solana base58 pubkey"));
                }
                (format!("drift:{addr}"), addr.to_string(), None)
            }
            _ => {
                return Err(ApiError::bad_request(
                    "venue must be gmx-perp, lighter-perp, or drift-perp",
                ));
            }
        };

        let cached = self.profile_cache.lock().ok().and_then(|c| {
            c.get(&cache_key)
                .filter(|(at, _)| at.elapsed() < PROFILE_CACHE_TTL)
                .map(|(_, p)| p.clone())
        });

        let now = now_ms();
        let profile = if let Some(p) = cached {
            p
        } else {
            let (fetched, upstream_ok) = match v.as_str() {
                "gmx-perp" => self.fetch_gmx_profile(&normalized_wallet, now).await,
                "lighter-perp" => self.fetch_lighter_profile(lighter_idx.unwrap_or(0), &normalized_wallet, now).await,
                "drift-perp" => self.fetch_drift_profile(&normalized_wallet, now).await,
                _ => unreachable!(),
            };
            // Only cache successful upstream responses so transient timeouts aren't pinned for 60s.
            if upstream_ok && let Ok(mut cache) = self.profile_cache.lock() {
                if cache.len() >= PROFILE_CACHE_MAX {
                    cache.retain(|_, (at, _)| at.elapsed() < PROFILE_CACHE_TTL);
                    if cache.len() >= PROFILE_CACHE_MAX
                        && let Some(oldest) = cache
                            .iter()
                            .min_by_key(|(_, (at, _))| *at)
                            .map(|(k, _)| k.clone())
                    {
                        cache.remove(&oldest);
                    }
                }
                cache.insert(cache_key, (Instant::now(), fetched.clone()));
            }
            fetched
        };

        // Attach recent Postgres whale_event rows for this (wallet, venue) using indexed wallet lookup
        // (and case-sensitive exact matching for Solana base58 pubkeys on Drift).
        let mut recent_events = Vec::new();
        if let Ok(client) = pool.get().await {
            let query_res = if v == "gmx-perp" {
                let checksum = eip55_checksum(&normalized_wallet);
                client
                    .query(
                        "SELECT event_key, at, coin, venue, kind, side, price, qty, usd, label
                         FROM whale_event
                         WHERE wallet IN ($1, $2) AND venue = $3
                         ORDER BY at DESC
                         LIMIT 30",
                        &[&normalized_wallet, &checksum, &v],
                    )
                    .await
            } else {
                client
                    .query(
                        "SELECT event_key, at, coin, venue, kind, side, price, qty, usd, label
                         FROM whale_event
                         WHERE wallet = $1 AND venue = $2
                         ORDER BY at DESC
                         LIMIT 30",
                        &[&normalized_wallet, &v],
                    )
                    .await
            };
            if let Ok(rows) = query_res {
                for r in rows {
                    recent_events.push(json!({
                        "id": r.get::<_, String>(0),
                        "at": r.get::<_, i64>(1),
                        "coin": r.get::<_, String>(2),
                        "venue": r.get::<_, String>(3),
                        "kind": r.get::<_, String>(4),
                        "side": r.get::<_, String>(5),
                        "price": r.get::<_, f64>(6),
                        "qty": r.get::<_, f64>(7),
                        "usd": r.get::<_, f64>(8),
                        "label": r.get::<_, Option<String>>(9),
                    }));
                }
            }
        }

        let mut val = serde_json::to_value(&profile).unwrap_or_else(|_| json!({}));
        val["recentEvents"] = json!(recent_events);
        Ok(val)
    }
}

/// Normalize short venue aliases (`gmx`, `lighter`, `drift`) into canonical venue names.
pub fn normalize_dex_venue(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "gmx" | "gmx-perp" | "gmxv2" | "gmx-v2" => Some("gmx-perp"),
        "lighter" | "lighter-perp" => Some("lighter-perp"),
        "drift" | "drift-perp" => Some("drift-perp"),
        _ => None,
    }
}

/// Telegram `/dex <gmx|lighter|drift> <address>` — inspect live cross-DEX positions & PnL.
pub async fn handle_telegram_dex(state: &AppState, owner_id: &str, args: &str) -> String {
    let mut parts = args.split_whitespace();
    let Some(raw_venue) = parts.next() else {
        return "Usage: /dex <gmx|lighter|drift> <wallet>\nExamples:\n• /dex gmx 0x...\n• /dex lighter lighter#1\n• /dex drift <solana-pubkey>".to_string();
    };
    let Some(raw_addr) = parts.next() else {
        return format!("Missing wallet address. Usage: /dex {raw_venue} <wallet>");
    };
    let Some(venue) = normalize_dex_venue(raw_venue) else {
        return format!("Unsupported venue '{raw_venue}'. Use gmx, lighter, or drift.");
    };
    let rate_key = format!("tg_dex:{owner_id}");
    if !state.limits.take(limits::LONG_SHORT, &rate_key) {
        return "Too many /dex lookups — wait a few seconds and try again.".to_string();
    }
    let val = match state.dex_intel.wallet_profile(&state.pool, venue, raw_addr).await {
        Ok(v) => v,
        Err(ApiError(_, msg)) => return format!("DEX lookup rejected: {msg}"),
    };
    let wallet = val["wallet"].as_str().unwrap_or(raw_addr);
    let mut lines = vec![format!("🔎 {} · {}", venue.to_ascii_uppercase(), wallet)];
    let mut metrics = Vec::new();
    if let Some(rp) = val["realizedPnlUsd"].as_f64() {
        metrics.push(format!("Realized {:+.0}", rp));
    }
    let upnl = val["unrealizedPnlUsd"].as_f64().unwrap_or(0.0);
    metrics.push(format!("Unrealized {:+.0}", upnl));
    if let Some(wr) = val["winRate"].as_f64() {
        let w = val["wins"].as_u64().unwrap_or(0);
        let l = val["losses"].as_u64().unwrap_or(0);
        metrics.push(format!("WR {:.1}% ({w}W/{l}L)", wr * 100.0));
    }
    if let Some(eq) = val["accountValueUsd"].as_f64() {
        metrics.push(format!("Collat/Cap ${:.0}", eq));
    }
    lines.push(metrics.join(" · "));

    if let Some(positions) = val["positions"].as_array()
        && !positions.is_empty()
    {
        lines.push(format!("Open positions ({}):", positions.len()));
        for p in positions.iter().take(6) {
            let coin = p["coin"].as_str().unwrap_or("?");
            let side = p["side"].as_str().unwrap_or("long").to_ascii_uppercase();
            let ntl = p["notionalUsd"].as_f64().unwrap_or(0.0);
            let entry = p["entryPx"].as_f64().unwrap_or(0.0);
            let pu = p["unrealizedPnl"].as_f64().unwrap_or(0.0);
            lines.push(format!(
                "  • {coin} {side} ${:.0} @ {:.4} (uPnL {:+.0})",
                ntl, entry, pu
            ));
        }
    } else {
        lines.push("No active open positions reported right now.".into());
    }
    if let Some(note) = val["note"].as_str() {
        lines.push(note.to_string());
    }
    lines.join("\n")
}

/// `GET /api/whales/wallets/dex/{venue}/{address}`
pub async fn get_dex_wallet_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((venue, address)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let client_key = limits::client(&headers).unwrap_or_else(|| "local".to_string());
    if !state.limits.take(limits::LONG_SHORT, &client_key) {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many DEX wallet profile requests; wait a moment".into(),
        ));
    }
    let val = state
        .dex_intel
        .wallet_profile(&state.pool, &venue, &address)
        .await?;
    Ok(Json(val))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_gmx_account_stats_and_live_positions_at_e30_scale() {
        let stats_json = json!({
            "data": {
                "accountStats": [{
                    "account": "0x92812499fF2c040f93121Aab684680a6e603C4A7",
                    "wins": 24,
                    "losses": 10,
                    "realizedPnl": "10386401571951048245614294662026249731",
                    "volume": "1002541060284225818006504142940000000000",
                    "maxCapital": "3454274937220425076450321942649889200"
                }]
            }
        });
        let stats = parse_gmx_account_stats(&stats_json);
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].wins, 24);
        assert_eq!(stats[0].losses, 10);
        assert!((stats[0].realized_pnl_usd - 10_386_401.57).abs() < 10.0);
        assert!((stats[0].max_capital_usd - 3_454_274.93).abs() < 10.0);

        let pos_json = json!({
            "data": {
                "positions": [{
                    "account": "0x9dd1497FF0775bab1FAEb45ea270F66b11496dDf",
                    "market": "0x70d95587d40A2caf56bd97485aB3Eec10Bee6336",
                    "isLong": false,
                    "sizeInUsd": "2740036319804276261773871239793317290",
                    "entryPrice": "3425431454501965",
                    "leverage": "12171",
                    "realizedPnl": "69602357716485381436467276491421949",
                    "unrealizedPnl": "1595285129010137877529744598507598402"
                }]
            }
        });
        let pos = parse_gmx_positions(&pos_json);
        assert_eq!(pos.len(), 1);
        assert_eq!(pos[0].1.coin, "ETH");
        assert_eq!(pos[0].1.side, "short");
        assert!((pos[0].1.notional_usd - 2_740_036.32).abs() < 10.0);
        assert!((pos[0].1.entry_px - 3_425.43).abs() < 1.0);
        assert!((pos[0].1.leverage.unwrap() - 1.2171).abs() < 0.01);
        assert!((pos[0].1.unrealized_pnl - 1_595_285.13).abs() < 10.0);
    }

    #[test]
    fn parses_lighter_account_and_drift_wallet_profiles() {
        let lighter = json!({
            "code": 200,
            "accounts": [{
                "collateral": "33749.98",
                "l1_address": "0x65a565a9d11a4D3bA1243Be50379cf2e265cdeA6",
                "positions": [{
                    "symbol": "ETH",
                    "sign": 1,
                    "position": "10.0",
                    "avg_entry_price": "3200.0",
                    "position_value": "32500.0",
                    "unrealized_pnl": "500.0",
                    "realized_pnl": "1200.0",
                    "liquidation_price": "2800.0",
                    "initial_margin_fraction": "5.0"
                }]
            }]
        });
        let lp = parse_lighter_account(&lighter, "lighter#42", 1_000).unwrap();
        assert_eq!(lp.positions.len(), 1);
        assert_eq!(lp.positions[0].coin, "ETH");
        assert_eq!(lp.positions[0].side, "long");
        assert!((lp.positions[0].leverage.unwrap() - 20.0).abs() < 0.01);
        assert!((lp.account_value_usd.unwrap() - 33_749.98).abs() < 0.1);

        let w = "FMwsA6peMyCjngxFHDDjxWT1k4SkqCkCWcEttgn5M9MC";
        let settle = json!({
            "records": [
                { "pnl": "120.5" },
                { "pnl": "-40.0" },
                { "pnl": "85.0" }
            ]
        });
        let trades = json!({
            "records": [{
                "ts": 1_700_000_000,
                "symbol": "SOL-PERP",
                "oraclePrice": "180.0",
                "quoteAssetAmountFilled": "18000.0",
                "baseAssetAmountFilled": "100.0",
                "taker": w,
                "takerExistingBaseAssetAmount": "50.0",
                "takerExistingQuoteEntryAmount": "8500.0",
                "takerOrderDirection": "long"
            }]
        });
        let dp = parse_drift_wallet(&settle, &trades, w, 2_000);
        assert_eq!(dp.wins, Some(2));
        assert_eq!(dp.losses, Some(1));
        assert!((dp.realized_pnl_usd.unwrap() - 165.5).abs() < 1e-6);
        assert_eq!(dp.positions.len(), 1);
        assert_eq!(dp.positions[0].coin, "SOL");
        assert!((dp.positions[0].notional_usd - 27_000.0).abs() < 1.0);
    }

    #[test]
    fn eip55_checksum_matches_official_ethereum_vectors() {
        assert_eq!(
            eip55_checksum("0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed"),
            "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"
        );
        assert_eq!(
            eip55_checksum("0xfb6916095ca1df60bb79ce92ce3ea74c37c5d359"),
            "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359"
        );
        assert_eq!(
            eip55_checksum("0x000000e374a7eb3a42e6b335c9d0a45f2f6256eb"),
            "0x000000E374a7Eb3A42E6B335C9D0a45F2f6256EB"
        );
    }

    #[test]
    fn decode_json_bytes_rejects_oversized_and_gzip_bomb_payloads() {
        let huge = vec![b' '; MAX_HTTP_BYTES + 16];
        assert!(decode_json_bytes(&huge).is_err());

        // Construct a highly compressible >16 MiB payload gzipped into <50 KiB (gzip bomb).
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        let block = vec![b' '; 65_536];
        for _ in 0..((MAX_DECOMPRESSED_BYTES / 65_536) + 2) {
            enc.write_all(&block).unwrap();
        }
        let gz = enc.finish().unwrap();
        assert!(gz.len() < MAX_HTTP_BYTES);
        assert!(decode_json_bytes(&gz).is_err(), "gzip bomb exceeding 16 MiB must be rejected");
    }

    #[test]
    fn normalizes_short_and_canonical_dex_venue_aliases() {
        assert_eq!(normalize_dex_venue("gmx"), Some("gmx-perp"));
        assert_eq!(normalize_dex_venue("GMX-PERP"), Some("gmx-perp"));
        assert_eq!(normalize_dex_venue("lighter"), Some("lighter-perp"));
        assert_eq!(normalize_dex_venue("drift"), Some("drift-perp"));
        assert_eq!(normalize_dex_venue("binance"), None);
    }
}
