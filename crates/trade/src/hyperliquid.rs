//! Hyperliquid's "L1 actions" — orders, cancels, changes, leverage — signed as
//! its own SDK signs them (hyperliquid-python-sdk `sign_l1_action`).
//!
//! The action is packed as MessagePack by the caller, then hashed with the
//! nonce after it (8 bytes, big-endian), a vault's address or a zero byte, and
//! an expiry if there is one. That hash is the `connectionId` of a "phantom
//! agent", `source` "a" on mainnet and "b" on testnet, signed as EIP-712 in the
//! domain `Exchange`, version 1, chain 1337.

use crate::{domain, keccak, keccak_parts, typed_digest};

/// The hash of a packed action, its nonce, a vault it acts for, and an expiry.
pub fn action_hash(packed: &[u8], nonce: u64, vault: Option<&[u8; 20]>, expires_after: Option<u64>) -> [u8; 32] {
    let mut data = Vec::with_capacity(packed.len() + 38);
    data.extend_from_slice(packed);
    data.extend_from_slice(&nonce.to_be_bytes());
    match vault {
        None => data.push(0),
        Some(v) => {
            data.push(1);
            data.extend_from_slice(v);
        }
    }
    if let Some(t) = expires_after {
        data.push(0);
        data.extend_from_slice(&t.to_be_bytes());
    }
    keccak(&data)
}

/// What a trading key signs for an action of that hash.
pub fn agent_digest(connection: &[u8; 32], mainnet: bool) -> [u8; 32] {
    let ty = keccak(b"Agent(string source,bytes32 connectionId)");
    let source = keccak(if mainnet { b"a" } else { b"b" });
    let message = keccak_parts(&[&ty, &source, connection]);
    typed_digest(&domain("Exchange", "1", 1337), &message)
}

/// The digest to sign for a packed action: its hash, then as the phantom agent.
pub fn l1_digest(packed: &[u8], nonce: u64, vault: Option<&[u8; 20]>, expires_after: Option<u64>, mainnet: bool) -> [u8; 32] {
    agent_digest(&action_hash(packed, nonce, vault, expires_after), mainnet)
}

/// Minimal deterministic MessagePack value matching `hyperliquid-python-sdk`'s `msgpack.packb`
/// key ordering for L1 actions (order, cancel, cancelByCloid, updateLeverage).
#[derive(Debug, Clone)]
pub enum MsgPack<'a> {
    Str(&'a str),
    Uint(u64),
    Bool(bool),
    Arr(Vec<MsgPack<'a>>),
    Map(Vec<(&'a str, MsgPack<'a>)>),
}

/// Encode a `MsgPack` value into `out` in canonical `msgpack.packb` byte order.
pub fn pack_msgpack(v: &MsgPack<'_>, out: &mut Vec<u8>) {
    match v {
        MsgPack::Str(s) => {
            let n = s.len();
            if n < 32 {
                out.push(0xa0 | n as u8);
            } else if n <= 0xff {
                out.push(0xd9);
                out.push(n as u8);
            } else if n <= 0xffff {
                out.push(0xda);
                out.extend_from_slice(&(n as u16).to_be_bytes());
            } else {
                out.push(0xdb);
                out.extend_from_slice(&(n as u32).to_be_bytes());
            }
            out.extend_from_slice(s.as_bytes());
        }
        MsgPack::Uint(n) => match *n {
            0..=0x7f => out.push(*n as u8),
            0x80..=0xff => out.extend_from_slice(&[0xcc, *n as u8]),
            0x100..=0xffff => {
                out.push(0xcd);
                out.extend_from_slice(&(*n as u16).to_be_bytes());
            }
            0x1_0000..=0xffff_ffff => {
                out.push(0xce);
                out.extend_from_slice(&(*n as u32).to_be_bytes());
            }
            _ => {
                out.push(0xcf);
                out.extend_from_slice(&n.to_be_bytes());
            }
        },
        MsgPack::Bool(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
        MsgPack::Arr(items) => {
            let n = items.len();
            if n < 16 {
                out.push(0x90 | n as u8);
            } else if n <= 0xffff {
                out.push(0xdc);
                out.extend_from_slice(&(n as u16).to_be_bytes());
            } else {
                out.push(0xdd);
                out.extend_from_slice(&(n as u32).to_be_bytes());
            }
            for item in items {
                pack_msgpack(item, out);
            }
        }
        MsgPack::Map(entries) => {
            let n = entries.len();
            if n < 16 {
                out.push(0x80 | n as u8);
            } else if n <= 0xffff {
                out.push(0xde);
                out.extend_from_slice(&(n as u16).to_be_bytes());
            } else {
                out.push(0xdf);
                out.extend_from_slice(&(n as u32).to_be_bytes());
            }
            for (k, val) in entries {
                pack_msgpack(&MsgPack::Str(k), out);
                pack_msgpack(val, out);
            }
        }
    }
}

/// Pack a `MsgPack` value into a freshly allocated byte vector.
pub fn pack(v: &MsgPack<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    pack_msgpack(v, &mut out);
    out
}

/// Hyperliquid perpetual price rounding: at most 5 significant figures and at most `6 - sz_decimals`
/// fractional digits (whole numbers when `>= 100_000`).
pub fn round_price(px: f64, sz_decimals: u32) -> f64 {
    if !px.is_finite() || px <= 0.0 {
        return 0.0;
    }
    if px >= 1e5 {
        return px.round();
    }
    let max_dec = 6u32.saturating_sub(sz_decimals) as i32;
    let mag = px.log10().floor() as i32;
    let sig_dec = (4 - mag).max(0);
    let dec = sig_dec.min(max_dec).max(0);
    let scale = 10f64.powi(dec);
    (px * scale).round() / scale
}

/// Floor size down to `sz_decimals` so a notional-capped order never overshoots its USD limit.
pub fn round_size(sz: f64, sz_decimals: u32) -> f64 {
    if !sz.is_finite() || sz <= 0.0 {
        return 0.0;
    }
    let scale = 10f64.powi(sz_decimals.min(8) as i32);
    ((sz * scale) + 1e-9).floor() / scale
}

/// Hyperliquid `float_to_wire`: up to 8 decimals, no trailing zeros, never `-0`.
pub fn to_wire(x: f64) -> String {
    if !x.is_finite() {
        return "0".to_string();
    }
    let raw = format!("{x:.8}");
    let trimmed = raw.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() || trimmed == "-0" {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Format a 32-byte big-endian signature component (`r` or `s`) as Hyperliquid's `0x`-prefixed
/// hex without redundant leading zeros.
pub fn hex_word(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    let trimmed = hex.trim_start_matches('0');
    if trimmed.is_empty() {
        "0x0".to_string()
    } else {
        format!("0x{trimmed}")
    }
}
