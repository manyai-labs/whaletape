/** Tiny zero-dependency canonical coin normalization shared by Wallet Overlays, Backtester, and API helpers. */

/** Canonicalize a Hyperliquid/perp coin ticker matching Rust `canonical_coin`:
 *  - strips HIP-3 `dex:` prefix (e.g. `xyz:BTC` -> `BTC`)
 *  - expands lowercase `k` prefix ONLY when followed by uppercase letters (e.g. `kPEPE` -> `1000PEPE`, leaving `kaito`/`KAS` intact)
 *  - normalizes suffix `1000` tickers (e.g. Bybit `PEPE1000` -> `1000PEPE`) */
export function canonicalCoin(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return '';
  const colon = trimmed.indexOf(':');
  const body = colon >= 0 ? trimmed.slice(colon + 1) : trimmed;
  if (body.length > 1 && body[0] === 'k') {
    const rest = body.slice(1);
    if (/^[A-Z0-9]+$/.test(rest) && /[A-Z]/.test(rest)) {
      return `1000${rest}`;
    }
  }
  const upper = body.toUpperCase();
  const suffix1000 = /^([A-Z]{2,12})1000$/.exec(upper);
  if (suffix1000) return `1000${suffix1000[1]}`;
  return upper;
}

const QUOTE_RE = /(USDT|USDC|USD|BUSD|FDUSD|EUR|GBP|BTC|ETH)$/;

/** Extract a multiplier-preserving canonical coin key from a Tradoor market id or ticker
 *  so 1000x contracts (`binance-perp:1000PEPEUSDT`, `hyperliquid-perp:kPEPEUSD`, `bybit-perp:PEPE1000USDT`)
 *  all map to `1000PEPE`, while 1x spot (`binance-spot:PEPEUSDT`) stays `PEPE` and never mis-plots at 1000x scale. */
export function overlayCoinFromMarket(marketOrCoin: string): string {
  const trimmed = marketOrCoin.trim();
  if (!trimmed) return '';
  const colon = trimmed.indexOf(':');
  if (colon < 0) return canonicalCoin(trimmed);
  let sym = trimmed.slice(colon + 1).replace(/[-_/]/g, '');
  // Preserve lowercase `k` prefix before stripping quote currency (e.g. `kPEPEUSD` -> `kPEPE`)
  const kMatch = /^(k[A-Z0-9]+?)(USDT|USDC|USD|PERP)$/.exec(sym);
  if (kMatch) return canonicalCoin(kMatch[1]!);
  sym = sym.toUpperCase().replace(/PERP$/, '');
  const base = sym.replace(QUOTE_RE, '') || sym;
  return canonicalCoin(base);
}
