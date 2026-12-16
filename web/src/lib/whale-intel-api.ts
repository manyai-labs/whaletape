/** Lazy-only API client for Whale Intelligence: Smart Money Leaderboard, Wallet Profiles,
 *  Per-Wallet Telegram Watches, and Wallet-Follow Copy-Trade Backtester. */

import { catalog, json as apiJson } from './api';
import { isMarket } from './markets';
import type {
  LeaderboardSort,
  LeaderboardWindow,
  SmartLeaderboardSnapshot,
  WalletBacktestApiResponse,
  WalletBacktestConfig,
  WalletFill,
  WalletProfileSnapshot,
  WalletWatchesState,
  WalletWatchItem,
} from './whale-intel-types';

export function shortWallet(addr: string): string {
  const s = addr.trim();
  if (s.startsWith('lighter#') || s.length <= 14) return s;
  return `${s.slice(0, 6)}…${s.slice(-4)}`;
}

/** Resolve a canonical coin ticker (e.g. BTC, HYPE, PURR) to a real listed market in the catalog,
 *  preferring Binance Perp when listed and falling back cleanly to Hyperliquid Perp or any perp/spot match. */
export async function resolveCoinMarket(coin: string): Promise<string | null> {
  const upper = coin.trim().toUpperCase();
  if (!upper) return null;
  const bin = `binance-perp:${upper}USDT`;
  const hl = `hyperliquid-perp:${upper}USD`;
  try {
    const cat = await catalog();
    if (cat.byMarket.has(bin)) return bin;
    if (cat.byMarket.has(hl)) return hl;
    const anyPerp = cat.products.find((p) => p.kind === 'perp' && p.base.toUpperCase() === upper);
    if (anyPerp) return anyPerp.market;
    const anySpot = cat.products.find((p) => p.base.toUpperCase() === upper);
    if (anySpot) return anySpot.market;
  } catch {
    // Offline fallback: prefer Hyperliquid for HL-originated views
  }
  return isMarket(hl) ? hl : isMarket(bin) ? bin : null;
}

export function fetchSmartLeaderboard(opts: {
  window?: LeaderboardWindow;
  sort?: LeaderboardSort;
  minEquity?: number;
  limit?: number;
  q?: string;
} = {}): Promise<SmartLeaderboardSnapshot> {
  const p = new URLSearchParams();
  if (opts.window) p.set('window', opts.window);
  if (opts.sort) p.set('sort', opts.sort);
  if (opts.minEquity !== undefined && Number.isFinite(opts.minEquity) && opts.minEquity >= 0) {
    p.set('minAccountValue', String(opts.minEquity));
  }
  if (opts.limit) p.set('limit', String(opts.limit));
  if (opts.q?.trim()) p.set('q', opts.q.trim());
  const qs = p.toString();
  return apiJson<SmartLeaderboardSnapshot>(`/api/whales/leaderboard${qs ? `?${qs}` : ''}`);
}

export function fetchWalletProfile(address: string): Promise<WalletProfileSnapshot> {
  return apiJson<WalletProfileSnapshot>(`/api/whales/wallets/${encodeURIComponent(address)}`);
}

export function fetchWalletWatches(): Promise<WalletWatchesState> {
  return apiJson<WalletWatchesState>('/api/whales/wallet-watch');
}

export function saveWalletWatch(
  wallet: string,
  body: { label?: string; minUsd?: number; notify?: boolean },
): Promise<WalletWatchItem> {
  return apiJson<WalletWatchItem>(`/api/whales/wallet-watch/${encodeURIComponent(wallet)}`, {
    method: 'PUT',
    body,
  });
}

export function deleteWalletWatch(wallet: string): Promise<{ wallet: string; removed: boolean }> {
  return apiJson<{ wallet: string; removed: boolean }>(`/api/whales/wallet-watch/${encodeURIComponent(wallet)}`, {
    method: 'DELETE',
  });
}

export function fetchWalletFills(
  address: string,
  days = 30,
  coin?: string,
): Promise<{ wallet: string; days: number; fromMs: number; toMs: number; count: number; fills: WalletFill[] }> {
  const p = new URLSearchParams({ days: String(days) });
  if (coin?.trim()) p.set('coin', coin.trim());
  return apiJson(`/api/whales/wallets/${encodeURIComponent(address)}/fills?${p.toString()}`);
}

export function runWalletBacktest(req: {
  wallets: string[];
  days: number;
  config: WalletBacktestConfig;
  includeRaw?: boolean;
}): Promise<WalletBacktestApiResponse> {
  return apiJson<WalletBacktestApiResponse>('/api/whales/backtest', {
    method: 'POST',
    body: { ...req, includeRaw: req.includeRaw ?? true },
  });
}
