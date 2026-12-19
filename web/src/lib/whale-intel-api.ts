/** Lazy-only API client for Whale Intelligence: Smart Money Leaderboard, Wallet Profiles,
 *  Per-Wallet Telegram Watches, and Wallet-Follow Copy-Trade Backtester. */

import { ApiError, catalog, isSignedOut, json as apiJson } from './api';
import { isMarket } from './markets';
import { authHeaders, SIGNED_OUT, startOver } from './owner';
import { canonicalCoin } from './whale-coin';
import type {
  BacktestVenue,
  ConsensusFlipRecord,
  DexWalletProfileSnapshot,
  LeaderboardSort,
  LeaderboardWindow,
  LiquidityMagnetMap,
  MarketRegimeSnapshot,
  MultiVenueLeaderboardSnapshot,
  ShadowPromotionStatus,
  ShadowStrategiesResponse,
  ShadowStrategySummary,
  ShadowTradeItem,
  ShieldStatusSnapshot,
  SmartCohortsResponse,
  SmartLeaderboardSnapshot,
  StressTestSuiteReport,
  TradingPolicyResponse,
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

/** Resolve a canonical coin ticker (e.g. BTC, HYPE, kPEPE -> 1000PEPE) to a real listed market in the catalog,
 *  preferring Binance Perp when listed and falling back cleanly to Hyperliquid Perp or any perp/spot match. */
export async function resolveCoinMarket(coin: string): Promise<string | null> {
  const upper = canonicalCoin(coin);
  if (!upper) return null;
  const bin = `binance-perp:${upper}USDT`;
  const hl = `hyperliquid-perp:${upper}USD`;
  try {
    const cat = await catalog();
    if (cat.byMarket.has(bin)) return bin;
    if (cat.byMarket.has(hl)) return hl;
    const anyPerp = cat.products.find((p) => p.kind === 'perp' && canonicalCoin(p.base) === upper);
    if (anyPerp) return anyPerp.market;
    const anySpot = cat.products.find((p) => canonicalCoin(p.base) === upper);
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

export function fetchSmartCohorts(coin?: string): Promise<SmartCohortsResponse> {
  const qs = coin?.trim() ? `?coin=${encodeURIComponent(coin.trim())}` : '';
  return apiJson<SmartCohortsResponse>(`/api/whales/cohorts${qs}`);
}

export function fetchWalletProfile(address: string): Promise<WalletProfileSnapshot> {
  return apiJson<WalletProfileSnapshot>(`/api/whales/wallets/${encodeURIComponent(address)}`);
}

export function fetchDexWalletProfile(venue: string, address: string): Promise<DexWalletProfileSnapshot> {
  return apiJson<DexWalletProfileSnapshot>(
    `/api/whales/wallets/dex/${encodeURIComponent(venue)}/${encodeURIComponent(address)}`,
  );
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
  venue?: BacktestVenue;
  cohort?: string;
  cohortCoin?: string;
  days: number;
  config: WalletBacktestConfig;
  includeRaw?: boolean;
}): Promise<WalletBacktestApiResponse> {
  return apiJson<WalletBacktestApiResponse>('/api/whales/backtest', {
    method: 'POST',
    body: { ...req, includeRaw: req.includeRaw ?? true },
  });
}

export function fetchShadowStrategies(): Promise<ShadowStrategiesResponse> {
  return apiJson<ShadowStrategiesResponse>('/api/whales/shadow-strategies');
}

export function createShadowStrategy(body: {
  name?: string;
  wallets: string[];
  mode: 'mirror' | 'inverse';
  sizing: 'fixed_pct' | 'fixed_usd';
  sizeValue: number;
  leverage: number;
  slippageBps: number;
  feeBps: number;
  stopLossPct: number | null;
  takeProfitPct: number | null;
  coins: string[];
  minConsensus: number;
  initialCapital: number;
  notifyTelegram?: boolean;
  cohort?: string;
  cohortCoin?: string;
  rebalanceHours?: number;
}): Promise<ShadowStrategySummary> {
  return apiJson<ShadowStrategySummary>('/api/whales/shadow-strategies', {
    method: 'POST',
    body,
  });
}

export function patchShadowStrategy(
  id: number,
  body: { active?: boolean; name?: string; notifyTelegram?: boolean },
): Promise<{ id: number; updated: boolean }> {
  return apiJson<{ id: number; updated: boolean }>(`/api/whales/shadow-strategies/${id}`, {
    method: 'PATCH',
    body,
  });
}

export function deleteShadowStrategy(id: number): Promise<{ id: number; removed: boolean }> {
  return apiJson<{ id: number; removed: boolean }>(`/api/whales/shadow-strategies/${id}`, {
    method: 'DELETE',
  });
}

export function fetchShadowTrades(id: number): Promise<{ strategyId: number; trades: ShadowTradeItem[] }> {
  return apiJson<{ strategyId: number; trades: ShadowTradeItem[] }>(`/api/whales/shadow-strategies/${id}/trades`);
}

export function fetchShadowPromotion(id: number): Promise<ShadowPromotionStatus> {
  return apiJson<ShadowPromotionStatus>(`/api/whales/shadow-strategies/${id}/promotion`);
}

export async function promoteShadowStrategy(
  id: number,
  body: {
    liveMaxNotionalUsd?: number;
    liveDailyLossCapUsd?: number;
    confirm?: string;
    allowDryRunPreview?: boolean;
  },
  adminToken?: string,
): Promise<ShadowPromotionStatus> {
  const headers: Record<string, string> = {
    ...authHeaders(),
    'content-type': 'application/json',
  };
  if (adminToken?.trim()) {
    headers.authorization = `Bearer ${adminToken.trim()}`;
  }
  let res: Response;
  try {
    res = await fetch(`/api/whales/shadow-strategies/${id}/promote`, {
      method: 'POST',
      headers,
      body: JSON.stringify(body),
    });
  } catch {
    throw new ApiError(0, 'the WhaleTape server is not reachable');
  }
  const text = await res.text();
  let parsed: (ShadowPromotionStatus & { error?: string }) | null = null;
  if (text) {
    try {
      parsed = JSON.parse(text) as ShadowPromotionStatus & { error?: string };
    } catch {
      throw new ApiError(res.status, res.status >= 500 ? 'the WhaleTape server is not reachable' : `unexpected response (${res.status})`);
    }
  }
  if (isSignedOut(res.status, parsed)) startOver(SIGNED_OUT);
  if (!res.ok || !parsed) {
    throw new ApiError(res.status, typeof parsed?.error === 'string' ? parsed.error : `request failed (${res.status})`);
  }
  return parsed;
}

export function demoteShadowStrategy(id: number): Promise<{ id: number; liveEnabled: boolean; demoted: boolean }> {
  return apiJson<{ id: number; liveEnabled: boolean; demoted: boolean }>(`/api/whales/shadow-strategies/${id}/demote`, {
    method: 'POST',
    body: {},
  });
}

export function fetchMultiVenueLeaderboard(opts: {
  hours?: number;
  venue?: string;
  limit?: number;
  q?: string;
} = {}): Promise<MultiVenueLeaderboardSnapshot> {
  const p = new URLSearchParams();
  if (opts.hours) p.set('hours', String(opts.hours));
  if (opts.venue && opts.venue !== 'all') p.set('venue', opts.venue);
  if (opts.limit) p.set('limit', String(opts.limit));
  if (opts.q?.trim()) p.set('q', opts.q.trim());
  const qs = p.toString();
  return apiJson<MultiVenueLeaderboardSnapshot>(`/api/whales/leaderboard/multi${qs ? `?${qs}` : ''}`);
}

export function fetchConsensusFlips(hours = 24, limit = 20): Promise<{ hours: number; flips: ConsensusFlipRecord[] }> {
  const p = new URLSearchParams({ hours: String(hours), limit: String(limit) });
  return apiJson<{ hours: number; flips: ConsensusFlipRecord[] }>(`/api/whales/consensus-flips?${p.toString()}`);
}

export function fetchLiquidityMagnetMap(coin: string): Promise<LiquidityMagnetMap> {
  const p = new URLSearchParams({ coin: coin.trim().toUpperCase() });
  return apiJson<LiquidityMagnetMap>(`/api/whales/liquidity-map?${p.toString()}`);
}

export function fetchMarketRegime(coin: string): Promise<MarketRegimeSnapshot> {
  const p = new URLSearchParams({ coin: canonicalCoin(coin) });
  return apiJson<MarketRegimeSnapshot>(`/api/whales/regime?${p.toString()}`);
}

export function fetchShieldStatus(): Promise<ShieldStatusSnapshot> {
  return apiJson<ShieldStatusSnapshot>('/api/live-exec/status');
}

export function fetchTradingPolicy(): Promise<TradingPolicyResponse> {
  return apiJson<TradingPolicyResponse>('/api/live-exec/policy');
}

export function fetchStressTestSuite(): Promise<StressTestSuiteReport> {
  return apiJson<StressTestSuiteReport>('/api/live-exec/stress-test');
}
