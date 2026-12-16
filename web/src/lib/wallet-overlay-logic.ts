/** Pure logic & geometry helpers for Wallet Chart Overlays (simulated backtest trades & pinned live wallet levels). */

import { canonicalCoin } from './wallet-backtest.ts';
import type { WalletCopyTrade, WalletProfilePosition } from './whale-intel-types.ts';

export interface WalletOverlayTrade {
  id: number;
  coin: string;
  side: 'long' | 'short';
  entryTime: number;
  exitTime: number;
  entryPx: number;
  exitPx: number;
  notionalUsd: number;
  netPnlUsd: number;
  returnPct: number;
  exitReason: string;
}

export interface WalletOverlayLevel {
  coin: string;
  side: 'long' | 'short';
  kind: 'entry' | 'liq';
  price: number;
  notionalUsd: number;
  label: string;
}

export interface WalletChartOverlay {
  id: string;
  title: string;
  /** Primary canonical coin focus (e.g. 'BTC') for 1-click jump. */
  focusCoin: string;
  /** Optional time window [fromMs, toMs] spanning the overlay's primary trades. */
  focusSpan?: readonly [fromMs: number, toMs: number];
  trades: readonly WalletOverlayTrade[];
  levels: readonly WalletOverlayLevel[];
}

export interface FilteredWalletOverlay {
  id: string;
  title: string;
  focusCoin: string;
  trades: WalletOverlayTrade[];
  levels: WalletOverlayLevel[];
  hasAnyOnCoin: boolean;
  totalTrades: number;
  totalLevels: number;
}

/** Build a chart overlay from a wallet's live open Hyperliquid positions (entry + liquidation lines). */
export function buildWalletProfileOverlay(
  wallet: string,
  displayName: string | null | undefined,
  positions: readonly Pick<WalletProfilePosition, 'coin' | 'side' | 'entryPx' | 'liquidationPx' | 'notionalUsd'>[],
): WalletChartOverlay {
  const short = wallet.length > 14 ? `${wallet.slice(0, 6)}…${wallet.slice(-4)}` : wallet;
  const label = (displayName ?? '').trim() || short;
  const levels: WalletOverlayLevel[] = [];
  const sorted = [...positions].sort((a, b) => b.notionalUsd - a.notionalUsd);
  let focusCoin = '';

  for (const pos of sorted) {
    const coin = canonicalCoin(pos.coin);
    if (!coin) continue;
    if (!focusCoin) focusCoin = coin;
    if (Number.isFinite(pos.entryPx) && pos.entryPx > 0) {
      levels.push({
        coin,
        side: pos.side,
        kind: 'entry',
        price: pos.entryPx,
        notionalUsd: pos.notionalUsd,
        label: `${label} ${pos.side === 'long' ? 'L' : 'S'} E`,
      });
    }
    if (pos.liquidationPx !== null && Number.isFinite(pos.liquidationPx) && pos.liquidationPx > 0) {
      levels.push({
        coin,
        side: pos.side,
        kind: 'liq',
        price: pos.liquidationPx,
        notionalUsd: pos.notionalUsd,
        label: `${label} LIQ`,
      });
    }
  }

  return {
    id: `wallet:${wallet.toLowerCase()}`,
    title: label,
    focusCoin,
    trades: [],
    levels,
  };
}

/** Build a chart overlay from simulated Wallet-Follow Backtest trades.
 *  Picks the most actively traded coin as `focusCoin` and computes its `[minEntry, maxExit]` span. */
export function buildBacktestOverlay(
  title: string,
  trades: readonly WalletCopyTrade[],
  preferredCoin?: string,
): WalletChartOverlay {
  const normalized: WalletOverlayTrade[] = [];
  const counts = new Map<string, number>();

  for (const t of trades) {
    const coin = canonicalCoin(t.coin);
    if (!coin || !(t.entryPx > 0) || !(t.exitPx > 0)) continue;
    normalized.push({
      id: t.id,
      coin,
      side: t.side,
      entryTime: t.entryTime,
      exitTime: t.exitTime,
      entryPx: t.entryPx,
      exitPx: t.exitPx,
      notionalUsd: t.notionalUsd,
      netPnlUsd: t.netPnlUsd,
      returnPct: t.returnPct,
      exitReason: t.exitReason,
    });
    counts.set(coin, (counts.get(coin) ?? 0) + 1);
  }

  const pref = preferredCoin ? canonicalCoin(preferredCoin) : '';
  let focusCoin = pref && counts.has(pref) ? pref : '';
  if (!focusCoin) {
    let bestCount = -1;
    for (const [coin, cnt] of counts.entries()) {
      if (cnt > bestCount) {
        bestCount = cnt;
        focusCoin = coin;
      }
    }
  }

  let minT = Infinity;
  let maxT = -Infinity;
  for (const t of normalized) {
    if (t.coin !== focusCoin) continue;
    if (t.entryTime < minT) minT = t.entryTime;
    if (t.exitTime > maxT) maxT = t.exitTime;
  }

  return {
    id: `bt:${Date.now()}`,
    title,
    focusCoin,
    focusSpan: Number.isFinite(minT) && Number.isFinite(maxT) && maxT >= minT ? [minT, maxT] : undefined,
    trades: normalized,
    levels: [],
  };
}

/** Filter an active overlay down to the chart's current canonical coin. */
export function filterWalletOverlayForCoin(
  overlay: WalletChartOverlay | null,
  rawCoin: string,
): FilteredWalletOverlay | null {
  if (!overlay) return null;
  const coin = canonicalCoin(rawCoin);
  const trades = overlay.trades.filter((t) => canonicalCoin(t.coin) === coin);
  const levels = overlay.levels.filter((l) => canonicalCoin(l.coin) === coin);
  return {
    id: overlay.id,
    title: overlay.title,
    focusCoin: overlay.focusCoin,
    trades,
    levels,
    hasAnyOnCoin: trades.length > 0 || levels.length > 0,
    totalTrades: overlay.trades.length,
    totalLevels: overlay.levels.length,
  };
}

export interface ProjectedOverlayTrade {
  trade: WalletOverlayTrade;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  entryVisible: boolean;
  exitVisible: boolean;
}

/** Project visible coin trades into plot-relative SVG coordinates `[0..pw] × [0..ph]`. */
export function projectOverlayTrades(
  trades: readonly WalletOverlayTrade[],
  fromMs: number,
  toMs: number,
  pw: number,
  ph: number,
  topOffset: number,
  priceToGlobalY: (price: number) => number | null,
): ProjectedOverlayTrade[] {
  if (!(toMs > fromMs) || pw <= 0 || ph <= 0) return [];
  const span = toMs - fromMs;
  const out: ProjectedOverlayTrade[] = [];

  for (const trade of trades) {
    if (trade.exitTime < fromMs || trade.entryTime > toMs) continue;
    const gy1 = priceToGlobalY(trade.entryPx);
    const gy2 = priceToGlobalY(trade.exitPx);
    if (gy1 === null || gy2 === null) continue;
    const y1 = gy1 - topOffset;
    const y2 = gy2 - topOffset;
    if ((y1 < -20 && y2 < -20) || (y1 > ph + 20 && y2 > ph + 20)) continue;
    const x1 = ((trade.entryTime - fromMs) / span) * pw;
    const x2 = ((trade.exitTime - fromMs) / span) * pw;
    out.push({
      trade,
      x1,
      y1,
      x2,
      y2,
      entryVisible: x1 >= -8 && x1 <= pw + 8 && y1 >= -8 && y1 <= ph + 8,
      exitVisible: x2 >= -8 && x2 <= pw + 8 && y2 >= -8 && y2 <= ph + 8,
    });
    if (out.length >= 160) break;
  }
  return out;
}
