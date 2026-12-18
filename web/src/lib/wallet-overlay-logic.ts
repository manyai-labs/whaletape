/** Pure logic & geometry helpers for Wallet Chart Overlays (simulated backtest trades & pinned live wallet levels). */

import { canonicalCoin, overlayCoinFromMarket } from './whale-coin.ts';
import type { EquityPoint, ShadowTradeItem, WalletCopyTrade, WalletProfilePosition } from './whale-intel-types.ts';

export { canonicalCoin, overlayCoinFromMarket };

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
  trader: string;
  label: string;
}

export interface WalletChartOverlay {
  id: string;
  title: string;
  /** Primary canonical coin focus (e.g. 'BTC', '1000PEPE') for 1-click jump. */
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

function cleanTraderName(displayName: string | null | undefined, wallet: string): string {
  const short = wallet.length > 14 ? `${wallet.slice(0, 6)}…${wallet.slice(-4)}` : wallet;
  const raw = (displayName ?? '').trim();
  if (!raw || raw === short) return short;
  if (raw.startsWith('HL Whale ')) return raw.slice('HL Whale '.length).trim() || short;
  return raw;
}

/** Build a chart overlay from a wallet's live open Hyperliquid positions (entry + liquidation lines). */
export function buildWalletProfileOverlay(
  wallet: string,
  displayName: string | null | undefined,
  positions: readonly Pick<WalletProfilePosition, 'coin' | 'side' | 'entryPx' | 'liquidationPx' | 'notionalUsd'>[],
  preferredCoin?: string,
): WalletChartOverlay {
  const trader = cleanTraderName(displayName, wallet);
  const levels: WalletOverlayLevel[] = [];
  const sorted = [...positions].sort((a, b) => b.notionalUsd - a.notionalUsd);
  let focusCoin = preferredCoin ? canonicalCoin(preferredCoin) : '';

  for (const pos of sorted) {
    const coin = canonicalCoin(pos.coin);
    if (!coin) continue;
    if (!focusCoin) focusCoin = coin;
    const notionalUsd = Number.isFinite(pos.notionalUsd) ? Math.max(0, pos.notionalUsd) : 0;
    if (Number.isFinite(pos.entryPx) && pos.entryPx > 0) {
      levels.push({
        coin,
        side: pos.side,
        kind: 'entry',
        price: pos.entryPx,
        notionalUsd,
        trader,
        label: `${trader} ${pos.side === 'long' ? 'L' : 'S'} E`,
      });
    }
    if (pos.liquidationPx !== null && Number.isFinite(pos.liquidationPx) && pos.liquidationPx > 0) {
      levels.push({
        coin,
        side: pos.side,
        kind: 'liq',
        price: pos.liquidationPx,
        notionalUsd,
        trader,
        label: `${trader} LIQ`,
      });
    }
  }

  return {
    id: `wallet:${wallet.toLowerCase()}`,
    title: trader,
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
  idOverride?: string,
): WalletChartOverlay {
  const normalized: WalletOverlayTrade[] = [];
  const counts = new Map<string, number>();

  for (const t of trades) {
    const coin = canonicalCoin(t.coin);
    if (
      !coin ||
      !Number.isFinite(t.entryPx) ||
      !Number.isFinite(t.exitPx) ||
      !Number.isFinite(t.entryTime) ||
      !Number.isFinite(t.exitTime) ||
      t.entryPx <= 0 ||
      t.exitPx <= 0
    ) {
      continue;
    }
    normalized.push({
      id: t.id,
      coin,
      side: t.side,
      entryTime: t.entryTime,
      exitTime: t.exitTime,
      entryPx: t.entryPx,
      exitPx: t.exitPx,
      notionalUsd: Number.isFinite(t.notionalUsd) ? t.notionalUsd : 0,
      netPnlUsd: Number.isFinite(t.netPnlUsd) ? t.netPnlUsd : 0,
      returnPct: Number.isFinite(t.returnPct) ? t.returnPct : 0,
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
    id: idOverride ?? `bt:${Date.now()}`,
    title,
    focusCoin,
    focusSpan: Number.isFinite(minT) && Number.isFinite(maxT) && maxT >= minT ? [minT, maxT] : undefined,
    trades: normalized,
    levels: [],
  };
}

/** Filter an active overlay down to the chart's current multiplier-preserving canonical coin. */
export function filterWalletOverlayForCoin(
  overlay: WalletChartOverlay | null,
  rawCoinOrMarket: string,
): FilteredWalletOverlay | null {
  if (!overlay) return null;
  const coin = overlayCoinFromMarket(rawCoinOrMarket);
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

export interface ClippedSegment {
  x1: number;
  y1: number;
  x2: number;
  y2: number;
}

/** Liang-Barsky 2D line segment clipping against `[xmin, xmax] × [ymin, ymax]` so zoomed charts
 *  never emit 100,000px off-screen dashed SVG strokes. */
export function clipSegmentToBox(
  x1: number,
  y1: number,
  x2: number,
  y2: number,
  xmin: number,
  ymin: number,
  xmax: number,
  ymax: number,
): ClippedSegment | null {
  const dx = x2 - x1;
  const dy = y2 - y1;
  let t0 = 0;
  let t1 = 1;
  const checks: readonly [number, number][] = [
    [-dx, x1 - xmin],
    [dx, xmax - x1],
    [-dy, y1 - ymin],
    [dy, ymax - y1],
  ];
  for (const [p, q] of checks) {
    if (p === 0) {
      if (q < 0) return null;
    } else {
      const r = q / p;
      if (p < 0) {
        if (r > t1) return null;
        if (r > t0) t0 = r;
      } else {
        if (r < t0) return null;
        if (r < t1) t1 = r;
      }
    }
  }
  return {
    x1: x1 + t0 * dx,
    y1: y1 + t0 * dy,
    x2: x1 + t1 * dx,
    y2: y1 + t1 * dy,
  };
}

export interface ProjectedOverlayTrade {
  trade: WalletOverlayTrade;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  /** Viewport-clipped line coordinates for safe SVG dashed rendering. */
  line: ClippedSegment | null;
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
  if (
    !Number.isFinite(fromMs) ||
    !Number.isFinite(toMs) ||
    !Number.isFinite(pw) ||
    !Number.isFinite(ph) ||
    !Number.isFinite(topOffset) ||
    !(toMs > fromMs) ||
    pw <= 0 ||
    ph <= 0
  ) {
    return [];
  }
  const span = toMs - fromMs;
  const out: ProjectedOverlayTrade[] = [];

  for (const trade of trades) {
    if (!Number.isFinite(trade.entryTime) || !Number.isFinite(trade.exitTime)) continue;
    if (trade.exitTime < fromMs || trade.entryTime > toMs) continue;
    const gy1 = priceToGlobalY(trade.entryPx);
    const gy2 = priceToGlobalY(trade.exitPx);
    if (gy1 === null || gy2 === null || !Number.isFinite(gy1) || !Number.isFinite(gy2)) continue;
    const y1 = gy1 - topOffset;
    const y2 = gy2 - topOffset;
    const x1 = ((trade.entryTime - fromMs) / span) * pw;
    const x2 = ((trade.exitTime - fromMs) / span) * pw;
    const line = clipSegmentToBox(x1, y1, x2, y2, -16, -16, pw + 16, ph + 16);
    const entryVisible = x1 >= -8 && x1 <= pw + 8 && y1 >= -8 && y1 <= ph + 8;
    const exitVisible = x2 >= -8 && x2 <= pw + 8 && y2 >= -8 && y2 <= ph + 8;
    if (!line && !entryVisible && !exitVisible) continue;
    out.push({
      trade,
      x1,
      y1,
      x2,
      y2,
      line,
      entryVisible,
      exitVisible,
    });
    if (out.length >= 160) break;
  }
  return out;
}

export interface PlacedPinnedLevel {
  level: WalletOverlayLevel;
  y: number;
  labelY: number;
}

/** Clamp and vertically de-collide pinned wallet level badges within `[2 .. ph - 18]`. */
export function layoutPinnedLevels(
  items: readonly { level: WalletOverlayLevel; y: number }[],
  ph: number,
  minGap = 18,
): PlacedPinnedLevel[] {
  if (items.length === 0 || !Number.isFinite(ph) || ph < 20) return [];
  const maxTop = Math.max(2, ph - 18);
  const sorted = [...items].sort((a, b) => a.y - b.y);
  const placed: PlacedPinnedLevel[] = [];
  for (const item of sorted) {
    let labelY = Math.min(maxTop, Math.max(2, item.y - 8));
    if (placed.length > 0) {
      const prev = placed[placed.length - 1]!;
      if (labelY < prev.labelY + minGap) {
        labelY = Math.min(maxTop, prev.labelY + minGap);
      }
    }
    placed.push({ level: item.level, y: item.y, labelY });
  }
  // Backward pass if bottom clamping stacked the last badges
  for (let i = placed.length - 2; i >= 0; i--) {
    const cur = placed[i]!;
    const next = placed[i + 1]!;
    if (cur.labelY > next.labelY - minGap) {
      cur.labelY = Math.max(2, next.labelY - minGap);
    }
  }
  return placed;
}

export interface ShadowEquitySeries {
  points: EquityPoint[];
  peakEquity: number;
  maxDrawdownPct: number;
  liveCount: number;
  liveNotionalSum: number;
}

/** Build a chronological MTM equity & drawdown curve from a shadow strategy's trade ledger.
 *  When `realizedPnlUsd` is provided and older trades were truncated by the 500-row API cap,
 *  anchors the visible curve's starting point so the curve ends cleanly at `mtmEquity`. */
export function buildShadowEquityCurve(
  initialCapital: number,
  createdAt: number,
  mtmEquity: number,
  trades: readonly ShadowTradeItem[],
  nowMs = Date.now(),
  realizedPnlUsd?: number,
): ShadowEquitySeries {
  const init = Number.isFinite(initialCapital) && initialCapital > 0 ? initialCapital : 10_000;
  const safeNow = Number.isFinite(nowMs) && nowMs > 0 ? nowMs : Date.now();
  const safeTs = (ts: number | null | undefined, fallback: number): number =>
    typeof ts === 'number' && Number.isFinite(ts) && ts > 0 ? ts : fallback;

  const closed = [...trades]
    .filter((t) => t.status === 'closed' && Number.isFinite(t.netPnlUsd))
    .sort((a, b) => safeTs(a.closedAt ?? a.openedAt, 0) - safeTs(b.closedAt ?? b.openedAt, 0) || a.id - b.id);

  let liveCount = 0;
  let liveNotionalSum = 0;
  for (const t of trades) {
    if (t.liveSubmitted) {
      liveCount++;
      if (Number.isFinite(t.liveNotionalUsd ?? 0)) liveNotionalSum += Math.max(0, t.liveNotionalUsd ?? 0);
    }
  }

  const closedSum = closed.reduce((s, t) => s + t.netPnlUsd, 0);
  const startEq =
    realizedPnlUsd !== undefined && Number.isFinite(realizedPnlUsd) && Math.abs(realizedPnlUsd - closedSum) > 0.01
      ? Math.max(0, init + (realizedPnlUsd - closedSum))
      : init;

  const firstClosedT = closed[0] ? safeTs(closed[0].openedAt, safeNow - 60_000) : safeNow - 60_000;
  const startT = Number.isFinite(createdAt) && createdAt > 0 ? createdAt : firstClosedT;
  const points: EquityPoint[] = [{ t: startT, equity: startEq, drawdownPct: 0, benchmarkEquity: null }];
  let eq = startEq;
  let peak = Math.max(init, startEq);
  let maxDdPct = peak > 0 ? Math.max(0, ((peak - eq) / peak) * 100) : 0;

  for (const t of closed) {
    eq = Math.max(0, eq + t.netPnlUsd);
    if (eq > peak) peak = eq;
    const ddPct = peak > 0 ? ((peak - eq) / peak) * 100 : 0;
    if (ddPct > maxDdPct) maxDdPct = ddPct;
    const prevT = points[points.length - 1]!.t;
    const rawT = safeTs(t.closedAt ?? t.openedAt, prevT);
    const ts = Math.max(prevT, rawT);
    points.push({ t: ts, equity: eq, drawdownPct: ddPct, benchmarkEquity: null });
  }

  const curMtm = Number.isFinite(mtmEquity) ? Math.max(0, mtmEquity) : eq;
  if (curMtm > peak) peak = curMtm;
  const curDdPct = peak > 0 ? ((peak - curMtm) / peak) * 100 : 0;
  if (curDdPct > maxDdPct) maxDdPct = curDdPct;
  const endT = Math.max(points[points.length - 1]!.t + 1, safeNow);
  points.push({ t: endT, equity: curMtm, drawdownPct: curDdPct, benchmarkEquity: null });

  return {
    points,
    peakEquity: peak,
    maxDrawdownPct: maxDdPct,
    liveCount,
    liveNotionalSum,
  };
}

/** Build a chart overlay from Live Forward Shadow trades: closed trades render entry→exit segments,
 *  while open trades render live entry levels so both active and realized moves plot cleanly. */
export function buildShadowTradesOverlay(
  title: string,
  trades: readonly ShadowTradeItem[],
  idOverride?: string,
): WalletChartOverlay {
  const closedAsCopy: WalletCopyTrade[] = [];
  const openLevels: WalletOverlayLevel[] = [];
  const openCounts = new Map<string, number>();

  for (const t of trades) {
    const coin = canonicalCoin(t.coin);
    if (!coin || !Number.isFinite(t.entryPx) || t.entryPx <= 0) continue;
    if (t.status === 'closed' && t.exitPx !== null && Number.isFinite(t.exitPx) && t.exitPx > 0) {
      const opened = Number.isFinite(t.openedAt) ? t.openedAt : 0;
      const closed = t.closedAt !== null && Number.isFinite(t.closedAt) ? Math.max(opened, t.closedAt) : opened;
      closedAsCopy.push({
        id: t.id,
        coin,
        side: t.side,
        entryTime: opened,
        exitTime: closed,
        entryPx: t.entryPx,
        exitPx: t.exitPx,
        notionalUsd: t.notionalUsd,
        grossPnlUsd: t.netPnlUsd + t.feesUsd + t.slippageUsd,
        feesUsd: t.feesUsd,
        slippageUsd: t.slippageUsd,
        netPnlUsd: t.netPnlUsd,
        returnPct: t.returnPct,
        exitReason: (t.exitReason as WalletCopyTrade['exitReason']) ?? 'signal_close',
        sourceWallet: t.sourceWallets[0] ?? '',
      });
    } else if (t.status === 'open') {
      openCounts.set(coin, (openCounts.get(coin) ?? 0) + 1);
      openLevels.push({
        coin,
        side: t.side,
        kind: 'entry',
        price: t.entryPx,
        notionalUsd: Number.isFinite(t.notionalUsd) ? Math.max(0, t.notionalUsd) : 0,
        trader: title,
        label: `${t.liveSubmitted ? 'EXEC ' : ''}${t.side === 'long' ? 'L' : 'S'} ${coin}`,
      });
    }
  }

  const base = buildBacktestOverlay(title, closedAsCopy, undefined, idOverride ?? `sh:${Date.now()}`);
  let focusCoin = base.focusCoin;
  if (!focusCoin && openLevels[0]) {
    let best = -1;
    for (const [c, cnt] of openCounts.entries()) {
      if (cnt > best) {
        best = cnt;
        focusCoin = c;
      }
    }
  }
  return {
    ...base,
    focusCoin,
    levels: openLevels,
  };
}

/** Export Live Forward Shadow trades to RFC-4180 CSV with spreadsheet formula neutralization (CWE-1236). */
export function shadowTradesToCsv(trades: readonly ShadowTradeItem[]): string {
  const safe = (raw: string): string => {
    const t = /^[\s\t\r\n]*[=+\-@|]|^[\t\r\n]/.test(raw) ? `'${raw}` : raw;
    return /[",\n\r\t]/.test(t) ? `"${t.replaceAll('"', '""')}"` : t;
  };
  const safeIso = (ms: number | null | undefined): string => {
    if (typeof ms !== 'number' || !Number.isFinite(ms)) return '';
    const d = new Date(ms);
    return Number.isNaN(d.getTime()) ? '' : d.toISOString();
  };
  const safeNum = (v: number | null | undefined, digits: number, blankIfNull = false): string => {
    if (v === null || v === undefined) return blankIfNull ? '' : (0).toFixed(digits);
    return Number.isFinite(v) ? v.toFixed(digits) : blankIfNull ? '' : (0).toFixed(digits);
  };
  const header = [
    'id',
    'coin',
    'side',
    'status',
    'opened_iso',
    'closed_iso',
    'entry_px',
    'exit_px',
    'notional_usd',
    'net_pnl_usd',
    'return_pct',
    'r_multiple',
    'exit_reason',
    'live_submitted',
    'live_notional_usd',
    'live_stop_order_id',
  ].join(',');
  const rows = trades.map((t) =>
    [
      Number.isFinite(t.id) ? String(t.id) : '',
      safe(String(t.coin ?? '')),
      safe(String(t.side ?? '')),
      safe(String(t.status ?? '')),
      safeIso(t.openedAt),
      t.closedAt !== null && t.closedAt !== undefined ? safeIso(t.closedAt) : '',
      safeNum(t.entryPx, 6),
      safeNum(t.exitPx, 6, true),
      safeNum(t.notionalUsd, 2),
      safeNum(t.netPnlUsd, 2),
      safeNum(t.returnPct, 2),
      safeNum(t.rMultiple, 2, true),
      safe(String(t.exitReason ?? '')),
      t.liveSubmitted ? 'true' : 'false',
      safeNum(t.liveNotionalUsd ?? 0, 2),
      safe(String(t.liveStopOrderId ?? '')),
    ].join(','),
  );
  return `${[header, ...rows].join('\n')}\n`;
}
