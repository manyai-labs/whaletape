/** Pure types, badge rules, and chart projection helpers for the Paper Market Making tab. */

export type MmRiskState =
  | 'normal'
  | 'soft_throttle'
  | 'unwind_passive'
  | 'unwind_twap'
  | 'emergency_ioc'
  | 'halted'
  | 'hwm_killed';

export interface MmQuote {
  price: number;
  qty: number;
}

export interface MmWhale {
  bias: 'bullish' | 'bearish' | 'conflicted';
  score: number;
  signal: number;
  conflict: number;
  ageSec: number;
  pulledSide: 'bid' | 'ask' | null;
}

export interface MmWindow {
  fills: number;
  makerFills?: number;
  unwindFills?: number;
  volumeUsd: number;
  makerVolumeUsd?: number;
  edge: number;
  vwEdgeBps?: number | null;
  fees: number;
  markoutBps: { '1s': number | null; '10s': number | null; '60s': number | null };
  graded60s: number;
}

export interface MmBot {
  strategy: string;
  symbol: string;
  params: {
    model: string;
    halfSpreadBps: number;
    halfFloorBps?: number;
    orderUsd: number;
    maxPosUsd: number;
    skew: number;
    refreshMs?: number;
    beta?: number;
    makerFee: number;
    takerFee?: number;
  };
  halfBps: number;
  vol1mBps: number | null;
  volMedian1mBps?: number | null;
  volPaused?: boolean;
  warmingUp: boolean;
  riskState?: MmRiskState;
  stopped: boolean;
  stoppedAt: number | null;
  flow: number;
  whale: MmWhale | null;
  btcWhaleContagion?: boolean;
  mid: number | null;
  bid: MmQuote | null;
  ask: MmQuote | null;
  pos: number;
  posUsd: number;
  effectiveCapUsd?: number;
  effectiveOrderUsd?: number;
  invUtil?: number;
  pnl: number;
  zeroFeePnl?: number;
  startingBalanceUsd?: number;
  endingBalanceUsd?: number;
  zeroFeeEndingBalanceUsd?: number;
  returnPct?: number;
  zeroFeeReturnPct?: number;
  dayPnl: number;
  dayZeroFeePnl?: number;
  edge: number;
  vwEdgeBps?: number;
  breakevenFeeBps?: number;
  fees: number;
  inventoryPnl: number;
  fills: number;
  volumeUsd: number;
  requotes: number;
  window: MmWindow | null;
  inventorySeries: [number, number][];
}

export interface MmStrategy {
  strategy: string;
  pnl: number;
  zeroFeePnl?: number;
  startingBalanceUsd?: number;
  endingBalanceUsd?: number;
  zeroFeeEndingBalanceUsd?: number;
  returnPct?: number;
  zeroFeeReturnPct?: number;
  dayPnl: number;
  dayZeroFeePnl?: number;
  edge: number;
  vwEdgeBps?: number;
  breakevenFeeBps?: number;
  fees: number;
  inventoryPnl: number;
  fills: number;
  volumeUsd: number;
  posUsd: number;
  grossPosUsd: number;
  maxPosUsd: number;
  maxGrossUsd?: number;
  betaDeltaUsd?: number;
  betaSoftUsd?: number;
  betaHardUsd?: number;
  equityUsd?: number;
  hwmEquity?: number;
  hwmDdUsd?: number;
  dailyLossLimitUsd: number;
  riskState?: MmRiskState;
  riskStateSince?: number;
  stopped: boolean;
  stoppedAt: number | null;
  window: MmWindow | null;
  /** `[timestampMs, netPosUsd, grossPosUsd]` */
  inventorySeries: [number, number, number][];
}

export interface MmResponse {
  on: boolean;
  hours: number;
  now: number;
  mmEpochMs?: number;
  equityUsd?: number;
  refreshMs?: number;
  takerFee?: number;
  dailyLossLimitUsd: number;
  strategies: MmStrategy[];
  bots: MmBot[];
  paperOnly: boolean;
}

export const STRATEGY_LABEL: Record<string, string> = {
  fixed: 'Fixed spread',
  stoikov: 'Avellaneda-Stoikov',
  flow: 'Flow + Whales',
};

export const STRATEGY_DESC: Record<string, string> = {
  fixed: '10/14 bp control + vol-tier clips + linear taper',
  stoikov: 'GLFT vol-scaled spread + inv-vol sizing + vol pause',
  flow: 'Microprice + defensive widen + whale/BTC defense',
};

export const RISK_BADGE: Record<MmRiskState, { label: string; cls: 'bull' | 'warn' | 'bear' }> = {
  normal: { label: 'Live', cls: 'bull' },
  soft_throttle: { label: 'SOFT THROTTLE', cls: 'warn' },
  unwind_passive: { label: 'UNWIND PASSIVE', cls: 'warn' },
  unwind_twap: { label: 'UNWIND TWAP', cls: 'bear' },
  emergency_ioc: { label: 'EMERG IOC', cls: 'bear' },
  halted: { label: 'HALTED', cls: 'bear' },
  hwm_killed: { label: 'HWM KILLED', cls: 'bear' },
};

export const bp = (v: number | null | undefined): string =>
  v == null || !Number.isFinite(v) ? '—' : `${v >= 0 ? '+' : ''}${v.toFixed(1)}`;

export const bpTone = (v: number | null | undefined): string =>
  v == null ? 'dim' : v > 0.05 ? 'bull' : v < -0.05 ? 'bear' : '';

export const volFmt = (v: number): string =>
  v >= 1_000_000 ? `$${(v / 1_000_000).toFixed(2)}M` : v >= 1_000 ? `$${(v / 1_000).toFixed(1)}k` : `$${v.toFixed(0)}`;

export const windowLabel = (h: number): string => (h === 168 ? '7d' : `${h}h`);

export function riskBadge(state: MmRiskState | undefined, stopped: boolean, warming: boolean, on: boolean) {
  if (state && state !== 'normal') return RISK_BADGE[state];
  if (stopped) return { label: 'STOPPED', cls: 'bear' as const };
  if (warming) return { label: 'Warming', cls: 'warn' as const };
  return on ? RISK_BADGE.normal : { label: 'Off', cls: 'warn' as const };
}

/** Maps a series of `[at, value]` points into SVG coordinates over `[t0, t1]` and `[-bound, +bound]`. */
export function linePoints(pts: [number, number][], t0: number, t1: number, bound: number, width: number, height: number, pad = 4): string {
  if (pts.length === 0) return '';
  const dt = Math.max(1, t1 - t0);
  const usableH = height - pad * 2;
  const toY = (v: number) => {
    const clamped = Math.max(-bound, Math.min(bound, v));
    return pad + ((bound - clamped) / (2 * bound)) * usableH;
  };
  if (pts.length === 1) {
    const y = toY(pts[0]![1]).toFixed(1);
    return `0,${y} ${width},${y}`;
  }
  return pts
    .map(([t, v]) => {
      const x = (((t - t0) / dt) * width).toFixed(1);
      const y = toY(v).toFixed(1);
      return `${x},${y}`;
    })
    .join(' ');
}
