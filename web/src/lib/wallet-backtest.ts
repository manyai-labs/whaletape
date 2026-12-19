/** Pure client-side Wallet-Follow Copy-Trade Strategy Simulator (1:1 twin of backend simulator).
 *  Enables instant parameter tuning (lag, SL/TP, leverage, sizing, mirror/inverse, consensus)
 *  on cached Hyperliquid fills & candles without re-hitting upstream APIs. */

import { canonicalCoin } from './whale-coin.ts';
import type {
  CandleTuple,
  CoinBreakdown,
  EquityPoint,
  LeadLagCopyability,
  QuantExamGates,
  WalkForwardExam,
  WalkForwardGate,
  WalkForwardPeriod,
  WalletBacktestConfig,
  WalletBacktestReport,
  WalletCopyTrade,
  WalletFill,
  WalletFillSeries,
} from './whale-intel-types.ts';

export { canonicalCoin };

const DAY_MS = 86_400_000;
const MAX_EQUITY_POINTS = 300;

export const DEFAULT_WALLET_BT_CONFIG: WalletBacktestConfig = {
  initialCapital: 10_000,
  mode: 'mirror',
  sizing: 'fixed_pct',
  sizeValue: 20,
  leverage: 2,
  lagMs: 0,
  slippageBps: 5,
  feeBps: 4.5,
  fundingBps8h: 1.0,
  stopLossPct: null,
  takeProfitPct: null,
  coins: [],
  minConsensus: 1,
  maxOpenPositions: 6,
};

interface OpenPos {
  coin: string;
  dir: 1 | -1;
  entryTime: number;
  lastCheckedMs: number;
  rawEntryPx: number;
  execEntryPx: number;
  qty: number;
  notionalUsd: number;
  marginUsd: number;
  entryFee: number;
  entrySlipUsd: number;
  sourceWallet: string;
}

const finite = (v: number): number => (Number.isFinite(v) ? v : 0);
const clamp = (v: number, lo: number, hi: number): number => Math.min(hi, Math.max(lo, v));

const cmpAscii = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);

function inferBarMs(series: readonly CandleTuple[]): number {
  if (series.length < 2) return 900_000;
  let best = Number.POSITIVE_INFINITY;
  const lim = Math.min(series.length - 1, 16);
  for (let i = 0; i < lim; i++) {
    const d = series[i + 1]![0] - series[i]![0];
    if (d > 0 && d < best) best = d;
  }
  return Number.isFinite(best) ? clamp(best, 60_000, 3_600_000) : 900_000;
}

function lowerBoundTime(series: readonly CandleTuple[], target: number): number {
  let lo = 0;
  let hi = series.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (series[mid]![0] < target) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function upperBoundTime(series: readonly CandleTuple[], target: number): number {
  let lo = 0;
  let hi = series.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (series[mid]![0] <= target) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function resolvePrice(
  candles: Readonly<Record<string, readonly CandleTuple[]>>,
  coin: string,
  atMs: number,
  lagMs: number,
  fallbackPx: number,
): number {
  if (lagMs <= 0) return fallbackPx;
  const series = candles[coin];
  if (!series || series.length === 0) return fallbackPx;
  const idx = lowerBoundTime(series, atMs);
  if (idx < series.length && series[idx]![0] === atMs) return series[idx]![1];
  if (idx === 0) return series[0]![1];
  const c = series[idx - 1]!;
  const barMs = inferBarMs(series);
  const barEnd = idx < series.length ? series[idx]![0] : c[0] + barMs;
  if (atMs >= barEnd) return c[4];
  const endPx = idx < series.length ? series[idx]![1] : c[4];
  const fillT = atMs - lagMs;
  // Interpolate forward from `fallbackPx` when fill occurred inside this bar so sub-bar lag never steps backward.
  if (fillT >= c[0] && fillT < barEnd) {
    const span = Math.max(1, barEnd - fillT);
    const frac = clamp((atMs - fillT) / span, 0, 1);
    return fallbackPx + frac * (endPx - fallbackPx);
  }
  const span = Math.max(1, barEnd - c[0]);
  const frac = clamp((atMs - c[0]) / span, 0, 1);
  return c[1] + frac * (endPx - c[1]);
}

function resolveBenchmarkPrice(series: readonly CandleTuple[] | undefined, atMs: number): number | null {
  if (!series || series.length === 0) return null;
  const idx = upperBoundTime(series, atMs);
  if (idx === 0) return series[0]![1];
  return series[idx - 1]![4];
}

function stanceFromFill(f: WalletFill): -1 | 0 | 1 {
  const dirLow = f.dir.toLowerCase();
  if (dirLow.startsWith('close') && Math.abs(f.endPosition) <= f.sz * 1e-4) return 0;
  if (f.endPosition > 1e-9) return 1;
  if (f.endPosition < -1e-9) return -1;
  return 0;
}

function downsampleEquity(points: EquityPoint[], maxPoints: number): EquityPoint[] {
  if (points.length <= maxPoints || maxPoints < 4) return points;
  const last = points.length - 1;
  const step = last / (maxPoints - 1);
  const out: EquityPoint[] = [];
  for (let i = 0; i < maxPoints; i++) {
    const idx = i === maxPoints - 1 ? last : Math.min(last, Math.round(i * step));
    out.push(points[idx]!);
  }
  return out;
}

export function simulateWalletCopy(
  wallets: readonly WalletFillSeries[],
  candles: Readonly<Record<string, readonly CandleTuple[]>>,
  cfg: WalletBacktestConfig,
): WalletBacktestReport {
  const initialCapital = Number.isFinite(cfg.initialCapital) ? clamp(cfg.initialCapital, 100, 1e8) : 10_000;
  const leverage = Number.isFinite(cfg.leverage) ? clamp(cfg.leverage, 1, 20) : 2;
  const lagMs = Number.isFinite(cfg.lagMs) ? clamp(Math.round(cfg.lagMs), 0, 3_600_000) : 0;
  const slip = Number.isFinite(cfg.slippageBps) ? clamp(cfg.slippageBps, 0, 200) / 10_000 : 0;
  const feeRate = Number.isFinite(cfg.feeBps) ? clamp(cfg.feeBps, 0, 100) / 10_000 : 0;
  const fundingRate8h =
    cfg.fundingBps8h === undefined ? 1.0 / 10_000 : Number.isFinite(cfg.fundingBps8h) ? clamp(cfg.fundingBps8h, 0, 50) / 10_000 : 0;
  const slPct = cfg.stopLossPct !== null && Number.isFinite(cfg.stopLossPct) && cfg.stopLossPct > 0 && cfg.stopLossPct < 95 ? cfg.stopLossPct : null;
  const tpPct = cfg.takeProfitPct !== null && Number.isFinite(cfg.takeProfitPct) && cfg.takeProfitPct > 0 && cfg.takeProfitPct < 10_000 ? cfg.takeProfitPct : null;
  const inverse = cfg.mode.toLowerCase() === 'inverse';
  const reqConsensus = clamp(Math.round(cfg.minConsensus || 1), 1, Math.max(1, wallets.length));
  const maxPositions = clamp(Math.round(cfg.maxOpenPositions || 6), 1, 20);
  const coinFilter = new Set(cfg.coins.map(canonicalCoin).filter(Boolean));

  const events: Array<{ time: number; wi: number; fill: WalletFill }> = [];
  for (let wi = 0; wi < wallets.length; wi++) {
    const ws = wallets[wi]!;
    for (const f of ws.fills) {
      if (coinFilter.size > 0 && !coinFilter.has(f.coin)) continue;
      if (Number.isFinite(f.px) && f.px > 0 && Number.isFinite(f.sz) && f.sz > 0) {
        events.push({ time: f.time, wi, fill: f });
      }
    }
  }
  events.sort((a, b) => a.time - b.time || a.wi - b.wi);

  let benchmarkCoin: string | null = null;
  if (candles.BTC && candles.BTC.length >= 2) {
    benchmarkCoin = 'BTC';
  } else {
    const keys = Object.entries(candles)
      .filter(([, s]) => s.length >= 2)
      .map(([k]) => k)
      .sort(cmpAscii);
    benchmarkCoin = keys[0] ?? null;
  }
  const benchSeries = benchmarkCoin ? candles[benchmarkCoin] : undefined;
  const startT = events[0]?.time ?? benchSeries?.[0]?.[0] ?? 0;
  const benchStartPx = resolveBenchmarkPrice(benchSeries, startT);
  const benchEqAt = (t: number): number | null => {
    if (!benchStartPx || benchStartPx <= 0) return null;
    const px = resolveBenchmarkPrice(benchSeries, t);
    return px !== null && Number.isFinite(px) ? initialCapital * (px / benchStartPx) : null;
  };

  let equity = initialCapital;
  let peakEquity = initialCapital;
  let maxDdUsd = 0;
  let maxDdPct = 0;
  const equityCurve: EquityPoint[] = [{ t: startT, equity, drawdownPct: 0, benchmarkEquity: benchEqAt(startT) }];
  const trades: WalletCopyTrade[] = [];
  const tradeReturns: number[] = [];
  const openPositions = new Map<string, OpenPos>();
  const walletStance = new Map<string, -1 | 0 | 1>();
  const stoppedDir = new Map<string, -1 | 0 | 1>();
  const lastKnownPx = new Map<string, number>();

  const recordClose = (pos: OpenPos, exitTime: number, rawExitPx: number, applySlip: boolean, exitReason: string) => {
    const execExitPx = applySlip ? (pos.dir > 0 ? rawExitPx * (1 - slip) : rawExitPx * (1 + slip)) : rawExitPx;
    const exitSlipUsd = Math.abs(execExitPx - rawExitPx) * pos.qty;
    const grossPnl = (rawExitPx - pos.rawEntryPx) * pos.qty * pos.dir;
    const exitFee = execExitPx * pos.qty * feeRate;
    const totalFees = pos.entryFee + exitFee;
    const totalSlip = pos.entrySlipUsd + exitSlipUsd;
    const tOut = Math.max(exitTime, pos.entryTime);
    const holdMs = Math.max(0, tOut - pos.entryTime);
    const fundingUsd = fundingRate8h > 0 && holdMs > 0 ? pos.notionalUsd * fundingRate8h * (holdMs / (8 * 3_600_000)) : 0;
    const eqBefore = equity;
    const rawNet = grossPnl - totalSlip - totalFees - fundingUsd;
    const netPnl = Math.max(rawNet, -Math.min(pos.marginUsd, eqBefore));
    equity = Math.max(0, equity + netPnl);
    if (equity > peakEquity) peakEquity = equity;
    const ddUsd = Math.max(0, peakEquity - equity);
    const ddPct = peakEquity > 0 ? (ddUsd / peakEquity) * 100 : 0;
    if (ddUsd > maxDdUsd) maxDdUsd = ddUsd;
    if (ddPct > maxDdPct) maxDdPct = ddPct;
    if (eqBefore > 0) tradeReturns.push(netPnl / eqBefore);
    const returnPct = pos.marginUsd > 0 ? (netPnl / pos.marginUsd) * 100 : 0;
    trades.push({
      id: trades.length + 1,
      coin: pos.coin,
      side: pos.dir > 0 ? 'long' : 'short',
      entryTime: pos.entryTime,
      exitTime: tOut,
      entryPx: finite(pos.execEntryPx),
      exitPx: finite(execExitPx),
      notionalUsd: finite(pos.notionalUsd),
      grossPnlUsd: finite(grossPnl),
      feesUsd: finite(totalFees),
      slippageUsd: finite(totalSlip),
      fundingUsd: finite(fundingUsd),
      netPnlUsd: finite(netPnl),
      returnPct: finite(returnPct),
      exitReason,
      sourceWallet: pos.sourceWallet,
    });
    equityCurve.push({ t: tOut, equity: finite(equity), drawdownPct: finite(ddPct), benchmarkEquity: benchEqAt(tOut) });
  };

  const advancePositions = (upToMs: number) => {
    const triggers: Array<{ t: number; coin: string; rawPx: number; applySlip: boolean; reason: string }> = [];
    for (const [coin, pos] of openPositions) {
      const series = candles[coin];
      if (!series || series.length === 0) continue;
      const barMs = inferBarMs(series);
      const startIdx = upperBoundTime(series, pos.lastCheckedMs);
      let endIdx = startIdx;
      while (endIdx < series.length && series[endIdx]![0] + barMs <= upToMs) endIdx++;
      const liqPx = pos.dir > 0 ? pos.execEntryPx * (1 - 0.9 / leverage) : pos.execEntryPx * (1 + 0.9 / leverage);
      const slPx = slPct !== null ? (pos.dir > 0 ? pos.execEntryPx * (1 - slPct / 100) : pos.execEntryPx * (1 + slPct / 100)) : null;
      const tpPx = tpPct !== null ? (pos.dir > 0 ? pos.execEntryPx * (1 + tpPct / 100) : pos.execEntryPx * (1 - tpPct / 100)) : null;
      for (let i = startIdx; i < endIdx; i++) {
        const c = series[i]!;
        pos.lastCheckedMs = c[0];
        if (pos.dir > 0 ? c[3] <= liqPx : c[2] >= liqPx) {
          triggers.push({ t: c[0], coin, rawPx: Math.max(1e-9, liqPx), applySlip: false, reason: 'liquidation' });
          break;
        }
        if (slPx !== null && (pos.dir > 0 ? c[3] <= slPx : c[2] >= slPx)) {
          triggers.push({ t: c[0], coin, rawPx: slPx, applySlip: true, reason: 'stop_loss' });
          break;
        }
        if (tpPx !== null && (pos.dir > 0 ? c[2] >= tpPx : c[3] <= tpPx)) {
          triggers.push({ t: c[0], coin, rawPx: tpPx, applySlip: false, reason: 'take_profit' });
          break;
        }
      }
    }
    triggers.sort((a, b) => a.t - b.t || cmpAscii(a.coin, b.coin));
    for (const trig of triggers) {
      const pos = openPositions.get(trig.coin);
      if (!pos) continue;
      openPositions.delete(trig.coin);
      stoppedDir.set(trig.coin, pos.dir);
      recordClose(pos, trig.t, trig.rawPx, trig.applySlip, trig.reason);
    }
  };

  for (const { wi, fill } of events) {
    const execT = fill.time + lagMs;
    lastKnownPx.set(fill.coin, fill.px);
    advancePositions(execT);

    walletStance.set(`${wi}:${fill.coin}`, stanceFromFill(fill));
    let longCnt = 0;
    let shortCnt = 0;
    for (let i = 0; i < wallets.length; i++) {
      const st = walletStance.get(`${i}:${fill.coin}`) ?? 0;
      if (st === 1) longCnt++;
      else if (st === -1) shortCnt++;
    }
    const rawDir: -1 | 0 | 1 = longCnt >= reqConsensus && longCnt > shortCnt ? 1 : shortCnt >= reqConsensus && shortCnt > longCnt ? -1 : 0;
    const targetDir: -1 | 0 | 1 = inverse ? (rawDir === 0 ? 0 : (rawDir === 1 ? -1 : 1)) : rawDir;

    if (stoppedDir.get(fill.coin) !== targetDir) stoppedDir.delete(fill.coin);

    const execRawPx = resolvePrice(candles, fill.coin, execT, lagMs, fill.px);

    const existing = openPositions.get(fill.coin);
    if (existing && existing.dir !== targetDir) {
      openPositions.delete(fill.coin);
      recordClose(existing, execT, execRawPx, true, targetDir === 0 ? 'signal_close' : 'signal_flip');
    }

    let lockedMargin = 0;
    for (const p of openPositions.values()) lockedMargin += p.marginUsd;
    const freeEquity = Math.max(0, equity - lockedMargin);

    if (
      targetDir !== 0 &&
      !openPositions.has(fill.coin) &&
      stoppedDir.get(fill.coin) !== targetDir &&
      openPositions.size < maxPositions &&
      freeEquity > 1
    ) {
      const sizeVal = Number.isFinite(cfg.sizeValue) ? cfg.sizeValue : 20;
      let marginUsd = 0;
      let notionalUsd = 0;
      if (cfg.sizing === 'fixed_usd') {
        const maxNtl = freeEquity * leverage;
        if (maxNtl >= 10) {
          notionalUsd = clamp(sizeVal, 10, maxNtl);
          marginUsd = notionalUsd / leverage;
        }
      } else if (cfg.sizing === 'proportional') {
        const whaleAv = Math.max(wallets[wi]!.accountValue || 0, fill.usd * 2, 10_000);
        const whalePct = clamp(fill.usd / whaleAv, 0.01, 1);
        const mult = clamp(sizeVal, 0.05, 10);
        marginUsd = clamp(freeEquity * whalePct * mult, 1, freeEquity);
        notionalUsd = marginUsd * leverage;
      } else {
        marginUsd = freeEquity * (clamp(sizeVal, 1, 100) / 100);
        notionalUsd = marginUsd * leverage;
      }
      if (notionalUsd > 0 && execRawPx > 0) {
        const execEntryPx = targetDir > 0 ? execRawPx * (1 + slip) : execRawPx * (1 - slip);
        const qty = notionalUsd / execEntryPx;
        openPositions.set(fill.coin, {
          coin: fill.coin,
          dir: targetDir,
          entryTime: execT,
          lastCheckedMs: execT,
          rawEntryPx: execRawPx,
          execEntryPx,
          qty,
          notionalUsd,
          marginUsd,
          entryFee: notionalUsd * feeRate,
          entrySlipUsd: Math.abs(execEntryPx - execRawPx) * qty,
          sourceWallet: wallets[wi]!.wallet,
        });
      }
    }
  }

  let endT = events.length > 0 ? events[events.length - 1]!.time + lagMs : startT;
  for (const s of Object.values(candles)) {
    const last = s[s.length - 1]?.[0];
    if (last !== undefined && last > endT) endT = last;
  }
  advancePositions(endT);

  const remaining = [...openPositions.values()].sort((a, b) => a.entryTime - b.entryTime || cmpAscii(a.coin, b.coin));
  for (const pos of remaining) {
    const cSeries = candles[pos.coin];
    const markPx = cSeries?.[cSeries.length - 1]?.[4] ?? lastKnownPx.get(pos.coin) ?? pos.rawEntryPx;
    recordClose(pos, endT, markPx, true, 'end_of_window');
  }

  const totalTrades = trades.length;
  let winningTrades = 0;
  let losingTrades = 0;
  let longTrades = 0;
  let shortTrades = 0;
  let grossWin = 0;
  let grossLoss = 0;
  let totalFees = 0;
  let totalSlip = 0;
  let totalFunding = 0;
  let totalHold = 0;
  const coinMap = new Map<string, { trades: number; wins: number; pnl: number; vol: number }>();

  for (const t of trades) {
    if (t.side === 'long') longTrades++;
    else shortTrades++;
    if (t.netPnlUsd > 0) {
      winningTrades++;
      grossWin += t.netPnlUsd;
    } else if (t.netPnlUsd < 0) {
      losingTrades++;
      grossLoss += Math.abs(t.netPnlUsd);
    }
    totalFees += t.feesUsd;
    totalSlip += t.slippageUsd;
    totalFunding += t.fundingUsd ?? 0;
    totalHold += Math.max(0, t.exitTime - t.entryTime);
    const cur = coinMap.get(t.coin) ?? { trades: 0, wins: 0, pnl: 0, vol: 0 };
    cur.trades++;
    if (t.netPnlUsd > 0) cur.wins++;
    cur.pnl += t.netPnlUsd;
    cur.vol += t.notionalUsd;
    coinMap.set(t.coin, cur);
  }

  const netProfitUsd = equity - initialCapital;
  const netProfitPct = initialCapital > 0 ? (netProfitUsd / initialCapital) * 100 : 0;
  const winRate = totalTrades > 0 ? winningTrades / totalTrades : 0;
  const profitFactor = grossLoss > 1e-9 ? Math.min(99.99, grossWin / grossLoss) : grossWin > 0 ? 99.99 : 0;
  const expectancyUsd = totalTrades > 0 ? netProfitUsd / totalTrades : 0;
  const avgWinUsd = winningTrades > 0 ? grossWin / winningTrades : 0;
  const avgLossUsd = losingTrades > 0 ? -(grossLoss / losingTrades) : 0;
  const avgHoldMs = totalTrades > 0 ? Math.round(totalHold / totalTrades) : 0;

  let sharpe = 0;
  let sortino = 0;
  if (tradeReturns.length >= 2) {
    const n = tradeReturns.length;
    const mean = tradeReturns.reduce((a, b) => a + b, 0) / n;
    const variance = tradeReturns.reduce((a, r) => a + (r - mean) ** 2, 0) / (n - 1);
    const std = Math.sqrt(variance);
    const downVar = tradeReturns.filter((r) => r < 0).reduce((a, r) => a + r * r, 0) / n;
    const downStd = Math.sqrt(downVar);
    const spanDays = Math.max(DAY_MS, endT - startT) / DAY_MS;
    const ann = Math.sqrt(n * (365 / spanDays));
    if (std > 1e-12) sharpe = clamp((mean / std) * ann, -20, 20);
    if (downStd > 1e-12) sortino = clamp((mean / downStd) * ann, -20, 20);
    else if (mean > 0) sortino = 20;
  }

  const spanDaysAll = Math.max(DAY_MS, endT - startT) / DAY_MS;
  const calmar = totalTrades > 0 ? clamp((netProfitPct * (365 / spanDaysAll)) / Math.max(0.5, maxDdPct), -50, 50) : 0;

  const benchEndPx = resolveBenchmarkPrice(benchSeries, endT);
  const benchmarkReturnPct =
    benchStartPx && benchEndPx && benchStartPx > 0 ? finite(((benchEndPx - benchStartPx) / benchStartPx) * 100) : null;
  const { maxDdPct: benchmarkMaxDrawdownPct, sharpe: benchmarkSharpe } = computeBenchmarkRisk(benchSeries, startT, endT);

  const byCoin: CoinBreakdown[] = [...coinMap.entries()]
    .map(([coin, s]) => ({
      coin,
      trades: s.trades,
      winRate: s.trades > 0 ? finite(s.wins / s.trades) : 0,
      netPnlUsd: finite(s.pnl),
      grossVolumeUsd: finite(s.vol),
    }))
    .sort((a, b) => Math.abs(b.netPnlUsd) - Math.abs(a.netPnlUsd) || cmpAscii(a.coin, b.coin));

  return {
    summary: {
      initialCapital: finite(initialCapital),
      finalEquity: finite(equity),
      netProfitUsd: finite(netProfitUsd),
      netProfitPct: finite(netProfitPct),
      maxDrawdownUsd: finite(maxDdUsd),
      maxDrawdownPct: finite(maxDdPct),
      totalTrades,
      winningTrades,
      losingTrades,
      longTrades,
      shortTrades,
      winRate: finite(winRate),
      profitFactor: finite(profitFactor),
      expectancyUsd: finite(expectancyUsd),
      avgWinUsd: finite(avgWinUsd),
      avgLossUsd: finite(avgLossUsd),
      sharpe: finite(sharpe),
      sortino: finite(sortino),
      calmar: finite(calmar),
      totalFeesUsd: finite(totalFees),
      totalSlippageUsd: finite(totalSlip),
      totalFundingUsd: finite(totalFunding),
      avgHoldMs,
      benchmarkCoin,
      benchmarkReturnPct,
      benchmarkMaxDrawdownPct,
      benchmarkSharpe,
    },
    equityCurve: downsampleEquity(equityCurve, MAX_EQUITY_POINTS),
    byCoin,
    trades,
  };
}

function computeBenchmarkRisk(
  series: readonly CandleTuple[] | undefined,
  startT: number,
  endT: number,
): { maxDdPct: number | null; sharpe: number | null } {
  if (!series || series.length < 2) return { maxDdPct: null, sharpe: null };
  const pts: number[] = [];
  for (const c of series) {
    if (c[0] >= startT && c[0] <= endT && Number.isFinite(c[4]) && c[4] > 0) pts.push(c[4]);
  }
  if (pts.length < 2) return { maxDdPct: null, sharpe: null };
  let peak = pts[0]!;
  let maxDd = 0;
  const rets: number[] = [];
  for (let i = 1; i < pts.length; i++) {
    const prev = pts[i - 1]!;
    const cur = pts[i]!;
    if (cur > peak) peak = cur;
    const dd = (Math.max(0, peak - cur) / peak) * 100;
    if (dd > maxDd) maxDd = dd;
    rets.push((cur - prev) / prev);
  }
  const spanDays = Math.max(DAY_MS, endT - startT) / DAY_MS;
  const n = rets.length;
  const mean = rets.reduce((a, b) => a + b, 0) / n;
  const variance = n >= 2 ? rets.reduce((a, r) => a + (r - mean) ** 2, 0) / (n - 1) : 0;
  const std = Math.sqrt(variance);
  const sharpe = std > 1e-12 ? clamp((mean / std) * Math.sqrt(n * (365 / spanDays)), -20, 20) : 0;
  return { maxDdPct: finite(maxDd), sharpe: finite(sharpe) };
}

const DEFAULT_QUANT_GATES: QuantExamGates = {
  minTotalTrades: 8,
  minActivePeriods: 2,
  minPositivePeriodRatio: 0.5,
  maxDrawdownPct: 20,
  requireBenchmarkRiskEdge: true,
  minLag1mNetPct: 0,
};

/** Pure 1:1 twin of backend `evaluate_walk_forward_exam`: realistic rolling out-of-sample quant exam. */
export function evaluateWalkForwardExam(
  wallets: readonly WalletFillSeries[],
  candles: Readonly<Record<string, readonly CandleTuple[]>>,
  baseCfg: WalletBacktestConfig,
  fullResult: WalletBacktestReport,
  copyability: LeadLagCopyability,
  gatesOverride?: Partial<QuantExamGates>,
): WalkForwardExam {
  const g: QuantExamGates = {
    minTotalTrades: gatesOverride?.minTotalTrades ?? DEFAULT_QUANT_GATES.minTotalTrades,
    minActivePeriods: gatesOverride?.minActivePeriods ?? DEFAULT_QUANT_GATES.minActivePeriods,
    minPositivePeriodRatio: gatesOverride?.minPositivePeriodRatio ?? DEFAULT_QUANT_GATES.minPositivePeriodRatio,
    maxDrawdownPct: gatesOverride?.maxDrawdownPct ?? DEFAULT_QUANT_GATES.maxDrawdownPct,
    requireBenchmarkRiskEdge: gatesOverride?.requireBenchmarkRiskEdge ?? DEFAULT_QUANT_GATES.requireBenchmarkRiskEdge,
    minLag1mNetPct: gatesOverride?.minLag1mNetPct ?? DEFAULT_QUANT_GATES.minLag1mNetPct,
  };
  const coinFilter = new Set(baseCfg.coins.map(canonicalCoin).filter(Boolean));
  const lagMs = Number.isFinite(baseCfg.lagMs) ? clamp(Math.round(baseCfg.lagMs), 0, 3_600_000) : 0;

  let minT = Number.POSITIVE_INFINITY;
  let maxT = Number.NEGATIVE_INFINITY;
  for (const s of wallets) {
    for (const f of s.fills) {
      if (coinFilter.size > 0 && !coinFilter.has(f.coin)) continue;
      if (f.time < minT) minT = f.time;
      if (f.time > maxT) maxT = f.time;
    }
  }
  if (!Number.isFinite(minT) || maxT <= minT) {
    for (const [coin, pts] of Object.entries(candles)) {
      if (coinFilter.size > 0 && !coinFilter.has(coin)) continue;
      if (pts.length > 0) {
        minT = Math.min(minT, pts[0]![0]);
        maxT = Math.max(maxT, pts[pts.length - 1]![0]);
      }
    }
  }
  const spanMs = Number.isFinite(minT) && maxT > minT ? maxT - minT : 0;
  const numPeriods = spanMs >= 20 * DAY_MS ? 4 : spanMs >= 6 * DAY_MS ? 3 : spanMs > 0 ? 2 : 0;
  const periods: WalkForwardPeriod[] = [];

  if (numPeriods > 0) {
    const step = Math.max(1, Math.floor(spanMs / numPeriods));
    for (let i = 0; i < numPeriods; i++) {
      const pStart = minT + i * step;
      const pEnd = i + 1 === numPeriods ? maxT + 1 : minT + (i + 1) * step;
      const winSeries: WalletFillSeries[] = wallets.map((ws) => {
        // Strip leading orphan `Close *` fills per coin so closing a prior-window position never invents a phantom entry.
        const openedCoins = new Set<string>();
        const fills: WalletFill[] = [];
        for (const f of ws.fills) {
          if (f.time < pStart || f.time + lagMs >= pEnd) continue;
          if (coinFilter.size > 0 && !coinFilter.has(f.coin)) continue;
          const isClose = f.dir.toLowerCase().startsWith('close');
          if (isClose && !openedCoins.has(f.coin)) continue;
          if (!isClose) openedCoins.add(f.coin);
          fills.push(f);
        }
        return {
          wallet: ws.wallet,
          label: ws.label,
          accountValue: ws.accountValue,
          fills,
        };
      });
      // Strictly slice candles whose close (`c[0] + barMs`) occurs at or before `pEnd` (zero future lookahead).
      const winCandles: Record<string, CandleTuple[]> = {};
      for (const [coin, pts] of Object.entries(candles)) {
        const barMs = inferBarMs(pts);
        const sliced = pts.filter((c) => c[0] >= pStart - 3_600_000 && c[0] + barMs <= pEnd);
        if (sliced.length > 0) winCandles[coin] = sliced;
      }
      const r = simulateWalletCopy(winSeries, winCandles, baseCfg);
      const s = r.summary;
      const bret = s.benchmarkReturnPct;
      const bdd = s.benchmarkMaxDrawdownPct ?? null;
      const bsh = s.benchmarkSharpe ?? null;
      const beatRiskAdj =
        s.totalTrades > 0 &&
        s.netProfitPct > 0 &&
        (bret !== null && bdd !== null && bsh !== null
          ? (s.maxDrawdownPct < bdd && (s.netProfitPct >= 0.5 || s.netProfitPct >= bret)) ||
            s.sharpe > bsh ||
            s.netProfitPct >= bret
          : bret !== null
            ? s.netProfitPct >= bret
            : true);
      periods.push({
        index: i + 1,
        fromMs: pStart,
        toMs: pEnd - 1,
        trades: s.totalTrades,
        netProfitPct: finite(s.netProfitPct),
        maxDrawdownPct: finite(s.maxDrawdownPct),
        sharpe: finite(s.sharpe),
        calmar: finite(s.calmar ?? 0),
        totalCostsUsd: finite(s.totalFeesUsd + s.totalSlippageUsd + (s.totalFundingUsd ?? 0)),
        benchmarkReturnPct: bret,
        benchmarkMaxDrawdownPct: bdd,
        beatBenchmarkRiskAdj: beatRiskAdj,
      });
    }
  }

  const activePeriods = periods.filter((p) => p.trades > 0).length;
  const positivePeriods = periods.filter((p) => p.trades > 0 && p.netProfitPct > 0).length;
  const posRatio = activePeriods > 0 ? positivePeriods / activePeriods : 0;

  const sum = fullResult.summary;
  const totalCosts = sum.totalFeesUsd + sum.totalSlippageUsd + (sum.totalFundingUsd ?? 0);
  const sampleOk = sum.totalTrades >= g.minTotalTrades && activePeriods >= g.minActivePeriods;
  const expectancyOk = sum.totalTrades > 0 && sum.netProfitPct > 0 && sum.expectancyUsd > 0;
  const consistencyOk = activePeriods >= g.minActivePeriods && posRatio >= g.minPositivePeriodRatio;
  const ddOk = sum.maxDrawdownPct <= g.maxDrawdownPct;
  const bret = sum.benchmarkReturnPct;
  const bdd = sum.benchmarkMaxDrawdownPct ?? null;
  const bsh = sum.benchmarkSharpe ?? null;
  const benchEdgeOk = !g.requireBenchmarkRiskEdge
    ? ddOk
    : ddOk &&
      sum.netProfitPct > 0 &&
      (bret !== null && bdd !== null && bsh !== null
        ? (sum.maxDrawdownPct < bdd && (sum.netProfitPct >= 0.5 || sum.netProfitPct >= bret)) ||
          sum.sharpe > bsh ||
          (sum.netProfitPct > bret && sum.maxDrawdownPct <= bdd + 2)
        : bret !== null
          ? sum.netProfitPct >= bret || (sum.netProfitPct >= 0.5 && sum.maxDrawdownPct <= g.maxDrawdownPct * 0.5)
          : true);
  const lagOk = sum.totalTrades > 0 && !copyability.hftWarning && copyability.netPct1m >= g.minLag1mNetPct;

  const benchDetail =
    bret !== null && bdd !== null && bsh !== null
      ? `Strat ${sum.netProfitPct >= 0 ? '+' : ''}${sum.netProfitPct.toFixed(1)}% / DD ${sum.maxDrawdownPct.toFixed(1)}% / Sh ${sum.sharpe.toFixed(2)} vs B&H ${bret >= 0 ? '+' : ''}${bret.toFixed(1)}% / DD ${bdd.toFixed(1)}% / Sh ${bsh.toFixed(2)}`
      : bret !== null
        ? `Strat ${sum.netProfitPct >= 0 ? '+' : ''}${sum.netProfitPct.toFixed(1)}% / DD ${sum.maxDrawdownPct.toFixed(1)}% vs B&H ${bret >= 0 ? '+' : ''}${bret.toFixed(1)}% (max DD cap ${g.maxDrawdownPct.toFixed(0)}%)`
        : `DD ${sum.maxDrawdownPct.toFixed(1)}% (max ${g.maxDrawdownPct.toFixed(0)}%), Calmar ${(sum.calmar ?? 0).toFixed(2)}`;

  const gates: WalkForwardGate[] = [
    {
      id: 'sample_size',
      label: 'Sample & Windows',
      passed: sampleOk,
      detail: `${sum.totalTrades}/${g.minTotalTrades} trades across ${activePeriods}/${g.minActivePeriods} active windows`,
    },
    {
      id: 'positive_expectancy',
      label: 'Net Expectancy (Post-Cost)',
      passed: expectancyOk,
      detail: `${sum.netProfitPct >= 0 ? '+' : ''}${sum.netProfitPct.toFixed(2)}% net ($${sum.expectancyUsd >= 0 ? '+' : ''}${sum.expectancyUsd.toFixed(2)}/trade after $${totalCosts.toFixed(2)} fees+slip+funding)`,
    },
    {
      id: 'period_consistency',
      label: 'Rolling Window Consistency',
      passed: consistencyOk,
      detail: `${positivePeriods}/${activePeriods} active windows positive (${Math.round(posRatio * 100)}% vs ${Math.round(g.minPositivePeriodRatio * 100)}% min)`,
    },
    {
      id: 'benchmark_risk_edge',
      label: 'Risk-Adjusted vs Benchmark',
      passed: benchEdgeOk,
      detail: benchDetail,
    },
    {
      id: 'copyability_lag',
      label: '+1m Lag Survival',
      passed: lagOk,
      detail: `+1m ${copyability.netPct1m >= 0 ? '+' : ''}${copyability.netPct1m.toFixed(2)}%, +5m ${copyability.netPct5m >= 0 ? '+' : ''}${copyability.netPct5m.toFixed(2)}% (${copyability.label})`,
    },
  ];

  const refuseReasons = gates.filter((gItem) => !gItem.passed).map((gItem) => `${gItem.label}: ${gItem.detail}`);
  const criticalOk = sampleOk && expectancyOk && ddOk && benchEdgeOk && lagOk;
  const allPassed = criticalOk && consistencyOk;
  const verdict: 'PASS' | 'WARN' | 'REFUSE' = allPassed ? 'PASS' : criticalOk && refuseReasons.length <= 1 ? 'WARN' : 'REFUSE';

  return {
    passed: allPassed,
    verdict,
    activePeriods,
    positivePeriods,
    totalPeriods: periods.length,
    gates,
    refuseReasons,
    periods,
  };
}

/** Pure 1:1 twin of backend `evaluate_lead_lag_copyability`: scores 0m -> +1m -> +5m return retention locally. */
export function evaluateLeadLagCopyability(
  wallets: readonly WalletFillSeries[],
  candles: Readonly<Record<string, readonly CandleTuple[]>>,
  baseCfg: WalletBacktestConfig,
): LeadLagCopyability {
  const r0 = simulateWalletCopy(wallets, candles, { ...baseCfg, lagMs: 0 });
  const r1 = simulateWalletCopy(wallets, candles, { ...baseCfg, lagMs: 60_000 });
  const r5 = simulateWalletCopy(wallets, candles, { ...baseCfg, lagMs: 300_000 });
  const p0 = r0.summary.netProfitPct;
  const p1 = r1.summary.netProfitPct;
  const p5 = r5.summary.netProfitPct;
  const avgHoldMs = r0.summary.avgHoldMs;

  if (r0.summary.totalTrades === 0) {
    return {
      score: 0,
      label: 'No trades',
      netPct0m: 0,
      netPct1m: 0,
      netPct5m: 0,
      retention5mPct: 0,
      avgHoldMs: 0,
      hftWarning: false,
    };
  }

  let retention = 0;
  if (p0 > 0.5 && p5 > 0) retention = clamp((p5 / p0) * 100, 0, 150);
  else if (p0 > 0.5) retention = 0;
  else if (p5 > 0.5) retention = 100;

  const holdMin = avgHoldMs / 60_000;
  const hftWarning = holdMin < 15 || (p0 > 1 && retention < 35);
  const retPts = (clamp(retention, 0, 100) / 100) * 55;
  const holdPts = clamp(holdMin / 120, 0, 1) * 25;
  const profPts = p5 > 0 ? clamp((p5 / (p5 + 5)) * 20, 0, 20) : 0;
  const score = Math.round(clamp(retPts + holdPts + profPts, 0, 100) * 10) / 10;
  const label = hftWarning || score < 40 ? 'Low (Lag-Sensitive)' : score >= 70 && p5 > 0.5 ? 'High (Copyable)' : 'Moderate';

  return {
    score,
    label,
    netPct0m: finite(p0),
    netPct1m: finite(p1),
    netPct5m: finite(p5),
    retention5mPct: Math.round(retention * 10) / 10,
    avgHoldMs,
    hftWarning,
  };
}

function csvCell(v: string | number, isStringCol = false): string {
  let s = String(v);
  // Neutralize spreadsheet formula injection (CWE-1236) on text columns.
  if (isStringCol && /^[=+\-@\t\r]/.test(s)) {
    s = `'${s}`;
  }
  return /[",\r\n]/.test(s) ? `"${s.replaceAll('"', '""')}"` : s;
}

function safeIso(ms: number): string {
  if (!Number.isFinite(ms)) return '';
  const d = new Date(ms);
  return Number.isNaN(d.getTime()) ? '' : d.toISOString();
}

export function tradesToCsv(trades: readonly WalletCopyTrade[]): string {
  const header =
    'id,coin,side,entryTime,exitTime,entryPx,exitPx,notionalUsd,grossPnlUsd,feesUsd,slippageUsd,fundingUsd,netPnlUsd,returnPct,exitReason,sourceWallet';
  const rows = trades.map((t) =>
    [
      csvCell(t.id),
      csvCell(t.coin, true),
      csvCell(t.side, true),
      csvCell(safeIso(t.entryTime), true),
      csvCell(safeIso(t.exitTime), true),
      csvCell(finite(t.entryPx).toFixed(6)),
      csvCell(finite(t.exitPx).toFixed(6)),
      csvCell(finite(t.notionalUsd).toFixed(2)),
      csvCell(finite(t.grossPnlUsd).toFixed(2)),
      csvCell(finite(t.feesUsd).toFixed(2)),
      csvCell(finite(t.slippageUsd).toFixed(2)),
      csvCell(finite(t.fundingUsd ?? 0).toFixed(2)),
      csvCell(finite(t.netPnlUsd).toFixed(2)),
      csvCell(finite(t.returnPct).toFixed(2)),
      csvCell(t.exitReason, true),
      csvCell(t.sourceWallet, true),
    ].join(','),
  );
  return `${header}\n${rows.join('\n')}${rows.length ? '\n' : ''}`;
}
