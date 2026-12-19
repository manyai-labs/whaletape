/** Wallet-Follow Copy-Trade Strategy Tester View (lazy-loaded).
 *  Fetches historical Hyperliquid fills + candles once via `/api/whales/backtest`, then re-runs
 *  `simulateWalletCopy` locally in <2ms on any parameter tweak (lag, SL/TP, leverage, sizing,
 *  mirror/inverse, coin filter, multi-wallet consensus). */

import { batch, createEffect, createMemo, createSignal, For, onCleanup, onMount, Show, untrack } from 'solid-js';
import { ApiError } from '../lib/api';
import { formatPrice, formatTurnover, roughDecimals } from '../lib/format';
import { Icon } from '../lib/icons';
import { toast } from '../lib/toasts';
import { formatAlertTime } from '../lib/timezone';
import {
  DEFAULT_WALLET_BT_CONFIG,
  evaluateLeadLagCopyability,
  evaluateWalkForwardExam,
  simulateWalletCopy,
  tradesToCsv,
} from '../lib/wallet-backtest';
import {
  buildBacktestOverlay,
  buildShadowEquityCurve,
  buildShadowTradesOverlay,
  clearWalletChartOverlay,
  setWalletChartOverlay,
  shadowTradesToCsv,
  walletChartOverlay,
  type WalletChartOverlay,
} from '../lib/wallet-overlay';
import {
  createShadowStrategy,
  deleteShadowStrategy,
  demoteShadowStrategy,
  fetchShadowPromotion,
  fetchShadowStrategies,
  fetchShadowTrades,
  fetchShieldStatus,
  fetchSmartCohorts,
  fetchSmartLeaderboard,
  fetchStressTestSuite,
  fetchTradingPolicy,
  patchShadowStrategy,
  promoteShadowStrategy,
  runWalletBacktest,
  shortWallet,
} from '../lib/whale-intel-api';
import type {
  BacktestVenue,
  CandleTuple,
  CopyMode,
  CopySizing,
  EquityPoint,
  LeadLagCopyability,
  QuantExamGates,
  ShadowPromotionStatus,
  ShadowStrategySummary,
  ShadowTradeItem,
  ShieldStatusSnapshot,
  SmartCohortPreset,
  SmartWalletRow,
  StressTestSuiteReport,
  TradingPolicyResponse,
  WalkForwardExam,
  WalletBacktestConfig,
  WalletBacktestReport,
  WalletFillSeries,
} from '../lib/whale-intel-types';
import './intel.css';

export interface WalletBacktestViewProps {
  initialWallets?: Array<{ wallet: string; label?: string }>;
  initialVenue?: BacktestVenue;
  onJumpChart?(coin: string, fromMs: number, toMs: number): void;
  onPlotOverlay?(overlay: WalletChartOverlay): void;
  compact?: boolean;
}

const BACKTEST_VENUES: readonly { id: BacktestVenue; label: string }[] = [
  { id: 'hyperliquid-perp', label: 'Hyperliquid' },
  { id: 'gmx-perp', label: 'GMX v2' },
  { id: 'drift-perp', label: 'Drift' },
];
const LOOKBACKS = [7, 14, 30, 90] as const;
const LAG_OPTIONS = [
  { label: '0m (Instant)', ms: 0 },
  { label: '1m lag', ms: 60_000 },
  { label: '5m lag', ms: 300_000 },
  { label: '15m lag', ms: 900_000 },
  { label: '1h lag', ms: 3_600_000 },
] as const;

const EVM_RE = /^0x[a-fA-F0-9]{40}$/;
const SOL_RE = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;

const fmtMoney = (v: number): string => (!Number.isFinite(v) ? '—' : `${v >= 0 ? '+' : '-'}$${formatTurnover(Math.abs(v))}`);
const fmtPct = (v: number): string => (!Number.isFinite(v) ? '—' : `${v >= 0 ? '+' : ''}${v.toFixed(2)}%`);
const fmtWhen = (ms: number): string => (Number.isFinite(ms) ? formatAlertTime(ms) : '—');

function fmtHold(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '—';
  const min = ms / 60_000;
  if (min < 60) return `${Math.round(min)}m`;
  const h = min / 60;
  if (h < 48) return `${h.toFixed(1)}h`;
  return `${(h / 24).toFixed(1)}d`;
}

function EquityCurveSvg(props: { curve: readonly EquityPoint[]; initialCapital: number; benchmarkCoin: string | null }) {
  const geom = createMemo(() => {
    const pts = props.curve;
    if (pts.length < 2) return null;
    const W = 600;
    const H = 150;
    const padX = 8;
    const padY = 12;
    let minY = props.initialCapital;
    let maxY = props.initialCapital;
    for (const p of pts) {
      if (p.equity < minY) minY = p.equity;
      if (p.equity > maxY) maxY = p.equity;
      if (p.benchmarkEquity !== null) {
        if (p.benchmarkEquity < minY) minY = p.benchmarkEquity;
        if (p.benchmarkEquity > maxY) maxY = p.benchmarkEquity;
      }
    }
    const spanY = Math.max(1, maxY - minY);
    const t0 = pts[0]!.t;
    const rawT1 = pts[pts.length - 1]!.t;
    const xOf = (t: number, idx: number) =>
      rawT1 > t0 ? padX + ((t - t0) / (rawT1 - t0)) * (W - padX * 2) : padX + (idx / (pts.length - 1)) * (W - padX * 2);
    const yOf = (v: number) => H - padY - ((v - minY) / spanY) * (H - padY * 2);

    const eqLine = pts.map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(p.t, i).toFixed(1)},${yOf(p.equity).toFixed(1)}`).join(' ');
    const baseY = yOf(props.initialCapital);
    const area = `${eqLine} L${xOf(pts[pts.length - 1]!.t, pts.length - 1).toFixed(1)},${(H - padY).toFixed(1)} L${padX},${(H - padY).toFixed(1)} Z`;

    const benchPts = pts.filter((p) => p.benchmarkEquity !== null);
    const benchLine =
      benchPts.length >= 2
        ? benchPts
            .map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(p.t, i).toFixed(1)},${yOf(p.benchmarkEquity!).toFixed(1)}`)
            .join(' ')
        : null;

    const lastEq = pts[pts.length - 1]!.equity;
    return { W, H, eqLine, area, benchLine, baseY, minY, maxY, bull: lastEq >= props.initialCapital };
  });

  return (
    <Show when={geom()}>
      {(g) => (
        <div class="wbt-svg-wrap">
          <div class="wbt-legend num">
            <span>
              <strong classList={{ bull: g().bull, bear: !g().bull }}>Strategy Equity</strong>
              <Show when={g().benchLine && props.benchmarkCoin}>
                {' · '}
                <span class="dim">--- {props.benchmarkCoin} Buy &amp; Hold</span>
              </Show>
            </span>
            <span>
              Low ${formatTurnover(g().minY)} · High ${formatTurnover(g().maxY)}
            </span>
          </div>
          <svg class="wbt-svg" viewBox={`0 0 ${g().W} ${g().H}`} preserveAspectRatio="none">
            <line
              x1="0"
              x2={g().W}
              y1={g().baseY}
              y2={g().baseY}
              stroke="var(--border)"
              stroke-dasharray="3 3"
              stroke-width="1"
              vector-effect="non-scaling-stroke"
            />
            <path d={g().area} fill={g().bull ? 'var(--bull)' : 'var(--bear)'} fill-opacity="0.10" />
            <Show when={g().benchLine}>
              {(bl) => (
                <path
                  d={bl()}
                  fill="none"
                  stroke="var(--dim)"
                  stroke-width="1.3"
                  stroke-dasharray="4 3"
                  opacity="0.75"
                  vector-effect="non-scaling-stroke"
                />
              )}
            </Show>
            <path
              d={g().eqLine}
              fill="none"
              stroke={g().bull ? 'var(--bull)' : 'var(--bear)'}
              stroke-width="2"
              vector-effect="non-scaling-stroke"
            />
          </svg>
        </div>
      )}
    </Show>
  );
}

function ShadowEquitySvg(props: { strat: ShadowStrategySummary; trades: readonly ShadowTradeItem[] }) {
  const geom = createMemo(() => {
    const series = buildShadowEquityCurve(
      props.strat.initialCapital,
      props.strat.createdAt,
      props.strat.mtmEquity,
      props.trades,
      undefined,
      props.strat.realizedPnlUsd,
    );
    const pts = series.points;
    if (pts.length < 2) return null;
    const W = 560;
    const H = 92;
    const padX = 6;
    const padY = 8;
    const init = Number.isFinite(props.strat.initialCapital) && props.strat.initialCapital > 0 ? props.strat.initialCapital : pts[0]!.equity;
    let minY = init;
    let maxY = init;
    for (const p of pts) {
      if (p.equity < minY) minY = p.equity;
      if (p.equity > maxY) maxY = p.equity;
    }
    const spanY = Math.max(1, maxY - minY);
    const t0 = pts[0]!.t;
    const t1 = pts[pts.length - 1]!.t;
    const xOf = (t: number, i: number) =>
      t1 > t0 ? padX + ((t - t0) / (t1 - t0)) * (W - padX * 2) : padX + (i / (pts.length - 1)) * (W - padX * 2);
    const yOf = (v: number) => H - padY - ((v - minY) / spanY) * (H - padY * 2);
    const eqLine = pts.map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(p.t, i).toFixed(1)},${yOf(p.equity).toFixed(1)}`).join(' ');
    const lastX = xOf(pts[pts.length - 1]!.t, pts.length - 1).toFixed(1);
    const area = `${eqLine} L${lastX},${(H - padY).toFixed(1)} L${padX},${(H - padY).toFixed(1)} Z`;
    const baseY = yOf(init);
    const lastEq = pts[pts.length - 1]!.equity;
    const stratDd = Number.isFinite(props.strat.maxDrawdownPct) ? (props.strat.maxDrawdownPct ?? 0) : 0;
    const displayMtm = Number.isFinite(props.strat.mtmEquity) ? props.strat.mtmEquity : lastEq;
    return {
      W,
      H,
      eqLine,
      area,
      baseY,
      bull: lastEq >= init,
      displayMtm,
      peakEquity: series.peakEquity,
      maxDrawdownPct: Math.max(series.maxDrawdownPct, stratDd),
      liveCount: series.liveCount,
      liveNotionalSum: series.liveNotionalSum,
    };
  });

  return (
    <Show when={geom()}>
      {(g) => (
        <div class="wbt-svg-wrap" style={{ 'margin-bottom': '6px' }}>
          <div class="wbt-legend num">
            <span>
              <strong classList={{ bull: g().bull, bear: !g().bull }}>
                Live MTM ${formatTurnover(g().displayMtm)}
              </strong>
              {' · '}
              <span class="muted">Peak ${formatTurnover(g().peakEquity)}</span>
              {' · '}
              <span class="bear">Max DD -{g().maxDrawdownPct.toFixed(1)}%</span>
            </span>
            <Show when={g().liveCount > 0}>
              <span class="wi-badge warn">
                EXEC {g().liveCount} tr · ${formatTurnover(g().liveNotionalSum)}
              </span>
            </Show>
          </div>
          <svg
            class="exp-svg"
            style={{ height: '78px' }}
            viewBox={`0 0 ${g().W} ${g().H}`}
            preserveAspectRatio="none"
            aria-hidden="true"
          >
            <line
              x1="0"
              x2={g().W}
              y1={g().baseY}
              y2={g().baseY}
              stroke="var(--border)"
              stroke-dasharray="3 3"
              stroke-width="1"
              vector-effect="non-scaling-stroke"
            />
            <path d={g().area} fill={g().bull ? 'var(--bull)' : 'var(--bear)'} fill-opacity="0.11" />
            <path
              d={g().eqLine}
              fill="none"
              stroke={g().bull ? 'var(--bull)' : 'var(--bear)'}
              stroke-width="1.8"
              vector-effect="non-scaling-stroke"
            />
          </svg>
        </div>
      )}
    </Show>
  );
}

export default function WalletBacktestView(props: WalletBacktestViewProps) {
  const [venue, setVenue] = createSignal<BacktestVenue>(props.initialVenue ?? 'hyperliquid-perp');
  const [basket, setBasket] = createSignal<Array<{ wallet: string; label?: string }>>([]);
  const [manualAddr, setManualAddr] = createSignal('');
  const [suggestions, setSuggestions] = createSignal<SmartWalletRow[]>([]);
  const [cohorts, setCohorts] = createSignal<SmartCohortPreset[]>([]);
  const [selectedCohort, setSelectedCohort] = createSignal<SmartCohortPreset | null>(null);
  const [days, setDays] = createSignal<number>(30);
  const [cfg, setCfg] = createSignal<WalletBacktestConfig>({ ...DEFAULT_WALLET_BT_CONFIG });
  const [coinText, setCoinText] = createSignal('');

  const [loading, setLoading] = createSignal(false);
  const [error, setError] = createSignal<string | null>(null);
  const [rawSeries, setRawSeries] = createSignal<WalletFillSeries[] | null>(null);
  const [rawCandles, setRawCandles] = createSignal<Record<string, CandleTuple[]>>({});
  const [serverReport, setServerReport] = createSignal<WalletBacktestReport | null>(null);
  const [copyability, setCopyability] = createSignal<LeadLagCopyability | null>(null);
  const [serverExam, setServerExam] = createSignal<WalkForwardExam | null>(null);
  const [serverQuantGates, setServerQuantGates] = createSignal<QuantExamGates | undefined>(undefined);
  const [fetchedCfgSig, setFetchedCfgSig] = createSignal('');
  const [shieldStatus, setShieldStatus] = createSignal<ShieldStatusSnapshot | null>(null);
  const [policyResp, setPolicyResp] = createSignal<TradingPolicyResponse | null>(null);
  const [stressReport, setStressReport] = createSignal<StressTestSuiteReport | null>(null);
  const [shieldDrawer, setShieldDrawer] = createSignal<'closed' | 'policy' | 'stress'>('closed');
  const [shieldBusy, setShieldBusy] = createSignal(false);
  const [totalFills, setTotalFills] = createSignal(0);
  const [fetchedSig, setFetchedSig] = createSignal('');
  const [fetchedDays, setFetchedDays] = createSignal(30);

  // Live Forward Shadow Strategies state
  const [shadows, setShadows] = createSignal<ShadowStrategySummary[]>([]);
  const [shadowBusy, setShadowBusy] = createSignal(false);
  const [shadowMutating, setShadowMutating] = createSignal<Set<number>>(new Set());
  const [expandedShadow, setExpandedShadow] = createSignal<number | null>(null);
  const [shadowTrades, setShadowTrades] = createSignal<Record<number, ShadowTradeItem[]>>({});
  const [shadowPromos, setShadowPromos] = createSignal<Record<number, ShadowPromotionStatus>>({});
  const [shadowTradesLoading, setShadowTradesLoading] = createSignal<number | null>(null);
  const [shadowTradesErr, setShadowTradesErr] = createSignal<Record<number, string>>({});
  const [plottedOverlayId, setPlottedOverlayId] = createSignal<string | null>(null);
  const [promotingId, setPromotingId] = createSignal<number | null>(null);
  const [promoToken, setPromoToken] = createSignal('');
  const [promoMaxNtl, setPromoMaxNtl] = createSignal(25);
  const [promoDailyCap, setPromoDailyCap] = createSignal(15);
  const [promoConfirm, setPromoConfirm] = createSignal('');

  let disposed = false;
  let fetchSeq = 0;
  let shadowSeq = 0;
  let shadowTradesSeq = 0;
  let shieldStatusSeq = 0;
  let shieldDrawerSeq = 0;
  let shieldAuthBlocked = false;
  onCleanup(() => {
    disposed = true;
  });

  const openPromoteForm = (st: ShadowStrategySummary, promo: ShadowPromotionStatus) => {
    batch(() => {
      setPromotingId(st.id);
      setPromoToken('');
      setPromoMaxNtl(promo.liveMaxNotionalUsd);
      setPromoDailyCap(promo.liveDailyLossCapUsd);
      setPromoConfirm('');
    });
  };

  const closePromoteForm = () => {
    batch(() => {
      setPromotingId(null);
      setPromoToken('');
      setPromoConfirm('');
    });
  };

  const loadExpandedShadowTrades = async (id: number) => {
    const seq = ++shadowTradesSeq;
    try {
      const [resp, promo] = await Promise.all([
        fetchShadowTrades(id),
        fetchShadowPromotion(id).catch(() => null),
      ]);
      if (disposed || seq !== shadowTradesSeq) return;
      batch(() => {
        setShadowTrades((prev) => ({ ...prev, [id]: resp.trades }));
        if (promo) {
          setShadowPromos((prev) => ({ ...prev, [id]: promo }));
        }
        setShadowTradesErr((prev) => {
          if (!(id in prev)) return prev;
          const next = { ...prev };
          delete next[id];
          return next;
        });
      });
    } catch (e) {
      if (disposed || seq !== shadowTradesSeq) return;
      setShadowTradesErr((prev) => ({ ...prev, [id]: e instanceof Error ? e.message : 'Failed to load shadow trades' }));
    } finally {
      if (!disposed && seq === shadowTradesSeq && shadowTradesLoading() === id) {
        setShadowTradesLoading(null);
      }
    }
  };

  const handlePromoteShadow = async (st: ShadowStrategySummary, promo: ShadowPromotionStatus) => {
    if (shadowMutating().has(st.id)) return;
    const maxNtl = promoMaxNtl();
    const dailyCap = promoDailyCap();
    if (!Number.isFinite(maxNtl) || maxNtl < 10 || maxNtl > 500) {
      toast({ tone: 'warn', title: 'Invalid order cap', body: 'Max $/order must be between $10 and $500.' });
      return;
    }
    if (!Number.isFinite(dailyCap) || dailyCap < 5 || dailyCap > 500) {
      toast({ tone: 'warn', title: 'Invalid daily loss cap', body: 'Daily loss cap must be between $5 and $500.' });
      return;
    }
    let confirmPhrase: string | undefined;
    if (promo.requiresConfirmPhrase) {
      const typed = promoConfirm().trim();
      if (typed !== 'I_ACCEPT_REAL_LOSSES') {
        toast({ tone: 'warn', title: 'Confirmation required', body: 'Type I_ACCEPT_REAL_LOSSES to arm live capital.' });
        return;
      }
      confirmPhrase = typed;
    }
    const token = promoToken().trim() || undefined;
    setShadowMutating((prev) => new Set([...prev, st.id]));
    shadowSeq++;
    shadowTradesSeq++;
    try {
      const next = await promoteShadowStrategy(
        st.id,
        {
          liveMaxNotionalUsd: maxNtl,
          liveDailyLossCapUsd: dailyCap,
          confirm: confirmPhrase,
        },
        token,
      );
      if (disposed) return;
      shadowSeq++;
      shadowTradesSeq++;
      batch(() => {
        setShadowPromos((prev) => ({ ...prev, [st.id]: next }));
        setShadows((prev) =>
          prev.map((s) =>
            s.id === st.id
              ? {
                  ...s,
                  liveEnabled: next.liveEnabled,
                  liveMaxNotionalUsd: next.liveMaxNotionalUsd,
                  liveDailyLossCapUsd: next.liveDailyLossCapUsd,
                  promotedAt: next.promotedAt,
                }
              : s,
          ),
        );
        closePromoteForm();
      });
      toast({
        tone: 'info',
        title: 'Strategy promoted to micro-capital live_exec',
        body: `${st.name} armed in ${next.serverLiveMode.toUpperCase()} mode (max $${next.liveMaxNotionalUsd}/order).`,
      });
    } catch (e) {
      if (!disposed) {
        toast({ tone: 'warn', title: 'Promotion rejected', body: e instanceof Error ? e.message : 'Request failed' });
      }
    } finally {
      if (!disposed) {
        setShadowMutating((prev) => {
          const next = new Set(prev);
          next.delete(st.id);
          return next;
        });
      }
    }
  };

  const handleDemoteShadow = async (st: ShadowStrategySummary) => {
    if (shadowMutating().has(st.id)) return;
    setShadowMutating((prev) => new Set([...prev, st.id]));
    shadowSeq++;
    shadowTradesSeq++;
    try {
      await demoteShadowStrategy(st.id);
      if (disposed) return;
      shadowSeq++;
      const tSeq = ++shadowTradesSeq;
      batch(() => {
        setShadows((prev) => prev.map((s) => (s.id === st.id ? { ...s, liveEnabled: false } : s)));
        setShadowPromos((prev) => {
          const existing = prev[st.id];
          return existing ? { ...prev, [st.id]: { ...existing, liveEnabled: false } } : prev;
        });
        if (promotingId() === st.id) closePromoteForm();
      });
      const refreshed = await fetchShadowPromotion(st.id).catch(() => null);
      if (!disposed && tSeq === shadowTradesSeq && refreshed) {
        setShadowPromos((prev) => ({ ...prev, [st.id]: refreshed }));
      }
      toast({ tone: 'info', title: 'Demoted to paper shadow', body: `${st.name} live execution disabled.` });
    } catch (e) {
      if (!disposed) {
        toast({ tone: 'warn', title: 'Demote failed', body: e instanceof Error ? e.message : 'Request failed' });
      }
    } finally {
      if (!disposed) {
        setShadowMutating((prev) => {
          const next = new Set(prev);
          next.delete(st.id);
          return next;
        });
      }
    }
  };

  const loadShadows = async () => {
    const seq = ++shadowSeq;
    try {
      const resp = await fetchShadowStrategies();
      if (disposed || seq !== shadowSeq) return;
      setShadows(resp.strategies);
      const exp = expandedShadow();
      if (exp !== null && resp.strategies.some((s) => s.id === exp)) {
        void loadExpandedShadowTrades(exp);
      }
    } catch {
      // Offline or uninitialized
    }
  };

  const saveAsShadow = async () => {
    const items = basket();
    if (items.length === 0 || shadowBusy()) return;
    setShadowBusy(true);
    shadowSeq++;
    try {
      const c = cfg();
      const coh = selectedCohort();
      const firstLbl = items[0]?.label || shortWallet(items[0]!.wallet);
      const name = coh
        ? coh.name
        : items.length === 1
          ? `${c.mode === 'inverse' ? 'Inverse ' : ''}${firstLbl}`
          : `${c.mode === 'inverse' ? 'Inverse ' : ''}${firstLbl} +${items.length - 1}`;
      const sizing: 'fixed_pct' | 'fixed_usd' = c.sizing === 'fixed_usd' ? 'fixed_usd' : 'fixed_pct';
      const sizeValue =
        c.sizing === 'proportional'
          ? 20
          : sizing === 'fixed_pct'
            ? Math.min(100, Math.max(1, c.sizeValue))
            : Math.max(10, c.sizeValue);
      const created = await createShadowStrategy({
        name,
        wallets: items.map((w) => w.wallet),
        mode: c.mode,
        sizing,
        sizeValue,
        leverage: c.leverage,
        slippageBps: c.slippageBps,
        feeBps: c.feeBps,
        stopLossPct: c.stopLossPct,
        takeProfitPct: c.takeProfitPct,
        coins: c.coins,
        minConsensus: Math.min(c.minConsensus, items.length),
        initialCapital: c.initialCapital,
        cohort: coh?.id,
        cohortCoin: coh?.coin,
        rebalanceHours: coh ? 24 : undefined,
      });
      if (disposed) return;
      shadowSeq++;
      setShadows((prev) => [created, ...prev.filter((s) => s.id !== created.id)]);
      toast({
        tone: 'info',
        title: 'Live shadow strategy started',
        body:
          c.sizing === 'proportional'
            ? `${created.name} is now forward paper-trading (using 20% fixed equity sizing).`
            : `${created.name} is now forward paper-trading live Hyperliquid moves every 30s.`,
      });
    } catch (e) {
      if (!disposed) {
        toast({ tone: 'warn', title: 'Could not save shadow strategy', body: e instanceof Error ? e.message : 'Request failed' });
      }
    } finally {
      if (!disposed) setShadowBusy(false);
    }
  };

  const toggleShadowActive = async (strat: ShadowStrategySummary) => {
    if (shadowMutating().has(strat.id)) return;
    const nextActive = !strat.active;
    setShadowMutating((prev) => new Set([...prev, strat.id]));
    shadowSeq++;
    shadowTradesSeq++;
    try {
      await patchShadowStrategy(strat.id, { active: nextActive });
      if (disposed) return;
      shadowSeq++;
      const tSeq = ++shadowTradesSeq;
      batch(() => {
        setShadows((prev) =>
          prev.map((s) =>
            s.id === strat.id ? { ...s, active: nextActive, liveEnabled: nextActive ? s.liveEnabled : false } : s,
          ),
        );
        if (!nextActive) {
          setShadowPromos((prev) => {
            const existing = prev[strat.id];
            return existing ? { ...prev, [strat.id]: { ...existing, liveEnabled: false, eligible: false } } : prev;
          });
          if (promotingId() === strat.id) closePromoteForm();
        }
      });
      if (expandedShadow() === strat.id) {
        const refreshed = await fetchShadowPromotion(strat.id).catch(() => null);
        if (!disposed && tSeq === shadowTradesSeq && refreshed) {
          setShadowPromos((prev) => ({ ...prev, [strat.id]: refreshed }));
        }
      }
    } catch (e) {
      if (!disposed) {
        toast({ tone: 'warn', title: 'Update failed', body: e instanceof Error ? e.message : 'Could not update strategy' });
      }
    } finally {
      if (!disposed) {
        setShadowMutating((prev) => {
          const next = new Set(prev);
          next.delete(strat.id);
          return next;
        });
      }
    }
  };

  const toggleShadowNotify = async (strat: ShadowStrategySummary) => {
    if (shadowMutating().has(strat.id)) return;
    const nextNotify = !strat.notifyTelegram;
    setShadowMutating((prev) => new Set([...prev, strat.id]));
    shadowSeq++;
    try {
      await patchShadowStrategy(strat.id, { notifyTelegram: nextNotify });
      if (disposed) return;
      shadowSeq++;
      setShadows((prev) => prev.map((s) => (s.id === strat.id ? { ...s, notifyTelegram: nextNotify } : s)));
    } catch (e) {
      if (!disposed) {
        toast({ tone: 'warn', title: 'Alert toggle failed', body: e instanceof Error ? e.message : 'Could not update strategy' });
      }
    } finally {
      if (!disposed) {
        setShadowMutating((prev) => {
          const next = new Set(prev);
          next.delete(strat.id);
          return next;
        });
      }
    }
  };

  const removeShadow = async (id: number) => {
    if (shadowMutating().has(id)) return;
    setShadowMutating((prev) => new Set([...prev, id]));
    shadowSeq++;
    shadowTradesSeq++;
    try {
      await deleteShadowStrategy(id);
      if (disposed) return;
      shadowSeq++;
      shadowTradesSeq++;
      batch(() => {
        setShadows((prev) => prev.filter((s) => s.id !== id));
        setShadowTrades((prev) => {
          if (!(id in prev)) return prev;
          const next = { ...prev };
          delete next[id];
          return next;
        });
        setShadowPromos((prev) => {
          if (!(id in prev)) return prev;
          const next = { ...prev };
          delete next[id];
          return next;
        });
        setShadowTradesErr((prev) => {
          if (!(id in prev)) return prev;
          const next = { ...prev };
          delete next[id];
          return next;
        });
        if (expandedShadow() === id) setExpandedShadow(null);
        if (shadowTradesLoading() === id) setShadowTradesLoading(null);
        if (promotingId() === id) closePromoteForm();
        if (walletChartOverlay()?.id === `sh:${id}`) clearWalletChartOverlay();
      });
    } catch (e) {
      if (!disposed) {
        toast({ tone: 'warn', title: 'Delete failed', body: e instanceof Error ? e.message : 'Could not delete strategy' });
      }
    } finally {
      if (!disposed) {
        setShadowMutating((prev) => {
          const next = new Set(prev);
          next.delete(id);
          return next;
        });
      }
    }
  };

  const toggleExpandShadow = (id: number) => {
    if (expandedShadow() === id) {
      shadowTradesSeq++;
      batch(() => {
        setExpandedShadow(null);
        setShadowTradesLoading(null);
        if (promotingId() === id) closePromoteForm();
      });
      return;
    }
    batch(() => {
      setExpandedShadow(id);
      setShadowTradesLoading(id);
      if (promotingId() !== null && promotingId() !== id) closePromoteForm();
    });
    void loadExpandedShadowTrades(id);
  };

  const currentSig = createMemo(() => `${venue()}|${days()}|${basket().map((w) => w.wallet).join(',')}`);
  const isStale = createMemo(() => Boolean(fetchedSig()) && fetchedSig() !== currentSig());

  const patchCfg = (patch: Partial<WalletBacktestConfig>) => setCfg((prev) => ({ ...prev, ...patch }));

  const venueLabelText = createMemo(
    () => BACKTEST_VENUES.find((v) => v.id === venue())?.label ?? 'Hyperliquid',
  );

  const switchVenue = (nextVenue: BacktestVenue) => {
    if (venue() === nextVenue) return;
    fetchSeq++;
    batch(() => {
      setVenue(nextVenue);
      setLoading(false);
      setError(null);
      setSelectedCohort(null);
      setCopyability(null);
      setServerExam(null);
      setFetchedCfgSig('');
      // Clear incompatible addresses (e.g. Solana <-> EVM) and clamp minConsensus when switching venues.
      setBasket((prev) => {
        const next = prev.filter((w) => (nextVenue === 'drift-perp' ? SOL_RE.test(w.wallet) : EVM_RE.test(w.wallet)));
        const maxC = Math.max(1, next.length);
        if (cfg().minConsensus > maxC) patchCfg({ minConsensus: maxC });
        return next;
      });
    });
  };

  const addWallet = (wallet: string, label?: string): boolean => {
    const isDrift = venue() === 'drift-perp';
    const clean = isDrift ? wallet.trim() : wallet.trim().toLowerCase();
    if (isDrift ? !SOL_RE.test(clean) : !EVM_RE.test(clean)) {
      toast({
        tone: 'warn',
        title: 'Invalid address',
        body: isDrift
          ? 'Enter a valid Solana base58 pubkey for Drift.'
          : 'Enter a valid 42-character 0x EVM wallet address.',
      });
      return false;
    }
    const prev = basket();
    if (prev.some((w) => w.wallet === clean)) return true;
    if (prev.length >= 5) {
      toast({ tone: 'warn', title: 'Basket full', body: 'You can compare up to 5 wallets per backtest.' });
      return false;
    }
    batch(() => {
      setSelectedCohort(null);
      setBasket([...prev, { wallet: clean, label }]);
    });
    return true;
  };

  const removeWallet = (wallet: string) => {
    batch(() => {
      setSelectedCohort(null);
      setBasket((prev) => {
        const next = prev.filter((w) => w.wallet !== wallet);
        const maxC = Math.max(1, next.length);
        if (cfg().minConsensus > maxC) patchCfg({ minConsensus: maxC });
        return next;
      });
    });
  };

  const applyCohortPreset = (coh: SmartCohortPreset) => {
    if (coh.wallets.length === 0) {
      toast({ tone: 'warn', title: 'Cohort warming up', body: `${coh.name} has no active wallets yet.` });
      return;
    }
    const items = coh.wallets.slice(0, 5).map((w) => ({
      wallet: w.wallet.toLowerCase(),
      label: w.displayName ?? undefined,
    }));
    batch(() => {
      setVenue('hyperliquid-perp');
      setSelectedCohort(coh);
      setBasket(items);
      patchCfg({
        mode: coh.recommendedMode,
        minConsensus: Math.min(coh.recommendedConsensus, items.length),
      });
    });
    void runFetch(
      items.map((w) => w.wallet),
      days(),
      coh.id,
      coh.coin,
      'hyperliquid-perp',
    );
  };

  const runFetch = async (
    walletsOverride?: string[],
    daysOverride?: number,
    cohortIdOverride?: string,
    cohortCoinOverride?: string,
    venueOverride?: BacktestVenue,
  ) => {
    const useVenue = venueOverride ?? venue();
    const targets = walletsOverride ?? basket().map((w) => w.wallet);
    const useDays = daysOverride ?? days();
    const useCohort = useVenue === 'hyperliquid-perp' ? (cohortIdOverride ?? selectedCohort()?.id) : undefined;
    const useCohortCoin = useVenue === 'hyperliquid-perp' ? (cohortCoinOverride ?? selectedCohort()?.coin) : undefined;
    if (targets.length === 0 && !useCohort) {
      setError('Add at least one wallet address or pick a Dynamic Cohort preset above.');
      return;
    }
    const seq = ++fetchSeq;
    setLoading(true);
    setError(null);
    try {
      const reqCfg = untrack(cfg);
      const resp = await runWalletBacktest({
        wallets: targets,
        venue: useVenue,
        cohort: useCohort,
        cohortCoin: useCohortCoin,
        days: useDays,
        config: reqCfg,
        includeRaw: true,
      });
      if (disposed || seq !== fetchSeq) return;
      batch(() => {
        setTotalFills(resp.totalFills);
        setRawSeries(resp.series ?? null);
        setRawCandles(resp.candles ?? {});
        setServerReport(resp.result);
        setCopyability(resp.copyability ?? null);
        setServerExam(resp.walkForwardExam ?? null);
        setServerQuantGates(resp.quantGates);
        setFetchedCfgSig(JSON.stringify(reqCfg));
        setFetchedDays(resp.days);
        setFetchedSig(`${useVenue}|${useDays}|${resp.wallets.join(',')}`);
      });
    } catch (e) {
      if (disposed || seq !== fetchSeq) return;
      setError(e instanceof Error ? e.message : 'Backtest request failed');
    } finally {
      if (!disposed && seq === fetchSeq) setLoading(false);
    }
  };

  const loadShieldStatus = async () => {
    if (shieldAuthBlocked) return;
    const seq = ++shieldStatusSeq;
    try {
      const st = await fetchShieldStatus();
      if (
        !disposed &&
        seq === shieldStatusSeq &&
        st &&
        typeof st.mode === 'string' &&
        st.drawdown &&
        st.caps &&
        Number.isFinite(st.drawdown.currentDrawdownPct) &&
        Number.isFinite(st.drawdown.maxDrawdownCapPct) &&
        Number.isFinite(st.caps.maxDailyLossUsd)
      ) {
        setShieldStatus(st);
      }
    } catch (e) {
      if (e instanceof ApiError && (e.status === 401 || e.status === 403)) {
        shieldAuthBlocked = true;
      }
    }
  };

  const closeShieldDrawer = () => {
    shieldDrawerSeq++;
    batch(() => {
      setShieldDrawer('closed');
      setShieldBusy(false);
    });
  };

  const openPolicyView = async () => {
    if (shieldDrawer() === 'policy') {
      closeShieldDrawer();
      return;
    }
    const seq = ++shieldDrawerSeq;
    setShieldDrawer('policy');
    if (policyResp()) {
      setShieldBusy(false);
      return;
    }
    setShieldBusy(true);
    try {
      const pol = await fetchTradingPolicy();
      if (!disposed && seq === shieldDrawerSeq && pol && typeof pol.plainEnglish === 'string') {
        setPolicyResp(pol);
        if (pol.policy?.quantGates && !serverQuantGates()) {
          setServerQuantGates(pol.policy.quantGates);
        }
      }
    } catch (e) {
      if (!disposed && seq === shieldDrawerSeq) {
        toast({ tone: 'warn', title: 'Policy unavailable', body: e instanceof Error ? e.message : 'Request failed' });
      }
    } finally {
      if (!disposed && seq === shieldDrawerSeq) setShieldBusy(false);
    }
  };

  const runStressSuite = async (forceRerun = false) => {
    if (!forceRerun && shieldDrawer() === 'stress') {
      closeShieldDrawer();
      return;
    }
    const seq = ++shieldDrawerSeq;
    batch(() => {
      setShieldDrawer('stress');
      setShieldBusy(true);
    });
    try {
      const rep = await fetchStressTestSuite();
      if (!disposed && seq === shieldDrawerSeq && rep && Array.isArray(rep.scenarios)) {
        setStressReport(rep);
      }
    } catch (e) {
      if (!disposed && seq === shieldDrawerSeq) {
        toast({ tone: 'warn', title: 'Stress test unavailable', body: e instanceof Error ? e.message : 'Request failed' });
      }
    } finally {
      if (!disposed && seq === shieldDrawerSeq) setShieldBusy(false);
    }
  };

  onMount(() => {
    void loadShadows();
    void loadShieldStatus();
    const shadowTimer = setInterval(() => {
      void loadShadows();
      void loadShieldStatus();
    }, 30_000);
    onCleanup(() => clearInterval(shadowTimer));
    void (async () => {
      try {
        const [lb, coh] = await Promise.all([
          fetchSmartLeaderboard({ window: 'month', sort: 'score', limit: 15 }),
          fetchSmartCohorts().catch(() => null),
        ]);
        if (disposed) return;
        setSuggestions(lb.rows);
        if (coh?.cohorts) setCohorts(coh.cohorts);
        if (
          venue() === 'hyperliquid-perp' &&
          basket().length === 0 &&
          (!props.initialWallets || props.initialWallets.length === 0) &&
          lb.rows[0]
        ) {
          const top = lb.rows[0];
          setBasket([{ wallet: top.wallet.toLowerCase(), label: top.displayName ?? undefined }]);
        }
      } catch {
        // Offline or warming up
      }
    })();
  });

  // React to incoming `initialWallets` & `initialVenue` (e.g. clicking "Test" on a Smart Money / Multi-Venue row)
  let lastInitKey = '';
  createEffect(() => {
    const incoming = props.initialWallets;
    const incVenue = props.initialVenue ?? 'hyperliquid-perp';
    if (!incoming || incoming.length === 0) return;
    const key = `${incVenue}|${incoming.map((w) => w.wallet.trim()).join(',')}`;
    if (key === lastInitKey) return;
    lastInitKey = key;
    const normalized = incoming
      .map((w) => ({
        wallet: incVenue === 'drift-perp' ? w.wallet.trim() : w.wallet.trim().toLowerCase(),
        label: w.label,
      }))
      .filter((w) => (incVenue === 'drift-perp' ? SOL_RE.test(w.wallet) : EVM_RE.test(w.wallet)))
      .slice(0, 5);
    if (normalized.length > 0) {
      batch(() => {
        setVenue(incVenue);
        setSelectedCohort(null);
        setBasket(normalized);
      });
      void untrack(() => runFetch(normalized.map((w) => w.wallet), days(), undefined, undefined, incVenue));
    }
  });

  const cfgMatchesServer = createMemo(() => Boolean(fetchedCfgSig()) && JSON.stringify(cfg()) === fetchedCfgSig());

  // Instant local re-simulation whenever user tweaks strategy parameters on fetched fills/candles!
  const report = createMemo<WalletBacktestReport | null>(() => {
    if (cfgMatchesServer() && serverReport()) return serverReport();
    const series = rawSeries();
    if (series) {
      return simulateWalletCopy(series, rawCandles(), cfg());
    }
    return serverReport();
  });

  // Keep Lead-Lag Copyability synchronized locally when strategy config (mode/SL/TP/leverage/coins/consensus) changes.
  const copyCfgSig = createMemo(() => {
    const c = cfg();
    return JSON.stringify({
      initialCapital: c.initialCapital,
      mode: c.mode,
      sizing: c.sizing,
      sizeValue: c.sizeValue,
      leverage: c.leverage,
      slippageBps: c.slippageBps,
      feeBps: c.feeBps,
      fundingBps8h: c.fundingBps8h ?? 1.0,
      stopLossPct: c.stopLossPct,
      takeProfitPct: c.takeProfitPct,
      coins: c.coins,
      minConsensus: c.minConsensus,
      maxOpenPositions: c.maxOpenPositions,
    });
  });

  const effectiveCopyability = createMemo<LeadLagCopyability | null>(() => {
    if (cfgMatchesServer() && copyability()) return copyability();
    const series = rawSeries();
    if (series) {
      copyCfgSig();
      return evaluateLeadLagCopyability(series, rawCandles(), untrack(cfg));
    }
    return copyability();
  });

  const effectiveWalkForwardExam = createMemo<WalkForwardExam | null>(() => {
    if (cfgMatchesServer() && serverExam()) return serverExam();
    const series = rawSeries();
    const rep = report();
    const cp = effectiveCopyability();
    if (series && rep && cp) {
      return evaluateWalkForwardExam(series, rawCandles(), cfg(), rep, cp, serverQuantGates());
    }
    return serverExam();
  });

  const exportCsv = () => {
    const rep = report();
    if (!rep || rep.trades.length === 0) return;
    const blob = new Blob([tradesToCsv(rep.trades)], { type: 'text/csv;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `whaletape-wallet-backtest-${fetchedDays()}d.csv`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };

  const buildCurrentOverlay = (rep: WalletBacktestReport, idOverride?: string) => {
    const items = basket();
    const firstLbl = items[0]?.label || (items[0] ? shortWallet(items[0].wallet) : 'Wallet');
    const title =
      items.length > 1 ? `${firstLbl} +${items.length - 1} (${cfg().mode})` : `${firstLbl} (${cfg().mode})`;
    return buildBacktestOverlay(title, rep.trades, undefined, idOverride);
  };

  const plotOnChart = () => {
    const rep = report();
    if (!rep || rep.trades.length === 0) return;
    const ov = buildCurrentOverlay(rep);
    setPlottedOverlayId(ov.id);
    setWalletChartOverlay(ov);
    if (props.onPlotOverlay) {
      props.onPlotOverlay(ov);
    } else if (ov.focusCoin && ov.focusSpan) {
      props.onJumpChart?.(ov.focusCoin, ov.focusSpan[0], ov.focusSpan[1]);
    }
    toast({
      tone: 'info',
      title: 'Plotted trades on chart',
      body: `Showing ${ov.trades.length} simulated trades${ov.focusCoin ? ` (focused on ${ov.focusCoin})` : ''}.`,
    });
  };

  // Keep plotted backtest overlay live-synced when user tweaks parameters locally!
  createEffect(() => {
    const rep = report();
    const activeId = plottedOverlayId();
    if (!activeId || isStale()) return;
    const cur = untrack(() => walletChartOverlay());
    if (!cur || cur.id !== activeId) return;
    if (!rep || rep.trades.length === 0) {
      clearWalletChartOverlay();
      setPlottedOverlayId(null);
      return;
    }
    setWalletChartOverlay(buildCurrentOverlay(rep, activeId));
  });

  return (
    <div class="wbt-wrap" classList={{ compact: props.compact }}>
      <div class="wi-card">
        <div class="wi-card-head">
          <span>Tracked Wallet Basket (1–5 Wallets)</span>
          <span style={{ display: 'inline-flex', gap: '6px', 'align-items': 'center', 'flex-wrap': 'wrap' }}>
            <span class="wi-seg">
              <For each={BACKTEST_VENUES}>
                {(v) => (
                  <button
                    type="button"
                    aria-pressed={venue() === v.id}
                    classList={{ on: venue() === v.id }}
                    onClick={() => switchVenue(v.id)}
                  >
                    {v.label}
                  </button>
                )}
              </For>
            </span>
            <span class="wi-seg">
              <For each={LOOKBACKS}>
                {(d) => (
                  <button
                    type="button"
                    aria-pressed={days() === d}
                    classList={{ on: days() === d }}
                    onClick={() => setDays(d)}
                  >
                    {d}d
                  </button>
                )}
              </For>
            </span>
          </span>
        </div>

        <Show when={cohorts().length > 0 && venue() === 'hyperliquid-perp'}>
          <div class="wi-bar" style={{ gap: '4px' }}>
            <span class="dim" style={{ 'font-size': '.62rem', 'margin-right': '2px' }}>
              Dynamic Cohorts:
            </span>
            <For each={cohorts()}>
              {(coh) => (
                <button
                  class="wi-btn xs"
                  classList={{ on: selectedCohort()?.id === coh.id }}
                  title={`${coh.description} (${coh.wallets.length} wallets · auto-rebalances every 24h in Live Shadow)`}
                  disabled={loading() || coh.wallets.length === 0}
                  onClick={() => applyCohortPreset(coh)}
                >
                  {coh.name}
                  {coh.recommendedMode === 'inverse' ? ' ↺' : ''}
                </button>
              )}
            </For>
          </div>
        </Show>

        <div class="wi-bar">
          <For
            each={basket()}
            fallback={
              <span class="dim">
                {venue() === 'drift-perp'
                  ? 'Paste a Solana Drift wallet pubkey or click Test from Multi-Venue Whales.'
                  : venue() === 'gmx-perp'
                    ? 'Paste an Arbitrum/Avalanche 0x GMX v2 wallet or click Test from Multi-Venue Whales.'
                    : 'Pick a Smart Money wallet or paste a 0x address.'}
              </span>
            }
          >
            {(w) => (
              <span class="wi-pill num" title={w.wallet}>
                <span>{w.label ? `${w.label} (${shortWallet(w.wallet)})` : shortWallet(w.wallet)}</span>
                <button aria-label="Remove wallet" onClick={() => removeWallet(w.wallet)}>
                  <Icon name="close" size={10} />
                </button>
              </span>
            )}
          </For>
        </div>

        <div class="wi-bar">
          <Show when={suggestions().length > 0 && venue() === 'hyperliquid-perp'}>
            <select
              class="wi-select"
              value=""
              onChange={(e) => {
                const addr = e.currentTarget.value;
                const hit = suggestions().find((s) => s.wallet === addr);
                if (addr) addWallet(addr, hit?.displayName ?? undefined);
                e.currentTarget.value = '';
              }}
            >
              <option value="">+ Pick from Smart Money…</option>
              <For each={suggestions()}>
                {(s) => (
                  <option value={s.wallet}>
                    #{s.rank} {s.displayName || shortWallet(s.wallet)} (Score {s.smartScore.toFixed(0)})
                  </option>
                )}
              </For>
            </select>
          </Show>
          <input
            class="wi-input"
            style={{ flex: '1 1 160px', 'min-width': '120px' }}
            placeholder={venue() === 'drift-perp' ? 'Paste Solana Drift pubkey…' : 'Paste 0x wallet address…'}
            value={manualAddr()}
            onInput={(e) => setManualAddr(e.currentTarget.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter' && manualAddr().trim()) {
                if (addWallet(manualAddr())) setManualAddr('');
              }
            }}
          />
          <button
            type="button"
            class="wi-btn"
            onClick={() => {
              if (!manualAddr().trim()) return;
              if (addWallet(manualAddr())) setManualAddr('');
            }}
          >
            <Icon name="plus" size={11} /> Add
          </button>
          <button class="wi-btn primary" onClick={() => void runFetch()} disabled={loading() || basket().length === 0}>
            <Icon name="play" size={11} />
            {loading() ? 'Fetching fills…' : 'Run Backtest'}
          </button>
          <button
            class="wi-btn"
            title={
              venue() === 'hyperliquid-perp'
                ? 'Start forward paper-trading this wallet basket on live Hyperliquid moves'
                : 'Live Forward Shadow currently tracks Hyperliquid baskets (switch to Hyperliquid to save)'
            }
            onClick={() => void saveAsShadow()}
            disabled={shadowBusy() || basket().length === 0 || venue() !== 'hyperliquid-perp'}
          >
            <Icon name="alarm" size={11} />
            {shadowBusy() ? 'Saving…' : 'Save Live Shadow'}
          </button>
        </div>

        <div class="wbt-controls">
          <div class="wbt-field">
            <label>Direction</label>
            <span class="wi-seg">
              <button classList={{ on: cfg().mode === 'mirror' }} onClick={() => patchCfg({ mode: 'mirror' as CopyMode })}>
                Mirror
              </button>
              <button classList={{ on: cfg().mode === 'inverse' }} onClick={() => patchCfg({ mode: 'inverse' as CopyMode })}>
                Inverse
              </button>
            </span>
          </div>
          <div class="wbt-field">
            <label>Capital ($)</label>
            <input
              class="wi-input num"
              type="number"
              min="100"
              step="1000"
              value={cfg().initialCapital}
              onInput={(e) => {
                const v = e.currentTarget.valueAsNumber;
                if (Number.isFinite(v) && v >= 100) patchCfg({ initialCapital: v });
              }}
            />
          </div>
          <div class="wbt-field">
            <label>Position Sizing</label>
            <select
              class="wi-select"
              value={cfg().sizing}
              onChange={(e) => {
                const sizing = e.currentTarget.value as CopySizing;
                const defVal = sizing === 'fixed_usd' ? 2_500 : sizing === 'proportional' ? 1 : 20;
                patchCfg({ sizing, sizeValue: defVal });
              }}
            >
              <option value="fixed_pct">Fixed % Equity</option>
              <option value="fixed_usd">Fixed $ Notional</option>
              <option value="proportional">Proportional</option>
            </select>
          </div>
          <div class="wbt-field">
            <label>{cfg().sizing === 'fixed_pct' ? 'Size (% Eq)' : cfg().sizing === 'fixed_usd' ? 'Size ($)' : 'Scale (×)'}</label>
            <input
              class="wi-input num"
              type="number"
              min="0.05"
              step={cfg().sizing === 'fixed_usd' ? '500' : cfg().sizing === 'proportional' ? '0.25' : '5'}
              value={cfg().sizeValue}
              onInput={(e) => {
                const v = e.currentTarget.valueAsNumber;
                if (Number.isFinite(v) && v > 0) patchCfg({ sizeValue: v });
              }}
            />
          </div>
          <div class="wbt-field">
            <label>Leverage (×)</label>
            <input
              class="wi-input num"
              type="number"
              min="1"
              max="20"
              step="1"
              value={cfg().leverage}
              onInput={(e) => {
                const v = e.currentTarget.valueAsNumber;
                if (Number.isFinite(v) && v >= 1) patchCfg({ leverage: v });
              }}
            />
          </div>
          <div class="wbt-field">
            <label>Execution Lag</label>
            <select class="wi-select" value={cfg().lagMs} onChange={(e) => patchCfg({ lagMs: Number(e.currentTarget.value) })}>
              <For each={LAG_OPTIONS}>{(l) => <option value={l.ms}>{l.label}</option>}</For>
            </select>
          </div>
          <div class="wbt-field">
            <label>Slip / Fee (bps)</label>
            <div style={{ display: 'flex', gap: '4px' }}>
              <input
                class="wi-input num"
                style={{ width: '50%', 'min-width': 0 }}
                type="number"
                min="0"
                max="200"
                step="1"
                aria-label="Slippage in basis points"
                title="Slippage (bps)"
                value={cfg().slippageBps}
                onInput={(e) => {
                  const v = e.currentTarget.valueAsNumber;
                  if (Number.isFinite(v)) patchCfg({ slippageBps: Math.min(200, Math.max(0, v)) });
                }}
                onBlur={(e) => {
                  if (!e.currentTarget.value.trim()) patchCfg({ slippageBps: 0 });
                  e.currentTarget.value = String(cfg().slippageBps);
                }}
              />
              <input
                class="wi-input num"
                style={{ width: '50%', 'min-width': 0 }}
                type="number"
                min="0"
                max="100"
                step="0.5"
                aria-label="Taker fee in basis points"
                title="Taker fee (bps)"
                value={cfg().feeBps}
                onInput={(e) => {
                  const v = e.currentTarget.valueAsNumber;
                  if (Number.isFinite(v)) patchCfg({ feeBps: Math.min(100, Math.max(0, v)) });
                }}
                onBlur={(e) => {
                  if (!e.currentTarget.value.trim()) patchCfg({ feeBps: 0 });
                  e.currentTarget.value = String(cfg().feeBps);
                }}
              />
            </div>
          </div>
          <div class="wbt-field">
            <label>Funding (bps/8h)</label>
            <input
              class="wi-input num"
              type="number"
              min="0"
              max="50"
              step="0.5"
              aria-label="Perpetual funding drag in basis points per 8 hours"
              title="Perp funding drag (bps per 8h, 0–50)"
              value={cfg().fundingBps8h ?? 1.0}
              onInput={(e) => {
                const v = e.currentTarget.valueAsNumber;
                if (Number.isFinite(v)) patchCfg({ fundingBps8h: Math.min(50, Math.max(0, v)) });
              }}
              onBlur={(e) => {
                if (!e.currentTarget.value.trim()) patchCfg({ fundingBps8h: 0 });
                e.currentTarget.value = String(cfg().fundingBps8h ?? 1.0);
              }}
            />
          </div>
          <div class="wbt-field">
            <label>Stop-Loss / TP (%)</label>
            <div style={{ display: 'flex', gap: '4px' }}>
              <input
                class="wi-input num"
                style={{ width: '50%' }}
                type="number"
                min="0"
                max="90"
                step="0.5"
                placeholder="SL%"
                value={cfg().stopLossPct ?? ''}
                onInput={(e) => {
                  const raw = e.currentTarget.value.trim();
                  if (!raw) patchCfg({ stopLossPct: null });
                  else if (Number.isFinite(e.currentTarget.valueAsNumber)) patchCfg({ stopLossPct: e.currentTarget.valueAsNumber });
                }}
              />
              <input
                class="wi-input num"
                style={{ width: '50%' }}
                type="number"
                min="0"
                max="500"
                step="1"
                placeholder="TP%"
                value={cfg().takeProfitPct ?? ''}
                onInput={(e) => {
                  const raw = e.currentTarget.value.trim();
                  if (!raw) patchCfg({ takeProfitPct: null });
                  else if (Number.isFinite(e.currentTarget.valueAsNumber)) patchCfg({ takeProfitPct: e.currentTarget.valueAsNumber });
                }}
              />
            </div>
          </div>
          <div class="wbt-field">
            <label>Coins (optional)</label>
            <input
              class="wi-input"
              placeholder="BTC, ETH, kPEPE"
              value={coinText()}
              onInput={(e) => {
                const raw = e.currentTarget.value;
                setCoinText(raw);
                patchCfg({
                  coins: raw
                    .split(/[,\s]+/)
                    .map((s) => s.trim())
                    .filter(Boolean),
                });
              }}
            />
          </div>
          <Show when={basket().length >= 2}>
            <div class="wbt-field">
              <label>Min Consensus</label>
              <select class="wi-select" value={cfg().minConsensus} onChange={(e) => patchCfg({ minConsensus: Number(e.currentTarget.value) })}>
                <For each={Array.from({ length: basket().length }, (_, i) => i + 1)}>
                  {(n) => (
                    <option value={n} selected={n === cfg().minConsensus}>
                      {n} of {basket().length} wallets
                    </option>
                  )}
                </For>
              </select>
            </div>
          </Show>
        </div>
      </div>

      <Show when={isStale() && !loading()}>
        <div class="wi-bar dim" style={{ 'font-size': '.65rem' }}>
          <span>Venue, wallet basket, or lookback changed since the last fetch.</span>
          <button type="button" class="wi-btn xs primary" onClick={() => void runFetch()} disabled={loading()}>
            Refresh Backtest
          </button>
        </div>
      </Show>

      <Show when={error()}>{(err) => <div class="wi-err">{err()}</div>}</Show>

      <Show
        when={report()}
        fallback={
          <div class="wi-empty">
            {loading()
              ? `Loading ${venueLabelText()} historical fills and candles…`
              : `Select 1–5 ${venueLabelText()} wallets and click Run Backtest to simulate historical copy-trading performance.`}
          </div>
        }
      >
        {(rep) => {
          const s = () => rep().summary;
          return (
            <>
              <div class="wi-grid num">
                <div class="wi-kpi">
                  <span class="wi-kpi-lbl">Net Profit</span>
                  <span class="wi-kpi-val" classList={{ bull: s().netProfitUsd > 0, bear: s().netProfitUsd < 0 }}>
                    {fmtMoney(s().netProfitUsd)}
                  </span>
                  <span class="wi-kpi-sub" classList={{ bull: s().netProfitPct > 0, bear: s().netProfitPct < 0 }}>
                    {fmtPct(s().netProfitPct)} · Eq ${formatTurnover(s().finalEquity)}
                  </span>
                </div>
                <div class="wi-kpi">
                  <span class="wi-kpi-lbl">Max Drawdown</span>
                  <span class="wi-kpi-val bear">-{s().maxDrawdownPct.toFixed(2)}%</span>
                  <span class="wi-kpi-sub">-${formatTurnover(s().maxDrawdownUsd)} peak-to-trough</span>
                </div>
                <div class="wi-kpi">
                  <span class="wi-kpi-lbl">Win Rate</span>
                  <span class="wi-kpi-val">{(s().winRate * 100).toFixed(1)}%</span>
                  <span class="wi-kpi-sub">
                    {s().winningTrades}W / {s().losingTrades}L ({s().totalTrades} trades)
                  </span>
                </div>
                <div class="wi-kpi">
                  <span class="wi-kpi-lbl">Profit Factor</span>
                  <span class="wi-kpi-val" classList={{ bull: s().profitFactor >= 1.2, bear: s().profitFactor > 0 && s().profitFactor < 1 }}>
                    {s().profitFactor.toFixed(2)}
                  </span>
                  <span class="wi-kpi-sub">Exp {fmtMoney(s().expectancyUsd)}/trade</span>
                </div>
                <div class="wi-kpi">
                  <span class="wi-kpi-lbl">Sharpe / Calmar</span>
                  <span class="wi-kpi-val">
                    {s().sharpe.toFixed(2)} / {(s().calmar ?? 0).toFixed(2)}
                  </span>
                  <span class="wi-kpi-sub">Sortino {s().sortino.toFixed(2)} · Hold {fmtHold(s().avgHoldMs)}</span>
                </div>
                <div class="wi-kpi">
                  <span class="wi-kpi-lbl">Costs &amp; Benchmark</span>
                  <span class="wi-kpi-val">-${formatTurnover(s().totalFeesUsd + s().totalSlippageUsd + (s().totalFundingUsd ?? 0))}</span>
                  <span class="wi-kpi-sub">
                    {s().benchmarkReturnPct !== null && s().benchmarkCoin
                      ? `${s().benchmarkCoin} B&H ${fmtPct(s().benchmarkReturnPct!)}${s().benchmarkMaxDrawdownPct !== null && s().benchmarkMaxDrawdownPct !== undefined ? ` (DD -${s().benchmarkMaxDrawdownPct!.toFixed(1)}%)` : ''}`
                      : `${totalFills()} raw fills`}
                  </span>
                </div>
              </div>

              <Show when={effectiveCopyability()}>
                {(cp) => {
                  const hasTrades = () => cp().label !== 'No trades';
                  return (
                    <div class="wi-card" style={{ padding: '6px 10px' }}>
                      <div class="wi-bar num" style={{ 'justify-content': 'space-between', 'font-size': '.64rem' }}>
                        <span style={{ display: 'inline-flex', 'align-items': 'center', gap: '6px', 'flex-wrap': 'wrap' }}>
                          <strong>Lead-Lag Copyability:</strong>
                          <span
                            class="wi-badge"
                            classList={{
                              bull: hasTrades() && cp().score >= 70 && !cp().hftWarning,
                              warn: hasTrades() && (cp().hftWarning || cp().score < 40),
                            }}
                          >
                            {hasTrades() ? `${cp().score.toFixed(0)}/100 · ${cp().label}` : cp().label}
                          </span>
                          <Show when={cp().hftWarning}>
                            <span class="bear" style={{ 'font-size': '.61rem' }}>
                              Edge decays rapidly with lag — HFT/scalp profile
                            </span>
                          </Show>
                        </span>
                        <Show when={hasTrades()}>
                          <span class="muted">
                            0m <strong classList={{ bull: cp().netPct0m > 0, bear: cp().netPct0m < 0 }}>{fmtPct(cp().netPct0m)}</strong>
                            {' → +1m '}
                            <strong classList={{ bull: cp().netPct1m > 0, bear: cp().netPct1m < 0 }}>{fmtPct(cp().netPct1m)}</strong>
                            {' → +5m '}
                            <strong classList={{ bull: cp().netPct5m > 0, bear: cp().netPct5m < 0 }}>{fmtPct(cp().netPct5m)}</strong>
                            {` (${cp().retention5mPct.toFixed(0)}% retained)`}
                          </span>
                        </Show>
                      </div>
                    </div>
                  );
                }}
              </Show>

              <Show when={effectiveWalkForwardExam()}>
                {(ex) => (
                  <div class="wi-card">
                    <div class="wi-card-head" style={{ 'flex-wrap': 'wrap', gap: '6px' }}>
                      <span style={{ display: 'inline-flex', 'align-items': 'center', gap: '6px', 'flex-wrap': 'wrap' }}>
                        <strong>Walk-Forward Quant Exam</strong>
                        <span
                          class="wi-badge"
                          classList={{
                            bull: ex().verdict === 'PASS',
                            warn: ex().verdict === 'WARN',
                            bear: ex().verdict === 'REFUSE',
                          }}
                        >
                          {ex().verdict}
                        </span>
                        <span class="dim num" style={{ 'font-size': '.61rem' }}>
                          {ex().positivePeriods}/{ex().activePeriods} active windows positive (post-fee, slip &amp; funding)
                        </span>
                      </span>
                    </div>
                    <div style={{ padding: '4px 0 6px', display: 'flex', 'flex-wrap': 'wrap', gap: '6px', 'font-size': '.61rem' }}>
                      <For each={ex().gates}>
                        {(g) => (
                          <span
                            class="wi-badge"
                            classList={{ bull: g.passed, bear: !g.passed }}
                            title={g.detail}
                          >
                            {g.passed ? '✓' : '✕'} {g.label}
                          </span>
                        )}
                      </For>
                    </div>
                    <Show when={ex().refuseReasons.length > 0}>
                      <div class="dim num" style={{ 'font-size': '.6rem', 'margin-bottom': '6px', 'line-height': '1.4' }}>
                        {ex().refuseReasons.join(' · ')}
                      </div>
                    </Show>
                    <Show when={ex().periods.length > 0}>
                      <div style={{ 'overflow-x': 'auto' }}>
                        <table class="wi-table num">
                          <thead>
                            <tr>
                              <th>Window</th>
                              <th class="r">Trades</th>
                              <th class="r">Strat %</th>
                              <th class="r">B&amp;H %</th>
                              <th class="r">Strat DD</th>
                              <th class="r">B&amp;H DD</th>
                              <th class="r">Sharpe / Calmar</th>
                              <th class="r">Costs</th>
                            </tr>
                          </thead>
                          <tbody>
                            <For each={ex().periods}>
                              {(p) => (
                                <tr>
                                  <td class="dim">
                                    P{p.index} ({fmtWhen(p.fromMs)} → {fmtWhen(p.toMs)})
                                  </td>
                                  <td class="r">{p.trades}</td>
                                  <td class="r" classList={{ bull: p.trades > 0 && p.netProfitPct > 0, bear: p.trades > 0 && p.netProfitPct < 0, dim: p.trades === 0 }}>
                                    {p.trades > 0 ? fmtPct(p.netProfitPct) : '—'}
                                  </td>
                                  <td class="r dim">
                                    {p.benchmarkReturnPct !== null && Number.isFinite(p.benchmarkReturnPct) ? fmtPct(p.benchmarkReturnPct) : '—'}
                                  </td>
                                  <td class="r" classList={{ bear: p.trades > 0, dim: p.trades === 0 }}>
                                    {p.trades > 0 ? `-${p.maxDrawdownPct.toFixed(1)}%` : '—'}
                                  </td>
                                  <td class="r dim">
                                    {p.benchmarkMaxDrawdownPct !== null && Number.isFinite(p.benchmarkMaxDrawdownPct)
                                      ? `-${p.benchmarkMaxDrawdownPct.toFixed(1)}%`
                                      : '—'}
                                  </td>
                                  <td class="r">
                                    {p.trades > 0 ? `${p.sharpe.toFixed(2)} / ${p.calmar.toFixed(1)}` : '—'}
                                  </td>
                                  <td class="r dim">{p.trades > 0 ? `-$${formatTurnover(p.totalCostsUsd)}` : '—'}</td>
                                </tr>
                              )}
                            </For>
                          </tbody>
                        </table>
                      </div>
                    </Show>
                  </div>
                )}
              </Show>

              <EquityCurveSvg curve={rep().equityCurve} initialCapital={s().initialCapital} benchmarkCoin={s().benchmarkCoin} />

              <Show when={rep().byCoin.length > 0}>
                <div class="wi-card">
                  <div class="wi-card-head">
                    <span>Per-Coin Breakdown ({rep().byCoin.length})</span>
                  </div>
                  <div style={{ 'overflow-x': 'auto' }}>
                    <table class="wi-table num">
                      <thead>
                        <tr>
                          <th>Coin</th>
                          <th class="r">Trades</th>
                          <th class="r">Win %</th>
                          <th class="r">Volume</th>
                          <th class="r">Net PnL</th>
                        </tr>
                      </thead>
                      <tbody>
                        <For each={rep().byCoin.slice(0, 12)}>
                          {(c) => (
                            <tr>
                              <td style={{ 'font-weight': '600' }}>{c.coin}</td>
                              <td class="r">{c.trades}</td>
                              <td class="r">{(c.winRate * 100).toFixed(0)}%</td>
                              <td class="r dim">${formatTurnover(c.grossVolumeUsd)}</td>
                              <td class="r" classList={{ bull: c.netPnlUsd > 0, bear: c.netPnlUsd < 0 }}>
                                {fmtMoney(c.netPnlUsd)}
                              </td>
                            </tr>
                          )}
                        </For>
                      </tbody>
                    </table>
                  </div>
                </div>
              </Show>

              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Simulated Trades ({rep().trades.length})</span>
                  <span style={{ display: 'inline-flex', gap: '4px' }}>
                    <button
                      class="wi-btn xs"
                      classList={{ on: Boolean(walletChartOverlay()?.id.startsWith('bt:')) }}
                      onClick={() => {
                        if (walletChartOverlay()?.id.startsWith('bt:')) clearWalletChartOverlay();
                        else plotOnChart();
                      }}
                      disabled={rep().trades.length === 0}
                    >
                      <Icon name="candles" size={10} />
                      {walletChartOverlay()?.id.startsWith('bt:') ? 'Clear Chart' : 'Plot on Chart'}
                    </button>
                    <button class="wi-btn xs" onClick={exportCsv} disabled={rep().trades.length === 0}>
                      Export CSV
                    </button>
                  </span>
                </div>
                <Show
                  when={rep().trades.length > 0}
                  fallback={<div class="wi-empty">No trades triggered with the current filters and consensus rules.</div>}
                >
                  <div style={{ 'overflow-x': 'auto', 'max-height': '260px', 'overflow-y': 'auto' }}>
                    <table class="wi-table num">
                      <thead>
                        <tr>
                          <th>#</th>
                          <th>Coin</th>
                          <th>Side</th>
                          <th>Entry → Exit</th>
                          <th class="r">Entry Px</th>
                          <th class="r">Exit Px</th>
                          <th class="r">Net PnL</th>
                          <th>Reason</th>
                        </tr>
                      </thead>
                      <tbody>
                        <For each={[...rep().trades].reverse().slice(0, 150)}>
                          {(t) => {
                            const dec = roughDecimals(t.entryPx);
                            return (
                              <tr
                                class="clickable"
                                title="Click to jump linked chart to this trade window"
                                onClick={() => props.onJumpChart?.(t.coin, t.entryTime, t.exitTime)}
                              >
                                <td class="dim">{t.id}</td>
                                <td style={{ 'font-weight': '600' }}>{t.coin}</td>
                                <td classList={{ bull: t.side === 'long', bear: t.side === 'short' }}>{t.side.toUpperCase()}</td>
                                <td class="dim">
                                  {fmtWhen(t.entryTime)} → {fmtWhen(t.exitTime)}
                                </td>
                                <td class="r">{formatPrice(t.entryPx, dec)}</td>
                                <td class="r">{formatPrice(t.exitPx, dec)}</td>
                                <td class="r" classList={{ bull: t.netPnlUsd > 0, bear: t.netPnlUsd < 0 }}>
                                  {fmtMoney(t.netPnlUsd)} ({fmtPct(t.returnPct)})
                                </td>
                                <td class="dim">{t.exitReason.replaceAll('_', ' ')}</td>
                              </tr>
                            );
                          }}
                        </For>
                      </tbody>
                    </table>
                  </div>
                </Show>
              </div>
            </>
          );
        }}
      </Show>

      <Show when={shadows().length > 0}>
        <div class="wi-card">
          <div class="wi-card-head">
            <span>Live Forward Shadow Paper-Trading ({shadows().length})</span>
            <button class="wi-btn xs" onClick={() => void loadShadows()}>
              Refresh
            </button>
          </div>
          <div style={{ 'overflow-x': 'auto' }}>
            <table class="wi-table num">
              <thead>
                <tr>
                  <th>Strategy</th>
                  <th>Status</th>
                  <th class="r">MTM Equity</th>
                  <th class="r">Return</th>
                  <th class="r">Real / Unrl</th>
                  <th class="r">Total R</th>
                  <th class="r">Trades</th>
                  <th class="r">Actions</th>
                </tr>
              </thead>
              <tbody>
                <For each={shadows()}>
                  {(st) => {
                    const isOpen = () => expandedShadow() === st.id;
                    const trades = () => shadowTrades()[st.id] ?? [];
                    const trErr = () => shadowTradesErr()[st.id];
                    const busy = () => shadowMutating().has(st.id);
                    return (
                      <>
                        <tr class="clickable" onClick={() => void toggleExpandShadow(st.id)}>
                          <td>
                            <button
                              type="button"
                              aria-expanded={isOpen()}
                              onClick={(e) => {
                                e.stopPropagation();
                                void toggleExpandShadow(st.id);
                              }}
                              style={{
                                border: '0',
                                background: 'transparent',
                                color: 'inherit',
                                padding: '0',
                                'text-align': 'left',
                                cursor: 'pointer',
                              }}
                            >
                              <div style={{ 'font-weight': '600' }}>
                                {isOpen() ? '▾ ' : '▸ '}
                                {st.name}
                              </div>
                              <div class="dim" style={{ 'font-size': '.6rem' }}>
                                {st.mode.toUpperCase()} · {st.wallets.length}w · {st.leverage}×
                                {st.cohort ? ` · COHORT ${st.rebalanceHours ?? 24}h` : ''}
                                {st.stopLossPct ? ` · SL ${st.stopLossPct}%` : ''}
                                {st.takeProfitPct ? ` · TP ${st.takeProfitPct}%` : ''}
                              </div>
                            </button>
                          </td>
                          <td>
                            <span style={{ display: 'inline-flex', gap: '4px', 'align-items': 'center' }}>
                              <span class="wi-badge" classList={{ bull: st.active, dim: !st.active }}>
                                {st.active ? 'LIVE' : 'PAUSED'}
                              </span>
                              <Show when={st.liveEnabled}>
                                <span class="wi-badge warn" title="Opt-in micro-capital live execution enabled">
                                  EXEC
                                </span>
                              </Show>
                            </span>
                          </td>
                          <td class="r">${formatTurnover(st.mtmEquity)}</td>
                          <td class="r" classList={{ bull: st.returnPct > 0, bear: st.returnPct < 0 }}>
                            {fmtPct(st.returnPct)}
                          </td>
                          <td class="r">
                            <span classList={{ bull: st.realizedPnlUsd > 0, bear: st.realizedPnlUsd < 0 }}>
                              {fmtMoney(st.realizedPnlUsd)}
                            </span>
                            <span class="dim"> / </span>
                            <span classList={{ bull: st.unrealizedPnlUsd > 0, bear: st.unrealizedPnlUsd < 0 }}>
                              {fmtMoney(st.unrealizedPnlUsd)}
                            </span>
                          </td>
                          <td class="r" classList={{ bull: st.totalR > 0, bear: st.totalR < 0 }}>
                            {st.totalR >= 0 ? '+' : ''}
                            {st.totalR.toFixed(2)}R
                          </td>
                          <td class="r">
                            {st.openTrades} open · {st.closedTrades} cl
                            {st.closedTrades > 0 ? ` (${(st.winRate * 100).toFixed(0)}%)` : ''}
                          </td>
                          <td class="r" onClick={(e) => e.stopPropagation()}>
                            <span style={{ display: 'inline-flex', gap: '4px' }}>
                              <button
                                type="button"
                                class="wi-btn xs"
                                classList={{ on: st.notifyTelegram }}
                                disabled={busy()}
                                title={st.notifyTelegram ? 'Telegram trade alerts ON — click to mute' : 'Telegram trade alerts muted — click to enable'}
                                aria-label={st.notifyTelegram ? 'Mute Telegram shadow alerts' : 'Enable Telegram shadow alerts'}
                                aria-pressed={st.notifyTelegram}
                                onClick={() => void toggleShadowNotify(st)}
                              >
                                <Icon name="alarm" size={10} />
                              </button>
                              <button class="wi-btn xs" disabled={busy()} onClick={() => void toggleShadowActive(st)}>
                                {st.active ? 'Pause' : 'Resume'}
                              </button>
                              <button
                                class="wi-btn xs"
                                disabled={busy()}
                                onClick={() => void removeShadow(st.id)}
                                aria-label="Delete shadow strategy"
                              >
                                <Icon name="close" size={10} />
                              </button>
                            </span>
                          </td>
                        </tr>
                        <Show when={isOpen()}>
                          <tr>
                            <td colSpan={8} style={{ padding: '6px 8px', background: 'var(--bg)' }}>
                              <Show
                                when={shadowTradesLoading() !== st.id}
                                fallback={<div class="dim">Loading shadow trades…</div>}
                              >
                                <Show when={trErr()}>{(err) => <div class="wi-err">{err()}</div>}</Show>
                                <Show when={shadowPromos()[st.id]}>
                                  {(promo) => (
                                    <div
                                      style={{
                                        border: '1px solid var(--border)',
                                        'border-radius': '3px',
                                        padding: '6px 8px',
                                        'margin-bottom': '6px',
                                        background: 'var(--surface)',
                                      }}
                                    >
                                      <div
                                        style={{
                                          display: 'flex',
                                          'justify-content': 'space-between',
                                          'align-items': 'center',
                                          gap: '6px',
                                          'flex-wrap': 'wrap',
                                          'margin-bottom': '4px',
                                        }}
                                      >
                                        <span style={{ 'font-size': '.64rem', 'font-weight': '600' }}>
                                          Shadow-to-Live Graduation Bridge · Server:{' '}
                                          <span
                                            classList={{
                                              bull: promo().serverArmed && !promo().serverKilled,
                                              bear: promo().serverKilled,
                                              dim: !promo().serverArmed && !promo().serverKilled,
                                            }}
                                          >
                                            {promo().serverKilled
                                              ? 'KILLED'
                                              : `${promo().serverLiveMode.toUpperCase()}${promo().serverLiveVenue && promo().serverLiveVenue !== 'redacted' ? ` · ${promo().serverLiveVenue!.toUpperCase()}` : ''}`}
                                          </span>
                                        </span>
                                        <span style={{ display: 'inline-flex', gap: '4px', 'align-items': 'center' }}>
                                          <Show
                                            when={promo().liveEnabled}
                                            fallback={
                                              <button
                                                type="button"
                                                class="wi-btn xs"
                                                classList={{ primary: promo().eligible }}
                                                disabled={busy() || !promo().eligible}
                                                title={
                                                  promo().eligible
                                                    ? 'All graduation gates passed — click to review and confirm promotion'
                                                    : !st.active
                                                      ? 'Resume strategy to promote'
                                                      : 'Pass all 6 graduation gates and arm server TRADOOR_LIVE_EXEC to promote'
                                                }
                                                onClick={() =>
                                                  promotingId() === st.id ? closePromoteForm() : openPromoteForm(st, promo())
                                                }
                                              >
                                                {promotingId() === st.id ? 'Close Form' : 'Promote (Opt-In)'}
                                              </button>
                                            }
                                          >
                                            <span class="dim num" style={{ 'font-size': '.6rem' }}>
                                              Max ${promo().liveMaxNotionalUsd.toFixed(0)} · Cap -${promo().liveDailyLossCapUsd.toFixed(0)}/d
                                            </span>
                                            <button
                                              type="button"
                                              class="wi-btn xs"
                                              disabled={busy()}
                                              onClick={() => void handleDemoteShadow(st)}
                                            >
                                              Demote
                                            </button>
                                          </Show>
                                        </span>
                                      </div>
                                      <div style={{ display: 'flex', 'flex-wrap': 'wrap', gap: '4px' }}>
                                        <For each={promo().gates}>
                                          {(g) => (
                                            <span
                                              class="wi-pill"
                                              style={{ 'font-size': '.6rem' }}
                                              title={g.detail}
                                            >
                                              <span classList={{ bull: g.passed, muted: !g.passed }}>
                                                {g.passed ? '✓' : '○'} {g.label}
                                              </span>
                                            </span>
                                          )}
                                        </For>
                                      </div>
                                      <Show when={!promo().liveEnabled && !promo().eligible}>
                                        <div class="muted" style={{ 'font-size': '.6rem', 'margin-top': '4px' }}>
                                          {!st.active
                                            ? 'Resume strategy to promote.'
                                            : promo().gates.find((g) => !g.passed)?.detail ??
                                              'Arm server TRADOOR_LIVE_EXEC to enable promotion.'}
                                        </div>
                                      </Show>
                                      <Show when={promotingId() === st.id && !promo().liveEnabled}>
                                        <form
                                          onSubmit={(e) => {
                                            e.preventDefault();
                                            void handlePromoteShadow(st, promo());
                                          }}
                                          style={{
                                            'margin-top': '6px',
                                            'padding-top': '6px',
                                            'border-top': '1px solid var(--border)',
                                            display: 'flex',
                                            'flex-direction': 'column',
                                            gap: '6px',
                                          }}
                                        >
                                          <div style={{ display: 'flex', 'align-items': 'center', gap: '6px', 'flex-wrap': 'wrap', 'font-size': '.63rem' }}>
                                            <strong>Promote {st.name}</strong>
                                            <span class="wi-badge warn">{promo().serverLiveMode.toUpperCase()}</span>
                                            <span class="muted">Micro-capital opt-in execution (10–500 USD/order)</span>
                                          </div>
                                          <div class="wi-bar" style={{ gap: '6px' }}>
                                            <label style={{ display: 'inline-flex', 'align-items': 'center', gap: '4px', 'font-size': '.61rem' }}>
                                              <span class="muted">Max $/order</span>
                                              <input
                                                class="wi-input num"
                                                type="number"
                                                min="10"
                                                max="500"
                                                step="5"
                                                style={{ width: '68px' }}
                                                value={promoMaxNtl()}
                                                onInput={(e) => {
                                                  const v = e.currentTarget.valueAsNumber;
                                                  if (Number.isFinite(v)) setPromoMaxNtl(v);
                                                }}
                                              />
                                            </label>
                                            <label style={{ display: 'inline-flex', 'align-items': 'center', gap: '4px', 'font-size': '.61rem' }}>
                                              <span class="muted">Daily Cap $</span>
                                              <input
                                                class="wi-input num"
                                                type="number"
                                                min="5"
                                                max="500"
                                                step="5"
                                                style={{ width: '68px' }}
                                                value={promoDailyCap()}
                                                onInput={(e) => {
                                                  const v = e.currentTarget.valueAsNumber;
                                                  if (Number.isFinite(v)) setPromoDailyCap(v);
                                                }}
                                              />
                                            </label>
                                            <input
                                              class="wi-input"
                                              type="password"
                                              autocomplete="off"
                                              style={{ flex: '1 1 150px', 'min-width': '130px' }}
                                              placeholder="Admin token (optional on localhost dev)"
                                              aria-label="Admin token"
                                              value={promoToken()}
                                              onInput={(e) => setPromoToken(e.currentTarget.value)}
                                            />
                                            <Show when={promo().requiresConfirmPhrase}>
                                              <input
                                                class="wi-input"
                                                type="text"
                                                autocomplete="off"
                                                style={{ flex: '1 1 150px', 'min-width': '140px' }}
                                                placeholder="Type I_ACCEPT_REAL_LOSSES"
                                                aria-label="Live capital confirmation phrase"
                                                value={promoConfirm()}
                                                onInput={(e) => setPromoConfirm(e.currentTarget.value)}
                                              />
                                            </Show>
                                            <button type="submit" class="wi-btn xs primary" disabled={busy()}>
                                              Confirm Promotion
                                            </button>
                                            <button type="button" class="wi-btn xs" disabled={busy()} onClick={closePromoteForm}>
                                              Cancel
                                            </button>
                                          </div>
                                        </form>
                                      </Show>
                                    </div>
                                  )}
                                </Show>
                                <Show
                                  when={trades().length > 0}
                                  fallback={
                                    <Show when={!trErr()}>
                                      <div class="dim">
                                        Waiting for live Hyperliquid basket signals ({st.wallets.map(shortWallet).join(', ')}) — evaluated every 30s.
                                      </div>
                                    </Show>
                                  }
                                >
                                  <div class="wi-bar" style={{ 'justify-content': 'space-between', 'margin-bottom': '4px' }}>
                                    <span class="muted num" style={{ 'font-size': '.62rem' }}>
                                      Shadow Ledger ({trades().length} trades)
                                    </span>
                                    <span style={{ display: 'inline-flex', gap: '4px' }}>
                                      <button
                                        type="button"
                                        class="wi-btn xs"
                                        classList={{ on: walletChartOverlay()?.id === `sh:${st.id}` }}
                                        onClick={() => {
                                          const ovId = `sh:${st.id}`;
                                          if (walletChartOverlay()?.id === ovId) {
                                            clearWalletChartOverlay();
                                            return;
                                          }
                                          const ov = buildShadowTradesOverlay(st.name, trades(), ovId);
                                          if (ov.trades.length === 0 && ov.levels.length === 0) return;
                                          setWalletChartOverlay(ov);
                                          if (props.onPlotOverlay) props.onPlotOverlay(ov);
                                          else if (ov.focusCoin && ov.focusSpan) props.onJumpChart?.(ov.focusCoin, ov.focusSpan[0], ov.focusSpan[1]);
                                          toast({
                                            tone: 'info',
                                            title: 'Plotted live shadow trades',
                                            body: `${st.name} (${ov.trades.length} closed · ${ov.levels.length} open entries).`,
                                          });
                                        }}
                                      >
                                        <Icon name="candles" size={10} />
                                        {walletChartOverlay()?.id === `sh:${st.id}` ? 'Clear Chart' : 'Plot on Chart'}
                                      </button>
                                      <button
                                        type="button"
                                        class="wi-btn xs"
                                        onClick={() => {
                                          const blob = new Blob([shadowTradesToCsv(trades())], { type: 'text/csv;charset=utf-8' });
                                          const url = URL.createObjectURL(blob);
                                          const a = document.createElement('a');
                                          a.href = url;
                                          a.download = `whaletape-shadow-${st.id}.csv`;
                                          a.click();
                                          setTimeout(() => URL.revokeObjectURL(url), 1000);
                                        }}
                                      >
                                        Export CSV
                                      </button>
                                    </span>
                                  </div>
                                  <ShadowEquitySvg strat={st} trades={trades()} />
                                  <table class="wi-table num" style={{ 'font-size': '.65rem' }}>
                                    <thead>
                                      <tr>
                                        <th>Coin</th>
                                        <th>Side</th>
                                        <th>Status</th>
                                        <th>Opened</th>
                                        <th class="r">Entry</th>
                                        <th class="r">Exit</th>
                                        <th class="r">Net PnL</th>
                                        <th>Reason</th>
                                      </tr>
                                    </thead>
                                    <tbody>
                                      <For each={trades().slice(0, 40)}>
                                        {(tr) => {
                                          const dec = roughDecimals(tr.entryPx);
                                          const canJump = tr.status === 'closed' && tr.closedAt !== null;
                                          const liveUsd = Number.isFinite(tr.liveNotionalUsd) ? (tr.liveNotionalUsd ?? 0) : 0;
                                          return (
                                            <tr
                                              classList={{ clickable: canJump }}
                                              tabIndex={canJump ? 0 : undefined}
                                              role={canJump ? 'button' : undefined}
                                              title={canJump ? 'Click to jump chart to this shadow trade' : undefined}
                                              onClick={() => {
                                                if (canJump && tr.closedAt !== null) {
                                                  props.onJumpChart?.(tr.coin, tr.openedAt, tr.closedAt);
                                                }
                                              }}
                                              onKeyDown={(e) => {
                                                if (!canJump || tr.closedAt === null) return;
                                                if (e.key === 'Enter' || e.key === ' ') {
                                                  e.preventDefault();
                                                  props.onJumpChart?.(tr.coin, tr.openedAt, tr.closedAt);
                                                }
                                              }}
                                            >
                                              <td style={{ 'font-weight': '600' }}>
                                                {tr.coin}
                                                <Show when={tr.liveSubmitted}>
                                                  {' '}
                                                  <span
                                                    class="wi-badge warn"
                                                    title={`Dispatched to live_exec ($${liveUsd.toFixed(0)}${tr.liveQty ? ` · qty ${tr.liveQty}` : ''}${tr.liveStopOrderId ? ` · SL ${tr.liveStopOrderId}` : ''})`}
                                                  >
                                                    EXEC
                                                  </span>
                                                </Show>
                                              </td>
                                              <td classList={{ bull: tr.side === 'long', bear: tr.side === 'short' }}>
                                                {tr.side.toUpperCase()}
                                              </td>
                                              <td class="dim">{tr.status.toUpperCase()}</td>
                                              <td class="dim">{fmtWhen(tr.openedAt)}</td>
                                              <td class="r">{formatPrice(tr.entryPx, dec)}</td>
                                              <td class="r">{tr.exitPx ? formatPrice(tr.exitPx, dec) : '—'}</td>
                                              <td class="r" classList={{ bull: tr.netPnlUsd > 0, bear: tr.netPnlUsd < 0 }}>
                                                {tr.status === 'closed'
                                                  ? `${fmtMoney(tr.netPnlUsd)} (${tr.rMultiple !== null ? `${tr.rMultiple >= 0 ? '+' : ''}${tr.rMultiple.toFixed(2)}R` : fmtPct(tr.returnPct)})`
                                                  : 'Live'}
                                              </td>
                                              <td class="dim">{tr.exitReason ? tr.exitReason.replaceAll('_', ' ') : '—'}</td>
                                            </tr>
                                          );
                                        }}
                                      </For>
                                    </tbody>
                                  </table>
                                </Show>
                              </Show>
                            </td>
                          </tr>
                        </Show>
                      </>
                    );
                  }}
                </For>
              </tbody>
            </table>
          </div>
        </div>
      </Show>

      <Show when={shieldStatus()}>
        {(sh) => (
          <div class="wi-card">
            <div class="wi-card-head" style={{ 'flex-wrap': 'wrap', gap: '6px' }}>
              <span style={{ display: 'inline-flex', 'align-items': 'center', gap: '6px', 'flex-wrap': 'wrap' }}>
                <strong>Shield Deterministic Guardrails</strong>
                <span
                  class="wi-badge"
                  classList={{
                    bear: sh().killed,
                    bull: !sh().killed && sh().armed,
                    warn: !sh().killed && !sh().armed,
                  }}
                  title={sh().armBlockReason ?? undefined}
                >
                  {sh().killed
                    ? `KILLED · ${sh().killReason ?? 'engaged'}`
                    : sh().armed
                      ? `ARMED · ${sh().mode.toUpperCase()} (${sh().venue})`
                      : sh().mode === 'off' || sh().mode === 'dry_run'
                        ? `PAPER ONLY · ${sh().mode.toUpperCase()}`
                        : `DISARMED · ${sh().mode.toUpperCase()}`}
                </span>
                <span class="dim num" style={{ 'font-size': '.61rem' }}>
                  HWM DD -{sh().drawdown.currentDrawdownPct.toFixed(1)}%/-{sh().drawdown.maxDrawdownCapPct.toFixed(0)}% · Day{' '}
                  {fmtMoney(sh().dailyRealizedPnlUsd)}/-${sh().caps.maxDailyLossUsd.toFixed(0)} · Blocked 24h: {sh().shieldBlockCount24h}
                </span>
              </span>
              <span style={{ display: 'inline-flex', gap: '4px', 'flex-wrap': 'wrap' }}>
                <button
                  type="button"
                  class="wi-btn xs"
                  classList={{ on: shieldDrawer() === 'policy' }}
                  aria-expanded={shieldDrawer() === 'policy'}
                  onClick={() => void openPolicyView()}
                >
                  Plain-English Rules
                </button>
                <button
                  type="button"
                  class="wi-btn xs"
                  classList={{ on: shieldDrawer() === 'stress' }}
                  aria-expanded={shieldDrawer() === 'stress'}
                  onClick={() => void runStressSuite(false)}
                >
                  7-Scenario Stress Test
                </button>
              </span>
            </div>
            <div style={{ padding: '4px 0', 'font-size': '.61rem' }} class="dim">
              <strong>Permission Boundary:</strong> Manual approval required for strategy promotion, risk caps &amp; go-live · Autonomous 24/7
              protection active for exchange-side SL, HWM drawdown kill, startup reconciliation &amp; Free-Fall entry pause.
            </div>
            <Show when={shieldDrawer() === 'policy'}>
              <div style={{ 'padding-top': '4px' }}>
                <Show when={policyResp()} fallback={<div class="wi-empty">{shieldBusy() ? 'Loading validated trading policy…' : 'Policy unavailable.'}</div>}>
                  {(pol) => (
                    <>
                      <div class="wi-bar num" style={{ 'justify-content': 'space-between', 'margin-bottom': '4px', 'font-size': '.6rem' }}>
                        <span class="dim">
                          Source: <strong>{pol().source}</strong>
                          <Show when={!pol().valid}>
                            {' · '}
                            <span class="bear">Warnings: {pol().warnings.join('; ')}</span>
                          </Show>
                        </span>
                        <button type="button" class="wi-btn xs" onClick={closeShieldDrawer}>
                          Close
                        </button>
                      </div>
                      <pre
                        class="num"
                        style={{
                          margin: 0,
                          padding: '8px',
                          'font-size': '.61rem',
                          'line-height': '1.45',
                          'white-space': 'pre-wrap',
                          background: 'var(--surface-2)',
                          border: '1px solid var(--border)',
                          'border-radius': '6px',
                          'max-height': '220px',
                          'overflow-y': 'auto',
                        }}
                      >
                        {pol().plainEnglish}
                      </pre>
                    </>
                  )}
                </Show>
              </div>
            </Show>
            <Show when={shieldDrawer() === 'stress'}>
              <div style={{ 'padding-top': '4px' }}>
                <Show
                  when={stressReport()}
                  fallback={<div class="wi-empty">{shieldBusy() ? 'Running deterministic 7-scenario stress suite…' : 'Stress report unavailable.'}</div>}
                >
                  {(sr) => (
                    <div style={{ 'overflow-x': 'auto' }}>
                      <div class="wi-bar num" style={{ 'justify-content': 'space-between', 'margin-bottom': '6px', 'font-size': '.63rem' }}>
                        <span class="wi-badge" classList={{ bull: sr().allPassed, bear: !sr().allPassed }}>
                          {sr().allPassed ? 'ALL PASSED' : 'FAILURE DETECTED'} ({sr().passedCount}/{sr().totalCount})
                        </span>
                        <span style={{ display: 'inline-flex', gap: '4px' }}>
                          <button type="button" class="wi-btn xs" disabled={shieldBusy()} onClick={() => void runStressSuite(true)}>
                            {shieldBusy() ? 'Running…' : 'Re-run'}
                          </button>
                          <button type="button" class="wi-btn xs" onClick={closeShieldDrawer}>
                            Close
                          </button>
                        </span>
                      </div>
                      <table class="wi-table num">
                        <thead>
                          <tr>
                            <th>Scenario</th>
                            <th>Result</th>
                            <th>What Happened</th>
                            <th>Verified Safeguard</th>
                          </tr>
                        </thead>
                        <tbody>
                          <For each={sr().scenarios}>
                            {(sc) => (
                              <tr>
                                <td style={{ 'font-weight': '600', 'white-space': 'normal', 'min-width': '130px' }}>{sc.name}</td>
                                <td>
                                  <span class="wi-badge" classList={{ bull: sc.passed, bear: !sc.passed }}>
                                    {sc.passed ? 'PASS' : 'FAIL'}
                                  </span>
                                </td>
                                <td class="dim" style={{ 'white-space': 'normal', 'min-width': '170px' }}>{sc.whatHappened}</td>
                                <td style={{ 'white-space': 'normal', 'min-width': '170px' }}>{sc.safeguard}</td>
                              </tr>
                            )}
                          </For>
                        </tbody>
                      </table>
                    </div>
                  )}
                </Show>
              </div>
            </Show>
          </div>
        )}
      </Show>
    </div>
  );
}
