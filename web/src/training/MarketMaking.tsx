/**
 * Paper market-making tab inside Training: compares the live strategies
 * (`fixed`, `stoikov`, `flow`) across BTC, ETH and SOL — VIP-0 & zero-fee PnL,
 * spread edge, inventory & fees, portfolio beta-delta, risk/unwind state,
 * 1s/10s/60s markouts, inventory over time, and whale/vol protection.
 */
import { createEffect, createMemo, createSignal, For, onCleanup, Show } from 'solid-js';
import { errorText, json } from '../lib/api';
import { tl } from '../lib/i18n';
import { money, stamp } from '../journal/model';
import { coinOf, price as fmt, usd } from './model';

const REFRESH_MS = 3_000;
const HOURS_OPTIONS = [1, 6, 24, 168] as const;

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

const STRATEGY_LABEL: Record<string, string> = {
  fixed: 'Fixed spread',
  stoikov: 'Avellaneda-Stoikov',
  flow: 'Flow + Whales',
};

const STRATEGY_DESC: Record<string, string> = {
  fixed: '10/14 bp control + vol-tier clips + linear taper',
  stoikov: 'GLFT vol-scaled spread + inv-vol sizing + vol pause',
  flow: 'Microprice + lean 0.25 + whale/BTC defense',
};

const RISK_BADGE: Record<MmRiskState, { label: string; cls: 'bull' | 'warn' | 'bear' }> = {
  normal: { label: 'Live', cls: 'bull' },
  soft_throttle: { label: 'SOFT THROTTLE', cls: 'warn' },
  unwind_passive: { label: 'UNWIND PASSIVE', cls: 'warn' },
  unwind_twap: { label: 'UNWIND TWAP', cls: 'bear' },
  emergency_ioc: { label: 'EMERG IOC', cls: 'bear' },
  halted: { label: 'HALTED', cls: 'bear' },
  hwm_killed: { label: 'HWM KILLED', cls: 'bear' },
};

const bp = (v: number | null | undefined): string => (v == null || !Number.isFinite(v) ? '—' : `${v >= 0 ? '+' : ''}${v.toFixed(1)}`);
const bpTone = (v: number | null | undefined): string => (v == null ? 'dim' : v > 0.05 ? 'bull' : v < -0.05 ? 'bear' : '');
const volFmt = (v: number): string => (v >= 1_000_000 ? `$${(v / 1_000_000).toFixed(2)}M` : v >= 1_000 ? `$${(v / 1_000).toFixed(1)}k` : `$${v.toFixed(0)}`);
const windowLabel = (h: number): string => (h === 168 ? '7d' : `${h}h`);

function riskBadge(state: MmRiskState | undefined, stopped: boolean, warming: boolean, on: boolean) {
  if (state && state !== 'normal') return RISK_BADGE[state];
  if (stopped) return { label: 'STOPPED', cls: 'bear' as const };
  if (warming) return { label: 'Warming', cls: 'warn' as const };
  return on ? RISK_BADGE.normal : { label: 'Off', cls: 'warn' as const };
}

/** Maps a series of `[at, value]` points into SVG coordinates over `[t0, t1]` and `[-bound, +bound]`. */
function linePoints(pts: [number, number][], t0: number, t1: number, bound: number, width: number, height: number, pad = 4): string {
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

function StrategySpark(props: { series: [number, number, number][]; maxPos: number; hours: number; now: number }) {
  const t1 = () => props.now;
  const t0 = () => props.now - props.hours * 3_600_000;
  const pts = createMemo<[number, number][]>(() => props.series.map(([t, net]) => [t, net]));
  const bound = createMemo(() => {
    const peak = Math.max(0, ...pts().map(([, v]) => Math.abs(v)));
    return Math.max(1_000, peak * 1.15, Math.min(props.maxPos, 5_000));
  });
  const line = createMemo(() => linePoints(pts(), t0(), t1(), bound(), 220, 44, 4));
  const last = () => pts()[pts().length - 1]?.[1] ?? 0;
  return (
    <svg class="tr-mm-spark" viewBox="0 0 220 44" preserveAspectRatio="none" aria-label="Inventory over time">
      <line x1="0" x2="220" y1="22" y2="22" class="tr-zero" />
      <Show when={line().length > 0}>
        <polyline points={line()} class={last() > 0 ? 'bull' : last() < 0 ? 'bear' : 'flat'} fill="none" vector-effect="non-scaling-stroke" />
      </Show>
    </svg>
  );
}

function InventoryChart(props: { bots: MmBot[]; strategy: MmStrategy | null; hours: number; now: number }) {
  const t1 = () => props.now;
  const t0 = () => props.now - props.hours * 3_600_000;
  const rows = createMemo(() => {
    if (props.strategy) {
      return props.bots
        .filter((b) => b.strategy === props.strategy!.strategy)
        .map((b) => ({
          key: coinOf(b.symbol),
          pts: b.inventorySeries,
          maxPos: b.effectiveCapUsd ?? b.params.maxPosUsd,
          last: b.posUsd,
        }));
    }
    return [];
  });
  const bound = createMemo(() => {
    const fromBots = rows().flatMap((r) => r.pts.map(([, v]) => Math.abs(v)));
    const peak = Math.max(0, ...fromBots);
    const cap = Math.max(3_000, ...rows().map((r) => r.maxPos));
    return Math.max(cap, peak * 1.1);
  });
  const coinClass = (coin: string) => (coin === 'BTC' ? 'mm-c0' : coin === 'ETH' ? 'mm-c1' : 'mm-c2');
  return (
    <Show when={props.strategy && rows().some((r) => r.pts.length > 0)}>
      <div class="tr-mm-chart-wrap">
        <div class="tr-mm-chart-head num">
          <span>
            {tl('Inventory over time')} · <b>{STRATEGY_LABEL[props.strategy!.strategy] ?? props.strategy!.strategy}</b>
          </span>
          <span class="tr-mm-legend">
            <For each={rows()}>
              {(r) => (
                <span class={coinClass(r.key)}>
                  ● {r.key} {money(r.last)}
                </span>
              )}
            </For>
            <span class="dim">
              ±{usd(bound())} · {stamp(t0())} → {stamp(t1())}
            </span>
          </span>
        </div>
        <svg class="tr-curve tr-mm-curve" viewBox="0 0 600 120" preserveAspectRatio="none" aria-label="Per-coin inventory over time">
          <line x1="0" x2="600" y1="60" y2="60" class="tr-zero" />
          <For each={rows()}>
            {(r) => {
              const pts = () => linePoints(r.pts, t0(), t1(), bound(), 600, 120, 6);
              return (
                <Show when={pts().length > 0}>
                  <polyline points={pts()} class={coinClass(r.key)} fill="none" vector-effect="non-scaling-stroke" />
                </Show>
              );
            }}
          </For>
        </svg>
      </div>
    </Show>
  );
}

export function MarketMaking(props: { decimals: (s: string) => number; onPick: (symbol: string) => void }) {
  const [hours, setHours] = createSignal<number>(24);
  const [selected, setSelected] = createSignal<string>('all');
  const [data, setData] = createSignal<MmResponse | null>(null);
  const [err, setErr] = createSignal<string | null>(null);

  let inFlight = false;
  const load = async (h: number) => {
    if (inFlight) return;
    inFlight = true;
    try {
      const res = await json<MmResponse>(`/api/market-maker?hours=${h}`);
      setData(res);
      setErr(null);
    } catch (e) {
      setErr(errorText(e));
    } finally {
      inFlight = false;
    }
  };

  createEffect(() => {
    const h = hours();
    void load(h);
    const id = setInterval(() => {
      if (!document.hidden) void load(h);
    }, REFRESH_MS);
    onCleanup(() => clearInterval(id));
  });

  const visibleBots = createMemo(() => {
    const list = data()?.bots ?? [];
    const s = selected();
    return s === 'all' ? list : list.filter((b) => b.strategy === s);
  });

  const activeStrategy = createMemo(() => {
    const s = selected();
    if (s === 'all') return null;
    return data()?.strategies.find((x) => x.strategy === s) ?? null;
  });

  return (
    <div class="tr-mm">
      <div class="tr-mm-head">
        <div class="tr-mm-meta num">
          <span class="tr-mm-pill" classList={{ on: data()?.on === true }}>
            {data()?.on ? tl('Paper live') : tl('Off')}
          </span>
          <span class="dim">
            {tl('Ref eq')} {usd(data()?.equityUsd ?? 10_000)}/{tl('strategy')} · {((data()?.refreshMs ?? 1_500) / 1_000).toFixed(1)}s {tl('refresh')}
          </span>
          <span class="dim">{tl('VIP-0 0.02% maker / 0.05% unwind taker · 0-fee shown side-by-side')}</span>
        </div>
        <div class="tr-mm-controls">
          <div class="chips">
            <button classList={{ on: selected() === 'all' }} onClick={() => setSelected('all')}>
              {tl('All')}
            </button>
            <For each={data()?.strategies ?? []}>
              {(s) => (
                <button classList={{ on: selected() === s.strategy }} onClick={() => setSelected(s.strategy)}>
                  {s.strategy}
                </button>
              )}
            </For>
          </div>
          <div class="chips">
            <For each={HOURS_OPTIONS}>
              {(h) => (
                <button classList={{ on: hours() === h }} onClick={() => setHours(h)}>
                  {windowLabel(h)}
                </button>
              )}
            </For>
          </div>
        </div>
      </div>

      <Show when={err()}>{(e) => <p class="bear tnote">{e()}</p>}</Show>

      <Show when={data()} fallback={<p class="jr-empty muted">{tl('Reading market maker…')}</p>}>
        {(d) => (
          <>
            <div class="tr-mm-strats num">
              <For each={d().strategies}>
                {(s) => {
                  const stratBots = () => d().bots.filter((b) => b.strategy === s.strategy);
                  const warming = () => stratBots().some((b) => b.warmingUp);
                  const badge = () => riskBadge(s.riskState, s.stopped, warming(), d().on);
                  const zfPnl = () => s.zeroFeePnl ?? s.pnl + s.fees;
                  const zfDay = () => s.dayZeroFeePnl ?? s.dayPnl;
                  const startBal = () => s.startingBalanceUsd ?? s.equityUsd ?? d().equityUsd ?? 10_000;
                  const endBal = () => s.endingBalanceUsd ?? startBal() + s.pnl;
                  const zfEndBal = () => s.zeroFeeEndingBalanceUsd ?? startBal() + zfPnl();
                  const retPct = () => s.returnPct ?? (startBal() > 0 ? (s.pnl / startBal()) * 100 : 0);
                  const betaDelta = () => s.betaDeltaUsd ?? s.posUsd;
                  const betaHard = () => s.betaHardUsd ?? s.maxPosUsd;
                  const betaSoft = () => s.betaSoftUsd ?? betaHard() * 0.7;
                  const betaTone = () => {
                    const a = Math.abs(betaDelta());
                    return a >= betaHard() ? 'bear' : a >= betaSoft() ? 'warn' : betaDelta() > 1 ? 'bull' : betaDelta() < -1 ? 'bear' : '';
                  };
                  const lossPct = () => (s.dailyLossLimitUsd > 0 && s.dayPnl < 0 ? Math.min(100, (-s.dayPnl / s.dailyLossLimitUsd) * 100) : 0);
                  const mo = () => s.window?.markoutBps;
                  const winFills = () => s.window?.fills ?? 0;
                  const beFee = () => (s.volumeUsd > 0 ? (s.breakevenFeeBps ?? (zfPnl() / s.volumeUsd) * 1e4) : null);
                  const beTone = () => (beFee() == null ? 'dim' : beFee()! >= 2 ? 'bull' : beFee()! > 0 ? 'warn' : 'bear');
                  return (
                    <div
                      class="tr-mm-card"
                      classList={{
                        on: selected() === s.strategy,
                        stopped: s.stopped,
                        warn: s.riskState === 'soft_throttle' || s.riskState === 'unwind_passive',
                      }}
                      onClick={() => setSelected((cur) => (cur === s.strategy ? 'all' : s.strategy))}
                    >
                      <div class="tr-mm-card-top">
                        <div>
                          <b>{STRATEGY_LABEL[s.strategy] ?? s.strategy}</b>
                          <span class="dim tr-mm-sub">{STRATEGY_DESC[s.strategy] ?? ''}</span>
                        </div>
                        <span class={`tr-mm-badge ${badge().cls}`}>{tl(badge().label)}</span>
                      </div>

                      <div class="tr-mm-split" data-tip={`Start ${usd(startBal())} → VIP-0 ${usd(endBal())} · 0-Fee ${usd(zfEndBal())}`}>
                        <span>
                          <span class="dim">{tl('Bal')}</span> {usd(startBal())} →{' '}
                          <b classList={{ bull: s.pnl > 0, bear: s.pnl < 0 }}>{usd(endBal())}</b>
                        </span>
                        <span classList={{ bull: retPct() > 0, bear: retPct() < 0, dim: retPct() === 0 }}>
                          {retPct() >= 0 ? '+' : ''}{retPct().toFixed(2)}%
                        </span>
                        <span class="dim">0f {usd(zfEndBal())}</span>
                      </div>

                      <div class="tr-mm-pnl-row">
                        <div>
                          <span class="dim">{tl('VIP-0 / 0-Fee')}</span>
                          <span>
                            <b classList={{ bull: s.pnl > 0, bear: s.pnl < 0 }}>{money(s.pnl)}</b>{' '}
                            <span classList={{ bull: zfPnl() > 0, bear: zfPnl() < 0, dim: zfPnl() === 0 }}>({money(zfPnl())})</span>
                          </span>
                        </div>
                        <div>
                          <span class="dim">{tl('UTC day (0-fee)')}</span>
                          <span>
                            <b classList={{ bull: s.dayPnl > 0, bear: s.dayPnl < 0 }}>{money(s.dayPnl)}</b>{' '}
                            <span class="dim">({money(zfDay())})</span>
                          </span>
                        </div>
                        <div>
                          <span class="dim">{tl('βΔ / Gross')}</span>
                          <span>
                            <b class={betaTone()}>{money(betaDelta())}</b>{' '}
                            <span class="dim">/ {usd(s.grossPosUsd)}</span>
                          </span>
                        </div>
                      </div>

                      <div class="tr-mm-split">
                        <span>
                          <span class="dim">{tl('Edge')}</span> <b classList={{ bull: s.edge > 0, bear: s.edge < 0 }}>{money(s.edge)}</b>
                        </span>
                        <span>
                          <span class="dim">{tl('Inv PnL')}</span>{' '}
                          <b classList={{ bull: s.inventoryPnl > 0, bear: s.inventoryPnl < 0 }}>{money(s.inventoryPnl)}</b>
                        </span>
                        <span>
                          <span class="dim">{tl('Fees')}</span> <b class="bear">{money(-s.fees)}</b>
                        </span>
                      </div>

                      <div class="tr-mm-split">
                        <span>
                          <span class="dim">{tl('Fills')}</span> <b>{winFills().toLocaleString()}</b>{' '}
                          <span class="dim">({windowLabel(d().hours)})</span>
                        </span>
                        <span>
                          <span class="dim">{tl('Vol')}</span> <b>{volFmt(s.window?.volumeUsd ?? 0)}</b>
                        </span>
                        <span>
                          <span class="dim">{tl('β cap')}</span>{' '}
                          <span class="dim">±{usd(betaSoft())}/{usd(betaHard())}</span>
                        </span>
                      </div>

                      <div class="tr-mm-split">
                        <span>
                          <span class="dim">{tl('BE fee')}</span>{' '}
                          <b class={beTone()}>{beFee() == null ? '—' : `${bp(beFee())}bp`}</b>
                        </span>
                        <span>
                          <span class="dim">{tl('MO60')}</span>{' '}
                          <b class={bpTone(mo()?.['60s'])}>{bp(mo()?.['60s'])}</b>{' '}
                          <span class="dim">
                            ({bp(mo()?.['1s'])}/{bp(mo()?.['10s'])})
                          </span>
                        </span>
                        <Show when={(s.hwmDdUsd ?? 0) < -1}>
                          <span class="dim">
                            {tl('HWM DD')} <b class="bear">{money(s.hwmDdUsd ?? 0)}</b>
                          </span>
                        </Show>
                      </div>

                      <Show when={s.dailyLossLimitUsd > 0}>
                        <div class="tr-mm-cap" title={`Daily loss ${money(s.dayPnl)} / hard -${usd(s.dailyLossLimitUsd)}`}>
                          <div class="tr-mm-cap-bar" classList={{ bear: lossPct() >= 80 }} style={{ width: `${lossPct().toFixed(1)}%` }} />
                        </div>
                      </Show>

                      <StrategySpark series={s.inventorySeries} maxPos={s.maxGrossUsd ?? s.maxPosUsd} hours={d().hours} now={d().now} />
                    </div>
                  );
                }}
              </For>
            </div>

            <InventoryChart bots={d().bots} strategy={activeStrategy()} hours={d().hours} now={d().now} />

            <div class="tr-table">
              <table class="jr-table num">
                <thead>
                  <tr>
                    <th>{tl('Strategy')}</th>
                    <th>{tl('Coin')}</th>
                    <th>{tl('State')}</th>
                    <th>{tl('Half / Vol1m')}</th>
                    <th>{tl('Bid / Ask')}</th>
                    <th>{tl('Inventory')}</th>
                    <th>{tl('VIP-0 / 0-Fee')}</th>
                    <th>{tl('Edge / Inv / Fees')}</th>
                    <th>{tl('Fills')}</th>
                    <th>{tl('MO 1s / 10s / 60s')}</th>
                  </tr>
                </thead>
                <tbody>
                  <For each={visibleBots()}>
                    {(b) => {
                      const dec = () => props.decimals(b.symbol);
                      const effCap = () => b.effectiveCapUsd ?? b.params.maxPosUsd;
                      const capPct = () => (effCap() > 0 ? Math.min(100, (Math.abs(b.posUsd) / effCap()) * 100) : 0);
                      const zf = () => b.zeroFeePnl ?? b.pnl + b.fees;
                      const mo = () => b.window?.markoutBps;
                      const stateTag = () => {
                        if (b.riskState && b.riskState !== 'normal') {
                          const rb = RISK_BADGE[b.riskState];
                          return { text: rb.label, cls: rb.cls };
                        }
                        if (b.stopped) return { text: 'STOPPED', cls: 'bear' };
                        if (b.warmingUp) return { text: 'Warming', cls: 'warn' };
                        if (b.volPaused) return { text: 'Vol Pause', cls: 'warn' };
                        if (Math.abs(b.invUtil ?? 0) >= 0.85) return { text: 'Reduce-Only', cls: 'warn' };
                        if (b.whale?.pulledSide) {
                          return {
                            text: `🐋 ${b.whale.bias.slice(0, 1).toUpperCase()}${b.whale.score > 0 ? '+' : ''}${b.whale.score} pull ${b.whale.pulledSide}`,
                            cls: 'warn',
                          };
                        }
                        if (b.btcWhaleContagion) return { text: 'BTC 🐋 wide', cls: 'warn' };
                        if (b.whale) {
                          return {
                            text: `🐋 ${b.whale.bias.slice(0, 1).toUpperCase()}${b.whale.score > 0 ? '+' : ''}${b.whale.score} wide`,
                            cls: 'dim',
                          };
                        }
                        return { text: d().on ? 'Quoting' : 'Off', cls: d().on ? 'bull' : 'dim' };
                      };
                      return (
                        <tr>
                          <td>{b.strategy}</td>
                          <td>
                            <button class="tr-coin-pick" onClick={() => props.onPick(b.symbol)}>
                              <b>{coinOf(b.symbol)}</b>
                            </button>
                          </td>
                          <td class={stateTag().cls}>{stateTag().text}</td>
                          <td>
                            {b.halfBps > 0 ? `${b.halfBps.toFixed(1)} bp` : '—'}{' '}
                            <span class="dim">/ {b.vol1mBps != null ? `${b.vol1mBps.toFixed(1)}` : '—'}</span>
                          </td>
                          <td>
                            <span class="bull">{b.bid ? fmt(b.bid.price, dec()) : '—'}</span> /{' '}
                            <span class="bear">{b.ask ? fmt(b.ask.price, dec()) : '—'}</span>
                          </td>
                          <td>
                            <span classList={{ bull: b.posUsd > 1, bear: b.posUsd < -1 }}>{money(b.posUsd)}</span>{' '}
                            <span class="dim">({capPct().toFixed(0)}%)</span>
                          </td>
                          <td>
                            <span classList={{ bull: b.pnl > 0, bear: b.pnl < 0 }}>{money(b.pnl)}</span>{' '}
                            <span classList={{ bull: zf() > 0, bear: zf() < 0, dim: zf() === 0 }}>({money(zf())})</span>
                          </td>
                          <td>
                            <span classList={{ bull: b.edge > 0, bear: b.edge < 0 }}>{money(b.edge)}</span> /{' '}
                            <span classList={{ bull: b.inventoryPnl > 0, bear: b.inventoryPnl < 0 }}>{money(b.inventoryPnl)}</span> /{' '}
                            <span class="bear">{money(-b.fees)}</span>
                          </td>
                          <td>
                            {(b.window?.fills ?? 0).toLocaleString()} <span class="dim">({volFmt(b.window?.volumeUsd ?? 0)})</span>
                          </td>
                          <td>
                            <span class={bpTone(mo()?.['1s'])}>{bp(mo()?.['1s'])}</span> /{' '}
                            <span class={bpTone(mo()?.['10s'])}>{bp(mo()?.['10s'])}</span> /{' '}
                            <span class={bpTone(mo()?.['60s'])}>{bp(mo()?.['60s'])}</span>
                          </td>
                        </tr>
                      );
                    }}
                  </For>
                </tbody>
              </table>
            </div>
          </>
        )}
      </Show>
    </div>
  );
}
