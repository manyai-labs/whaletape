/**
 * Lazy chart bridge for Option A engine-native Whale Watcher marks:
 *  - Holds cross-venue prints/sweeps/liquidations (`holdWhaleCoin`) + optional L2 Book wall/spoof tracker (`holdWhaleBook`).
 *  - Clusters events for the chart's timeframe and pushes packed stride-6 `Float64Array` to `worker.ts` (`set_whales`).
 *  - Renders the hover inspection tooltip driven by Rust `Legend.whale` hit-testing.
 *  - Renders the chart's compact Whale overlay settings popover.
 */
import { createEffect, createMemo, createSignal, For, onCleanup, Show, untrack } from 'solid-js';
import { lastPrice, send } from '../engine/client';
import { digitsFor } from '../lib/alerts';
import { catalog } from '../lib/api';
import { useDismiss } from '../lib/dismiss';
import { ExchangeLogo, exchangeOfVenue } from '../lib/exchanges';
import { formatPrice, formatTurnover } from '../lib/format';
import { deskApi, type NewsEventRow } from '../lib/desk-api';
import { tl } from '../lib/i18n';
import { Icon } from '../lib/icons';
import { tfMs } from '../lib/timeframes';
import { formatClock } from '../lib/timezone';
import { clusterAbsorptionSquares, projectTimeX } from '../lib/microstructure';
import {
  buildChartLevels,
  clusterForChart,
  hlOrderTag,
  isHlLevelConsumed,
  layoutChartLevels,
  packWhaleFlow,
  priceToY,
  type ChartWhaleItem,
  type PlacedChartLevel,
} from '../lib/whale-detector';
import { Switch } from './controls';
import {
  fetchWhaleContext,
  fetchWhalePositions,
  fetchWhaleSignals,
  holdWhaleBook,
  holdWhaleCoin,
  loadWhaleRange,
  whaleBucketKey,
  whaleBuckets,
  whaleCoinOf,
  whaleEvents,
  whaleHistoryEvents,
  whaleHistoryLoading,
  whaleHistoryOldest,
} from '../lib/whale-kit';
import {
  ALL_WHALE_KINDS,
  hasExchangeLogo,
  KIND_LABEL,
  KIND_SHORT,
  readChartWhales,
  shortWallet,
  whaleVenueLabel,
  writeChartWhales,
  type ActiveSlicerSignal,
  type ChartWhaleSettings,
  type HlWhaleOrder,
  type HlWhalePosition,
  type HlWhaleSnapshot,
  type WhaleContextSnapshot,
  type WhaleKind,
} from '../lib/whale-types';
import {
  clearWalletChartOverlay,
  filterWalletOverlayForCoin,
  layoutPinnedLevels,
  projectOverlayTrades,
  walletChartOverlay,
} from '../lib/wallet-overlay';
import type { ChartPanelState } from '../workspace/model';
import { marketOf, patchPanel, timeframeOf } from '../workspace/store';
import './whales.css';

const MIN_PRESETS = [25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000] as const;

function hlDisplayName(label: string | undefined, wallet: string): string {
  const short = shortWallet(wallet);
  const trimmed = (label ?? '').trim();
  if (!trimmed || trimmed === short || trimmed.startsWith('HL Whale ')) return short;
  return trimmed;
}

export interface WhaleChartProps {
  sid: string;
  panel: ChartPanelState;
  replayAt: number | null;
  hovered: { index: number; x: number; y: number } | null;
  /** Visible chart time range `[from, to]` (ms) and price-scale anchors from worker `viewPort`. */
  range?: { from: number; to: number; axisX?: number; p0?: number; p500?: number; p1000?: number } | null;
  /** Price pane pixel bounds inside `box` for clipping labeled horizontal level lines. */
  plot?: { left: number; right: number; top: number; bottom: number; axisLeft: boolean };
  box: HTMLDivElement;
  menu: boolean;
  onMenu(open: boolean): void;
  /** Draw native whale marks, HL levels, and live ripples on the chart. */
  marks: boolean;
  /** Feed per-bar `whale_buy` / `whale_sell` USD series to Frost Script formulas. */
  script: boolean;
}

export default function WhaleChart(props: WhaleChartProps) {
  const market = () => marketOf(props.panel);
  const timeframe = () => timeframeOf(props.panel);
  const [coin, setCoin] = createSignal(whaleCoinOf(market()));
  const [liveSince, setLiveSince] = createSignal(Date.now());
  const [reducedMotion, setReducedMotion] = createSignal(
    typeof window !== 'undefined' && typeof window.matchMedia === 'function' ? window.matchMedia('(prefers-reduced-motion: reduce)').matches : false,
  );
  const [hlSnap, setHlSnap] = createSignal<HlWhaleSnapshot | null>(null);
  const [hlOpen, setHlOpen] = createSignal(false);
  const [activeSlicers, setActiveSlicers] = createSignal<ActiveSlicerSignal[]>([]);
  const [ctxSnap, setCtxSnap] = createSignal<WhaleContextSnapshot | null>(null);
  const [newsEvents, setNewsEvents] = createSignal<NewsEventRow[]>([]);
  const [consumedVer, setConsumedVer] = createSignal(0);
  const [hoveredLevel, setHoveredLevel] = createSignal<{ level: PlacedChartLevel; x: number; y: number } | null>(null);
  let exLo = Infinity;
  let exHi = 0;
  let consumedCount = 0;
  const settings = createMemo(() => readChartWhales(props.panel.whalesSettings));
  useDismiss(() => props.menu, () => props.onMenu(false));
  useDismiss(hlOpen, () => setHlOpen(false));
  const menuAnchor = () => {
    const b = props.box.closest('.chartcol')?.querySelector('.whales-btn')?.getBoundingClientRect();
    const r = props.box.getBoundingClientRect();
    return b && b.width > 0 ? { left: b.left, top: b.bottom + 4 } : { left: r.left + 12, top: r.top + 36 };
  };

  // React to OS reduced-motion preference changes live without reload.
  createEffect(() => {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return;
    const mq = window.matchMedia('(prefers-reduced-motion: reduce)');
    const onChange = () => setReducedMotion(mq.matches);
    onChange();
    mq.addEventListener('change', onChange);
    onCleanup(() => mq.removeEventListener('change', onChange));
  });

  // Resolve exact normalized coin from catalog and reset live-ripple cutoff whenever market changes.
  createEffect(() => {
    const m = market();
    setLiveSince(Date.now());
    setCoin(whaleCoinOf(m));
    let active = true;
    void catalog().then((c) => {
      if (active) setCoin(whaleCoinOf(m, c.products));
    });
    onCleanup(() => {
      active = false;
    });
  });

  // Subscribe to cross-venue prints/sweeps/liquidations for this coin.
  createEffect(() => {
    const held = holdWhaleCoin(market(), coin());
    onCleanup(() => held.release());
  });

  // Optionally attach L2 Book wall/absorption/spoof detection on the chart's own market.
  createEffect(() => {
    if (!props.marks || !settings().walls) return;
    onCleanup(holdWhaleBook(market(), coin()));
  });

  // Load recent News Radar t0 events for this coin to pin catalyst markers onto the chart timeline.
  createEffect(() => {
    const c = coin();
    if (!props.marks || !c) {
      setNewsEvents([]);
      return;
    }
    let alive = true;
    const pull = () => {
      void deskApi
        .newsEvents(72, c)
        .then((res) => {
          if (alive) setNewsEvents(res.events ?? []);
        })
        .catch(() => {});
    };
    pull();
    const timer = setInterval(pull, 60_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  const newsPins = createMemo(() => {
    const r = props.range;
    const pb = props.plot;
    if (!props.marks || !r || !pb) return [];
    const pw = Math.max(0, pb.right - pb.left);
    if (pw < 40) return [];
    const out: { ev: NewsEventRow; x: number }[] = [];
    for (const ev of newsEvents()) {
      if (ev.at < r.from || ev.at > r.to) continue;
      const x = projectTimeX(ev.at, r.from, r.to, pw);
      if (x >= 4 && x <= pw - 4) out.push({ ev, x });
    }
    return out.slice(0, 24);
  });

  // Best-effort poll of tracked Hyperliquid whale positions (every 45s while whale overlay is enabled).
  createEffect(() => {
    const c = coin();
    if (!props.marks || !settings().hlLevels) {
      setHlSnap(null);
      return;
    }
    let alive = true;
    const load = () => {
      void fetchWhalePositions(c)
        .then((snap) => {
          if (alive && snap && Array.isArray(snap.positions)) {
            exLo = Infinity;
            exHi = 0;
            consumedCount = 0;
            setHlSnap(snap);
          }
        })
        .catch(() => {});
    };
    load();
    const poll = setInterval(load, 45_000);
    onCleanup(() => {
      alive = false;
      clearInterval(poll);
    });
  });

  // Poll active server-detected TWAP slicers every 30s while whale marks are visible.
  createEffect(() => {
    const c = coin();
    if (!props.marks) {
      setActiveSlicers([]);
      return;
    }
    let alive = true;
    const load = () => {
      void fetchWhaleSignals(c)
        .then((res) => {
          if (alive && Array.isArray(res?.slicers)) setActiveSlicers(res.slicers);
        })
        .catch(() => {});
    };
    load();
    const poll = setInterval(load, 30_000);
    onCleanup(() => {
      alive = false;
      clearInterval(poll);
    });
  });

  // Poll Step-2 Whale Buy/Sell VWAP & context snapshot every 20s while VWAP overlay is active.
  createEffect(() => {
    const c = coin();
    if (!props.marks || !settings().vwap) {
      setCtxSnap(null);
      return;
    }
    let alive = true;
    const load = () => {
      void fetchWhaleContext(c, 15)
        .then((res) => {
          if (alive && res?.coin === c) setCtxSnap(res);
        })
        .catch(() => {});
    };
    load();
    const poll = setInterval(load, 20_000);
    onCleanup(() => {
      alive = false;
      clearInterval(poll);
    });
  });

  const coinHlPositions = createMemo((): HlWhalePosition[] => {
    const snap = hlSnap();
    if (!snap) return [];
    const c = coin();
    const min = Math.max(settings().minUsd, 50_000);
    return snap.positions.filter((p) => p.coin === c && p.notionalUsd >= min && p.entryPx > 0);
  });

  const coinHlOrders = createMemo((): HlWhaleOrder[] => {
    const snap = hlSnap();
    if (!snap || !Array.isArray(snap.orders)) return [];
    const c = coin();
    const min = Math.max(settings().minUsd, 50_000);
    return snap.orders.filter((o) => o.coin === c && o.usd >= min && o.price > 0);
  });

  // Track live price excursion since the last HL snapshot without triggering 30 Hz re-clustering:
  // only bump `consumedVer` when an active liquidation or open-order level is newly swept.
  createEffect(() => {
    const q = lastPrice(props.panel.id)?.price;
    if (!q || !Number.isFinite(q) || q <= 0) return;
    if (!props.marks || !settings().hlLevels || props.replayAt !== null) return;
    const pos = untrack(coinHlPositions);
    const ord = untrack(coinHlOrders);
    if (pos.length === 0 && ord.length === 0) return;
    if (q < exLo) exLo = q;
    if (q > exHi) exHi = q;
    const ex = { lo: exLo, hi: exHi };
    let hit = 0;
    for (const p of pos) {
      if (p.liquidationPx && isHlLevelConsumed(p.liquidationPx, p.side === 'long', ex)) hit += 1;
    }
    for (const o of ord) {
      if (isHlLevelConsumed(o.price, o.price < q, ex)) hit += 1;
    }
    if (hit !== consumedCount) {
      consumedCount = hit;
      setConsumedVer((v) => v + 1);
    }
  });

  const barMs = () => tfMs(timeframe());
  const bucketKey = createMemo(() => whaleBucketKey(settings().scope, market(), coin(), settings().minUsd, barMs()));

  // Load past-candle SQL-bucketed whale history whenever range, coin, market, scope, timeframe, or minUsd changes.
  createEffect(() => {
    const r = props.range;
    const c = coin();
    const m = market();
    const s = settings();
    const bms = barMs();
    if (!r || !Number.isFinite(r.from) || !Number.isFinite(r.to) || r.to <= r.from) return;
    const handle = setTimeout(() => {
      void loadWhaleRange({
        coin: c,
        market: m,
        scope: s.scope,
        minUsd: s.minUsd,
        from: r.from,
        to: r.to,
        barMs: bms,
      });
    }, 200);
    onCleanup(() => clearTimeout(handle));
  });

  // Merge authoritative server-bucketed past-candle aggregates with live events strictly after
  // `snapshotAt` (plus any live candle/kind not yet flushed to SQL) so zero marks blink on rollover.
  const allEvents = createMemo(() => {
    const live = whaleEvents();
    const bucketed = whaleBuckets[bucketKey()];
    if (bucketed && bucketed.events.length > 0) {
      const snapAt = bucketed.snapshotAt;
      const bms = Math.max(60_000, barMs());
      const merged = [...bucketed.events];
      const seen = new Set<string>();
      const coveredBuckets = new Set<string>();
      const bucketTag = (e: { at: number; kind: string }) =>
        `${Math.floor(e.at / bms) * bms}:${e.kind === 'print' || e.kind === 'sweep' ? 'flow' : e.kind}`;
      for (const e of merged) {
        seen.add(e.id);
        coveredBuckets.add(bucketTag(e));
      }
      for (const e of live) {
        if (seen.has(e.id)) continue;
        if (e.at > snapAt || !coveredBuckets.has(bucketTag(e))) {
          seen.add(e.id);
          merged.push(e);
        }
      }
      return merged;
    }
    const hist = whaleHistoryEvents();
    if (hist.length === 0) return live;
    if (live.length === 0) return hist;
    const seen = new Set<string>();
    const merged = [];
    for (const e of live) {
      seen.add(e.id);
      merged.push(e);
    }
    for (const e of hist) {
      if (!seen.has(e.id)) {
        seen.add(e.id);
        merged.push(e);
      }
    }
    return merged;
  });

  const packed = createMemo((): { items: ChartWhaleItem[]; flat: Float64Array } => {
    if (!props.marks) return { items: [], flat: new Float64Array(0) };
    const s = settings();
    // Read last price untracked so 30 Hz quote ticks never trigger full re-clustering or starve worker pushes.
    const anchorPrice = untrack(() => lastPrice(props.panel.id)?.price);
    return clusterForChart(allEvents(), {
      market: market(),
      coin: coin(),
      scope: s.scope,
      minUsd: s.minUsd,
      hiddenKinds: s.hiddenKinds,
      barMs: tfMs(timeframe()),
      replayAt: props.replayAt,
      anchorPrice,
      liveSince: liveSince(),
      ripples: s.ripples,
      reducedMotion: reducedMotion(),
      visibleRange: props.range ?? null,
      // Horizontal price levels (L2 walls, Whale VWAP, HL levels) render via the labeled overlay layer below.
      excludeWalls: true,
    });
  });

  const plotBounds = () =>
    props.plot ?? {
      left: 0,
      right: props.range?.axisX ?? props.box?.clientWidth ?? 0,
      top: 0,
      bottom: Math.max(0, (props.box?.clientHeight ?? 0) - 26),
      axisLeft: false,
    };

  const chartLevels = createMemo(() => {
    if (!props.marks) return [];
    const s = settings();
    const anchorPrice = untrack(() => lastPrice(props.panel.id)?.price);
    const priceDigits = anchorPrice && anchorPrice > 0 ? digitsFor(market(), anchorPrice) : undefined;
    consumedVer();
    const excursion = Number.isFinite(exLo) && exHi > 0 ? { lo: exLo, hi: exHi } : null;
    return buildChartLevels({
      coin: coin(),
      market: market(),
      scope: s.scope,
      minUsd: s.minUsd,
      anchorPrice,
      priceDigits,
      replayAt: props.replayAt,
      events: allEvents(),
      showWalls: s.walls && !s.hiddenKinds.has('wall'),
      flow: ctxSnap()?.flow,
      showVwap: s.vwap,
      positions: coinHlPositions(),
      orders: coinHlOrders(),
      showHlLevels: s.hlLevels,
      excursion,
    });
  });

  const placedLevels = createMemo((): PlacedChartLevel[] => {
    const lvls = chartLevels();
    if (lvls.length === 0) return [];
    const r = props.range;
    if (!r || r.p0 === undefined || r.p500 === undefined || r.p1000 === undefined) return [];
    const pb = plotBounds();
    return layoutChartLevels(lvls, (p) => priceToY(p, r.p0!, r.p500!, r.p1000!), pb.top, pb.bottom, 18);
  });

  const activeWalletOverlay = createMemo(() => filterWalletOverlayForCoin(walletChartOverlay(), market()));

  const walletOverlayLevels = createMemo(() => {
    if (!props.marks) return [];
    const ov = activeWalletOverlay();
    if (!ov || ov.levels.length === 0) return [];
    const r = props.range;
    if (!r || r.p0 === undefined || r.p500 === undefined || r.p1000 === undefined) return [];
    const pb = plotBounds();
    const ph = Math.max(0, pb.bottom - pb.top);
    const raw: Array<{ level: (typeof ov.levels)[number]; y: number }> = [];
    for (const level of ov.levels) {
      const gy = priceToY(level.price, r.p0, r.p500, r.p1000);
      if (gy === null || gy < pb.top - 10 || gy > pb.bottom + 10) continue;
      raw.push({ level, y: gy - pb.top });
    }
    return layoutPinnedLevels(raw, ph, 18);
  });

  const walletOverlayTrades = createMemo(() => {
    if (!props.marks) return [];
    const ov = activeWalletOverlay();
    if (!ov || ov.trades.length === 0) return [];
    const r = props.range;
    if (!r || !(r.to > r.from) || r.p0 === undefined || r.p500 === undefined || r.p1000 === undefined) return [];
    const pb = plotBounds();
    const pw = Math.max(0, pb.right - pb.left);
    const ph = Math.max(0, pb.bottom - pb.top);
    return projectOverlayTrades(ov.trades, r.from, r.to, pw, ph, pb.top, (p) => priceToY(p, r.p0!, r.p500!, r.p1000!));
  });

  // LMF-style area-scaled passive absorption squares pinned to exact (time, price) coordinates.
  const absSquares = createMemo(() => {
    if (!props.marks) return [];
    const s = settings();
    if (s.hiddenKinds.has('absorption')) return [];
    const r = props.range;
    if (!r || !(r.to > r.from) || r.p0 === undefined || r.p500 === undefined || r.p1000 === undefined) return [];
    const pb = plotBounds();
    const pw = Math.max(0, pb.right - pb.left);
    const ph = Math.max(0, pb.bottom - pb.top);
    if (pw < 40 || ph < 20) return [];
    const mkt = market();
    const c = coin();
    const inputs = [];
    for (const ev of allEvents()) {
      if (ev.kind !== 'absorption' || ev.usd < s.minUsd || ev.price <= 0) continue;
      if (props.replayAt !== null && ev.at > props.replayAt) continue;
      if (ev.at < r.from || ev.at > r.to) continue;
      if (s.scope === 'market' ? ev.market !== mkt : ev.coin !== c) continue;
      const y = priceToY(ev.price, r.p0, r.p500, r.p1000);
      if (y === null || y < pb.top || y > pb.bottom) continue;
      const x = projectTimeX(ev.at, r.from, r.to, pw);
      inputs.push({ id: ev.id, side: ev.side, x, y: y - pb.top, usd: ev.usd, price: ev.price, at: ev.at, venue: ev.venue });
    }
    return clusterAbsorptionSquares(inputs, s.minUsd);
  });

  const scriptFlow = createMemo((): Float64Array | undefined => {
    if (!props.script) return undefined;
    const s = settings();
    return packWhaleFlow(allEvents(), {
      market: market(),
      coin: coin(),
      scope: s.scope,
      minUsd: s.minUsd,
      replayAt: props.replayAt,
    });
  });

  // Leading + trailing throttle (<= 80ms) so live volatility never starves worker pushes on TF switch or candle rollover.
  let timer: ReturnType<typeof setTimeout> | undefined;
  let lastSentAt = 0;
  let pendingPush: { flat: Float64Array; flow: Float64Array | undefined; clearFlow: boolean } | null = null;
  let hadFlow = false;
  const flushPush = () => {
    const p = pendingPush;
    if (!p) return;
    pendingPush = null;
    lastSentAt = Date.now();
    send({ t: 'whales', id: props.sid, flat: p.flat, ...(p.flow !== undefined ? { flow: p.flow } : p.clearFlow ? { flow: new Float64Array(0) } : {}) });
  };
  createEffect(() => {
    const flat = packed().flat;
    const flow = scriptFlow();
    const clearFlow = flow === undefined && hadFlow;
    if (flow !== undefined) hadFlow = true;
    else if (clearFlow) hadFlow = false;
    pendingPush = { flat, flow, clearFlow };
    const elapsed = Date.now() - lastSentAt;
    if (timer === undefined) {
      if (elapsed >= 80) {
        flushPush();
      } else {
        timer = setTimeout(() => {
          timer = undefined;
          flushPush();
        }, 80 - elapsed);
      }
    }
  });

  onCleanup(() => {
    clearTimeout(timer);
    send({ t: 'whales', id: props.sid, flat: new Float64Array(0), flow: new Float64Array(0) });
  });

  const hoveredItem = createMemo(() => {
    if (!props.marks) return null;
    const lvl = hoveredLevel();
    if (lvl) return { item: { event: lvl.level.event, events: [lvl.level.event] }, x: lvl.x, y: lvl.y };
    const h = props.hovered;
    if (!h) return null;
    const item = packed().items[h.index];
    return item ? { item, x: h.x, y: h.y } : null;
  });

  const updateSettings = (patch: Partial<ChartWhaleSettings>) => {
    const cur = settings();
    const next: ChartWhaleSettings = {
      minUsd: patch.minUsd ?? cur.minUsd,
      scope: patch.scope ?? cur.scope,
      walls: patch.walls ?? cur.walls,
      hlLevels: patch.hlLevels ?? cur.hlLevels,
      vwap: patch.vwap ?? cur.vwap,
      ripples: patch.ripples ?? cur.ripples,
      hiddenKinds: patch.hiddenKinds ?? cur.hiddenKinds,
    };
    patchPanel(props.panel.id, { whalesSettings: writeChartWhales(next) });
  };

  const toggleKind = (kind: WhaleKind) => {
    const next = new Set(settings().hiddenKinds);
    if (next.has(kind)) next.delete(kind);
    else next.add(kind);
    updateSettings({ hiddenKinds: next });
  };

  const digits = (price: number) => digitsFor(market(), price);
  const toggleWalls = (on: boolean) => {
    const nextHidden = new Set(settings().hiddenKinds);
    if (on) nextHidden.delete('wall');
    updateSettings({ walls: on, hiddenKinds: nextHidden });
  };
  const markKinds = ALL_WHALE_KINDS.filter((k) => k !== 'wall');

  return (
    <>
      <Show when={props.marks && (placedLevels().length > 0 || absSquares().length > 0 || newsPins().length > 0 || Boolean(activeWalletOverlay())) && plotBounds().right - plotBounds().left > 40 && plotBounds().bottom - plotBounds().top > 20}>
        {(() => {
          const pb = () => plotBounds();
          const pw = () => Math.max(0, pb().right - pb().left);
          const ph = () => Math.max(0, pb().bottom - pb().top);
          return (
            <div
              class="wh-levels"
              style={{
                left: `${pb().left}px`,
                top: `${pb().top}px`,
                width: `${pw()}px`,
                height: `${ph()}px`,
              }}
            >
              <svg class="wh-levels-svg" width={pw()} height={ph()} viewBox={`0 0 ${pw()} ${ph()}`}>
                <For each={placedLevels()}>
                  {(lvl) => {
                    const y = () => lvl.rawY - pb().top;
                    const py = () => lvl.pillY - pb().top;
                    const on = () => hoveredLevel()?.level.id === lvl.id;
                    const cls = () => `wh-lvl-line cat-${lvl.category} ${lvl.side === 'buy' ? 'bull' : 'bear'}${on() ? ' on' : ''}`;
                    return (
                      <>
                        <Show when={lvl.category === 'wall'}>
                          <rect
                            class={`wh-lvl-band ${lvl.side === 'buy' ? 'bull' : 'bear'}${on() ? ' on' : ''}`}
                            x={0}
                            y={y() - (on() ? 3 : 2)}
                            width={pw()}
                            height={on() ? 6 : 4}
                          />
                        </Show>
                        <line class={cls()} x1={0} y1={y()} x2={pw()} y2={y()} />
                        <Show when={Math.abs(py() - y()) > 1.5}>
                          <line
                            class={cls()}
                            x1={pb().axisLeft ? 10 : Math.max(0, pw() - 10)}
                            y1={y()}
                            x2={pb().axisLeft ? 4 : Math.max(0, pw() - 4)}
                            y2={py()}
                          />
                        </Show>
                      </>
                    );
                  }}
                </For>
                <For each={absSquares()}>
                  {(sq) => (
                    <g>
                      <rect
                        class={`of-abs-sq ${sq.side === 'buy' ? 'bull' : 'bear'}`}
                        x={sq.x - sq.sizePx / 2}
                        y={sq.y - sq.sizePx / 2}
                        width={sq.sizePx}
                        height={sq.sizePx}
                        rx="1.5"
                        stroke-width="1.25"
                      >
                        <title>
                          {`Absorption (${sq.side.toUpperCase()}) · $${formatTurnover(sq.usd)}${sq.count > 1 ? ` ×${sq.count}` : ''} @ ${formatPrice(sq.lead.price, digits(sq.lead.price))}`}
                        </title>
                      </rect>
                      <Show when={sq.sizePx >= 12}>
                        <text
                          class="of-abs-lbl"
                          x={sq.x + sq.sizePx / 2 + 3}
                          y={sq.y + 3}
                          fill={sq.side === 'buy' ? 'var(--bull)' : 'var(--bear)'}
                        >
                          {formatTurnover(sq.usd)}
                        </text>
                      </Show>
                    </g>
                  )}
                </For>
                <For each={newsPins()}>
                  {({ ev, x }) => {
                    const col = ev.direction === 'bullish' ? 'var(--bull)' : ev.direction === 'bearish' ? 'var(--bear)' : 'var(--accent)';
                    const ret = ev.ret1hPct != null ? ` · 1h ${ev.ret1hPct >= 0 ? '+' : ''}${ev.ret1hPct.toFixed(2)}%` : '';
                    return (
                      <g>
                        <line x1={x} y1={14} x2={x} y2={ph()} stroke={col} stroke-opacity="0.28" stroke-width="1" stroke-dasharray="2 3" />
                        <rect x={x - 7} y={2} width={14} height={12} rx={2} fill={col} fill-opacity={ev.tapeConfirmed ? '0.9' : '0.45'}>
                          <title>{`[NEWS ${ev.category.toUpperCase()} · ${ev.tapeConfirmed ? 'CONFIRMED' : ev.state}] ${ev.headline} (mag ${ev.magnitude.toFixed(1)}/5${ret})`}</title>
                        </rect>
                        <text x={x} y={10.5} text-anchor="middle" font-size="8" font-weight="700" fill="#070907">
                          {ev.direction === 'bullish' ? '▲' : ev.direction === 'bearish' ? '▼' : 'N'}
                        </text>
                      </g>
                    );
                  }}
                </For>
                <For each={walletOverlayLevels()}>
                  {({ level, y, labelY }) => {
                    const isLiq = level.kind === 'liq';
                    const col = isLiq ? 'var(--warn, #ffc247)' : level.side === 'long' ? 'var(--bull)' : 'var(--bear)';
                    const badgeW = Math.min(148, Math.max(84, pw() - 12));
                    // Place pinned wallet badges opposite `.wh-lvl-pill` (left when axis is right, right when axis is left)
                    // so they never overlap regular wall/VWAP pills along the price axis.
                    const badgeX = pb().axisLeft ? Math.max(4, pw() - badgeW - 6) : 6;
                    const kindTag = isLiq ? 'LIQ' : level.side === 'long' ? 'L' : 'S';
                    const txt = `★ ${level.trader.slice(0, 9)} ${kindTag} $${formatTurnover(level.notionalUsd)}`;
                    return (
                      <g>
                        <line
                          x1={0}
                          x2={pw()}
                          y1={y}
                          y2={y}
                          stroke={col}
                          stroke-width={isLiq ? '1.5' : '1.75'}
                          stroke-dasharray={isLiq ? '5 3' : undefined}
                          opacity="0.92"
                        />
                        <rect
                          x={badgeX}
                          y={labelY}
                          width={badgeW}
                          height={16}
                          rx={2}
                          fill="var(--surface)"
                          fill-opacity="0.92"
                          stroke={col}
                          stroke-width="1"
                        />
                        <text x={badgeX + 5} y={labelY + 11.5} font-size="9" font-weight="700" fill={col}>
                          {txt}
                        </text>
                      </g>
                    );
                  }}
                </For>
                <For each={walletOverlayTrades()}>
                  {(pt) => {
                    const t = pt.trade;
                    const win = t.netPnlUsd >= 0;
                    const col = win ? 'var(--bull)' : 'var(--bear)';
                    const entryCol = t.side === 'long' ? 'var(--bull)' : 'var(--bear)';
                    const pnlTxt = `${win ? '+' : '-'}$${formatTurnover(Math.abs(t.netPnlUsd))}`;
                    const tri =
                      t.side === 'long'
                        ? `${pt.x1},${pt.y1 - 5.5} ${pt.x1 - 4.5},${pt.y1 + 3.5} ${pt.x1 + 4.5},${pt.y1 + 3.5}`
                        : `${pt.x1},${pt.y1 + 5.5} ${pt.x1 - 4.5},${pt.y1 - 3.5} ${pt.x1 + 4.5},${pt.y1 - 3.5}`;
                    const flipRight = pt.x2 > pw() - 64;
                    const lblX = flipRight ? pt.x2 - 6 : pt.x2 + 5;
                    const lblY = Math.min(Math.max(12, pt.y2 + 3), Math.max(12, ph() - 4));
                    return (
                      <g>
                        <Show when={pt.line}>
                          {(seg) => (
                            <line
                              x1={seg().x1}
                              y1={seg().y1}
                              x2={seg().x2}
                              y2={seg().y2}
                              stroke={col}
                              stroke-width="1.5"
                              stroke-dasharray="4 2"
                              opacity="0.88"
                            />
                          )}
                        </Show>
                        <Show when={pt.entryVisible}>
                          <polygon points={tri} fill={entryCol} stroke="var(--bg)" stroke-width="1" />
                        </Show>
                        <Show when={pt.exitVisible}>
                          <circle cx={pt.x2} cy={pt.y2} r="3.5" fill={col} stroke="var(--bg)" stroke-width="1" />
                          <text
                            x={lblX}
                            y={lblY}
                            text-anchor={flipRight ? 'end' : 'start'}
                            font-size="9"
                            font-weight="700"
                            fill={col}
                            stroke="var(--bg)"
                            stroke-width="2.5"
                            paint-order="stroke"
                          >
                            {pnlTxt}
                          </text>
                        </Show>
                      </g>
                    );
                  }}
                </For>
              </svg>
              <Show when={activeWalletOverlay()}>
                {(ov) => (
                  <div class="wh-wov-chip num" onPointerDown={(e) => e.stopPropagation()}>
                    <span class="wh-wov-star">★</span>
                    <span class="wh-wov-title">{ov().title}</span>
                    <span class="dim">
                      <Show
                        when={ov().hasAnyOnCoin}
                        fallback={`(${ov().focusCoin ? `on ${ov().focusCoin}` : 'no levels on coin'})`}
                      >
                        {ov().trades.length > 0 ? `${ov().trades.length} trades` : `${ov().levels.length} levels`}
                      </Show>
                    </span>
                    <button
                      class="wh-wov-clear"
                      title="Clear wallet chart overlay"
                      aria-label="Clear wallet chart overlay"
                      onClick={() => clearWalletChartOverlay()}
                    >
                      <Icon name="close" size={10} />
                    </button>
                  </div>
                )}
              </Show>
              <For each={placedLevels()}>
                {(lvl) => {
                  const on = () => hoveredLevel()?.level.id === lvl.id;
                  const topPx = () => `${lvl.pillY - pb().top}px`;
                  return (
                    <div
                      class={`wh-lvl-pill cat-${lvl.category}`}
                      classList={{ bull: lvl.side === 'buy', bear: lvl.side === 'sell', on: on(), left: pb().axisLeft }}
                      style={{ top: topPx() }}
                      onPointerDown={(e) => e.stopPropagation()}
                      onPointerEnter={() => {
                        const x = pb().axisLeft ? pb().left + 120 : Math.max(pb().left + 12, pb().right - 270);
                        setHoveredLevel({ level: lvl, x, y: lvl.pillY });
                      }}
                      onPointerLeave={() => {
                        if (hoveredLevel()?.level.id === lvl.id) setHoveredLevel(null);
                      }}
                    >
                      <span class="wh-lvl-tag">{lvl.tag}</span>
                      <span class="wh-lvl-val num">{lvl.detail}</span>
                    </div>
                  );
                }}
              </For>
            </div>
          );
        })()}
      </Show>

      <Show when={!hlOpen() && !props.menu ? hoveredItem() : null}>
        {(h) => {
          const ev = () => h().item.event;
          const list = () => h().item.events;
          const bull = () => ev().side === 'buy';
          const left = () => `${Math.max(6, Math.min(h().x + 14, (props.box?.clientWidth ?? 400) - 260))}px`;
          const top = () => `${Math.max(6, Math.min(h().y - 24, (props.box?.clientHeight ?? 300) - 180))}px`;
          const badgeText = () => {
            const id = ev().id;
            if (id.startsWith('wh-vwap:buy:')) return 'W BUY VWAP';
            if (id.startsWith('wh-vwap:sell:')) return 'W SELL VWAP';
            if (id.startsWith('hl-entry:')) return 'HL ENTRY';
            if (id.startsWith('hl-liq:')) return 'HL LIQ';
            if (id.startsWith('hl-order:')) {
              const kindTag = id.split(':')[1]?.toUpperCase() || 'LIMIT';
              return `HL ${kindTag}`;
            }
            return `${KIND_SHORT[ev().kind]}${list().length > 1 ? ` ×${list().length}` : (ev().prints ?? 1) > 1 ? ` ×${ev().prints}` : ''}`;
          };
          return (
            <div class="wh-tip" classList={{ bull: bull(), bear: !bull() }} style={{ left: left(), top: top() }}>
              <div class="wh-tip-head">
                <span class={`wh-badge k-${ev().kind}`} classList={{ bull: bull(), bear: !bull() }}>
                  {badgeText()}
                </span>
                <span class="dim">{bull() ? tl('BUY') : tl('SELL')}</span>
                <span class="wh-tip-usd num">${formatTurnover(ev().usd)}</span>
              </div>
              <div class="wh-tip-grid">
                <span class="dim">{tl('Venue')}</span>
                <span class="v">
                  <Show when={hasExchangeLogo(ev().venue)}>
                    <ExchangeLogo exchange={exchangeOfVenue(ev().venue)} size={11} />
                  </Show>
                  {list().length > 1 ? `${new Set(list().map((e) => e.venue)).size} venues` : whaleVenueLabel(ev().venue)}
                </span>
                <span class="dim">{tl('Price')}</span>
                <span class="v num">
                  {formatPrice(ev().price, digits(ev().price))}
                  <Show when={ev().endPrice !== undefined && ev().endPrice !== ev().price}>
                    {' → '}
                    {formatPrice(ev().endPrice!, digits(ev().endPrice!))}
                  </Show>
                </span>
                <span class="dim">{tl('Size')}</span>
                <span class="v num">
                  {formatTurnover(ev().qty)} {ev().coin}
                </span>
                <Show when={ev().wallet}>
                  {(w) => (
                    <>
                      <span class="dim">{tl('Wallet')}</span>
                      <span class="v num wh-wallet" title={w()}>
                        {shortWallet(w())}
                      </span>
                    </>
                  )}
                </Show>
                <span class="dim">{tl('Time')}</span>
                <span class="v num">{ev().at <= 1 ? (ev().id.startsWith('wh-vwap:') ? tl('UTC Session') : tl('Live HL')) : formatClock(ev().at)}</span>
              </div>
              <Show when={ev().label}>{(lbl) => <div class="wh-tip-note">{lbl()}</div>}</Show>
              <Show when={list().length > 1}>
                <div class="wh-tip-list">
                  <For each={[...list()].sort((a, b) => b.usd - a.usd).slice(0, 4)}>
                    {(sub) => (
                      <div class="wh-tip-row">
                        <Show when={hasExchangeLogo(sub.venue)}>
                          <ExchangeLogo exchange={exchangeOfVenue(sub.venue)} size={10} />
                        </Show>
                        <span class="dim">{whaleVenueLabel(sub.venue)}</span>
                        <span class="num">${formatTurnover(sub.usd)}</span>
                      </div>
                    )}
                  </For>
                  <Show when={list().length > 4}>
                    <div class="dim">+{list().length - 4} more fills in cluster</div>
                  </Show>
                </div>
              </Show>
            </div>
          );
        }}
      </Show>

      <Show
        when={
          props.marks &&
          props.replayAt === null &&
          ((settings().hlLevels && (coinHlPositions().length > 0 || coinHlOrders().length > 0)) || activeSlicers().length > 0)
        }
      >
        <div class="wh-hl-anchor" onPointerDown={(e) => e.stopPropagation()}>
          <Show when={activeSlicers().length > 0}>
            <span
              class="wh-twap-chip"
              classList={{ bull: activeSlicers()[0]!.side === 'buy', bear: activeSlicers()[0]!.side === 'sell' }}
              data-tip={activeSlicers()
                .map(
                  (s) =>
                    `TWAP ${s.side.toUpperCase()} (${whaleVenueLabel(s.venue)}) · ~$${formatTurnover(s.clipUsd)}/${s.everyS}s · $${formatTurnover(s.rateUsdMin)}/m · ${Math.round(s.directionality * 100)}% (${Math.round(s.durationMin)}m)`,
                )
                .join(' | ')}
            >
              <span>TWAP</span>
              <span class="num">
                {activeSlicers()[0]!.side === 'buy' ? '▲' : '▼'} ${formatTurnover(activeSlicers()[0]!.rateUsdMin)}/m
              </span>
            </span>
          </Show>
          <Show when={settings().hlLevels && (coinHlPositions().length > 0 || coinHlOrders().length > 0)}>
            <button
              class="wh-hl-chip"
              classList={{ on: hlOpen() }}
              data-tip="Tracked Hyperliquid whale positions, liquidations & resting open orders"
              onClick={() => setHlOpen((v) => !v)}
            >
              <span>HL</span>
              <span class="num">{coinHlPositions().length + coinHlOrders().length}</span>
            </button>
          </Show>
          <Show when={hlOpen()}>
            <div class="wh-hl-pop">
              <div class="wh-menu-row">
                <strong>HL Whales · {coin()}</strong>
                <span class="wh-hl-sec num">{hlSnap()?.trackedWallets ?? 0} wallets</span>
              </div>
              <div class="wh-hl-list">
                <For each={coinHlPositions().slice(0, 6)}>
                  {(p) => {
                    const isLong = p.side === 'long';
                    const pnlPos = p.unrealizedPnl >= 0;
                    const name = hlDisplayName(p.label, p.wallet);
                    return (
                      <div class="wh-hl-item">
                        <div class="wh-hl-top">
                          <span class="wh-badge" classList={{ bull: isLong, bear: !isLong }}>
                            {isLong ? 'L' : 'S'} {p.leverage != null && p.leverage > 0 ? `${p.leverage.toFixed(0)}x` : ''}
                          </span>
                          <span class="wh-wallet" title={p.wallet}>
                            {name}
                          </span>
                          <span class="num" style={{ 'margin-left': 'auto', 'font-weight': '600' }}>
                            ${formatTurnover(p.notionalUsd)}
                          </span>
                        </div>
                        <div class="wh-hl-sub num">
                          <span class="wh-hl-sec">E {formatPrice(p.entryPx, digits(p.entryPx))}</span>
                          <Show when={p.liquidationPx !== null && p.liquidationPx > 0}>
                            <span class="wh-hl-sec">· Liq {formatPrice(p.liquidationPx!, digits(p.liquidationPx!))}</span>
                          </Show>
                          <span classList={{ bull: pnlPos, bear: !pnlPos }} style={{ 'margin-left': 'auto' }}>
                            {pnlPos ? '+' : '-'}${formatTurnover(Math.abs(p.unrealizedPnl))}
                          </span>
                        </div>
                      </div>
                    );
                  }}
                </For>
                <Show when={coinHlOrders().length > 0}>
                  <div class="wh-hl-sec-head">
                    <span>Resting Orders</span>
                    <span class="num">{coinHlOrders().length}</span>
                  </div>
                  <For each={coinHlOrders().slice(0, 6)}>
                    {(o) => {
                      const isBuy = o.side === 'buy';
                      const name = hlDisplayName(o.label, o.wallet);
                      return (
                        <div class="wh-hl-item">
                          <div class="wh-hl-top">
                            <span class="wh-badge" classList={{ bull: isBuy, bear: !isBuy }}>
                              {hlOrderTag(o)}
                            </span>
                            <span class="wh-wallet" title={o.wallet}>
                              {name}
                            </span>
                            <span class="num" style={{ 'margin-left': 'auto', 'font-weight': '600' }}>
                              ${formatTurnover(o.usd)}
                            </span>
                          </div>
                          <div class="wh-hl-sub num">
                            <span class="wh-hl-sec">
                              {isBuy ? 'Buy' : 'Sell'} @ {formatPrice(o.price, digits(o.price))}
                            </span>
                          </div>
                        </div>
                      );
                    }}
                  </For>
                </Show>
              </div>
            </div>
          </Show>
        </div>
      </Show>

      <Show when={props.menu}>
        {(() => {
          const at = menuAnchor();
          const left = typeof window !== 'undefined' ? Math.max(8, Math.min(at.left, window.innerWidth - 272)) : at.left;
          return (
            <div class="wh-menu" style={{ left: `${left}px`, top: `${at.top}px` }} onPointerDown={(e) => e.stopPropagation()}>
              <div class="wh-menu-row wh-menu-head">
                <strong>{tl('Whale Watcher')}</strong>
                <span class="wh-menu-head-right">
                  <span class="wh-menu-state">{props.marks ? tl('On') : tl('Off')}</span>
                  <Switch
                    on={props.marks}
                    label={tl('Turn Whale Watcher off on this chart')}
                    onChange={() => {
                      props.onMenu(false);
                      patchPanel(props.panel.id, { whales: false });
                    }}
                  />
                  <button class="iconbtn" aria-label={tl('Close settings')} onClick={() => props.onMenu(false)}>
                    <Icon name="close" size={12} />
                  </button>
                </span>
              </div>
              <div class="wh-menu-row">
                <span class="dim">{tl('Min size')}</span>
                <select value={settings().minUsd} onChange={(e) => updateSettings({ minUsd: Number(e.currentTarget.value) })}>
                  <For each={MIN_PRESETS}>{(v) => <option value={v}>≥ ${formatTurnover(v)}</option>}</For>
                </select>
              </div>
              <div class="wh-menu-row">
                <span class="dim">{tl('Scope')}</span>
                <span class="wh-seg">
                  <button classList={{ on: settings().scope === 'coin' }} onClick={() => updateSettings({ scope: 'coin' })}>
                    {coin()} all
                  </button>
                  <button classList={{ on: settings().scope === 'market' }} onClick={() => updateSettings({ scope: 'market' })}>
                    {tl('Market')}
                  </button>
                </span>
              </div>
              <div class="wh-menu-sec">{tl('Executed marks')}</div>
              <div class="wh-kinds">
                <For each={markKinds}>
                  {(k) => (
                    <label class="wh-check">
                      <input type="checkbox" checked={!settings().hiddenKinds.has(k)} onChange={() => toggleKind(k)} />
                      <span>{tl(KIND_LABEL[k])}</span>
                    </label>
                  )}
                </For>
              </div>
              <div class="wh-menu-sec">{tl('Price level lines')}</div>
              <label class="wh-check">
                <input type="checkbox" checked={settings().vwap} onChange={(e) => updateSettings({ vwap: e.currentTarget.checked })} />
                <span>{tl('Session Whale Buy/Sell VWAP')}</span>
              </label>
              <label class="wh-check">
                <input type="checkbox" checked={settings().walls && !settings().hiddenKinds.has('wall')} onChange={(e) => toggleWalls(e.currentTarget.checked)} />
                <span>{tl('L2 book Bid/Ask walls')}</span>
              </label>
              <label class="wh-check">
                <input type="checkbox" checked={settings().hlLevels} onChange={(e) => updateSettings({ hlLevels: e.currentTarget.checked })} />
                <span>{tl('Hyperliquid entries, liqs & orders')}</span>
              </label>
              <label class="wh-check">
                <input type="checkbox" checked={settings().ripples} onChange={(e) => updateSettings({ ripples: e.currentTarget.checked })} />
                <span>{tl('Live mega-whale ripples')}</span>
              </label>
              <div class="dim" style={{ 'font-size': '.6rem' }}>
                {packed().items.length} marks · {placedLevels().length} lines ({coin()})
                <Show when={whaleHistoryLoading()}> · {tl('loading history…')}</Show>
                <Show when={!whaleHistoryLoading() && whaleHistoryOldest[coin()]}>
                  {(oldest) => <> · {tl('since')} {formatClock(oldest())}</>}
                </Show>
              </div>
            </div>
          );
        })()}
      </Show>
    </>
  );
}
