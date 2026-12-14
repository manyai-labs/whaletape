/**
 * Lazy synchronized microstructure sub-panes below ChartPanel:
 *   - `nlns`:       LMF NL/NS 4-part stacked OI attribution + cumulative net line
 *   - `depth`:      LMF Book Depth Terraces (±0.5/1.0/2.5%) & Liquidity Tracker (LT 10/50/250bp)
 *   - `spread`:     Flowsurface Heatmap Spread (bps)
 *   - `sizeflow`:   LMF Size-Tiered Flow (Retail/Mid/Whale × Spot/Perp) + LED dot lamps
 *   - `funding`:    LMF 6-venue 8h-normalized Funding Rate & Premium + clamp band
 *   - `tradecount`: Flowsurface Trade / Order Count histogram + kσ Highlights
 *   - `baranalysis`:Flowsurface Bar Analysis aligned Buy/Sell/Total/Delta/Delta% strip
 *
 * Self-contained with zero WASM/worker imports; synced pixel-for-pixel to `ChartPanel`'s
 * visible `{from, to, axisX}` range.
 */
import { createEffect, createMemo, createSignal, For, onCleanup, Show } from 'solid-js';
import { formatTurnover } from '../lib/format';
import { coinFromMarket } from '../lib/long-short';
import {
  colorLuminance,
  computeAnomalies,
  fetchDepthSeries,
  fetchFundingRates,
  fetchNlNsSeries,
  fetchSizeFlowSeries,
  projectTimeX,
  stepForTimeframe,
  timeAtX,
  type DepthSeriesResponse,
  type FlowDotRow,
  type FundingResponse,
  type NlNsSeriesResponse,
  type OrderflowPaneId,
  type SizeFlowSeriesResponse,
  type SubpanePalette,
  type SyncRange,
} from '../lib/microstructure';
import { formatClock } from '../lib/timezone';
import { dragPaneHeight, formatSignedPct, parseStoredPaneHeight } from '../lib/pane-sizing';
import './orderflow-panes.css';

export interface OrderflowDockProps {
  market: string;
  timeframe: string;
  range: SyncRange | null;
  panes: readonly OrderflowPaneId[];
  onClose(id: OrderflowPaneId): void;
}

const AXIS_W = 54;
const REFRESH_MS = 20_000;
const FUNDING_REFRESH_MS = 120_000;

function readSubpanePalette(el: Element): SubpanePalette {
  const style = getComputedStyle(el);
  const v = (name: string, fallback: string) => style.getPropertyValue(name).trim() || fallback;
  const bg = v('--bg', '#070907');
  const surface = v('--surface', '#0d100e');
  const scheme = v('--scheme', '');
  const lum = colorLuminance(surface) ?? colorLuminance(bg) ?? colorLuminance(style.backgroundColor);
  const light = lum !== null ? lum > 0.55 : scheme === 'light';
  return {
    bg,
    surface,
    surface2: v('--surface-2', '#141815'),
    border: v('--border', '#232823'),
    text: v('--text', '#dfe6e0'),
    muted: v('--muted', '#8f9890'),
    dim: v('--dim', '#636b64'),
    bull: v('--bull', '#aafd35'),
    bear: v('--bear', '#ff4d5f'),
    warn: v('--warn', '#f59e0b'),
    font: v('--font', 'ui-monospace, monospace'),
    light,
  };
}

function fmtSignedUsd(v: number): string {
  return `${v >= 0 ? '+' : '-'}$${formatTurnover(Math.abs(v))}`;
}

function fmtPct(v: number, digits = 3): string {
  return formatSignedPct(v, digits);
}

function usePaneHeight(key: string, def: number, min = 56, max = 420) {
  const storeKey = `tradoor:of-h:${key}`;
  const read = () => {
    try {
      return parseStoredPaneHeight(localStorage.getItem(storeKey), def, min, max);
    } catch {
      return def;
    }
  };
  const [h, setH] = createSignal(read());
  const [dragging, setDragging] = createSignal(false);
  const save = (v: number) => {
    try {
      localStorage.setItem(storeKey, String(Math.round(v)));
    } catch {}
  };
  const onPointerDown = (e: PointerEvent) => {
    e.preventDefault();
    const el = e.currentTarget as HTMLElement;
    el.setPointerCapture(e.pointerId);
    const startY = e.clientY;
    const startH = h();
    setDragging(true);
    const move = (ev: PointerEvent) => setH(dragPaneHeight(startH, startY, ev.clientY, min, max));
    const end = () => {
      el.removeEventListener('pointermove', move);
      el.removeEventListener('pointerup', end);
      el.removeEventListener('pointercancel', end);
      setDragging(false);
      save(h());
    };
    el.addEventListener('pointermove', move);
    el.addEventListener('pointerup', end);
    el.addEventListener('pointercancel', end);
  };
  const onDblClick = () => {
    setH(def);
    save(def);
  };
  return { h, dragging, onPointerDown, onDblClick };
}

function useCanvasGeom(getWrap: () => HTMLDivElement | undefined, getRange: () => SyncRange | null) {
  const [box, setBox] = createSignal({ width: 0, height: 92, padLeft: 0, chartWidth: 0 });
  const [themeTick, setThemeTick] = createSignal(0);

  createEffect(() => {
    const wrap = getWrap();
    if (!wrap) return;
    const chartBox = wrap.closest('.chartcol')?.querySelector('.canvasbox');
    const measure = () => {
      const wr = wrap.getBoundingClientRect();
      const cr = chartBox?.getBoundingClientRect();
      const padLeft = cr ? Math.max(0, Math.round(cr.left - wr.left)) : 0;
      const chartWidth = cr ? Math.round(cr.width) : wrap.clientWidth;
      setBox({ width: wrap.clientWidth, height: wrap.clientHeight, padLeft, chartWidth });
    };
    measure();
    const ro = new ResizeObserver(measure);
    ro.observe(wrap);
    if (chartBox) ro.observe(chartBox);
    const mo = new MutationObserver(() => setThemeTick((n) => n + 1));
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['style', 'class', 'data-bold'] });
    onCleanup(() => {
      ro.disconnect();
      mo.disconnect();
    });
  });

  const geom = createMemo(() => {
    const { width, height, padLeft, chartWidth } = box();
    const avail = Math.max(1, chartWidth > 0 ? Math.min(chartWidth, width - padLeft) : width - padLeft);
    const axisX = getRange()?.axisX;
    const plotW = axisX !== undefined && Number.isFinite(axisX) && axisX > 0 && axisX < avail ? Math.round(axisX) : Math.max(1, avail - AXIS_W);
    return { width, height, padLeft, plotW };
  });

  return { geom, themeTick };
}

function prepCanvas(canvas: HTMLCanvasElement, w: number, h: number): CanvasRenderingContext2D | null {
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  const pw = Math.max(1, Math.round(w * dpr));
  const ph = Math.max(1, Math.round(h * dpr));
  if (canvas.width !== pw || canvas.height !== ph) {
    canvas.width = pw;
    canvas.height = ph;
  }
  const ctx = canvas.getContext('2d');
  if (!ctx) return null;
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  return ctx;
}

function nearestByTime<T>(list: readonly T[], tOf: (x: T) => number, target: number): number {
  if (list.length === 0) return -1;
  let lo = 0;
  let hi = list.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (tOf(list[mid]!) < target) lo = mid + 1;
    else hi = mid;
  }
  if (lo > 0 && Math.abs(tOf(list[lo - 1]!) - target) < Math.abs(tOf(list[lo]!) - target)) return lo - 1;
  return lo;
}

function DotStrip(props: { rows: readonly FlowDotRow[]; title?: string }) {
  return (
    <Show when={props.rows.length > 0}>
      <div class="of-dots-strip">
        <Show when={props.title}>
          <span class="of-meta">{props.title}</span>
        </Show>
        <For each={props.rows}>
          {(r) => {
            const bullCount = Math.round(Math.max(0, Math.min(1, r.buyShare)) * 8);
            const bullAhead = r.buyShare >= 0.5;
            return (
              <span class="of-dot-group" title={`${r.label}: Buy $${formatTurnover(r.buyUsd)} / Sell $${formatTurnover(r.sellUsd)} (${r.recordedMins}/${r.windowMins}m)`}>
                <span class="of-dot-lbl">{r.label}</span>
                <span class="of-lamps">
                  <For each={[0, 1, 2, 3, 4, 5, 6, 7]}>
                    {(i) => {
                      const isBull = i < bullCount;
                      const dim = (isBull && !bullAhead) || (!isBull && bullAhead);
                      return <span class="of-lamp" classList={{ bull: isBull, bear: !isBull, dim }} />;
                    }}
                  </For>
                </span>
                <span class={bullAhead ? 'bull' : 'bear'}>{(r.buyShare * 100).toFixed(0)}%</span>
              </span>
            );
          }}
        </For>
      </div>
    </Show>
  );
}

// ---------------------------------------------------------------- 1. NL/NS OI Attribution Sub-Pane

function NlNsPane(props: { coin: string; stepMs: number; range: SyncRange | null; onClose(): void }) {
  const [data, setData] = createSignal<NlNsSeriesResponse | null>(null);
  const [highlights, setHighlights] = createSignal(true);
  const [showCum, setShowCum] = createSignal(true);
  const [hoverIdx, setHoverIdx] = createSignal<number | null>(null);
  let wrapEl: HTMLDivElement | undefined;
  let canvasEl: HTMLCanvasElement | undefined;
  const { geom, themeTick } = useCanvasGeom(() => wrapEl, () => props.range);

  createEffect(() => {
    const c = props.coin;
    const step = props.stepMs;
    const r = props.range;
    if (!c) return;
    let alive = true;
    let ac: AbortController | null = null;
    const load = () => {
      ac?.abort();
      ac = new AbortController();
      void fetchNlNsSeries(c, step, r?.from, r?.to, ac.signal)
        .then((res) => alive && setData(res))
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
      ac?.abort();
    });
  });

  const bounds = createMemo(() => {
    const pts = data()?.points ?? [];
    if (props.range && props.range.to > props.range.from) return { from: props.range.from, to: props.range.to };
    if (pts.length >= 2) return { from: pts[0]!.t, to: pts[pts.length - 1]!.t + (data()?.stepMs ?? props.stepMs) };
    const now = Date.now();
    return { from: now - 6 * 3_600_000, to: now };
  });

  const anom = createMemo(() => {
    const pts = data()?.points ?? [];
    return computeAnomalies(pts.map((p) => Math.abs(p.netPositionUsd)), 72, 2.0);
  });

  createEffect(() => {
    themeTick();
    const canvas = canvasEl;
    if (!canvas) return;
    const { width, height, padLeft, plotW } = geom();
    if (width <= 0 || height <= 0) return;
    const ctx = prepCanvas(canvas, width, height);
    if (!ctx) return;
    const pal = readSubpanePalette(canvas);
    const pts = data()?.points ?? [];
    const { from, to } = bounds();

    const visible = pts.filter((p) => p.t >= from - props.stepMs && p.t <= to + props.stepMs);
    if (visible.length === 0) return;

    // 95th percentile cap (LMF extreme-bar clipping so outliers don't flatten normal bars).
    const mags = visible.map((p) => Math.max(p.newLongsUsd + p.shortsClosedUsd, p.newShortsUsd + p.longsClosedUsd)).sort((a, b) => a - b);
    const p95 = mags[Math.min(mags.length - 1, Math.floor(mags.length * 0.95))] ?? 1;
    const maxAbs = Math.max(p95 * 1.15, 1_000);
    const midY = Math.round(height / 2);
    const halfH = Math.max(8, midY - 8);
    const barW = Math.max(2, Math.min(14, (plotW / Math.max(visible.length, 16)) * 0.72));

    // Zero line + axis divider.
    ctx.strokeStyle = pal.border;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(padLeft, midY + 0.5);
    ctx.lineTo(padLeft + plotW, midY + 0.5);
    ctx.moveTo(padLeft + plotW + 0.5, 0);
    ctx.lineTo(padLeft + plotW + 0.5, height);
    ctx.stroke();

    const a = anom();
    const hiOn = highlights();
    for (let i = 0; i < pts.length; i++) {
      const p = pts[i]!;
      if (p.t < from - props.stepMs || p.t > to + props.stepMs) continue;
      const x = padLeft + projectTimeX(p.t, from, to, plotW);
      const isAnom = hiOn && a.flag[i] === 1;
      const alpha = !hiOn || isAnom ? 0.95 : 0.62;

      if (isAnom) {
        ctx.fillStyle = pal.light ? 'rgba(245, 158, 11, 0.10)' : 'rgba(245, 158, 11, 0.08)';
        ctx.fillRect(x - barW / 2 - 1, 0, barW + 2, height);
      }

      // Above zero: New Longs (solid bull) then Shorts Closed (lighter teal).
      const nlH = Math.min(halfH, (p.newLongsUsd / maxAbs) * halfH);
      const scH = Math.min(halfH - nlH, (p.shortsClosedUsd / maxAbs) * halfH);
      if (nlH > 0.5) {
        ctx.globalAlpha = alpha;
        ctx.fillStyle = pal.bull;
        ctx.fillRect(x - barW / 2, midY - nlH, barW, nlH);
      }
      if (scH > 0.5) {
        ctx.globalAlpha = alpha * 0.45;
        ctx.fillStyle = '#38bdf8';
        ctx.fillRect(x - barW / 2, midY - nlH - scH, barW, scH);
      }

      // Below zero: New Shorts (solid bear) then Longs Closed (lighter amber).
      const nsH = Math.min(halfH, (p.newShortsUsd / maxAbs) * halfH);
      const lcH = Math.min(halfH - nsH, (p.longsClosedUsd / maxAbs) * halfH);
      if (nsH > 0.5) {
        ctx.globalAlpha = alpha;
        ctx.fillStyle = pal.bear;
        ctx.fillRect(x - barW / 2, midY, barW, nsH);
      }
      if (lcH > 0.5) {
        ctx.globalAlpha = alpha * 0.45;
        ctx.fillStyle = pal.warn;
        ctx.fillRect(x - barW / 2, midY + nsH, barW, lcH);
      }
      ctx.globalAlpha = 1;
    }

    // Cumulative net positioning line overlay.
    if (showCum() && visible.length >= 2) {
      let minC = Infinity;
      let maxC = -Infinity;
      for (const p of visible) {
        if (p.cumNetPositionUsd < minC) minC = p.cumNetPositionUsd;
        if (p.cumNetPositionUsd > maxC) maxC = p.cumNetPositionUsd;
      }
      const spanC = Math.max(maxC - minC, 1);
      ctx.strokeStyle = pal.light ? '#1d4ed8' : '#e2e8f0';
      ctx.lineWidth = 1.3;
      ctx.beginPath();
      visible.forEach((p, idx) => {
        const x = padLeft + projectTimeX(p.t, from, to, plotW);
        const y = 8 + (1 - (p.cumNetPositionUsd - minC) / spanC) * (height - 16);
        if (idx === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.stroke();
    }

    // Right axis ticks.
    ctx.fillStyle = pal.dim;
    ctx.font = `10px ${pal.font}`;
    ctx.textAlign = 'left';
    ctx.textBaseline = 'middle';
    const ax = padLeft + plotW + 5;
    ctx.fillText(`+$${formatTurnover(maxAbs)}`, ax, 11);
    ctx.fillText('0', ax, midY);
    ctx.fillText(`-$${formatTurnover(maxAbs)}`, ax, height - 11);

    // Crosshair.
    const hi = hoverIdx();
    if (hi !== null && pts[hi]) {
      const cx = padLeft + projectTimeX(pts[hi]!.t, from, to, plotW);
      ctx.strokeStyle = pal.dim;
      ctx.setLineDash([2, 2]);
      ctx.beginPath();
      ctx.moveTo(cx + 0.5, 0);
      ctx.lineTo(cx + 0.5, height);
      ctx.stroke();
      ctx.setLineDash([]);
    }
  });

  const hovered = createMemo(() => {
    const i = hoverIdx();
    const pts = data()?.points;
    if (i === null || !pts || !pts[i]) return null;
    const p = pts[i]!;
    const sig = anom().sigma[i];
    return { p, sigma: Number.isFinite(sig) ? sig : null };
  });

  const latest = () => data()?.points.at(-1);
  const rz = usePaneHeight('nlns', 92);

  return (
    <div class="of-pane">
      <div class="of-resize" classList={{ active: rz.dragging() }} data-tip="Drag to resize · double-click to reset" onPointerDown={rz.onPointerDown} onDblClick={rz.onDblClick} />
      <div class="of-head">
        <span class="of-title">OI Attribution (NL/NS) · {props.coin}</span>
        <Show when={latest()}>
          {(l) => (
            <span class="of-pill" classList={{ bull: l().cumNetPositionUsd >= 0, bear: l().cumNetPositionUsd < 0 }}>
              Cum {fmtSignedUsd(l().cumNetPositionUsd)}
            </span>
          )}
        </Show>
        <span class="of-meta">{data()?.venuesCovered ?? 0}v</span>
        <button class="of-chip" classList={{ on: showCum(), off: !showCum() }} onClick={() => setShowCum((v) => !v)}>
          Cum Line
        </button>
        <button class="of-chip" classList={{ on: highlights(), off: !highlights() }} onClick={() => setHighlights((v) => !v)}>
          2σ Highlights
        </button>
        <button class="of-close" aria-label="Close NL/NS pane" onClick={() => props.onClose()}>
          ✕
        </button>
      </div>
      <div
        ref={wrapEl}
        class="of-body"
        style={{ height: `${rz.h()}px` }}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const { padLeft, plotW } = geom();
          const x = e.clientX - rect.left - padLeft;
          const pts = data()?.points ?? [];
          if (x < 0 || x > plotW || pts.length === 0) return setHoverIdx(null);
          const t = timeAtX(x, bounds().from, bounds().to, plotW);
          setHoverIdx(nearestByTime(pts, (p) => p.t, t));
        }}
        onPointerLeave={() => setHoverIdx(null)}
      >
        <canvas ref={canvasEl} class="of-canvas" />
        <Show when={(data()?.points.length ?? 0) === 0}>
          <div class="of-empty">Collecting per-venue OI & taker flow for {props.coin}…</div>
        </Show>
        <Show when={hovered()}>
          {(h) => (
            <div class="of-hover">
              <span>{formatClock(h().p.t)}</span>
              <span class="bull">NL +${formatTurnover(h().p.newLongsUsd)}</span>
              <span style={{ color: '#38bdf8' }}>SC -${formatTurnover(h().p.shortsClosedUsd)}</span>
              <span class="bear">NS +${formatTurnover(h().p.newShortsUsd)}</span>
              <span class="warn">LC -${formatTurnover(h().p.longsClosedUsd)}</span>
              <span>Net {fmtSignedUsd(h().p.netPositionUsd)}</span>
              <Show when={h().sigma !== null && h().sigma! >= 2}>
                <span class="warn">★ {h().sigma!.toFixed(1)}σ</span>
              </Show>
            </div>
          )}
        </Show>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- 2. Book Depth & Liquidity Tracker (LT) Sub-Pane

function DepthLtPane(props: { coin: string; stepMs: number; range: SyncRange | null; onClose(): void }) {
  const [data, setData] = createSignal<DepthSeriesResponse | null>(null);
  const [mode, setMode] = createSignal<'terraces' | 'lens' | 'lt-lines' | 'lt-imb'>('terraces');
  const [bandFocus, setBandFocus] = createSignal<-1 | 0 | 1 | 2>(-1); // -1 = all 3, 0=0.5%, 1=1%, 2=2.5%
  const [hlIdx, setHlIdx] = createSignal<0 | 1 | 2>(0); // 10bp / 50bp / 250bp
  const [hoverIdx, setHoverIdx] = createSignal<number | null>(null);
  let wrapEl: HTMLDivElement | undefined;
  let canvasEl: HTMLCanvasElement | undefined;
  const { geom, themeTick } = useCanvasGeom(() => wrapEl, () => props.range);

  createEffect(() => {
    const c = props.coin;
    const step = props.stepMs;
    const r = props.range;
    if (!c) return;
    let alive = true;
    let ac: AbortController | null = null;
    const load = () => {
      ac?.abort();
      ac = new AbortController();
      void fetchDepthSeries(c, step, r?.from, r?.to, ac.signal)
        .then((res) => alive && setData(res))
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
      ac?.abort();
    });
  });

  const bounds = createMemo(() => {
    const pts = data()?.points ?? [];
    if (props.range && props.range.to > props.range.from) return { from: props.range.from, to: props.range.to };
    if (pts.length >= 2) return { from: pts[0]!.t, to: pts[pts.length - 1]!.t + props.stepMs };
    const now = Date.now();
    return { from: now - 6 * 3_600_000, to: now };
  });

  createEffect(() => {
    themeTick();
    const canvas = canvasEl;
    if (!canvas) return;
    const { width, height, padLeft, plotW } = geom();
    if (width <= 0 || height <= 0) return;
    const ctx = prepCanvas(canvas, width, height);
    if (!ctx) return;
    const pal = readSubpanePalette(canvas);
    const pts = data()?.points ?? [];
    const { from, to } = bounds();
    const visible = pts.filter((p) => p.t >= from - props.stepMs && p.t <= to + props.stepMs);
    if (visible.length === 0) return;

    const m = mode();
    const midY = Math.round(height / 2);
    const halfH = Math.max(8, midY - 7);
    const ax = padLeft + plotW + 5;

    ctx.strokeStyle = pal.border;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(padLeft + plotW + 0.5, 0);
    ctx.lineTo(padLeft + plotW + 0.5, height);
    ctx.stroke();

    if (m === 'terraces' || m === 'lens') {
      // LMF terraced Depth + Depth Lens (square-root warped emphasis or isolated band radius).
      const focus = bandFocus();
      const order: (0 | 1 | 2)[] = focus === -1 ? [2, 1, 0] : [focus];
      const topBand = order[0]!;
      let maxBand = 1_000;
      for (const p of visible) {
        maxBand = Math.max(maxBand, p.bands[topBand][0], p.bands[topBand][1]);
      }
      const scaleVal = (v: number) => (m === 'lens' ? Math.sqrt(Math.max(0, v) / maxBand) : Math.max(0, v) / maxBand);
      ctx.beginPath();
      ctx.moveTo(padLeft, midY + 0.5);
      ctx.lineTo(padLeft + plotW, midY + 0.5);
      ctx.stroke();

      const alphas = [0.78, 0.44, 0.22];
      for (const bandIdx of order) {
        // Ask polygon above midY
        ctx.fillStyle = pal.bear;
        ctx.globalAlpha = focus >= 0 ? 0.65 : alphas[bandIdx]!;
        ctx.beginPath();
        visible.forEach((p, i) => {
          const x = padLeft + projectTimeX(p.t, from, to, plotW);
          const y = midY - scaleVal(p.bands[bandIdx]![1]) * halfH;
          if (i === 0) ctx.moveTo(x, midY);
          ctx.lineTo(x, y);
        });
        const lastX = padLeft + projectTimeX(visible[visible.length - 1]!.t, from, to, plotW);
        ctx.lineTo(lastX, midY);
        ctx.closePath();
        ctx.fill();

        // Bid polygon below midY
        ctx.fillStyle = pal.bull;
        ctx.beginPath();
        visible.forEach((p, i) => {
          const x = padLeft + projectTimeX(p.t, from, to, plotW);
          const y = midY + scaleVal(p.bands[bandIdx]![0]) * halfH;
          if (i === 0) ctx.moveTo(x, midY);
          ctx.lineTo(x, y);
        });
        ctx.lineTo(lastX, midY);
        ctx.closePath();
        ctx.fill();
      }
      ctx.globalAlpha = 1;
      ctx.fillStyle = pal.dim;
      ctx.font = `10px ${pal.font}`;
      const radLbl = ['±0.5%', '±1.0%', '±2.5%'][topBand]!;
      ctx.fillText(`A $${formatTurnover(maxBand)}`, ax, 11);
      ctx.fillText(m === 'lens' ? `${radLbl} √` : radLbl, ax, midY);
      ctx.fillText(`B $${formatTurnover(maxBand)}`, ax, height - 11);
    } else if (m === 'lt-lines') {
      const idx = hlIdx();
      let maxLt = 1_000;
      for (const p of visible) {
        maxLt = Math.max(maxLt, p.lt[idx]![0], p.lt[idx]![1]);
      }
      for (const [side, col] of [[0, pal.bull], [1, pal.bear]] as const) {
        ctx.strokeStyle = col;
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        visible.forEach((p, i) => {
          const x = padLeft + projectTimeX(p.t, from, to, plotW);
          const y = height - 8 - (p.lt[idx]![side] / maxLt) * (height - 16);
          if (i === 0) ctx.moveTo(x, y);
          else ctx.lineTo(x, y);
        });
        ctx.stroke();
      }
      ctx.fillStyle = pal.dim;
      ctx.font = `10px ${pal.font}`;
      ctx.fillText(`$${formatTurnover(maxLt)}`, ax, 11);
      ctx.fillText('$0', ax, height - 10);
    } else {
      // LT Imbalance % view — auto-snaps axis to 5/10/20/50/100% (LMF `imbalanceAxis`).
      const idx = hlIdx();
      const peak = Math.max(...visible.map((p) => Math.abs(p.lt[idx]![2])), 0.01);
      const cap = [0.05, 0.1, 0.2, 0.5, 1.0].find((c) => peak <= c) ?? 1.0;
      ctx.beginPath();
      ctx.moveTo(padLeft, midY + 0.5);
      ctx.lineTo(padLeft + plotW, midY + 0.5);
      ctx.stroke();

      const barW = Math.max(2, Math.min(10, (plotW / Math.max(visible.length, 20)) * 0.72));
      for (const p of visible) {
        const skew = p.lt[idx]![2];
        const x = padLeft + projectTimeX(p.t, from, to, plotW);
        const h = Math.min(halfH, (Math.abs(skew) / cap) * halfH);
        ctx.fillStyle = skew >= 0 ? pal.bull : pal.bear;
        ctx.globalAlpha = 0.8;
        ctx.fillRect(x - barW / 2, skew >= 0 ? midY - h : midY, barW, h);
      }
      ctx.globalAlpha = 1;
      ctx.fillStyle = pal.dim;
      ctx.font = `10px ${pal.font}`;
      ctx.fillText(`+${Math.round(cap * 100)}%`, ax, 11);
      ctx.fillText('0%', ax, midY);
      ctx.fillText(`-${Math.round(cap * 100)}%`, ax, height - 11);
    }

    const hi = hoverIdx();
    if (hi !== null && pts[hi]) {
      const cx = padLeft + projectTimeX(pts[hi]!.t, from, to, plotW);
      ctx.strokeStyle = pal.dim;
      ctx.setLineDash([2, 2]);
      ctx.beginPath();
      ctx.moveTo(cx + 0.5, 0);
      ctx.lineTo(cx + 0.5, height);
      ctx.stroke();
      ctx.setLineDash([]);
    }
  });

  const hovered = createMemo(() => {
    const i = hoverIdx();
    const pts = data()?.points;
    return i !== null && pts && pts[i] ? pts[i]! : null;
  });

  const latest = () => data()?.points.at(-1);
  const rz = usePaneHeight('depth', 92);

  return (
    <div class="of-pane">
      <div class="of-resize" classList={{ active: rz.dragging() }} data-tip="Drag to resize · double-click to reset" onPointerDown={rz.onPointerDown} onDblClick={rz.onDblClick} />
      <div class="of-head">
        <span class="of-title">Depth & LT · {props.coin}</span>
        <span class="of-seg">
          <button classList={{ on: mode() === 'terraces' }} onClick={() => setMode('terraces')}>Terraces</button>
          <button classList={{ on: mode() === 'lens' }} onClick={() => setMode('lens')}>Lens √</button>
          <button classList={{ on: mode() === 'lt-lines' }} onClick={() => setMode('lt-lines')}>LT Lines</button>
          <button classList={{ on: mode() === 'lt-imb' }} onClick={() => setMode('lt-imb')}>LT Imb%</button>
        </span>
        <Show
          when={mode() === 'terraces' || mode() === 'lens'}
          fallback={
            <span class="of-seg">
              <button classList={{ on: hlIdx() === 0 }} onClick={() => setHlIdx(0)}>10bp</button>
              <button classList={{ on: hlIdx() === 1 }} onClick={() => setHlIdx(1)}>50bp</button>
              <button classList={{ on: hlIdx() === 2 }} onClick={() => setHlIdx(2)}>250bp</button>
            </span>
          }
        >
          <span class="of-seg">
            <button classList={{ on: bandFocus() === -1 }} onClick={() => setBandFocus(-1)}>All</button>
            <button classList={{ on: bandFocus() === 0 }} onClick={() => setBandFocus(0)}>0.5%</button>
            <button classList={{ on: bandFocus() === 1 }} onClick={() => setBandFocus(1)}>1%</button>
            <button classList={{ on: bandFocus() === 2 }} onClick={() => setBandFocus(2)}>2.5%</button>
          </span>
        </Show>
        <Show when={latest()}>
          {(l) => {
            const imb = () => (mode() === 'terraces' ? l().bands[1][2] : l().lt[hlIdx()][2]);
            return (
              <span class="of-pill" classList={{ bull: imb() >= 0, bear: imb() < 0 }}>
                {imb() >= 0 ? 'Bids +' : 'Asks '}
                {(imb() * 100).toFixed(1)}%
              </span>
            );
          }}
        </Show>
        <button class="of-close" aria-label="Close Depth & LT pane" onClick={() => props.onClose()}>
          ✕
        </button>
      </div>
      <div
        ref={wrapEl}
        class="of-body"
        style={{ height: `${rz.h()}px` }}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const { padLeft, plotW } = geom();
          const x = e.clientX - rect.left - padLeft;
          const pts = data()?.points ?? [];
          if (x < 0 || x > plotW || pts.length === 0) return setHoverIdx(null);
          setHoverIdx(nearestByTime(pts, (p) => p.t, timeAtX(x, bounds().from, bounds().to, plotW)));
        }}
        onPointerLeave={() => setHoverIdx(null)}
      >
        <canvas ref={canvasEl} class="of-canvas" />
        <Show when={(data()?.points.length ?? 0) === 0}>
          <div class="of-empty">Sampling L2 book depth & Liquidity Tracker for {props.coin}…</div>
        </Show>
        <Show when={hovered()}>
          {(p) => (
            <div class="of-hover">
              <span>{formatClock(p().t)}</span>
              <span>±0.5%: <b class={p().bands[0][2] >= 0 ? 'bull' : 'bear'}>{(p().bands[0][2] * 100).toFixed(1)}%</b></span>
              <span>±1%: <b class={p().bands[1][2] >= 0 ? 'bull' : 'bear'}>{(p().bands[1][2] * 100).toFixed(1)}%</b></span>
              <span>±2.5%: <b class={p().bands[2][2] >= 0 ? 'bull' : 'bear'}>{(p().bands[2][2] * 100).toFixed(1)}%</b></span>
              <span>LT10: <b class={p().lt[0][2] >= 0 ? 'bull' : 'bear'}>{(p().lt[0][2] * 100).toFixed(0)}%</b></span>
            </div>
          )}
        </Show>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- 3. Bid-Ask Spread Sub-Pane (Flowsurface Heatmap Spread)

function SpreadPane(props: { coin: string; stepMs: number; range: SyncRange | null; onClose(): void }) {
  const [data, setData] = createSignal<DepthSeriesResponse | null>(null);
  const [unit, setUnit] = createSignal<'bps' | 'ticks'>('bps');
  const [hoverIdx, setHoverIdx] = createSignal<number | null>(null);
  let wrapEl: HTMLDivElement | undefined;
  let canvasEl: HTMLCanvasElement | undefined;
  const { geom, themeTick } = useCanvasGeom(() => wrapEl, () => props.range);

  // Convert spread bps into estimated exchange tick units when unit === 'ticks' (Flowsurface SpreadUnit::Ticks).
  const tickFactor = createMemo(() => {
    const px = props.range?.p500;
    if (!px || !(px > 0)) return 1;
    const tick = px >= 10_000 ? 0.1 : px >= 100 ? 0.01 : px >= 1 ? 0.001 : 0.0001;
    return (px / 10_000) / tick;
  });
  const valOf = (bps: number) => (unit() === 'ticks' ? bps * tickFactor() : bps);

  createEffect(() => {
    const c = props.coin;
    const step = props.stepMs;
    const r = props.range;
    if (!c) return;
    let alive = true;
    let ac: AbortController | null = null;
    const load = () => {
      ac?.abort();
      ac = new AbortController();
      void fetchDepthSeries(c, step, r?.from, r?.to, ac.signal)
        .then((res) => alive && setData(res))
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
      ac?.abort();
    });
  });

  const bounds = createMemo(() => {
    const pts = data()?.points ?? [];
    if (props.range && props.range.to > props.range.from) return { from: props.range.from, to: props.range.to };
    if (pts.length >= 2) return { from: pts[0]!.t, to: pts[pts.length - 1]!.t + props.stepMs };
    const now = Date.now();
    return { from: now - 6 * 3_600_000, to: now };
  });

  const anom = createMemo(() => computeAnomalies((data()?.points ?? []).map((p) => p.spreadBps), 72, 2.0));

  createEffect(() => {
    themeTick();
    const canvas = canvasEl;
    if (!canvas) return;
    const { width, height, padLeft, plotW } = geom();
    if (width <= 0 || height <= 0) return;
    const ctx = prepCanvas(canvas, width, height);
    if (!ctx) return;
    const pal = readSubpanePalette(canvas);
    const pts = data()?.points ?? [];
    const { from, to } = bounds();
    const visible = pts.filter((p) => p.t >= from - props.stepMs && p.t <= to + props.stepMs);
    if (visible.length === 0) return;

    const maxSp = Math.max(...visible.map((p) => valOf(p.spreadBps)), unit() === 'ticks' ? 1 : 0.5) * 1.15;
    ctx.strokeStyle = pal.border;
    ctx.beginPath();
    ctx.moveTo(padLeft + plotW + 0.5, 0);
    ctx.lineTo(padLeft + plotW + 0.5, height);
    ctx.stroke();

    ctx.strokeStyle = '#38bdf8';
    ctx.fillStyle = 'rgba(56, 189, 248, 0.14)';
    ctx.lineWidth = 1.3;
    ctx.beginPath();
    visible.forEach((p, i) => {
      const x = padLeft + projectTimeX(p.t, from, to, plotW);
      const y = height - 6 - (valOf(p.spreadBps) / maxSp) * (height - 14);
      if (i === 0) {
        ctx.moveTo(x, height - 6);
        ctx.lineTo(x, y);
      } else ctx.lineTo(x, y);
    });
    const lastX = padLeft + projectTimeX(visible[visible.length - 1]!.t, from, to, plotW);
    ctx.lineTo(lastX, height - 6);
    ctx.closePath();
    ctx.fill();

    ctx.beginPath();
    visible.forEach((p, i) => {
      const x = padLeft + projectTimeX(p.t, from, to, plotW);
      const y = height - 6 - (valOf(p.spreadBps) / maxSp) * (height - 14);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();

    // Mark 2σ spread spikes in amber.
    const a = anom();
    ctx.fillStyle = pal.warn;
    for (let i = 0; i < pts.length; i++) {
      if (a.flag[i] !== 1) continue;
      const p = pts[i]!;
      if (p.t < from || p.t > to) continue;
      const x = padLeft + projectTimeX(p.t, from, to, plotW);
      const y = height - 6 - (valOf(p.spreadBps) / maxSp) * (height - 14);
      ctx.beginPath();
      ctx.arc(x, y, 2.5, 0, Math.PI * 2);
      ctx.fill();
    }

    ctx.fillStyle = pal.dim;
    ctx.font = `10px ${pal.font}`;
    const u = unit() === 'ticks' ? 't' : 'bp';
    ctx.fillText(`${unit() === 'ticks' ? Math.round(maxSp) : maxSp.toFixed(2)}${u}`, padLeft + plotW + 5, 11);
    ctx.fillText(`0${u}`, padLeft + plotW + 5, height - 9);
  });

  const latest = () => data()?.points.at(-1);
  const hovered = () => {
    const i = hoverIdx();
    const pts = data()?.points;
    return i !== null && pts && pts[i] ? pts[i]! : null;
  };

  const rz = usePaneHeight('spread', 74);

  return (
    <div class="of-pane">
      <div class="of-resize" classList={{ active: rz.dragging() }} data-tip="Drag to resize · double-click to reset" onPointerDown={rz.onPointerDown} onDblClick={rz.onDblClick} />
      <div class="of-head">
        <span class="of-title">Bid-Ask Spread · {props.coin}</span>
        <span class="of-seg">
          <button classList={{ on: unit() === 'bps' }} onClick={() => setUnit('bps')}>bps</button>
          <button classList={{ on: unit() === 'ticks' }} onClick={() => setUnit('ticks')}>ticks</button>
        </span>
        <Show when={latest()}>
          {(l) => (
            <span class="of-pill">
              {unit() === 'ticks' ? `${valOf(l().spreadBps).toFixed(1)} ticks` : `${l().spreadBps.toFixed(2)} bps`}
            </span>
          )}
        </Show>
        <button class="of-close" aria-label="Close Spread pane" onClick={() => props.onClose()}>
          ✕
        </button>
      </div>
      <div
        ref={wrapEl}
        class="of-body compact"
        style={{ height: `${rz.h()}px` }}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const { padLeft, plotW } = geom();
          const x = e.clientX - rect.left - padLeft;
          const pts = data()?.points ?? [];
          if (x < 0 || x > plotW || pts.length === 0) return setHoverIdx(null);
          setHoverIdx(nearestByTime(pts, (p) => p.t, timeAtX(x, bounds().from, bounds().to, plotW)));
        }}
        onPointerLeave={() => setHoverIdx(null)}
      >
        <canvas ref={canvasEl} class="of-canvas" />
        <Show when={(data()?.points.length ?? 0) === 0}>
          <div class="of-empty">Sampling spread for {props.coin}…</div>
        </Show>
        <Show when={hovered()}>
          {(p) => (
            <div class="of-hover">
              <span>{formatClock(p().t)}</span>
              <span>
                Spread <b>{unit() === 'ticks' ? `${valOf(p().spreadBps).toFixed(1)} ticks` : `${p().spreadBps.toFixed(2)} bps`}</b>
              </span>
            </div>
          )}
        </Show>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- 4. Size-Tiered Flow Sub-Pane (LMF Size History + Dot Rows)

function SizeFlowPane(props: { coin: string; stepMs: number; range: SyncRange | null; onClose(): void }) {
  const [data, setData] = createSignal<SizeFlowSeriesResponse | null>(null);
  const [view, setView] = createSignal<'cum' | 'bar'>('cum');
  const [hidden, setHidden] = createSignal<ReadonlySet<string>>(new Set());
  const [hoverIdx, setHoverIdx] = createSignal<number | null>(null);
  let wrapEl: HTMLDivElement | undefined;
  let canvasEl: HTMLCanvasElement | undefined;
  const { geom, themeTick } = useCanvasGeom(() => wrapEl, () => props.range);

  const SERIES = [
    { key: 'whaleSpot', label: 'Whale Spot', color: '#22c55e', cum: 'cumWhaleSpot' as const, bar: 'whaleSpot' as const },
    { key: 'whalePerp', label: 'Whale Perp', color: '#aafd35', cum: 'cumWhalePerp' as const, bar: 'whalePerp' as const },
    { key: 'midSpot', label: 'Mid Spot', color: '#38bdf8', cum: 'cumMidSpot' as const, bar: 'midSpot' as const },
    { key: 'midPerp', label: 'Mid Perp', color: '#c084fc', cum: 'cumMidPerp' as const, bar: 'midPerp' as const },
    { key: 'retailSpot', label: 'Retail Spot', color: '#fb923c', cum: 'cumRetailSpot' as const, bar: 'retailSpot' as const },
    { key: 'retailPerp', label: 'Retail Perp', color: '#ff4d5f', cum: 'cumRetailPerp' as const, bar: 'retailPerp' as const },
  ];

  createEffect(() => {
    const c = props.coin;
    const step = props.stepMs;
    const r = props.range;
    if (!c) return;
    let alive = true;
    let ac: AbortController | null = null;
    const load = () => {
      ac?.abort();
      ac = new AbortController();
      void fetchSizeFlowSeries(c, step, r?.from, r?.to, ac.signal)
        .then((res) => alive && setData(res))
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
      ac?.abort();
    });
  });

  const bounds = createMemo(() => {
    const pts = data()?.points ?? [];
    if (props.range && props.range.to > props.range.from) return { from: props.range.from, to: props.range.to };
    if (pts.length >= 2) return { from: pts[0]!.t, to: pts[pts.length - 1]!.t + props.stepMs };
    const now = Date.now();
    return { from: now - 6 * 3_600_000, to: now };
  });

  createEffect(() => {
    themeTick();
    const canvas = canvasEl;
    if (!canvas) return;
    const { width, height, padLeft, plotW } = geom();
    if (width <= 0 || height <= 0) return;
    const ctx = prepCanvas(canvas, width, height);
    if (!ctx) return;
    const pal = readSubpanePalette(canvas);
    const pts = data()?.points ?? [];
    const { from, to } = bounds();
    const visible = pts.filter((p) => p.t >= from - props.stepMs && p.t <= to + props.stepMs);
    if (visible.length === 0) return;

    const hSet = hidden();
    const active = SERIES.filter((s) => !hSet.has(s.key));
    const isCum = view() === 'cum';
    let lo = 0;
    let hi = 0;
    for (const p of visible) {
      for (const s of active) {
        const val = isCum ? p[s.cum] : p[s.bar];
        if (val < lo) lo = val;
        if (val > hi) hi = val;
      }
    }
    const maxAbs = Math.max(Math.abs(lo), Math.abs(hi), 1_000);
    const yOf = (v: number) => 8 + (1 - (v - -maxAbs) / (2 * maxAbs)) * (height - 16);
    const zeroY = Math.round(yOf(0));

    ctx.strokeStyle = pal.border;
    ctx.beginPath();
    ctx.moveTo(padLeft, zeroY + 0.5);
    ctx.lineTo(padLeft + plotW, zeroY + 0.5);
    ctx.moveTo(padLeft + plotW + 0.5, 0);
    ctx.lineTo(padLeft + plotW + 0.5, height);
    ctx.stroke();

    for (const s of active) {
      ctx.strokeStyle = s.color;
      ctx.lineWidth = s.key.startsWith('whale') ? 1.7 : 1.1;
      ctx.beginPath();
      visible.forEach((p, idx) => {
        const x = padLeft + projectTimeX(p.t, from, to, plotW);
        const y = yOf(isCum ? p[s.cum] : p[s.bar]);
        if (idx === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.stroke();
    }

    ctx.fillStyle = pal.dim;
    ctx.font = `10px ${pal.font}`;
    const ax = padLeft + plotW + 5;
    ctx.fillText(`+$${formatTurnover(maxAbs)}`, ax, 11);
    ctx.fillText('$0', ax, zeroY);
    ctx.fillText(`-$${formatTurnover(maxAbs)}`, ax, height - 10);

    const hiIdx = hoverIdx();
    if (hiIdx !== null && pts[hiIdx]) {
      const cx = padLeft + projectTimeX(pts[hiIdx]!.t, from, to, plotW);
      ctx.strokeStyle = pal.dim;
      ctx.setLineDash([2, 2]);
      ctx.beginPath();
      ctx.moveTo(cx + 0.5, 0);
      ctx.lineTo(cx + 0.5, height);
      ctx.stroke();
      ctx.setLineDash([]);
    }
  });

  const toggleSeries = (k: string) => {
    setHidden((prev) => {
      const next = new Set(prev);
      if (next.has(k)) next.delete(k);
      else next.add(k);
      return next;
    });
  };

  const hovered = () => {
    const i = hoverIdx();
    const pts = data()?.points;
    return i !== null && pts && pts[i] ? pts[i]! : null;
  };

  const rz = usePaneHeight('sizeflow', 92);

  return (
    <div class="of-pane">
      <div class="of-resize" classList={{ active: rz.dragging() }} data-tip="Drag to resize · double-click to reset" onPointerDown={rz.onPointerDown} onDblClick={rz.onDblClick} />
      <div class="of-head">
        <span class="of-title">Size-Tiered Flow · {props.coin}</span>
        <span class="of-seg">
          <button classList={{ on: view() === 'cum' }} onClick={() => setView('cum')}>Cum</button>
          <button classList={{ on: view() === 'bar' }} onClick={() => setView('bar')}>Bar</button>
        </span>
        <For each={SERIES}>
          {(s) => (
            <button class="of-chip" classList={{ off: hidden().has(s.key) }} onClick={() => toggleSeries(s.key)}>
              <span class="of-dot" style={{ background: s.color }} />
              {s.label}
            </button>
          )}
        </For>
        <button class="of-close" aria-label="Close Size Flow pane" onClick={() => props.onClose()}>
          ✕
        </button>
      </div>
      <DotStrip rows={[...(data()?.dotRows ?? []), ...(data()?.sizeDots ?? [])]} />
      <div
        ref={wrapEl}
        class="of-body"
        style={{ height: `${rz.h()}px` }}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const { padLeft, plotW } = geom();
          const x = e.clientX - rect.left - padLeft;
          const pts = data()?.points ?? [];
          if (x < 0 || x > plotW || pts.length === 0) return setHoverIdx(null);
          setHoverIdx(nearestByTime(pts, (p) => p.t, timeAtX(x, bounds().from, bounds().to, plotW)));
        }}
        onPointerLeave={() => setHoverIdx(null)}
      >
        <canvas ref={canvasEl} class="of-canvas" />
        <Show when={(data()?.points.length ?? 0) === 0}>
          <div class="of-empty">Accumulating reconstructed order sizes for {props.coin}…</div>
        </Show>
        <Show when={hovered()}>
          {(p) => (
            <div class="of-hover">
              <span>{formatClock(p().t)}</span>
              <span style={{ color: '#22c55e' }}>WS {fmtSignedUsd(view() === 'cum' ? p().cumWhaleSpot : p().whaleSpot)}</span>
              <span style={{ color: '#aafd35' }}>WP {fmtSignedUsd(view() === 'cum' ? p().cumWhalePerp : p().whalePerp)}</span>
              <span style={{ color: '#38bdf8' }}>MS {fmtSignedUsd(view() === 'cum' ? p().cumMidSpot : p().midSpot)}</span>
              <span style={{ color: '#fb923c' }}>RS {fmtSignedUsd(view() === 'cum' ? p().cumRetailSpot : p().retailSpot)}</span>
              <span style={{ color: '#ff4d5f' }}>RP {fmtSignedUsd(view() === 'cum' ? p().cumRetailPerp : p().retailPerp)}</span>
            </div>
          )}
        </Show>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- 5. Multi-Venue Funding Rate & Premium Sub-Pane

const FUNDING_COLORS: Record<string, string> = {
  hyperliquid: '#38bdf8',
  binance: '#facc15',
  bybit: '#fb923c',
  okx: '#a78bfa',
  bitget: '#2dd4bf',
  deribit: '#f472b6',
};

function FundingPane(props: { coin: string; range: SyncRange | null; onClose(): void }) {
  const [data, setData] = createSignal<FundingResponse | null>(null);
  const [hidden, setHidden] = createSignal<ReadonlySet<string>>(new Set());
  const [hoverT, setHoverT] = createSignal<number | null>(null);
  let wrapEl: HTMLDivElement | undefined;
  let canvasEl: HTMLCanvasElement | undefined;
  const { geom, themeTick } = useCanvasGeom(() => wrapEl, () => props.range);

  createEffect(() => {
    const c = props.coin;
    if (!c) return;
    let alive = true;
    let ac: AbortController | null = null;
    const load = () => {
      ac?.abort();
      ac = new AbortController();
      void fetchFundingRates(c, ac.signal)
        .then((res) => alive && setData(res))
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, FUNDING_REFRESH_MS);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
      ac?.abort();
    });
  });

  const bounds = createMemo(() => {
    const comp = data()?.composite ?? [];
    if (props.range && props.range.to > props.range.from) return { from: props.range.from, to: props.range.to };
    if (comp.length >= 2) return { from: comp[0]!.at, to: comp[comp.length - 1]!.at };
    const now = Date.now();
    return { from: now - 7 * 86_400_000, to: now };
  });

  createEffect(() => {
    themeTick();
    const canvas = canvasEl;
    if (!canvas) return;
    const { width, height, padLeft, plotW } = geom();
    if (width <= 0 || height <= 0) return;
    const ctx = prepCanvas(canvas, width, height);
    if (!ctx) return;
    const pal = readSubpanePalette(canvas);
    const d = data();
    if (!d) return;
    const { from, to } = bounds();
    const hSet = hidden();

    let minR = d.clampBand[0];
    let maxR = d.clampBand[1];
    for (const v of d.venues) {
      if (!v.ok || hSet.has(v.id)) continue;
      for (const p of v.points) {
        if (p.at < from - 8 * 3_600_000 || p.at > to + 8 * 3_600_000) continue;
        if (p.rate8h < minR) minR = p.rate8h;
        if (p.rate8h > maxR) maxR = p.rate8h;
      }
    }
    const pad = Math.max((maxR - minR) * 0.12, 0.00005);
    minR -= pad;
    maxR += pad;
    const yOf = (r: number) => 8 + (1 - (r - minR) / Math.max(maxR - minR, 1e-6)) * (height - 16);

    // Standard base-rate clamp band (-0.04% to +0.06% per 8h, centered on +0.01%).
    const bandTop = yOf(d.clampBand[1]);
    const bandBot = yOf(d.clampBand[0]);
    ctx.fillStyle = pal.light ? 'rgba(100, 116, 139, 0.10)' : 'rgba(148, 163, 184, 0.08)';
    ctx.fillRect(padLeft, bandTop, plotW, Math.max(1, bandBot - bandTop));

    // Zero line + base rate (0.01% / 8h).
    ctx.strokeStyle = pal.border;
    ctx.beginPath();
    ctx.moveTo(padLeft, Math.round(yOf(0)) + 0.5);
    ctx.lineTo(padLeft + plotW, Math.round(yOf(0)) + 0.5);
    ctx.moveTo(padLeft + plotW + 0.5, 0);
    ctx.lineTo(padLeft + plotW + 0.5, height);
    ctx.stroke();

    ctx.setLineDash([3, 3]);
    ctx.strokeStyle = pal.dim;
    ctx.beginPath();
    ctx.moveTo(padLeft, Math.round(yOf(d.baseRate8h)) + 0.5);
    ctx.lineTo(padLeft + plotW, Math.round(yOf(d.baseRate8h)) + 0.5);
    ctx.stroke();
    ctx.setLineDash([]);

    // Draw each venue step-line.
    for (const v of d.venues) {
      if (!v.ok || hSet.has(v.id) || v.points.length === 0) continue;
      ctx.strokeStyle = FUNDING_COLORS[v.id] ?? '#94a3b8';
      ctx.lineWidth = 1.15;
      ctx.beginPath();
      let started = false;
      for (const p of v.points) {
        if (p.at < from - 8 * 3_600_000 || p.at > to + 8 * 3_600_000) continue;
        const x = padLeft + projectTimeX(p.at, from, to, plotW);
        const y = yOf(p.rate8h);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else {
          ctx.lineTo(x, y);
        }
      }
      ctx.stroke();
    }

    // Draw composite mean line bold.
    if (d.composite.length >= 2) {
      ctx.strokeStyle = pal.text;
      ctx.lineWidth = 1.6;
      ctx.beginPath();
      let started = false;
      for (const p of d.composite) {
        if (p.at < from - 8 * 3_600_000 || p.at > to + 8 * 3_600_000) continue;
        const x = padLeft + projectTimeX(p.at, from, to, plotW);
        const y = yOf(p.rate8h);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else ctx.lineTo(x, y);
      }
      ctx.stroke();
    }

    ctx.fillStyle = pal.dim;
    ctx.font = `10px ${pal.font}`;
    const ax = padLeft + plotW + 5;
    ctx.fillText(fmtPct(maxR, 3), ax, 11);
    ctx.fillText('+0.01%', ax, yOf(d.baseRate8h));
    ctx.fillText(fmtPct(minR, 3), ax, height - 10);

    const ht = hoverT();
    if (ht !== null) {
      const cx = padLeft + projectTimeX(ht, from, to, plotW);
      ctx.strokeStyle = pal.dim;
      ctx.setLineDash([2, 2]);
      ctx.beginPath();
      ctx.moveTo(cx + 0.5, 0);
      ctx.lineTo(cx + 0.5, height);
      ctx.stroke();
      ctx.setLineDash([]);
    }
  });

  const latestComp = () => data()?.composite.at(-1);
  const toggleVenue = (id: string) => {
    setHidden((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  };

  const hoveredComp = createMemo(() => {
    const ht = hoverT();
    const comp = data()?.composite ?? [];
    if (ht === null || comp.length === 0) return null;
    const idx = nearestByTime(comp, (p) => p.at, ht);
    return idx >= 0 ? comp[idx]! : null;
  });

  const rz = usePaneHeight('funding', 74);

  return (
    <div class="of-pane">
      <div class="of-resize" classList={{ active: rz.dragging() }} data-tip="Drag to resize · double-click to reset" onPointerDown={rz.onPointerDown} onDblClick={rz.onDblClick} />
      <div class="of-head">
        <span class="of-title">Funding (8h) · {props.coin}</span>
        <Show when={latestComp()}>
          {(c) => (
            <span class="of-pill" classList={{ bull: c().rate8h > 0.0001, bear: c().rate8h < 0 }}>
              Avg {fmtPct(c().rate8h, 4)}
            </span>
          )}
        </Show>
        <For each={data()?.venues ?? []}>
          {(v) => (
            <button
              class="of-chip"
              classList={{ off: hidden().has(v.id) || !v.ok }}
              onClick={() => toggleVenue(v.id)}
              title={v.ok ? `${v.label} (${v.intervalHours}h → 8h)` : `${v.label}: ${v.error ?? 'unavailable'}`}
            >
              <span class="of-dot" style={{ background: FUNDING_COLORS[v.id] ?? '#94a3b8' }} />
              {v.label}
              <Show when={v.latest}>{(l) => <span>{fmtPct(l().rate8h, 3)}</span>}</Show>
            </button>
          )}
        </For>
        <button class="of-close" aria-label="Close Funding pane" onClick={() => props.onClose()}>
          ✕
        </button>
      </div>
      <div
        ref={wrapEl}
        class="of-body compact"
        style={{ height: `${rz.h()}px` }}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const { padLeft, plotW } = geom();
          const x = e.clientX - rect.left - padLeft;
          if (x < 0 || x > plotW) return setHoverT(null);
          setHoverT(timeAtX(x, bounds().from, bounds().to, plotW));
        }}
        onPointerLeave={() => setHoverT(null)}
      >
        <canvas ref={canvasEl} class="of-canvas" />
        <Show when={(data()?.composite.length ?? 0) === 0}>
          <div class="of-empty">Loading multi-venue funding history for {props.coin}…</div>
        </Show>
        <Show when={hoveredComp()}>
          {(c) => (
            <div class="of-hover">
              <span>{formatClock(c().at)}</span>
              <span>8h Avg <b>{fmtPct(c().rate8h, 4)}</b> ({c().venues}v)</span>
              <Show when={c().premium8h !== undefined}>
                <span>HL Prem <b>{fmtPct(c().premium8h!, 4)}</b></span>
              </Show>
            </div>
          )}
        </Show>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- 6. Trade / Order Count Sub-Pane (Flowsurface catalog.trade-count)

function TradeCountPane(props: { coin: string; stepMs: number; range: SyncRange | null; onClose(): void }) {
  const [data, setData] = createSignal<SizeFlowSeriesResponse | null>(null);
  const [hoverIdx, setHoverIdx] = createSignal<number | null>(null);
  let wrapEl: HTMLDivElement | undefined;
  let canvasEl: HTMLCanvasElement | undefined;
  const { geom, themeTick } = useCanvasGeom(() => wrapEl, () => props.range);

  createEffect(() => {
    const c = props.coin;
    const step = props.stepMs;
    const r = props.range;
    if (!c) return;
    let alive = true;
    let ac: AbortController | null = null;
    const load = () => {
      ac?.abort();
      ac = new AbortController();
      void fetchSizeFlowSeries(c, step, r?.from, r?.to, ac.signal)
        .then((res) => alive && setData(res))
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
      ac?.abort();
    });
  });

  const bounds = createMemo(() => {
    const pts = data()?.points ?? [];
    if (props.range && props.range.to > props.range.from) return { from: props.range.from, to: props.range.to };
    if (pts.length >= 2) return { from: pts[0]!.t, to: pts[pts.length - 1]!.t + props.stepMs };
    const now = Date.now();
    return { from: now - 6 * 3_600_000, to: now };
  });

  const anom = createMemo(() => computeAnomalies((data()?.points ?? []).map((p) => p.orders), 72, 2.0));

  createEffect(() => {
    themeTick();
    const canvas = canvasEl;
    if (!canvas) return;
    const { width, height, padLeft, plotW } = geom();
    if (width <= 0 || height <= 0) return;
    const ctx = prepCanvas(canvas, width, height);
    if (!ctx) return;
    const pal = readSubpanePalette(canvas);
    const pts = data()?.points ?? [];
    const { from, to } = bounds();
    const visible = pts.filter((p) => p.t >= from - props.stepMs && p.t <= to + props.stepMs);
    if (visible.length === 0) return;

    const maxOrd = Math.max(...visible.map((p) => p.orders), 10) * 1.1;
    const barW = Math.max(2, Math.min(12, (plotW / Math.max(visible.length, 20)) * 0.72));
    const a = anom();

    ctx.strokeStyle = pal.border;
    ctx.beginPath();
    ctx.moveTo(padLeft + plotW + 0.5, 0);
    ctx.lineTo(padLeft + plotW + 0.5, height);
    ctx.stroke();

    for (let i = 0; i < pts.length; i++) {
      const p = pts[i]!;
      if (p.t < from - props.stepMs || p.t > to + props.stepMs) continue;
      const x = padLeft + projectTimeX(p.t, from, to, plotW);
      const h = (p.orders / maxOrd) * (height - 12);
      const isAnom = a.flag[i] === 1;
      ctx.fillStyle = isAnom ? pal.warn : p.buyUsd >= p.sellUsd ? pal.bull : pal.bear;
      ctx.globalAlpha = isAnom ? 0.95 : 0.52;
      ctx.fillRect(x - barW / 2, height - 4 - h, barW, h);
    }
    ctx.globalAlpha = 1;

    ctx.fillStyle = pal.dim;
    ctx.font = `10px ${pal.font}`;
    ctx.fillText(String(Math.round(maxOrd)), padLeft + plotW + 5, 11);
    ctx.fillText('0', padLeft + plotW + 5, height - 8);
  });

  const hovered = () => {
    const i = hoverIdx();
    const pts = data()?.points;
    if (i === null || !pts || !pts[i]) return null;
    const sig = anom().sigma[i];
    return { p: pts[i]!, sigma: Number.isFinite(sig) ? sig : null };
  };

  const rz = usePaneHeight('trades', 74);

  return (
    <div class="of-pane">
      <div class="of-resize" classList={{ active: rz.dragging() }} data-tip="Drag to resize · double-click to reset" onPointerDown={rz.onPointerDown} onDblClick={rz.onDblClick} />
      <div class="of-head">
        <span class="of-title">Order / Trade Count · {props.coin}</span>
        <Show when={data()?.points.at(-1)}>
          {(l) => <span class="of-pill">{l().orders.toLocaleString()} orders</span>}
        </Show>
        <button class="of-close" aria-label="Close Trade Count pane" onClick={() => props.onClose()}>
          ✕
        </button>
      </div>
      <div
        ref={wrapEl}
        class="of-body compact"
        style={{ height: `${rz.h()}px` }}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const { padLeft, plotW } = geom();
          const x = e.clientX - rect.left - padLeft;
          const pts = data()?.points ?? [];
          if (x < 0 || x > plotW || pts.length === 0) return setHoverIdx(null);
          setHoverIdx(nearestByTime(pts, (p) => p.t, timeAtX(x, bounds().from, bounds().to, plotW)));
        }}
        onPointerLeave={() => setHoverIdx(null)}
      >
        <canvas ref={canvasEl} class="of-canvas" />
        <Show when={(data()?.points.length ?? 0) === 0}>
          <div class="of-empty">Counting market orders for {props.coin}…</div>
        </Show>
        <Show when={hovered()}>
          {(h) => (
            <div class="of-hover">
              <span>{formatClock(h().p.t)}</span>
              <span>Orders <b>{h().p.orders.toLocaleString()}</b></span>
              <Show when={h().sigma !== null && h().sigma! >= 2}>
                <span class="warn">★ {h().sigma!.toFixed(1)}σ</span>
              </Show>
            </div>
          )}
        </Show>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- 7. Bar Analysis Table Sub-Pane (Flowsurface core.bar-analysis)

function BarAnalysisPane(props: { coin: string; stepMs: number; range: SyncRange | null; onClose(): void }) {
  const [data, setData] = createSignal<SizeFlowSeriesResponse | null>(null);
  let wrapEl: HTMLDivElement | undefined;
  let canvasEl: HTMLCanvasElement | undefined;
  const { geom, themeTick } = useCanvasGeom(() => wrapEl, () => props.range);

  createEffect(() => {
    const c = props.coin;
    const step = props.stepMs;
    const r = props.range;
    if (!c) return;
    let alive = true;
    let ac: AbortController | null = null;
    const load = () => {
      ac?.abort();
      ac = new AbortController();
      void fetchSizeFlowSeries(c, step, r?.from, r?.to, ac.signal)
        .then((res) => alive && setData(res))
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
      ac?.abort();
    });
  });

  const bounds = createMemo(() => {
    const pts = data()?.points ?? [];
    if (props.range && props.range.to > props.range.from) return { from: props.range.from, to: props.range.to };
    if (pts.length >= 2) return { from: pts[0]!.t, to: pts[pts.length - 1]!.t + props.stepMs };
    const now = Date.now();
    return { from: now - 3 * 3_600_000, to: now };
  });

  createEffect(() => {
    themeTick();
    const canvas = canvasEl;
    if (!canvas) return;
    const { width, height, padLeft, plotW } = geom();
    if (width <= 0 || height <= 0) return;
    const ctx = prepCanvas(canvas, width, height);
    if (!ctx) return;
    const pal = readSubpanePalette(canvas);
    const pts = data()?.points ?? [];
    const { from, to } = bounds();
    const visible = pts.filter((p) => p.t >= from - props.stepMs && p.t <= to + props.stepMs);

    const rows = ['Buy', 'Sell', 'Total', 'Delta', 'Delta %'] as const;
    const rowH = height / rows.length;
    ctx.strokeStyle = pal.border;
    ctx.lineWidth = 1;
    for (let r = 1; r < rows.length; r++) {
      const y = Math.round(r * rowH) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padLeft, y);
      ctx.lineTo(width, y);
      ctx.stroke();
    }
    ctx.beginPath();
    ctx.moveTo(padLeft + plotW + 0.5, 0);
    ctx.lineTo(padLeft + plotW + 0.5, height);
    ctx.stroke();

    ctx.font = `10px ${pal.font}`;
    ctx.textBaseline = 'middle';
    ctx.textAlign = 'left';
    ctx.fillStyle = pal.muted;
    rows.forEach((label, r) => ctx.fillText(label, padLeft + plotW + 5, r * rowH + rowH / 2));

    if (visible.length === 0) return;
    const minGapPx = 42;
    let lastDrawnX = -999;
    let maxTot = 1;
    for (const p of visible) maxTot = Math.max(maxTot, p.buyUsd + p.sellUsd);

    ctx.textAlign = 'center';
    for (const p of visible) {
      const x = padLeft + projectTimeX(p.t, from, to, plotW);
      if (x < padLeft + 16 || x > padLeft + plotW - 16) continue;
      if (x - lastDrawnX < minGapPx) continue;
      lastDrawnX = x;

      const total = p.buyUsd + p.sellUsd;
      const delta = p.buyUsd - p.sellUsd;
      const deltaPct = total > 0 ? (delta / total) * 100 : 0;
      const cellW = Math.min(40, Math.max(24, plotW / Math.max(visible.length, 8)));

      // Soft heat tint behind Delta row.
      ctx.fillStyle = delta >= 0 ? pal.bull : pal.bear;
      ctx.globalAlpha = Math.min(0.28, 0.06 + (Math.abs(delta) / maxTot) * 0.25);
      ctx.fillRect(x - cellW / 2, 3 * rowH + 1, cellW, rowH - 2);
      ctx.globalAlpha = 1;

      ctx.fillStyle = pal.bull;
      ctx.fillText(formatTurnover(p.buyUsd), x, 0 * rowH + rowH / 2);
      ctx.fillStyle = pal.bear;
      ctx.fillText(formatTurnover(p.sellUsd), x, 1 * rowH + rowH / 2);
      ctx.fillStyle = pal.text;
      ctx.fillText(formatTurnover(total), x, 2 * rowH + rowH / 2);
      ctx.fillStyle = delta >= 0 ? pal.bull : pal.bear;
      ctx.fillText(`${delta >= 0 ? '+' : '-'}${formatTurnover(Math.abs(delta))}`, x, 3 * rowH + rowH / 2);
      ctx.fillText(`${deltaPct >= 0 ? '+' : ''}${deltaPct.toFixed(0)}%`, x, 4 * rowH + rowH / 2);
    }
  });

  const rz = usePaneHeight('bar-table', 96, 72, 320);

  return (
    <div class="of-pane">
      <div class="of-resize" classList={{ active: rz.dragging() }} data-tip="Drag to resize · double-click to reset" onPointerDown={rz.onPointerDown} onDblClick={rz.onDblClick} />
      <div class="of-head">
        <span class="of-title">Bar Analysis · {props.coin}</span>
        <span class="of-meta">Buy / Sell / Total / Delta / Delta%</span>
        <button class="of-close" aria-label="Close Bar Analysis pane" onClick={() => props.onClose()}>
          ✕
        </button>
      </div>
      <div ref={wrapEl} class="of-body table" style={{ height: `${rz.h()}px` }}>
        <canvas ref={canvasEl} class="of-canvas" />
        <Show when={(data()?.points.length ?? 0) === 0}>
          <div class="of-empty">Recording per-bar flow statistics for {props.coin}…</div>
        </Show>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- Unified Lazy Dock

export default function OrderflowDock(props: OrderflowDockProps) {
  const coin = createMemo(() => coinFromMarket(props.market) ?? 'BTC');
  const stepMs = createMemo(() => stepForTimeframe(props.timeframe));
  const has = (id: OrderflowPaneId) => props.panes.includes(id);

  return (
    <div class="of-dock">
      <Show when={has('nlns')}>
        <NlNsPane coin={coin()} stepMs={stepMs()} range={props.range} onClose={() => props.onClose('nlns')} />
      </Show>
      <Show when={has('depth')}>
        <DepthLtPane coin={coin()} stepMs={stepMs()} range={props.range} onClose={() => props.onClose('depth')} />
      </Show>
      <Show when={has('spread')}>
        <SpreadPane coin={coin()} stepMs={stepMs()} range={props.range} onClose={() => props.onClose('spread')} />
      </Show>
      <Show when={has('sizeflow')}>
        <SizeFlowPane coin={coin()} stepMs={stepMs()} range={props.range} onClose={() => props.onClose('sizeflow')} />
      </Show>
      <Show when={has('funding')}>
        <FundingPane coin={coin()} range={props.range} onClose={() => props.onClose('funding')} />
      </Show>
      <Show when={has('tradecount')}>
        <TradeCountPane coin={coin()} stepMs={stepMs()} range={props.range} onClose={() => props.onClose('tradecount')} />
      </Show>
      <Show when={has('baranalysis')}>
        <BarAnalysisPane coin={coin()} stepMs={stepMs()} range={props.range} onClose={() => props.onClose('baranalysis')} />
      </Show>
    </div>
  );
}
