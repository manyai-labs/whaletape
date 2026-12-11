/**
 * Standalone pop-out chart window (`/?popout=...`), synced with the main
 * workspace across monitors via BroadcastChannel when linked to a color group.
 */
import { createEffect, onCleanup } from 'solid-js';
import type { ChartPanel } from '../panels/ChartPanel';
import { symbolOf } from '../lib/markets';
import { tfLabel } from '../lib/timeframes';
import { bareChart, LINK_COLORS, type ChartPanelState, type LinkColor } from './model';
import { detached, doc, focusPanel, holdDetached, setPanelMarket, setPanelTimeframe } from './store';

const POPOUT_ID = 'popout-chart';

function parseLink(raw: string | null): LinkColor | null {
  return raw && (LINK_COLORS as readonly string[]).includes(raw) ? (raw as LinkColor) : null;
}

function initialPanel(): { panel: ChartPanelState; link: LinkColor | null } {
  const sp = new URLSearchParams(location.search);
  const srcId = sp.get('popout') ?? '';
  const market = sp.get('market') || undefined;
  const timeframe = sp.get('tf') || undefined;
  const link = parseLink(sp.get('link'));
  const src = doc.panels[srcId];
  const base: ChartPanelState =
    src?.type === 'chart'
      ? {
          ...structuredClone(src),
          id: POPOUT_ID,
          link: null,
          market: market ?? src.market,
          timeframe: timeframe ?? src.timeframe,
        }
      : { ...bareChart({ market, timeframe }), id: POPOUT_ID, link: null };
  return { panel: base, link };
}

export function PopoutChart(props: { chart: typeof ChartPanel }) {
  const { panel: seed, link } = initialPanel();
  holdDetached(seed);
  focusPanel(POPOUT_ID);
  const panel = () => detached[POPOUT_ID] ?? seed;

  createEffect(() => {
    const p = panel();
    document.title = `${symbolOf(p.market)} ${tfLabel(p.timeframe)} — Tradoor`;
  });

  // Two-way link-group sync with main workspace window (same origin).
  if (link && typeof BroadcastChannel !== 'undefined') {
    const ch = new BroadcastChannel('tradoor-popout');
    let suppress = false;
    ch.onmessage = (e: MessageEvent<{ link?: string; market?: string; timeframe?: string }>) => {
      const m = e.data;
      if (!m || m.link !== link) return;
      suppress = true;
      try {
        if (m.market && m.market !== panel().market) setPanelMarket(POPOUT_ID, m.market);
        if (m.timeframe && m.timeframe !== panel().timeframe) setPanelTimeframe(POPOUT_ID, m.timeframe);
      } finally {
        suppress = false;
      }
    };
    let lastM = seed.market;
    let lastTf = seed.timeframe;
    createEffect(() => {
      const p = panel();
      if (p.market !== lastM) {
        lastM = p.market;
        if (!suppress) ch.postMessage({ link, market: p.market });
      }
      if (p.timeframe !== lastTf) {
        lastTf = p.timeframe;
        if (!suppress) ch.postMessage({ link, timeframe: p.timeframe });
      }
    });
    onCleanup(() => ch.close());
  }

  return (
    <div class="popout-chart">
      <props.chart panel={panel()} />
    </div>
  );
}
