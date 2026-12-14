/** Pure helpers for standalone pop-out chart windows (`/?popout=...`). */
import { symbolOf } from '../lib/markets.ts';
import { tfLabel } from '../lib/timeframes.ts';
import { bareChart, LINK_COLORS, type ChartPanelState, type LinkColor, type Panel } from './model.ts';

export const POPOUT_ID = 'popout-chart';

export function parseLink(raw: string | null): LinkColor | null {
  return raw && (LINK_COLORS as readonly string[]).includes(raw) ? (raw as LinkColor) : null;
}

export function resolvePopoutPanel(
  search: string,
  panels: Readonly<Record<string, Panel | undefined>>,
): { panel: ChartPanelState; link: LinkColor | null } {
  const sp = new URLSearchParams(search);
  const srcId = sp.get('popout') ?? '';
  const market = sp.get('market') || undefined;
  const timeframe = sp.get('tf') || undefined;
  const link = parseLink(sp.get('link'));
  const src = panels[srcId];
  const panel: ChartPanelState =
    src?.type === 'chart'
      ? {
          ...structuredClone(src),
          id: POPOUT_ID,
          link: null,
          market: market ?? src.market,
          timeframe: timeframe ?? src.timeframe,
        }
      : { ...bareChart({ market, timeframe }), id: POPOUT_ID, link: null };
  return { panel, link };
}

export function popoutTitle(market: string, timeframe: string): string {
  return `${symbolOf(market)} ${tfLabel(timeframe)} — WhaleTape`;
}
