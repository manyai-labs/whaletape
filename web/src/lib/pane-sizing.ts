/** Pure pane-sizing and numeric label helpers shared by OrderflowDock and LongShortPane. */

export function clampPaneHeight(height: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, Math.round(height)));
}

export function parseStoredPaneHeight(raw: string | null, def: number, min: number, max: number): number {
  if (raw == null || raw.trim() === '') return def;
  const n = Number(raw);
  return Number.isFinite(n) && n >= min && n <= max ? n : def;
}

export function dragPaneHeight(startH: number, startY: number, currentY: number, min: number, max: number): number {
  return clampPaneHeight(startH + (startY - currentY), min, max);
}

export function formatRatio(r: number): string {
  if (!Number.isFinite(r)) return '—';
  return r >= 10 ? r.toFixed(1) : r.toFixed(2);
}

export function formatSignedPct(v: number, digits = 3): string {
  return `${v >= 0 ? '+' : ''}${(v * 100).toFixed(digits)}%`;
}
