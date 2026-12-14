/// <reference lib="deno.ns" />
import { assertEquals } from 'jsr:@std/assert@1';
import {
  clampPaneHeight,
  dragPaneHeight,
  formatRatio,
  formatSignedPct,
  parseStoredPaneHeight,
} from './pane-sizing.ts';

Deno.test('clampPaneHeight and parseStoredPaneHeight enforce bounds and fallback defaults', () => {
  assertEquals(clampPaneHeight(20, 56, 420), 56);
  assertEquals(clampPaneHeight(500, 56, 420), 420);
  assertEquals(clampPaneHeight(120.6, 56, 420), 121);
  assertEquals(parseStoredPaneHeight('180', 92, 64, 380), 180);
  assertEquals(parseStoredPaneHeight('10', 92, 64, 380), 92);
  assertEquals(parseStoredPaneHeight('bad', 92, 64, 380), 92);
  assertEquals(parseStoredPaneHeight(null, 92, 64, 380), 92);
});

Deno.test('dragPaneHeight grows height when dragging handle upward and clamps cleanly', () => {
  assertEquals(dragPaneHeight(100, 400, 350, 56, 420), 150);
  assertEquals(dragPaneHeight(100, 400, 480, 56, 420), 56);
  assertEquals(dragPaneHeight(400, 400, 300, 56, 420), 420);
});

Deno.test('formatRatio and formatSignedPct handle normal and edge numeric values', () => {
  assertEquals(formatRatio(Number.NaN), '—');
  assertEquals(formatRatio(1.426), '1.43');
  assertEquals(formatRatio(12.34), '12.3');
  assertEquals(formatSignedPct(0.00125, 3), '+0.125%');
  assertEquals(formatSignedPct(-0.004, 2), '-0.40%');
});
