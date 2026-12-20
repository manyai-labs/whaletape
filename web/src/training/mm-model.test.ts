/// <reference lib="deno.ns" />
import { assertEquals } from 'jsr:@std/assert@1';
import { bp, bpTone, linePoints, riskBadge, STRATEGY_LABEL, volFmt, windowLabel } from './mm-model.ts';

Deno.test('mm strategy metadata includes all four strategies including glft', () => {
  assertEquals(Object.keys(STRATEGY_LABEL), ['fixed', 'stoikov', 'flow', 'glft']);
});

Deno.test('mm formatting helpers format bps, tones, volumes and window labels', () => {
  assertEquals(bp(null), '—');
  assertEquals(bp(Number.NaN), '—');
  assertEquals(bp(1.26), '+1.3');
  assertEquals(bp(-0.44), '-0.4');
  assertEquals(bpTone(null), 'dim');
  assertEquals(bpTone(0.2), 'bull');
  assertEquals(bpTone(-0.2), 'bear');
  assertEquals(bpTone(0.01), '');
  assertEquals(volFmt(1_250_000), '$1.25M');
  assertEquals(volFmt(42_500), '$42.5k');
  assertEquals(volFmt(512), '$512');
  assertEquals(windowLabel(168), '7d');
  assertEquals(windowLabel(24), '24h');
});

Deno.test('riskBadge prioritizes escalated risk states over warming/off', () => {
  assertEquals(riskBadge('hwm_killed', true, true, false), { label: 'HWM KILLED', cls: 'bear' });
  assertEquals(riskBadge('unwind_passive', false, false, true), { label: 'UNWIND PASSIVE', cls: 'warn' });
  assertEquals(riskBadge('normal', true, false, true), { label: 'STOPPED', cls: 'bear' });
  assertEquals(riskBadge('normal', false, true, true), { label: 'Warming', cls: 'warn' });
  assertEquals(riskBadge('normal', false, false, true), { label: 'Live', cls: 'bull' });
  assertEquals(riskBadge('normal', false, false, false), { label: 'Off', cls: 'warn' });
});

Deno.test('linePoints projects empty, single, and clamped multi-point inventory series', () => {
  assertEquals(linePoints([], 0, 100, 1000, 200, 44, 4), '');
  assertEquals(linePoints([[50, 0]], 0, 100, 1000, 200, 44, 4), '0,22.0 200,22.0');
  assertEquals(
    linePoints([[0, 2000], [50, 0], [100, -2000]], 0, 100, 1000, 200, 44, 4),
    '0.0,4.0 100.0,22.0 200.0,40.0',
  );
});
