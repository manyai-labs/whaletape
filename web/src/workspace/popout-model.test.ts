/// <reference lib="deno.ns" />
import { assertEquals } from 'jsr:@std/assert@1';
import { bareChart } from './model.ts';
import { parseLink, popoutTitle, resolvePopoutPanel } from './popout-model.ts';

Deno.test('parseLink accepts valid link colors and rejects invalid ones', () => {
  assertEquals(parseLink('blue'), 'blue');
  assertEquals(parseLink('yellow'), 'yellow');
  assertEquals(parseLink(''), null);
  assertEquals(parseLink('magenta'), null);
  assertEquals(parseLink(null), null);
});

Deno.test('resolvePopoutPanel clones source chart panel and applies query overrides', () => {
  const src = { ...bareChart({ market: 'bybit-perp:BTCUSDT', timeframe: '15m' }), id: 'c1', link: 'blue' as const };
  const resolved = resolvePopoutPanel('?popout=c1&market=binance-perp:ETHUSDT&tf=1h&link=yellow', { c1: src });
  assertEquals(resolved.link, 'yellow');
  assertEquals(resolved.panel.id, 'popout-chart');
  assertEquals(resolved.panel.link, null);
  assertEquals(resolved.panel.market, 'binance-perp:ETHUSDT');
  assertEquals(resolved.panel.timeframe, '1h');
  assertEquals(src.market, 'bybit-perp:BTCUSDT', 'source panel is not mutated');
});

Deno.test('resolvePopoutPanel falls back to bareChart when source panel is absent', () => {
  const resolved = resolvePopoutPanel('?popout=missing&market=bybit-perp:SOLUSDT&tf=5m', {});
  assertEquals(resolved.link, null);
  assertEquals(resolved.panel.id, 'popout-chart');
  assertEquals(resolved.panel.market, 'bybit-perp:SOLUSDT');
  assertEquals(resolved.panel.timeframe, '5m');
});

Deno.test('popoutTitle uses WhaleTape branding', () => {
  assertEquals(popoutTitle('bybit-perp:BTCUSDT', '15m'), 'BTCUSDT 15m — WhaleTape');
  assertEquals(popoutTitle('binance-spot:ETHUSDT', '4h'), 'ETHUSDT 4h — WhaleTape');
});
