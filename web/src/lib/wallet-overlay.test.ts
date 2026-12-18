/// <reference lib="deno.ns" />
import { assert, assertEquals } from 'jsr:@std/assert@1';
import {
  buildBacktestOverlay,
  buildShadowEquityCurve,
  buildShadowTradesOverlay,
  buildWalletProfileOverlay,
  filterWalletOverlayForCoin,
  layoutPinnedLevels,
  overlayCoinFromMarket,
  projectOverlayTrades,
  shadowTradesToCsv,
} from './wallet-overlay-logic.ts';
import type { WalletCopyTrade } from './whale-intel-types.ts';

function sampleTrade(id: number, coin: string, entryTime: number, exitTime: number, entryPx: number, exitPx: number, netPnlUsd: number): WalletCopyTrade {
  return {
    id,
    coin,
    side: 'long',
    entryTime,
    exitTime,
    entryPx,
    exitPx,
    notionalUsd: 5_000,
    grossPnlUsd: netPnlUsd + 5,
    feesUsd: 3,
    slippageUsd: 2,
    netPnlUsd,
    returnPct: (netPnlUsd / 2_500) * 100,
    exitReason: 'signal_close',
    sourceWallet: '0x1111111111111111111111111111111111111111',
  };
}

Deno.test('1000x coins (kPEPE/1000PEPE/PEPE1000) match 1000x perp charts and do not mis-plot on 1x PEPE spot', () => {
  assertEquals(overlayCoinFromMarket('binance-perp:1000PEPEUSDT'), '1000PEPE');
  assertEquals(overlayCoinFromMarket('hyperliquid-perp:kPEPEUSD'), '1000PEPE');
  assertEquals(overlayCoinFromMarket('bybit-perp:PEPE1000USDT'), '1000PEPE');
  assertEquals(overlayCoinFromMarket('binance-spot:PEPEUSDT'), 'PEPE');

  const ov = buildWalletProfileOverlay(
    '0x1234567890abcdef1234567890abcdef12345678',
    'HL Whale Alpha',
    [
      { coin: 'kPEPE', side: 'long', entryPx: 0.012, liquidationPx: 0.008, notionalUsd: 300_000 },
      { coin: 'BTC', side: 'short', entryPx: 98_000, liquidationPx: null, notionalUsd: 2_000_000 },
    ],
    'kPEPE',
  );
  assertEquals(ov.title, 'Alpha');
  assertEquals(ov.focusCoin, '1000PEPE');
  assertEquals(ov.levels.length, 3);

  const on1000Perp = filterWalletOverlayForCoin(ov, 'binance-perp:1000PEPEUSDT')!;
  assertEquals(on1000Perp.levels.length, 2);
  assertEquals(on1000Perp.hasAnyOnCoin, true);

  const onSpotPepe = filterWalletOverlayForCoin(ov, 'binance-spot:PEPEUSDT')!;
  assertEquals(onSpotPepe.levels.length, 0);
  assertEquals(onSpotPepe.hasAnyOnCoin, false);
});

Deno.test('backtest overlay rejects NaN/Infinity, clips off-screen zoomed lines, and de-collides pinned badges', () => {
  const trades: WalletCopyTrade[] = [
    sampleTrade(1, 'ETH', 1_000, 2_000, 3_000, 3_150, 250),
    sampleTrade(2, 'BTC', 2_000, 4_000, 95_000, 97_000, 400),
    sampleTrade(3, 'BTC', 5_000, 1_000_000, 97_000, 96_000, -200),
    sampleTrade(4, 'BTC', Number.NaN, 8_000, 97_000, 96_000, 0),
    sampleTrade(5, 'BTC', 2_000, 4_000, Number.POSITIVE_INFINITY, 96_000, 0),
  ];
  const ov = buildBacktestOverlay('Smart Basket', trades);
  assertEquals(ov.focusCoin, 'BTC');
  assertEquals(ov.trades.length, 3);

  const btc = filterWalletOverlayForCoin(ov, 'binance-perp:BTCUSDT')!;
  assertEquals(btc.trades.length, 2);

  // Zoomed window [1000..6000]: trade #3 exits way off-screen at t=1_000_000, so `line.x2` must be clipped to <= 516!
  const projected = projectOverlayTrades(
    btc.trades,
    1_000,
    6_000,
    500,
    200,
    10,
    (px) => 210 - (px - 94_000) / 25,
  );
  assertEquals(projected.length, 2);
  assert(projected[1]!.line !== null);
  assert(projected[1]!.line!.x2 <= 516.01, `expected clipped x2 <= 516, got ${projected[1]!.line!.x2}`);

  // NaN dimensions return empty cleanly
  assertEquals(projectOverlayTrades(btc.trades, 1_000, 6_000, Number.NaN, 200, 10, () => 50).length, 0);

  // De-collision keeps tightly spaced levels >= 18px apart and clamped inside [2, ph - 18]
  const lvls = layoutPinnedLevels(
    [
      { level: { coin: 'BTC', side: 'long', kind: 'entry', price: 95_000, notionalUsd: 1e6, trader: 'A', label: 'A L E' }, y: 195 },
      { level: { coin: 'BTC', side: 'long', kind: 'liq', price: 94_900, notionalUsd: 1e6, trader: 'A', label: 'A LIQ' }, y: 196 },
    ],
    200,
    18,
  );
  assertEquals(lvls.length, 2);
  assert(lvls[1]!.labelY <= 182, `bottom badge must clamp <= 182, got ${lvls[1]!.labelY}`);
  assert(lvls[1]!.labelY - lvls[0]!.labelY >= 18, 'badges must not vertically overlap');
});

Deno.test('shadow equity curve, chart overlay, and CSV export track live attribution cleanly', () => {
  const trades = [
    {
      id: 1,
      strategyId: 7,
      coin: 'BTC',
      side: 'long' as const,
      status: 'closed' as const,
      openedAt: 1_700_000_000_000,
      closedAt: 1_700_003_600_000,
      entryPx: 90_000,
      exitPx: 94_500,
      notionalUsd: 2_000,
      marginUsd: 1_000,
      feesUsd: 1.8,
      slippageUsd: 1.0,
      netPnlUsd: 400,
      returnPct: 4.0,
      rMultiple: 2.0,
      exitReason: 'take_profit',
      sourceWallets: ['0x1111111111111111111111111111111111111111'],
      liveSubmitted: true,
      liveNotionalUsd: 75,
      liveQty: '0.001',
      liveStopOrderId: 'st-99',
    },
    {
      id: 2,
      strategyId: 7,
      coin: 'BTC',
      side: 'short' as const,
      status: 'closed' as const,
      openedAt: 1_700_007_200_000,
      closedAt: 1_700_010_800_000,
      entryPx: 94_000,
      exitPx: 95_000,
      notionalUsd: 2_000,
      marginUsd: 1_000,
      feesUsd: 1.8,
      slippageUsd: 1.0,
      netPnlUsd: -520,
      returnPct: -5.2,
      rMultiple: -1.0,
      exitReason: 'stop_loss',
      sourceWallets: ['0x1111111111111111111111111111111111111111'],
      liveSubmitted: false,
      liveNotionalUsd: 0,
    },
    {
      id: 3,
      strategyId: 7,
      coin: 'ETH',
      side: 'long' as const,
      status: 'open' as const,
      openedAt: 1_700_014_400_000,
      closedAt: null,
      entryPx: 3_200,
      exitPx: null,
      notionalUsd: 2_000,
      marginUsd: 1_000,
      feesUsd: 0.9,
      slippageUsd: 0.5,
      netPnlUsd: 0,
      returnPct: 0,
      rMultiple: null,
      exitReason: null,
      sourceWallets: ['0x1111111111111111111111111111111111111111'],
      liveSubmitted: true,
      liveNotionalUsd: 60,
    },
  ];

  const eq = buildShadowEquityCurve(10_000, 1_699_990_000_000, 9_980, trades, 1_700_020_000_000);
  assertEquals(eq.points.length, 4);
  assertEquals(eq.peakEquity, 10_400);
  assert(Math.abs(eq.maxDrawdownPct - 5.0) < 0.01, `expected 5% DD, got ${eq.maxDrawdownPct}`);
  assertEquals(eq.liveCount, 2);
  assertEquals(eq.liveNotionalSum, 135);

  const ov = buildShadowTradesOverlay('Top 5', trades, 'sh:7');
  assertEquals(ov.id, 'sh:7');
  assertEquals(ov.focusCoin, 'BTC');
  assertEquals(ov.trades.length, 2);
  assertEquals(ov.levels.length, 1);
  assertEquals(ov.levels[0]!.coin, 'ETH');

  const csv = shadowTradesToCsv(trades);
  assert(csv.includes('live_submitted,live_notional_usd,live_stop_order_id'));
  assert(csv.includes('true,75.00,st-99'));
  assert(csv.endsWith('\n'));

  // Anchored curve when >500 trades were truncated (realizedPnlUsd = +1500 vs visible closed sum -120)
  const anchored = buildShadowEquityCurve(10_000, Number.NaN, 11_500, trades, 1_700_020_000_000, 1_500);
  assertEquals(anchored.points[0]!.equity, 11_620);
  assertEquals(anchored.points[anchored.points.length - 1]!.equity, 11_500);
  assert(anchored.points.every((p) => Number.isFinite(p.t) && Number.isFinite(p.equity)));

  // CSV formula neutralization (leading space, pipe, tab, non-finite timestamp/number)
  const hostileCsv = shadowTradesToCsv([
    {
      ...trades[0]!,
      coin: ' =HYPERLINK("http://evil")',
      openedAt: Number.NaN,
      closedAt: Number.POSITIVE_INFINITY,
      exitPx: Number.NaN,
      exitReason: '|cmd',
      liveStopOrderId: '\t+1+1',
    },
  ]);
  assert(hostileCsv.includes(`"' =HYPERLINK(""http://evil"")"`), `expected sanitized coin in ${hostileCsv}`);
  assert(hostileCsv.includes("'|cmd"));
  assert(hostileCsv.includes(`"'\t+1+1"`));
});
