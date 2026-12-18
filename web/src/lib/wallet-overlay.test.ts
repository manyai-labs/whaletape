/// <reference lib="deno.ns" />
import { assert, assertEquals } from 'jsr:@std/assert@1';
import {
  buildBacktestOverlay,
  buildWalletProfileOverlay,
  filterWalletOverlayForCoin,
  layoutPinnedLevels,
  overlayCoinFromMarket,
  projectOverlayTrades,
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
