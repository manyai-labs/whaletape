/// <reference lib="deno.ns" />
import { assert, assertEquals } from 'jsr:@std/assert@1';
import {
  buildBacktestOverlay,
  buildWalletProfileOverlay,
  filterWalletOverlayForCoin,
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

Deno.test('wallet profile overlay builds canonical entry and liquidation levels sorted by notional', () => {
  const ov = buildWalletProfileOverlay('0x1234567890abcdef1234567890abcdef12345678', 'Alpha', [
    { coin: 'kPEPE', side: 'long', entryPx: 0.012, liquidationPx: 0.008, notionalUsd: 300_000 },
    { coin: 'BTC', side: 'short', entryPx: 98_000, liquidationPx: null, notionalUsd: 2_000_000 },
  ]);
  assertEquals(ov.focusCoin, 'BTC');
  assertEquals(ov.levels.length, 3);
  assertEquals(ov.levels[0]!.coin, 'BTC');
  assertEquals(ov.levels[0]!.kind, 'entry');
  assertEquals(ov.levels[1]!.coin, '1000PEPE');
  assertEquals(ov.levels[2]!.kind, 'liq');

  const pepeOnly = filterWalletOverlayForCoin(ov, 'kPEPE');
  assert(pepeOnly !== null);
  assertEquals(pepeOnly.levels.length, 2);
  assertEquals(pepeOnly.hasAnyOnCoin, true);

  const ethOnly = filterWalletOverlayForCoin(ov, 'ETH');
  assert(ethOnly !== null);
  assertEquals(ethOnly.levels.length, 0);
  assertEquals(ethOnly.hasAnyOnCoin, false);
});

Deno.test('backtest overlay picks most-traded coin, computes span, and projects visible coordinates', () => {
  const trades: WalletCopyTrade[] = [
    sampleTrade(1, 'ETH', 1_000, 2_000, 3_000, 3_150, 250),
    sampleTrade(2, 'BTC', 2_000, 4_000, 95_000, 97_000, 400),
    sampleTrade(3, 'BTC', 5_000, 8_000, 97_000, 96_000, -200),
  ];
  const ov = buildBacktestOverlay('Smart Basket', trades);
  assertEquals(ov.focusCoin, 'BTC');
  assertEquals(ov.focusSpan, [2_000, 8_000]);

  const btc = filterWalletOverlayForCoin(ov, 'BTC')!;
  assertEquals(btc.trades.length, 2);

  // Visible window [1000..6000] covers trade #2 fully and trade #3 partially (entry visible, exit off-right)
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
  assertEquals(projected[0]!.entryVisible, true);
  assertEquals(projected[0]!.exitVisible, true);
  assertEquals(Math.round(projected[0]!.x1), 100);
  assertEquals(Math.round(projected[0]!.x2), 300);
  assertEquals(projected[1]!.entryVisible, true);
  assertEquals(projected[1]!.exitVisible, false);
});
