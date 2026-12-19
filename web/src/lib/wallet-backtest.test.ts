/// <reference lib="deno.ns" />
import { assert, assertEquals } from 'jsr:@std/assert@1';
import {
  canonicalCoin,
  DEFAULT_WALLET_BT_CONFIG,
  evaluateLeadLagCopyability,
  evaluateWalkForwardExam,
  simulateWalletCopy,
  tradesToCsv,
} from './wallet-backtest.ts';
import type { CandleTuple, WalletBacktestConfig, WalletFill, WalletFillSeries } from './whale-intel-types.ts';

function fill(time: number, coin: string, side: 'buy' | 'sell', dir: string, px: number, sz: number, startPosition: number): WalletFill {
  const signed = side === 'buy' ? sz : -sz;
  const endRaw = startPosition + signed;
  return {
    time,
    coin,
    side,
    dir,
    px,
    sz,
    usd: px * sz,
    startPosition,
    endPosition: Math.abs(endRaw) < 1e-10 ? 0 : endRaw,
    closedPnl: 0,
    fee: 0,
  };
}

Deno.test('wallet backtest simulates mirror and inverse copy with fees and slippage', () => {
  const series: WalletFillSeries[] = [
    {
      wallet: '0x1111111111111111111111111111111111111111',
      label: 'Smart1',
      accountValue: 1_000_000,
      fills: [
        fill(10_000, 'BTC', 'buy', 'Open Long', 100_000, 1, 0),
        fill(20_000, 'BTC', 'sell', 'Close Long', 110_000, 1, 1),
      ],
    },
  ];
  const mirror = simulateWalletCopy(series, {}, {
    ...DEFAULT_WALLET_BT_CONFIG,
    initialCapital: 10_000,
    mode: 'mirror',
    sizing: 'fixed_usd',
    sizeValue: 10_000,
    leverage: 1,
    lagMs: 0,
    slippageBps: 10,
    feeBps: 5,
  });
  assertEquals(mirror.summary.totalTrades, 1);
  assertEquals(mirror.summary.winningTrades, 1);
  assertEquals(mirror.summary.longTrades, 1);
  assert(mirror.summary.netProfitUsd > 950 && mirror.summary.netProfitUsd < 985);
  assert(mirror.summary.totalFeesUsd > 9);
  assert(mirror.summary.totalSlippageUsd > 18);

  const inv = simulateWalletCopy(series, {}, {
    ...DEFAULT_WALLET_BT_CONFIG,
    initialCapital: 10_000,
    mode: 'inverse',
    sizing: 'fixed_usd',
    sizeValue: 10_000,
    leverage: 1,
    lagMs: 0,
    slippageBps: 10,
    feeBps: 5,
  });
  assertEquals(inv.summary.totalTrades, 1);
  assertEquals(inv.summary.shortTrades, 1);
  assertEquals(inv.summary.losingTrades, 1);
  assert(inv.summary.netProfitUsd < -1_000);
});

Deno.test('wallet backtest applies execution lag, stop-loss, take-profit, and liquidation floor', () => {
  const series: WalletFillSeries[] = [
    {
      wallet: '0x1111111111111111111111111111111111111111',
      accountValue: 500_000,
      fills: [
        fill(1_000_000, 'BTC', 'buy', 'Open Long', 100, 10, 0),
        fill(4_000_000, 'BTC', 'sell', 'Close Long', 105, 10, 10),
      ],
    },
  ];
  const candles: Record<string, CandleTuple[]> = {
    BTC: [
      [1_000_000, 100, 101, 99, 100.5],
      [1_300_000, 102, 103, 101, 102],
      [2_000_000, 102, 102.5, 95, 96],
      [3_000_000, 96, 120, 95.5, 118],
    ],
  };

  // Stop-loss hit on candle 3 (low=95 <= 96.9)
  const sl = simulateWalletCopy(series, candles, {
    ...DEFAULT_WALLET_BT_CONFIG,
    initialCapital: 10_000,
    sizing: 'fixed_pct',
    sizeValue: 50,
    leverage: 2,
    lagMs: 300_000,
    slippageBps: 0,
    feeBps: 0,
    stopLossPct: 5,
    takeProfitPct: 15,
  });
  assertEquals(sl.trades.length, 1);
  assert(Math.abs(sl.trades[0]!.entryPx - 102) < 1e-6);
  assertEquals(sl.trades[0]!.exitReason, 'stop_loss');
  assert(Math.abs(sl.trades[0]!.exitPx - 96.9) < 1e-6);

  // Take-profit hit on candle 4 when SL is disabled
  const tp = simulateWalletCopy(series, candles, {
    ...DEFAULT_WALLET_BT_CONFIG,
    initialCapital: 10_000,
    sizing: 'fixed_pct',
    sizeValue: 50,
    leverage: 1,
    lagMs: 300_000,
    slippageBps: 0,
    feeBps: 0,
    stopLossPct: null,
    takeProfitPct: 10,
  });
  assertEquals(tp.trades.length, 1);
  assertEquals(tp.trades[0]!.exitReason, 'take_profit');
  assert(Math.abs(tp.trades[0]!.exitPx - 112.2) < 1e-6);

  // Liquidation at 20x leverage (liq_px = 102 * (1 - 0.9/20) = 97.41; candle low 95 triggers liq)
  const liq = simulateWalletCopy(series, candles, {
    ...DEFAULT_WALLET_BT_CONFIG,
    initialCapital: 10_000,
    sizing: 'fixed_pct',
    sizeValue: 100,
    leverage: 20,
    lagMs: 300_000,
    slippageBps: 0,
    feeBps: 0,
    stopLossPct: null,
    takeProfitPct: null,
  });
  assertEquals(liq.trades[0]!.exitReason, 'liquidation');
  assert(liq.summary.finalEquity >= 0 && Number.isFinite(liq.summary.finalEquity));
});

Deno.test('wallet backtest handles multi-wallet consensus, proportional sizing, empty inputs, and CSV', () => {
  const empty = simulateWalletCopy([], {}, DEFAULT_WALLET_BT_CONFIG);
  assertEquals(empty.summary.totalTrades, 0);
  assertEquals(empty.summary.finalEquity, DEFAULT_WALLET_BT_CONFIG.initialCapital);
  assert(Number.isFinite(empty.summary.sharpe) && Number.isFinite(empty.summary.profitFactor));

  const series: WalletFillSeries[] = [
    {
      wallet: '0x1111111111111111111111111111111111111111',
      accountValue: 1_000_000,
      fills: [
        fill(1_000, 'SOL', 'buy', 'Open Long', 100, 1_000, 0),
        fill(3_000, 'SOL', 'sell', 'Close Long', 120, 1_000, 1_000),
      ],
    },
    {
      wallet: '0x2222222222222222222222222222222222222222',
      accountValue: 1_000_000,
      fills: [
        fill(2_000, 'SOL', 'buy', 'Open Long', 105, 1_000, 0),
        fill(4_000, 'SOL', 'sell', 'Close Long', 115, 1_000, 1_000),
      ],
    },
  ];
  const res = simulateWalletCopy(series, {}, {
    ...DEFAULT_WALLET_BT_CONFIG,
    initialCapital: 10_000,
    sizing: 'proportional',
    sizeValue: 1.0,
    leverage: 2,
    lagMs: 0,
    slippageBps: 0,
    feeBps: 0,
    minConsensus: 2,
  });
  assertEquals(res.trades.length, 1);
  assert(Math.abs(res.trades[0]!.entryPx - 105) < 1e-6);
  assert(Math.abs(res.trades[0]!.exitPx - 120) < 1e-6);
  assert(res.summary.netProfitUsd > 0);

  const csv = tradesToCsv(res.trades);
  assert(
    csv.startsWith(
      'id,coin,side,entryTime,exitTime,entryPx,exitPx,notionalUsd,grossPnlUsd,feesUsd,slippageUsd,fundingUsd,netPnlUsd,returnPct,exitReason,sourceWallet\n',
    ),
  );
  assert(csv.includes('SOL,long,'));
});

Deno.test('canonicalCoin preserves lowercase coins like kaito/kas while normalizing kPEPE and HIP-3 dex prefixes', () => {
  assertEquals(canonicalCoin('kPEPE'), '1000PEPE');
  assertEquals(canonicalCoin('xyz:kBONK'), '1000BONK');
  assertEquals(canonicalCoin('kaito'), 'KAITO');
  assertEquals(canonicalCoin('kas'), 'KAS');
  assertEquals(canonicalCoin('kava'), 'KAVA');
  assertEquals(canonicalCoin('flx:BTC'), 'BTC');
});

Deno.test('wallet backtest reserves concurrent margin, handles low equity fixed_usd, and neutralizes CSV formulas', () => {
  const series: WalletFillSeries[] = [
    {
      wallet: '0x1111111111111111111111111111111111111111',
      accountValue: 100_000,
      fills: [
        fill(1_000, 'BTC', 'buy', 'Open Long', 100, 1, 0),
        fill(1_500, 'ETH', 'buy', 'Open Long', 100, 1, 0),
        fill(2_000, 'BTC', 'sell', 'Close Long', 110, 1, 1),
        fill(2_500, 'ETH', 'sell', 'Close Long', 110, 1, 1),
      ],
    },
  ];
  const conc = simulateWalletCopy(series, {}, {
    ...DEFAULT_WALLET_BT_CONFIG,
    initialCapital: 10_000,
    sizing: 'fixed_pct',
    sizeValue: 100,
    leverage: 1,
    slippageBps: 0,
    feeBps: 0,
  });
  assertEquals(conc.trades.length, 1);

  const csv = tradesToCsv([
    {
      id: 1,
      coin: '=CMD|calc',
      side: 'long',
      entryTime: Number.NaN,
      exitTime: 1_700_000_000_000,
      entryPx: 100,
      exitPx: 90,
      notionalUsd: 1_000,
      grossPnlUsd: -100,
      feesUsd: 1,
      slippageUsd: 1,
      netPnlUsd: -102,
      returnPct: -10.2,
      exitReason: '+signal_close',
      sourceWallet: '0x1111',
    },
  ]);
  assert(csv.includes("'=CMD|calc"));
  assert(csv.includes("'+signal_close"));
  assert(csv.includes(',-102.00,'), 'numeric negatives stay numeric');
});

Deno.test('evaluateLeadLagCopyability differentiates sub-bar +1m/+5m lag and flags HFT or losing strategies', () => {
  // Swing trade held 6h on a rising 1h candle series: +1m and +5m lag interpolate forward without stepping backward
  const swingSeries: WalletFillSeries[] = [
    {
      wallet: '0x1111111111111111111111111111111111111111',
      accountValue: 500_000,
      fills: [
        fill(1_700_000_000_000, 'BTC', 'buy', 'Open Long', 100, 10, 0),
        fill(1_700_021_600_000, 'BTC', 'sell', 'Close Long', 112, 10, 10),
      ],
    },
  ];
  const candles: Record<string, CandleTuple[]> = {
    BTC: [
      [1_699_999_000_000, 98, 104, 97, 103],
      [1_700_002_600_000, 103, 108, 102, 107],
      [1_700_020_600_000, 111, 113, 110, 112],
      [1_700_024_200_000, 112, 114, 111, 113],
    ],
  };
  const swing = evaluateLeadLagCopyability(swingSeries, candles, {
    ...DEFAULT_WALLET_BT_CONFIG,
    slippageBps: 0,
    feeBps: 0,
  });
  assertEquals(swing.label, 'High (Copyable)');
  assert(!swing.hftWarning);
  assert(swing.score >= 70);
  // 1m and 5m returns must differ under sub-bar forward interpolation (not identical bar-open fallback!)
  assert(swing.netPct1m > swing.netPct5m, `expected 1m (${swing.netPct1m}) > 5m (${swing.netPct5m})`);

  // Losing strategy must NOT get High (Copyable)
  const losingSeries: WalletFillSeries[] = [
    {
      wallet: '0x2222222222222222222222222222222222222222',
      accountValue: 100_000,
      fills: [
        fill(1_700_000_000_000, 'BTC', 'buy', 'Open Long', 100, 10, 0),
        fill(1_700_021_600_000, 'BTC', 'sell', 'Close Long', 92, 10, 10),
      ],
    },
  ];
  const losing = evaluateLeadLagCopyability(losingSeries, {}, DEFAULT_WALLET_BT_CONFIG);
  assertEquals(losing.retention5mPct, 0);
  assert(losing.label !== 'High (Copyable)');

  // Empty strategy returns 'No trades' cleanly
  const empty = evaluateLeadLagCopyability([], {}, DEFAULT_WALLET_BT_CONFIG);
  assertEquals(empty.label, 'No trades');
  assertEquals(empty.hftWarning, false);
});

Deno.test('funding drag, Calmar, benchmark DD, and evaluateWalkForwardExam PASS vs REFUSE', () => {
  const DAY = 86_400_000;
  const baseT = 1_750_000_000_000;
  const btcCandles: CandleTuple[] = [];
  for (let h = 0; h < 24 * 24; h++) {
    const t = baseT + h * 3_600_000;
    const px = h < 200 ? 100_000 + h * 20 : h < 340 ? 104_000 - (h - 200) * 90 : 91_400 + (h - 340) * 50;
    btcCandles.push([t, px, px * 1.003, px * 0.997, px]);
  }
  const candles = { BTC: btcCandles };

  const goodFills: WalletFill[] = [];
  for (let i = 0; i < 10; i++) {
    const openT = baseT + i * (2 * DAY + 10 * 3_600_000);
    const closeT = openT + 12 * 3_600_000;
    const exitPx = i % 4 === 3 ? 98_500 : 103_500;
    goodFills.push(fill(openT, 'BTC', 'buy', 'Open Long', 100_000, 1, 0));
    goodFills.push(fill(closeT, 'BTC', 'sell', 'Close Long', exitPx, 1, 1));
  }
  const goodSeries: WalletFillSeries[] = [
    { wallet: '0x1111111111111111111111111111111111111111', accountValue: 200_000, fills: goodFills },
  ];
  const cfg = { ...DEFAULT_WALLET_BT_CONFIG, fundingBps8h: 2.0 };
  const res = simulateWalletCopy(goodSeries, candles, cfg);
  assert((res.summary.totalFundingUsd ?? 0) > 0, 'funding drag must be charged');
  assert((res.summary.calmar ?? 0) > 0);
  assert((res.summary.benchmarkMaxDrawdownPct ?? 0) > 10);

  const copy = evaluateLeadLagCopyability(goodSeries, candles, cfg);
  const exam = evaluateWalkForwardExam(goodSeries, candles, cfg, res, copy);
  assertEquals(exam.totalPeriods, 4);
  assertEquals(exam.verdict, 'PASS');
  assertEquals(exam.passed, true);

  const badSeries: WalletFillSeries[] = [
    {
      wallet: '0x2222222222222222222222222222222222222222',
      accountValue: 50_000,
      fills: [
        fill(baseT + DAY, 'BTC', 'buy', 'Open Long', 100_000, 1, 0),
        fill(baseT + DAY + 3_600_000, 'BTC', 'sell', 'Close Long', 94_000, 1, 1),
      ],
    },
  ];
  const badRes = simulateWalletCopy(badSeries, candles, cfg);
  const badCopy = evaluateLeadLagCopyability(badSeries, candles, cfg);
  const badExam = evaluateWalkForwardExam(badSeries, candles, cfg, badRes, badCopy);
  assertEquals(badExam.verdict, 'REFUSE');
  assertEquals(badExam.passed, false);
  assert(badExam.refuseReasons.length > 0);

  // Explicit fundingBps8h: 0 produces strictly 0 funding; undefined defaults to 1.0 bps/8h exact math; CSV reconciles fundingUsd.
  const zeroFund = simulateWalletCopy(goodSeries, candles, { ...DEFAULT_WALLET_BT_CONFIG, fundingBps8h: 0 });
  assertEquals(zeroFund.summary.totalFundingUsd, 0);
  const defFundCfg: WalletBacktestConfig = { ...DEFAULT_WALLET_BT_CONFIG, slippageBps: 0, feeBps: 0 };
  delete defFundCfg.fundingBps8h;
  const eightHrSeries: WalletFillSeries[] = [
    {
      wallet: '0x3333333333333333333333333333333333333333',
      accountValue: 100_000,
      fills: [
        fill(baseT, 'BTC', 'buy', 'Open Long', 100_000, 1, 0),
        fill(baseT + 8 * 3_600_000, 'BTC', 'sell', 'Close Long', 105_000, 1, 1),
      ],
    },
  ];
  const defRes = simulateWalletCopy(eightHrSeries, {}, defFundCfg);
  // $10,000 * 20% * 2x = $4,000 notional * 1 bps over 8h = $0.40 funding
  assert(Math.abs((defRes.summary.totalFundingUsd ?? 0) - 0.4) < 1e-6);
  const csvWithFund = tradesToCsv(defRes.trades);
  assert(csvWithFund.includes(',0.40,'));

  // WARN verdict when critical gates pass (including +1m lag) but period consistency fails via stricter custom gate
  const warnExam = evaluateWalkForwardExam(goodSeries, candles, cfg, res, copy, { minPositivePeriodRatio: 1.01 });
  assertEquals(warnExam.verdict, 'WARN');
  assertEquals(warnExam.passed, false);
});
