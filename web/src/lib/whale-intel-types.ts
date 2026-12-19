/** Types for Whale Intelligence: Smart Money Leaderboard, Wallet Profiles, Per-Wallet Watches, and Copy-Trade Backtester. */

export type LeaderboardWindow = 'day' | 'week' | 'month' | 'allTime';
export type LeaderboardSort = 'score' | 'copyability' | 'pnl' | 'roi' | 'volume' | 'accountValue';
export type BacktestVenue = 'hyperliquid-perp' | 'gmx-perp' | 'drift-perp';

export interface WindowPerf {
  pnl: number;
  roi: number;
  vlm: number;
}

export interface WindowPerformances {
  day: WindowPerf;
  week: WindowPerf;
  month: WindowPerf;
  allTime: WindowPerf;
}

export interface SmartWalletRow {
  rank: number;
  wallet: string;
  displayName: string | null;
  accountValue: number;
  smartScore: number;
  consistency: number;
  copyabilityScore?: number;
  traderStyle?: 'swing' | 'active' | 'hft_mm' | 'unprofitable';
  windowPnl: number;
  windowRoi: number;
  windowVolume: number;
  windows: WindowPerformances;
  isTracked: boolean;
  activePositions: number;
  totalExposureUsd: number;
  netExposureUsd: number;
  unrealizedPnl: number;
  topCoin: string | null;
}

export interface SmartLeaderboardSnapshot {
  updatedAt: number;
  totalIndexed: number;
  window: LeaderboardWindow;
  sort: LeaderboardSort;
  rows: SmartWalletRow[];
}

export interface WalletProfilePosition {
  coin: string;
  side: 'long' | 'short';
  sizeCoins: number;
  notionalUsd: number;
  entryPx: number;
  liquidationPx: number | null;
  leverage: number | null;
  unrealizedPnl: number;
}

export interface WalletProfileOrder {
  coin: string;
  side: 'buy' | 'sell';
  price: number;
  usd: number;
  reduceOnly?: boolean;
  isTrigger?: boolean;
  orderType?: string;
}

export interface WalletExposurePoint {
  at: number;
  longUsd: number;
  shortUsd: number;
  totalExposureUsd: number;
  netExposureUsd: number;
  unrealizedPnl: number;
  accountValue: number;
}

export interface WalletRecentEvent {
  id: string;
  at: number;
  coin: string;
  venue: string;
  kind: string;
  side: 'buy' | 'sell';
  price: number;
  qty: number;
  usd: number;
  label?: string | null;
}

export interface WalletProfileSnapshot {
  wallet: string;
  displayName: string | null;
  updatedAt: number;
  accountValue: number;
  totalNtlPos: number;
  smartScore: number | null;
  consistency: number | null;
  windows: WindowPerformances | null;
  positions: WalletProfilePosition[];
  orders: WalletProfileOrder[];
  recentEvents: WalletRecentEvent[];
  exposureHistory: WalletExposurePoint[];
}

export interface CoinExposureSummary {
  coin: string;
  longUsd: number;
  shortUsd: number;
  netUsd: number;
  longCount: number;
  shortCount: number;
  unrealizedPnlUsd: number;
}

export interface WalletWatchItem {
  wallet: string;
  label: string | null;
  minUsd: number;
  notify: boolean;
  isEvm: boolean;
  updatedAt: number;
}

export interface WalletWatchesState {
  telegramConfigured: boolean;
  telegramLinked: boolean;
  minUsd: number;
  defaultMinUsd: number;
  cooldownMs: number;
  maxWatches: number;
  watches: WalletWatchItem[];
}

export interface WalletFill {
  time: number;
  coin: string;
  side: 'buy' | 'sell';
  dir: string;
  px: number;
  sz: number;
  usd: number;
  startPosition: number;
  endPosition: number;
  closedPnl: number;
  fee: number;
}

/** Compact OHLC tuple `[t, o, h, l, c]` matching backend `candles` map. */
export type CandleTuple = readonly [t: number, o: number, h: number, l: number, c: number];

export interface WalletFillSeries {
  wallet: string;
  label?: string | null;
  accountValue: number;
  fills: readonly WalletFill[];
}

export type CopyMode = 'mirror' | 'inverse';
export type CopySizing = 'fixed_pct' | 'fixed_usd' | 'proportional';

export interface WalletBacktestConfig {
  initialCapital: number;
  mode: CopyMode;
  sizing: CopySizing;
  sizeValue: number;
  leverage: number;
  lagMs: number;
  slippageBps: number;
  feeBps: number;
  fundingBps8h?: number;
  stopLossPct: number | null;
  takeProfitPct: number | null;
  coins: string[];
  minConsensus: number;
  maxOpenPositions: number;
}

export interface WalletCopyTrade {
  id: number;
  coin: string;
  side: 'long' | 'short';
  entryTime: number;
  exitTime: number;
  entryPx: number;
  exitPx: number;
  notionalUsd: number;
  grossPnlUsd: number;
  feesUsd: number;
  slippageUsd: number;
  fundingUsd?: number;
  netPnlUsd: number;
  returnPct: number;
  exitReason: string;
  sourceWallet: string;
}

export interface EquityPoint {
  t: number;
  equity: number;
  drawdownPct: number;
  benchmarkEquity: number | null;
}

export interface CoinBreakdown {
  coin: string;
  trades: number;
  winRate: number;
  netPnlUsd: number;
  grossVolumeUsd: number;
}

export interface BacktestSummary {
  initialCapital: number;
  finalEquity: number;
  netProfitUsd: number;
  netProfitPct: number;
  maxDrawdownUsd: number;
  maxDrawdownPct: number;
  totalTrades: number;
  winningTrades: number;
  losingTrades: number;
  longTrades: number;
  shortTrades: number;
  winRate: number;
  profitFactor: number;
  expectancyUsd: number;
  avgWinUsd: number;
  avgLossUsd: number;
  sharpe: number;
  sortino: number;
  calmar?: number;
  totalFeesUsd: number;
  totalSlippageUsd: number;
  totalFundingUsd?: number;
  avgHoldMs: number;
  benchmarkCoin: string | null;
  benchmarkReturnPct: number | null;
  benchmarkMaxDrawdownPct?: number | null;
  benchmarkSharpe?: number | null;
}

export interface WalletBacktestReport {
  summary: BacktestSummary;
  equityCurve: EquityPoint[];
  byCoin: CoinBreakdown[];
  trades: WalletCopyTrade[];
}

export interface LeadLagCopyability {
  score: number;
  label: string;
  netPct0m: number;
  netPct1m: number;
  netPct5m: number;
  retention5mPct: number;
  avgHoldMs: number;
  hftWarning: boolean;
}

export interface WalkForwardPeriod {
  index: number;
  fromMs: number;
  toMs: number;
  trades: number;
  netProfitPct: number;
  maxDrawdownPct: number;
  sharpe: number;
  calmar: number;
  totalCostsUsd: number;
  benchmarkReturnPct: number | null;
  benchmarkMaxDrawdownPct: number | null;
  beatBenchmarkRiskAdj: boolean;
}

export interface WalkForwardGate {
  id: string;
  label: string;
  passed: boolean;
  detail: string;
}

export interface WalkForwardExam {
  passed: boolean;
  verdict: 'PASS' | 'WARN' | 'REFUSE';
  activePeriods: number;
  positivePeriods: number;
  totalPeriods: number;
  gates: WalkForwardGate[];
  refuseReasons: string[];
  periods: WalkForwardPeriod[];
}

export interface QuantExamGates {
  minTotalTrades: number;
  minActivePeriods: number;
  minPositivePeriodRatio: number;
  maxDrawdownPct: number;
  requireBenchmarkRiskEdge: boolean;
  minLag1mNetPct: number;
}

export interface WalletBacktestApiResponse {
  venue?: BacktestVenue;
  wallets: string[];
  cohort?: string | null;
  cohortName?: string | null;
  days: number;
  fromMs: number;
  toMs: number;
  totalFills: number;
  config: WalletBacktestConfig;
  quantGates?: QuantExamGates;
  result: WalletBacktestReport;
  copyability?: LeadLagCopyability;
  walkForwardExam?: WalkForwardExam;
  series?: WalletFillSeries[];
  candles?: Record<string, CandleTuple[]>;
}

export interface SmartCohortWallet {
  wallet: string;
  displayName: string | null;
  smartScore: number;
  accountValue: number;
  monthPnl: number;
  monthRoi: number;
  positionUsd?: number;
}

export interface SmartCohortPreset {
  id: 'top_score_5' | 'top_pnl_5' | 'top_roi_5' | 'top_coin_5' | 'inverse_crowded_5';
  name: string;
  description: string;
  recommendedMode: CopyMode;
  recommendedConsensus: number;
  coin?: string;
  wallets: SmartCohortWallet[];
}

export interface SmartCohortsResponse {
  updatedAt: number;
  totalIndexed: number;
  coin: string;
  cohorts: SmartCohortPreset[];
}

export interface ShadowStrategySummary {
  id: number;
  name: string;
  wallets: string[];
  mode: CopyMode;
  sizing: 'fixed_pct' | 'fixed_usd';
  sizeValue: number;
  leverage: number;
  slippageBps: number;
  feeBps: number;
  stopLossPct: number | null;
  takeProfitPct: number | null;
  coins: string[];
  minConsensus: number;
  initialCapital: number;
  equity: number;
  mtmEquity: number;
  realizedPnlUsd: number;
  unrealizedPnlUsd: number;
  returnPct: number;
  totalR: number;
  openTrades: number;
  closedTrades: number;
  winRate: number;
  maxDrawdownPct?: number;
  active: boolean;
  notifyTelegram: boolean;
  cohort?: string | null;
  cohortCoin?: string | null;
  rebalanceHours?: number;
  lastRebalancedAt?: number;
  liveEnabled?: boolean;
  liveMode?: string | null;
  liveMaxNotionalUsd?: number;
  liveDailyLossCapUsd?: number;
  promotedAt?: number | null;
  createdAt: number;
  updatedAt: number;
}

export interface PromotionGateItem {
  id: string;
  label: string;
  passed: boolean;
  detail: string;
}

export interface ShadowPromotionStatus {
  strategyId: number;
  eligible: boolean;
  strategyGatesPassed: boolean;
  liveEnabled: boolean;
  liveMaxNotionalUsd: number;
  liveDailyLossCapUsd: number;
  promotedAt: number | null;
  serverLiveMode: 'off' | 'dry_run' | 'testnet' | 'live';
  serverLiveVenue?: string;
  serverArmed: boolean;
  serverKilled: boolean;
  serverMaxOrderUsd: number;
  requiresConfirmPhrase: boolean;
  gates: PromotionGateItem[];
}

export interface ShadowStrategiesResponse {
  maxStrategies: number;
  strategies: ShadowStrategySummary[];
}

export interface ShadowTradeItem {
  id: number;
  strategyId: number;
  coin: string;
  side: 'long' | 'short';
  status: 'open' | 'closed';
  openedAt: number;
  closedAt: number | null;
  entryPx: number;
  exitPx: number | null;
  notionalUsd: number;
  marginUsd: number;
  feesUsd: number;
  slippageUsd: number;
  netPnlUsd: number;
  returnPct: number;
  rMultiple: number | null;
  exitReason: string | null;
  sourceWallets: string[];
  liveSubmitted?: boolean;
  liveNotionalUsd?: number;
  liveQty?: string;
  liveStopOrderId?: string;
}

export interface MultiVenueSummary {
  venue: string;
  wallets: number;
  events: number;
  totalUsd: number;
}

export interface MultiVenueWalletRow {
  rank: number;
  wallet: string;
  displayName: string | null;
  venue: string;
  events: number;
  totalUsd: number;
  buyUsd: number;
  sellUsd: number;
  netFlowUsd: number;
  avgSizeUsd: number;
  topCoin: string | null;
  coinsCount: number;
  lastAt: number;
  isEvm: boolean;
  smartScore: number | null;
  realizedPnlUsd?: number | null;
  unrealizedPnlUsd?: number | null;
  winRate?: number | null;
  openPositions?: number;
  openExposureUsd?: number;
}

export interface DexWalletPosition {
  coin: string;
  side: 'long' | 'short';
  notionalUsd: number;
  entryPx: number;
  liquidationPx: number | null;
  leverage: number | null;
  unrealizedPnl: number;
  realizedPnl: number;
}

export interface DexWalletProfileSnapshot {
  venue: string;
  wallet: string;
  updatedAt: number;
  accountValueUsd: number | null;
  realizedPnlUsd: number | null;
  unrealizedPnlUsd: number;
  totalVolumeUsd: number | null;
  wins: number | null;
  losses: number | null;
  winRate: number | null;
  positions: DexWalletPosition[];
  recentEvents?: WalletRecentEvent[];
  note: string | null;
}

export interface MultiVenueLeaderboardSnapshot {
  updatedAt: number;
  hours: number;
  venue: string | null;
  venues: MultiVenueSummary[];
  rows: MultiVenueWalletRow[];
}

export interface ConsensusFlipRecord {
  id: number;
  at: number;
  coin: string;
  direction: 'long' | 'short';
  walletCount: number;
  totalUsd: number;
  avgSmartScore: number;
  wallets: string[];
}

export interface LiquidityMagnetLevel {
  side: 'bid' | 'ask';
  price: number;
  distancePct: number;
  totalUsd: number;
  venues: string[];
  sources: number;
  topNote: string;
}

export interface LiquidityMagnetMap {
  now: number;
  coin: string;
  midPrice: number | null;
  bidTotalUsd: number;
  askTotalUsd: number;
  imbalancePct: number;
  nearestAskMagnet: LiquidityMagnetLevel | null;
  nearestBidMagnet: LiquidityMagnetLevel | null;
  asks: LiquidityMagnetLevel[];
  bids: LiquidityMagnetLevel[];
}

export type MarketRegimeKind = 'calm' | 'ranging' | 'nervous' | 'free_fall';

export interface RegimePlaybook {
  sizeMult: number;
  extraConsensus: number;
  maxStopPct: number;
  blockNewEntries: boolean;
  summary: string;
}

export interface MarketRegimeSnapshot {
  coin: string;
  regime: MarketRegimeKind;
  label: string;
  confidence: number;
  reasons: string[];
  playbook: RegimePlaybook;
  metrics: {
    price: number | null;
    ret1hPct: number | null;
    ret4hPct: number | null;
    drawdown24hPct: number | null;
    atr15mPct: number | null;
    range24hPct: number | null;
    efficiency24h: number | null;
    fundingRate8h: number | null;
    liq1hUsd: number;
    longLiq1hUsd: number;
    dataSource: string;
    asOfMs: number;
  };
}

export interface ShieldBlockRecord {
  at: number;
  rule: string;
  source: string;
  symbol: string;
  side: string;
  notionalUsd: number;
  detail: string;
}

export interface ShieldStatusSnapshot {
  mode: 'off' | 'dry_run' | 'testnet' | 'live';
  venue: string;
  armed: boolean;
  armBlockReason: string | null;
  startupReconciled: boolean;
  killed: boolean;
  killReason: string | null;
  dailyRealizedPnlUsd: number;
  caps: {
    maxOrderUsd: number;
    maxTotalUsd: number;
    maxDailyLossUsd: number;
    maxDrawdownPct: number;
    maxQuoteAgeMs: number;
    blockEntriesInFreeFall: boolean;
  };
  drawdown: {
    peakEquityUsd: number;
    currentEquityUsd: number;
    currentDrawdownPct: number;
    maxDrawdownSeenPct: number;
    maxDrawdownCapPct: number;
  };
  permissionBoundary: {
    humanApprovalRequired: string[];
    autonomous247Protection: string[];
  };
  shieldBlockCount24h: number;
  shieldBlocks: ShieldBlockRecord[];
}

export interface TradingPolicyResponse {
  valid: boolean;
  explicitPolicyFailed?: boolean;
  source: string;
  warnings: string[];
  policy?: { quantGates?: QuantExamGates };
  plainEnglish: string;
}

export interface StressTestScenario {
  id: string;
  name: string;
  passed: boolean;
  whatHappened: string;
  safeguard: string;
}

export interface StressTestSuiteReport {
  allPassed: boolean;
  passedCount: number;
  totalCount: number;
  ranAt: number;
  scenarios: StressTestScenario[];
}
