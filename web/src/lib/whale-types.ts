/**
 * Normalized Whale Watcher event types, chart overlay settings, and bit-packing
 * shared by the lazy whale detector, store, chart bridge, and WhalesPanel.
 * Never statically imported by core app or worker chunks.
 */
import { MARK_ORDER, markIndex } from './mark-order';

export type WhaleKind = 'print' | 'sweep' | 'wall' | 'absorption' | 'spoof' | 'liquidation' | 'onchain_flow' | 'slicer';
export type WhaleSide = 'buy' | 'sell';
export type WhaleScope = 'market' | 'coin' | 'watchlist';

export const WHALE_KINDS: readonly WhaleKind[] = ['print', 'sweep', 'wall', 'absorption', 'spoof', 'liquidation', 'onchain_flow', 'slicer'];

export const TRACK1_KINDS: readonly WhaleKind[] = ['print', 'sweep', 'wall', 'absorption', 'spoof', 'liquidation', 'slicer'];

export const ALL_WHALE_KINDS: readonly WhaleKind[] = WHALE_KINDS;

const KNOWN_EXCHANGES = new Set<string>([
  'binance', 'bybit', 'okx', 'bitget', 'hyperliquid', 'kraken', 'lighter',
  'index', 'gate', 'htx', 'bitfinex', 'aster', 'deribit', 'coinbase',
  'bitstamp', 'bingx', 'blofin', 'bitunix',
]);

const EXTRA_VENUE_NAMES: Record<string, string> = {
  binance: 'Binance',
  bybit: 'Bybit',
  okx: 'OKX',
  bitget: 'Bitget',
  hyperliquid: 'Hyperliquid',
  kraken: 'Kraken',
  lighter: 'Lighter',
  gate: 'Gate',
  htx: 'HTX',
  bitfinex: 'Bitfinex',
  aster: 'Aster',
  deribit: 'Deribit',
  coinbase: 'Coinbase',
  bitstamp: 'Bitstamp',
  bingx: 'BingX',
  blofin: 'BloFin',
  bitunix: 'Bitunix',
  gmx: 'GMX v2',
  drift: 'Drift',
  bitcoin: 'Bitcoin',
  ethereum: 'Ethereum',
  arbitrum: 'Arbitrum',
  base: 'Base',
  solana: 'Solana',
  multi: 'All Venues',
};

export function hasExchangeLogo(venue: string): boolean {
  if (!venue.includes('-')) return false;
  return KNOWN_EXCHANGES.has(venue.split('-')[0]!);
}

export function whaleVenueName(venue: string): string {
  const base = venue.split('-')[0]!.toLowerCase();
  return EXTRA_VENUE_NAMES[base] ?? (base ? base[0]!.toUpperCase() + base.slice(1) : venue);
}

export function whaleVenueLabel(venue: string): string {
  const name = whaleVenueName(venue);
  if (venue.endsWith('-perp')) return `${name} Perp`;
  if (venue.endsWith('-spot')) return `${name} Spot`;
  return name;
}

export function shortWallet(wallet: string): string {
  if (!wallet) return '';
  if (wallet.startsWith('lighter#')) return wallet;
  if (wallet.length <= 14) return wallet;
  return `${wallet.slice(0, 6)}…${wallet.slice(-4)}`;
}

export function isStablecoinFlowFor(ev: Pick<WhaleEvent, 'kind' | 'coin'>, coin: string): boolean {
  return (coin === 'BTC' || coin === 'ETH') && ev.kind === 'onchain_flow' && (ev.coin === 'USDT' || ev.coin === 'USDC');
}

export interface HlWhalePosition {
  wallet: string;
  label: string;
  coin: string;
  side: 'long' | 'short';
  sizeCoins: number;
  notionalUsd: number;
  entryPx: number;
  liquidationPx: number | null;
  leverage: number | null;
  unrealizedPnl: number;
  accountValue: number;
}

export interface HlWhaleOrder {
  wallet: string;
  label: string;
  coin: string;
  side: 'buy' | 'sell';
  price: number;
  usd: number;
  reduceOnly?: boolean;
  isTrigger?: boolean;
  orderType?: string;
}

export interface ActiveSlicerSignal {
  coin: string;
  market: string;
  venue: string;
  marketKind: 'spot' | 'perp';
  side: WhaleSide;
  profile: 'exact' | 'wide';
  clipUsd: number;
  everyS: number;
  rateUsdMin: number;
  directionality: number;
  durationMin: number;
  totalUsd: number;
  vwap: number;
  startedAt: number;
  lastAt: number;
  clips: number;
}

export interface CoincidenceSignal {
  at: number;
  coin: string;
  side: WhaleSide;
  venues: string[];
  spanMs: number;
  price: number;
  usd: number;
  fills: number;
}

export interface IcebergSignal {
  at: number;
  coin: string;
  market: string;
  venue: string;
  side: WhaleSide;
  price: number;
  absorbedUsd: number;
  fills: number;
  durationMs: number;
  sigma: number;
}

export interface ActiveWallSignal {
  coin: string;
  market: string;
  side: WhaleSide;
  price: number;
  usd: number;
  peakUsd: number;
  filledUsd: number;
  dwellS: number;
  movedBins: number;
  status: 'standing' | 'moved_up' | 'moved_down';
}

export interface WhaleSignalsSnapshot {
  now: number;
  coin: string | null;
  slicers: ActiveSlicerSignal[];
  coincidences: CoincidenceSignal[];
  icebergs: IcebergSignal[];
  walls: ActiveWallSignal[];
}

export interface TierFlowSnapshot {
  buyUsd: number;
  sellUsd: number;
  netUsd: number;
  totalUsd: number;
  orders: number;
  nonZeroZ?: number;
  baselineSamples: number;
}

export interface WhaleVwapSnapshot {
  buyVwap?: number;
  sellVwap?: number;
  buyDistPct?: number;
  sellDistPct?: number;
  buyUsd: number;
  sellUsd: number;
  buyCoins: number;
  sellCoins: number;
  seededFromDb: boolean;
}

export interface FlowTiersSnapshot {
  retailSpot: TierFlowSnapshot;
  retailPerp: TierFlowSnapshot;
  midSpot: TierFlowSnapshot;
  midPerp: TierFlowSnapshot;
  whaleSpot: TierFlowSnapshot;
  whalePerp: TierFlowSnapshot;
}

export interface FlowContextSnapshot {
  coin: string;
  windowMin: number;
  whaleCutoffUsd: number;
  midCutoffUsd: number;
  price?: number;
  recordedMinutes: number;
  totalUsd: number;
  whaleSharePct: number;
  dominantWhaleShare: boolean;
  avgBuyUsd: number;
  avgSellUsd: number;
  sizeSkewLog2?: number;
  whaleVwapWindow: WhaleVwapSnapshot;
  whaleVwapSession: WhaleVwapSnapshot;
  tiers: FlowTiersSnapshot;
}

export interface NlNsSnapshot {
  windowMin: number;
  newLongsUsd: number;
  newShortsUsd: number;
  longsClosedUsd: number;
  shortsClosedUsd: number;
  netOiChangeUsd: number;
  netOiChangePct?: number;
  totalOiUsd: number;
  takerAttributedPct: number;
  venuesCovered: number;
  minutesCovered: number;
  regime: 'long_buildup' | 'short_buildup' | 'short_covering' | 'long_unwinding' | 'mixed' | 'no_data';
}

export interface DepthBandSnapshot {
  bandBp: number;
  bidUsd: number;
  askUsd: number;
  imbalance: number;
  coverage: 'reaches_bounds' | 'falls_short';
  bidReachBp: number;
  askReachBp: number;
  imbalancePctRank?: number;
  bidPctRank?: number;
  askPctRank?: number;
}

export interface LtLevelSnapshot {
  halfLifeBp: number;
  bidUsd: number;
  askUsd: number;
  skew: number;
}

export interface DepthContextSnapshot {
  coin: string;
  market: string;
  updatedAt: number;
  mid: number;
  spreadBps: number;
  bands: DepthBandSnapshot[];
  lt: LtLevelSnapshot[];
  historySamples: number;
  historySpanHours: number;
}

export interface WhaleContextSnapshot {
  now: number;
  coin: string;
  windowMin: number;
  flow: FlowContextSnapshot | null;
  nlns: NlNsSnapshot | null;
  depth: DepthContextSnapshot | null;
}

export interface WhaleKeyLevel {
  price: number;
  side: WhaleSide;
  kind: 'whale_buy_vwap' | 'whale_sell_vwap' | 'l2_wall' | 'iceberg_absorption' | 'hl_liquidation' | 'hl_open_order';
  usd: number;
  distancePct?: number;
  label: string;
}

export interface WhaleConfluence {
  bias: 'bullish' | 'bearish' | 'conflicted' | 'neutral';
  score: number;
  anomalyCount: number;
  llmRecommended: boolean;
  bullishFactors: string[];
  bearishFactors: string[];
  keyLevels: WhaleKeyLevel[];
}

export interface WhaleBriefSnapshot extends WhaleContextSnapshot {
  price?: number | null;
  confluence: WhaleConfluence;
  slicers: ActiveSlicerSignal[];
  onchain1h?: {
    coinCexInflowUsd: number;
    coinCexOutflowUsd: number;
    stablecoinCexInflowUsd: number;
    stablecoinCexOutflowUsd: number;
    netBullishUsd: number;
    events: number;
  };
  liquidations1h?: {
    longLiqUsd: number;
    shortLiqUsd: number;
    events: number;
  };
  longShort?: {
    ratio?: number;
    longRatio?: number;
    shortRatio?: number;
    venues?: number;
  } | null;
}

export interface WhaleAiProviderStatus {
  id: string;
  label: string;
  model: string;
  configured: boolean;
}

export type DecisionMode = 'shadow' | 'gate' | 'jev' | 'openai' | 'off';

export interface DecisionRouterStatus {
  configured: boolean;
  mode: DecisionMode;
  alertMinP: number;
  trapMinP: number;
  adminTokenProtected?: boolean;
  jev: { configured: boolean; model: string };
  openai: { configured: boolean; model: string };
}

export interface DecisionModelVerdict {
  provider: string;
  model: string;
  latencyMs: number;
  inputTokens: number;
  alertWorthy: number;
  archetype: string;
  archetypeP: number;
  bias: string;
  bullP: number;
  bearP: number;
  waitP: number;
  conviction: number;
  trapRisk: number;
}

export interface DecisionConsensusVerdict {
  alertWorthy: number;
  archetype: string;
  archetypeP: number;
  bias: string;
  bullP: number;
  bearP: number;
  waitP: number;
  conviction: number;
  trapRisk: number;
  modelsAgreed?: boolean | null;
  label: string;
}

export interface DecisionBundle {
  evaluatedAt: number;
  mode: DecisionMode;
  gatePassed: boolean;
  gateReason: string;
  consensus: DecisionConsensusVerdict;
  jev?: DecisionModelVerdict;
  openai?: DecisionModelVerdict;
}

export interface DecisionEngineStats {
  callsTotal: number;
  directionalCalls: number;
  graded15m: number;
  hitRate15m?: number | null;
  avgSignedRet15mPct?: number | null;
  brier15m?: number | null;
  graded1h: number;
  hitRate1h?: number | null;
  avgSignedRet1hPct?: number | null;
  brier1h?: number | null;
  graded4h: number;
  hitRate4h?: number | null;
  graded24h: number;
  hitRate24h?: number | null;
  avgSignedRet24hPct?: number | null;
  avgMfePct?: number | null;
  avgMaePct?: number | null;
  highConf1hN: number;
  highConfHitRate1h?: number | null;
  trapFlagged1hN: number;
  trapPrecision1h?: number | null;
  medianLatencyMs?: number | null;
}

export interface DecisionEvalReport {
  hours: number;
  totalRows: number;
  alertCandidates: number;
  bothOkRows: number;
  agreementRate?: number | null;
  deterministic: DecisionEngineStats;
  jev: DecisionEngineStats;
  openai: DecisionEngineStats;
  consensusAll: DecisionEngineStats;
  consensusAgreed: DecisionEngineStats;
}

export interface DecisionEvalRecentRow {
  at: number;
  coin: string;
  source: string;
  priceT0: number;
  detBias: string;
  detScore: number;
  consensus: {
    alertP?: number | null;
    archetype?: string | null;
    bias?: string | null;
    trapP?: number | null;
    agreed?: boolean | null;
    gatePassed: boolean;
  };
  ret15mPct?: number | null;
  ret1hPct?: number | null;
  ret4hPct?: number | null;
  ret24hPct?: number | null;
  mfePct?: number | null;
  maePct?: number | null;
}

export interface PaperTradeSummary {
  report: {
    totalTrades: number;
    openCount: number;
    closedCount: number;
    wins: number;
    losses: number;
    winRate?: number | null;
    totalR: number;
    expectancyR?: number | null;
    profitFactor?: number | null;
    maxDrawdownR: number;
    startingBalanceUsd?: number;
    endingBalanceUsd?: number;
    pnlUsd?: number;
    returnPct?: number;
    riskPerRPct?: number;
  };
  open: Array<{
    coin: string;
    side: string;
    entryPrice: number;
    stopPrice: number;
    target2r: number;
    riskPct: number;
    stopReason: string;
  }>;
}

export interface DecisionEvalResponse {
  now: number;
  status: DecisionRouterStatus;
  report: DecisionEvalReport;
  paper?: PaperTradeSummary | null;
  recent: DecisionEvalRecentRow[];
}

export interface DecisionTestResponse {
  coin: string;
  windowMin: number;
  price?: number | null;
  deterministic: { bias: string; score: number; anomalyCount: number };
  decision: DecisionBundle;
  summary: string;
}

export interface WhaleAiStatus {
  llmConfigured: boolean;
  provider: string | null;
  model: string | null;
  providers: WhaleAiProviderStatus[];
  telegramConfigured: boolean;
  telegramBot: string | null;
  telegramLinked: boolean;
  discordConfigured: boolean;
  pushConfigured: boolean;
  notifyLinked: boolean;
  confluenceAlertsActive: boolean;
  cooldownMin: number;
  recentAlertCount: number;
  decisions?: DecisionRouterStatus;
}

export interface ConfluenceAlertRecord {
  id: string;
  at: number;
  coin: string;
  price?: number;
  bias: 'bullish' | 'bearish' | 'conflicted' | 'neutral';
  score: number;
  /** Tape score before news moved it, when news changed it. */
  rawScore?: number;
  /** News Radar check: top story on the coin (3h) and whether big news agrees with the alert. */
  news?: { line: string; headline: string; direction: string; storyScore: number | null; agrees: boolean | null; scoreAdj: number };
  anomalyCount: number;
  bullishFactors: string[];
  bearishFactors: string[];
  aiSummary?: string;
  decision?: DecisionBundle;
  deliveredOwners: number;
}

export interface WhaleAiTurn {
  role: 'user' | 'assistant';
  content: string;
  at?: number;
  meta?: string;
  briefMarkdown?: string;
  unconfigured?: boolean;
}

export interface WhaleAiAskResponse {
  configured: boolean;
  coin: string;
  windowMin: number;
  price?: number | null;
  bias: 'bullish' | 'bearish' | 'conflicted' | 'neutral';
  score: number;
  anomalyCount: number;
  provider: string | null;
  model: string | null;
  answer: string | null;
  briefMarkdown: string;
  hint?: string;
}

export interface TestConfluenceAlertResponse {
  delivered: boolean;
  coin: string;
  bias: string;
  score: number;
  anomalyCount: number;
  aiIncluded: boolean;
  preview: string;
}

export interface HlWhaleSnapshot {
  trackedWallets: number;
  updatedAt: number;
  hlp?: {
    accountValue?: number;
    apr?: number;
    name?: string;
    [k: string]: unknown;
  } | null;
  positions: HlWhalePosition[];
  orders: HlWhaleOrder[];
  coinExposure?: Array<{
    coin: string;
    longUsd: number;
    shortUsd: number;
    netUsd: number;
    longCount: number;
    shortCount: number;
    totalUnrealizedPnl: number;
  }>;
  recentChanges?: WhaleEvent[];
}

export const KIND_CODE: Record<WhaleKind, number> = {
  print: 0,
  sweep: 1,
  wall: 2,
  absorption: 3,
  spoof: 4,
  liquidation: 5,
  onchain_flow: 6,
  // Reuse compact ringed-diamond band in WebGL2 so zero WASM bytes are added.
  slicer: 3,
};

export const KIND_SHORT: Record<WhaleKind, string> = {
  print: 'PRINT',
  sweep: 'SWEEP',
  wall: 'WALL',
  absorption: 'ABSORB',
  spoof: 'SPOOF',
  liquidation: 'LIQ',
  onchain_flow: 'CHAIN',
  slicer: 'TWAP',
};

export const KIND_LABEL: Record<WhaleKind, string> = {
  print: 'Big Prints',
  sweep: 'Sweeps',
  wall: 'Whale Walls',
  absorption: 'Absorption',
  spoof: 'Spoofs / Pulls',
  liquidation: 'Liquidations',
  onchain_flow: 'On-Chain',
  slicer: 'TWAP / Slicers',
};

export interface WhaleEvent {
  /** Deterministic deduplication key. */
  id: string;
  /** Event timestamp in epoch ms. */
  at: number;
  /** Normalized base coin (e.g. 'BTC', 'ETH', 'SOL'). */
  coin: string;
  /** Canonical Tradoor market id (e.g. 'binance-perp:BTCUSDT'). */
  market: string;
  /** Venue id (e.g. 'binance-perp', 'coinbase-spot', 'bitcoin', 'ethereum'). */
  venue: string;
  marketKind: 'spot' | 'perp' | 'onchain';
  kind: WhaleKind;
  side: WhaleSide;
  /** Primary / start price. */
  price: number;
  /** Sweep end price when a multi-level sweep moved across ticks. */
  endPrice?: number;
  /** Notional USD value. */
  usd: number;
  /** Quantity in base asset units. */
  qty: number;
  /** Number of individual fills merged into this sweep/print. */
  prints?: number;
  /** Optional wallet address (Track 2B/2C). */
  wallet?: string;
  /** Optional contextual detail (e.g. wall duration, spoof pull %, on-chain entity). */
  label?: string;
}

export interface ChartWhaleSettings {
  minUsd: number;
  scope: 'market' | 'coin';
  /** Hidden event kinds (empty = show all whale kinds). */
  hiddenKinds: Set<WhaleKind>;
  /** Whether to attach active-market L2 Book wall/absorption/spoof detection. */
  walls: boolean;
  /** Whether to overlay tracked Hyperliquid whale entry & liquidation price levels. */
  hlLevels: boolean;
  /** Whether to overlay UTC session Whale Buy/Sell VWAP levels. */
  vwap: boolean;
  /** Whether live mega-whales paint 60fps shockwave ripples on the chart overlay. */
  ripples: boolean;
}

export const DEFAULT_CHART_WHALES: Readonly<{ minUsd: number; scope: 'market' | 'coin'; walls: boolean; hlLevels: boolean; vwap: boolean; ripples: boolean }> = {
  minUsd: 100_000,
  scope: 'coin',
  walls: true,
  hlLevels: false,
  vwap: true,
  ripples: true,
};

/** Parse compact `min=100000;scope=coin;hide=spoof,wall;walls=1;hl=1;vwap=1;rip=1` stored on `ChartPanelState.whalesSettings`. */
export function readChartWhales(raw: string | undefined): ChartWhaleSettings {
  const out: ChartWhaleSettings = {
    minUsd: DEFAULT_CHART_WHALES.minUsd,
    scope: DEFAULT_CHART_WHALES.scope,
    hiddenKinds: new Set(),
    walls: DEFAULT_CHART_WHALES.walls,
    hlLevels: DEFAULT_CHART_WHALES.hlLevels,
    vwap: DEFAULT_CHART_WHALES.vwap,
    ripples: DEFAULT_CHART_WHALES.ripples,
  };
  if (!raw) return out;
  for (const part of raw.split(';')) {
    const eq = part.indexOf('=');
    if (eq <= 0) continue;
    const k = part.slice(0, eq);
    const v = part.slice(eq + 1);
    if (k === 'min') {
      const n = Number(v);
      if (Number.isFinite(n) && n >= 10_000) out.minUsd = n;
    } else if (k === 'scope' && (v === 'market' || v === 'coin')) {
      out.scope = v;
    } else if (k === 'walls') {
      out.walls = v !== '0';
    } else if (k === 'hl') {
      out.hlLevels = v === '1' || v === 'true';
    } else if (k === 'vwap') {
      out.vwap = v !== '0';
    } else if (k === 'rip') {
      out.ripples = v !== '0';
    } else if (k === 'hide' && v) {
      for (const item of v.split(',')) {
        if ((WHALE_KINDS as readonly string[]).includes(item)) out.hiddenKinds.add(item as WhaleKind);
      }
    }
  }
  return out;
}

export function writeChartWhales(s: ChartWhaleSettings): string {
  const parts: string[] = [];
  if (s.minUsd !== DEFAULT_CHART_WHALES.minUsd) parts.push(`min=${s.minUsd}`);
  if (s.scope !== DEFAULT_CHART_WHALES.scope) parts.push(`scope=${s.scope}`);
  if (s.walls !== DEFAULT_CHART_WHALES.walls) parts.push(`walls=${s.walls ? 1 : 0}`);
  if (s.hlLevels !== DEFAULT_CHART_WHALES.hlLevels) parts.push(`hl=${s.hlLevels ? 1 : 0}`);
  if (s.vwap !== DEFAULT_CHART_WHALES.vwap) parts.push(`vwap=${s.vwap ? 1 : 0}`);
  if (s.ripples !== DEFAULT_CHART_WHALES.ripples) parts.push(`rip=${s.ripples ? 1 : 0}`);
  if (s.hiddenKinds.size > 0) parts.push(`hide=${[...s.hiddenKinds].sort().join(',')}`);
  return parts.join(';');
}

export interface WhalePanelConfig {
  minUsd: number;
  scope: WhaleScope;
  side: 'all' | WhaleSide;
  marketKind: 'all' | 'spot' | 'perp' | 'onchain';
  hiddenKinds: Set<WhaleKind>;
  hiddenVenues: Set<string>;
  alertUsd: number;
}

export function readWhalePanel(raw: string | undefined): WhalePanelConfig {
  const out: WhalePanelConfig = {
    minUsd: 100_000,
    scope: 'coin',
    side: 'all',
    marketKind: 'all',
    hiddenKinds: new Set(),
    hiddenVenues: new Set(),
    alertUsd: 0,
  };
  if (!raw) return out;
  for (const part of raw.split(';')) {
    const eq = part.indexOf('=');
    if (eq <= 0) continue;
    const k = part.slice(0, eq);
    const v = part.slice(eq + 1);
    if (k === 'min') {
      const n = Number(v);
      if (Number.isFinite(n) && n >= 0) out.minUsd = n;
    } else if (k === 'alert') {
      const n = Number(v);
      if (Number.isFinite(n) && n >= 0) out.alertUsd = n;
    } else if (k === 'scope' && (v === 'market' || v === 'coin' || v === 'watchlist')) {
      out.scope = v;
    } else if (k === 'side' && (v === 'all' || v === 'buy' || v === 'sell')) {
      out.side = v;
    } else if (k === 'mk' && (v === 'all' || v === 'spot' || v === 'perp' || v === 'onchain')) {
      out.marketKind = v;
    } else if (k === 'hk' && v) {
      for (const item of v.split(',')) {
        if ((WHALE_KINDS as readonly string[]).includes(item)) out.hiddenKinds.add(item as WhaleKind);
      }
    } else if (k === 'hv' && v) {
      for (const item of v.split(',')) if (item) out.hiddenVenues.add(item);
    }
  }
  return out;
}

export function writeWhalePanel(c: WhalePanelConfig): string {
  const parts: string[] = [];
  if (c.minUsd !== 100_000) parts.push(`min=${c.minUsd}`);
  if (c.scope !== 'coin') parts.push(`scope=${c.scope}`);
  if (c.side !== 'all') parts.push(`side=${c.side}`);
  if (c.marketKind !== 'all') parts.push(`mk=${c.marketKind}`);
  if (c.alertUsd > 0) parts.push(`alert=${c.alertUsd}`);
  if (c.hiddenKinds.size > 0) parts.push(`hk=${[...c.hiddenKinds].sort().join(',')}`);
  if (c.hiddenVenues.size > 0) parts.push(`hv=${[...c.hiddenVenues].sort().join(',')}`);
  return parts.join(';');
}

/**
 * Pack bitflags for `ChartEngine::set_whales`:
 * - bits 0..3: kind code (0..6)
 * - bit 3: buy (1) / sell (0)
 * - bits 4..12: venue mark index in `MARK_ORDER` (or 255 for none)
 * - bits 12..28: merged count (1..65535)
 * - bit 28: live mega-whale ripple on feed overlay
 * - bit 29: prefers-reduced-motion static pulse mode
 */
export function packWhaleFlags(kind: WhaleKind, side: WhaleSide, venue: string, count: number, ripple = false, reduced = false): number {
  const k = KIND_CODE[kind] & 0x7;
  const b = side === 'buy' ? 1 : 0;
  const known = venue.includes('-') && (MARK_ORDER as readonly string[]).includes(venue.split('-')[0]!);
  const mark = known ? markIndex(venue) & 0xff : 255;
  const c = Math.max(1, Math.min(65_535, Math.round(count)));
  return (k | (b << 3) | (mark << 4) | (c << 12) | (ripple ? 1 << 28 : 0) | (reduced ? 1 << 29 : 0)) >>> 0;
}
