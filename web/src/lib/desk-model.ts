/** Pure desk API models and helpers (no DOM/fetch runtime dependencies). */

export interface NewsFeedHealth {
  name: string;
  prefilter: boolean;
  lastOk: number;
  error: string | null;
  fails?: number;
  nextTryAt?: number;
}

export interface NewsStatusData {
  mode: string;
  contextMode: string;
  earlyAlerts: boolean;
  classifierConfigured: boolean;
  startedAt: number;
  fastLane: {
    pollSecs: number;
    lastPoll: number;
    status: { feeds: NewsFeedHealth[] };
  };
  telegram?: { enabled?: boolean; channels?: number; lastOk?: number; error?: string | null };
  hackerNews?: { enabled?: boolean; lastOk?: number; error?: string | null };
  polymarket?: {
    enabled?: boolean;
    trackedMarkets?: number;
    shocksEmitted?: number;
    lastPoll?: number;
    error?: string | null;
    topMarkets?: { question: string; yesProb?: number; change15mPts?: number; liquidityUsd?: number }[];
  };
  worldMonitor?: { enabled?: boolean; degraded?: boolean; lastPoll?: number; error?: string | null };
  llm: { usedThisHour: number; maxPerHour: number; priorityReserve: number };
  sinceStart: {
    itemsStored: number;
    storiesMade: number;
    storiesClassified: number;
    eventsOpened: number;
    eventsConfirmed: number;
    earlyAlertsSent: number;
  };
  macro?: {
    verdict?: string;
    fearGreed?: number;
    stablecoins?: { symbol: string; price: number; depegPct: number }[];
  } | null;
}

export interface NewsEvalBucket {
  count: number;
  graded1h?: number;
  hitRate1h?: number | null;
  avgDirRet1hPct?: number | null;
  graded4h?: number;
  hitRate4h?: number | null;
  avgDirRet4hPct?: number | null;
}

export interface NewsEvalData {
  hours: number;
  total: number;
  confirmed: NewsEvalBucket;
  expired?: NewsEvalBucket;
  byCategory?: Record<string, NewsEvalBucket>;
  byLane?: Record<string, NewsEvalBucket>;
  baseline1hUpRate?: number | null;
  medianLatencyMs?: number | null;
}

export interface NewsEventRow {
  id: number;
  storyId: number;
  coin: string;
  at: number;
  priceT0: number;
  direction: string;
  magnitude: number;
  relevanceP: number;
  category: string;
  fastLane: boolean;
  state: string;
  tapeConfirmed: boolean;
  headline: string;
  ret15mPct: number | null;
  ret1hPct: number | null;
  ret4hPct: number | null;
  sourceCount: number;
}

export interface VisualVerifyResponse {
  coin: string;
  minutes: number;
  price: number | null;
  pngBytes: number;
  heatmapUrl: string;
  deterministic: { bias: string; score: number; anomalyCount: number };
  visual: {
    model: string;
    latencyMs: number;
    visualRegime: string;
    visualRegimeP: number;
    liquiditySweepDetected: number;
    structureAlignment: number;
    cleanVisualSetup: number;
  };
  summary: string;
}

export function buildNewsStoriesPath(minScore: number, hours = 24, now = Date.now()): string {
  return `/api/news/stories?minScore=${minScore}&limit=100&since=${now - hours * 3_600_000}`;
}

export function buildNewsEventsPath(hours = 72, coin?: string, now = Date.now()): string {
  return `/api/news/events?since=${now - hours * 3_600_000}${coin ? `&coin=${encodeURIComponent(coin)}` : ''}`;
}

/** Summarize lane health cleanly for the NewsPanel status tab and tests. */
export function summarizeFeedHealth(feeds: readonly NewsFeedHealth[]): { ok: number; failing: NewsFeedHealth[] } {
  const failing = feeds.filter((f) => Boolean(f.error));
  return { ok: feeds.length - failing.length, failing };
}
