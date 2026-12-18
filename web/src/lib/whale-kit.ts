/**
 * Lazy Whale Watcher live streaming hub (Track 1):
 *  - Cross-venue aggressive prints & multi-level sweeps across all reachable exchanges
 *    for a coin via prints-only `listenPrints()` (auto-respects `reach.ts` geoblock skipping).
 *  - Large liquidations via existing `holdTape()` (`liquidation-tape.ts`).
 *  - Active-market L2 Book resting whale walls, absorption & spoofing via shared `holdFlow()`.
 *  - IndexedDB ring hydration & cross-tab sync via `whale-store.ts`.
 *  - Optional rate-limited audio/desktop alerts via lazy `alert-ring.ts`.
 */
import { createSignal, untrack, type Accessor } from 'solid-js';
import { createStore } from 'solid-js/store';
import type { SocketState } from '../engine/streams';
import { catalog, json as apiJson, type Product } from './api';
import { coinOf } from './liquidation-venues';
import { holdTape, releaseTape, type TapeHit } from './liquidation-tape';
import { parseMarket, VENUES } from './markets';
import { holdFlow, listenPrints, releaseFlow } from './orderflow';
import { resolveOther } from './other-markets';
import { quietUntil, throttled } from './binance-quiet';
import { readAggTrades } from './fp-minutes';
import { formatPrice, formatTurnover } from './format';
import { BookWhaleTracker, CAPTURE_MIN_USD, isNearDuplicate, SweepAggregator } from './whale-detector';
import { onRemoteWhales, persistWhales, readWhales } from './whale-store';
import {
  WHALE_KINDS,
  whaleVenueLabel,
  type HlWhaleSnapshot,
  type WhaleAiAskResponse,
  type WhaleAiStatus,
  type WhaleAiTurn,
  type WhaleBriefSnapshot,
  type WhaleContextSnapshot,
  type WhaleEvent,
  type WhaleKind,
  type WhaleSignalsSnapshot,
  type ConfluenceAlertRecord,
  type DecisionEvalResponse,
  type DecisionMode,
  type DecisionRouterStatus,
  type DecisionTestResponse,
  type TestConfluenceAlertResponse,
} from './whale-types';

const MAX_IN_MEMORY = 6_000;
const MAX_HISTORY_MEMORY = 8_000;
const MAX_SEEN_IDS = 14_000;
const MAX_SEEN_LIQ = 2_000;
const LINGER_MS = 5_000;
const MAX_COIN_VENUES = 14;
const ALERT_COOLDOWN_MS = 10_000;
const BACKFILL_MAX_CALLS = 6;

/** Perpetual venues whose canonical Tradoor symbols are USD-quoted (`BTCUSD`) rather than USDT (`BTCUSDT`). */
const USD_QUOTED_PERP_VENUES: ReadonlySet<string> = new Set([
  'hyperliquid-perp',
  'lighter-perp',
  'kraken-perp',
  'deribit-perp',
  'bitstamp-perp',
]);

export interface CoinVenueInfo {
  venue: string;
  market: string;
  quoteVolume24h: number;
}

const [events, setEvents] = createSignal<WhaleEvent[]>([]);
const [historyEvents, setHistoryEvents] = createSignal<WhaleEvent[]>([]);
const [bucketStore, setBucketStore] = createStore<Record<string, { events: WhaleEvent[]; snapshotAt: number }>>({});
const [historyLoading, setHistoryLoading] = createSignal(false);
const [historyOldestByKey, setHistoryOldestByKey] = createStore<Record<string, number>>({});
const [venueStatus, setVenueStatus] = createStore<Record<string, SocketState>>({});
const [serverLive, setServerLive] = createSignal(false);
const seenIds = new Set<string>();
const historyIds = new Set<string>();
let hydrated = false;
let hydrating: Promise<void> | null = null;
let alertMinUsd = 0;
let lastAlertAt = 0;

/** All live-captured whale events (newest first). */
export const whaleEvents: Accessor<WhaleEvent[]> = events;
/** Historical range-loaded raw whale events (fallback when unbucketed/standalone, newest first). */
export const whaleHistoryEvents: Accessor<WhaleEvent[]> = historyEvents;
/** Server-bucketed per-candle whale history keyed by `whaleBucketKey(...)`. */
export const whaleBuckets = bucketStore;
/** True while a past-candle whale history request or backfill is in flight. */
export const whaleHistoryLoading: Accessor<boolean> = historyLoading;
/** Earliest recorded timestamp (ms) known for a coin or market key. */
export const whaleHistoryOldest = historyOldestByKey;
/** Live socket status by market id (`binance-perp:BTCUSDT`). */
export const whaleVenueStatus = venueStatus;
/** Whether the server 7d history / SSE stream is reachable and active. */
export const whaleServerLive: Accessor<boolean> = serverLive;

export function whaleBucketKey(scope: 'market' | 'coin', market: string, coin: string, minUsd: number, barMs: number): string {
  const bms = Math.max(60_000, Math.min(86_400_000, Math.round(barMs)));
  const qMin = Math.max(CAPTURE_MIN_USD, Math.round(minUsd));
  return `${scope === 'market' ? `m:${market}` : `c:${coin}`}|${qMin}|${bms}`;
}

/** Set the global alert threshold for sound/desktop notifications (0 = muted). */
export function setWhaleAlertThreshold(minUsd: number): void {
  alertMinUsd = minUsd;
}

function maybeAlert(ev: WhaleEvent): void {
  if (alertMinUsd <= 0 || ev.usd < alertMinUsd) return;
  const now = Date.now();
  if (now - lastAlertAt < ALERT_COOLDOWN_MS) return;
  lastAlertAt = now;
  const sideText = ev.side === 'buy' ? 'BUY' : 'SELL';
  const title = `Whale ${ev.kind.toUpperCase()} · ${ev.coin} $${formatTurnover(ev.usd)}`;
  const body = `${sideText} on ${whaleVenueLabel(ev.venue)} @ ${formatPrice(ev.price)}`;
  void import('./alert-ring').then(({ ring }) => {
    ring(now, title, body, () => {});
  });
}

function isValidEvent(raw: unknown): raw is WhaleEvent {
  if (!raw || typeof raw !== 'object') return false;
  const e = raw as Partial<WhaleEvent>;
  return (
    typeof e.id === 'string' &&
    e.id.length > 0 &&
    typeof e.at === 'number' &&
    Number.isFinite(e.at) &&
    typeof e.coin === 'string' &&
    typeof e.market === 'string' &&
    typeof e.venue === 'string' &&
    (e.marketKind === 'spot' || e.marketKind === 'perp' || e.marketKind === 'onchain') &&
    typeof e.kind === 'string' &&
    (WHALE_KINDS as readonly string[]).includes(e.kind as WhaleKind) &&
    (e.side === 'buy' || e.side === 'sell') &&
    typeof e.price === 'number' &&
    Number.isFinite(e.price) &&
    e.price > 0 &&
    typeof e.usd === 'number' &&
    Number.isFinite(e.usd) &&
    e.usd > 0 &&
    typeof e.qty === 'number' &&
    Number.isFinite(e.qty)
  );
}

function rememberSeenId(id: string): void {
  seenIds.add(id);
  if (seenIds.size > MAX_SEEN_IDS) {
    for (const old of seenIds) {
      seenIds.delete(old);
      if (seenIds.size <= MAX_SEEN_IDS) break;
    }
  }
}

function ingest(incoming: readonly WhaleEvent[], persist: boolean): void {
  const existing = events();
  const fresh: WhaleEvent[] = [];
  for (const ev of incoming) {
    if (seenIds.has(ev.id)) continue;
    let dup = false;
    for (const prev of existing) {
      if (Math.abs(prev.at - ev.at) > 15_000) {
        if (prev.at < ev.at - 15_000) break;
        continue;
      }
      if (isNearDuplicate(prev, ev)) {
        dup = true;
        break;
      }
    }
    if (!dup) {
      for (const prev of fresh) {
        if (isNearDuplicate(prev, ev)) {
          dup = true;
          break;
        }
      }
    }
    rememberSeenId(ev.id);
    if (!dup) fresh.push(ev);
  }
  if (fresh.length === 0) return;
  setEvents((prev) => {
    const merged = [...fresh, ...prev].sort((a, b) => b.at - a.at);
    if (merged.length > MAX_IN_MEMORY) {
      const dropped = merged.splice(MAX_IN_MEMORY);
      for (const d of dropped) seenIds.delete(d.id);
    }
    return merged;
  });
  if (persist) {
    persistWhales(fresh);
    for (const ev of fresh) maybeAlert(ev);
  }
}

function ingestHistory(incoming: readonly WhaleEvent[], persist: boolean): void {
  if (incoming.length === 0) return;
  const existing = historyEvents();
  const live = events();
  const liveOldest = live.length > 0 ? live[live.length - 1]!.at : Infinity;
  const fresh: WhaleEvent[] = [];
  for (const ev of incoming) {
    if (historyIds.has(ev.id)) continue;
    let dup = false;
    for (const prev of existing) {
      if (Math.abs(prev.at - ev.at) > 15_000) {
        if (prev.at < ev.at - 15_000) break;
        continue;
      }
      if (isNearDuplicate(prev, ev)) {
        dup = true;
        break;
      }
    }
    if (!dup && ev.at >= liveOldest - 15_000) {
      for (const prev of live) {
        if (Math.abs(prev.at - ev.at) > 15_000) {
          if (prev.at < ev.at - 15_000) break;
          continue;
        }
        if (isNearDuplicate(prev, ev)) {
          dup = true;
          break;
        }
      }
    }
    if (!dup) {
      for (const prev of fresh) {
        if (isNearDuplicate(prev, ev)) {
          dup = true;
          break;
        }
      }
    }
    historyIds.add(ev.id);
    if (!dup) fresh.push(ev);
  }
  if (fresh.length === 0) return;
  setHistoryEvents((prev) => {
    const merged = [...fresh, ...prev].sort((a, b) => b.at - a.at);
    if (merged.length > MAX_HISTORY_MEMORY) {
      const dropped = merged.splice(MAX_HISTORY_MEMORY);
      for (const d of dropped) historyIds.delete(d.id);
    }
    return merged;
  });
  if (persist) persistWhales(fresh);
}

onRemoteWhales((list) => ingest(list, false));

export function hydrateWhales(): Promise<void> {
  if (hydrated) return Promise.resolve();
  hydrating ??= readWhales()
    .then((rows) => {
      hydrated = true;
      ingest(rows, false);
      ingestHistory(rows, false);
    })
    .catch(() => {
      hydrated = true;
    });
  return hydrating;
}

/** Resolve the normalized coin symbol for any canonical Tradoor market id. */
export function whaleCoinOf(market: string, products?: readonly Product[]): string {
  const ref = parseMarket(market);
  if (!ref) return 'BTC';
  const prod = products?.find((p) => p.market === market);
  if (prod) return coinOf(prod.base).replace(/x10{2,}$/, '');
  const stripped = ref.symbol.replace(/(USDT|USDC|USD|PERP|-SWAP|-PERP|-USD|-USDT)$/i, '');
  return coinOf(stripped || ref.symbol).replace(/x10{2,}$/, '');
}

/** Resolve all reachable spot & perp markets for `market`'s coin across Tradoor's venues, sorted by 24h volume. */
export function coinMarkets(market: string, products: readonly Product[]): CoinVenueInfo[] {
  const out: CoinVenueInfo[] = [];
  const seen = new Set<string>();
  const byMarket = new Map(products.map((p) => [p.market, p]));
  for (const venue of VENUES) {
    if (venue === 'index') continue;
    const resolved = resolveOther(venue, market, products);
    if (!resolved || seen.has(resolved)) continue;
    seen.add(resolved);
    out.push({
      venue,
      market: resolved,
      quoteVolume24h: byMarket.get(resolved)?.quoteVolume24h ?? 0,
    });
  }
  // Always ensure the requested market itself is first if valid.
  const ownRef = parseMarket(market);
  if (ownRef && ownRef.venue !== 'index' && !seen.has(market)) {
    out.unshift({ venue: ownRef.venue, market, quoteVolume24h: Number.POSITIVE_INFINITY });
  }
  out.sort((a, b) => (a.market === market ? -1 : b.market === market ? 1 : b.quoteVolume24h - a.quoteVolume24h));
  return out.slice(0, MAX_COIN_VENUES);
}

// ---------------------------------------------------------------- Coin print + liq subscriptions

interface CoinWatcher {
  coin: string;
  anchorMarket: string;
  users: number;
  linger: ReturnType<typeof setTimeout> | undefined;
  venues: Accessor<CoinVenueInfo[]>;
  close(): void;
}

const coinWatchers = new Map<string, CoinWatcher>();

function openCoinWatcher(coin: string, anchorMarket: string): CoinWatcher {
  const [venues, setVenues] = createSignal<CoinVenueInfo[]>([]);
  const offs: (() => void)[] = [];
  let closed = false;
  let catalogProducts: readonly Product[] = [];
  const liqMarketCache = new Map<string, string>();

  const agg = new SweepAggregator((ev) => ingest([ev], true), { minUsd: CAPTURE_MIN_USD });
  const flushTimer = setInterval(() => agg.flushExpired(), 140);
  offs.push(() => {
    clearInterval(flushTimer);
    agg.flushAll();
  });

  // 1) Cross-venue prints-only subscriptions across reachable spot & perp venues.
  void catalog()
    .then((c) => {
      catalogProducts = c.products;
      liqMarketCache.clear();
      return coinMarkets(anchorMarket, c.products);
    })
    .catch(() => {
      const ref = parseMarket(anchorMarket);
      return ref && ref.venue !== 'index' ? [{ venue: ref.venue, market: anchorMarket, quoteVolume24h: 0 }] : [];
    })
    .then((list) => {
      if (closed) return;
      setVenues(list);
      for (const item of list) liqMarketCache.set(item.venue, item.market);
      for (const item of list) {
        setVenueStatus(item.market, 'connecting');
        offs.push(
          listenPrints(item.market, {
            print: (time, price, qty, buy) => {
              // Server `whale_dex` is the single authoritative Lighter whale source (with `lighter#<id>` attribution) when SSE is live.
              if (item.venue !== 'lighter-perp' || !whaleServerLive()) {
                agg.push(item.market, coin, time, price, qty, buy);
              }
              // Forward active-market prints to any live BookWhaleTracker on that market.
              bookTrackers.get(item.market)?.tracker.notePrint(time, price, qty, buy);
            },
            state: (st) => setVenueStatus(item.market, st),
          }),
        );
      }
    });

  // 2) Cross-exchange big liquidations via existing liquidation-tape singleton.
  const tape = holdTape(anchorMarket);
  const seenLiq = new Set<string>();
  const resolveLiqMarket = (venue: string): string => {
    const cached = liqMarketCache.get(venue);
    if (cached) return cached;
    const fromVenues = venues().find((v) => v.venue === venue)?.market;
    if (fromVenues) {
      liqMarketCache.set(venue, fromVenues);
      return fromVenues;
    }
    if (catalogProducts.length > 0) {
      const resolved = resolveOther(venue, anchorMarket, catalogProducts);
      if (resolved) {
        liqMarketCache.set(venue, resolved);
        return resolved;
      }
    }
    const fallback = USD_QUOTED_PERP_VENUES.has(venue)
      ? `${venue}:${coin}USD`
      : tape.ticker.endsWith('USD') && !tape.ticker.endsWith('USDT') && !tape.ticker.endsWith('USDC')
        ? `${venue}:${coin}USDT`
        : `${venue}:${tape.ticker}`;
    if (catalogProducts.length > 0) liqMarketCache.set(venue, fallback);
    return fallback;
  };
  const syncLiqs = () => {
    const list: TapeHit[] = tape.hits();
    const fresh: WhaleEvent[] = [];
    for (const h of list) {
      if (h.usd < CAPTURE_MIN_USD) continue;
      if (h.venue === 'lighter-perp' && whaleServerLive()) continue;
      const id = `liq:${h.key}`;
      if (seenLiq.has(id)) continue;
      seenLiq.add(id);
      if (seenLiq.size > MAX_SEEN_LIQ) {
        for (const old of seenLiq) {
          seenLiq.delete(old);
          if (seenLiq.size <= MAX_SEEN_LIQ) break;
        }
      }
      fresh.push({
        id,
        at: h.time,
        coin,
        market: resolveLiqMarket(h.venue),
        venue: h.venue,
        marketKind: 'perp',
        kind: 'liquidation',
        side: h.long ? 'sell' : 'buy',
        price: h.price,
        usd: h.usd,
        qty: h.qty,
        label: h.long ? 'Long liquidated' : 'Short liquidated',
      });
    }
    if (fresh.length > 0) ingest(fresh, true);
  };
  syncLiqs();
  const liqTimer = setInterval(syncLiqs, 1_000);
  offs.push(() => {
    clearInterval(liqTimer);
    releaseTape(tape);
  });

  // 3) Server 7d history backfill (best-effort; silently skipped if standalone/offline).
  void apiJson<{ tracked?: boolean; oldestAt?: number | null; events?: unknown[] }>(`/api/whales?coin=${encodeURIComponent(coin)}&limit=1000`)
    .then((res) => {
      if (closed || !res.tracked) return;
      setServerLive(true);
      if (typeof res.oldestAt === 'number' && Number.isFinite(res.oldestAt)) {
        setHistoryOldestByKey(coin, res.oldestAt);
      }
      const valid = (res.events ?? []).filter(isValidEvent);
      if (valid.length > 0) {
        ingest(valid, false);
        ingestHistory(valid, false);
      }
    })
    .catch(() => {});

  // 4) Server live SSE stream (carries server-detected Binance L2 walls/spoofs & region-blocked venues).
  // Deferred onto a microtask so any sibling idle coin watchers finish reclaiming before opening a new SSE slot.
  if (typeof EventSource !== 'undefined') {
    let es: EventSource | null = null;
    queueMicrotask(() => {
      if (closed) return;
      es = new EventSource(`/api/whales/live?coin=${encodeURIComponent(coin)}`);
      es.addEventListener('open', () => {
        if (!closed) setServerLive(true);
      });
      es.addEventListener('whale', (e) => {
        if (closed) return;
        try {
          const parsed = JSON.parse((e as MessageEvent).data) as unknown;
          if (isValidEvent(parsed)) ingest([parsed], true);
        } catch {
          // ignore malformed frame
        }
      });
    });
    offs.push(() => {
      es?.close();
      es = null;
    });
  }

  return {
    coin,
    anchorMarket,
    users: 0,
    linger: undefined,
    venues,
    close: () => {
      closed = true;
      for (const off of offs.splice(0)) off();
    },
  };
}

let reclaimScheduled = false;
function scheduleIdleWatcherReclaim(keepCoin: string): void {
  if (reclaimScheduled) return;
  reclaimScheduled = true;
  queueMicrotask(() => {
    reclaimScheduled = false;
    untrack(() => {
      for (const [idleCoin, idle] of coinWatchers) {
        if (idle.users === 0 && idleCoin !== keepCoin) {
          clearTimeout(idle.linger);
          idle.close();
          coinWatchers.delete(idleCoin);
        }
      }
    });
  });
}

/**
 * Hold cross-venue whale watching (prints, sweeps & big liquidations) for `market`'s coin.
 * Returns the resolved venue accessor and a release callback (with 5s linger on last user).
 */
export function holdWhaleCoin(market: string, coinHint?: string): { coin: string; venues: Accessor<CoinVenueInfo[]>; release(): void } {
  const coin = coinHint || whaleCoinOf(market);
  const w = untrack(() => {
    void hydrateWhales();
    let existing = coinWatchers.get(coin);
    if (!existing) {
      scheduleIdleWatcherReclaim(coin);
      existing = openCoinWatcher(coin, market);
      coinWatchers.set(coin, existing);
    }
    clearTimeout(existing.linger);
    existing.users += 1;
    return existing;
  });
  let released = false;
  return {
    coin,
    venues: w.venues,
    release: () => {
      if (released) return;
      released = true;
      const cur = coinWatchers.get(coin);
      if (!cur || cur !== w) return;
      cur.users = Math.max(0, cur.users - 1);
      if (cur.users > 0) return;
      cur.linger = setTimeout(() => {
        if (cur.users > 0 || coinWatchers.get(coin) !== cur) return;
        untrack(() => {
          cur.close();
          coinWatchers.delete(coin);
        });
      }, LINGER_MS);
    },
  };
}

// ---------------------------------------------------------------- Active-market L2 Book wall/absorption/spoof tracker

interface BookEntry {
  tracker: BookWhaleTracker;
  users: number;
  linger: ReturnType<typeof setTimeout> | undefined;
  close(): void;
}

const SERVER_BOOK_MARKETS: ReadonlySet<string> = new Set([
  'binance-perp:BTCUSDT',
  'binance-perp:ETHUSDT',
  'binance-perp:SOLUSDT',
]);

const bookTrackers = new Map<string, BookEntry>();

/**
 * Attach L2 Book whale-wall / absorption / spoof detection to one active market,
 * sharing the existing `holdFlow(market)` socket with DOM/Heatmap/Tape.
 */
export function holdWhaleBook(market: string, coinHint?: string): () => void {
  const ref = parseMarket(market);
  if (!ref || ref.venue === 'index') return () => {};
  let entry = bookTrackers.get(market);
  if (!entry) {
    const coin = coinHint || whaleCoinOf(market);
    const flow = holdFlow(market);
    const tracker = new BookWhaleTracker(market, coin);
    const timer = setInterval(() => {
      if (flow.state.book !== 'live') return;
      // Server BookWallTracker streams 1000-level Binance Perp BTC/ETH/SOL books over SSE.
      if (whaleServerLive() && SERVER_BOOK_MARKETS.has(market)) return;
      tracker.sample(flow.book, Date.now(), (ev) => ingest([ev], true));
    }, 1_000);
    entry = {
      tracker,
      users: 0,
      linger: undefined,
      close: () => {
        clearInterval(timer);
        releaseFlow(flow, 10_000);
      },
    };
    bookTrackers.set(market, entry);
  }
  clearTimeout(entry.linger);
  entry.users += 1;
  let released = false;
  return () => {
    if (released) return;
    released = true;
    const cur = bookTrackers.get(market);
    if (!cur || cur !== entry) return;
    cur.users = Math.max(0, cur.users - 1);
    if (cur.users > 0) return;
    cur.linger = setTimeout(() => {
      cur.close();
      bookTrackers.delete(market);
    }, 30_000);
  };
}

/**
 * Register external/add-on WhaleEvents (Track 2 on-chain flows, GMX/Lighter/Hyperliquid
 * whale plugins) directly into the unified WhaleEvent bus.
 */
export function publishWhaleEvents(list: readonly WhaleEvent[]): void {
  ingest(list, true);
}

// ---------------------------------------------------------------- Past-candle range history loader & polite aggTrades backfill

interface RangeCoverage {
  from: number;
  to: number;
  minUsd: number;
  at: number;
}

const fetchedRanges = new Map<string, RangeCoverage[]>();
const backfilledTargets = new Set<string>();
let activeRangeLoads = 0;

function isRangeCovered(key: string, from: number, to: number, minUsd: number, now: number): boolean {
  const spans = fetchedRanges.get(key);
  if (!spans) return false;
  // Re-check live right edge every 15s so newly closed candles get exact server SQL aggregates;
  // historical left pans stay cached for 2m.
  const ttl = to >= now - 120_000 ? 15_000 : 120_000;
  return spans.some((s) => s.minUsd <= minUsd && s.from <= from && s.to >= to && now - s.at < ttl);
}

function recordRangeCovered(key: string, from: number, to: number, minUsd: number, now: number): void {
  const spans = fetchedRanges.get(key) ?? [];
  spans.push({ from, to, minUsd, at: now });
  if (spans.length > 24) spans.splice(0, spans.length - 24);
  fetchedRanges.set(key, spans);
}

/**
 * Polite, capped backward backfill of recent Binance `aggTrades` when server history
 * is absent or starts after the user's visible candles (fresh server or standalone mode).
 * Respects `binance-quiet.ts` backoff and runs trades through `SweepAggregator`.
 */
async function backfillRecentBinanceWhales(
  market: string,
  coin: string,
  minUsd: number,
  from: number,
  to: number,
): Promise<void> {
  const ref = parseMarket(market);
  if (!ref) return;
  let venue: 'binance-perp' | 'binance-spot';
  let symbol: string;
  if (ref.venue === 'binance-perp' || ref.venue === 'binance-spot') {
    venue = ref.venue;
    symbol = ref.symbol;
  } else {
    venue = 'binance-perp';
    symbol = `${coin}USDT`;
  }
  const targetMarket = `${venue}:${symbol}`;
  const bucketKey = `${targetMarket}:${Math.floor(to / (15 * 60_000))}`;
  if (backfilledTargets.has(bucketKey)) return;
  backfilledTargets.add(bucketKey);
  if (backfilledTargets.size > 48) {
    const first = backfilledTargets.values().next().value;
    if (first !== undefined) backfilledTargets.delete(first);
  }

  const hosts =
    venue === 'binance-perp'
      ? ['https://fapi.binance.com/fapi/v1/aggTrades']
      : ['https://data-api.binance.vision/api/v3/aggTrades', 'https://api.binance.com/api/v3/aggTrades'];
  const paceMs = venue === 'binance-perp' ? 650 : 300;
  const collected: WhaleEvent[] = [];
  const floor = Math.max(CAPTURE_MIN_USD, Math.min(minUsd, 50_000));

  let cursorEnd = Math.min(to, Date.now());
  let nextFromId: number | null = null;
  let calls = 0;

  while (calls < BACKFILL_MAX_CALLS && cursorEnd > from) {
    let page: ReturnType<typeof readAggTrades> | null = null;
    for (const host of hosts) {
      const hostName = new URL(host).host;
      if (quietUntil(hostName)) return;
      const qs =
        nextFromId !== null
          ? `symbol=${encodeURIComponent(symbol)}&fromId=${nextFromId}&limit=1000`
          : `symbol=${encodeURIComponent(symbol)}&endTime=${Math.floor(cursorEnd)}&limit=1000`;
      const directUrl = `${host}?${qs}`;
      const urls = [directUrl, `/api/relay/rest?url=${encodeURIComponent(directUrl)}`];
      for (const reqUrl of urls) {
        try {
          const res = await fetch(reqUrl, { signal: AbortSignal.timeout(6_000) });
          calls += 1;
          if (res.status === 418 || res.status === 429) {
            throttled(hostName, res.status);
            return;
          }
          if (res.ok) {
            page = readAggTrades(await res.json());
            break;
          }
        } catch {
          // try relay / alternate host
        }
      }
      if (page) break;
    }
    if (!page || page.length === 0) break;

    const agg = new SweepAggregator((ev) => collected.push(ev), { minUsd: floor });
    for (const t of page) {
      if (t.time >= from && t.time <= to) {
        agg.push(targetMarket, coin, t.time, t.price, t.qty, t.buy, t.time);
      }
    }
    agg.flushAll();

    const first = page[0]!;
    if (first.time <= from || page.length < 1000 || first.id <= 1000) break;
    cursorEnd = first.time - 1;
    nextFromId = Math.max(0, first.id - 1000);
    await new Promise((r) => setTimeout(r, paceMs));
  }

  if (collected.length > 0) {
    ingestHistory(collected, true);
    let earliest = collected[0]!.at;
    for (const e of collected) if (e.at < earliest) earliest = e.at;
    const prev = historyOldestByKey[coin];
    if (prev === undefined || earliest < prev) setHistoryOldestByKey(coin, earliest);
  }
}

/**
 * Load historical whale events covering the chart's visible time range `[from, to]`.
 * Requests server-side SQL candle-bucketed history (`bucketMs`) so high-volume coins
 * like BTC render every past candle across days in one fast query, falling back to
 * polite Binance `aggTrades` backfill when server history is unavailable or has gaps.
 */
export async function loadWhaleRange(opts: {
  coin: string;
  market: string;
  scope: 'market' | 'coin';
  minUsd: number;
  from: number;
  to: number;
  barMs?: number;
}): Promise<void> {
  if (!Number.isFinite(opts.from) || !Number.isFinite(opts.to) || opts.to <= opts.from) return;
  const now = Date.now();
  const barMs = Math.max(60_000, Math.min(86_400_000, Math.round(opts.barMs ?? 60_000)));
  const span = opts.to - opts.from;
  const pad = Math.min(Math.max(span * 0.35, barMs * 4, 10 * 60_000), 24 * 3_600_000);
  const until = Math.min(now, Math.ceil(opts.to + pad));
  // Cap per-query bar span (<= 350 bars) so switching 15m -> 1m never scans a stale 26h window.
  const rawSince = Math.max(0, Math.floor((opts.from - pad) / barMs) * barMs);
  const since = Math.max(rawSince, Math.floor(Math.max(0, until - barMs * 350) / barMs) * barMs);
  if (until <= since) return;

  const queryMin = Math.max(CAPTURE_MIN_USD, Math.round(opts.minUsd));
  const bKey = whaleBucketKey(opts.scope, opts.market, opts.coin, queryMin, barMs);
  if (isRangeCovered(bKey, opts.from, Math.min(opts.to, now), queryMin, now)) return;

  activeRangeLoads += 1;
  setHistoryLoading(true);
  try {
    const params = new URLSearchParams({
      minUsd: String(queryMin),
      since: String(since),
      until: String(until),
      bucketMs: String(barMs),
      limit: '1500',
    });
    if (opts.scope === 'market') params.set('market', opts.market);
    else params.set('coin', opts.coin);

    let serverOldest: number | null = null;
    let tracked = false;
    let gotCount = 0;
    try {
      const res = await apiJson<{
        tracked?: boolean;
        bucketed?: boolean;
        now?: number;
        oldestAt?: number | null;
        events?: unknown[];
      }>(`/api/whales?${params.toString()}`);
      tracked = res.tracked === true;
      if (tracked) setServerLive(true);
      if (typeof res.oldestAt === 'number' && Number.isFinite(res.oldestAt)) {
        serverOldest = res.oldestAt;
        setHistoryOldestByKey(opts.coin, res.oldestAt);
      }
      const valid = (res.events ?? []).filter(isValidEvent);
      gotCount = valid.length;
      if (res.bucketed) {
        const snapAt = typeof res.now === 'number' && Number.isFinite(res.now) ? res.now : Date.now();
        const prev = bucketStore[bKey];
        const byId = new Map<string, WhaleEvent>();
        if (prev) {
          for (const e of prev.events) {
            // Drop stale non-agg resting walls on refresh; keep all prior candle buckets outside this window.
            if (e.kind === 'wall' && until >= now - 10 * 60_000) continue;
            byId.set(e.id, e);
          }
        }
        for (const e of valid) byId.set(e.id, e);
        const merged = [...byId.values()].sort((a, b) => b.at - a.at).slice(0, 2_500);
        setBucketStore(bKey, {
          events: merged,
          snapshotAt: Math.max(prev?.snapshotAt ?? 0, snapAt),
        });
      } else if (valid.length > 0) {
        ingestHistory(valid, false);
        ingest(valid, false);
      }
      recordRangeCovered(bKey, since, until, queryMin, Date.now());
    } catch {
      // Standalone / offline mode: fall through to polite recent aggTrades backfill.
    }

    // If standalone or fresh server has no stored events for the recent portion of the view, backfill recent aggTrades.
    const needsBackfill = (!tracked || serverOldest === null || opts.from < serverOldest - 60_000) && gotCount < 30;
    const recentEnough = until >= now - 6 * 3_600_000;
    if (needsBackfill && recentEnough) {
      const backfillEnd = serverOldest !== null && serverOldest < until ? serverOldest : until;
      await backfillRecentBinanceWhales(opts.market, opts.coin, queryMin, Math.max(since, backfillEnd - 2 * 3_600_000), backfillEnd);
    }
  } finally {
    activeRangeLoads = Math.max(0, activeRangeLoads - 1);
    if (activeRangeLoads === 0) setHistoryLoading(false);
  }
}

export interface WhaleWatchEntry {
  coin: string;
  thresholdUsd: number;
  notify: boolean;
}

export interface WhaleWatchesState {
  telegramConfigured: boolean;
  telegramLinked: boolean;
  minThresholdUsd: number;
  cooldownMs: number;
  watches: WhaleWatchEntry[];
}

export function fetchWhaleWatches(): Promise<WhaleWatchesState> {
  return apiJson<WhaleWatchesState>('/api/whales/watch');
}

export function saveWhaleWatch(coin: string, thresholdUsd: number, notify: boolean): Promise<WhaleWatchEntry> {
  return apiJson<WhaleWatchEntry>(`/api/whales/watch/${encodeURIComponent(coin)}`, {
    method: 'PUT',
    body: { thresholdUsd, notify },
  });
}

export function fetchWhalePositions(coin?: string): Promise<HlWhaleSnapshot> {
  const qs = coin ? `?coin=${encodeURIComponent(coin)}` : '';
  return apiJson<HlWhaleSnapshot>(`/api/whales/positions${qs}`);
}

export function fetchWhaleSignals(coin?: string): Promise<WhaleSignalsSnapshot> {
  const qs = coin ? `?coin=${encodeURIComponent(coin)}` : '';
  return apiJson<WhaleSignalsSnapshot>(`/api/whales/signals${qs}`);
}

export function fetchWhaleContext(coin: string, windowMin = 15): Promise<WhaleContextSnapshot> {
  const params = new URLSearchParams({ coin, windowMin: String(windowMin) });
  return apiJson<WhaleContextSnapshot>(`/api/whales/context?${params.toString()}`);
}

export function fetchWhaleBrief(coin: string, windowMin = 15): Promise<WhaleBriefSnapshot> {
  const params = new URLSearchParams({ coin, windowMin: String(windowMin) });
  return apiJson<WhaleBriefSnapshot>(`/api/whales/brief?${params.toString()}`);
}

export async function fetchWhaleBriefMarkdown(coin: string, windowMin = 15): Promise<string> {
  const params = new URLSearchParams({ coin, windowMin: String(windowMin), format: 'markdown' });
  const res = await fetch(`/api/whales/brief?${params.toString()}`);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.text();
}

export function fetchWhaleAiStatus(): Promise<WhaleAiStatus> {
  return apiJson<WhaleAiStatus>('/api/whales/ai/status');
}

export function fetchConfluenceAlerts(coin?: string, limit = 15): Promise<{ now: number; cooldownMin: number; alerts: ConfluenceAlertRecord[] }> {
  const params = new URLSearchParams({ limit: String(limit) });
  if (coin) params.set('coin', coin);
  return apiJson(`/api/whales/confluence-alerts?${params.toString()}`);
}

export function askWhaleAi(req: {
  coin: string;
  windowMin: number;
  question: string;
  provider?: string;
  includeScan?: boolean;
  history?: Pick<WhaleAiTurn, 'role' | 'content'>[];
}): Promise<WhaleAiAskResponse> {
  return apiJson<WhaleAiAskResponse>('/api/whales/ai/ask', {
    method: 'POST',
    body: req,
  });
}

export function sendTestConfluenceAlert(coin: string, windowMin = 15, provider?: string): Promise<TestConfluenceAlertResponse> {
  return apiJson<TestConfluenceAlertResponse>('/api/whales/confluence-alerts/test', {
    method: 'POST',
    body: { coin, windowMin, ...(provider && provider !== 'auto' ? { provider } : {}) },
  });
}

export function fetchDecisionEval(hours = 72, coin?: string): Promise<DecisionEvalResponse> {
  const q = new URLSearchParams({ hours: String(hours) });
  if (coin) q.set('coin', coin.toUpperCase());
  return apiJson<DecisionEvalResponse>(`/api/whales/decisions/eval?${q.toString()}`);
}

export function runDecisionTest(coin: string, windowMin = 15, record = true): Promise<DecisionTestResponse> {
  return apiJson<DecisionTestResponse>('/api/whales/decisions/test', {
    method: 'POST',
    body: { coin, windowMin, record },
  });
}

export function setDecisionMode(mode: DecisionMode): Promise<{ mode: DecisionMode; status: DecisionRouterStatus }> {
  return apiJson<{ mode: DecisionMode; status: DecisionRouterStatus }>('/api/whales/decisions/mode', {
    method: 'PATCH',
    body: { mode },
  });
}
