/**
 * Liquidations straight from the exchanges besides Binance and Bybit, for a
 * coin the server does not follow: OKX, Bitget, Gate, HTX, Bitfinex, Lighter,
 * Aster, Deribit and Kraken, as the server reads them for the coins it does
 * (bins/server/src/liquidations.rs). BingX, BloFin, Bitstamp and Hyperliquid
 * publish none. Every hit leaves here in coins, at the price it filled: a
 * contract on OKX and Gate is turned into coins, Bitget's dollars too. Loaded
 * with the first such coin a tape or a chart shows; the page's own sockets.
 */
import { Connection, num, type Json, type Protocol, type StreamListener } from '../engine/streams';
import type { Venue } from './markets';
import { nativeOf } from './native';
import { parseMarket } from './markets';

/** The venues read here: Binance and Bybit stay on the streams the charts share. */
export const DIRECT: ReadonlySet<string> = new Set(['okx-perp', 'bitget-perp', 'gate-perp', 'htx-perp', 'bitfinex-perp', 'lighter-perp', 'aster-perp', 'deribit-perp', 'kraken-perp']);

type Emit = (topic: string, msg: { kind: 'liquidation'; time: number; price: number; qty: number; long: boolean }) => void;
const rows = (v: unknown): Json[] => (Array.isArray(v) ? (v as Json[]) : v && typeof v === 'object' ? [v as Json] : []);
const ms = (t: number) => (t >= 1e12 ? t : t * 1000);

/** One channel carries every market: subscribed once, never given up while the socket lives. */
const everyMarket = (frame: unknown) => (op: 'subscribe' | 'unsubscribe') => (op === 'subscribe' ? [frame] : []);

const PROTOCOLS: Record<string, () => Protocol> = {
  // Topic: the instrument, `SOL-USDT-SWAP`. Sizes are contracts (`lift` turns them into coins).
  'okx-perp': () => ({
    urls: ['wss://ws.okx.com:8443/ws/v5/public'],
    quiet: true,
    heartbeat: 'ping',
    topic: (spec) => spec.symbol,
    frames: everyMarket({ op: 'subscribe', args: [{ channel: 'liquidation-orders', instType: 'SWAP' }] }),
    read(m, emit: Emit) {
      if ((m.arg as Json | undefined)?.channel !== 'liquidation-orders') return;
      for (const pair of rows(m.data)) {
        for (const d of rows(pair.details)) emit(String(pair.instId), { kind: 'liquidation', time: num(d.ts), price: num(d.bkPx), qty: num(d.sz), long: d.side === 'sell' });
      }
    },
  }),
  // Topic: `SOLUSDT`. `amount` is dollars.
  'bitget-perp': () => ({
    urls: ['wss://ws.bitget.com/v3/ws/public'],
    quiet: true,
    heartbeat: 'ping',
    topic: (spec) => spec.symbol,
    frames: everyMarket({ op: 'subscribe', args: [{ instType: 'usdt-futures', topic: 'liquidation' }] }),
    read(m, emit: Emit) {
      if ((m.arg as Json | undefined)?.topic !== 'liquidation') return;
      for (const d of rows(m.data)) {
        const price = num(d.price);
        emit(String(d.symbol), { kind: 'liquidation', time: num(d.ts), price, qty: num(d.amount) / price, long: d.side === 'buy' });
      }
    },
  }),
  // Topic: the contract, `SOL_USDT`. A negative size closed a long; sizes are contracts. Its ping carries the time.
  'gate-perp': () => ({
    urls: ['wss://fx-ws.gateio.ws/v4/ws/usdt'],
    quiet: true,
    get heartbeat() {
      return { time: Math.floor(Date.now() / 1000), channel: 'futures.ping' };
    },
    topic: (spec) => spec.symbol,
    frames: (event, topics) => [{ time: Math.floor(Date.now() / 1000), channel: 'futures.public_liquidates', event, payload: topics }],
    read(m, emit: Emit) {
      if (m.channel !== 'futures.public_liquidates' || m.event !== 'update') return;
      for (const d of rows(m.result)) {
        const size = num(d.size);
        emit(String(d.contract), { kind: 'liquidation', time: d.time_ms !== undefined ? num(d.time_ms) : ms(num(d.time)), price: num(d.price), qty: Math.abs(size), long: size < 0 });
      }
    },
  }),
  // Topic: `SOL-USDT`. Gzipped; `amount` is coins. It pings with `{"op":"ping"}`.
  'htx-perp': () => ({
    urls: ['wss://api.hbdm.com/linear-swap-notification'],
    quiet: true,
    topic: (spec) => spec.symbol,
    frames: (op, topics) => topics.map((t) => ({ op: op === 'subscribe' ? 'sub' : 'unsub', topic: `public.${t}.liquidation_orders` })),
    reply: (m) => (m.op === 'ping' ? { op: 'pong', ts: m.ts } : undefined),
    inflate: async (data) => {
      try {
        return await new Response(data.stream().pipeThrough(new DecompressionStream('gzip'))).text();
      } catch {
        return '';
      }
    },
    read(m, emit: Emit) {
      const topic = typeof m.topic === 'string' ? /^public\.(.+)\.liquidation_orders$/.exec(m.topic)?.[1] : undefined;
      if (!topic) return;
      for (const d of rows(m.data)) emit(topic, { kind: 'liquidation', time: num(d.created_at), price: num(d.price), qty: num(d.amount), long: d.direction === 'sell' });
    },
  }),
  // Topic: `tSOLF0:USTF0`. One channel for every position closed out; a row closed by the exchange and not the trader.
  'bitfinex-perp': () => ({
    urls: ['wss://api-pub.bitfinex.com/ws/2'],
    quiet: true,
    topic: (spec) => spec.symbol,
    frames: everyMarket({ event: 'subscribe', channel: 'status', key: 'liq:global' }),
    read(m, emit: Emit) {
      const payload = (m as unknown as unknown[])[1];
      if (!Array.isArray(payload)) return;
      const list = (Array.isArray(payload[0]) ? payload : [payload]) as unknown[][];
      const now = Date.now();
      for (const a of list) {
        if (a[0] !== 'pos' || a[8] || a[10] || a[11]) continue;
        const amount = num(a[5]);
        // The first frame is the last day's: only what is happening now is news.
        if (now - num(a[2]) > 60_000) continue;
        emit(String(a[4]), { kind: 'liquidation', time: num(a[2]), price: num(a[6]), qty: Math.abs(amount), long: amount > 0 });
      }
    },
  }),
  // Topic: the market's number. Its trades carry the liquidations among them.
  'lighter-perp': () => ({
    urls: ['wss://mainnet.zklighter.elliot.ai/stream?readonly=true'],
    quiet: true,
    heartbeat: { type: 'ping' },
    topic: (spec) => spec.symbol,
    frames: (op, topics) => (op === 'subscribe' ? topics.map((id) => ({ type: 'subscribe', channel: `trade/${id}` })) : topics.map((id) => ({ type: 'unsubscribe', channel: `trade/${id}` }))),
    read(m, emit: Emit) {
      if (m.type !== 'update/trade') return;
      for (const t of rows(m.liquidation_trades)) {
        emit(String(t.market_id), { kind: 'liquidation', time: ms(num(t.timestamp)), price: num(t.price), qty: num(t.size), long: num(t.taker_position_size_before) > 0 });
      }
    },
  }),
  // Binance's `forceOrder`, as Aster keeps it: `ap` what it filled at, a forced SELL closes a long.
  'aster-perp': () => ({
    urls: ['wss://fstream.asterdex.com/ws'],
    quiet: true,
    heartbeat: { method: 'LIST_SUBSCRIPTIONS', id: 0 },
    topic: (spec) => spec.symbol.toLowerCase(),
    frames: (op, topics) => [{ method: op.toUpperCase(), params: topics.map((t) => `${t}@forceOrder`), id: 1 }],
    read(m, emit: Emit) {
      if (m.e !== 'forceOrder') return;
      const o = m.o as Json;
      const price = num(o.ap) > 0 ? num(o.ap) : num(o.p);
      emit(String(o.s).toLowerCase(), { kind: 'liquidation', time: num(o.T), price, qty: num(o.q), long: o.S === 'SELL' });
    },
  }),
  // Its trades mark a liquidation, `T` the taker's, `M` the maker's. Dollars on BTC-PERPETUAL and ETH-PERPETUAL, coins on the USDC ones.
  'deribit-perp': () => ({
    urls: ['wss://www.deribit.com/ws/api/v2'],
    quiet: true,
    heartbeat: { jsonrpc: '2.0', id: 0, method: 'public/test' },
    topic: (spec) => spec.symbol,
    frames: (op, topics) => [{ jsonrpc: '2.0', id: 1, method: `public/${op}`, params: { channels: topics.map((t) => `trades.${t}.100ms`) } }],
    read(m, emit: Emit) {
      if (m.method !== 'subscription') return;
      const p = m.params as Json;
      for (const t of rows(p.data)) {
        if (typeof t.liquidation !== 'string') continue;
        const name = String(t.instrument_name);
        const price = num(t.price);
        const sold = t.direction === 'sell';
        emit(name, { kind: 'liquidation', time: num(t.timestamp), price, qty: name.includes('_') ? num(t.amount) : num(t.amount) / price, long: t.liquidation.includes('T') ? sold : !sold });
      }
    },
  }),
  // Its trade feed marks a liquidation by its type; `PF_SOLUSD`.
  'kraken-perp': () => ({
    urls: ['wss://futures.kraken.com/ws/v1'],
    quiet: true,
    heartbeat: { event: 'ping' },
    topic: (spec) => spec.symbol,
    frames: (event, topics) => [{ event, feed: 'trade', product_ids: topics }],
    read(m, emit: Emit) {
      if (m.feed !== 'trade' || m.type !== 'liquidation') return;
      emit(String(m.product_id), { kind: 'liquidation', time: num(m.time), price: num(m.price), qty: num(m.qty), long: m.side === 'sell' });
    },
  }),
};

/** The coins in one contract, where a size is contracts: asked once a market. */
const contracts = new Map<string, Promise<number>>();
function coinsPer(venue: string, native: string): Promise<number> {
  const url =
    venue === 'okx-perp' ? `https://www.okx.com/api/v5/public/instruments?instType=SWAP&instId=${encodeURIComponent(native)}` : venue === 'gate-perp' ? `https://api.gateio.ws/api/v4/futures/usdt/contracts/${encodeURIComponent(native)}` : '';
  if (!url) return Promise.resolve(1);
  const key = `${venue}:${native}`;
  let size = contracts.get(key);
  if (!size) {
    size = fetch(url)
      .then((r) => r.json())
      .then((b: { data?: { ctVal?: string }[]; quanto_multiplier?: string }) => Number(venue === 'okx-perp' ? b.data?.[0]?.ctVal : b.quanto_multiplier) || 0)
      .catch(() => 0)
      .then((n) => {
        // Not known: asked again next time rather than counting contracts as coins.
        if (!n) contracts.delete(key);
        return n;
      });
    contracts.set(key, size);
  }
  return size;
}

/** A hit older than this on arrival is a replay, not news. */
const STALE_MS = 60_000;

const connections = new Map<string, Connection>();

/**
 * `market`'s liquidations on its exchange, one of `DIRECT`'s: `hit` hears each
 * in coins, `state` the socket. Until the returned call.
 */
export function listen(market: string, hit: (time: number, price: number, qty: number, long: boolean) => void, state: StreamListener['state']): () => void {
  const ref = parseMarket(market);
  const make = ref && PROTOCOLS[ref.venue];
  if (!ref || !make) return () => {};
  let off: (() => void) | null = null;
  let closed = false;
  state('connecting', false);
  void (async () => {
    const native = await nativeOf(market);
    const per = await coinsPer(ref.venue, native);
    if (closed) return;
    if (!per) return state('stalled', false);
    let conn = connections.get(ref.venue);
    if (!conn) {
      conn = new Connection(make());
      connections.set(ref.venue, conn);
    }
    const topic = conn.topic({ kind: 'liquidations', symbol: native }, ref.venue as Venue);
    off = conn.add(
      topic,
      {
        message: (m) => {
          // OKX replays one from the day before to a new subscription: news only if it just happened.
          const time = m.kind === 'liquidation' ? m.time || Date.now() : 0;
          if (m.kind === 'liquidation' && Date.now() - time < STALE_MS && m.price > 0 && m.qty > 0 && Number.isFinite(m.price * m.qty)) hit(time, m.price, m.qty * per, m.long);
        },
        state,
      },
      true,
    );
  })();
  return () => {
    closed = true;
    off?.();
  };
}
