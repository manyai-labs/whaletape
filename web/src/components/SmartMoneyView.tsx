/** Smart Money Leaderboard & Live Wallet Inspector (lazy-loaded). */

import { createEffect, createMemo, createSignal, For, onCleanup, onMount, Show } from 'solid-js';
import { formatPrice, formatTurnover, priceDecimals } from '../lib/format';
import { Icon } from '../lib/icons';
import { toast } from '../lib/toasts';
import { formatClock } from '../lib/timezone';
import {
  deleteWalletWatch,
  fetchSmartLeaderboard,
  fetchWalletProfile,
  fetchWalletWatches,
  saveWalletWatch,
  shortWallet,
} from '../lib/whale-intel-api';
import type {
  LeaderboardSort,
  LeaderboardWindow,
  SmartLeaderboardSnapshot,
  SmartWalletRow,
  WalletProfileSnapshot,
} from '../lib/whale-intel-types';
import './intel.css';

export interface SmartMoneyViewProps {
  onJumpCoin?(coin: string): void;
  onBacktestWallet?(wallet: string, label?: string): void;
  compact?: boolean;
}

const WINDOWS: readonly { id: LeaderboardWindow; label: string }[] = [
  { id: 'day', label: '24h' },
  { id: 'week', label: '7d' },
  { id: 'month', label: '30d' },
  { id: 'allTime', label: 'All' },
];

const SORTS: readonly { id: LeaderboardSort; label: string }[] = [
  { id: 'score', label: 'Smart Score' },
  { id: 'pnl', label: 'PnL' },
  { id: 'roi', label: 'ROI' },
  { id: 'volume', label: 'Volume' },
  { id: 'accountValue', label: 'Equity' },
];

const EQUITY_FILTERS = [
  { value: 0, label: 'Any Equity' },
  { value: 100_000, label: '≥ $100K' },
  { value: 500_000, label: '≥ $500K' },
  { value: 1_000_000, label: '≥ $1M' },
  { value: 5_000_000, label: '≥ $5M' },
] as const;

const fmtSigned = (v: number): string => `${v >= 0 ? '+' : '-'}$${formatTurnover(Math.abs(v))}`;
const fmtPct = (v: number): string => `${v >= 0 ? '+' : ''}${(v * 100).toFixed(1)}%`;
const RESERVED_FOLLOW_WORDS = new Set(['off', 'stop', 'remove', 'delete', 'mute', 'unfollow']);

export default function SmartMoneyView(props: SmartMoneyViewProps) {
  const [win, setWin] = createSignal<LeaderboardWindow>('month');
  const [sort, setSort] = createSignal<LeaderboardSort>('score');
  const [minEq, setMinEq] = createSignal(0);
  const [query, setQuery] = createSignal('');
  const [snap, setSnap] = createSignal<SmartLeaderboardSnapshot | null>(null);
  const [loading, setLoading] = createSignal(false);
  const [error, setError] = createSignal<string | null>(null);

  const [followed, setFollowed] = createSignal<Set<string>>(new Set());
  const [toggling, setToggling] = createSignal<Set<string>>(new Set());

  const [expanded, setExpanded] = createSignal<string | null>(null);
  const [profile, setProfile] = createSignal<WalletProfileSnapshot | null>(null);
  const [profileLoading, setProfileLoading] = createSignal(false);

  let disposed = false;
  let lbSeq = 0;
  let profileSeq = 0;
  onCleanup(() => {
    disposed = true;
  });

  const loadLeaderboard = async () => {
    const seq = ++lbSeq;
    setLoading(true);
    setError(null);
    try {
      const data = await fetchSmartLeaderboard({
        window: win(),
        sort: sort(),
        minEquity: minEq(),
        limit: 50,
        q: query(),
      });
      if (disposed || seq !== lbSeq) return;
      setSnap(data);
    } catch (e) {
      if (disposed || seq !== lbSeq) return;
      setError(e instanceof Error ? e.message : 'Could not load Smart Money Leaderboard');
    } finally {
      if (!disposed && seq === lbSeq) setLoading(false);
    }
  };

  const loadWatches = async () => {
    try {
      const res = await fetchWalletWatches();
      if (disposed) return;
      setFollowed(new Set(res.watches.filter((w) => w.notify).map((w) => w.wallet.toLowerCase())));
    } catch {
      // Optional when offline or server disabled
    }
  };

  onMount(() => {
    void loadWatches();
  });

  createEffect(() => {
    win();
    sort();
    minEq();
    const q = query();
    const handle = setTimeout(() => void loadLeaderboard(), q ? 200 : 0);
    onCleanup(() => clearTimeout(handle));
  });

  const openInspector = async (wallet: string) => {
    if (expanded() === wallet) {
      profileSeq++;
      setExpanded(null);
      return;
    }
    const seq = ++profileSeq;
    setExpanded(wallet);
    setProfile(null);
    setProfileLoading(true);
    try {
      const data = await fetchWalletProfile(wallet);
      if (!disposed && seq === profileSeq && expanded() === wallet) setProfile(data);
    } catch (e) {
      if (!disposed && seq === profileSeq && expanded() === wallet) {
        toast({ tone: 'warn', title: 'Wallet profile unavailable', body: e instanceof Error ? e.message : String(e) });
      }
    } finally {
      if (!disposed && seq === profileSeq) setProfileLoading(false);
    }
  };

  const toggleFollow = async (row: SmartWalletRow, ev: MouseEvent) => {
    ev.stopPropagation();
    const key = row.wallet.toLowerCase();
    if (toggling().has(key)) return;
    setToggling((prev) => new Set([...prev, key]));
    try {
      if (followed().has(key)) {
        await deleteWalletWatch(row.wallet);
        if (disposed) return;
        setFollowed((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
        toast({ tone: 'info', title: 'Unfollowed wallet', body: `${row.displayName ?? shortWallet(row.wallet)} removed from alerts.` });
      } else {
        await saveWalletWatch(row.wallet, { label: row.displayName ?? undefined, minUsd: 50_000, notify: true });
        if (disposed) return;
        setFollowed((prev) => {
          const next = new Set(prev);
          next.add(key);
          return next;
        });
        toast({
          tone: 'info',
          title: 'Following wallet',
          body: `${row.displayName ?? shortWallet(row.wallet)} pinned to Hyperliquid tracking & Telegram alerts (≥$50K).`,
        });
      }
    } catch (e) {
      if (!disposed) {
        toast({ tone: 'warn', title: 'Alert update failed', body: e instanceof Error ? e.message : String(e) });
      }
    } finally {
      if (!disposed) {
        setToggling((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
      }
    }
  };

  const copyText = async (text: string, title: string, ev: MouseEvent) => {
    ev.stopPropagation();
    try {
      await navigator.clipboard.writeText(text);
      toast({ tone: 'info', title, body: text });
    } catch {
      toast({ tone: 'warn', title: 'Copy failed', body: text });
    }
  };

  const rows = createMemo(() => snap()?.rows ?? []);

  return (
    <div class="sm-wrap" classList={{ compact: props.compact }}>
      <div class="wi-bar">
        <span class="wi-seg">
          <For each={WINDOWS}>
            {(w) => (
              <button classList={{ on: win() === w.id }} onClick={() => setWin(w.id)}>
                {w.label}
              </button>
            )}
          </For>
        </span>
        <select class="wi-select" value={sort()} onChange={(e) => setSort(e.currentTarget.value as LeaderboardSort)}>
          <For each={SORTS}>{(s) => <option value={s.id}>Sort: {s.label}</option>}</For>
        </select>
        <select class="wi-select" value={minEq()} onChange={(e) => setMinEq(Number(e.currentTarget.value))}>
          <For each={EQUITY_FILTERS}>{(f) => <option value={f.value}>{f.label}</option>}</For>
        </select>
        <input
          class="wi-input"
          style={{ flex: '1 1 110px', 'min-width': '95px' }}
          placeholder="Search 0x or trader…"
          value={query()}
          onInput={(e) => setQuery(e.currentTarget.value)}
        />
        <button class="wi-btn" onClick={() => void loadLeaderboard()} disabled={loading()}>
          <Icon name="reset" size={11} />
          <Show when={!props.compact}>Refresh</Show>
        </button>
      </div>

      <Show when={snap()}>
        {(s) => (
          <div class="wi-bar dim" style={{ 'font-size': '.63rem' }}>
            <span class="num">
              Showing {s().rows.length} of {s().totalIndexed} indexed Hyperliquid wallets
            </span>
            <Show when={s().updatedAt > 0}>
              <span class="num">· Updated {formatClock(s().updatedAt)}</span>
            </Show>
          </div>
        )}
      </Show>

      <Show when={error()}>{(err) => <div class="wi-err">{err()}</div>}</Show>

      <Show
        when={rows().length > 0}
        fallback={<div class="wi-empty">{loading() ? 'Loading Smart Money Leaderboard…' : 'No wallets match these filters yet.'}</div>}
      >
        <div class="sm-list">
          <For each={rows()}>
            {(row) => {
              const key = row.wallet.toLowerCase();
              const isOpen = () => expanded() === row.wallet;
              const isFollowed = () => followed().has(key);
              const scoreCls = row.smartScore >= 75 ? 'high' : row.smartScore >= 50 ? 'mid' : '';
              return (
                <div class="sm-row-wrap" classList={{ open: isOpen() }}>
                  <div class="sm-row" onClick={() => void openInspector(row.wallet)}>
                    <span class="sm-rank num">#{row.rank}</span>
                    <div class="sm-ident">
                      <span class="sm-name" title={row.wallet}>
                        {row.displayName || shortWallet(row.wallet)}
                      </span>
                      <span class="sm-meta num">
                        <span>{shortWallet(row.wallet)}</span>
                        <Show when={row.activePositions > 0}>
                          <span>· {row.activePositions} pos (${formatTurnover(row.totalExposureUsd)})</span>
                        </Show>
                        <Show when={row.topCoin}>
                          {(c) => (
                            <span
                              class="sm-chip"
                              onClick={(e) => {
                                e.stopPropagation();
                                props.onJumpCoin?.(c());
                              }}
                            >
                              {c()}
                            </span>
                          )}
                        </Show>
                      </span>
                    </div>
                    <span
                      class={`sm-score num ${scoreCls}`}
                      data-tip={`Smart Score ${row.smartScore.toFixed(1)}/100 · Consistency ${(row.consistency * 100).toFixed(0)}%`}
                    >
                      {row.smartScore.toFixed(0)}
                    </span>
                    <div class="sm-pnl num">
                      <span classList={{ bull: row.windowPnl > 0, bear: row.windowPnl < 0 }}>{fmtSigned(row.windowPnl)}</span>
                      <span class="dim" style={{ 'font-size': '.6rem' }}>
                        {fmtPct(row.windowRoi)}
                      </span>
                    </div>
                    <div class="sm-pnl sm-col-eq num">
                      <span>${formatTurnover(row.accountValue)}</span>
                      <span class="dim" style={{ 'font-size': '.6rem' }}>
                        Vol ${formatTurnover(row.windowVolume)}
                      </span>
                    </div>
                    <div class="sm-acts">
                      <button
                        class="wi-btn xs"
                        classList={{ on: isFollowed() }}
                        data-tip={isFollowed() ? 'Following via Telegram alerts — click to unfollow' : 'Follow wallet for Telegram alerts & live HL tracking'}
                        disabled={toggling().has(key)}
                        onClick={(e) => void toggleFollow(row, e)}
                      >
                        <Icon name="alarm" size={11} />
                        <Show when={!props.compact}>{isFollowed() ? 'Following' : 'Follow'}</Show>
                      </button>
                      <Show when={props.onBacktestWallet}>
                        <button
                          class="wi-btn xs"
                          data-tip="Simulate copy-trading this wallet in Strategy Tester"
                          onClick={(e) => {
                            e.stopPropagation();
                            props.onBacktestWallet?.(row.wallet, row.displayName ?? undefined);
                          }}
                        >
                          <Icon name="flask" size={11} />
                          <Show when={!props.compact}>Test</Show>
                        </button>
                      </Show>
                    </div>
                  </div>

                  <Show when={isOpen()}>
                    <div class="sm-detail">
                      <div class="wi-bar" style={{ 'justify-content': 'space-between' }}>
                        <span class="num dim" style={{ 'font-size': '.63rem', 'word-break': 'break-all' }}>
                          {row.wallet}
                        </span>
                        <div class="sm-acts">
                          <button class="wi-btn xs" onClick={(e) => void copyText(row.wallet, 'Wallet copied', e)}>
                            <Icon name="copy" size={10} /> Copy
                          </button>
                          <button
                            class="wi-btn xs"
                            onClick={(e) => {
                              const rawLbl = (row.displayName ?? '').replace(/\s+/g, '');
                              const safeLbl = rawLbl && !RESERVED_FOLLOW_WORDS.has(rawLbl.toLowerCase()) ? rawLbl : '';
                              const cmd = safeLbl ? `/follow ${row.wallet} ${safeLbl} 50k` : `/follow ${row.wallet} 50k`;
                              void copyText(cmd, 'Command copied', e);
                            }}
                          >
                            /follow
                          </button>
                        </div>
                      </div>

                      <div class="sm-win-grid num">
                        <For
                          each={[
                            ['24h', row.windows.day],
                            ['7d', row.windows.week],
                            ['30d', row.windows.month],
                            ['All-Time', row.windows.allTime],
                          ] as const}
                        >
                          {([lbl, perf]) => (
                            <div class="sm-win-box">
                              <span class="wi-kpi-lbl">{lbl}</span>
                              <span classList={{ bull: perf.pnl > 0, bear: perf.pnl < 0 }} style={{ 'font-weight': '700' }}>
                                {fmtSigned(perf.pnl)}
                              </span>
                              <span class="dim" style={{ 'font-size': '.6rem' }}>
                                {fmtPct(perf.roi)} · Vol ${formatTurnover(perf.vlm)}
                              </span>
                            </div>
                          )}
                        </For>
                      </div>

                      <Show when={!profileLoading()} fallback={<div class="wi-empty">Fetching live Hyperliquid state & exposure history…</div>}>
                        <Show when={profile()}>
                          {(p) => (
                            <>
                              <Show
                                when={p().positions.length > 0}
                                fallback={<div class="dim" style={{ 'font-size': '.65rem' }}>No open Hyperliquid perpetual positions right now.</div>}
                              >
                                <div style={{ 'overflow-x': 'auto' }}>
                                  <table class="wi-table num">
                                    <thead>
                                      <tr>
                                        <th>Coin</th>
                                        <th>Side</th>
                                        <th class="r">Notional</th>
                                        <th class="r">Entry</th>
                                        <th class="r">Liq</th>
                                        <th class="r">uPnL</th>
                                      </tr>
                                    </thead>
                                    <tbody>
                                      <For each={p().positions}>
                                        {(pos) => {
                                          const dec = priceDecimals(pos.entryPx);
                                          return (
                                            <tr class="clickable" onClick={() => props.onJumpCoin?.(pos.coin)}>
                                              <td style={{ 'font-weight': '600' }}>{pos.coin}</td>
                                              <td classList={{ bull: pos.side === 'long', bear: pos.side === 'short' }}>
                                                {pos.side.toUpperCase()}
                                                {pos.leverage ? ` ${pos.leverage.toFixed(0)}x` : ''}
                                              </td>
                                              <td class="r">${formatTurnover(pos.notionalUsd)}</td>
                                              <td class="r">{formatPrice(pos.entryPx, dec)}</td>
                                              <td class="r dim">{pos.liquidationPx ? formatPrice(pos.liquidationPx, dec) : '—'}</td>
                                              <td class="r" classList={{ bull: pos.unrealizedPnl >= 0, bear: pos.unrealizedPnl < 0 }}>
                                                {fmtSigned(pos.unrealizedPnl)}
                                              </td>
                                            </tr>
                                          );
                                        }}
                                      </For>
                                    </tbody>
                                  </table>
                                </div>
                              </Show>

                              <Show when={p().orders.length > 0}>
                                <div class="dim" style={{ 'font-size': '.62rem', 'font-weight': '700', 'text-transform': 'uppercase' }}>
                                  Resting Orders ({p().orders.length})
                                </div>
                                <div class="wi-bar num" style={{ 'font-size': '.63rem' }}>
                                  <For each={p().orders.slice(0, 6)}>
                                    {(o) => (
                                      <span class="wi-pill" onClick={() => props.onJumpCoin?.(o.coin)}>
                                        <span classList={{ bull: o.side === 'buy', bear: o.side === 'sell' }}>
                                          {o.side.toUpperCase()}
                                        </span>
                                        <span>{o.coin}</span>
                                        <span>${formatTurnover(o.usd)}</span>
                                        <span class="dim">@ {formatPrice(o.price, priceDecimals(o.price))}</span>
                                      </span>
                                    )}
                                  </For>
                                </div>
                              </Show>

                              <Show when={p().exposureHistory.length > 0}>
                                <div class="dim" style={{ 'font-size': '.62rem', 'font-weight': '700', 'text-transform': 'uppercase' }}>
                                  Recent Exposure Snapshots ({p().exposureHistory.length})
                                </div>
                                <div class="wi-bar num" style={{ 'font-size': '.62rem' }}>
                                  <For each={p().exposureHistory.slice(-8).reverse()}>
                                    {(pt) => (
                                      <span class="wi-pill" title={`Long $${formatTurnover(pt.longUsd)} · Short $${formatTurnover(pt.shortUsd)} · uPnL ${fmtSigned(pt.unrealizedPnl)}`}>
                                        <span class="dim">{formatClock(pt.at)}</span>
                                        <span classList={{ bull: pt.netExposureUsd > 0, bear: pt.netExposureUsd < 0 }}>
                                          Net {fmtSigned(pt.netExposureUsd)}
                                        </span>
                                        <span class="dim">(${formatTurnover(pt.totalExposureUsd)} gross)</span>
                                      </span>
                                    )}
                                  </For>
                                </div>
                              </Show>
                            </>
                          )}
                        </Show>
                      </Show>
                    </div>
                  </Show>
                </div>
              );
            }}
          </For>
        </div>
      </Show>
    </div>
  );
}
