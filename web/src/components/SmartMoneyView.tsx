/** Smart Money Leaderboard & Live Wallet Inspector (lazy-loaded). */

import { batch, createEffect, createMemo, createSignal, For, onCleanup, onMount, Show } from 'solid-js';
import { formatPrice, formatTurnover, roughDecimals } from '../lib/format';
import { Icon } from '../lib/icons';
import { toast } from '../lib/toasts';
import { formatAlertTime, formatClock } from '../lib/timezone';
import {
  buildWalletProfileOverlay,
  setWalletChartOverlay,
  type WalletChartOverlay,
} from '../lib/wallet-overlay';
import {
  deleteWalletWatch,
  fetchDexWalletProfile,
  fetchMultiVenueLeaderboard,
  fetchSmartLeaderboard,
  fetchWalletProfile,
  fetchWalletWatches,
  saveWalletWatch,
  shortWallet,
} from '../lib/whale-intel-api';
import type {
  BacktestVenue,
  DexWalletProfileSnapshot,
  LeaderboardSort,
  LeaderboardWindow,
  MultiVenueLeaderboardSnapshot,
  SmartLeaderboardSnapshot,
  SmartWalletRow,
  WalletExposurePoint,
  WalletProfileSnapshot,
} from '../lib/whale-intel-types';
import './intel.css';

export interface SmartMoneyViewProps {
  onJumpCoin?(coin: string): void;
  onBacktestWallet?(wallet: string, label?: string, venue?: BacktestVenue): void;
  onPinWallet?(overlay: WalletChartOverlay): void;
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
  { id: 'copyability', label: 'Copyability' },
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
const MULTI_HOURS = [
  { h: 24, label: '24h' },
  { h: 168, label: '7d' },
  { h: 720, label: '30d' },
] as const;

function venueLabel(venue: string): string {
  switch (venue) {
    case 'hyperliquid-perp':
      return 'Hyperliquid';
    case 'lighter-perp':
      return 'Lighter';
    case 'gmx-perp':
      return 'GMX v2';
    case 'drift-perp':
      return 'Drift';
    case 'ethereum':
      return 'Ethereum';
    case 'solana':
      return 'Solana';
    default:
      return venue;
  }
}

function ExposureHistorySvg(props: { points: readonly WalletExposurePoint[] }) {
  const geom = createMemo(() => {
    const pts = props.points
      .filter(
        (p) =>
          Number.isFinite(p.at) &&
          Number.isFinite(p.netExposureUsd) &&
          Number.isFinite(p.totalExposureUsd) &&
          Number.isFinite(p.unrealizedPnl),
      )
      .sort((a, b) => a.at - b.at);
    if (pts.length < 2) return null;
    const W = 520;
    const H = 96;
    const padX = 6;
    const padY = 10;
    let minNet = 0;
    let maxVal = 0;
    let maxGross = 0;
    for (const p of pts) {
      if (p.netExposureUsd < minNet) minNet = p.netExposureUsd;
      if (p.netExposureUsd > maxVal) maxVal = p.netExposureUsd;
      if (p.totalExposureUsd > maxGross) maxGross = p.totalExposureUsd;
      if (p.totalExposureUsd > maxVal) maxVal = p.totalExposureUsd;
    }
    // Share a single USD vertical scale for Net & Gross so Gross (>= |Net|) can never plot below Net.
    const lo = Math.min(minNet * 1.1, -Math.max(maxVal * 0.08, 1));
    const hi = Math.max(maxVal * 1.05, 1);
    const spanY = Math.max(1, hi - lo);
    const t0 = pts[0]!.at;
    const t1 = pts[pts.length - 1]!.at;
    const xOf = (t: number, idx: number) =>
      t1 > t0 ? padX + ((t - t0) / (t1 - t0)) * (W - padX * 2) : padX + (idx / (pts.length - 1)) * (W - padX * 2);
    const yOf = (v: number) => H - padY - ((v - lo) / spanY) * (H - padY * 2);
    const zeroY = yOf(0);

    const netLine = pts.map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(p.at, i).toFixed(1)},${yOf(p.netExposureUsd).toFixed(1)}`).join(' ');
    const grossLine = pts
      .map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(p.at, i).toFixed(1)},${yOf(p.totalExposureUsd).toFixed(1)}`)
      .join(' ');
    const lastX = xOf(pts[pts.length - 1]!.at, pts.length - 1).toFixed(1);
    const firstX = xOf(pts[0]!.at, 0).toFixed(1);
    const netArea = `${netLine} L${lastX},${zeroY.toFixed(1)} L${firstX},${zeroY.toFixed(1)} Z`;
    const latest = pts[pts.length - 1]!;
    const fmtSpan = t1 - t0 > 18 * 3_600_000 ? formatAlertTime : formatClock;
    return {
      W,
      H,
      zeroY,
      netLine,
      netArea,
      grossLine,
      bull: latest.netExposureUsd >= 0,
      latest,
      maxGross,
      firstLabel: fmtSpan(t0),
      lastLabel: fmtSpan(t1),
    };
  });

  return (
    <Show when={geom()}>
      {(g) => (
        <div class="wbt-svg-wrap">
          <div class="wbt-legend num">
            <span>
              <strong classList={{ bull: g().bull, bear: !g().bull }}>Net {fmtSigned(g().latest.netExposureUsd)}</strong>
              {' · '}
              <span class="dim">--- Gross ${formatTurnover(g().latest.totalExposureUsd)} (pk ${formatTurnover(g().maxGross)})</span>
            </span>
            <span>
              <span classList={{ bull: g().latest.unrealizedPnl >= 0, bear: g().latest.unrealizedPnl < 0 }}>
                uPnL {fmtSigned(g().latest.unrealizedPnl)}
              </span>
              {' · '}
              <span class="dim">
                {g().firstLabel}–{g().lastLabel}
              </span>
            </span>
          </div>
          <svg class="exp-svg" viewBox={`0 0 ${g().W} ${g().H}`} preserveAspectRatio="none">
            <line
              x1="0"
              x2={g().W}
              y1={g().zeroY}
              y2={g().zeroY}
              stroke="var(--border)"
              stroke-dasharray="3 3"
              stroke-width="1"
              vector-effect="non-scaling-stroke"
            />
            <path d={g().netArea} fill={g().bull ? 'var(--bull)' : 'var(--bear)'} fill-opacity="0.12" />
            <path
              d={g().grossLine}
              fill="none"
              stroke="var(--dim)"
              stroke-width="1.2"
              stroke-dasharray="3 3"
              opacity="0.7"
              vector-effect="non-scaling-stroke"
            />
            <path
              d={g().netLine}
              fill="none"
              stroke={g().bull ? 'var(--bull)' : 'var(--bear)'}
              stroke-width="1.8"
              vector-effect="non-scaling-stroke"
            />
          </svg>
        </div>
      )}
    </Show>
  );
}

export default function SmartMoneyView(props: SmartMoneyViewProps) {
  const [board, setBoard] = createSignal<'hl' | 'multi'>('hl');
  const [win, setWin] = createSignal<LeaderboardWindow>('month');
  const [sort, setSort] = createSignal<LeaderboardSort>('score');
  const [minEq, setMinEq] = createSignal(0);
  const [query, setQuery] = createSignal('');
  const [snap, setSnap] = createSignal<SmartLeaderboardSnapshot | null>(null);
  const [loading, setLoading] = createSignal(false);
  const [error, setError] = createSignal<string | null>(null);

  // Multi-venue leaderboard state
  const [multiHours, setMultiHours] = createSignal<number>(168);
  const [multiVenue, setMultiVenue] = createSignal<string>('all');
  const [multiSnap, setMultiSnap] = createSignal<MultiVenueLeaderboardSnapshot | null>(null);
  const [multiLoading, setMultiLoading] = createSignal(false);
  const [multiError, setMultiError] = createSignal<string | null>(null);

  const [followed, setFollowed] = createSignal<Set<string>>(new Set());
  const [toggling, setToggling] = createSignal<Set<string>>(new Set());

  const [expanded, setExpanded] = createSignal<string | null>(null);
  const [profile, setProfile] = createSignal<WalletProfileSnapshot | null>(null);
  const [profileLoading, setProfileLoading] = createSignal(false);

  // Cross-DEX wallet inspector state (GMX v2, Lighter, Drift)
  const [expandedDex, setExpandedDex] = createSignal<string | null>(null);
  const [dexProfile, setDexProfile] = createSignal<DexWalletProfileSnapshot | null>(null);
  const [dexLoading, setDexLoading] = createSignal(false);
  const [dexError, setDexError] = createSignal<string | null>(null);

  let disposed = false;
  let lbSeq = 0;
  let multiSeq = 0;
  let profileSeq = 0;
  let dexSeq = 0;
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

  const loadMulti = async () => {
    const seq = ++multiSeq;
    setMultiLoading(true);
    setMultiError(null);
    try {
      const data = await fetchMultiVenueLeaderboard({
        hours: multiHours(),
        venue: multiVenue(),
        limit: 50,
        q: query(),
      });
      if (disposed || seq !== multiSeq) return;
      setMultiSnap(data);
      const curV = multiVenue();
      if (curV !== 'all' && data.venues.length > 0 && !data.venues.some((v) => v.venue === curV)) {
        setMultiVenue('all');
      }
    } catch (e) {
      if (disposed || seq !== multiSeq) return;
      setMultiError(e instanceof Error ? e.message : 'Could not load Multi-Venue Whale Leaderboard');
    } finally {
      if (!disposed && seq === multiSeq) setMultiLoading(false);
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
    if (board() !== 'hl') return;
    win();
    sort();
    minEq();
    const q = query();
    const handle = setTimeout(() => void loadLeaderboard(), q ? 200 : 0);
    onCleanup(() => clearTimeout(handle));
  });

  createEffect(() => {
    if (board() !== 'multi') return;
    multiHours();
    multiVenue();
    const q = query();
    const handle = setTimeout(() => void loadMulti(), q ? 200 : 0);
    onCleanup(() => clearTimeout(handle));
  });

  const openInspector = async (wallet: string) => {
    if (expanded() === wallet) {
      profileSeq++;
      batch(() => {
        setExpanded(null);
        setProfileLoading(false);
      });
      return;
    }
    const seq = ++profileSeq;
    batch(() => {
      setExpanded(wallet);
      setProfile(null);
      setProfileLoading(true);
    });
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

  const openDexInspector = async (venue: string, wallet: string, forceReload = false) => {
    const key = `${venue}:${wallet.toLowerCase()}`;
    if (!forceReload && expandedDex() === key) {
      dexSeq++;
      batch(() => {
        setExpandedDex(null);
        setDexLoading(false);
        setDexError(null);
      });
      return;
    }
    const seq = ++dexSeq;
    batch(() => {
      setExpandedDex(key);
      setDexProfile(null);
      setDexError(null);
      setDexLoading(true);
    });
    try {
      if (venue === 'hyperliquid-perp') {
        const hl = await fetchWalletProfile(wallet);
        if (!disposed && seq === dexSeq && expandedDex() === key) {
          setDexProfile({
            venue,
            wallet: hl.wallet,
            updatedAt: hl.updatedAt,
            accountValueUsd: hl.accountValue,
            realizedPnlUsd: hl.windows?.allTime.pnl ?? null,
            unrealizedPnlUsd: hl.positions.reduce((s, p) => s + p.unrealizedPnl, 0),
            totalVolumeUsd: hl.windows?.allTime.vlm ?? null,
            wins: null,
            losses: null,
            winRate: null,
            positions: hl.positions.map((p) => ({
              coin: p.coin,
              side: p.side,
              notionalUsd: p.notionalUsd,
              entryPx: p.entryPx,
              liquidationPx: p.liquidationPx,
              leverage: p.leverage,
              unrealizedPnl: p.unrealizedPnl,
              realizedPnl: 0,
            })),
            recentEvents: hl.recentEvents,
            note: 'Live Hyperliquid clearinghouse state',
          });
        }
      } else {
        const data = await fetchDexWalletProfile(venue, wallet);
        if (!disposed && seq === dexSeq && expandedDex() === key) setDexProfile(data);
      }
    } catch (e) {
      if (!disposed && seq === dexSeq && expandedDex() === key) {
        const msg = e instanceof Error ? e.message : String(e);
        setDexError(msg);
        toast({ tone: 'warn', title: 'DEX wallet profile unavailable', body: msg });
      }
    } finally {
      if (!disposed && seq === dexSeq) setDexLoading(false);
    }
  };

  const toggleFollowWallet = async (wallet: string, label: string | null, ev: MouseEvent) => {
    ev.stopPropagation();
    const key = wallet.toLowerCase();
    if (toggling().has(key)) return;
    setToggling((prev) => new Set([...prev, key]));
    try {
      if (followed().has(key)) {
        await deleteWalletWatch(wallet);
        if (disposed) return;
        setFollowed((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
        toast({ tone: 'info', title: 'Unfollowed wallet', body: `${label ?? shortWallet(wallet)} removed from alerts.` });
      } else {
        await saveWalletWatch(wallet, { label: label ?? undefined, minUsd: 50_000, notify: true });
        if (disposed) return;
        setFollowed((prev) => {
          const next = new Set(prev);
          next.add(key);
          return next;
        });
        toast({
          tone: 'info',
          title: 'Following wallet',
          body: `${label ?? shortWallet(wallet)} added to wallet Telegram alerts (≥$50K).`,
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

  const toggleFollow = (row: SmartWalletRow, ev: MouseEvent) => toggleFollowWallet(row.wallet, row.displayName, ev);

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
  const multiRows = createMemo(() => multiSnap()?.rows ?? []);

  return (
    <div class="sm-wrap" classList={{ compact: props.compact }}>
      <div class="wi-bar">
        <span class="wi-seg">
          <button classList={{ on: board() === 'hl' }} onClick={() => setBoard('hl')}>
            Hyperliquid Smart Money
          </button>
          <button classList={{ on: board() === 'multi' }} onClick={() => setBoard('multi')}>
            Multi-Venue Whales
          </button>
        </span>
        <Show
          when={board() === 'hl'}
          fallback={
            <>
              <span class="wi-seg">
                <For each={MULTI_HOURS}>
                  {(m) => (
                    <button classList={{ on: multiHours() === m.h }} onClick={() => setMultiHours(m.h)}>
                      {m.label}
                    </button>
                  )}
                </For>
              </span>
              <input
                class="wi-input"
                style={{ flex: '1 1 110px', 'min-width': '95px' }}
                placeholder="Search wallet, venue, coin…"
                value={query()}
                onInput={(e) => setQuery(e.currentTarget.value)}
              />
              <button
                class="wi-btn"
                aria-label="Refresh multi-venue whales"
                onClick={() => void loadMulti()}
                disabled={multiLoading()}
              >
                <Icon name="reset" size={11} />
                <Show when={!props.compact}>Refresh</Show>
              </button>
            </>
          }
        >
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
          <button
            class="wi-btn"
            aria-label="Refresh smart money leaderboard"
            onClick={() => void loadLeaderboard()}
            disabled={loading()}
          >
            <Icon name="reset" size={11} />
            <Show when={!props.compact}>Refresh</Show>
          </button>
        </Show>
      </div>

      <Show when={board() === 'multi'}>
        <div class="wi-bar">
          <button class="wi-btn xs" classList={{ primary: multiVenue() === 'all' }} onClick={() => setMultiVenue('all')}>
            All Venues
          </button>
          <For each={multiSnap()?.venues ?? []}>
            {(v) => (
              <button
                class="wi-btn xs num"
                classList={{ primary: multiVenue() === v.venue }}
                onClick={() => setMultiVenue(v.venue)}
              >
                {venueLabel(v.venue)} · {v.wallets} (${formatTurnover(v.totalUsd)})
              </button>
            )}
          </For>
        </div>

        <Show when={multiError()}>{(err) => <div class="wi-err">{err()}</div>}</Show>

        <Show
          when={multiRows().length > 0}
          fallback={
            <div class="wi-empty">
              {multiLoading()
                ? 'Aggregating attributed whales across Hyperliquid, Lighter, GMX v2 & Drift…'
                : 'No wallet-attributed whale prints captured in this window yet.'}
            </div>
          }
        >
          <div class="sm-list">
            <For each={multiRows()}>
              {(row) => {
                const key = row.wallet.toLowerCase();
                const dexKey = `${row.venue}:${key}`;
                const isOpen = () => expandedDex() === dexKey;
                const isFollowed = () => followed().has(key);
                const buyPct = row.totalUsd > 0 ? Math.max(0, Math.min(100, (row.buyUsd / row.totalUsd) * 100)) : 50;
                const canInspect =
                  row.venue === 'gmx-perp' ||
                  row.venue === 'lighter-perp' ||
                  row.venue === 'drift-perp' ||
                  row.venue === 'hyperliquid-perp';
                return (
                  <div class="sm-row-wrap" classList={{ open: isOpen() }}>
                    <div
                      class="mv-row"
                      classList={{ clickable: canInspect }}
                      role={canInspect ? 'button' : undefined}
                      tabIndex={canInspect ? 0 : undefined}
                      aria-expanded={canInspect ? isOpen() : undefined}
                      onClick={() => canInspect && void openDexInspector(row.venue, row.wallet)}
                      onKeyDown={(e) => {
                        if (!canInspect || e.target !== e.currentTarget) return;
                        if (e.key === 'Enter' || e.key === ' ') {
                          e.preventDefault();
                          void openDexInspector(row.venue, row.wallet);
                        }
                      }}
                    >
                      <span class="sm-rank num">#{row.rank}</span>
                      <div class="sm-ident">
                        <span class="sm-name" title={row.wallet}>
                          {row.displayName || shortWallet(row.wallet)}
                        </span>
                        <span class="sm-meta num">
                          <span class="wi-badge">{venueLabel(row.venue)}</span>
                          <Show when={(row.openPositions ?? 0) > 0} fallback={<span>{row.events} tx</span>}>
                            <span>{row.openPositions} pos (${formatTurnover(row.openExposureUsd ?? 0)})</span>
                          </Show>
                          <Show when={row.winRate !== undefined && row.winRate !== null}>
                            <span>· WR {(row.winRate! * 100).toFixed(0)}%</span>
                          </Show>
                          <Show when={row.topCoin}>
                            {(c) => (
                              <button
                                type="button"
                                class="sm-chip"
                                onClick={(e) => {
                                  e.stopPropagation();
                                  props.onJumpCoin?.(c());
                                }}
                              >
                                {c()}
                              </button>
                            )}
                          </Show>
                        </span>
                      </div>
                      <div class="sm-pnl num">
                        <span>${formatTurnover(row.totalUsd)}</span>
                        <div class="wi-exp-bar" title={`Buy $${formatTurnover(row.buyUsd)} / Sell $${formatTurnover(row.sellUsd)}`}>
                          <div class="buy" style={{ width: `${buyPct.toFixed(1)}%` }} />
                          <div class="sell" style={{ width: `${(100 - buyPct).toFixed(1)}%` }} />
                        </div>
                      </div>
                      <div class="sm-pnl num">
                        <Show
                          when={row.realizedPnlUsd !== undefined && row.realizedPnlUsd !== null}
                          fallback={
                            <Show
                              when={row.events > 0 || !row.unrealizedPnlUsd}
                              fallback={
                                <span classList={{ bull: (row.unrealizedPnlUsd ?? 0) > 0, bear: (row.unrealizedPnlUsd ?? 0) < 0 }}>
                                  {fmtSigned(row.unrealizedPnlUsd ?? 0)} uPnL
                                </span>
                              }
                            >
                              <span classList={{ bull: row.netFlowUsd > 0, bear: row.netFlowUsd < 0 }}>{fmtSigned(row.netFlowUsd)}</span>
                            </Show>
                          }
                        >
                          <span classList={{ bull: row.realizedPnlUsd! > 0, bear: row.realizedPnlUsd! < 0 }}>
                            {fmtSigned(row.realizedPnlUsd!)} rPnL
                          </span>
                        </Show>
                        <span class="dim" style={{ 'font-size': '.6rem' }}>
                          {row.smartScore !== null
                            ? `HL Score ${row.smartScore.toFixed(0)}`
                            : row.unrealizedPnlUsd && (row.realizedPnlUsd != null || row.events > 0)
                              ? `uPnL ${fmtSigned(row.unrealizedPnlUsd)}`
                              : row.openExposureUsd && row.openExposureUsd > 0
                                ? `Open $${formatTurnover(row.openExposureUsd)}`
                                : multiHours() > 24
                                  ? formatAlertTime(row.lastAt)
                                  : formatClock(row.lastAt)}
                        </span>
                      </div>
                      <div class="sm-acts">
                        <button
                          class="wi-btn xs"
                          classList={{ on: isFollowed() }}
                          aria-label={isFollowed() ? 'Unfollow wallet' : 'Follow wallet'}
                          data-tip={isFollowed() ? 'Following via Telegram alerts — click to unfollow' : 'Follow wallet for Telegram alerts'}
                          disabled={toggling().has(key)}
                          onClick={(e) => void toggleFollowWallet(row.wallet, row.displayName, e)}
                        >
                          <Icon name="alarm" size={11} />
                          <Show when={!props.compact}>{isFollowed() ? 'Following' : 'Follow'}</Show>
                        </button>
                        <Show
                          when={
                            props.onBacktestWallet &&
                            (row.venue === 'drift-perp' ||
                              (row.isEvm && (row.venue === 'hyperliquid-perp' || row.venue === 'gmx-perp')))
                          }
                        >
                          <button
                            class="wi-btn xs"
                            aria-label="Backtest wallet"
                            data-tip={`Simulate copy-trading this ${venueLabel(row.venue)} wallet in Strategy Tester`}
                            onClick={(e) => {
                              e.stopPropagation();
                              props.onBacktestWallet?.(row.wallet, row.displayName ?? undefined, row.venue as BacktestVenue);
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
                            {venueLabel(row.venue)} · {row.wallet}
                          </span>
                          <div class="sm-acts">
                            <Show
                              when={Boolean(
                                dexProfile()?.positions.some(
                                  (p) => p.entryPx > 0 || (p.liquidationPx !== null && p.liquidationPx > 0),
                                ),
                              )}
                            >
                              <button
                                class="wi-btn xs primary"
                                onClick={(e) => {
                                  e.stopPropagation();
                                  const dp = dexProfile();
                                  if (
                                    !dp ||
                                    !dp.positions.some(
                                      (p) => p.entryPx > 0 || (p.liquidationPx !== null && p.liquidationPx > 0),
                                    )
                                  ) {
                                    return;
                                  }
                                  const ov = buildWalletProfileOverlay(row.wallet, row.displayName, dp.positions);
                                  if (ov.levels.length === 0) return;
                                  setWalletChartOverlay(ov);
                                  if (props.onPinWallet) props.onPinWallet(ov);
                                  else if (ov.focusCoin) props.onJumpCoin?.(ov.focusCoin);
                                  toast({
                                    tone: 'info',
                                    title: 'Pinned DEX wallet to chart',
                                    body: `${ov.title} (${venueLabel(row.venue)} · ${ov.levels.length} levels).`,
                                  });
                                }}
                              >
                                <Icon name="candles" size={10} /> Pin to Chart
                              </button>
                            </Show>
                            <button class="wi-btn xs" onClick={(e) => void copyText(row.wallet, 'Wallet copied', e)}>
                              <Icon name="copy" size={10} /> Copy
                            </button>
                          </div>
                        </div>

                        <Show when={!dexLoading()} fallback={<div class="wi-empty">Querying live {venueLabel(row.venue)} positions &amp; PnL…</div>}>
                          <Show
                            when={dexProfile()}
                            fallback={
                              <Show when={dexError()}>
                                {(err) => (
                                  <div class="wi-err" style={{ display: 'flex', 'justify-content': 'space-between', 'align-items': 'center', gap: '8px' }}>
                                    <span>{err()}</span>
                                    <button
                                      type="button"
                                      class="wi-btn xs"
                                      onClick={(e) => {
                                        e.stopPropagation();
                                        void openDexInspector(row.venue, row.wallet, true);
                                      }}
                                    >
                                      Retry
                                    </button>
                                  </div>
                                )}
                              </Show>
                            }
                          >
                            {(dp) => (
                              <>
                                <div class="wi-grid num">
                                  <Show when={dp().realizedPnlUsd !== null}>
                                    <div class="wi-kpi">
                                      <span class="wi-kpi-lbl">
                                        {dp().venue === 'hyperliquid-perp' ? 'All-Time PnL' : 'Realized PnL'}
                                      </span>
                                      <span class="wi-kpi-val" classList={{ bull: dp().realizedPnlUsd! > 0, bear: dp().realizedPnlUsd! < 0 }}>
                                        {fmtSigned(dp().realizedPnlUsd!)}
                                      </span>
                                    </div>
                                  </Show>
                                  <div class="wi-kpi">
                                    <span class="wi-kpi-lbl">Unrealized PnL</span>
                                    <span class="wi-kpi-val" classList={{ bull: dp().unrealizedPnlUsd > 0, bear: dp().unrealizedPnlUsd < 0 }}>
                                      {fmtSigned(dp().unrealizedPnlUsd)}
                                    </span>
                                  </div>
                                  <Show when={dp().winRate !== null}>
                                    <div class="wi-kpi">
                                      <span class="wi-kpi-lbl">Win Rate</span>
                                      <span class="wi-kpi-val">{(dp().winRate! * 100).toFixed(1)}%</span>
                                      <span class="wi-kpi-sub">
                                        {dp().wins ?? 0}W / {dp().losses ?? 0}L
                                      </span>
                                    </div>
                                  </Show>
                                  <Show when={dp().accountValueUsd !== null}>
                                    <div class="wi-kpi">
                                      <span class="wi-kpi-lbl">
                                        {dp().venue === 'hyperliquid-perp' ? 'Account Equity' : 'Collateral / Max Cap'}
                                      </span>
                                      <span class="wi-kpi-val">${formatTurnover(dp().accountValueUsd!)}</span>
                                    </div>
                                  </Show>
                                </div>

                                <Show
                                  when={dp().positions.length > 0}
                                  fallback={<div class="dim" style={{ 'font-size': '.65rem' }}>No active open positions reported on {venueLabel(row.venue)} right now.</div>}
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
                                        <For each={dp().positions}>
                                          {(pos) => {
                                            const dec = roughDecimals(pos.entryPx > 0 ? pos.entryPx : (pos.liquidationPx ?? 1));
                                            return (
                                              <tr class="clickable" onClick={() => props.onJumpCoin?.(pos.coin)}>
                                                <td style={{ 'font-weight': '600' }}>{pos.coin}</td>
                                                <td classList={{ bull: pos.side === 'long', bear: pos.side === 'short' }}>
                                                  {pos.side.toUpperCase()}
                                                  {pos.leverage ? ` ${pos.leverage.toFixed(1)}x` : ''}
                                                </td>
                                                <td class="r">${formatTurnover(pos.notionalUsd)}</td>
                                                <td class="r">{pos.entryPx > 0 ? formatPrice(pos.entryPx, dec) : '—'}</td>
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

                                <Show when={dp().note}>
                                  {(n) => <div class="dim" style={{ 'font-size': '.6rem' }}>{n()}</div>}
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
      </Show>

      <Show when={board() === 'hl'}>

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
              const shownScore = () =>
                sort() === 'copyability' && row.copyabilityScore !== undefined ? row.copyabilityScore : row.smartScore;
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
                        <Show when={row.traderStyle === 'swing'}>
                          <span
                            class="wi-badge bull"
                            title={`Copyability ${row.copyabilityScore?.toFixed(0) ?? '—'}/100 (low-turnover swing alpha)`}
                          >
                            SWING
                          </span>
                        </Show>
                        <Show when={row.traderStyle === 'hft_mm'}>
                          <span
                            class="wi-badge warn"
                            title={`Copyability ${row.copyabilityScore?.toFixed(0) ?? '—'}/100 (high-turnover HFT/MM — lag-sensitive)`}
                          >
                            HFT
                          </span>
                        </Show>
                        <Show when={row.activePositions > 0}>
                          <span>· {row.activePositions} pos (${formatTurnover(row.totalExposureUsd)})</span>
                        </Show>
                        <Show when={row.topCoin}>
                          {(c) => (
                            <button
                              type="button"
                              class="sm-chip"
                              onClick={(e) => {
                                e.stopPropagation();
                                props.onJumpCoin?.(c());
                              }}
                            >
                              {c()}
                            </button>
                          )}
                        </Show>
                      </span>
                    </div>
                    <span
                      class="sm-score num"
                      classList={{ high: shownScore() >= 75, mid: shownScore() >= 50 && shownScore() < 75 }}
                      data-tip={`Smart Score ${row.smartScore.toFixed(1)}/100 · Consistency ${(row.consistency * 100).toFixed(0)}%${row.copyabilityScore !== undefined ? ` · Copyability ${row.copyabilityScore.toFixed(0)}/100` : ''}`}
                    >
                      {shownScore().toFixed(0)}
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
                        aria-label={isFollowed() ? 'Unfollow wallet' : 'Follow wallet'}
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
                          aria-label="Backtest wallet"
                          data-tip="Simulate copy-trading this wallet in Strategy Tester"
                          onClick={(e) => {
                            e.stopPropagation();
                            props.onBacktestWallet?.(row.wallet, row.displayName ?? undefined, 'hyperliquid-perp');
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
                          <Show when={profile() && profile()!.positions.length > 0}>
                            <button
                              class="wi-btn xs primary"
                              onClick={(e) => {
                                e.stopPropagation();
                                const p = profile();
                                if (!p || p.positions.length === 0) return;
                                const ov = buildWalletProfileOverlay(row.wallet, row.displayName, p.positions);
                                if (ov.levels.length === 0) return;
                                setWalletChartOverlay(ov);
                                if (props.onPinWallet) props.onPinWallet(ov);
                                else if (ov.focusCoin) props.onJumpCoin?.(ov.focusCoin);
                                toast({
                                  tone: 'info',
                                  title: 'Pinned wallet to chart',
                                  body: `${ov.title} (${ov.levels.length} entry/liq levels${ov.focusCoin ? ` · ${ov.focusCoin}` : ''}).`,
                                });
                              }}
                            >
                              <Icon name="candles" size={10} /> Pin to Chart
                            </button>
                          </Show>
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
                                          const dec = roughDecimals(pos.entryPx);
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
                                        <span class="dim">@ {formatPrice(o.price, roughDecimals(o.price))}</span>
                                      </span>
                                    )}
                                  </For>
                                </div>
                              </Show>

                              <Show when={p().exposureHistory.length > 0}>
                                <div class="dim" style={{ 'font-size': '.62rem', 'font-weight': '700', 'text-transform': 'uppercase' }}>
                                  Exposure History ({p().exposureHistory.length} snapshots)
                                </div>
                                <Show
                                  when={p().exposureHistory.length >= 2}
                                  fallback={
                                    <div class="wi-bar num" style={{ 'font-size': '.62rem' }}>
                                      <For each={p().exposureHistory}>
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
                                  }
                                >
                                  <ExposureHistorySvg points={p().exposureHistory} />
                                </Show>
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
      </Show>
    </div>
  );
}
