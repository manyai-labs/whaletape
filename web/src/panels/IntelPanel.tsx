/**
 * Dedicated Whale Intelligence Dashboard panel (lazy-loaded):
 * Unifies the free Hyperliquid feed with Tradoor's multi-exchange connections across 6 tabs:
 *  1. Radar      — Live cross-exchange whale trades, sweeps, liquidations, on-chain flows & TWAP slicers
 *  2. Smart Money — Ranked Hyperliquid leaderboard by Smart Score / PnL / ROI / Equity + wallet inspector
 *  3. Positions  — Active Hyperliquid whale positions, per-coin Long/Short exposure summary & recent changes
 *  4. Liquidity  — Active L2 walls, moved/pulled liquidity, icebergs, HL resting orders & 1-click Heatmap toggle
 *  5. Tester     — Wallet-Follow Copy-Trade Strategy Tester (1–5 wallets, lag, SL/TP, consensus, equity curve)
 *  6. Alerts     — Unified Telegram alerts manager for both tracked wallets (/follow) & coins (/watch)
 */

import { batch, createEffect, createMemo, createSignal, For, Match, onCleanup, Show, Switch } from 'solid-js';
import { chartControllers } from '../app/ui';
import '../components/intel.css';
import { ExchangeLogo, exchangeOfVenue } from '../lib/exchanges';
import { formatPrice, formatTurnover, priceDecimals } from '../lib/format';
import { Icon } from '../lib/icons';
import { lazy } from '../lib/lazy';
import { isMarket } from '../lib/markets';
import { tfMs } from '../lib/timeframes';
import { formatClock } from '../lib/timezone';
import { toast } from '../lib/toasts';
import {
  buildWalletProfileOverlay,
  setWalletChartOverlay,
  type WalletChartOverlay,
} from '../lib/wallet-overlay';
import { canonicalCoin } from '../lib/whale-coin';
import { hlOrderTag } from '../lib/whale-detector';
import {
  deleteWalletWatch,
  fetchConsensusFlips,
  fetchLiquidityMagnetMap,
  fetchMarketRegime,
  fetchWalletWatches,
  resolveCoinMarket,
  saveWalletWatch,
  shortWallet,
} from '../lib/whale-intel-api';
import type {
  BacktestVenue,
  ConsensusFlipRecord,
  LiquidityMagnetMap,
  MarketRegimeSnapshot,
  WalletWatchesState,
} from '../lib/whale-intel-types';
import {
  fetchConfluenceAlerts,
  fetchWhalePositions,
  fetchWhaleSignals,
  fetchWhaleWatches,
  holdWhaleCoin,
  saveWhaleWatch,
  sendTestConfluenceAlert,
  whaleCoinOf,
  whaleEvents,
  whaleServerLive,
  type WhaleWatchesState,
} from '../lib/whale-kit';
import {
  hasExchangeLogo,
  KIND_SHORT,
  whaleVenueLabel,
  whaleVenueName,
  type ConfluenceAlertRecord,
  type HlWhalePosition,
  type HlWhaleSnapshot,
  type WhaleEvent,
  type WhaleKind,
  type WhaleSignalsSnapshot,
} from '../lib/whale-types';
import type { ChartPanelState, IntelPanelState, IntelTab } from '../workspace/model';
import { doc, marketOf, patchPanel, setPanelMarket, targetChart, timeframeOf } from '../workspace/store';
import { MarketButton } from './common';

const TABS: readonly { id: IntelTab; label: string }[] = [
  { id: 'radar', label: 'Whale Radar' },
  { id: 'smart', label: 'Smart Money' },
  { id: 'positions', label: 'Whale Positions' },
  { id: 'liquidity', label: 'Liquidity & Walls' },
  { id: 'tester', label: 'Strategy Tester' },
  { id: 'alerts', label: 'Telegram Alerts' },
];

const RADAR_MIN_PRESETS = [50_000, 100_000, 250_000, 500_000, 1_000_000] as const;
const RADAR_KINDS: readonly { id: WhaleKind | 'all'; label: string }[] = [
  { id: 'all', label: 'All' },
  { id: 'print', label: 'Prints' },
  { id: 'sweep', label: 'Sweeps' },
  { id: 'liquidation', label: 'Liqs' },
  { id: 'wall', label: 'Walls' },
  { id: 'onchain_flow', label: 'On-Chain' },
];
const WATCH_COINS = ['BTC', 'ETH', 'SOL', 'HYPE', 'XRP', 'DOGE'] as const;
const SmartMoneyView = lazy(() => import('../components/SmartMoneyView'));
const WalletBacktestView = lazy(() => import('../components/WalletBacktestView'));

const fmtSigned = (v: number): string => `${v >= 0 ? '+' : '-'}$${formatTurnover(Math.abs(v))}`;

export default function IntelPanel(props: { panel: IntelPanelState }) {
  const id = props.panel.id;
  const market = () => marketOf(props.panel);
  const coin = () => whaleCoinOf(market());
  const activeTab = (): IntelTab => props.panel.tab ?? 'radar';
  const setTab = (tab: IntelTab) => patchPanel(id, { tab });

  const [radarScope, setRadarScope] = createSignal<'all' | 'coin'>('all');
  const [radarMinUsd, setRadarMinUsd] = createSignal(100_000);
  const [radarKind, setRadarKind] = createSignal<WhaleKind | 'all'>('all');
  const [posCoinFilter, setPosCoinFilter] = createSignal<'all' | 'coin'>('all');

  const [hlSnap, setHlSnap] = createSignal<HlWhaleSnapshot | null>(null);
  const [signalsSnap, setSignalsSnap] = createSignal<WhaleSignalsSnapshot | null>(null);
  const [liqMap, setLiqMap] = createSignal<LiquidityMagnetMap | null>(null);
  const [liqErr, setLiqErr] = createSignal<string | null>(null);
  const [regimeSnap, setRegimeSnap] = createSignal<MarketRegimeSnapshot | null>(null);
  const [walletWatches, setWalletWatches] = createSignal<WalletWatchesState | null>(null);
  const [coinWatches, setCoinWatches] = createSignal<WhaleWatchesState | null>(null);
  const [recentAlerts, setRecentAlerts] = createSignal<ConfluenceAlertRecord[]>([]);
  const [consensusFlips, setConsensusFlips] = createSignal<ConsensusFlipRecord[]>([]);
  const [flipsErr, setFlipsErr] = createSignal<string | null>(null);

  const [newWallet, setNewWallet] = createSignal('');
  const [newLabel, setNewLabel] = createSignal('');
  const [newMinUsd, setNewMinUsd] = createSignal(50_000);
  const [alertBusy, setAlertBusy] = createSignal(false);
  const [followBusy, setFollowBusy] = createSignal<Set<string>>(new Set());
  const [watchesLoaded, setWatchesLoaded] = createSignal(false);
  const [btSeed, setBtSeed] = createSignal<Array<{ wallet: string; label?: string }>>([]);
  const [btVenue, setBtVenue] = createSignal<BacktestVenue>('hyperliquid-perp');

  let disposed = false;
  let liqSeq = 0;
  let regimeSeq = 0;
  let jumpSeq = 0;
  let jumpTimer: ReturnType<typeof setTimeout> | undefined;
  onCleanup(() => {
    disposed = true;
    jumpSeq++;
    clearTimeout(jumpTimer);
  });

  // Keep live multi-exchange whale stream active for current market + coin (matches WhalesPanel).
  createEffect(() => {
    const held = holdWhaleCoin(market(), coin());
    onCleanup(() => held.release());
  });

  // Poll deterministic market regime (zero LLM calls) for current coin every 30s.
  createEffect(() => {
    const c = canonicalCoin(coin());
    if (!c) return;
    let alive = true;
    setRegimeSnap((prev) => (prev?.coin === c ? prev : null));
    const loadRegime = () => {
      const seq = ++regimeSeq;
      void fetchMarketRegime(c)
        .then((r) => {
          if (
            alive &&
            seq === regimeSeq &&
            r &&
            r.coin === c &&
            r.playbook &&
            typeof r.playbook.sizeMult === 'number' &&
            Number.isFinite(r.playbook.sizeMult) &&
            Array.isArray(r.reasons)
          ) {
            setRegimeSnap(r);
          }
        })
        .catch(() => {});
    };
    loadRegime();
    const timer = setInterval(loadRegime, 30_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  // Poll Hyperliquid positions independently every 12s (decoupled from coin/tab switches).
  createEffect(() => {
    let alive = true;
    const loadPos = () => {
      void fetchWhalePositions()
        .then((s) => {
          if (alive && s && Array.isArray(s.positions) && Array.isArray(s.orders)) setHlSnap(s);
        })
        .catch(() => {});
    };
    loadPos();
    const timer = setInterval(loadPos, 12_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  // Poll L2 walls/slicers when Radar or Liquidity tab is open, and Liquidity Magnet Ladder when Liquidity tab is open.
  createEffect(() => {
    const c = coin();
    const isLiquidity = activeTab() === 'liquidity';
    const needsSignals = activeTab() === 'radar' || isLiquidity;
    if (!needsSignals) return;
    let alive = true;
    if (isLiquidity) {
      batch(() => {
        setLiqMap((prev) => (prev?.coin === c ? prev : null));
        setLiqErr(null);
      });
    }
    const load = () => {
      void fetchWhaleSignals(c)
        .then((s) => {
          if (alive && s && Array.isArray(s.slicers) && Array.isArray(s.walls)) setSignalsSnap(s);
        })
        .catch(() => {});
      if (isLiquidity) {
        const seq = ++liqSeq;
        void fetchLiquidityMagnetMap(c)
          .then((m) => {
            if (alive && seq === liqSeq && m && m.coin === c && Array.isArray(m.asks) && Array.isArray(m.bids)) {
              batch(() => {
                setLiqMap(m);
                setLiqErr(null);
              });
            }
          })
          .catch((e) => {
            if (alive && seq === liqSeq) {
              setLiqErr(e instanceof Error ? e.message : 'Could not load liquidity magnet ladder');
            }
          });
      }
    };
    load();
    const timer = setInterval(load, 12_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  // Load alerts state independently via Promise.allSettled so one endpoint failure never blanks others.
  let watchSeq = 0;
  let walletWatchSeq = 0;
  const refreshWalletWatchesOnly = async () => {
    const seq = ++walletWatchSeq;
    try {
      const ww = await fetchWalletWatches();
      if (disposed || seq !== walletWatchSeq) return;
      setWalletWatches(ww);
    } catch {
      // Optional when offline or unconfigured
    }
  };

  const refreshWatches = async () => {
    const seq = ++watchSeq;
    const wSeq = ++walletWatchSeq;
    const [ww, cw, ca, cf] = await Promise.allSettled([
      fetchWalletWatches(),
      fetchWhaleWatches(),
      fetchConfluenceAlerts(undefined, 12),
      fetchConsensusFlips(24, 15),
    ]);
    if (disposed || seq !== watchSeq) return;
    if (ww.status === 'fulfilled' && wSeq === walletWatchSeq) setWalletWatches(ww.value);
    if (cw.status === 'fulfilled') setCoinWatches(cw.value);
    if (ca.status === 'fulfilled') setRecentAlerts(ca.value.alerts);
    if (cf.status === 'fulfilled') {
      setConsensusFlips(cf.value.flips);
      setFlipsErr(null);
    } else {
      setFlipsErr(cf.reason instanceof Error ? cf.reason.message : 'Could not load consensus flips');
    }
    setWatchesLoaded(true);
  };

  createEffect(() => {
    const t = activeTab();
    if (t === 'positions') {
      void refreshWalletWatchesOnly();
    } else if (t === 'alerts') {
      void refreshWatches();
      const timer = setInterval(() => void refreshWatches(), 30_000);
      onCleanup(() => clearInterval(timer));
    }
  });

  const linkedChart = (): ChartPanelState | null => {
    const link = props.panel.link;
    if (link) {
      const match = Object.values(doc.panels).find((p): p is ChartPanelState => p.type === 'chart' && p.link === link);
      if (match) return match;
    }
    const tgt = targetChart();
    return tgt && tgt.type === 'chart' ? tgt : null;
  };

  const chartHeatOn = () => Boolean(linkedChart()?.heat);
  const chartWhalesOn = () => Boolean(linkedChart()?.whales);

  const toggleChartHeat = () => {
    const ch = linkedChart();
    if (!ch) return;
    patchPanel(ch.id, { heat: !ch.heat });
  };

  const toggleChartWhales = () => {
    const ch = linkedChart();
    if (!ch) return;
    patchPanel(ch.id, { whales: !ch.whales });
  };

  const jumpToCoin = (targetCoin: string, fromMs?: number, toMs?: number) => {
    const ch = linkedChart();
    if (!ch) return;
    const seq = ++jumpSeq;
    clearTimeout(jumpTimer);
    void resolveCoinMarket(targetCoin).then((next) => {
      if (disposed || seq !== jumpSeq) return;
      const switched = Boolean(next && next !== marketOf(ch));
      if (switched && next) setPanelMarket(ch.id, next);
      if (fromMs !== undefined && toMs !== undefined) {
        const pad = Math.max((toMs - fromMs) * 0.25, 30 * 60_000);
        const go = () => {
          if (!disposed && seq === jumpSeq) chartControllers.get(ch.id)?.showSpan(fromMs - pad, toMs + pad);
        };
        if (switched) jumpTimer = setTimeout(go, 450);
        else go();
      }
    });
  };

  const jumpToEvent = (ev: WhaleEvent) => {
    const ch = linkedChart();
    if (!ch) return;
    if (isMarket(ev.market) && whaleCoinOf(marketOf(ch)) !== ev.coin) {
      setPanelMarket(ch.id, ev.market);
    }
    const pad = Math.max(tfMs(timeframeOf(ch)) * 20, 15 * 60_000);
    chartControllers.get(ch.id)?.showSpan(ev.at - pad, ev.at + pad);
  };

  const launchBacktest = (wallet: string, label?: string, venue: BacktestVenue = 'hyperliquid-perp') => {
    batch(() => {
      setBtVenue(venue);
      setBtSeed([{ wallet, label }]);
      setTab('tester');
    });
  };

  const pinOverlayToChart = (ov: WalletChartOverlay) => {
    const ch = linkedChart();
    if (ch && !ch.whales) {
      patchPanel(ch.id, { whales: true });
    }
    if (ov.focusCoin) {
      if (ov.focusSpan) jumpToCoin(ov.focusCoin, ov.focusSpan[0], ov.focusSpan[1]);
      else jumpToCoin(ov.focusCoin);
    }
  };

  const followedSet = createMemo(() => {
    const s = new Set<string>();
    for (const w of walletWatches()?.watches ?? []) {
      if (w.notify) s.add(w.wallet.toLowerCase());
    }
    return s;
  });

  const toggleFollowWallet = async (wallet: string, label?: string, ev?: MouseEvent) => {
    ev?.stopPropagation();
    const key = wallet.toLowerCase();
    if (followBusy().has(key)) return;
    setFollowBusy((prev) => new Set([...prev, key]));
    try {
      if (followedSet().has(key)) {
        await deleteWalletWatch(wallet);
        toast({ tone: 'info', title: 'Unfollowed wallet', body: label ?? shortWallet(wallet) });
      } else {
        await saveWalletWatch(wallet, { label, minUsd: 50_000, notify: true });
        toast({ tone: 'info', title: 'Following wallet', body: `${label ?? shortWallet(wallet)} alerts active (≥$50K).` });
      }
      if (activeTab() === 'alerts') await refreshWatches();
      else await refreshWalletWatchesOnly();
    } catch (e) {
      toast({ tone: 'warn', title: 'Follow update failed', body: e instanceof Error ? e.message : String(e) });
    } finally {
      if (!disposed) {
        setFollowBusy((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
      }
    }
  };

  const removeWalletWatch = async (wallet: string, label?: string) => {
    const key = wallet.toLowerCase();
    if (followBusy().has(key)) return;
    setFollowBusy((prev) => new Set([...prev, key]));
    try {
      await deleteWalletWatch(wallet);
      toast({ tone: 'info', title: 'Removed wallet watch', body: label ?? shortWallet(wallet) });
      if (activeTab() === 'alerts') await refreshWatches();
      else await refreshWalletWatchesOnly();
    } catch (e) {
      toast({ tone: 'warn', title: 'Remove failed', body: e instanceof Error ? e.message : String(e) });
    } finally {
      if (!disposed) {
        setFollowBusy((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
      }
    }
  };

  const submitNewWalletWatch = async (e: SubmitEvent) => {
    e.preventDefault();
    const raw = newWallet().trim();
    if (!raw) return;
    const minUsd = Math.max(10_000, Number.isFinite(newMinUsd()) ? newMinUsd() : 50_000);
    setAlertBusy(true);
    try {
      await saveWalletWatch(raw, {
        label: newLabel().trim() || undefined,
        minUsd,
        notify: true,
      });
      setNewWallet('');
      setNewLabel('');
      toast({ tone: 'info', title: 'Wallet watch saved', body: `Alerts enabled for ${shortWallet(raw)} (≥$${formatTurnover(minUsd)}).` });
      if (activeTab() === 'alerts') await refreshWatches();
      else await refreshWalletWatchesOnly();
    } catch (err) {
      toast({ tone: 'warn', title: 'Could not follow wallet', body: err instanceof Error ? err.message : String(err) });
    } finally {
      if (!disposed) setAlertBusy(false);
    }
  };

  const toggleCoinWatch = async (c: string, curNotify: boolean) => {
    setAlertBusy(true);
    try {
      await saveWhaleWatch(c, 250_000, !curNotify);
      toast({ tone: 'info', title: curNotify ? `Muted ${c} alerts` : `Watching ${c} alerts`, body: curNotify ? 'Removed from coin watch list.' : 'Threshold ≥$250K + confluence alerts.' });
      if (activeTab() === 'alerts') await refreshWatches();
      else await refreshWalletWatchesOnly();
    } catch (err) {
      toast({ tone: 'warn', title: 'Coin watch failed', body: err instanceof Error ? err.message : String(err) });
    } finally {
      setAlertBusy(false);
    }
  };

  const sendTestAlert = async () => {
    setAlertBusy(true);
    try {
      const res = await sendTestConfluenceAlert(coin(), 15);
      toast({ tone: 'info', title: res.delivered ? 'Test alert delivered' : 'Test alert previewed', body: `${res.coin} · ${res.bias.toUpperCase()} (${res.score >= 0 ? `+${res.score}` : res.score})` });
    } catch (err) {
      toast({ tone: 'warn', title: 'Test alert failed', body: err instanceof Error ? err.message : String(err) });
    } finally {
      setAlertBusy(false);
    }
  };

  const radarEvents = createMemo(() => {
    const scope = radarScope();
    const c = coin();
    const min = radarMinUsd();
    const kind = radarKind();
    return whaleEvents()
      .filter((e) => e.usd >= min)
      .filter((e) => scope === 'all' || e.coin === c)
      .filter((e) => kind === 'all' || e.kind === kind)
      .slice(0, 120);
  });

  const radarFlow = createMemo(() => {
    let buy = 0;
    let sell = 0;
    for (const e of radarEvents()) {
      if (e.side === 'buy') buy += e.usd;
      else sell += e.usd;
    }
    const tot = buy + sell;
    return { buy, sell, buyPct: tot > 0 ? (buy / tot) * 100 : 50 };
  });

  const filteredPositions = createMemo<HlWhalePosition[]>(() => {
    const all = hlSnap()?.positions ?? [];
    if (posCoinFilter() === 'coin') return all.filter((p) => p.coin === coin());
    return all;
  });

  const totalHlExposure = createMemo(() =>
    (hlSnap()?.positions ?? []).reduce((sum, p) => sum + p.notionalUsd, 0),
  );

  const liquidityEvents = createMemo(() =>
    whaleEvents()
      .filter((e) => e.kind === 'wall' || e.kind === 'absorption' || e.kind === 'spoof')
      .slice(0, 60),
  );

  return (
    <div class="wi-root">
      <div class="wi-pulse">
        <span class="wi-pulse-title">
          <Icon name="droplet" size={13} />
          <span>Whale Intelligence</span>
        </span>
        <MarketButton panelId={id} market={market()} venue={false} />
        <span class="wi-pulse-stat num">
          <span>Radar:</span>
          <strong class="bull">B${formatTurnover(radarFlow().buy)}</strong>
          <span>/</span>
          <strong class="bear">S${formatTurnover(radarFlow().sell)}</strong>
        </span>
        <span class="wi-pulse-stat num">
          <span>HL Whales:</span>
          <strong>{hlSnap()?.trackedWallets ?? 0}</strong>
          <span>(${formatTurnover(totalHlExposure())} exp)</span>
        </span>
        <Show when={regimeSnap()}>
          {(rg) => (
            <span
              class="wi-badge"
              classList={{
                bull: rg().regime === 'calm',
                warn: rg().regime === 'nervous' || rg().regime === 'ranging',
                bear: rg().regime === 'free_fall',
              }}
              title={`${rg().coin} Deterministic Regime: ${rg().label} (${Number.isFinite(rg().confidence) ? `${Math.round(rg().confidence * 100)}% conf` : 'live'}) · Playbook: ${rg().playbook.summary}${rg().reasons.length ? ` · ${rg().reasons.join('; ')}` : ''}`}
            >
              {rg().label} · {rg().playbook.sizeMult.toFixed(2)}×
              {rg().playbook.blockNewEntries ? ' PAUSED' : ''}
            </span>
          )}
        </Show>
        <Show when={whaleServerLive()}>
          <span class="wi-pulse-stat" style={{ color: 'var(--bull)' }}>● Live 7d</span>
        </Show>
        <span style={{ 'margin-left': 'auto', display: 'inline-flex', gap: '4px' }}>
          <button
            class="wi-btn xs"
            classList={{ on: chartHeatOn() }}
            data-tip="Toggle Liquidity Heatmap on linked chart"
            onClick={toggleChartHeat}
          >
            <Icon name="flame" size={11} /> Heatmap
          </button>
          <button
            class="wi-btn xs"
            classList={{ on: chartWhalesOn() }}
            data-tip="Toggle Whale Marks on linked chart"
            onClick={toggleChartWhales}
          >
            <Icon name="droplet" size={11} /> Marks
          </button>
        </span>
      </div>

      <div class="wi-tabs">
        <For each={TABS}>
          {(t) => (
            <button class="wi-tab" classList={{ on: activeTab() === t.id }} onClick={() => setTab(t.id)}>
              <span>{t.label}</span>
              <Show when={t.id === 'radar' && radarEvents().length > 0}>
                <span class="wi-tab-cnt num">{radarEvents().length}</span>
              </Show>
              <Show when={t.id === 'positions' && (hlSnap()?.positions.length ?? 0) > 0}>
                <span class="wi-tab-cnt num">{hlSnap()!.positions.length}</span>
              </Show>
            </button>
          )}
        </For>
      </div>

      <div class="wi-body">
        <Switch>
          <Match when={activeTab() === 'radar'}>
            <div class="wi-bar">
              <span class="wi-seg">
                <button classList={{ on: radarScope() === 'all' }} onClick={() => setRadarScope('all')}>
                  All Coins
                </button>
                <button classList={{ on: radarScope() === 'coin' }} onClick={() => setRadarScope('coin')}>
                  {coin()} Only
                </button>
              </span>
              <select class="wi-select" value={radarMinUsd()} onChange={(e) => setRadarMinUsd(Number(e.currentTarget.value))}>
                <For each={RADAR_MIN_PRESETS}>{(v) => <option value={v}>≥ ${formatTurnover(v)}</option>}</For>
              </select>
              <span class="wi-seg">
                <For each={RADAR_KINDS}>
                  {(k) => (
                    <button classList={{ on: radarKind() === k.id }} onClick={() => setRadarKind(k.id)}>
                      {k.label}
                    </button>
                  )}
                </For>
              </span>
            </div>

            <Show when={(signalsSnap()?.slicers.length ?? 0) > 0}>
              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Active TWAP Slicers ({signalsSnap()!.slicers.length})</span>
                </div>
                <div class="wi-bar num">
                  <For each={signalsSnap()!.slicers.slice(0, 6)}>
                    {(s) => (
                      <span class="wi-pill">
                        <span classList={{ bull: s.side === 'buy', bear: s.side === 'sell' }}>{s.side.toUpperCase()}</span>
                        <span>{s.coin}</span>
                        <span class="dim">{whaleVenueName(s.venue)}</span>
                        <span>${formatTurnover(s.totalUsd)} (${formatTurnover(s.rateUsdMin)}/m)</span>
                      </span>
                    )}
                  </For>
                </div>
              </div>
            </Show>

            <div class="wi-card">
              <div class="wi-card-head">
                <span>Cross-Exchange Whale Radar ({radarEvents().length})</span>
                <span class="num dim">Click any event to jump chart</span>
              </div>
              <Show
                when={radarEvents().length > 0}
                fallback={<div class="wi-empty">Listening across Binance, Bybit, OKX, Coinbase, Hyperliquid, Lighter, Drift &amp; on-chain streams…</div>}
              >
                <div style={{ 'overflow-x': 'auto' }}>
                  <table class="wi-table num">
                    <thead>
                      <tr>
                        <th>Time</th>
                        <th>Coin</th>
                        <th>Kind</th>
                        <th>Venue</th>
                        <th class="r">Price</th>
                        <th class="r">Notional</th>
                        <th>Wallet / Note</th>
                      </tr>
                    </thead>
                    <tbody>
                      <For each={radarEvents()}>
                        {(ev) => {
                          const bull = ev.side === 'buy';
                          const dec = priceDecimals(ev.price);
                          return (
                            <tr class="clickable" onClick={() => jumpToEvent(ev)}>
                              <td class="dim">{formatClock(ev.at)}</td>
                              <td style={{ 'font-weight': '600' }}>{ev.coin}</td>
                              <td classList={{ bull, bear: !bull }}>
                                {KIND_SHORT[ev.kind]} {bull ? 'BUY' : 'SELL'}
                              </td>
                              <td>
                                <span style={{ display: 'inline-flex', 'align-items': 'center', gap: '4px' }}>
                                  <Show when={hasExchangeLogo(ev.venue)}>
                                    <ExchangeLogo exchange={exchangeOfVenue(ev.venue)} size={11} />
                                  </Show>
                                  <span>{whaleVenueLabel(ev.venue)}</span>
                                </span>
                              </td>
                              <td class="r" classList={{ bull, bear: !bull }}>
                                {formatPrice(ev.price, dec)}
                              </td>
                              <td class="r" style={{ 'font-weight': '700' }}>
                                ${formatTurnover(ev.usd)}
                              </td>
                              <td class="dim" style={{ 'max-width': '220px', overflow: 'hidden', 'text-overflow': 'ellipsis' }}>
                                {ev.wallet ? shortWallet(ev.wallet) : ''}
                                {ev.wallet && ev.label ? ' · ' : ''}
                                {ev.label ?? ''}
                              </td>
                            </tr>
                          );
                        }}
                      </For>
                    </tbody>
                  </table>
                </div>
              </Show>
            </div>
          </Match>

          <Match when={activeTab() === 'smart'}>
            <SmartMoneyView
              onJumpCoin={(c) => jumpToCoin(c)}
              onBacktestWallet={(w, lbl, v) => launchBacktest(w, lbl, v)}
              onPinWallet={(ov) => pinOverlayToChart(ov)}
            />
          </Match>

          <Match when={activeTab() === 'positions'}>
            <Show when={(hlSnap()?.coinExposure?.length ?? 0) > 0}>
              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Hyperliquid Whale Exposure by Coin</span>
                  <span class="wi-seg">
                    <button classList={{ on: posCoinFilter() === 'all' }} onClick={() => setPosCoinFilter('all')}>
                      All Coins
                    </button>
                    <button classList={{ on: posCoinFilter() === 'coin' }} onClick={() => setPosCoinFilter('coin')}>
                      {coin()} Only
                    </button>
                  </span>
                </div>
                <div class="wi-grid num">
                  <For each={hlSnap()!.coinExposure!.slice(0, 8)}>
                    {(exp) => {
                      const tot = exp.longUsd + exp.shortUsd;
                      const lPct = tot > 0 ? (exp.longUsd / tot) * 100 : 50;
                      return (
                        <div class="wi-kpi" style={{ cursor: 'pointer' }} onClick={() => jumpToCoin(exp.coin)}>
                          <div style={{ display: 'flex', 'justify-content': 'space-between', 'font-weight': '700' }}>
                            <span>{exp.coin}</span>
                            <span classList={{ bull: exp.netUsd >= 0, bear: exp.netUsd < 0 }}>{fmtSigned(exp.netUsd)}</span>
                          </div>
                          <div class="wi-exp-bar">
                            <i class="buy" style={{ width: `${lPct}%` }} />
                            <i class="sell" style={{ width: `${100 - lPct}%` }} />
                          </div>
                          <span class="wi-kpi-sub">
                            L${formatTurnover(exp.longUsd)} ({exp.longCount}) · S${formatTurnover(exp.shortUsd)} ({exp.shortCount})
                          </span>
                        </div>
                      );
                    }}
                  </For>
                </div>
              </div>
            </Show>

            <Show when={(hlSnap()?.recentChanges?.length ?? 0) > 0}>
              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Recent Position Exposure Changes ({hlSnap()!.recentChanges!.length})</span>
                </div>
                <div class="wi-bar num" style={{ 'font-size': '.64rem' }}>
                  <For each={hlSnap()!.recentChanges!.slice(0, 10)}>
                    {(ch) => (
                      <span class="wi-pill" style={{ cursor: 'pointer' }} onClick={() => jumpToCoin(ch.coin)}>
                        <span class="dim">{formatClock(ch.at)}</span>
                        <span classList={{ bull: ch.side === 'buy', bear: ch.side === 'sell' }}>{ch.coin}</span>
                        <span>${formatTurnover(ch.usd)}</span>
                        <span class="dim">{ch.label ?? (ch.wallet ? shortWallet(ch.wallet) : '')}</span>
                      </span>
                    )}
                  </For>
                </div>
              </div>
            </Show>

            <div class="wi-card">
              <div class="wi-card-head">
                <span>Active Whale Positions ({filteredPositions().length})</span>
              </div>
              <Show
                when={filteredPositions().length > 0}
                fallback={<div class="wi-empty">Polling Hyperliquid whale positions…</div>}
              >
                <div style={{ 'overflow-x': 'auto' }}>
                  <table class="wi-table num">
                    <thead>
                      <tr>
                        <th>Trader</th>
                        <th>Coin</th>
                        <th>Side</th>
                        <th class="r">Notional</th>
                        <th class="r">Entry</th>
                        <th class="r">Liq</th>
                        <th class="r">uPnL</th>
                        <th>Actions</th>
                      </tr>
                    </thead>
                    <tbody>
                      <For each={filteredPositions().slice(0, 80)}>
                        {(p) => {
                          const dec = priceDecimals(p.entryPx);
                          const isFollowed = () => followedSet().has(p.wallet.toLowerCase());
                          return (
                            <tr class="clickable" onClick={() => jumpToCoin(p.coin)}>
                              <td title={p.wallet}>{p.label || shortWallet(p.wallet)}</td>
                              <td style={{ 'font-weight': '600' }}>{p.coin}</td>
                              <td classList={{ bull: p.side === 'long', bear: p.side === 'short' }}>
                                {p.side.toUpperCase()}
                                {p.leverage ? ` ${p.leverage.toFixed(0)}x` : ''}
                              </td>
                              <td class="r">${formatTurnover(p.notionalUsd)}</td>
                              <td class="r">{formatPrice(p.entryPx, dec)}</td>
                              <td class="r dim">{p.liquidationPx ? formatPrice(p.liquidationPx, dec) : '—'}</td>
                              <td class="r" classList={{ bull: p.unrealizedPnl >= 0, bear: p.unrealizedPnl < 0 }}>
                                {fmtSigned(p.unrealizedPnl)}
                              </td>
                              <td>
                                <span class="sm-acts">
                                  <button
                                    class="wi-btn xs"
                                    classList={{ on: isFollowed() }}
                                    onClick={(e) => void toggleFollowWallet(p.wallet, p.label || undefined, e)}
                                  >
                                    {isFollowed() ? '★' : '☆'}
                                  </button>
                                    <button
                                      class="wi-btn xs"
                                      title="Pin this wallet's live entry & liquidation levels on the linked chart"
                                      onClick={(e) => {
                                        e.stopPropagation();
                                        const allPos = (hlSnap()?.positions ?? []).filter(
                                          (x) => x.wallet.toLowerCase() === p.wallet.toLowerCase(),
                                        );
                                        const ov = buildWalletProfileOverlay(
                                          p.wallet,
                                          p.label,
                                          allPos.length > 0 ? allPos : [p],
                                          p.coin,
                                        );
                                        setWalletChartOverlay(ov);
                                        pinOverlayToChart(ov);
                                        toast({
                                          tone: 'info',
                                          title: 'Pinned wallet to chart',
                                          body: `${ov.title} · ${p.coin} entry & liq lines active on chart.`,
                                        });
                                      }}
                                    >
                                      Pin
                                    </button>
                                    <button
                                      class="wi-btn xs"
                                      onClick={(e) => {
                                        e.stopPropagation();
                                        launchBacktest(p.wallet, p.label || undefined);
                                      }}
                                    >
                                      Test
                                    </button>
                                </span>
                              </td>
                            </tr>
                          );
                        }}
                      </For>
                    </tbody>
                  </table>
                </div>
              </Show>
            </div>
          </Match>

          <Match when={activeTab() === 'liquidity'}>
            <div class="wi-card">
              <div class="wi-card-head">
                <span>Live Orderbook Liquidity Heatmap</span>
                <button class="wi-btn primary xs" onClick={toggleChartHeat}>
                  <Icon name="flame" size={11} />
                  {chartHeatOn() ? 'Heatmap Active on Chart' : 'Enable Heatmap on Chart'}
                </button>
              </div>
              <div class="dim" style={{ 'font-size': '.67rem', 'line-height': '1.45' }}>
                Orderbook Heatmap renders live resting liquidity bands, wall migrations, and absorbed depth directly behind the linked {coin()} chart alongside the cross-exchange Liquidity Magnet Ladder below.
              </div>
            </div>

            <Show
              when={liqMap()}
              fallback={
                <div class="wi-card">
                  <div class="wi-card-head">
                    <span>Cross-Exchange Liquidity Magnet Ladder ({coin()})</span>
                  </div>
                  <Show
                    when={liqErr()}
                    fallback={
                      <div class="wi-empty">
                        Loading resting L2 walls &amp; Hyperliquid whale orders for {coin()}…
                      </div>
                    }
                  >
                    {(err) => <div class="wi-err">{err()}</div>}
                  </Show>
                </div>
              }
            >
              {(lm) => {
                const maxUsd = createMemo(() => {
                  let mx = 1;
                  for (const x of [...lm().asks, ...lm().bids]) {
                    if (x.totalUsd > mx) mx = x.totalUsd;
                  }
                  return mx;
                });
                const totRest = () => lm().bidTotalUsd + lm().askTotalUsd;
                const bidPct = () => (totRest() > 0 ? Math.max(0, Math.min(100, (lm().bidTotalUsd / totRest()) * 100)) : 50);
                const fmtDist = (d: number) => `${d >= 0 ? '+' : ''}${d.toFixed(2)}%`;
                const barW = (usd: number) => `${Math.max(0, Math.min(100, (usd / maxUsd()) * 100)).toFixed(1)}%`;
                return (
                  <div class="wi-card">
                    <div class="wi-card-head">
                      <span>Cross-Exchange Liquidity Magnet Ladder ({lm().coin})</span>
                      <span class="num" classList={{ bull: lm().imbalancePct > 0, bear: lm().imbalancePct < 0 }}>
                        Imbalance {lm().imbalancePct >= 0 ? '+' : ''}
                        {lm().imbalancePct.toFixed(1)}%
                      </span>
                    </div>
                    <div class="wi-bar num" style={{ 'justify-content': 'space-between', 'font-size': '.63rem' }}>
                      <span style={{ display: 'inline-flex', 'align-items': 'center', gap: '6px' }}>
                        <strong class="bull">Bid ${formatTurnover(lm().bidTotalUsd)}</strong>
                        <span class="wi-exp-bar" style={{ width: '96px' }}>
                          <span class="buy" style={{ width: `${bidPct().toFixed(1)}%` }} />
                          <span class="sell" style={{ width: `${(100 - bidPct()).toFixed(1)}%` }} />
                        </span>
                        <strong class="bear">Ask ${formatTurnover(lm().askTotalUsd)}</strong>
                      </span>
                      <span class="muted">
                        <Show when={lm().nearestAskMagnet}>
                          {(a) => (
                            <span>
                              Near Ask: <strong class="bear">{formatPrice(a().price, priceDecimals(a().price))}</strong> (${formatTurnover(a().totalUsd)}, {fmtDist(a().distancePct)})
                            </span>
                          )}
                        </Show>
                        <Show when={lm().nearestAskMagnet && lm().nearestBidMagnet}>{' · '}</Show>
                        <Show when={lm().nearestBidMagnet}>
                          {(b) => (
                            <span>
                              Near Bid: <strong class="bull">{formatPrice(b().price, priceDecimals(b().price))}</strong> (${formatTurnover(b().totalUsd)}, {fmtDist(b().distancePct)})
                            </span>
                          )}
                        </Show>
                      </span>
                    </div>
                    <Show
                      when={lm().asks.length > 0 || lm().bids.length > 0}
                      fallback={<div class="wi-empty">No large resting L2 walls or Hyperliquid whale limit orders active on {lm().coin} right now.</div>}
                    >
                      <div class="liq-ladder num">
                        <For each={[...lm().asks].reverse()}>
                          {(lvl) => {
                            const detail = `${lvl.venues.join(' + ')} · ${lvl.topNote}`;
                            return (
                              <button type="button" class="liq-row ask" onClick={() => jumpToCoin(lm().coin)}>
                                <span class="liq-row-bar" aria-hidden="true" style={{ width: barW(lvl.totalUsd) }} />
                                <strong class="bear">ASK</strong>
                                <span>{formatPrice(lvl.price, priceDecimals(lvl.price))}</span>
                                <span class="muted">{fmtDist(lvl.distancePct)}</span>
                                <strong>${formatTurnover(lvl.totalUsd)}</strong>
                                <span
                                  class="muted liq-row-note"
                                  title={detail}
                                >
                                  {detail}
                                </span>
                              </button>
                            );
                          }}
                        </For>
                        <Show when={lm().midPrice}>
                          {(mid) => (
                            <div class="liq-mid">
                              <span>MID {lm().coin}</span>
                              <span>{formatPrice(mid(), priceDecimals(mid()))}</span>
                            </div>
                          )}
                        </Show>
                        <For each={lm().bids}>
                          {(lvl) => {
                            const detail = `${lvl.venues.join(' + ')} · ${lvl.topNote}`;
                            return (
                              <button type="button" class="liq-row bid" onClick={() => jumpToCoin(lm().coin)}>
                                <span class="liq-row-bar" aria-hidden="true" style={{ width: barW(lvl.totalUsd) }} />
                                <strong class="bull">BID</strong>
                                <span>{formatPrice(lvl.price, priceDecimals(lvl.price))}</span>
                                <span class="muted">{fmtDist(lvl.distancePct)}</span>
                                <strong>${formatTurnover(lvl.totalUsd)}</strong>
                                <span
                                  class="muted liq-row-note"
                                  title={detail}
                                >
                                  {detail}
                                </span>
                              </button>
                            );
                          }}
                        </For>
                      </div>
                    </Show>
                  </div>
                );
              }}
            </Show>

            <div class="wi-two-col">
              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Active L2 Whale Walls ({signalsSnap()?.walls.length ?? 0})</span>
                  <span class="dim">{coin()}</span>
                </div>
                <Show
                  when={(signalsSnap()?.walls.length ?? 0) > 0}
                  fallback={<div class="wi-empty">No large active L2 walls tracked on {coin()} right now.</div>}
                >
                  <table class="wi-table num">
                    <thead>
                      <tr>
                        <th>Side</th>
                        <th class="r">Price</th>
                        <th class="r">Size</th>
                        <th>Status</th>
                        <th class="r">Dwell</th>
                      </tr>
                    </thead>
                    <tbody>
                      <For each={signalsSnap()!.walls.slice(0, 20)}>
                        {(w) => (
                          <tr class="clickable" onClick={() => jumpToCoin(w.coin)}>
                            <td classList={{ bull: w.side === 'buy', bear: w.side === 'sell' }}>{w.side === 'buy' ? 'BID' : 'ASK'}</td>
                            <td class="r">{formatPrice(w.price, priceDecimals(w.price))}</td>
                            <td class="r">${formatTurnover(w.usd)}</td>
                            <td class="dim">{w.status.replaceAll('_', ' ')}</td>
                            <td class="r dim">{Math.round(w.dwellS)}s</td>
                          </tr>
                        )}
                      </For>
                    </tbody>
                  </table>
                </Show>
              </div>

              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Hyperliquid Large Resting Orders ({hlSnap()?.orders.length ?? 0})</span>
                </div>
                <Show
                  when={(hlSnap()?.orders.length ?? 0) > 0}
                  fallback={<div class="wi-empty">No Hyperliquid resting whale orders ≥$250K detected right now.</div>}
                >
                  <table class="wi-table num">
                    <thead>
                      <tr>
                        <th>Type</th>
                        <th>Coin</th>
                        <th class="r">Price</th>
                        <th class="r">Size</th>
                        <th>Trader</th>
                      </tr>
                    </thead>
                    <tbody>
                      <For each={hlSnap()!.orders.slice(0, 20)}>
                        {(o) => (
                          <tr class="clickable" onClick={() => jumpToCoin(o.coin)}>
                            <td classList={{ bull: o.side === 'buy', bear: o.side === 'sell' }}>{hlOrderTag(o)}</td>
                            <td style={{ 'font-weight': '600' }}>{o.coin}</td>
                            <td class="r">{formatPrice(o.price, priceDecimals(o.price))}</td>
                            <td class="r">${formatTurnover(o.usd)}</td>
                            <td class="dim" title={o.wallet}>{o.label || shortWallet(o.wallet)}</td>
                          </tr>
                        )}
                      </For>
                    </tbody>
                  </table>
                </Show>
              </div>
            </div>

            <Show when={liquidityEvents().length > 0}>
              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Recent Wall Movements, Absorption &amp; Spoofs ({liquidityEvents().length})</span>
                </div>
                <table class="wi-table num">
                  <thead>
                    <tr>
                      <th>Time</th>
                      <th>Coin</th>
                      <th>Event</th>
                      <th class="r">Price</th>
                      <th class="r">USD</th>
                      <th>Detail</th>
                    </tr>
                  </thead>
                  <tbody>
                    <For each={liquidityEvents().slice(0, 25)}>
                      {(ev) => (
                        <tr class="clickable" onClick={() => jumpToEvent(ev)}>
                          <td class="dim">{formatClock(ev.at)}</td>
                          <td style={{ 'font-weight': '600' }}>{ev.coin}</td>
                          <td classList={{ bull: ev.side === 'buy', bear: ev.side === 'sell' }}>{KIND_SHORT[ev.kind]}</td>
                          <td class="r">{formatPrice(ev.price, priceDecimals(ev.price))}</td>
                          <td class="r">${formatTurnover(ev.usd)}</td>
                          <td class="dim">{ev.label ?? whaleVenueLabel(ev.venue)}</td>
                        </tr>
                      )}
                    </For>
                  </tbody>
                </table>
              </div>
            </Show>
          </Match>

          <Match when={activeTab() === 'tester'}>
            <WalletBacktestView
              initialWallets={btSeed()}
              initialVenue={btVenue()}
              onJumpChart={(c, fromMs, toMs) => jumpToCoin(c, fromMs, toMs)}
              onPlotOverlay={(ov) => pinOverlayToChart(ov)}
            />
          </Match>

          <Match when={activeTab() === 'alerts'}>
            <div class="wi-card">
              <div class="wi-card-head">
                <span>Telegram Delivery Status</span>
                <button class="wi-btn xs" disabled={alertBusy()} onClick={() => void sendTestAlert()}>
                  <Icon name="send" size={11} /> Test {coin()} Alert
                </button>
              </div>
              <div class="wi-bar" style={{ 'font-size': '.68rem' }}>
                <Show
                  when={walletWatches()}
                  fallback={
                    <span class="dim">
                      {watchesLoaded() ? '○ Alert server unreachable right now' : 'Loading Telegram alert status…'}
                    </span>
                  }
                >
                  {(ww) => (
                    <span classList={{ bull: ww().telegramLinked, bear: !ww().telegramLinked }}>
                      {ww().telegramLinked
                        ? '● Telegram chat linked — coin & wallet alerts deliver automatically'
                        : ww().telegramConfigured
                          ? '○ Link your Telegram chat in Settings → Notifications to receive push alerts'
                          : '○ Telegram bot not configured on this server (in-app alert log active)'}
                    </span>
                  )}
                </Show>
              </div>
              <div class="dim" style={{ 'font-size': '.63rem' }}>
                Bot commands: <code>/smart 30d</code> · <code>/follow 0x... label 50k</code> · <code>/unfollow 0x...</code> · <code>/watch BTC 250k</code>
              </div>
            </div>

            <div class="wi-two-col">
              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Followed Whale Wallets ({walletWatches()?.watches.length ?? 0}/{walletWatches()?.maxWatches ?? 20})</span>
                </div>
                <form class="wi-bar" onSubmit={(e) => void submitNewWalletWatch(e)}>
                  <input
                    class="wi-input"
                    style={{ flex: '2 1 130px' }}
                    placeholder="0x..., lighter#id, or Solana addr"
                    value={newWallet()}
                    onInput={(e) => setNewWallet(e.currentTarget.value)}
                  />
                  <input
                    class="wi-input"
                    style={{ flex: '1 1 80px' }}
                    placeholder="Label"
                    value={newLabel()}
                    onInput={(e) => setNewLabel(e.currentTarget.value)}
                  />
                  <input
                    class="wi-input num"
                    style={{ width: '74px' }}
                    type="number"
                    min="10000"
                    step="10000"
                    title="Min USD (≥$10K)"
                    value={newMinUsd()}
                    onInput={(e) => {
                      const v = e.currentTarget.valueAsNumber;
                      if (Number.isFinite(v) && v >= 0) setNewMinUsd(v);
                    }}
                  />
                  <button class="wi-btn primary" type="submit" disabled={alertBusy() || !newWallet().trim()}>
                    <Icon name="plus" size={11} /> Follow
                  </button>
                </form>

                <Show
                  when={(walletWatches()?.watches.length ?? 0) > 0}
                  fallback={<div class="wi-empty">No wallets followed yet. Add one above or click Follow on Smart Money.</div>}
                >
                  <table class="wi-table num">
                    <thead>
                      <tr>
                        <th>Wallet</th>
                        <th class="r">Min USD</th>
                        <th>Actions</th>
                      </tr>
                    </thead>
                    <tbody>
                      <For each={walletWatches()!.watches}>
                        {(w) => (
                          <tr>
                            <td title={w.wallet}>
                              <strong>{w.label || shortWallet(w.wallet)}</strong>
                              <Show when={w.label}>
                                <span class="dim"> ({shortWallet(w.wallet)})</span>
                              </Show>
                            </td>
                            <td class="r">${formatTurnover(w.minUsd)}</td>
                            <td>
                              <span class="sm-acts">
                                <Show when={w.isEvm}>
                                  <button class="wi-btn xs" onClick={() => launchBacktest(w.wallet, w.label ?? undefined)}>
                                    Test
                                  </button>
                                </Show>
                                <button
                                  class="wi-btn xs"
                                  disabled={followBusy().has(w.wallet.toLowerCase())}
                                  onClick={() => void removeWalletWatch(w.wallet, w.label ?? undefined)}
                                >
                                  Remove
                                </button>
                              </span>
                            </td>
                          </tr>
                        )}
                      </For>
                    </tbody>
                  </table>
                </Show>
              </div>

              <div class="wi-card">
                <div class="wi-card-head">
                  <span>Watched Coins (≥$250K &amp; Confluence Alerts)</span>
                </div>
                <div class="wi-bar">
                  <For each={WATCH_COINS}>
                    {(c) => {
                      const entry = () => coinWatches()?.watches.find((w) => w.coin === c);
                      const isOn = () => Boolean(entry()?.notify);
                      return (
                        <button class="wi-btn" classList={{ on: isOn() }} disabled={alertBusy()} onClick={() => void toggleCoinWatch(c, isOn())}>
                          <Icon name="alarm" size={11} />
                          <span>{c}</span>
                          <Show when={isOn() && entry()}>
                            <span class="num">≥${formatTurnover(entry()!.thresholdUsd)}</span>
                          </Show>
                        </button>
                      );
                    }}
                  </For>
                </div>

                <div class="wi-card-head" style={{ 'margin-top': '4px' }}>
                  <span>Smart Money Consensus Flips — 24h ({consensusFlips().length})</span>
                  <button
                    type="button"
                    class="wi-btn xs"
                    aria-label="Refresh consensus flips"
                    onClick={() => void refreshWatches()}
                  >
                    <Icon name="reset" size={10} /> Refresh
                  </button>
                </div>
                <Show when={flipsErr()}>{(err) => <div class="wi-err">{err()}</div>}</Show>
                <Show
                  when={consensusFlips().length > 0}
                  fallback={<div class="dim" style={{ 'font-size': '.63rem' }}>Fires automatically when ≥2 top Smart Money wallets flip the same coin within 15m.</div>}
                >
                  <div class="sm-list">
                    <For each={consensusFlips().slice(0, 6)}>
                      {(fl) => (
                        <button type="button" class="wi-kpi" onClick={() => jumpToCoin(fl.coin)}>
                          <div style={{ display: 'flex', 'justify-content': 'space-between', gap: '6px' }}>
                            <strong>
                              {fl.coin} ·{' '}
                              <span classList={{ bull: fl.direction === 'long', bear: fl.direction === 'short' }}>
                                CONSENSUS {fl.direction.toUpperCase()}
                              </span>
                            </strong>
                            <span class="dim num">{formatClock(fl.at)}</span>
                          </div>
                          <span class="wi-kpi-sub num">
                            {fl.walletCount} wallets (avg score {fl.avgSmartScore.toFixed(0)}) · ${formatTurnover(fl.totalUsd)} ·{' '}
                            {fl.wallets.slice(0, 3).map(shortWallet).join(', ')}
                            {fl.wallets.length > 3 ? ` +${fl.wallets.length - 3}` : ''}
                          </span>
                        </button>
                      )}
                    </For>
                  </div>
                </Show>

                <div class="wi-card-head" style={{ 'margin-top': '4px' }}>
                  <span>Recent Automated Alerts ({recentAlerts().length})</span>
                </div>
                <Show
                  when={recentAlerts().length > 0}
                  fallback={<div class="wi-empty">No recent confluence alerts fired yet.</div>}
                >
                  <div class="sm-list">
                    <For each={recentAlerts().slice(0, 6)}>
                      {(a) => (
                        <div class="wi-kpi" style={{ cursor: 'pointer' }} onClick={() => jumpToCoin(a.coin)}>
                          <div style={{ display: 'flex', 'justify-content': 'space-between', gap: '6px' }}>
                            <strong>
                              {a.coin} ·{' '}
                              <span classList={{ bull: a.bias === 'bullish', bear: a.bias === 'bearish' }}>
                                {a.bias.toUpperCase()} {a.score >= 0 ? `+${a.score}` : a.score}
                              </span>
                            </strong>
                            <span class="dim num">{formatClock(a.at)}</span>
                          </div>
                          <Show when={a.bullishFactors[0] || a.bearishFactors[0]}>
                            <span class="wi-kpi-sub">{a.bullishFactors[0] ?? a.bearishFactors[0]}</span>
                          </Show>
                        </div>
                      )}
                    </For>
                  </div>
                </Show>
              </div>
            </div>
          </Match>
        </Switch>
      </div>
    </div>
  );
}
