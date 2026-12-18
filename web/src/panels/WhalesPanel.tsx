/**
 * Whale Watcher workspace panel (Track 1):
 *  - Live cross-venue aggressive prints, multi-level sweeps, L2 whale walls / absorption / spoofs,
 *    and large liquidations across all reachable Tradoor exchanges.
 *  - Filters: min USD, scope (coin / market / watchlist), side, spot/perp, event kinds, and venues.
 *  - Hover-to-pause feed, link-group sync, audio/desktop alerts (`alert-ring.ts`),
 *    1-click plot-on-chart toggle, and click-to-jump-to-chart (`showSpan`).
 */
import { batch, createEffect, createMemo, createSignal, For, onCleanup, Show } from 'solid-js';
import { lazy } from '../lib/lazy';
import { chartControllers } from '../app/ui';
import { catalog } from '../lib/api';
import { useDismiss } from '../lib/dismiss';
import { ExchangeLogo, exchangeOfVenue } from '../lib/exchanges';
import { formatPrice, formatTurnover, priceDecimals } from '../lib/format';
import { deskApi, type VisualVerifyResponse } from '../lib/desk-api';
import { tl } from '../lib/i18n';
import { Icon } from '../lib/icons';
import { isMarket, parseMarket, symbolOf, venueLabel } from '../lib/markets';
import { tfMs } from '../lib/timeframes';
import { formatClock } from '../lib/timezone';
import { toast } from '../lib/toasts';
import type { WalletChartOverlay } from '../lib/wallet-overlay';
import { deleteWalletWatch, fetchWalletWatches, resolveCoinMarket, saveWalletWatch } from '../lib/whale-intel-api';
import type { BacktestVenue } from '../lib/whale-intel-types';
import { hlOrderTag } from '../lib/whale-detector';
import {
  askWhaleAi,
  fetchConfluenceAlerts,
  fetchDecisionEval,
  fetchWhaleAiStatus,
  fetchWhaleBrief,
  fetchWhaleBriefMarkdown,
  fetchWhalePositions,
  fetchWhaleSignals,
  fetchWhaleWatches,
  holdWhaleBook,
  holdWhaleCoin,
  runDecisionTest,
  saveWhaleWatch,
  sendTestConfluenceAlert,
  setDecisionMode,
  setWhaleAlertThreshold,
  whaleCoinOf,
  whaleEvents,
  whaleServerLive,
  whaleVenueStatus,
  type CoinVenueInfo,
} from '../lib/whale-kit';
import {
  ALL_WHALE_KINDS,
  hasExchangeLogo,
  isStablecoinFlowFor,
  KIND_LABEL,
  KIND_SHORT,
  readWhalePanel,
  shortWallet,
  whaleVenueLabel,
  whaleVenueName,
  writeWhalePanel,
  type ActiveSlicerSignal,
  type ConfluenceAlertRecord,
  type DecisionEngineStats,
  type DecisionEvalResponse,
  type DecisionMode,
  type HlWhaleOrder,
  type HlWhalePosition,
  type HlWhaleSnapshot,
  type TierFlowSnapshot,
  type WhaleAiStatus,
  type WhaleAiTurn,
  type WhaleBriefSnapshot,
  type WhaleEvent,
  type WhaleKind,
  type WhalePanelConfig,
} from '../lib/whale-types';
import type { ChartPanelState, WhalesPanelState } from '../workspace/model';
import { doc, marketOf, patchPanel, setPanelMarket, targetChart, timeframeOf } from '../workspace/store';
import { MarketButton } from './common';
import '../components/whales.css';

const MIN_PRESETS = [25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 5_000_000] as const;
const ALERT_PRESETS = [0, 250_000, 500_000, 1_000_000, 5_000_000] as const;
const TG_PRESETS = [0, 100_000, 250_000, 500_000, 1_000_000, 5_000_000] as const;
const CTX_WINDOWS = [15, 60, 240] as const;
const EVAL_HOURS = [24, 72, 168] as const;
const DECISION_MODES: readonly DecisionMode[] = ['shadow', 'gate', 'jev', 'openai', 'off'];
const MAX_ROWS = 200;
const SmartMoneyView = lazy(() => import('../components/SmartMoneyView'));
const WalletBacktestView = lazy(() => import('../components/WalletBacktestView'));

function fmtArchetype(raw: string | null | undefined): string {
  if (!raw) return '—';
  return raw
    .split('_')
    .filter(Boolean)
    .map((w) => w[0]!.toUpperCase() + w.slice(1))
    .join(' ');
}

const REGIME_LABELS: Record<string, string> = {
  long_buildup: 'Long Buildup',
  short_buildup: 'Short Buildup',
  short_covering: 'Short Covering',
  long_unwinding: 'Long Unwinding',
  mixed: 'Mixed OI',
  no_data: 'No OI Data',
};

function sizeTier(usd: number, minUsd: number): 0 | 1 | 2 | 3 {
  const base = Math.max(minUsd, 50_000);
  if (usd >= base * 10) return 3;
  if (usd >= base * 4) return 2;
  if (usd >= base * 2) return 1;
  return 0;
}

const SHORT_VENUE_TAG: Record<string, string> = {
  gmx: 'GMX',
  drift: 'DRF',
  bitcoin: 'BTC',
  ethereum: 'ETH',
  arbitrum: 'ARB',
  base: 'BASE',
  solana: 'SOL',
};

function shortVenueTag(venue: string): string {
  const base = venue.split('-')[0]!.toLowerCase();
  return SHORT_VENUE_TAG[base] ?? base.slice(0, 3).toUpperCase();
}

function hlDisplayName(label: string | undefined, wallet: string): string {
  const short = shortWallet(wallet);
  const trimmed = (label ?? '').trim();
  if (!trimmed || trimmed === short || trimmed.startsWith('HL Whale ')) return short;
  return trimmed;
}

export default function WhalesPanel(props: { panel: WhalesPanelState }) {
  const id = props.panel.id;
  const market = () => marketOf(props.panel);
  const cfg = createMemo(() => readWhalePanel(props.panel.cfg));
  const updateCfg = (patch: Partial<WhalePanelConfig>) => {
    const c = cfg();
    const next: WhalePanelConfig = {
      minUsd: patch.minUsd ?? c.minUsd,
      scope: patch.scope ?? c.scope,
      side: patch.side ?? c.side,
      marketKind: patch.marketKind ?? c.marketKind,
      hiddenKinds: patch.hiddenKinds ?? c.hiddenKinds,
      hiddenVenues: patch.hiddenVenues ?? c.hiddenVenues,
      alertUsd: patch.alertUsd ?? c.alertUsd,
    };
    patchPanel(id, { cfg: writeWhalePanel(next) });
  };
  const [coin, setCoin] = createSignal(whaleCoinOf(market()));
  const [tick, setTick] = createSignal(2);
  const [venues, setVenues] = createSignal<CoinVenueInfo[]>([]);
  const [filtersOpen, setFiltersOpen] = createSignal(false);
  const [paused, setPaused] = createSignal(false);
  const [frozen, setFrozen] = createSignal<WhaleEvent[]>([]);
  const [hlSnap, setHlSnap] = createSignal<HlWhaleSnapshot | null>(null);
  const [drawerView, setDrawerView] = createSignal<'feed' | 'hl' | 'ctx' | 'ai' | 'sm' | 'bt'>('feed');
  const [btWallets, setBtWallets] = createSignal<Array<{ wallet: string; label?: string }>>([]);
  const [btVenue, setBtVenue] = createSignal<BacktestVenue>('hyperliquid-perp');
  const [followedWallets, setFollowedWallets] = createSignal<Set<string>>(new Set());
  const [followBusy, setFollowBusy] = createSignal<Set<string>>(new Set());
  const [barMode, setBarMode] = createSignal<'vol' | 'avg'>('vol');
  const [ctxWin, setCtxWin] = createSignal<15 | 60 | 240>(15);
  const [ctxSnap, setCtxSnap] = createSignal<WhaleBriefSnapshot | null>(null);
  const [copyState, setCopyState] = createSignal<'' | 'brief' | 'mcp'>('');
  const [activeSlicers, setActiveSlicers] = createSignal<ActiveSlicerSignal[]>([]);
  const [aiStatus, setAiStatus] = createSignal<WhaleAiStatus | null>(null);
  const [aiProvider, setAiProvider] = createSignal<string>(
    typeof localStorage !== 'undefined' ? localStorage.getItem('tradoor-ai-provider') || 'auto' : 'auto',
  );
  const pickAiProvider = (next: string) => {
    setAiProvider(next);
    try {
      localStorage.setItem('tradoor-ai-provider', next);
    } catch {
      // ignore storage errors
    }
  };
  const [aiAlerts, setAiAlerts] = createSignal<ConfluenceAlertRecord[]>([]);
  const [aiTurns, setAiTurns] = createSignal<WhaleAiTurn[]>([]);
  const [aiInput, setAiInput] = createSignal('');
  const [aiBusy, setAiBusy] = createSignal(false);
  const [aiErr, setAiErr] = createSignal('');
  const [testAlertMsg, setTestAlertMsg] = createSignal('');
  const [testAlertBusy, setTestAlertBusy] = createSignal(false);
  const [visualBusy, setVisualBusy] = createSignal(false);
  const [visualRes, setVisualRes] = createSignal<VisualVerifyResponse | null>(null);
  const [visualErr, setVisualErr] = createSignal('');
  const [aiTab, setAiTab] = createSignal<'chat' | 'eval'>('chat');
  const [evalHours, setEvalHours] = createSignal<24 | 72 | 168>(72);
  const [evalSnap, setEvalSnap] = createSignal<DecisionEvalResponse | null>(null);
  const [evalBusy, setEvalBusy] = createSignal(false);
  const [evalNote, setEvalNote] = createSignal('');
  const hlView = () => drawerView() === 'hl';
  const ctxView = () => drawerView() === 'ctx';
  const aiView = () => drawerView() === 'ai';
  const smView = () => drawerView() === 'sm';
  const btView = () => drawerView() === 'bt';

  createEffect(() => {
    if (!hlView()) return;
    let alive = true;
    void fetchWalletWatches()
      .then((res) => {
        if (!alive) return;
        setFollowedWallets(new Set(res.watches.filter((w) => w.notify).map((w) => w.wallet.toLowerCase())));
      })
      .catch(() => {});
    onCleanup(() => {
      alive = false;
    });
  });

  const toggleFollowHlWallet = async (wallet: string, label: string, ev: MouseEvent) => {
    ev.stopPropagation();
    const key = wallet.toLowerCase();
    if (followBusy().has(key)) return;
    setFollowBusy((prev) => new Set([...prev, key]));
    try {
      if (followedWallets().has(key)) {
        await deleteWalletWatch(wallet);
        setFollowedWallets((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
        toast({ tone: 'info', title: 'Unfollowed wallet', body: label });
      } else {
        await saveWalletWatch(wallet, { label, minUsd: 50_000, notify: true });
        setFollowedWallets((prev) => {
          const next = new Set(prev);
          next.add(key);
          return next;
        });
        toast({ tone: 'info', title: 'Following wallet', body: `${label} pinned for Telegram alerts (≥$50K).` });
      }
    } catch (e) {
      toast({ tone: 'warn', title: 'Watch update failed', body: e instanceof Error ? e.message : String(e) });
    } finally {
      setFollowBusy((prev) => {
        const next = new Set(prev);
        next.delete(key);
        return next;
      });
    }
  };

  const openWalletBacktest = (wallet: string, label?: string, venue: BacktestVenue = 'hyperliquid-perp') => {
    batch(() => {
      setBtVenue(venue);
      setBtWallets([{ wallet, label }]);
      setDrawerView('bt');
    });
  };

  const pinOverlayToChart = (ov: WalletChartOverlay) => {
    const chart = linkedChart();
    if (chart && !chart.whales) {
      patchPanel(chart.id, { whales: true });
    }
    if (ov.focusCoin) {
      if (ov.focusSpan) jumpToCoin(ov.focusCoin, ov.focusSpan[0], ov.focusSpan[1]);
      else jumpToCoin(ov.focusCoin);
    }
  };

  let jumpSeq = 0;
  let jumpTimer: ReturnType<typeof setTimeout> | undefined;
  onCleanup(() => {
    jumpSeq++;
    clearTimeout(jumpTimer);
  });

  const jumpToCoin = (targetCoin: string, fromMs?: number, toMs?: number) => {
    const chart = linkedChart();
    if (!chart) return;
    const seq = ++jumpSeq;
    clearTimeout(jumpTimer);
    void resolveCoinMarket(targetCoin).then((nextMkt) => {
      if (seq !== jumpSeq) return;
      const switched = Boolean(nextMkt && nextMkt !== marketOf(chart));
      if (switched && nextMkt) setPanelMarket(chart.id, nextMkt);
      if (fromMs !== undefined && toMs !== undefined) {
        const pad = Math.max((toMs - fromMs) * 0.25, 30 * 60_000);
        const go = () => {
          if (seq === jumpSeq) chartControllers.get(chart.id)?.showSpan(fromMs - pad, toMs + pad);
        };
        if (switched) jumpTimer = setTimeout(go, 450);
        else go();
      }
    });
  };
  const [tgState, setTgState] = createSignal<{
    configured: boolean;
    linked: boolean;
    watches: Record<string, { thresholdUsd: number; notify: boolean }>;
  } | null>(null);
  const [tgBusy, setTgBusy] = createSignal(false);
  useDismiss(filtersOpen, () => setFiltersOpen(false));

  // Lazily fetch server Telegram whale watch state only when the filter popover opens.
  createEffect(() => {
    if (!filtersOpen()) return;
    let alive = true;
    void fetchWhaleWatches()
      .then((res) => {
        if (!alive) return;
        const map: Record<string, { thresholdUsd: number; notify: boolean }> = {};
        for (const w of res.watches) map[w.coin] = { thresholdUsd: w.thresholdUsd, notify: w.notify };
        setTgState({ configured: res.telegramConfigured, linked: res.telegramLinked, watches: map });
      })
      .catch(() => {});
    onCleanup(() => {
      alive = false;
    });
  });

  const tgCoinUsd = () => {
    const w = tgState()?.watches[coin()];
    return w && w.notify ? w.thresholdUsd : 0;
  };

  const setTgAlertUsd = async (usd: number) => {
    const c = coin();
    const notify = usd > 0;
    const threshold = notify ? Math.max(100_000, usd) : Math.max(100_000, tgCoinUsd() || 250_000);
    setTgBusy(true);
    try {
      const saved = await saveWhaleWatch(c, threshold, notify);
      setTgState((prev) =>
        prev
          ? {
              ...prev,
              watches: { ...prev.watches, [saved.coin]: { thresholdUsd: saved.thresholdUsd, notify: saved.notify } },
            }
          : prev,
      );
    } catch {
      // ignore transient error
    } finally {
      setTgBusy(false);
    }
  };

  // Keep normalized coin & price decimals in sync with market.
  createEffect(() => {
    const m = market();
    setCoin(whaleCoinOf(m));
    let alive = true;
    void catalog().then((c) => {
      if (!alive) return;
      setCoin(whaleCoinOf(m, c.products));
      const p = c.byMarket.get(m);
      if (p) setTick(p.priceDecimals ?? priceDecimals(p.lastPrice ?? 0));
    });
    onCleanup(() => {
      alive = false;
    });
  });

  // Collect watchlist markets when scope === 'watchlist'.
  const watchlistMarkets = createMemo(() => {
    const wl = Object.values(doc.panels).find((p) => p.type === 'watchlist');
    if (!wl || wl.type !== 'watchlist') return [market()];
    const list = wl.markets.filter((m) => isMarket(m) && !m.startsWith('index:')).slice(0, 6);
    return list.length > 0 ? list : [market()];
  });

  const watchlistCoins = createMemo(() => new Set(watchlistMarkets().map((m) => whaleCoinOf(m))));

  // Hold cross-venue streams for active coin (or top watchlist coins) + active market L2 book tracker.
  createEffect(() => {
    if (cfg().scope === 'watchlist') {
      const holds = watchlistMarkets().map((m) => holdWhaleCoin(m));
      setVenues(holds[0]?.venues() ?? []);
      onCleanup(() => {
        for (const h of holds) h.release();
      });
      return;
    }
    const held = holdWhaleCoin(market(), coin());
    createEffect(() => setVenues(held.venues()));
    onCleanup(() => held.release());
  });

  createEffect(() => {
    onCleanup(holdWhaleBook(market(), coin()));
  });

  // Wire global alert threshold from panel setting.
  createEffect(() => {
    setWhaleAlertThreshold(cfg().alertUsd);
  });

  // Poll tracked Hyperliquid whale positions best-effort every 45s.
  createEffect(() => {
    const queryCoin = cfg().scope === 'watchlist' ? undefined : coin();
    let alive = true;
    const load = () => {
      void fetchWhalePositions(queryCoin)
        .then((snap) => {
          if (alive && snap && Array.isArray(snap.positions)) setHlSnap(snap);
        })
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, 45_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  // Poll active server-detected TWAP slicers every 30s.
  createEffect(() => {
    const queryCoin = cfg().scope === 'watchlist' ? undefined : coin();
    let alive = true;
    const load = () => {
      void fetchWhaleSignals(queryCoin)
        .then((res) => {
          if (alive && Array.isArray(res?.slicers)) setActiveSlicers(res.slicers);
        })
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, 30_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  // Poll Step-2/3 full LLM-ready brief (confluence, Whale VWAP, tiered CVD, NL/NS OI, ±X% depth, L/S, on-chain) while CTX drawer is open.
  createEffect(() => {
    if (!ctxView()) return;
    const c = coin();
    const w = ctxWin();
    let alive = true;
    const load = () => {
      void fetchWhaleBrief(c, w)
        .then((res) => {
          if (alive && res?.coin === c) setCtxSnap(res);
        })
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, 15_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  // Poll AI/alert readiness & recent confluence alerts while the AI drawer is open.
  createEffect(() => {
    if (!aiView()) return;
    let alive = true;
    const load = () => {
      void fetchWhaleAiStatus()
        .then((s) => {
          if (alive) setAiStatus(s);
        })
        .catch(() => {});
      void fetchConfluenceAlerts(undefined, 12)
        .then((res) => {
          if (alive && Array.isArray(res?.alerts)) setAiAlerts(res.alerts);
        })
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, 20_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  // Poll System-1 calibration scorecard when AI → Scorecard sub-tab is open.
  const refreshEval = (hours = evalHours()) => {
    void fetchDecisionEval(hours)
      .then((res) => setEvalSnap(res))
      .catch(() => {});
  };
  createEffect(() => {
    if (!aiView() || aiTab() !== 'eval') return;
    const h = evalHours();
    let alive = true;
    const load = () => {
      void fetchDecisionEval(h)
        .then((res) => {
          if (alive) setEvalSnap(res);
        })
        .catch(() => {});
    };
    load();
    const timer = setInterval(load, 30_000);
    onCleanup(() => {
      alive = false;
      clearInterval(timer);
    });
  });

  const handleRunBakeoff = async () => {
    if (evalBusy()) return;
    setEvalBusy(true);
    setEvalNote('');
    try {
      const res = await runDecisionTest(coin(), ctxWin(), true);
      setEvalNote(`${res.coin}: ${res.summary}`);
      refreshEval();
    } catch (e) {
      setEvalNote(e instanceof Error ? e.message : 'Decision bake-off failed');
    } finally {
      setEvalBusy(false);
    }
  };

  const handleChangeDecisionMode = async (next: DecisionMode) => {
    setEvalNote('');
    try {
      const res = await setDecisionMode(next);
      setAiStatus((prev) => (prev ? { ...prev, decisions: res.status } : prev));
      setEvalSnap((prev) => (prev ? { ...prev, status: res.status } : prev));
      setEvalNote(`Mode switched to ${res.mode.toUpperCase()}`);
    } catch (e) {
      setEvalNote(e instanceof Error ? e.message : 'Mode update failed');
    }
  };

  const submitAiQuestion = async (promptText: string, includeScan = false) => {
    const q = promptText.trim();
    if (!q || aiBusy()) return;
    setAiErr('');
    setAiInput('');
    const prevTurns = aiTurns();
    const history = prevTurns
      .filter((t) => !t.unconfigured)
      .slice(-6)
      .map((t) => ({ role: t.role, content: t.content }));
    setAiTurns([...prevTurns, { role: 'user', content: q, at: Date.now() }]);
    setAiBusy(true);
    try {
      const chosen = aiProvider();
      const res = await askWhaleAi({
        coin: coin(),
        windowMin: ctxWin(),
        question: q,
        ...(chosen !== 'auto' ? { provider: chosen } : {}),
        includeScan,
        history,
      });
      const scoreStr = `${res.score >= 0 ? '+' : ''}${res.score}`;
      const meta = `${res.coin} · ${res.bias.toUpperCase()} (${scoreStr}, ${res.anomalyCount} sig)${res.model ? ` · ${res.model}` : ''}`;
      if (res.configured && res.answer) {
        setAiTurns((list) => [...list, { role: 'assistant', content: res.answer!, at: Date.now(), meta, briefMarkdown: res.briefMarkdown }]);
      } else {
        setAiTurns((list) => [
          ...list,
          {
            role: 'assistant',
            content: res.hint ?? 'LLM API key is not configured yet. Copy the live brief below to paste into any LLM.',
            at: Date.now(),
            meta,
            briefMarkdown: res.briefMarkdown,
            unconfigured: true,
          },
        ]);
      }
    } catch (e) {
      setAiErr(e instanceof Error ? e.message : 'AI request failed');
    } finally {
      setAiBusy(false);
    }
  };

  const triggerTestConfluenceAlert = async () => {
    if (testAlertBusy()) return;
    setTestAlertBusy(true);
    setTestAlertMsg('');
    try {
      const res = await sendTestConfluenceAlert(coin(), ctxWin(), aiProvider());
      setTestAlertMsg(
        res.delivered
          ? `Sent ${res.coin} test alert (${res.bias.toUpperCase()}${res.aiIncluded ? ' + AI' : ''})`
          : 'Not linked yet — link Telegram/Discord in Settings → Alerts',
      );
      setTimeout(() => setTestAlertMsg(''), 5_000);
    } catch (e) {
      setTestAlertMsg(e instanceof Error ? e.message : 'Test alert failed');
    } finally {
      setTestAlertBusy(false);
    }
  };

  const triggerVisualVerify = async () => {
    if (visualBusy()) return;
    setVisualBusy(true);
    setVisualErr('');
    try {
      const res = await deskApi.visualVerify(coin(), 180);
      setVisualRes(res);
    } catch (e) {
      setVisualErr(e instanceof Error ? e.message : 'Visual heatmap check failed');
    } finally {
      setVisualBusy(false);
    }
  };

  const copyAiBrief = async () => {
    try {
      const md = await fetchWhaleBriefMarkdown(coin(), ctxWin());
      await navigator.clipboard.writeText(md);
      setCopyState('brief');
      setTimeout(() => setCopyState(''), 2_000);
    } catch {
      // clipboard or network unavailable
    }
  };

  const copyMcpUrl = async () => {
    try {
      const url = `${window.location.origin}/api/mcp`;
      await navigator.clipboard.writeText(url);
      setCopyState('mcp');
      setTimeout(() => setCopyState(''), 2_000);
    } catch {
      // clipboard unavailable
    }
  };

  const hlPositions = createMemo((): HlWhalePosition[] => hlSnap()?.positions ?? []);
  const hlOrders = createMemo((): HlWhaleOrder[] => hlSnap()?.orders ?? []);

  const hiddenKinds = () => cfg().hiddenKinds;
  const hiddenVenues = () => cfg().hiddenVenues;

  const liveFiltered = createMemo(() => {
    const m = market();
    const c = coin();
    const conf = cfg();
    const scope = conf.scope;
    const wlCoins = watchlistCoins();
    const wlHasMajor = wlCoins.has('BTC') || wlCoins.has('ETH');
    const min = conf.minUsd;
    const side = conf.side;
    const mk = conf.marketKind;
    const hk = conf.hiddenKinds;
    const hv = conf.hiddenVenues;
    const out: WhaleEvent[] = [];
    for (const ev of whaleEvents()) {
      if (scope === 'market' && ev.market !== m) continue;
      if (scope === 'coin' && ev.coin !== c && !isStablecoinFlowFor(ev, c)) continue;
      if (scope === 'watchlist' && !wlCoins.has(ev.coin) && !(wlHasMajor && ev.kind === 'onchain_flow' && (ev.coin === 'USDT' || ev.coin === 'USDC'))) continue;
      if (ev.usd < min) continue;
      if (side !== 'all' && ev.side !== side) continue;
      if (mk !== 'all' && ev.marketKind !== mk) continue;
      if (hk.has(ev.kind)) continue;
      if (hv.has(ev.venue)) continue;
      out.push(ev);
      if (out.length >= MAX_ROWS) break;
    }
    return out;
  });

  const rows = () => (paused() ? frozen() : liveFiltered());
  const bufferedCount = createMemo(() => {
    if (!paused()) return 0;
    const topId = frozen()[0]?.id;
    const list = liveFiltered();
    if (!topId) return list.length;
    const idx = list.findIndex((e) => e.id === topId);
    return idx === -1 ? list.length : idx;
  });

  const stats = createMemo(() => {
    let buy = 0;
    let sell = 0;
    let buyN = 0;
    let sellN = 0;
    for (const ev of liveFiltered()) {
      if (ev.side === 'buy') {
        buy += ev.usd;
        buyN += 1;
      } else {
        sell += ev.usd;
        sellN += 1;
      }
    }
    const total = buy + sell;
    const avgBuy = buyN > 0 ? buy / buyN : 0;
    const avgSell = sellN > 0 ? sell / sellN : 0;
    const avgTotal = avgBuy + avgSell;
    return {
      buy,
      sell,
      avgBuy,
      avgSell,
      delta: buy - sell,
      buyPct: total > 0 ? (buy / total) * 100 : 50,
      avgBuyPct: avgTotal > 0 ? (avgBuy / avgTotal) * 100 : 50,
    };
  });

  const liveVenueCount = createMemo(() => venues().filter((v) => whaleVenueStatus[v.market] === 'live').length);

  /** Find the best chart panel to sync/jump to (same link group first, else targetChart). */
  const linkedChart = (): ChartPanelState | null => {
    const charts = Object.values(doc.panels).filter((p): p is ChartPanelState => p.type === 'chart');
    if (props.panel.link) {
      const match = charts.find((c) => c.link === props.panel.link);
      if (match) return match;
    }
    const tgt = targetChart();
    return tgt?.type === 'chart' ? tgt : charts[0] ?? null;
  };

  const chartWhalesOn = () => linkedChart()?.whales === true;

  const toggleChartOverlay = () => {
    const chart = linkedChart();
    if (!chart) return;
    patchPanel(chart.id, { whales: !chart.whales });
  };

  const jumpToEvent = (ev: WhaleEvent) => {
    const chart = linkedChart();
    if (!chart) return;
    // Navigate the linked chart to the event's market/time without overriding a user who turned Whales OFF.
    const chartCoin = whaleCoinOf(marketOf(chart));
    if (isMarket(ev.market) && chartCoin !== ev.coin) {
      setPanelMarket(chart.id, ev.market);
    }
    const bar = tfMs(timeframeOf(chart));
    const pad = Math.max(bar * 20, 15 * 60_000);
    const ctrl = chartControllers.get(chart.id);
    if (ctrl) ctrl.showSpan(ev.at - pad, ev.at + pad);
  };

  const jumpToHlPosition = (pos: HlWhalePosition) => {
    const chart = linkedChart();
    if (!chart) return;
    const hlMarket = `hyperliquid-perp:${pos.coin}USD`;
    const chartCoin = whaleCoinOf(marketOf(chart));
    if (chartCoin !== pos.coin && isMarket(hlMarket)) {
      setPanelMarket(chart.id, hlMarket);
    }
  };

  const toggleKind = (kind: WhaleKind) => {
    const next = new Set(hiddenKinds());
    if (next.has(kind)) next.delete(kind);
    else next.add(kind);
    updateCfg({ hiddenKinds: next });
  };

  const toggleVenue = (venue: string) => {
    const next = new Set(hiddenVenues());
    if (next.has(venue)) next.delete(venue);
    else next.add(venue);
    updateCfg({ hiddenVenues: next });
  };

  const setAlertUsd = (usd: number) => {
    updateCfg({ alertUsd: usd });
    if (usd > 0 && typeof Notification !== 'undefined' && Notification.permission === 'default') {
      void Notification.requestPermission().catch(() => {});
    }
  };

  const pauseFeed = () => {
    setFrozen(liveFiltered());
    setPaused(true);
  };

  const resumeFeed = () => {
    setPaused(false);
  };

  const activeFilterCount = createMemo(
    () =>
      (cfg().side !== 'all' ? 1 : 0) +
      (cfg().marketKind !== 'all' ? 1 : 0) +
      hiddenKinds().size +
      hiddenVenues().size,
  );

  return (
    <div class="panelcol whales">
      <div class="toolbar">
        <MarketButton panelId={id} market={market()} venue={false} />
        <select
          data-tip="Watch this market, all venues for this coin, or your watchlist"
          value={cfg().scope}
          onChange={(e) => updateCfg({ scope: e.currentTarget.value as WhalePanelConfig['scope'] })}
        >
          <option value="coin">{coin()} all</option>
          <option value="market">{tl('Market')}</option>
          <option value="watchlist">{tl('Watchlist')}</option>
        </select>
        <select
          data-tip="Minimum USD notional"
          value={cfg().minUsd}
          onChange={(e) => updateCfg({ minUsd: Number(e.currentTarget.value) })}
        >
          <For each={MIN_PRESETS}>{(v) => <option value={v}>≥ ${formatTurnover(v)}</option>}</For>
        </select>
        <button
          class="tb wh-chart-btn"
          classList={{ on: chartWhalesOn() }}
          data-tip="Toggle whale markers on the linked chart"
          onClick={toggleChartOverlay}
        >
          <Icon name="droplet" size={12} />
          <span class="tb-word">{tl('Chart')}</span>
        </button>
        <button
          class="tb"
          classList={{ on: filtersOpen() || activeFilterCount() > 0 }}
          data-tip="Filter event kinds, side, market type, venues & alerts"
          onPointerDown={(e) => e.stopPropagation()}
          onClick={() => setFiltersOpen((v) => !v)}
        >
          <Icon name="filter" size={12} />
          <Show when={activeFilterCount() > 0}>
            <span class="dim">{activeFilterCount()}</span>
          </Show>
        </button>
      </div>

      <div class="wh-bar">
        <span class="wh-bs bull num">
          {barMode() === 'avg' ? 'μB$' : 'B$'}
          {formatTurnover(barMode() === 'avg' ? stats().avgBuy : stats().buy)}
        </span>
        <span
          class="wh-split clickable"
          data-tip={
            barMode() === 'avg'
              ? 'Average Buy vs Sell print size (click to switch to Total Volume)'
              : 'Buy vs Sell whale volume in feed (click to switch to Avg Print Size)'
          }
          onClick={() => setBarMode((m) => (m === 'vol' ? 'avg' : 'vol'))}
        >
          <i class="buy" style={{ width: `${barMode() === 'avg' ? stats().avgBuyPct : stats().buyPct}%` }} />
          <i class="sell" style={{ width: `${100 - (barMode() === 'avg' ? stats().avgBuyPct : stats().buyPct)}%` }} />
        </span>
        <span class="wh-bs bear num">
          {barMode() === 'avg' ? 'μS$' : 'S$'}
          {formatTurnover(barMode() === 'avg' ? stats().avgSell : stats().sell)}
        </span>
        <span
          class="wh-vstat dim num"
          data-tip={whaleServerLive() ? 'Connected print venues · Server 7d history & SSE active' : 'Connected print venues'}
        >
          {liveVenueCount()}/{venues().length || 1}
          <Show when={whaleServerLive()}>
            <span class="wh-48h">·7d</span>
          </Show>
        </span>
        <button
          class="wh-hl-tab"
          classList={{ on: ctxView() }}
          data-tip="Toggle Whale VWAP, Retail/Whale Spot-vs-Perp CVD, NL/NS OI attribution & ±X% Depth"
          onClick={() => setDrawerView((v) => (v === 'ctx' ? 'feed' : 'ctx'))}
        >
          CTX
        </button>
        <button
          class="wh-hl-tab"
          classList={{ on: aiView() }}
          data-tip="In-app AI microstructure analyst & automated confluence alerts"
          onClick={() => setDrawerView((v) => (v === 'ai' ? 'feed' : 'ai'))}
        >
          AI
        </button>
        <button
          class="wh-hl-tab"
          classList={{ on: smView() }}
          data-tip="Hyperliquid Smart Money Leaderboard ranked by score, PnL & ROI"
          onClick={() => setDrawerView((v) => (v === 'sm' ? 'feed' : 'sm'))}
        >
          SM
        </button>
        <button
          class="wh-hl-tab"
          classList={{ on: btView() }}
          data-tip="Wallet-Follow Strategy Tester: backtest copy-trading top wallets"
          onClick={() => setDrawerView((v) => (v === 'bt' ? 'feed' : 'bt'))}
        >
          BT
        </button>
        <Show when={hlPositions().length > 0 || hlOrders().length > 0}>
          <button
            class="wh-hl-tab"
            classList={{ on: hlView() }}
            data-tip="Toggle tracked Hyperliquid whale open positions, liquidations & resting open orders"
            onClick={() => setDrawerView((v) => (v === 'hl' ? 'feed' : 'hl'))}
          >
            HL <span class="num">{hlPositions().length + hlOrders().length}</span>
          </button>
        </Show>
      </div>

      <Show when={drawerView() === 'feed' && activeSlicers().length > 0}>
        <div class="wh-slicer-strip">
          <For each={activeSlicers().slice(0, 2)}>
            {(s) => {
              const bull = s.side === 'buy';
              return (
                <div
                  class="wh-slicer-row"
                  classList={{ bull, bear: !bull }}
                  data-tip={`Active ${s.profile} TWAP on ${whaleVenueLabel(s.venue)} · ${s.clips} clips · VWAP ${formatPrice(s.vwap)} · Total $${formatTurnover(s.totalUsd)}`}
                >
                  <span class="wh-badge k-slicer" classList={{ bull, bear: !bull }}>
                    TWAP
                  </span>
                  <span class="wh-slicer-venue">{whaleVenueName(s.venue)}</span>
                  <span class="num">
                    ~${formatTurnover(s.clipUsd)}/{s.everyS}s
                  </span>
                  <span class="num wh-slicer-rate" classList={{ bull, bear: !bull }}>
                    ${formatTurnover(s.rateUsdMin)}/m
                  </span>
                  <span class="dim num">{Math.round(s.durationMin)}m</span>
                </div>
              );
            }}
          </For>
        </div>
      </Show>

      <Show when={filtersOpen()}>
        <div class="wh-pop" onPointerDown={(e) => e.stopPropagation()}>
          <div class="wh-menu-row">
            <span class="dim">{tl('Side')}</span>
            <span class="wh-seg">
              <For each={['all', 'buy', 'sell'] as const}>
                {(s) => (
                  <button classList={{ on: cfg().side === s }} onClick={() => updateCfg({ side: s })}>
                    {s === 'all' ? tl('All') : s === 'buy' ? tl('Buy') : tl('Sell')}
                  </button>
                )}
              </For>
            </span>
          </div>
          <div class="wh-menu-row">
            <span class="dim">{tl('Market')}</span>
            <span class="wh-seg">
              <For each={['all', 'spot', 'perp', 'onchain'] as const}>
                {(mk) => (
                  <button classList={{ on: cfg().marketKind === mk }} onClick={() => updateCfg({ marketKind: mk })}>
                    {mk === 'all' ? tl('All') : mk === 'spot' ? tl('Spot') : mk === 'perp' ? tl('Perp') : tl('Chain')}
                  </button>
                )}
              </For>
            </span>
          </div>
          <div class="wh-menu-row">
            <span class="dim">{tl('Sound alert')}</span>
            <select value={cfg().alertUsd} onChange={(e) => setAlertUsd(Number(e.currentTarget.value))}>
              <For each={ALERT_PRESETS}>{(v) => <option value={v}>{v === 0 ? tl('Off') : `≥ $${formatTurnover(v)}`}</option>}</For>
            </select>
          </div>
          <Show when={tgState()?.configured}>
            <div class="wh-menu-row">
              <span class="dim" data-tip="Server Telegram alerts (≥$100K floor, 60s cooldown per coin)">
                {tl('Telegram')} ({coin()})
              </span>
              <Show
                when={tgState()!.linked}
                fallback={
                  <span class="dim" style={{ 'font-size': '10px' }}>
                    {tl('Link in Settings')}
                  </span>
                }
              >
                <select disabled={tgBusy()} value={tgCoinUsd()} onChange={(e) => void setTgAlertUsd(Number(e.currentTarget.value))}>
                  <For each={TG_PRESETS}>{(v) => <option value={v}>{v === 0 ? tl('Off') : `≥ $${formatTurnover(v)}`}</option>}</For>
                </select>
              </Show>
            </div>
          </Show>
          <div>
            <div class="dim" style={{ 'margin-bottom': '4px' }}>
              {tl('Signals')}
            </div>
            <div class="wh-kinds">
              <For each={ALL_WHALE_KINDS}>
                {(k) => (
                  <label class="wh-check">
                    <input type="checkbox" checked={!hiddenKinds().has(k)} onChange={() => toggleKind(k)} />
                    <span>{tl(KIND_LABEL[k])}</span>
                  </label>
                )}
              </For>
            </div>
          </div>
          <Show when={venues().length > 0}>
            <div>
              <div class="dim" style={{ 'margin-bottom': '4px' }}>
                {tl('Venues')}
              </div>
              <div class="wh-venues-grid">
                <For each={venues()}>
                  {(v) => {
                    const st = () => whaleVenueStatus[v.market] ?? 'connecting';
                    return (
                      <button
                        class="wh-vchip"
                        classList={{ off: hiddenVenues().has(v.venue) }}
                        onClick={() => toggleVenue(v.venue)}
                      >
                        <i class={`wh-vdot ${st()}`} />
                        <ExchangeLogo exchange={exchangeOfVenue(v.venue)} size={10} />
                        <span>{venueLabel(v.market)}</span>
                      </button>
                    );
                  }}
                </For>
              </div>
            </div>
          </Show>
        </div>
      </Show>

      <div class="wh-body">
        <Show
          when={smView()}
          fallback={
        <Show
          when={btView()}
          fallback={
        <Show
          when={aiView()}
          fallback={
        <div class="scroll" onMouseEnter={pauseFeed} onMouseLeave={resumeFeed}>
          <Show
            when={ctxView()}
            fallback={
              <Show
                when={hlView()}
                fallback={
              <Show
                when={rows().length > 0}
                fallback={
                  <div class="empty">
                    {tl('Listening across reachable exchanges, DEXs & on-chain CEX flows for whale activity…')}
                  </div>
                }
              >
                <table class="grid tape">
                  <thead>
                    <tr>
                      <th class="wh-t">{tl('Time')}</th>
                      <th class="wh-k">{tl('Type')}</th>
                      <th class="wh-v">{tl('Venue')}</th>
                      <th class="wh-p num">{tl('Price')}</th>
                      <th class="wh-s num">{tl('Size')}</th>
                    </tr>
                  </thead>
                  <tbody>
                    <For each={rows()}>
                      {(ev) => {
                        const bull = ev.side === 'buy';
                        const tier = sizeTier(ev.usd, cfg().minUsd);
                        const d = parseMarket(ev.market)?.symbol === symbolOf(market()) ? tick() : priceDecimals(ev.price);
                        const clk = formatClock(ev.at);
                        const hasLogo = hasExchangeLogo(ev.venue);
                        const walletTag = ev.wallet ? shortWallet(ev.wallet) : '';
                        const tipParts = [
                          clk,
                          whaleVenueLabel(ev.venue),
                          ev.label,
                          walletTag ? `Wallet ${ev.wallet}` : '',
                          'Click to jump on chart',
                        ].filter(Boolean);
                        const stableTag = isStablecoinFlowFor(ev, coin()) ? ev.coin : '';
                        return (
                          <tr
                            classList={{ bull, bear: !bull, t1: tier === 1, t2: tier === 2, t3: tier === 3 }}
                            data-tip={tipParts.join(' · ')}
                            onClick={() => jumpToEvent(ev)}
                          >
                            <td class="wh-t num dim">
                              {clk.slice(0, 5)}
                              <span class="wh-sec">{clk.slice(5)}</span>
                            </td>
                            <td class="wh-k">
                              <span class={`wh-badge k-${ev.kind}`} classList={{ bull, bear: !bull }}>
                                {KIND_SHORT[ev.kind]}
                                {(ev.prints ?? 1) > 1 ? `×${ev.prints}` : ''}
                              </span>
                            </td>
                            <td class="wh-v">
                              <div class="wh-cell-stack">
                                <span class="wh-cell-venue">
                                  <Show when={hasLogo}>
                                    <ExchangeLogo exchange={exchangeOfVenue(ev.venue)} size={11} />
                                  </Show>
                                  <Show when={!hasLogo}>
                                    <span class="wh-vshort">{shortVenueTag(ev.venue)}</span>
                                  </Show>
                                  <span class={cfg().scope === 'watchlist' ? 'wh-vcoin' : 'wh-vname'}>
                                    {cfg().scope === 'watchlist' ? ev.coin : whaleVenueName(ev.venue)}
                                  </span>
                                  <span class="wh-sub">
                                    {stableTag || (ev.marketKind === 'spot' ? 'S' : ev.marketKind === 'perp' ? 'P' : 'C')}
                                  </span>
                                </span>
                                <Show when={walletTag}>
                                  <span class="wh-wbadge wh-wallet-sub num" title={ev.wallet}>
                                    {walletTag}
                                  </span>
                                </Show>
                              </div>
                            </td>
                            <td class="wh-p num" classList={{ bull, bear: !bull }}>
                              {formatPrice(ev.price, d)}
                            </td>
                            <td class="wh-s num" style={{ 'font-weight': tier >= 2 ? '700' : undefined }}>
                              ${formatTurnover(ev.usd)}
                            </td>
                          </tr>
                        );
                      }}
                    </For>
                  </tbody>
                </table>
              </Show>
            }
          >
            <div class="wh-hl-drawer">
              <div class="wh-hl-head">
                <div class="wh-hl-htitle">
                  <strong>Hyperliquid Tracked Whales</strong>
                  <span class="wh-hl-hmeta num">
                    {hlSnap()?.trackedWallets ?? 0} wallets
                    <Show when={typeof hlSnap()?.hlp?.accountValue === 'number' && (hlSnap()!.hlp!.accountValue as number) > 0}>
                      {' · HLP $'}
                      {formatTurnover(hlSnap()!.hlp!.accountValue as number)}
                    </Show>
                  </span>
                </div>
                <button class="wh-hl-tab" onClick={() => setDrawerView('feed')}>
                  {tl('Feed')}
                </button>
              </div>
              <Show
                when={hlPositions().length > 0}
                fallback={<div class="empty">{tl('No tracked Hyperliquid whale positions above $50K for this scope.')}</div>}
              >
                <div class="wh-hl-cards">
                  <For each={hlPositions()}>
                    {(p) => {
                      const isLong = p.side === 'long';
                      const pnlPos = p.unrealizedPnl >= 0;
                      const d = priceDecimals(p.entryPx);
                      const name = hlDisplayName(p.label, p.wallet);
                      return (
                        <div
                          class="wh-hl-card"
                          classList={{ bull: isLong, bear: !isLong }}
                          data-tip={`${name} (${p.wallet}) · Account $${formatTurnover(p.accountValue)} · Click to show on chart`}
                          onClick={() => jumpToHlPosition(p)}
                        >
                          <div class="wh-hl-top">
                            <span class="wh-badge wh-hl-side" classList={{ bull: isLong, bear: !isLong }}>
                              {isLong ? 'L' : 'S'}
                              {p.leverage != null && p.leverage > 0 ? ` ${p.leverage.toFixed(0)}x` : ''}
                            </span>
                            <span class="wh-hl-coin">{p.coin}</span>
                            <span class="wh-hl-name" title={p.wallet}>
                              {name}
                            </span>
                            <span class="wh-hl-notional num">${formatTurnover(p.notionalUsd)}</span>
                          </div>
                          <div class="wh-hl-sub num">
                            <span class="wh-hl-px">
                              E {formatPrice(p.entryPx, d)}
                              <Show when={p.liquidationPx !== null && p.liquidationPx > 0}>
                                {' · Liq '}
                                {formatPrice(p.liquidationPx!, d)}
                              </Show>
                            </span>
                            <span class="wh-hl-pnl" classList={{ bull: pnlPos, bear: !pnlPos }}>
                              {pnlPos ? '+' : '-'}${formatTurnover(Math.abs(p.unrealizedPnl))}
                            </span>
                            <button
                              class="wh-hl-tab"
                              classList={{ on: followedWallets().has(p.wallet.toLowerCase()) }}
                              style={{ padding: '0 4px', 'font-size': '.58rem' }}
                              data-tip={followedWallets().has(p.wallet.toLowerCase()) ? 'Following wallet alerts' : 'Follow wallet via Telegram alerts'}
                              onClick={(e) => void toggleFollowHlWallet(p.wallet, name, e)}
                            >
                              {followedWallets().has(p.wallet.toLowerCase()) ? '★' : '☆'}
                            </button>
                            <button
                              class="wh-hl-tab"
                              style={{ padding: '0 4px', 'font-size': '.58rem' }}
                              data-tip="Backtest copy-trading this wallet"
                              onClick={(e) => {
                                e.stopPropagation();
                                openWalletBacktest(p.wallet, name);
                              }}
                            >
                              BT
                            </button>
                          </div>
                        </div>
                      );
                    }}
                  </For>
                </div>
              </Show>
              <Show when={hlOrders().length > 0}>
                <div class="wh-hl-sec-head wh-hl-drawer-sec">
                  <span>Resting Open Orders (≥$250K)</span>
                  <span class="num">{hlOrders().length}</span>
                </div>
                <div class="wh-hl-cards">
                  <For each={hlOrders()}>
                    {(o) => {
                      const isBuy = o.side === 'buy';
                      const d = priceDecimals(o.price);
                      const name = hlDisplayName(o.label, o.wallet);
                      return (
                        <div
                          class="wh-hl-card"
                          classList={{ bull: isBuy, bear: !isBuy }}
                          data-tip={`${name} (${o.wallet}) · ${o.orderType ?? 'Limit'} order · Click to show on chart`}
                          onClick={() => {
                            const chart = linkedChart();
                            if (!chart) return;
                            const hlMarket = `hyperliquid-perp:${o.coin}USD`;
                            if (whaleCoinOf(marketOf(chart)) !== o.coin && isMarket(hlMarket)) {
                              setPanelMarket(chart.id, hlMarket);
                            }
                          }}
                        >
                          <div class="wh-hl-top">
                            <span class="wh-badge wh-hl-side" classList={{ bull: isBuy, bear: !isBuy }}>
                              {hlOrderTag(o)}
                            </span>
                            <span class="wh-hl-coin">{o.coin}</span>
                            <span class="wh-hl-name" title={o.wallet}>
                              {name}
                            </span>
                            <span class="wh-hl-notional num">${formatTurnover(o.usd)}</span>
                          </div>
                          <div class="wh-hl-sub num">
                            <span class="wh-hl-px">
                              {isBuy ? 'Buy' : 'Sell'} @ {formatPrice(o.price, d)}
                              <Show when={o.reduceOnly}> · Reduce</Show>
                            </span>
                          </div>
                        </div>
                      );
                    }}
                  </For>
                </div>
              </Show>
            </div>
          </Show>
            }
          >
            <div class="wh-hl-drawer">
              <div class="wh-hl-head">
                <div class="wh-hl-htitle">
                  <strong>Market Context · {coin()}</strong>
                  <span class="wh-hl-hmeta num">
                    {ctxSnap()?.flow?.recordedMinutes ?? 0}m live flow
                    <Show when={ctxSnap()?.nlns && ctxSnap()!.nlns!.venuesCovered > 0}>
                      {' · '}
                      {ctxSnap()!.nlns!.venuesCovered} OI venues
                    </Show>
                  </span>
                </div>
                <span class="wh-seg">
                  <For each={CTX_WINDOWS}>
                    {(w) => (
                      <button classList={{ on: ctxWin() === w }} onClick={() => setCtxWin(w)}>
                        {w < 60 ? `${w}m` : `${w / 60}h`}
                      </button>
                    )}
                  </For>
                </span>
                <button class="wh-hl-tab" onClick={() => setDrawerView('feed')}>
                  {tl('Feed')}
                </button>
              </div>
              <Show when={ctxSnap()} fallback={<div class="empty">{tl('Loading market context…')}</div>}>
                {(ctx) => {
                  const flow = () => ctx().flow;
                  const nlns = () => ctx().nlns;
                  const depth = () => ctx().depth;
                  const fmtSigned = (v: number) => `${v >= 0 ? '+' : '-'}$${formatTurnover(Math.abs(v))}`;
                  const tierRows = (): readonly [string, TierFlowSnapshot][] => {
                    const f = flow();
                    if (!f) return [];
                    return [
                      ['Whale Spot', f.tiers.whaleSpot],
                      ['Whale Perp', f.tiers.whalePerp],
                      ['Mid Spot', f.tiers.midSpot],
                      ['Mid Perp', f.tiers.midPerp],
                      ['Retail Spot', f.tiers.retailSpot],
                      ['Retail Perp', f.tiers.retailPerp],
                    ];
                  };
                  return (
                    <div class="wh-ctx-drawer">
                      <Show when={ctx().confluence}>
                        {(conf) => (
                          <div class="wh-ctx-card">
                            <div class="wh-ctx-title">
                              <span>Confluence & AI Brief</span>
                              <span
                                class="wh-badge"
                                classList={{
                                  bull: conf().bias === 'bullish',
                                  bear: conf().bias === 'bearish',
                                  conflicted: conf().bias === 'conflicted',
                                }}
                              >
                                {conf().bias.toUpperCase()} {conf().score >= 0 ? `+${conf().score}` : conf().score}
                              </span>
                            </div>
                            <div class="wh-ctx-actions">
                              <button
                                class="wh-hl-tab on"
                                data-tip="Open the in-app AI Microstructure Drawer for live Q&A"
                                onClick={() => setDrawerView('ai')}
                              >
                                Ask AI
                              </button>
                              <button
                                class="wh-hl-tab"
                                data-tip="Copy compact Markdown brief + prompt for any LLM"
                                onClick={() => void copyAiBrief()}
                              >
                                {copyState() === 'brief' ? 'Copied Brief!' : 'Copy AI Brief'}
                              </button>
                              <button
                                class="wh-hl-tab"
                                data-tip="Copy read-only Streamable HTTP MCP server URL (/api/mcp) for Claude, Codex, Cursor or T3 Code"
                                onClick={() => void copyMcpUrl()}
                              >
                                {copyState() === 'mcp' ? 'MCP URL Copied!' : 'Copy MCP URL'}
                              </button>
                              <Show when={conf().llmRecommended}>
                                <span class="wh-ctx-z bull" style={{ 'margin-left': 'auto' }}>
                                  {conf().anomalyCount} signals
                                </span>
                              </Show>
                            </div>
                            <Show when={conf().bullishFactors.length > 0 || conf().bearishFactors.length > 0}>
                              <div class="wh-ctx-factors">
                                <For each={conf().bullishFactors.slice(0, 3)}>
                                  {(f) => <div class="bull">▲ {f}</div>}
                                </For>
                                <For each={conf().bearishFactors.slice(0, 3)}>
                                  {(f) => <div class="bear">▼ {f}</div>}
                                </For>
                              </div>
                            </Show>
                            <Show when={ctx().longShort?.ratio || (ctx().liquidations1h?.events ?? 0) > 0}>
                              <div class="wh-ctx-row dim num">
                                <Show when={ctx().longShort?.ratio}>
                                  <span>
                                    L/S {ctx().longShort!.ratio!.toFixed(2)} ({ctx().longShort!.venues ?? 0}v)
                                  </span>
                                </Show>
                                <Show when={(ctx().liquidations1h?.events ?? 0) > 0}>
                                  <span>
                                    1h Liqs: L${formatTurnover(ctx().liquidations1h!.longLiqUsd)} / S$
                                    {formatTurnover(ctx().liquidations1h!.shortLiqUsd)}
                                  </span>
                                </Show>
                              </div>
                            </Show>
                          </div>
                        )}
                      </Show>

                      <Show when={flow()}>
                        {(f) => (
                          <>
                            <div class="wh-ctx-card">
                              <div class="wh-ctx-title">
                                <span>Session Whale VWAP (≥${formatTurnover(f().whaleCutoffUsd)})</span>
                                <span class="num">
                                  {f().whaleSharePct.toFixed(1)}% share{f().dominantWhaleShare ? ' ●' : ''}
                                </span>
                              </div>
                              <div class="wh-ctx-row num">
                                <span class="bull">Buy VWAP</span>
                                <span>
                                  {f().whaleVwapSession.buyVwap ? formatPrice(f().whaleVwapSession.buyVwap!, tick()) : '—'}
                                  <Show when={f().whaleVwapSession.buyDistPct !== undefined}>
                                    <span
                                      classList={{
                                        bull: f().whaleVwapSession.buyDistPct! >= 0,
                                        bear: f().whaleVwapSession.buyDistPct! < 0,
                                      }}
                                    >
                                      {' '}
                                      ({f().whaleVwapSession.buyDistPct! >= 0 ? '+' : ''}
                                      {f().whaleVwapSession.buyDistPct!.toFixed(2)}%)
                                    </span>
                                  </Show>
                                </span>
                              </div>
                              <div class="wh-ctx-row num">
                                <span class="bear">Sell VWAP</span>
                                <span>
                                  {f().whaleVwapSession.sellVwap ? formatPrice(f().whaleVwapSession.sellVwap!, tick()) : '—'}
                                  <Show when={f().whaleVwapSession.sellDistPct !== undefined}>
                                    <span
                                      classList={{
                                        bull: f().whaleVwapSession.sellDistPct! >= 0,
                                        bear: f().whaleVwapSession.sellDistPct! < 0,
                                      }}
                                    >
                                      {' '}
                                      ({f().whaleVwapSession.sellDistPct! >= 0 ? '+' : ''}
                                      {f().whaleVwapSession.sellDistPct!.toFixed(2)}%)
                                    </span>
                                  </Show>
                                </span>
                              </div>
                              <div class="wh-ctx-row dim num">
                                <span>
                                  Avg Order: B${formatTurnover(f().avgBuyUsd)} / S${formatTurnover(f().avgSellUsd)}
                                </span>
                                <Show when={f().sizeSkewLog2 !== undefined}>
                                  <span classList={{ bull: f().sizeSkewLog2! >= 0, bear: f().sizeSkewLog2! < 0 }}>
                                    skew {f().sizeSkewLog2! >= 0 ? '+' : ''}
                                    {f().sizeSkewLog2!.toFixed(2)}
                                  </span>
                                </Show>
                              </div>
                            </div>

                            <div class="wh-ctx-card">
                              <div class="wh-ctx-title">
                                <span>Tiered Flow ({ctxWin()}m Spot vs Perp)</span>
                                <span class="num">${formatTurnover(f().totalUsd)}</span>
                              </div>
                              <div class="wh-ctx-grid">
                                <For each={tierRows()}>
                                  {([name, t]) => (
                                    <div class="wh-ctx-row num">
                                      <span class="dim">{name}</span>
                                      <span classList={{ bull: t.netUsd >= 0, bear: t.netUsd < 0 }}>
                                        {fmtSigned(t.netUsd)}
                                        <Show when={t.nonZeroZ !== undefined}>
                                          {' '}
                                          <span class="wh-ctx-z" classList={{ bull: t.nonZeroZ! >= 0, bear: t.nonZeroZ! < 0 }}>
                                            {t.nonZeroZ! >= 0 ? '+' : ''}
                                            {t.nonZeroZ!.toFixed(1)}σ
                                          </span>
                                        </Show>
                                      </span>
                                    </div>
                                  )}
                                </For>
                              </div>
                            </div>
                          </>
                        )}
                      </Show>

                      <Show when={nlns()}>
                        {(oi) => (
                          <div class="wh-ctx-card">
                            <div class="wh-ctx-title">
                              <span>OI Attribution ({ctxWin()}m NL/NS)</span>
                              <span
                                class="wh-badge"
                                classList={{
                                  bull: oi().regime === 'long_buildup' || oi().regime === 'short_covering',
                                  bear: oi().regime === 'short_buildup' || oi().regime === 'long_unwinding',
                                }}
                              >
                                {REGIME_LABELS[oi().regime] ?? oi().regime}
                              </span>
                            </div>
                            <div class="wh-ctx-grid num">
                              <div class="wh-ctx-row">
                                <span class="dim">New Longs</span>
                                <span class="bull">+${formatTurnover(oi().newLongsUsd)}</span>
                              </div>
                              <div class="wh-ctx-row">
                                <span class="dim">New Shorts</span>
                                <span class="bear">+${formatTurnover(oi().newShortsUsd)}</span>
                              </div>
                              <div class="wh-ctx-row">
                                <span class="dim">Shorts Closed</span>
                                <span class="bull">-${formatTurnover(oi().shortsClosedUsd)}</span>
                              </div>
                              <div class="wh-ctx-row">
                                <span class="dim">Longs Closed</span>
                                <span class="bear">-${formatTurnover(oi().longsClosedUsd)}</span>
                              </div>
                            </div>
                            <div class="wh-ctx-row dim num">
                              <span>
                                Net ΔOI {fmtSigned(oi().netOiChangeUsd)}
                                <Show when={oi().netOiChangePct !== undefined}>
                                  {' '}
                                  ({oi().netOiChangePct! >= 0 ? '+' : ''}
                                  {oi().netOiChangePct!.toFixed(2)}%)
                                </Show>
                              </span>
                              <span>{oi().takerAttributedPct.toFixed(0)}% taker-backed</span>
                            </div>
                          </div>
                        )}
                      </Show>

                      <Show when={depth()}>
                        {(d) => (
                          <div class="wh-ctx-card">
                            <div class="wh-ctx-title">
                              <span>Book Depth & LT (Spread {d().spreadBps.toFixed(2)}bp)</span>
                              <span class="num">
                                {d().historySamples} snaps ({Math.round(d().historySpanHours)}h)
                              </span>
                            </div>
                            <For each={d().bands}>
                              {(b) => {
                                const pct = (b.imbalance * 100).toFixed(1);
                                return (
                                  <div class="wh-ctx-row num">
                                    <span>
                                      ±{(b.bandBp / 100).toFixed(1)}%
                                      <Show when={b.coverage === 'falls_short'}>
                                        <span
                                          class="wh-ctx-warn"
                                          data-tip={`Book only reaches -${b.bidReachBp.toFixed(0)}bp / +${b.askReachBp.toFixed(0)}bp`}
                                        >
                                          {' '}
                                          !
                                        </span>
                                      </Show>
                                    </span>
                                    <span class="dim">
                                      B${formatTurnover(b.bidUsd)} / A${formatTurnover(b.askUsd)}
                                    </span>
                                    <span classList={{ bull: b.imbalance >= 0, bear: b.imbalance < 0 }}>
                                      {b.imbalance >= 0 ? '+' : ''}
                                      {pct}%
                                      <Show when={b.imbalancePctRank !== undefined}>
                                        <span class="dim"> P{Math.round(b.imbalancePctRank!)}</span>
                                      </Show>
                                    </span>
                                  </div>
                                );
                              }}
                            </For>
                            <div class="wh-ctx-row dim num">
                              <span>LT skew</span>
                              <span>
                                <For each={d().lt}>
                                  {(l, i) => (
                                    <>
                                      {i() > 0 ? ' · ' : ''}
                                      {l.halfLifeBp}bp:{' '}
                                      <span classList={{ bull: l.skew >= 0, bear: l.skew < 0 }}>
                                        {l.skew >= 0 ? '+' : ''}
                                        {(l.skew * 100).toFixed(0)}%
                                      </span>
                                    </>
                                  )}
                                </For>
                              </span>
                            </div>
                          </div>
                        )}
                      </Show>
                    </div>
                  );
                }}
              </Show>
            </div>
          </Show>
        </div>
          }
        >
          <div class="wh-ai-drawer">
            <div class="wh-hl-head">
              <div class="wh-hl-htitle">
                <strong>AI Microstructure · {coin()}</strong>
                <span class="wh-hl-hmeta num">
                  {(() => {
                    const st = aiStatus();
                    const sel = aiProvider();
                    const active = sel !== 'auto' ? st?.providers?.find((p) => p.id === sel) : st?.providers?.find((p) => p.id === st.provider);
                    if (active?.configured) return `${active.label} · ${active.model}`;
                    if (st?.llmConfigured && st.provider) return `${st.provider} · ${st.model ?? ''}`;
                    return tl('Add Claude / OpenAI / OpenRouter / Venice keys in .env');
                  })()}
                </span>
              </div>
              <span class="wh-seg">
                <button classList={{ on: aiTab() === 'chat' }} onClick={() => setAiTab('chat')}>
                  Chat
                </button>
                <button
                  classList={{ on: aiTab() === 'eval' }}
                  data-tip="Live System-1 calibration scorecard (hit rate, Brier score, MFE/MAE & mode)"
                  onClick={() => setAiTab('eval')}
                >
                  Eval
                </button>
              </span>
              <Show when={aiTab() === 'chat' && aiTurns().length > 0}>
                <button class="wh-hl-tab" onClick={() => setAiTurns([])}>
                  {tl('Clear')}
                </button>
              </Show>
              <button class="wh-hl-tab" onClick={() => setDrawerView('feed')}>
                {tl('Feed')}
              </button>
            </div>

            <Show
              when={aiTab() === 'chat'}
              fallback={
                <div class="wh-ai-thread">
                  <div class="wh-ctx-card">
                    <div class="wh-ctx-title">
                      <span>System-1 Calibration</span>
                      <span class="wh-seg">
                        <For each={EVAL_HOURS}>
                          {(h) => (
                            <button classList={{ on: evalHours() === h }} onClick={() => setEvalHours(h)}>
                              {h < 72 ? `${h}h` : `${h / 24}d`}
                            </button>
                          )}
                        </For>
                      </span>
                    </div>
                    <div class="wh-ctx-row" style={{ gap: '4px', 'flex-wrap': 'wrap' }}>
                      <select
                        class="wh-ai-select"
                        aria-label="Decision gate mode"
                        value={evalSnap()?.status.mode ?? aiStatus()?.decisions?.mode ?? 'gate'}
                        onChange={(e) => void handleChangeDecisionMode(e.currentTarget.value as DecisionMode)}
                      >
                        <For each={DECISION_MODES}>
                          {(m) => <option value={m}>Mode: {m.toUpperCase()}</option>}
                        </For>
                      </select>
                      <span class="wh-ctx-z" classList={{ bull: (evalSnap()?.status.jev.configured ?? aiStatus()?.decisions?.jev.configured) === true }}>
                        Jev {(evalSnap()?.status.jev.configured ?? aiStatus()?.decisions?.jev.configured) ? '✓' : '—'}
                      </span>
                      <span class="wh-ctx-z" classList={{ bull: (evalSnap()?.status.openai.configured ?? aiStatus()?.decisions?.openai.configured) === true }}>
                        Luna {(evalSnap()?.status.openai.configured ?? aiStatus()?.decisions?.openai.configured) ? '✓' : '—'}
                      </span>
                      <button
                        class="wh-hl-tab on"
                        style={{ 'margin-left': 'auto' }}
                        disabled={evalBusy()}
                        data-tip={`Run live side-by-side Jev vs OpenAI Luna bake-off on ${coin()} and log to calibration ledger`}
                        onClick={() => void handleRunBakeoff()}
                      >
                        {evalBusy() ? 'Running…' : `Test ${coin()}`}
                      </button>
                    </div>
                    <Show when={evalNote()}>
                      {(n) => <div class="wh-eval-note">{n()}</div>}
                    </Show>
                    <Show
                      when={evalSnap()?.report}
                      fallback={<div class="dim" style={{ 'font-size': '.6rem' }}>Loading calibration ledger…</div>}
                    >
                      {(rep) => {
                        const fmtPct = (v?: number | null) => (v != null ? `${Math.round(v * 100)}%` : '—');
                        const fmtBrier = (v?: number | null) => (v != null ? v.toFixed(2) : '—');
                        const fmtExc = (s: DecisionEngineStats) =>
                          s.avgMfePct != null && s.avgMaePct != null
                            ? `+${s.avgMfePct.toFixed(1)}/${s.avgMaePct.toFixed(1)}`
                            : '—';
                        const rows: readonly [string, DecisionEngineStats][] = [
                          ['Det.', rep().deterministic],
                          ['Jev', rep().jev],
                          ['Luna', rep().openai],
                          ['Cons.', rep().consensusAll],
                          ['2/2', rep().consensusAgreed],
                        ];
                        return (
                          <>
                            <div class="wh-ctx-row dim num" style={{ 'font-size': '.58rem' }}>
                              <span>
                                {rep().totalRows} runs · {rep().alertCandidates} alerts
                              </span>
                              <span>
                                Agree {fmtPct(rep().agreementRate)} ({rep().bothOkRows})
                              </span>
                            </div>
                            <table class="wh-eval-tbl num">
                              <thead>
                                <tr>
                                  <th>Eng</th>
                                  <th>15m</th>
                                  <th>1h</th>
                                  <th>Brier</th>
                                  <th>MFE/MAE</th>
                                </tr>
                              </thead>
                              <tbody>
                                <For each={rows}>
                                  {([label, s]) => (
                                    <tr
                                      data-tip={`${label}: ${s.directionalCalls} dir · 15m ${fmtPct(s.hitRate15m)} (n=${s.graded15m}) · 1h ${fmtPct(s.hitRate1h)} (n=${s.graded1h}) · 4h ${fmtPct(s.hitRate4h)} (n=${s.graded4h}) · 24h ${fmtPct(s.hitRate24h)} (n=${s.graded24h}) · Trap ${fmtPct(s.trapPrecision1h)} (n=${s.trapFlagged1hN}) · Med ${s.medianLatencyMs ?? '—'}ms`}
                                    >
                                      <td class="wh-eval-eng">{label}</td>
                                      <td classList={{ bull: (s.hitRate15m ?? 0) >= 0.55, bear: s.hitRate15m != null && s.hitRate15m < 0.45 }}>
                                        {fmtPct(s.hitRate15m)}
                                      </td>
                                      <td classList={{ bull: (s.hitRate1h ?? 0) >= 0.55, bear: s.hitRate1h != null && s.hitRate1h < 0.45 }}>
                                        {fmtPct(s.hitRate1h)}
                                      </td>
                                      <td>{fmtBrier(s.brier1h)}</td>
                                      <td>{fmtExc(s)}</td>
                                    </tr>
                                  )}
                                </For>
                              </tbody>
                            </table>
                            <Show when={evalSnap()?.paper}>
                              {(pt) => {
                                const pr = () => pt().report;
                                return (
                                  <div style={{ 'border-top': '1px solid var(--border)', 'padding-top': '5px', 'margin-top': '5px' }}>
                                    <div class="wh-ctx-row num" style={{ 'font-size': '.58rem' }}>
                                      <span>Paper (2R): {pr().totalTrades} ({pr().openCount} open)</span>
                                      <span classList={{ bull: pr().totalR > 0, bear: pr().totalR < 0 }}>
                                        {pr().totalR >= 0 ? '+' : ''}{pr().totalR.toFixed(2)}R
                                      </span>
                                    </div>
                                    <Show when={pr().endingBalanceUsd != null}>
                                      <div class="wh-ctx-row dim num" style={{ 'font-size': '.56rem' }}>
                                        <span>
                                          Bal ${(pr().startingBalanceUsd ?? 10_000).toLocaleString()} →{' '}
                                          <strong classList={{ bull: (pr().pnlUsd ?? 0) > 0, bear: (pr().pnlUsd ?? 0) < 0 }}>
                                            ${Math.round(pr().endingBalanceUsd!).toLocaleString()}
                                          </strong>
                                        </span>
                                        <span classList={{ bull: (pr().returnPct ?? 0) > 0, bear: (pr().returnPct ?? 0) < 0 }}>
                                          {(pr().returnPct ?? 0) >= 0 ? '+' : ''}{(pr().returnPct ?? 0).toFixed(2)}%
                                        </span>
                                      </div>
                                    </Show>
                                    <div class="wh-ctx-row dim num" style={{ 'font-size': '.56rem' }}>
                                      <span>
                                        Win {fmtPct(pr().winRate)} ({pr().wins}W/{pr().losses}L) · Exp {pr().expectancyR != null ? `${pr().expectancyR! >= 0 ? '+' : ''}${pr().expectancyR!.toFixed(2)}R` : '—'}
                                      </span>
                                      <span>
                                        PF {pr().profitFactor != null ? pr().profitFactor!.toFixed(2) : '—'} · DD -{pr().maxDrawdownR.toFixed(1)}R
                                      </span>
                                    </div>
                                    <For each={pt().open.slice(0, 3)}>
                                      {(o) => (
                                        <div class="wh-ctx-row dim num" style={{ 'font-size': '.56rem', 'margin-top': '2px' }} data-tip={`Stop: ${o.stopReason}`}>
                                          <span>
                                            <strong class={o.side === 'long' ? 'bull' : 'bear'}>{o.coin} {o.side[0]?.toUpperCase()}</strong> @{formatPrice(o.entryPrice)}
                                          </span>
                                          <span>SL {formatPrice(o.stopPrice)} ({o.riskPct.toFixed(1)}%) · 2R {formatPrice(o.target2r)}</span>
                                        </div>
                                      )}
                                    </For>
                                  </div>
                                );
                              }}
                            </Show>
                          </>
                        );
                      }}
                    </Show>
                  </div>

                  <div class="wh-ctx-card">
                    <div class="wh-ctx-title">
                      <span>Recent Shadow / Alert Runs</span>
                      <span class="num">{evalSnap()?.recent.length ?? 0}</span>
                    </div>
                    <Show
                      when={(evalSnap()?.recent.length ?? 0) > 0}
                      fallback={
                        <div class="dim" style={{ 'font-size': '.6rem', 'line-height': '1.4' }}>
                          No calibration runs logged yet. Baseline BTC/ETH/SOL samples log every 10m and auto-grade at +15m, +1h, +4h, and +24h with MFE/MAE. Click <strong>Test {coin()}</strong> above to log a live run now.
                        </div>
                      }
                    >
                      <div class="wh-ai-alerts">
                        <For each={(evalSnap()?.recent ?? []).slice(0, 8)}>
                          {(r) => {
                            const bias = r.consensus.bias || r.detBias;
                            const fmtR = (v?: number | null) =>
                              v != null ? `${v >= 0 ? '+' : ''}${v.toFixed(2)}%` : '…';
                            return (
                              <div class="wh-ai-alert-row">
                                <div class="wh-ctx-row">
                                  <span class="wh-hl-coin">{r.coin}</span>
                                  <span
                                    class="wh-badge"
                                    classList={{
                                      bull: bias === 'bullish',
                                      bear: bias === 'bearish',
                                      conflicted: bias === 'wait' || bias === 'conflicted',
                                    }}
                                  >
                                    {bias.toUpperCase()}
                                  </span>
                                  <span class="dim" style={{ 'font-size': '.56rem', overflow: 'hidden', 'text-overflow': 'ellipsis', 'white-space': 'nowrap' }}>
                                    {fmtArchetype(r.consensus.archetype)}
                                  </span>
                                  <span class="dim num" style={{ 'margin-left': 'auto', 'font-size': '.56rem' }}>
                                    {formatClock(r.at).slice(0, 5)}
                                  </span>
                                </div>
                                <div class="wh-ctx-row dim num" style={{ 'font-size': '.56rem' }}>
                                  <span>
                                    15m {fmtR(r.ret15mPct)} · 1h {fmtR(r.ret1hPct)} · 4h {fmtR(r.ret4hPct)}
                                    <Show when={r.ret24hPct != null}> · 24h {fmtR(r.ret24hPct)}</Show>
                                  </span>
                                  <Show when={r.mfePct != null && r.maePct != null}>
                                    <span>
                                      +{r.mfePct!.toFixed(1)}/{r.maePct!.toFixed(1)}%
                                    </span>
                                  </Show>
                                </div>
                              </div>
                            );
                          }}
                        </For>
                      </div>
                    </Show>
                  </div>
                </div>
              }
            >

            <div class="wh-ai-status-bar">
              <select
                class="wh-ai-select"
                aria-label="LLM provider"
                data-tip="Choose which configured LLM provider answers (Auto falls back across all configured keys)"
                value={aiProvider()}
                onChange={(e) => pickAiProvider(e.currentTarget.value)}
              >
                <option value="auto">
                  Auto{aiStatus()?.provider ? ` (${aiStatus()!.providers?.find((p) => p.id === aiStatus()!.provider)?.label ?? aiStatus()!.provider})` : ''}
                </option>
                <For
                  each={
                    aiStatus()?.providers ?? [
                      { id: 'anthropic', label: 'Claude', model: '', configured: false },
                      { id: 'openai', label: 'OpenAI', model: '', configured: false },
                      { id: 'openrouter', label: 'OpenRouter', model: '', configured: false },
                      { id: 'venice', label: 'Venice AI', model: '', configured: false },
                    ]
                  }
                >
                  {(p) => (
                    <option value={p.id}>
                      {p.label} {p.configured ? '✓' : '(no key)'}
                    </option>
                  )}
                </For>
              </select>
              <span
                class="wh-ctx-z"
                classList={{ bull: aiStatus()?.notifyLinked === true }}
                data-tip={
                  aiStatus()?.telegramLinked
                    ? `Telegram linked · Confluence cooldown ${aiStatus()?.cooldownMin ?? 15}m`
                    : 'Link Telegram/Discord in Settings → Alerts to receive automated confluence alerts'
                }
              >
                {aiStatus()?.telegramLinked
                  ? `TG · ${aiStatus()?.cooldownMin ?? 15}m`
                  : aiStatus()?.notifyLinked
                    ? 'Alerts ✓'
                    : 'TG Unlinked'}
              </span>
              <Show when={['BTC', 'ETH', 'SOL'].includes(coin())}>
                <button
                  class="wh-hl-tab"
                  style={{ 'margin-left': 'auto' }}
                  disabled={visualBusy()}
                  data-tip="Render 3h orderbook heatmap and run multimodal structure & sweep check"
                  onClick={() => void triggerVisualVerify()}
                >
                  {visualBusy() ? 'Checking…' : 'Visual 3h'}
                </button>
              </Show>
              <button
                class="wh-hl-tab"
                style={{ 'margin-left': ['BTC', 'ETH', 'SOL'].includes(coin()) ? '4px' : 'auto' }}
                disabled={testAlertBusy()}
                data-tip="Send a live [TEST] confluence alert to your linked Telegram / Discord / Push"
                onClick={() => void triggerTestConfluenceAlert()}
              >
                {testAlertBusy() ? 'Sending…' : 'Test Alert'}
              </button>
            </div>

            <Show when={visualErr()}>
              {(msg) => <div class="wh-ai-note">{msg()}</div>}
            </Show>
            <Show when={visualRes()}>
              {(vr) => (
                <div class="wh-ctx-card" style={{ 'margin-bottom': '6px' }}>
                  <div class="wh-ctx-title">
                    <span>3h Heatmap Vision — {vr().coin}</span>
                    <button class="wh-hl-tab" onClick={() => setVisualRes(null)}>×</button>
                  </div>
                  <div class="wh-ctx-row" style={{ 'font-size': '.61rem' }}>{vr().summary}</div>
                  <div class="wh-ctx-row dim num" style={{ 'font-size': '.57rem' }}>
                    <span>Align {vr().visual.structureAlignment.toFixed(2)}/4 · Sweep {Math.round(vr().visual.liquiditySweepDetected * 100)}%</span>
                    <span>Clean {Math.round(vr().visual.cleanVisualSetup * 100)}% · {vr().visual.latencyMs}ms</span>
                  </div>
                  <img
                    src={`${vr().heatmapUrl}&t=${Date.now()}`}
                    alt={`${vr().coin} 3h orderbook heatmap`}
                    style={{ width: '100%', 'border-radius': '3px', 'margin-top': '4px', border: '1px solid var(--border)' }}
                  />
                </div>
              )}
            </Show>

            <Show when={testAlertMsg()}>
              {(msg) => <div class="wh-ai-note">{msg()}</div>}
            </Show>

            <div class="wh-ai-prompts">
              <button
                class="wh-ai-chip"
                disabled={aiBusy()}
                onClick={() => void submitAiQuestion('Analyze the current orderflow setup, spot-vs-perp/OI alignment, and next likely move.')}
              >
                Analyze setup
              </button>
              <button
                class="wh-ai-chip"
                disabled={aiBusy()}
                onClick={() => void submitAiQuestion('What are the main short-squeeze, long-liquidation, or bull/bear trap risks right now?')}
              >
                Squeeze / trap?
              </button>
              <button
                class="wh-ai-chip"
                disabled={aiBusy()}
                onClick={() => void submitAiQuestion('Give concrete bullish and bearish invalidation price levels from the Whale VWAPs, walls, and HL levels.')}
              >
                Invalidation levels
              </button>
              <button
                class="wh-ai-chip"
                disabled={aiBusy()}
                onClick={() => void submitAiQuestion('Scan all tracked coins and rank the cleanest setups right now.', true)}
              >
                Scan all coins
              </button>
            </div>

            <div class="wh-ai-thread">
              <Show when={aiTurns().length === 0}>
                <div class="wh-ctx-card">
                  <div class="wh-ctx-title">
                    <span>Recent Automated Confluence Alerts</span>
                    <span class="num">{aiAlerts().length}</span>
                  </div>
                  <Show
                    when={aiAlerts().length > 0}
                    fallback={
                      <div class="dim" style={{ 'font-size': '.61rem', 'line-height': '1.4' }}>
                        Background scanner checks watched coins every 60s and dispatches alerts whenever ≥2 microstructure pillars align (cooldown {aiStatus()?.cooldownMin ?? 15}m). Pick a quick prompt above or ask anything about {coin()}.
                      </div>
                    }
                  >
                    <div class="wh-ai-alerts">
                      <For each={aiAlerts().slice(0, 6)}>
                        {(a) => (
                          <div class="wh-ai-alert-row">
                            <div class="wh-ctx-row">
                              <span class="wh-hl-coin">{a.coin}</span>
                              <span
                                class="wh-badge"
                                classList={{
                                  bull: a.bias === 'bullish',
                                  bear: a.bias === 'bearish',
                                  conflicted: a.bias === 'conflicted',
                                }}
                              >
                                {a.bias.toUpperCase()} {a.score >= 0 ? `+${a.score}` : a.score}
                              </span>
                              <span class="dim num" style={{ 'margin-left': 'auto' }}>
                                {formatClock(a.at).slice(0, 5)}
                              </span>
                            </div>
                            <Show when={a.decision?.consensus}>
                              {(c) => (
                                <div class="wh-ctx-row dim num" style={{ 'font-size': '.56rem' }}>
                                  <span>
                                    S1: {fmtArchetype(c().archetype)} · {Math.round(c().alertWorthy * 100)}% alert
                                  </span>
                                  <span>{c().label}</span>
                                </div>
                              )}
                            </Show>
                            <Show when={a.news}>
                              {(n) => (
                                <div class="wh-ctx-row dim" style={{ 'font-size': '.56rem' }} data-tip={n().line}>
                                  <span classList={{ bull: n().agrees === true, bear: n().agrees === false }}>
                                    {n().agrees === true ? '📰 News agrees' : n().agrees === false ? '⚠ News disagrees' : 'News'}
                                    {n().storyScore !== null ? ` · ${n().storyScore}` : ''}
                                    {a.rawScore !== undefined ? ` · score ${a.rawScore >= 0 ? '+' : ''}${a.rawScore}→${a.score >= 0 ? '+' : ''}${a.score}` : ''}
                                  </span>
                                  <span class="wh-news-head">{n().headline.slice(0, 60)}</span>
                                </div>
                              )}
                            </Show>
                            <Show when={a.aiSummary}>
                              {(s) => <div class="wh-ai-msg-body">{s()}</div>}
                            </Show>
                            <Show when={!a.aiSummary && (a.bullishFactors.length > 0 || a.bearishFactors.length > 0)}>
                              <div class="wh-ctx-factors">
                                <For each={a.bullishFactors.slice(0, 2)}>{(f) => <div class="bull">▲ {f}</div>}</For>
                                <For each={a.bearishFactors.slice(0, 2)}>{(f) => <div class="bear">▼ {f}</div>}</For>
                              </div>
                            </Show>
                          </div>
                        )}
                      </For>
                    </div>
                  </Show>
                </div>
              </Show>

              <For each={aiTurns()}>
                {(turn) => (
                  <div class="wh-ai-msg" classList={{ user: turn.role === 'user', assistant: turn.role === 'assistant' }}>
                    <div class="wh-ai-msg-head">
                      <span>{turn.role === 'user' ? 'You' : 'WhaleTape AI'}</span>
                      <Show when={turn.meta}>{(m) => <span class="dim num">{m()}</span>}</Show>
                    </div>
                    <div class="wh-ai-msg-body">{turn.content}</div>
                    <Show when={turn.unconfigured && turn.briefMarkdown}>
                      <div class="wh-ctx-actions" style={{ 'margin-top': '4px' }}>
                        <button class="wh-hl-tab" onClick={() => void copyAiBrief()}>
                          {copyState() === 'brief' ? 'Copied Brief!' : 'Copy Live Brief'}
                        </button>
                        <button class="wh-hl-tab" onClick={() => void copyMcpUrl()}>
                          {copyState() === 'mcp' ? 'MCP URL Copied!' : 'Copy MCP URL'}
                        </button>
                      </div>
                    </Show>
                  </div>
                )}
              </For>

              <Show when={aiBusy()}>
                <div class="wh-ai-msg assistant dim">Analyzing live {coin()} microstructure…</div>
              </Show>
              <Show when={aiErr()}>
                {(e) => <div class="wh-ai-note bear">{e()}</div>}
              </Show>
            </div>

            <form
              class="wh-ai-form"
              onSubmit={(e) => {
                e.preventDefault();
                void submitAiQuestion(aiInput());
              }}
            >
              <input
                type="text"
                placeholder={`Ask about ${coin()} flow, OI, walls, levels…`}
                value={aiInput()}
                onInput={(e) => setAiInput(e.currentTarget.value)}
                disabled={aiBusy()}
              />
              <button type="submit" class="wh-hl-tab on" disabled={aiBusy() || !aiInput().trim()}>
                Send
              </button>
            </form>
            </Show>
          </div>
        </Show>
          }
        >
          <WalletBacktestView
            compact
            initialWallets={btWallets()}
            initialVenue={btVenue()}
            onJumpChart={(c, fromMs, toMs) => jumpToCoin(c, fromMs, toMs)}
            onPlotOverlay={(ov) => pinOverlayToChart(ov)}
          />
        </Show>
          }
        >
          <SmartMoneyView
            compact
            onJumpCoin={(c) => jumpToCoin(c)}
            onBacktestWallet={(w, lbl, v) => openWalletBacktest(w, lbl, v)}
            onPinWallet={(ov) => pinOverlayToChart(ov)}
          />
        </Show>
        <Show when={paused() && drawerView() === 'feed'}>
          <div class="wh-paused">
            {tl('PAUSED')}
            {bufferedCount() > 0 ? ` +${bufferedCount()}` : ''}
          </div>
        </Show>
      </div>
    </div>
  );
}
