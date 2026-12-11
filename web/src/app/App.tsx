/**
 * The shell: a command bar, the workspace, a status line, and the dialogs.
 * Keyboard shortcuts go to the focused panel.
 */
import { Brand } from '../components/Brand';
import { drawFavs, FavBar, favsOnChart } from '../panels/DrawingRail';
import { createEffect, createSignal, For, onCleanup, onMount, Show } from 'solid-js';
import { lazy } from '../lib/lazy';
import type { Command } from '../components/CommandPalette';
import { NoteInput } from '../components/NoteInput';
import { lastPrice, onEngineFailure, send } from '../engine/client';
import { api } from '../lib/api';
import { deviceZone, formatClock, LOCAL_ZONE, offsetMinutes, timeZone, zoneLabel } from '../lib/timezone';
import { useDismiss } from '../lib/dismiss';
import { Icon } from '../lib/icons';
import { tabTitle } from '../lib/tab-title';
import { CHART_THEME, FONT_BOLD, FONT_PX, SCHEME, TEXT_SCALE, UI_THEME } from '../lib/theme';
import { allTimeframes, stepTimeframe, tfLabel, tfName } from '../lib/timeframes';
import { loadMarks } from '../lib/exchanges';
import { showAlertsPanel, startAlerts, unread } from '../lib/alerts';
import { Toasts } from '../components/Toasts';
import { toast } from '../lib/toasts';
import { takeNotice } from '../lib/owner';
import { insertMarket, isSection, visible } from '../lib/watchlist';
import { editing, loadFormulas, setEditing } from '../lib/formulas';
import { watchAnnouncements } from '../lib/announcement';
import { AnnouncementBar } from '../components/AnnouncementBar';
import { online, tellPresence } from '../lib/presence';
import { Layout, panelTitle } from '../workspace/Layout';
import { ChartPanel } from '../panels/ChartPanel';
import { addPanel, LINK_COLORS, newPanel, PANEL_TITLE, PANEL_TYPES, removePanel, tabsOf, TPO_SPLITS, type ChartPanelState, type DropZone, type LayoutNode, type Panel, type PanelType, type WatchlistPanelState } from '../workspace/model';
import {
  detached,
  doc,
  focusedPanel,
  focusPanel,
  marketOf,
  patchPanel,
  resetWorkspace,
  saveNow,
  saveState,
  setPanelLink,
  setPanelMarket,
  setLinkMarket,
  setPanelTimeframe,
  syncWithServer,
  targetChart,
  timeframeOf,
  toggleMaximized,
  update,
} from '../workspace/store';
import { CAPTURE_KEY, chartControllers, closeOverlay, covered, cycleMagnet, isTypingTarget, journalOpen, MAGNET_KEY, mobile, overlay, panelSteps, setJournalOpen, setOverlay, setTrainingOpen, TOOL_KEYS, TRAINING_CHART, trainingOpen } from './ui';
import { tl, tlf } from '../lib/i18n';

// Dialogs opened now and then load when first opened: nobody needs them to see a chart.
const SymbolSearch = lazy(() => import('../components/SymbolSearch').then((m) => ({ default: m.SymbolSearch })));
const Help = lazy(() => import('../components/Help').then((m) => ({ default: m.Help })));
const CommandPalette = lazy(() => import('../components/CommandPalette').then((m) => ({ default: m.CommandPalette })));
const IndicatorPicker = lazy(() => import('../components/IndicatorPicker').then((m) => ({ default: m.IndicatorPicker })));
const FormulaEditor = lazy(() => import('../components/FormulaEditor').then((m) => ({ default: m.FormulaEditor })));
const Messenger = lazy(() => import('../components/Messenger').then((m) => ({ default: m.Messenger })));
const Settings = lazy(() => import('../components/Settings').then((m) => ({ default: m.Settings })));
const LayoutPicker = lazy(() => import('../components/LayoutPicker').then((m) => ({ default: m.LayoutPicker })));
const LayoutsMenu = lazy(() => import('../components/LayoutsMenu').then((m) => ({ default: m.LayoutsMenu })));
const TpoSettings = lazy(() => import('../components/TpoSettings').then((m) => ({ default: m.TpoSettings })));
const ReferralDialog = lazy(() => import('../components/Referrals').then((m) => ({ default: m.ReferralDialog })));
const Journal = lazy(() => import('../journal/Journal').then((m) => ({ default: m.Journal })));
const Training = lazy(() => import('../training/Training').then((m) => ({ default: m.Training })));
const PopoutChart = lazy(() => import('../workspace/PopoutChart').then((m) => ({ default: m.PopoutChart })));
const IS_POPOUT = typeof location !== 'undefined' && new URLSearchParams(location.search).has('popout');


function addNear(type: PanelType, zone: DropZone): void {
  const from = focusedPanel() ?? targetChart();
  const panel = newPanel(type, from ? { link: from.link, market: marketOf(from), timeframe: timeframeOf(from) } : undefined);
  update((d) => addPanel(d, panel, from ? (tabsOf(d.root, from.id)?.id ?? null) : null, zone));
  focusPanel(panel.id);
}

/** A picked market lands in the panel that asked: a watchlist gains a row, anything else switches. */
function pickMarket(panelId: string | null, market: string, at?: number): void {
  const panel = (panelId && doc.panels[panelId]) || targetChart();
  if (!panel) return;
  if (panel.type === 'watchlist') {
    if (at !== undefined) patchPanel(panel.id, { markets: insertMarket(panel.markets, market, at) });
    else if (!panel.markets.includes(market)) patchPanel(panel.id, { markets: [...panel.markets, market] });
  } else {
    setPanelMarket(panel.id, market);
  }
}

function commands(): Command[] {
  const focus = focusedPanel() ?? targetChart();
  const list: Command[] = [];
  if (focus && focus.type !== 'watchlist') {
    list.push({ group: 'Panel', label: 'Change symbol…', hint: 'a–z', run: () => setOverlay({ kind: 'symbol', panelId: focus.id, initial: '' }) });
    for (const tf of allTimeframes(doc.customTimeframes)) list.push({ group: 'Timeframe', label: tfName(tf), hint: tfLabel(tf), run: () => setPanelTimeframe(focus.id, tf) });
  }
  if (focus?.type === 'chart') {
    const chart = focus;
    list.push(
      { group: 'Chart', label: 'Add indicator…', run: () => setOverlay({ kind: 'indicators', panelId: chart.id }) },
      { group: 'Chart', label: chart.log ? 'Linear price scale' : 'Logarithmic price scale', run: () => patchPanel(chart.id, { log: !chart.log }) },
      { group: 'Chart', label: chart.invert ? 'Price scale the right way up' : 'Invert price scale', hint: 'Alt+I', run: () => patchPanel(chart.id, { invert: !chart.invert }) },
      { group: 'Chart', label: 'Reset chart view', run: () => chartControllers.get(chart.id)?.resetView() },
      { group: 'Chart', label: 'Show all loaded history', run: () => chartControllers.get(chart.id)?.showRange(null) },
      { group: 'Chart style', label: 'Candles', run: () => patchPanel(chart.id, { tpo: '' }) },
      { group: 'Chart style', label: 'TPO settings…', run: () => setOverlay({ kind: 'tpoSettings', panelId: chart.id }) },
      ...TPO_SPLITS.map((split) => ({ group: 'Chart style', label: `TPO — ${tl(split.label)}`, run: () => patchPanel(chart.id, { tpo: split.value }) })),
    );
  }
  const zones: [DropZone, string][] = [
    ['center', 'as a tab'],
    ['right', 'split right'],
    ['bottom', 'split down'],
  ];
  for (const type of PANEL_TYPES) for (const [zone, where] of zones) list.push({ group: 'New panel', label: `${tl(PANEL_TITLE[type])} — ${tl(where)}`, run: () => addNear(type, zone) });
  if (focus) {
    list.push({ group: 'Link', label: 'Unlink this panel', run: () => setPanelLink(focus.id, null) });
    for (const color of LINK_COLORS) list.push({ group: 'Link', label: `Link this panel to ${color}`, run: () => setPanelLink(focus.id, color) });
    list.push({ group: 'Panel', label: `Close ${panelTitle(focus)}`, run: () => update((d) => removePanel(d, focus.id)) });
  }
  list.push(
    { group: 'App', label: 'Settings and colours…', run: () => setOverlay({ kind: 'settings' }) },
    { group: 'App', label: 'Frost Script — write an indicator of your own', run: () => setEditing({ panelId: targetChart()?.id }) },
    { group: 'App', label: 'Keyboard shortcuts', hint: '?', run: () => setOverlay({ kind: 'help' }) },
    { group: 'App', label: 'About WhaleTape', run: () => setOverlay({ kind: 'referrals' }) },
    {
      group: 'App',
      label: 'Reset workspace to default',
      run: () => {
        if (confirm('Replace this workspace with the default layout?')) resetWorkspace();
      },
    },
  );
  return list;
}

/**
 * Up and Down walk a watchlist, switching the chart to the next market in it:
 * the focused watchlist, else the one linked with this panel, else any.
 */
function stepWatchlist(panel: Panel, step: number): boolean {
  const lists = Object.values(doc.panels).filter((p): p is WatchlistPanelState => p.type === 'watchlist' && p.markets.length > 0);
  const list = panel.type === 'watchlist' ? panel : (lists.find((w) => panel.link && w.link === panel.link) ?? lists.find((w) => !w.link) ?? lists[0]);
  if (!list || list.markets.length === 0) return false;
  // What the list drives: its link, the panel asked from, or the last chart.
  const target = panel.type === 'watchlist' ? targetChart() : panel;
  const current = list.link ? doc.links[list.link].market : target ? marketOf(target) : null;
  // Markets as shown: not section headers, nor what a folded section hides.
  const rows = visible(list.markets, list.collapsed).map((i) => list.markets[i]!).filter((m) => !isSection(m));
  if (rows.length === 0) return false;
  const at = current ? rows.indexOf(current) : -1;
  const next = rows[at === -1 ? (step > 0 ? 0 : rows.length - 1) : (at + step + rows.length) % rows.length]!;
  if (panel.type === 'watchlist' && list.link) setLinkMarket(list.link, next);
  else if (target) setPanelMarket(target.id, next);
  return true;
}

function onKeyDown(e: KeyboardEvent): void {
  // The journal over the charts keeps the keys to itself.
  if (journalOpen()) return;
  // The training view's chart takes the drawing keys; the workspace's wait behind it.
  const training = trainingOpen();
  const inUse = (chart: ChartPanelState | null) => chartControllers.get(training ? TRAINING_CHART : (chart?.id ?? ''));
  if (!training && (e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
    e.preventDefault();
    setOverlay(overlay()?.kind === 'palette' ? null : { kind: 'palette' });
    return;
  }
  // Alt + a letter: a drawing tool on the chart in use, or the magnet.
  if (e.altKey && !e.ctrlKey && !e.metaKey && !overlay() && !isTypingTarget(e.target)) {
    // The physical key; some input sources report only the letter.
    const code = e.code || (/^[a-z]$/i.test(e.key) ? `Key${e.key.toUpperCase()}` : '');
    if (code === MAGNET_KEY) {
      e.preventDefault();
      cycleMagnet();
      return;
    }
    const kind = TOOL_KEYS[code];
    const focus = focusedPanel();
    const control = inUse(focus?.type === 'chart' ? focus : targetChart());
    // The chart in use alone, and back; with one thing on screen there is nothing to fill.
    if (code === 'Enter' || code === 'NumpadEnter') {
      const chart = focus?.type === 'chart' ? focus : targetChart();
      if (chart && !mobile() && doc.root.kind === 'split') {
        e.preventDefault();
        toggleMaximized(chart.id);
      }
      return;
    }
    // The chart in use back to its last bars, every axis autoscaling.
    if (code === 'KeyR' && control) {
      e.preventDefault();
      control.resetView();
      return;
    }
    // The chart in use upside down, and back.
    if (code === 'KeyI') {
      const chart = focus?.type === 'chart' ? focus : targetChart();
      if (chart) {
        e.preventDefault();
        patchPanel(chart.id, { invert: !chart.invert });
      }
      return;
    }
    // A picture of the chart in use: shift saves the file instead of copying.
    if (code === CAPTURE_KEY && control) {
      e.preventDefault();
      control.capture(e.shiftKey);
      return;
    }
    if (kind && control) {
      e.preventDefault();
      control.tool(kind);
      return;
    }
  }
  // Ctrl+Z / Ctrl+Shift+Z / Ctrl+Y: undo and redo drawings on the chart in use.
  const mod = e.metaKey || e.ctrlKey;
  const k = e.key.toLowerCase();
  if (mod && !e.altKey && (k === 'z' || k === 'y') && !overlay() && !isTypingTarget(e.target)) {
    const focus = focusedPanel();
    const control = inUse(focus?.type === 'chart' ? focus : targetChart());
    if (control) {
      e.preventDefault();
      if (k === 'y' || e.shiftKey) control.redo();
      else control.undo();
    }
    return;
  }
  // Ctrl+S is the browser's "save this page", which is never what is meant
  // here and drops a half-page of HTML in the downloads. The workspace saves
  // itself; the key brings that forward, and the footer says it happened.
  if (mod && !e.altKey && k === 's' && !isTypingTarget(e.target)) {
    e.preventDefault();
    saveNow();
    return;
  }
  // Dialogs own the keyboard while open; modifiers belong to the browser.
  if (overlay() || e.metaKey || e.ctrlKey || e.altKey || isTypingTarget(e.target)) return;
  if (e.key === '?') {
    e.preventDefault();
    setOverlay({ kind: 'help' });
    return;
  }
  if (e.key === '/') {
    e.preventDefault();
    setOverlay({ kind: 'palette' });
    return;
  }
  const panel = training ? detached[TRAINING_CHART] : (focusedPanel() ?? targetChart());
  if (!panel) return;
  if (panel.type === 'chart' && (e.key === 'Escape' || e.key === 'Enter' || e.key === 'Delete' || e.key === 'Backspace')) {
    if (e.key === 'Delete' || e.key === 'Backspace') e.preventDefault();
    void chartControllers.get(panel.id)?.key(e.key);
    return;
  }
  // The rest — another symbol, timeframe or list row — is the workspace's.
  if (training) return;
  // A panel with a list of its own walks that (the Signal panel's patterns); any other, a watchlist.
  const step = e.key === 'ArrowUp' ? -1 : e.key === 'ArrowDown' ? 1 : 0;
  if (step && (panelSteps.get(panel.id)?.(step) || stepWatchlist(panel, step))) {
    e.preventDefault();
    return;
  }
  if (panel.type !== 'watchlist' && (e.key === 'ArrowLeft' || e.key === 'ArrowRight')) {
    e.preventDefault();
    setPanelTimeframe(panel.id, stepTimeframe(timeframeOf(panel), e.key === 'ArrowLeft' ? -1 : 1, allTimeframes(doc.customTimeframes)));
    return;
  }
  // Letters only: typing a ticker opens the search with that letter already in it.
  if (/^[a-z]$/i.test(e.key)) {
    e.preventDefault();
    setOverlay({ kind: 'symbol', panelId: panel.id, initial: e.key.toUpperCase() });
  }
}

function applyTheme(): void {
  // The marks travel from here so the worker does not carry their artwork, and come a moment after the page.
  void loadMarks().then(({ MARK_ORDER, MARKS, markSpec }) => send({ t: 'marks', list: MARK_ORDER.map((id, index) => ({ index, box: MARKS[id].box, spec: markSpec(MARKS[id]) })) }));
  for (const t of CHART_THEME) createEffect(() => send({ t: 'theme', key: t.name, value: doc.theme[t.name] ?? t.value }));
  // The zone's offset, again every minute: daylight saving moves it under a running page.
  createEffect(() => {
    const zone = timeZone();
    const push = () => send({ t: 'timeZone', offsetMinutes: offsetMinutes(zone) });
    push();
    const timer = setInterval(push, 60_000);
    onCleanup(() => clearInterval(timer));
  });
  createEffect(() => send({ t: 'theme', key: FONT_PX.name, value: doc.theme[FONT_PX.name] ?? FONT_PX.value }));
  createEffect(() => send({ t: 'theme', key: FONT_BOLD.name, value: doc.theme[FONT_BOLD.name] ?? FONT_BOLD.value }));
  // The page's text: its size from the root (every size in the CSS is in rem), bold from an attribute.
  createEffect(() => {
    const root = document.documentElement;
    const scale = Number(doc.theme[TEXT_SCALE.name]);
    root.style.fontSize = scale >= 0.8 && scale <= 1.6 && scale !== 1 ? `${scale * 16}px` : '';
    root.toggleAttribute('data-bold', doc.theme[FONT_BOLD.name] === '1');
  });
  for (const t of [...UI_THEME, SCHEME]) {
    createEffect(() => {
      const value = doc.theme[t.name];
      if (value) document.documentElement.style.setProperty(t.css, value);
      else document.documentElement.style.removeProperty(t.css);
    });
  }
}

function Health() {
  const [state, setState] = createSignal<'checking' | 'ok' | 'db' | 'down'>('checking');
  const check = async () => {
    try {
      setState((await api.health()).ok ? 'ok' : 'db');
    } catch {
      setState('down');
    }
  };
  onMount(() => {
    void check();
    const timer = setInterval(() => void check(), 60_000);
    onCleanup(() => clearInterval(timer));
  });
  const title = () =>
    ({
      checking: 'Checking the WhaleTape server…',
      ok: 'Server and database reachable: drawings and layouts are saved.',
      db: 'The server answers but its database does not: drawings cannot be saved.',
      down: 'The WhaleTape server is not reachable. Charts still load from the exchanges; drawings and layout sync are paused.',
    })[state()];
  return (
    <span class="item" data-tip={title()}>
      <span class="health" classList={{ bull: state() === 'ok', warn: state() === 'db', bear: state() === 'down', dim: state() === 'checking' }}>
        <Icon name="server" size={12} />
      </span>
      <span>{state() === 'down' ? tl('OFFLINE') : state() === 'db' ? tl('NO DB') : tl('SERVER')}</span>
    </span>
  );
}

function Clock() {
  const [now, setNow] = createSignal(Date.now());
  const timer = setInterval(() => setNow(Date.now()), 1000);
  onCleanup(() => clearInterval(timer));
  return (
    <span class="item num" data-tip={tlf('Times are shown in {0} — change it in Settings', timeZone() === LOCAL_ZONE ? tlf('your local time ({0})', deviceZone()) : timeZone())}>
      <span class="dim">{zoneLabel()}</span>
      <span>{formatClock(now())}</span>
    </span>
  );
}

/** The workspace's own shape, small: a cell for each tab group, the charts filled in. It changes as the layout does. */
function LayoutIcon() {
  const cells = () => {
    const out: [number, number, number, number, boolean][] = [];
    const walk = (n: LayoutNode, x: number, y: number, w: number, h: number) => {
      if (n.kind === 'tabs') return void out.push([x, y, w, h, doc.panels[n.active]?.type === 'chart']);
      let at = 0;
      n.children.forEach((child, i) => {
        const size = n.sizes[i] ?? 0;
        if (n.dir === 'row') walk(child, x + at * w, y, size * w, h);
        else walk(child, x, y + at * h, w, size * h);
        at += size;
      });
    };
    walk(doc.root, 0, 0, 1, 1);
    return out;
  };
  return (
    <svg viewBox="0 0 20 14" width="20" height="14" aria-hidden="true">
      <For each={cells()}>
        {([x, y, w, h, chart]) => <rect x={1 + x * 18} y={1 + y * 12} width={w * 18} height={h * 12} fill={chart ? 'currentColor' : 'none'} fill-opacity="0.3" stroke="currentColor" stroke-width="1" />}
      </For>
    </svg>
  );
}

/** Said only when the layout is not safely saved; saved, the corner keeps the link to the code. */
const SAVE_TEXT = {
  saved: '',
  pending: 'layout changed',
  saving: 'saving layout…',
  local: 'layout saved in this browser only',
  conflict: 'another tab changed this layout',
} as const;

/** WhaleTape messenger, open or not: its panel is loaded the first time it is opened. */
const [messengerOpen, setMessengerOpen] = createSignal(false);

function StatusBar() {
  return (
    <footer class="statusbar">
      <a class="ver" href="https://github.com/alinojoumi8/whaletape" target="_blank" rel="noopener" data-tip="WhaleTape on GitHub">
        v{import.meta.env.VERSION}
      </a>
      <span class="caps">{focusedPanel() ? panelTitle(focusedPanel()!) : tl('no panel focused')}</span>
      <For
        each={[
          ['a–z', 'symbol'],
          ['← →', 'timeframe'],
          ['/', 'commands'],
          ['?', 'help'],
        ]}
      >
        {([key, label]) => (
          <span class="hint-key">
            <kbd>{key}</kbd>
            {label}
          </span>
        )}
      </For>
      <span class="spacer" />
      <span classList={{ warn: saveState() === 'local' || saveState() === 'conflict' }}>{tl(SAVE_TEXT[saveState()])}</span>
      <button
        class="msgr-btn"
        classList={{ on: messengerOpen() }}
        data-tip="WhaleTape messenger — talk with everyone here"
        aria-label={tlf('WhaleTape messenger, {0} online', online())}
        aria-expanded={messengerOpen()}
        onClick={() => setMessengerOpen((v) => !v)}
      >
        <Icon name="chat" size={13} />
        <span class="dot" aria-hidden="true" />
        <span class="num">{online() || '·'}</span>
        <span class="lbl">{tl('online')}</span>
      </button>
      <a class="gh" href="https://github.com/alinojoumi8/whaletape" target="_blank" rel="noopener" data-tip="WhaleTape on GitHub — open source, AGPL-3.0" aria-label={tl('WhaleTape on GitHub')} />
      <Show when={messengerOpen()}>
        <Messenger onClose={() => setMessengerOpen(false)} />
      </Show>
    </footer>
  );
}

function Overlays() {
  return (
    <Show when={overlay()} keyed>
      {(o) => {
        switch (o.kind) {
          case 'symbol': {
            const panel = o.panelId ? doc.panels[o.panelId] : undefined;
            return (
              <SymbolSearch
                initial={o.initial}
                title={panel?.type === 'watchlist' ? tl('Add to watchlist') : tl('Symbol')}
                current={panel && panel.type !== 'watchlist' ? marketOf(panel) : undefined}
                ratios={panel?.type !== 'watchlist' && !o.exchange}
                exchange={o.exchange}
                timeframe={panel && panel.type !== 'watchlist' ? timeframeOf(panel) : undefined}
                onClose={closeOverlay}
                onSelect={(market) => {
                  closeOverlay();
                  pickMarket(o.panelId, market, o.at);
                }}
              />
            );
          }
          case 'indicators': {
            const panel = doc.panels[o.panelId] ?? detached[o.panelId];
            if (panel?.type !== 'chart') return null;
            return <IndicatorPicker panel={panel} onClose={closeOverlay} />;
          }
          case 'tpoSettings': {
            const panel = doc.panels[o.panelId];
            return panel?.type === 'chart' ? <TpoSettings panel={panel} onClose={closeOverlay} /> : null;
          }
          case 'palette':
            return <CommandPalette commands={commands()} onClose={closeOverlay} />;
          case 'settings':
            return <Settings onClose={closeOverlay} />;
          case 'help':
            return <Help onClose={closeOverlay} />;
          case 'referrals':
            return <ReferralDialog onClose={closeOverlay} />;
          case 'note':
            return <NoteInput initial={o.initial} onClose={closeOverlay} onSave={o.save} />;
        }
      }}
    </Show>
  );
}

/**
 * The browser's own menu — Reload, Save as, Inspect — is never what is wanted
 * over a chart or a list, and it buries the app's own menus. Panels that have
 * one have already shown it by the time this runs. Text fields keep theirs,
 * where Paste is the point, and so do links, for Copy link address.
 */
function onContextMenu(e: MouseEvent): void {
  if (isTypingTarget(e.target)) return;
  if (e.target instanceof HTMLElement && e.target.closest('a[href]')) return;
  e.preventDefault();
}

/** Search engines and link previews, which render the page but do not trade from it. */
const IS_CRAWLER = /bot\b|crawler|spider|slurp|facebookexternalhit|bingpreview|embedly|preview/i.test(navigator.userAgent);

export function App() {
  const [engineError, setEngineError] = createSignal<string | null>(null);
  /** The top bar's two layout menus: the saved and recommended layouts, and the charts on screen. */
  const [topMenu, setTopMenu] = createSignal<'layouts' | 'grid' | null>(null);
  useDismiss(topMenu, () => setTopMenu(null));
  const toggle = (menu: 'layouts' | 'grid') => setTopMenu(topMenu() === menu ? null : menu);
  // The engine keeps the charts' crosshairs and time in step itself, as the layout's switches say.
  createEffect(() => send({ t: 'sync', crosshair: doc.sync.crosshair, time: doc.sync.time }));
  applyTheme();
  // The chart last used names the browser tab, with its live price. A search
  // engine's crawler keeps the page's own title, which says what the site is.
  const pageTitle = document.title;
  if (!IS_CRAWLER) {
    createEffect(() => {
      const chart = targetChart();
      document.title = chart ? tabTitle(marketOf(chart), lastPrice(chart.id)) : pageTitle;
    });
  }
  onMount(() => {
    const chart = targetChart();
    if (chart) focusPanel(chart.id);
    // A link from Telegram opens its chart once the layout is in; new signals are told as they come.
    void syncWithServer().then(() => /[?&](signal|market|script|indicator|bt)=/.test(location.search) && void import('../lib/deeplink').then((m) => m.followLink()));
    startAlerts();
    // Signed out by the server or another browser: said once, with the way back.
    const notice = takeNotice();
    if (notice) toast({ tone: 'info', title: 'Signed out', body: notice, action: () => setOverlay({ kind: 'settings' }) }, 30_000);
    if (!IS_CRAWLER) {
      tellPresence();
      void loadFormulas();
      watchAnnouncements();
      setTimeout(() => void import('../lib/signal-alerts').then((m) => m.watchSignals()), 4_000);
    }
    addEventListener('keydown', onKeyDown);
    addEventListener('contextmenu', onContextMenu);
    // An error nobody caught is said, not swallowed: in an update it also ends
    // the rest of that update, and a phone has no console to read it in.
    const told = new Set<string>();
    addEventListener('error', (e) => {
      // Another site's script says only "Script error.", or names its own address.
      if ((e.filename && !e.filename.startsWith(location.origin)) || /^Script error/.test(e.message) || told.has(e.message)) return;
      told.add(e.message);
      toast({ tone: 'warn', title: 'Something went wrong', body: e.message }, 20_000);
    });
    const off = onEngineFailure(setEngineError);
    onCleanup(() => {
      removeEventListener('keydown', onKeyDown);
      removeEventListener('contextmenu', onContextMenu);
      off();
    });
  });

  return (
    <Show
      when={!IS_POPOUT}
      fallback={
        <div class="shell popout">
          <PopoutChart chart={ChartPanel} />
          <Overlays />
          <Show when={editing()} keyed>
            {(e) => <FormulaEditor id={e.id} seed={e.seed} panelId={e.panelId} />}
          </Show>
          <Toasts />
        </div>
      }
    >
    <div class="shell">
      <header class="topbar">
        <Brand />
        <button class="item" data-tip="Commands (/ or Ctrl K)" onClick={() => setOverlay({ kind: 'palette' })}>
          <Icon name="command" size={12} /> <span>{tl('Commands')}</span> <kbd>/</kbd>
        </button>
        <button class="item" classList={{ on: journalOpen() }} data-tip="Trading journal: every long and short position you draw" onClick={() => (setTrainingOpen(false), setJournalOpen(!journalOpen()))}>
          <Icon name="pencil" size={12} /> <span>{tl('Journal')}</span>
        </button>
        <button class="item" classList={{ on: trainingOpen() }} data-tip="Paper trading at live prices" onClick={() => (setJournalOpen(false), setTrainingOpen(!trainingOpen()))}>
          <Icon name="indicators" size={12} /> <span>{tl('Training')}</span>
        </button>
        <span class="layout-at">
          <button class="item" classList={{ on: topMenu() === 'layouts' }} data-tip={tlf('Layouts: recommended, your own, and as a file — {0} in use', doc.name)} onPointerDown={(e) => e.stopPropagation()} onClick={() => toggle('layouts')}>
            <Icon name="layout" size={12} /> <span>{tl('Layouts')}</span>
          </button>
          <Show when={topMenu() === 'layouts'}>
            <LayoutsMenu onClose={() => setTopMenu(null)} />
          </Show>
        </span>
        <span class="spacer" />
        <span class="layout-at end">
          <button class="item icon" classList={{ on: topMenu() === 'grid' }} data-tip="Charts on screen, and what they keep in step" aria-label={tl('Charts on screen')} onPointerDown={(e) => e.stopPropagation()} onClick={() => toggle('grid')}>
            <LayoutIcon />
          </button>
          <Show when={topMenu() === 'grid'}>
            <LayoutPicker onClose={() => setTopMenu(null)} />
          </Show>
        </span>
        <Health />
        <button class="item icon alerts-btn" data-tip="Price alerts" onClick={showAlertsPanel}>
          <Icon name="alarm" size={13} />
          <Show when={unread() > 0}>
            <span class="al-badge">{unread()}</span>
          </Show>
        </button>
        <Clock />
        <button class="item icon" data-tip="Settings and colours" onClick={() => setOverlay({ kind: 'settings' })}>
          <Icon name="settings" size={16} />
        </button>
        <button class="item icon" data-tip="Keyboard shortcuts (?)" onClick={() => setOverlay({ kind: 'help' })}>
          <span>?</span>
        </button>
      </header>
      <main style={{ display: 'flex', 'flex-direction': 'column', 'min-height': '0', overflow: 'hidden', position: 'relative' }}>
        {/* Atop the workspace, inside its row of the shell's grid: shown or not, the rows stay. */}
        <AnnouncementBar />
        <Show when={engineError()}>{(message) => <div class="banner">{tl('▲ Charts cannot be drawn:')} {message()}</div>}</Show>
        <Layout />
        {/* Under the journal or training, which cover it the moment their code has arrived. */}
        <Show when={covered()}>
          <p class="opening muted">{tl('Opening…')}</p>
        </Show>
        <Show when={journalOpen()}>
          <Journal />
        </Show>
        <Show when={trainingOpen()}>
          <Training chart={ChartPanel} />
        </Show>
      </main>
      <StatusBar />
      {/* A phone has its starred tools in the chart's bottom bar instead. */}
      <Show when={!mobile() && favsOnChart() && drawFavs().length > 0}>
        <FavBar />
      </Show>
      <Overlays />
      {/* Keyed: opened again on another formula, it starts over on that one. */}
      <Show when={editing()} keyed>
        {(e) => <FormulaEditor id={e.id} seed={e.seed} panelId={e.panelId} />}
      </Show>
      <Toasts />
    </div>
    </Show>
  );
}
