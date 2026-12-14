import { setSettingsSection, settingsSection, setSmoothZoom, smoothZoom } from '../app/ui';
import { createSignal, For, type JSX, lazy, onCleanup, Show } from 'solid-js';
import { api, type DiscordStatus, errorText, json, type PushStatus, type TelegramStatus } from '../lib/api';
import { OWNER_PATTERN, ownerId, session, switchOwner } from '../lib/owner';
import { ALL_EXCHANGES, ExchangeLogo } from '../lib/exchanges';
import { Icon, type IconName } from '../lib/icons';
import { deviceZone, LOCAL_ZONE, offsetLabel, offsetMinutes, TIME_ZONE_KEY, timeZone } from '../lib/timezone';
import { CANDLE_PARTS, CHART_THEME, FONT_BOLD, FONT_PX, LEGEND, TEXT_SCALE, UI_THEME, WATERMARK } from '../lib/theme';
import { WATERMARK_PARTS, WATERMARK_PLACES } from './Watermark';
import { THEMES, themeOf, withTheme, type ThemePreset } from '../lib/themes';
import { LayoutsMenu } from './LayoutsMenu';
import { formatDateTime } from '../lib/timezone';
import { doc, resetWorkspace, setThemeValue, update } from '../workspace/store';
import { AccountCard, Brand, clock } from './Account';
import { forgetRecorded, KEEP_DAYS, recorderSettings, setRecorderSettings } from '../lib/fp-recorder';
import { usage } from '../lib/fp-store';
import { symbolOf, venueLabel } from '../lib/markets';
import { tl, tlf } from '../lib/i18n';
import { LANGS, useLang } from '../lib/i18n-load';
import { liquidationShape, PER_SECOND, SOUND_IDS, SOUND_MIN_USD, tradeShape, type SizedUse, type SoundPrefs, type SoundUse } from '../lib/sound-logic';
import { setSoundPrefs, soundPrefs } from '../lib/sound-prefs';
import { playSound, SOUND_NAMES } from '../lib/sounds';

function Swatch(props: { name: string; label: string; fallback: string }) {
  const value = () => doc.theme[props.name] ?? props.fallback;
  return (
    <label class="swatch" classList={{ changed: !!doc.theme[props.name] }}>
      <input type="color" value={value()} onInput={(e) => setThemeValue(props.name, e.currentTarget.value)} />
      <span class="name">{tl(props.label)}</span>
      <span class="num dim">{value()}</span>
      <Show when={doc.theme[props.name]}>
        <button
          class="dim"
          data-tip="Back to the default"
          aria-label={tl('Back to the default')}
          onClick={(e) => {
            e.preventDefault();
            setThemeValue(props.name, null);
          }}
        >
          ↺
        </button>
      </Show>
    </label>
  );
}

/** What a chart colour colours: Settings sets them out by it. */
type ChartGroup = 'canvas' | 'candles' | 'layers' | 'tpo' | 'drawings' | 'studies';

/** Each chart colour's name in Settings, and the group it is set out in: kept here, out of the page's first load. */
const CHART_LABELS: Record<string, [string, ChartGroup]> = {
  background: ['Background', 'canvas'],
  border: ['Grid and borders', 'canvas'],
  text: ['Axis text', 'canvas'],
  labelBackground: ['Axis labels', 'canvas'],
  crosshair: ['Crosshair', 'canvas'],
  bull: ['Up candles', 'candles'],
  bear: ['Down candles', 'candles'],
  line: ['Line chart', 'candles'],
  ribbonFast: ['Ribbon, bullish', 'layers'],
  ribbonSlow: ['Ribbon, bearish', 'layers'],
  ema200: ['EMA 200', 'layers'],
  tpo: ['Value area', 'tpo'],
  tpoOutside: ['Outside value', 'tpo'],
  tpoPoc: ['Point of control', 'tpo'],
  drawing: ['Drawings', 'drawings'],
  drawingSelected: ['Selected drawing', 'drawings'],
  study0: ['Indicator 1', 'studies'],
  study1: ['Indicator 2', 'studies'],
  study2: ['Indicator 3', 'studies'],
  study3: ['Indicator 4', 'studies'],
  study4: ['Indicator 5', 'studies'],
  study5: ['Indicator 6', 'studies'],
};
const chartColours = (group: ChartGroup) => CHART_THEME.filter((t) => CHART_LABELS[t.name]?.[1] === group).map((t) => ({ ...t, label: CHART_LABELS[t.name]![0] }));

/** The chart's colours set out by what they colour, each group with a word on where it shows. */
const CHART_GROUPS: readonly { group: ChartGroup; title: string; hint: string }[] = [
  { group: 'canvas', title: 'Chart', hint: 'Behind and around the bars' },
  { group: 'tpo', title: 'TPO', hint: 'Profiles, where the chart draws them' },
  { group: 'drawings', title: 'Drawings', hint: 'New drawings, and the one picked' },
];

/** A colour as a small square to click, `fallback` where none is set. */
function ChipSwatch(props: { name: string; fallback: () => string; tip: string }) {
  return (
    <label class="chip-swatch" classList={{ changed: !!doc.theme[props.name] }} style={{ background: doc.theme[props.name] ?? props.fallback() }} data-tip={tl(props.tip)}>
      <input type="color" value={doc.theme[props.name] ?? props.fallback()} onInput={(e) => setThemeValue(props.name, e.currentTarget.value)} />
    </label>
  );
}

/**
 * The candles: their body, borders and wicks, each on or off with an up and a down colour,
 * the borders and wicks taking the body's until set; and up against the close before, if asked.
 */
function CandleColours() {
  const theme = (name: string) => doc.theme[name] ?? CHART_THEME.find((t) => t.name === name)?.value ?? '#000000';
  const on = (key: string, fallback: string) => (doc.theme[key] ?? fallback) === '1';
  const flip = (key: string, fallback: string) => setThemeValue(key, on(key, fallback) ? '0' : '1');
  const parts = [
    { key: CANDLE_PARTS.body, fallback: '1', label: 'Body', up: 'bull', down: 'bear' },
    { key: CANDLE_PARTS.border, fallback: '0', label: 'Borders', up: 'borderUp', down: 'borderDown' },
    { key: CANDLE_PARTS.wick, fallback: '1', label: 'Wick', up: 'wickUp', down: 'wickDown' },
  ];
  const changed = () => [...parts.flatMap((p) => [p.key, p.up, p.down]), CANDLE_PARTS.previous].some((k) => doc.theme[k] !== undefined);
  return (
    <>
      <label class="check candle-check">
        <input type="checkbox" checked={on(CANDLE_PARTS.previous, '0')} onChange={() => flip(CANDLE_PARTS.previous, '0')} />
        {tl('Colour bars by the close before them')}
      </label>
      <For each={parts}>
        {(p) => (
          <div class="candle-part" classList={{ off: !on(p.key, p.fallback) }}>
            <label class="check">
              <input type="checkbox" checked={on(p.key, p.fallback)} onChange={() => flip(p.key, p.fallback)} />
              {tl(p.label)}
            </label>
            <ChipSwatch name={p.up} fallback={() => theme('bull')} tip="Up" />
            <ChipSwatch name={p.down} fallback={() => theme('bear')} tip="Down" />
          </div>
        )}
      </For>
      <Show when={changed()}>
        <button class="dim candle-reset" onClick={() => [...parts.flatMap((p) => [p.key, p.up, p.down]), CANDLE_PARTS.previous].forEach((k) => setThemeValue(k, null))}>
          ↺ {tl('Back to the defaults')}
        </button>
      </Show>
      <div class="swatches one">
        <Swatch name="line" label="Line chart" fallback={theme('line')} />
      </div>
    </>
  );
}

/** The chart's grid, kept with the theme: on (`1`) or off, the default, which way, and its colour. */
const GRID = { on: 'grid', color: 'gridColor', axes: 'gridAxes' } as const;
const GRID_AXES = [
  { value: '0', label: 'Both', tip: 'Lines at each price and each time' },
  { value: '1', label: '─', tip: 'Level lines only, at each price' },
  { value: '2', label: '│', tip: 'Upright lines only, at each time' },
];

/** The grid behind the chart: off unless ticked, both ways or one, in the grid and borders' colour unless given its own. */
function GridColour() {
  const on = () => doc.theme[GRID.on] === '1';
  const axes = () => doc.theme[GRID.axes] ?? '0';
  return (
    <div class="candle-part" classList={{ off: !on() }}>
      <label class="check">
        <input type="checkbox" checked={on()} onChange={() => setThemeValue(GRID.on, on() ? null : '1')} />
        {tl('Grid lines')}
      </label>
      <div class="seg-mini">
        <For each={GRID_AXES}>
          {(a) => (
            <button classList={{ on: axes() === a.value }} data-tip={tl(a.tip)} aria-label={tl(a.tip)} onClick={() => setThemeValue(GRID.axes, a.value === '0' ? null : a.value)}>
              {tl(a.label)}
            </button>
          )}
        </For>
      </div>
      <ChipSwatch name={GRID.color} fallback={() => doc.theme.border ?? CHART_THEME.find((t) => t.name === 'border')!.value} tip="Grid colour" />
    </div>
  );
}

/** The background fading, top to foot, from its own colour to a second: off unless ticked. */
function BackgroundFade() {
  const on = () => doc.theme.gradient === '1';
  return (
    <div class="candle-part" classList={{ off: !on() }}>
      <label class="check">
        <input
          type="checkbox"
          checked={on()}
          onChange={() => {
            // The foot's colour goes with the switch: the engine is told one, never left to guess.
            if (!on() && !doc.theme.gradientColor) setThemeValue('gradientColor', doc.theme.labelBackground ?? CHART_THEME.find((t) => t.name === 'labelBackground')!.value);
            setThemeValue('gradient', on() ? null : '1');
          }}
        />
        {tl('Background fades to')}
      </label>
      <ChipSwatch name="gradientColor" fallback={() => doc.theme.labelBackground ?? CHART_THEME.find((t) => t.name === 'labelBackground')!.value} tip="The colour at the foot" />
    </div>
  );
}

/** The indicators' own colours, taken in turn as they are added: a row of six. */
function Palette() {
  const keys = chartColours('studies');
  return (
    <div class="study-colors">
      <For each={keys}>
        {(t, i) => (
          <label class="chip-swatch" classList={{ changed: !!doc.theme[t.name] }} style={{ background: doc.theme[t.name] ?? t.value }} data-tip={tl(t.label)}>
            <input type="color" value={doc.theme[t.name] ?? t.value} onInput={(e) => setThemeValue(t.name, e.currentTarget.value)} />
            <span>{i() + 1}</span>
          </label>
        )}
      </For>
      <Show when={keys.some((t) => doc.theme[t.name])}>
        <button class="dim" data-tip="Back to the defaults" aria-label={tl('Back to the defaults')} onClick={() => keys.forEach((t) => setThemeValue(t.name, null))}>
          ↺
        </button>
      </Show>
    </div>
  );
}

/** Local first — the default — then UTC, then every named zone with its offset now. */
function zoneChoices(): { value: string; label: string }[] {
  const now = Date.now();
  const named = (typeof Intl.supportedValuesOf === 'function' ? Intl.supportedValuesOf('timeZone') : [])
    .filter((z) => z !== 'UTC')
    .map((z) => ({ zone: z, offset: offsetMinutes(z, now) }))
    .sort((a, b) => a.offset - b.offset || a.zone.localeCompare(b.zone));
  return [
    { value: LOCAL_ZONE, label: `Local — ${deviceZone()} (${offsetLabel(offsetMinutes(LOCAL_ZONE, now))})` },
    { value: 'UTC', label: 'UTC' },
    ...named.map((z) => ({ value: z.zone, label: `${z.zone.replaceAll('_', ' ')} (${offsetLabel(z.offset)})` })),
  ];
}

/** How long a message stays in the chat. Telegram refuses to take back one older than 48 hours. */
const CLEARING = [
  { value: '47', label: '2 days, then cleared' },
  { value: '24', label: '1 day, then cleared' },
  { value: '6', label: '6 hours, then cleared' },
  { value: 'keep', label: 'Keep every message' },
];

/** A labelled line of a card: what it is on the left, its control on the right. */
function Row(props: { label: string; tip?: string; children: JSX.Element }) {
  return (
    <div class="set-row">
      <span class="label" data-tip={props.tip}>
        {tl(props.label)}
      </span>
      <div class="grow">{props.children}</div>
    </div>
  );
}

function AccountSection() {
  return (
    <>
      <h2>{tl('Account')}</h2>
      <p class="lead">
        {tl('Your drawings, journal, layout, watchlists and alerts are kept on the server. Sign in with Telegram or Discord and they follow you — after clearing this browser\'s history, or on another device, sign in again to have them back.')}
      </p>
      <AccountCard />
    </>
  );
}

/**
 * Alerts on Telegram. A bot cannot open a conversation, so the reader does:
 * the link carries a one-use code that tells the server which browser the chat
 * belongs to. While it is open the status is read again, so the chat appears
 * here the moment the bot has it.
 */
function TelegramSection() {
  const [status, setStatus] = createSignal<TelegramStatus | null>(null);
  const [error, setError] = createSignal<string | null>(null);
  const [note, setNote] = createSignal<string | null>(null);
  const [waiting, setWaiting] = createSignal(false);

  const load = async () => {
    try {
      const next = await api.telegram();
      // A code is good for fifteen minutes and spent once, so keep a fresh one
      // in hand: one when this opens, another after a chat takes the last.
      const linked = status()?.chats.length ?? 0;
      if (next.enabled && next.bot && (!invite() || next.chats.length !== linked)) void mint();
      setStatus(next);
      setError(null);
      // Their zone changed, or summer time moved it: the chats follow.
      const now = clock();
      if (next.chats.some((c) => c.offsetMinutes !== now.offsetMinutes || c.zone !== now.zone)) {
        await api.telegramClock(now);
        setStatus(await api.telegram());
      }
    } catch (e) {
      setError(errorText(e));
    }
  };
  void load();
  // While a link is out, watch for the chat to arrive; otherwise keep it fresh.
  const timer = setInterval(() => void load().then(() => setWaiting((w) => w && (status()?.chats.length ?? 0) === 0)), 3_000);
  onCleanup(() => clearInterval(timer));

  const [invite, setInvite] = createSignal<{ url: string; code: string } | null>(null);
  const mint = async () => {
    try {
      const { url, code } = await api.telegramLink(clock());
      setInvite({ url, code });
    } catch {
      setInvite(null); // The bot may not have answered yet; the status line says so.
    }
  };

  const act = async (what: () => Promise<unknown>, done: string) => {
    setError(null);
    try {
      await what();
      setNote(done);
      await load();
    } catch (e) {
      setError(errorText(e));
    }
  };

  return (
    <>
      <h2>{tl('Notifications')}</h2>
      <p class="lead">{tl('Price alerts and the signals you turn on fire on the server, so they reach your phone whether or not a tab is open. Use Telegram, Discord, this device\'s own notifications, or all of them, and turn each one on or off.')}</p>
      <Show when={status()} fallback={<div class="dim">{error() ?? tl('Reading…')}</div>}>
        {(s) => (
          <Show
            when={s().enabled}
            fallback={
              <div class="set-card notify-card">
                <div class="notify-head">
                  <Brand kind="telegram" />
                  <span class="name">Telegram</span>
                  <span class="dim">{tl('Not set up on this server')}</span>
                </div>
              </div>
            }
          >
            <div class="set-card notify-card">
              <div class="notify-head">
                <Brand kind="telegram" />
                <span class="name">Telegram</span>
                <span class="dim">{s().chats.length > 0 ? tlf('{0} connected', s().chats.length) : tl('Not connected')}</span>
              </div>
              <For each={s().chats}>
                {(chat) => (
                  <div class="notify-row" classList={{ off: chat.muted }}>
                    <span class="who">{chat.name ?? tlf('Chat {0}', chat.chatId)}</span>
                    <span class="since num dim">{tl('since')} {formatDateTime(chat.linkedAt).slice(0, 10)}</span>
                    <button
                      class="switch"
                      classList={{ on: !chat.muted }}
                      role="switch"
                      aria-checked={!chat.muted}
                      data-tip={chat.muted ? 'Off: still linked, sent nothing. Click to turn on' : 'On. Click to stop sending here without disconnecting'}
                      onClick={() => void act(() => api.telegramMute(chat.chatId, !chat.muted), chat.muted ? 'Turned on.' : 'Turned off.')}
                    />
                    <button class="btn" onClick={() => void act(() => api.telegramUnlink(chat.chatId), 'Disconnected.')}>
                      {tl('Disconnect')}
                    </button>
                  </div>
                )}
              </For>
              <div class="set-actions">
                <Show when={invite()} fallback={<span class="dim">{s().bot ? tl('Making a link…') : tl('The bot has not answered yet.')}</span>}>
                  {(link) => (
                    <>
                      <a class="btn" href={link().url} target="_blank" rel="noopener" onClick={() => setWaiting(true)}>
                        {s().chats.length > 0 ? tl('Connect another chat') : tl('Connect Telegram')}
                      </a>
                      <span class="dim num" data-tip="Or send the bot /start with this code">
                        /start {link().code}
                      </span>
                    </>
                  )}
                </Show>
                <Show when={s().chats.length > 0}>
                  <button class="btn" onClick={() => void act(() => api.telegramTest(), 'Test message sent.')}>
                    {tl('Send a test')}
                  </button>
                </Show>
                <Show when={waiting()}>
                  <span class="warn">{tl('waiting for Telegram…')}</span>
                </Show>
              </div>
            </div>
            <Show when={s().chats.length > 0}>
              <div class="set-card">
                <h3>{tl('Messages')}</h3>
                <Row label="Messages stay" tip="The bot takes its own messages back when their time is up, so the chat does not fill with old alerts. Telegram only allows this within 48 hours of sending.">
                  <select class="box wide" onChange={(e) => void act(() => api.telegramClearing(e.currentTarget.value === 'keep' ? null : Number(e.currentTarget.value)), 'Saved.')}>
                    <For each={CLEARING}>
                      {(c) => (
                        <option value={c.value} selected={String(s().chats[0]?.clearAfterHours ?? 'keep') === c.value}>
                          {tl(c.label)}
                        </option>
                      )}
                    </For>
                  </select>
                </Row>
                <div class="dim">{tl('Times in them are written in')} {offsetLabel(clock().offsetMinutes)}{tl(', the zone set under General.')}</div>
              </div>
            </Show>
          </Show>
        )}
      </Show>
      <Show when={error()}>{(e) => <div class="warn">▲ {e()}</div>}</Show>
      <Show when={note() && !error()}>{(n) => <div class="dim">{n()}</div>}</Show>
      <DiscordCard />
      <PushCard />
    </>
  );
}

const pushSupported = () => 'serviceWorker' in navigator && 'PushManager' in window && 'Notification' in window;
const onApple = () => /iPhone|iPad|iPod/.test(navigator.userAgent) || (/Macintosh/.test(navigator.userAgent) && navigator.maxTouchPoints > 1);
const installed = () => matchMedia('(display-mode: standalone)').matches || (navigator as { standalone?: boolean }).standalone === true;

/** What a device is called in the list: its system first, as the status page counts them. */
function deviceLabel(): string {
  const ua = navigator.userAgent;
  const os = /iPhone|iPod/.test(ua) ? 'iPhone' : onApple() ? 'iPad' : /Android/.test(ua) ? 'Android' : /Windows/.test(ua) ? 'Windows' : /Mac OS X/.test(ua) ? 'Mac' : /Linux|CrOS/.test(ua) ? 'Linux' : 'Device';
  const browser = /Edg\//.test(ua) ? 'Edge' : /OPR\//.test(ua) ? 'Opera' : /Firefox\//.test(ua) ? 'Firefox' : /Chrome\//.test(ua) ? 'Chrome' : /Safari\//.test(ua) ? 'Safari' : '';
  return browser ? `${os} · ${browser}` : os;
}

function keyBytes(b64url: string): Uint8Array<ArrayBuffer> {
  const raw = atob(b64url.replaceAll('-', '+').replaceAll('_', '/') + '='.repeat((4 - (b64url.length % 4)) % 4));
  return Uint8Array.from(raw, (c) => c.charCodeAt(0));
}

/** The id the server gives a device: the first 8 bytes of its address's SHA-256. */
async function deviceId(endpoint: string): Promise<string> {
  const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(endpoint)));
  return [...hash.slice(0, 8)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

/** This browser's push subscription, if it has one. */
async function currentSubscription(): Promise<PushSubscription | null> {
  if (!pushSupported()) return null;
  const reg = await navigator.serviceWorker.getRegistration('/');
  return (await reg?.pushManager.getSubscription()) ?? null;
}

/**
 * Alerts as this browser's own notifications (web push): no app or account
 * anywhere else. On an iPhone they come through Apple, which networks that block
 * Telegram and Discord still reach, once the site is on the Home Screen.
 */
function PushCard() {
  const [status, setStatus] = createSignal<PushStatus | null>(null);
  const [here, setHere] = createSignal<string | null>(null);
  const [error, setError] = createSignal<string | null>(null);
  const [note, setNote] = createSignal<string | null>(null);
  const [busy, setBusy] = createSignal(false);

  const load = async () => {
    try {
      const next = await json<PushStatus>('/api/push');
      setStatus(next);
      const sub = await currentSubscription();
      setHere(sub ? await deviceId(sub.endpoint) : null);
      const now = clock();
      if (next.devices.some((d) => d.offsetMinutes !== now.offsetMinutes || d.zone !== now.zone)) {
        await json('/api/push', { method: 'PATCH', body: now });
        setStatus(await json<PushStatus>('/api/push'));
      }
    } catch (e) {
      setError(errorText(e));
    }
  };
  void load();

  const thisOn = () => !!here() && !!status()?.devices.some((d) => d.id === here());

  const enable = async () => {
    setError(null);
    setNote(null);
    setBusy(true);
    try {
      // Asked first, while the tap still counts: Safari asks only from one.
      const permission = await Notification.requestPermission();
      if (permission !== 'granted') {
        setError(permission === 'denied' ? 'Notifications are blocked for this site. Allow them in the browser\'s site settings, then try again.' : 'Notifications were not allowed.');
        return;
      }
      const key = status()?.publicKey;
      if (!key) throw new Error('the server has no push key');
      const reg = await navigator.serviceWorker.register('/sw.js');
      await navigator.serviceWorker.ready;
      let sub = await reg.pushManager.getSubscription();
      // One made for another server's key cannot be used: start again.
      const theirs = sub?.options.applicationServerKey;
      if (sub && (!theirs || btoa(String.fromCharCode(...new Uint8Array(theirs))) !== btoa(String.fromCharCode(...keyBytes(key))))) {
        await sub.unsubscribe();
        sub = null;
      }
      try {
        sub ??= await reg.pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: keyBytes(key) });
      } catch (e) {
        // The browser could not reach its own push service: nothing of ours yet.
        const brave = 'brave' in navigator;
        throw new Error(
          brave
            ? 'Brave keeps push off: turn on Settings → Privacy and security → "Use Google services for push messaging", restart Brave, then try again.'
            : `This browser could not reach its push service (${e instanceof Error ? e.message : String(e)}). A VPN or network that blocks Google can cause it, as can browsers built without Google's services. Try another browser, or Telegram or Discord.`,
        );
      }
      const j = sub.toJSON();
      await json('/api/push', { method: 'POST', body: { endpoint: j.endpoint, keys: j.keys, label: deviceLabel(), ...clock() } });
      setNote('On for this device. A first notification is on its way.');
      await load();
    } catch (e) {
      setError(errorText(e));
    } finally {
      setBusy(false);
    }
  };

  const remove = async (id: string) => {
    setError(null);
    try {
      await json(`/api/push/${id}`, { method: 'DELETE' });
      if (id === here()) await (await currentSubscription())?.unsubscribe();
      setNote('Removed.');
      await load();
    } catch (e) {
      setError(errorText(e));
    }
  };

  const act = async (what: () => Promise<unknown>, done: string) => {
    setError(null);
    try {
      await what();
      setNote(done);
      await load();
    } catch (e) {
      setError(errorText(e));
    }
  };

  return (
    <Show when={status()} fallback={<Show when={error()}>{(e) => <div class="warn">▲ {e()}</div>}</Show>}>
      {(s) => (
        <div class="set-card notify-card">
          <div class="notify-head">
            <span class="notify-logo notify-bell">
              <Icon name="alarm" size={14} />
            </span>
            <span class="name">{tl('Browser notifications')}</span>
            <span class="dim">{!s().enabled ? tl('Not running on this server') : s().devices.length > 0 ? tlf('{0} devices', s().devices.length) : tl('Not on yet')}</span>
          </div>
          <Show when={s().enabled}>
            <Show when={!pushSupported()}>
              <div class="dim">
                {onApple() && !installed()
                  ? tl('On iPhone and iPad: tap Share, then Add to Home Screen, open Tradoor from that icon, and turn notifications on here.')
                  : tl('This browser cannot show notifications from a site.')}
              </div>
            </Show>
            <Show when={pushSupported() && s().devices.length === 0}>
              <div class="dim">{tl('Alerts appear as this device\'s own notifications, even with the tab closed. No other app or account needed.')}</div>
            </Show>
            <For each={s().devices}>
              {(device) => (
                <div class="notify-row" classList={{ off: device.muted }}>
                  <span class="who">
                    {device.label ?? tl('Device')}
                    <Show when={device.id === here()}>
                      <span class="dim"> · {tl('this device')}</span>
                    </Show>
                  </span>
                  <span class="since num dim">{tl('since')} {formatDateTime(device.linkedAt).slice(0, 10)}</span>
                  <button
                    class="switch"
                    classList={{ on: !device.muted }}
                    role="switch"
                    aria-checked={!device.muted}
                    data-tip={device.muted ? 'Off: still set up, sent nothing. Click to turn on' : 'On. Click to stop sending here without removing it'}
                    onClick={() => void act(() => json(`/api/push/${device.id}`, { method: 'PATCH', body: { muted: !device.muted } }), device.muted ? 'Turned on.' : 'Turned off.')}
                  />
                  <button class="btn" onClick={() => void remove(device.id)}>
                    {tl('Remove')}
                  </button>
                </div>
              )}
            </For>
            <div class="set-actions">
              <Show when={pushSupported() && !thisOn()}>
                <button class="btn" disabled={busy()} onClick={() => void enable()}>
                  {busy() ? tl('Turning on…') : tl('Turn on for this device')}
                </button>
              </Show>
              <Show when={s().devices.length > 0}>
                <button class="btn" onClick={() => void act(() => json('/api/push/test', { method: 'POST' }), 'Test notification sent.')}>
                  {tl('Send a test')}
                </button>
              </Show>
            </div>
          </Show>
          <Show when={error()}>{(e) => <div class="warn">▲ {e()}</div>}</Show>
          <Show when={note() && !error()}>{(n) => <div class="dim">{n()}</div>}</Show>
        </div>
      )}
    </Show>
  );
}

/**
 * Alerts on Discord, for readers whose network blocks Telegram. Connecting
 * opens Discord's authorize page in a new tab; the server adds the reader to
 * the Tradoor Terminal server so its bot may message them, and this card reads
 * the status again until the account appears.
 */
function DiscordCard() {
  const [status, setStatus] = createSignal<DiscordStatus | null>(null);
  const [error, setError] = createSignal<string | null>(null);
  const [note, setNote] = createSignal<string | null>(null);
  const [waiting, setWaiting] = createSignal(false);

  const load = async () => {
    try {
      const next = await api.discord();
      if (next.users.length > (status()?.users.length ?? 0)) setWaiting(false);
      setStatus(next);
      const now = clock();
      if (next.users.some((u) => u.offsetMinutes !== now.offsetMinutes || u.zone !== now.zone)) {
        await api.discordClock(now);
        setStatus(await api.discord());
      }
    } catch (e) {
      setError(errorText(e));
    }
  };
  void load();
  // Only while Discord's page is out: nothing else changes the list.
  const timer = setInterval(() => waiting() && void load(), 3_000);
  onCleanup(() => clearInterval(timer));

  const connect = async () => {
    setError(null);
    // Opened before the request, while the click still counts, so a popup blocker lets it through.
    const tab = window.open('', '_blank');
    try {
      const { url } = await api.discordLink(clock());
      if (tab) {
        tab.opener = null;
        tab.location.href = url;
      } else location.href = url;
      setWaiting(true);
    } catch (e) {
      tab?.close();
      setError(errorText(e));
    }
  };

  const act = async (what: () => Promise<unknown>, done: string) => {
    setError(null);
    try {
      await what();
      setNote(done);
      await load();
    } catch (e) {
      setError(errorText(e));
    }
  };

  return (
    <Show when={status()} fallback={<Show when={error()}>{(e) => <div class="warn">▲ {e()}</div>}</Show>}>
      {(s) => (
        <div class="set-card notify-card">
          <div class="notify-head">
            <Brand kind="discord" />
            <span class="name">Discord</span>
            <span class="dim">{!s().enabled ? tl('Not set up on this server') : s().users.length > 0 ? tlf('{0} connected', s().users.length) : tl('Not connected')}</span>
          </div>
          <Show when={s().enabled}>
            <Show when={s().users.length === 0}>
              <div class="dim">{tl('Connecting adds you to the Tradoor Terminal server, so the bot can send you direct messages.')}</div>
            </Show>
            <For each={s().users}>
              {(user) => (
                <div class="notify-row" classList={{ off: user.muted }}>
                  <span class="who">{user.name ?? tl('Discord account')}</span>
                  <span class="since num dim">{tl('since')} {formatDateTime(user.linkedAt).slice(0, 10)}</span>
                  <button
                    class="switch"
                    classList={{ on: !user.muted }}
                    role="switch"
                    aria-checked={!user.muted}
                    data-tip={user.muted ? 'Off: still connected, sent nothing. Click to turn on' : 'On. Click to stop sending here without disconnecting'}
                    onClick={() => void act(() => api.discordMute(user.userId, !user.muted), user.muted ? 'Turned on.' : 'Turned off.')}
                  />
                  <button class="btn" onClick={() => void act(() => api.discordUnlink(user.userId), 'Disconnected.')}>
                    {tl('Disconnect')}
                  </button>
                </div>
              )}
            </For>
            <div class="set-actions">
              <button class="btn" onClick={() => void connect()}>
                {s().users.length > 0 ? tl('Connect another account') : tl('Connect Discord')}
              </button>
              <Show when={s().users.length > 0}>
                <button class="btn" onClick={() => void act(() => api.discordTest(), 'Test message sent.')}>
                  {tl('Send a test')}
                </button>
              </Show>
              <Show when={waiting()}>
                <span class="warn">{tl('waiting for Discord…')}</span>
              </Show>
            </div>
          </Show>
          <Show when={error()}>{(e) => <div class="warn">▲ {e()}</div>}</Show>
          <Show when={note() && !error()}>{(n) => <div class="dim">{n()}</div>}</Show>
        </div>
      )}
    </Show>
  );
}

/** The page's text sizes to pick from, as a share of the usual. */
const TEXT_SCALES: readonly { value: string; label: string }[] = [
  { value: '0.9', label: 'Smaller (90%)' },
  { value: '1', label: 'Normal' },
  { value: '1.1', label: 'Larger (110%)' },
  { value: '1.2', label: 'Large (120%)' },
  { value: '1.35', label: 'Largest (135%)' },
];

/** Text: how big the page's and the charts' are, and bold. Kept with the workspace, apart from the theme: picking a theme leaves it. */
function TextCard() {
  const scale = () => doc.theme[TEXT_SCALE.name] ?? TEXT_SCALE.value;
  return (
    <>
      <h3 class="set-sub">{tl('Text')}</h3>
      <p class="lead">{tl('How big the writing is on the page and on the charts, and whether it is bold. It follows the workspace; a theme picked later leaves it as it is.')}</p>
      <div class="set-card">
        <Row label="Page text" tip="Every panel's writing — legends, tables, menus — larger or smaller, the layout around it unchanged">
          <select class="box wide" onChange={(e) => setThemeValue(TEXT_SCALE.name, e.currentTarget.value === TEXT_SCALE.value ? null : e.currentTarget.value)}>
            <For each={TEXT_SCALES}>
              {(s) => (
                <option value={s.value} selected={scale() === s.value}>
                  {tl(s.label)}
                </option>
              )}
            </For>
          </select>
        </Row>
        <Row label="Chart text (px)" tip="The charts' own writing: the price and time axes, their labels, footprint numbers">
          <input
            class="box num"
            type="number"
            min={8}
            max={20}
            value={doc.theme[FONT_PX.name] ?? FONT_PX.value}
            onChange={(e) => {
              const px = Number(e.currentTarget.value);
              setThemeValue(FONT_PX.name, px >= 8 && px <= 20 && String(px) !== FONT_PX.value ? String(px) : null);
            }}
          />
        </Row>
        <Row label="Bold" tip="Heavier writing on the page and on the charts, easier to read on a bright or distant screen">
          <label class="set-check">
            <input type="checkbox" checked={doc.theme[FONT_BOLD.name] === '1'} onChange={(e) => setThemeValue(FONT_BOLD.name, e.currentTarget.checked ? '1' : null)} />
            <span>{doc.theme[FONT_BOLD.name] === '1' ? tl('Bold text on the page and the charts') : tl('Regular text')}</span>
          </label>
        </Row>
      </div>
    </>
  );
}

const LEGEND_PARTS = [
  { key: LEGEND.bar, label: 'Bar', tip: 'Beside the symbol: the timeframe and exchange, then the bar\'s open, high, low, close, change and volume', on: 'Timeframe, exchange, open, high, low, close', off: 'The symbol alone' },
  { key: LEGEND.inputs, label: 'Indicator settings', tip: 'The figures an indicator is set with, after its name: Stochastics 14 3 3', on: 'Name and settings', off: 'Name alone' },
  { key: LEGEND.values, label: 'Indicator values', tip: 'Each indicator\'s figures at the crosshair, or at the last bar', on: 'Figures beside the name', off: 'No figures' },
];

/** What every chart's legend writes, each part on or off; the eye, gear and bin stay. */
function LegendCard() {
  return (
    <>
      <h3 class="set-sub">{tl('Chart legend')}</h3>
      <p class="lead">{tl('What the writing at a chart\'s top left shows. Off leaves the names and their buttons, so a busy chart reads cleaner.')}</p>
      <div class="set-card">
        <For each={LEGEND_PARTS}>
          {(p) => (
            <Row label={p.label} tip={p.tip}>
              <label class="set-check">
                <input type="checkbox" checked={doc.theme[p.key] !== '0'} onChange={(e) => setThemeValue(p.key, e.currentTarget.checked ? null : '0')} />
                <span>{tl(doc.theme[p.key] !== '0' ? p.on : p.off)}</span>
              </label>
            </Row>
          )}
        </For>
      </div>
    </>
  );
}

/** A faint mark behind every chart: the market, its exchange and timeframe, and a line of the reader's own. */
function WatermarkCard() {
  const on = () => doc.theme[WATERMARK.on] === '1';
  const parts = () => splitParts(doc.theme[WATERMARK.parts] ?? WATERMARK_PARTS.map((p) => p.value).join(','));
  const setPart = (part: string, keep: boolean) => {
    const next = WATERMARK_PARTS.map((p) => p.value).filter((p) => (p === part ? keep : parts().includes(p)));
    setThemeValue(WATERMARK.parts, next.length === WATERMARK_PARTS.length ? null : next.join(',') || 'none');
  };
  return (
    <>
      <h3 class="set-sub">{tl('Chart watermark')}</h3>
      <p class="lead">{tl('A faint mark behind every chart: its symbol, exchange and timeframe, and a line of your own. Handy for screenshots.')}</p>
      <div class="set-card">
        <Row label="Show" tip="The symbol with its exchange's logo, the timeframe under it">
          <label class="set-check">
            <input type="checkbox" checked={on()} onChange={(e) => setThemeValue(WATERMARK.on, e.currentTarget.checked ? '1' : null)} />
            <span>{on() ? tl('On every chart') : tl('Off')}</span>
          </label>
        </Row>
        <Row label="What it shows" tip="The ticker alone, your text alone, or any of them together">
          <div class="set-checks">
            <For each={WATERMARK_PARTS}>
              {(p) => (
                <label class="set-check">
                  <input type="checkbox" disabled={!on()} checked={parts().includes(p.value)} onChange={(e) => setPart(p.value, e.currentTarget.checked)} />
                  <span>{tl(p.label)}</span>
                </label>
              )}
            </For>
          </div>
        </Row>
        <Row label="Position">
          <select class="box wide" disabled={!on()} onChange={(e) => setThemeValue(WATERMARK.at, e.currentTarget.value === 'mc' ? null : e.currentTarget.value)}>
            <For each={WATERMARK_PLACES}>
              {(p) => (
                <option value={p.value} selected={(doc.theme[WATERMARK.at] ?? 'mc') === p.value}>
                  {tl(p.label)}
                </option>
              )}
            </For>
          </select>
        </Row>
        <Row label="Your text" tip="A line under the timeframe: your name, a channel, a note. Up to 40 letters">
          <input class="box wide" disabled={!on()} maxLength={40} placeholder={tl('Optional')} value={doc.theme[WATERMARK.text] ?? ''} onChange={(e) => setThemeValue(WATERMARK.text, e.currentTarget.value.trim() || null)} />
        </Row>
        <Row label="Colour and opacity" tip="The page's text colour unless you pick one; how strongly it shows over the chart">
          <div class="set-inline">
            <input type="color" disabled={!on()} value={doc.theme[WATERMARK.color] ?? '#dfe6e0'} onInput={(e) => setThemeValue(WATERMARK.color, e.currentTarget.value)} />
            <input type="range" disabled={!on()} min={2} max={60} value={doc.theme[WATERMARK.alpha] ?? '9'} onInput={(e) => setThemeValue(WATERMARK.alpha, e.currentTarget.value === '9' ? null : e.currentTarget.value)} />
            <span class="num dim">{doc.theme[WATERMARK.alpha] ?? '9'}%</span>
          </div>
        </Row>
      </div>
    </>
  );
}

const splitParts = (raw: string) => raw.split(',').filter(Boolean);

/** A number kept in the theme, empty for the engine's own. */
function NumberRow(props: { label: string; tip: string; name: string; fallback: number; min: number; max: number; unit: string }) {
  return (
    <Row label={props.label} tip={props.tip}>
      <div class="set-inline">
        <input
          class="box num"
          type="number"
          min={props.min}
          max={props.max}
          value={doc.theme[props.name] ?? props.fallback}
          onChange={(e) => {
            const v = Number(e.currentTarget.value);
            setThemeValue(props.name, Number.isFinite(v) && v >= props.min && v <= props.max && v !== props.fallback ? String(v) : null);
          }}
        />
        <span class="dim">{tl(props.unit)}</span>
      </div>
    </Row>
  );
}

/** The charts' room around the bars, the lines between panes, and the crosshair. */
function ChartCard() {
  const sepOff = () => doc.theme.separatorOff === '1';
  return (
    <>
      <h3 class="set-sub">{tl('Chart')}</h3>
      <p class="lead">{tl('Room around the bars on every chart, the lines between its panes, and the crosshair.')}</p>
      <div class="set-card">
        <NumberRow label="Top margin" tip="Empty room above the highest bar on screen" name="marginTop" fallback={20} min={0} max={45} unit="%" />
        <NumberRow label="Bottom margin" tip="Empty room under the lowest bar on screen" name="marginBottom" fallback={10} min={0} max={45} unit="%" />
        <NumberRow label="Right margin" tip="Empty bars right of the last one, where the chart opens or resets" name="rightBars" fallback={2} min={0} max={200} unit="bars" />
        <Row label="Pane separators" tip="The line between the price pane and each pane under it">
          <div class="set-inline">
            <label class="set-check">
              <input type="checkbox" checked={!sepOff()} onChange={(e) => setThemeValue('separatorOff', e.currentTarget.checked ? null : '1')} />
              <span>{sepOff() ? tl('None') : tl('Shown')}</span>
            </label>
            <input type="color" disabled={sepOff()} value={doc.theme.separator ?? doc.theme.border ?? '#232823'} onInput={(e) => setThemeValue('separator', e.currentTarget.value)} />
          </div>
        </Row>
        <Row label="Crosshair" tip="The crosshair's lines; the theme's colour unless you pick one">
          <input type="color" value={doc.theme.crosshair ?? '#7c847d'} onInput={(e) => setThemeValue('crosshair', e.currentTarget.value)} />
        </Row>
      </div>
    </>
  );
}

/** The page's language: English, or one of the translations, kept in this browser. */
function LanguageRow() {
  const [code, setCode] = createSignal(document.documentElement.lang.slice(0, 2) || 'en');
  return (
    <Row label="Language" tip="The page's language. Prices and numbers keep their usual form; a phrase not translated yet shows in English">
      <select
        class="box wide"
        onChange={(e) => {
          const next = e.currentTarget.value;
          setCode(next);
          void useLang(next, true);
        }}
      >
        <For each={LANGS}>
          {(l) => (
            <option value={l.code} selected={code() === l.code}>
              {l.name}
            </option>
          )}
        </For>
      </select>
    </Row>
  );
}

function GeneralSection() {
  return (
    <>
      <h2>{tl('General')}</h2>
      <p class="lead">{tl('The workspace\'s name, the clock every time on the page is written in, and the size of its text.')}</p>
      <div class="set-card">
        <LanguageRow />
        <Row label="Workspace name">
          <input
            class="box wide"
            value={doc.name}
            maxLength={120}
            onChange={(e) => {
              const name = e.currentTarget.value.trim();
              if (name) update((d) => void (d.name = name));
            }}
          />
        </Row>
        <Row label="Time zone" tip="Every time on the page — axis, crosshair, tape, clock — and in Telegram messages. Daily and longer candles keep their exchange (UTC) dates.">
          <select class="box wide" onChange={(e) => setThemeValue(TIME_ZONE_KEY, e.currentTarget.value === LOCAL_ZONE ? null : e.currentTarget.value)}>
            <For each={zoneChoices()}>
              {(z) => (
                <option value={z.value} selected={timeZone() === z.value}>
                  {tl(z.label)}
                </option>
              )}
            </For>
          </select>
        </Row>
        <Row label="Mouse wheel zoom" tip="How a notch of a mouse wheel zooms a chart: at once, a step a notch, or eased out over a fifth of a second. A trackpad and a pinch are smooth either way.">
          <select class="box wide" onChange={(e) => setSmoothZoom(e.currentTarget.value === 'smooth')}>
            <option value="step" selected={!smoothZoom()}>
              {tl('In steps (default)')}
            </option>
            <option value="smooth" selected={smoothZoom()}>
              {tl('Smooth')}
            </option>
          </select>
        </Row>
      </div>
      <TextCard />
      <ChartCard />
      <LegendCard />
      <WatermarkCard />
      <BrowserFootprints />
    </>
  );
}

type SoundPlace = 'alerts' | 'liquidations' | 'trades';

/** What a place's preview plays: a buy then a sell, or a long then a short closed out, at ten times the smallest size. */
function preview(place: SoundPlace): void {
  const use = soundPrefs()[place];
  if (place === 'alerts') {
    playSound(use.sound, use.volume);
    return;
  }
  const min = (use as SizedUse).minUsd;
  const shape = place === 'trades' ? tradeShape : liquidationShape;
  playSound(use.sound, use.volume, shape(min * 10, min, place === 'trades'));
  setTimeout(() => playSound(use.sound, use.volume, shape(min * 10, min, place !== 'trades')), 450);
}

/** One place a sound plays: on or off, which, how loud, and from what size. */
function SoundCard(props: { place: SoundPlace; title: string; hint: string }) {
  const use = (): SoundUse => soundPrefs()[props.place];
  const sized = () => (props.place === 'alerts' ? null : (use() as SizedUse));
  const set = (patch: Partial<SizedUse>) => setSoundPrefs({ [props.place]: { ...use(), ...patch } } as Partial<SoundPrefs>);
  return (
    <div class="set-card">
      <h3>{tl(props.title)}</h3>
      <Row label="Play" tip={props.hint}>
        <label class="set-check">
          <input type="checkbox" checked={use().on} onChange={(e) => set({ on: e.currentTarget.checked })} />
          <span>{use().on ? tl('On') : tl('Off')}</span>
        </label>
      </Row>
      <Row label="Sound">
        <div class="set-inline">
          <select class="box wide" onChange={(e) => set({ sound: e.currentTarget.value as SoundUse['sound'] })}>
            <For each={SOUND_IDS}>
              {(id) => (
                <option value={id} selected={use().sound === id}>
                  {tl(SOUND_NAMES[id])}
                </option>
              )}
            </For>
          </select>
          <button class="btn" data-tip={props.place === 'alerts' ? 'Play it' : props.place === 'trades' ? 'Play it for a buy, then a sell' : 'Play it for a short closed out, then a long'} onClick={() => preview(props.place)}>
            {tl('Preview')}
          </button>
        </div>
      </Row>
      <Row label="Volume">
        <div class="set-inline">
          <input type="range" min="0" max="100" step="5" value={Math.round(use().volume * 100)} style={{ flex: 1, 'accent-color': 'var(--primary)' }} onChange={(e) => set({ volume: Number(e.currentTarget.value) / 100 })} />
          <span class="num dim">{Math.round(use().volume * 100)}%</span>
        </div>
      </Row>
      <Show when={sized()}>
        {(u) => (
          <Row label="Smallest" tip="Nothing smaller sounds; the bigger past it, the louder and longer">
            <select class="box wide" onChange={(e) => set({ minUsd: Number(e.currentTarget.value) })}>
              <For each={SOUND_MIN_USD}>
                {(v) => (
                  <option value={v} selected={u().minUsd === v}>
                    {`≥ $${v >= 1e6 ? `${v / 1e6}M` : `${v / 1e3}K`}`}
                  </option>
                )}
              </For>
            </select>
          </Row>
        )}
      </Show>
    </div>
  );
}

function SoundsSection() {
  return (
    <>
      <h3 class="set-sub">{tl('Sounds')}</h3>
      <p class="lead">{tl('Played in this browser only, not on Telegram or Discord.')}</p>
      <SoundCard place="alerts" title="Alerts" hint="Price, indicator and script alerts, as they fire in this page" />
      <SoundCard place="liquidations" title="Liquidations" hint="Each liquidation of the Liquidations panel's ticker, a long closed out lower than a short" />
      <SoundCard place="trades" title="Big trades" hint="Each order of the Tape panel's market, buys higher than sells" />
      <div class="set-card">
        <Row label="At most" tip="In a burst, the biggest play and the rest stay quiet. Alerts always sound.">
          <select class="box wide" onChange={(e) => setSoundPrefs({ perSecond: Number(e.currentTarget.value) })}>
            <For each={PER_SECOND}>
              {(n) => (
                <option value={n} selected={soundPrefs().perSecond === n}>
                  {n === 1 ? tl('1 sound a second') : tlf('{0} sounds a second', n)}
                </option>
              )}
            </For>
          </select>
        </Row>
      </div>
    </>
  );
}

const megabytes = (bytes: number) => (bytes >= 1e9 ? `${(bytes / 1e9).toFixed(1)} GB` : bytes >= 1e6 ? `${(bytes / 1e6).toFixed(1)} MB` : bytes > 0 ? `${Math.max(1, Math.round(bytes / 1e3))} KB` : 'nothing');

/** Footprints recorded in this browser: whether, for how long, and what they take — each deletable. */
function BrowserFootprints() {
  const [used, setUsed] = createSignal<{ market: string; minutes: number; bytes: number }[] | null>(null);
  const [site, setSite] = createSignal<{ usage: number; quota: number } | null>(null);
  const refresh = () => {
    void usage()
      .then(setUsed)
      .catch(() => setUsed([]));
    void navigator.storage
      ?.estimate()
      .then((e) => setSite({ usage: e.usage ?? 0, quota: e.quota ?? 0 }))
      .catch(() => {});
  };
  refresh();
  const total = () => (used() ?? []).reduce((sum, m) => sum + m.bytes, 0);
  const remove = (market?: string) => {
    const what = market ? `${symbolOf(market)} (${venueLabel(market)})'s footprint` : 'every footprint';
    if (!confirm(`Delete ${what} recorded in this browser? This cannot be undone; the server's own markets are not touched.`)) return;
    if (!market) void import('../engine/heat-store').then((h) => h.forgetHeat());
    void forgetRecorded(market).then(refresh);
  };
  return (
    <>
      <h3 class="set-sub">{tl('Footprints in this browser')}</h3>
      <p class="lead">{tl('For every market the server does not record, the footprint is recorded here, in this browser alone, while a chart shows it. Nothing is sent to the server, and another device keeps its own.')}</p>
      <p class="lead">{tl('The order book heatmap is kept here by the same rule: recorded while a chart shows it, for as many days as below, so a reload picks up where it left off.')}</p>
      <div class="set-card">
        <Row label="Record" tip="Off, footprints show only for the markets the server records">
          <label class="set-check">
            <input type="checkbox" checked={recorderSettings().on} onChange={(e) => setRecorderSettings({ on: e.currentTarget.checked })} />
            <span>{recorderSettings().on ? tl('Recording the markets on your charts') : tl('Not recording')}</span>
          </label>
        </Row>
        <Row label="Keep" tip="Older minutes are deleted on their own">
          <select class="box wide" onChange={(e) => setRecorderSettings({ days: Number(e.currentTarget.value) })}>
            <For each={KEEP_DAYS}>
              {(d) => (
                <option value={d} selected={recorderSettings().days === d}>
                  {d === 1 ? tl('The last day') : tlf('The last {0} days', d)}
                </option>
              )}
            </For>
          </select>
        </Row>
        <Row label="Stored here">
          <div class="set-actions">
            <span class="num">{used() === null ? '…' : tlf('{0} · {1} market{2}', megabytes(total()), used()!.length, used()!.length === 1 ? '' : 's')}</span>
            <Show when={site()}>{(s) => <span class="dim">{tl('of')} {megabytes(s().usage)} {tl('this site uses; the browser allows')} {megabytes(s().quota)}</span>}</Show>
            <Show when={(used() ?? []).length > 0}>
              <button class="btn danger" onClick={() => remove()}>
                {tl('Delete all')}
              </button>
            </Show>
          </div>
        </Row>
        <Show when={(used() ?? []).length > 0}>
          <div class="fp-used">
            <For each={used()!}>
              {(m) => (
                <div class="fp-used-row">
                  <span class="sym">
                    {symbolOf(m.market)} <span class="dim">{venueLabel(m.market)}</span>
                  </span>
                  <span class="num dim">{Math.round(m.minutes / 60)} {tl('h')}</span>
                  <span class="num">{megabytes(m.bytes)}</span>
                  <button class="dim" data-tip={tlf('Delete {0}\'s footprint', symbolOf(m.market))} aria-label={tlf('Delete {0}\'s footprint', symbolOf(m.market))} onClick={() => remove(m.market)}>
                    ✕
                  </button>
                </div>
              )}
            </For>
          </div>
        </Show>
      </div>
    </>
  );
}

/** The chart a theme draws, small: its background, a few candles each way, and the page's accent under it. */
function ThemePreview(props: { theme: ThemePreset }) {
  const color = (name: string): string => props.theme.colors[name] ?? [...CHART_THEME, ...UI_THEME].find((t) => t.name === name)?.value ?? '#000000';
  const candles = [6, 10, 7, 13, 9, 15, 12, 18];
  return (
    <span class="theme-preview" style={{ background: color('background'), 'border-color': color('ui.border') }}>
      <For each={candles}>{(h, i) => <i style={{ height: `${h * 3}%`, background: color(i() % 3 === 2 ? 'bear' : 'bull') }} />}</For>
      <b style={{ background: color('ui.primary') }} />
    </span>
  );
}

function ThemesSection() {
  const current = () => themeOf(doc.theme);
  const pick = (t: ThemePreset) => update((d) => void (d.theme = withTheme(d.theme, t)));
  return (
    <>
      <h2>{tl('Themes')}</h2>
      <p class="lead">{tl('A theme colours the chart and the page around it, and is kept with the workspace, so it follows your account too.')}</p>
      <div class="themes">
        <For each={THEMES}>
          {(t) => (
            <button class="theme-card" classList={{ on: current() === t.id }} aria-pressed={current() === t.id} onClick={() => pick(t)}>
              <ThemePreview theme={t} />
              <span class="theme-name">{t.name}</span>
              <span class="theme-note">{tl(t.note)}</span>
            </button>
          )}
        </For>
      </div>
      <h3 class="set-sub">{current() ? tl('Fine-tune it') : tl('Your own colours')}</h3>
      <p class="lead">{tl('Any colour changed here makes the theme your own; ↺ puts one back to the default.')}</p>
      <div class="set-card">
        <div class="color-groups">
          <For each={CHART_GROUPS}>
            {(g) => (
              <section class="color-group">
                <h4>{tl(g.title)}</h4>
                <p>{tl(g.hint)}</p>
                <Show when={g.group === 'canvas'}>
                  <GridColour />
                  <BackgroundFade />
                </Show>
                <div class="swatches one">
                  <For each={chartColours(g.group)}>{(t) => <Swatch name={t.name} label={tl(t.label)} fallback={t.value} />}</For>
                </div>
              </section>
            )}
          </For>
          <section class="color-group">
            <h4>{tl('Candles and line')}</h4>
            <p>{tl('Each part on or off, up and down')}</p>
            <CandleColours />
          </section>
          <section class="color-group">
            <h4>{tl('Indicators')}</h4>
            <p>{tl('Taken in turn as indicators are added; each one\'s own colour is in its settings')}</p>
            <Palette />
          </section>
        </div>
        <p class="lead">{tl('The size of the chart\'s text, and bold, are in General → Text.')}</p>
      </div>
      <div class="set-card">
        <h3>{tl('Page')}</h3>
        <div class="swatches">
          <For each={UI_THEME}>{(t) => <Swatch name={t.name} label={tl(t.label)} fallback={t.value} />}</For>
        </div>
      </div>
      <div class="set-actions">
        <button class="btn" onClick={() => pick(THEMES[0]!)}>
          {tl('Back to WhaleTape Dark')}
        </button>
      </div>
    </>
  );
}

function LayoutsSection() {
  return (
    <>
      <h2>{tl('Layouts')}</h2>
      <p class="lead">{tl('Start from a recommended layout, keep your own by name, or carry one as a file. The same as Layouts in the top bar.')}</p>
      <div class="set-card">
        <LayoutsMenu inSettings />
      </div>
    </>
  );
}

function AdvancedSection(props: { onClose(): void }) {
  return (
    <>
      <h2>{tl('Advanced')}</h2>
      <p class="lead">{tl('What signing in does for you, by hand, and the switches to start over.')}</p>
      <div class="set-card">
        <h3>{tl('Browser id')}</h3>
        <OwnerRows />
      </div>
      <div class="set-card">
        <h3>{tl('Exchanges')}</h3>
        <div class="swatches one">
          <For each={ALL_EXCHANGES}>
            {(x) => (
              <span class="swatch">
                <ExchangeLogo exchange={x} size={16} />
                <span class="name">{x.name}</span>
                <span class={x.live ? 'bull' : 'dim'}>{x.live ? tl('live') : tl('coming later')}</span>
              </span>
            )}
          </For>
        </div>
      </div>
      <div class="set-card danger">
        <h3>{tl('Start over')}</h3>
        <div class="set-row">
          <span class="grow dim">{tl('Replace this workspace\'s panels and layout with the default. Drawings and alerts stay.')}</span>
          <button
            class="btn danger"
            onClick={() => {
              if (!confirm('Replace this workspace with the default layout?')) return;
              resetWorkspace();
              props.onClose();
            }}
          >
            {tl('Reset workspace')}
          </button>
        </div>
      </div>
    </>
  );
}

/** This browser's id, to copy — and another's, to take its drawings and layout over. A
 *  signed-in browser has a session instead, and nothing here to copy. */
function OwnerRows() {
  const [other, setOther] = createSignal('');
  const [copied, setCopied] = createSignal(false);
  if (session()) {
    return <p class="note">{tl('This browser is signed in: it opens the account with a session of its own, which signing out ends. There is no id to copy — sign in with Telegram on the other device instead.')}</p>;
  }
  return (
    <>
      <Row label="This browser's id">
        <div class="set-inline">
          <input class="box wide num" readOnly value={ownerId()} onFocus={(e) => e.currentTarget.select()} />
          <button class="btn" onClick={() => void navigator.clipboard?.writeText(ownerId()).then(() => setCopied(true))}>
            {copied() ? tl('Copied') : tl('Copy')}
          </button>
        </div>
      </Row>
      <Row label="Use another id">
        <div class="set-inline">
          <input class="box wide num" value={other()} placeholder={tl('paste the id from your other device')} onInput={(e) => setOther(e.currentTarget.value)} />
          <button
            class="btn"
            disabled={!OWNER_PATTERN.test(other().trim())}
            onClick={() => {
              if (confirm("Switch to that id's drawings and layout? This browser's stay under its own id.")) switchOwner(other().trim());
            }}
          >
            {tl('Use')}
          </button>
        </div>
      </Row>
      <p class="note">
        {tl('Everything is kept on the server under this id, and only this browser sends it. Keep it to yourself — whoever has it can change your things. An account\'s id does not open the account: sign in with Telegram for that.')}
      </p>
    </>
  );
}

const SECTIONS: { id: string; label: string; icon: IconName; short?: string }[] = [
  { id: 'account', label: 'Account', icon: 'user' },
  { id: 'telegram', label: 'Notifications', icon: 'alarm', short: 'Notify' },
  // Signed in with Telegram only: an account to keep the trading accounts with.
  { id: 'trading', label: 'Trading accounts', icon: 'layers', short: 'Trading' },
  { id: 'general', label: 'General', icon: 'settings' },
  { id: 'themes', label: 'Themes', icon: 'droplet' },
  { id: 'layouts', label: 'Layouts', icon: 'layout' },
  { id: 'advanced', label: 'Advanced', icon: 'command' },
];
/** The section open last, for the next time Settings opens. */
const section = settingsSection;
const setSection = setSettingsSection;
/** The trading accounts, loaded with the order system the first time they are opened. */
const TradingSettings = lazy(() => import('../trade/TradingSettings'));
/** Trading accounts are for those signed in with Telegram; a local build, with no bot to sign in through, opens them as is. */
const tradingOpen = () => import.meta.env.DEV || !!session();

export function Settings(props: { onClose(): void }) {
  return (
    <div class="backdrop" onPointerDown={() => props.onClose()}>
      <div
        class="dialog settings"
        tabIndex={-1}
        ref={(el) => queueMicrotask(() => el.focus())}
        onPointerDown={(e) => e.stopPropagation()}
        onKeyDown={(e) => {
          if (e.key !== 'Escape') return;
          e.stopPropagation();
          props.onClose();
        }}
      >
        <header>
          <span class="title caps">{tl('Settings')}</span>
          <span class="spacer" />
          <button class="x" onClick={() => props.onClose()}>
            {tl('esc ✕')}
          </button>
        </header>
        <div class="set">
          <nav class="set-nav">
            <For each={SECTIONS.filter((s) => s.id !== 'trading' || tradingOpen())}>
              {(s) => (
                <button classList={{ on: section() === s.id }} onClick={() => setSection(s.id)}>
                  <Icon name={s.icon} size={14} />
                  <span class="full">{tl(s.label)}</span>
                  <Show when={s.short}>{(short) => <span class="short">{tl(short())}</span>}</Show>
                </button>
              )}
            </For>
          </nav>
          <div class="set-body">
            <Show when={section() === 'account'}>
              <AccountSection />
            </Show>
            <Show when={section() === 'telegram'}>
              <TelegramSection />
              <SoundsSection />
            </Show>
            <Show when={section() === 'trading'}>
              <Show when={tradingOpen()} fallback={<p class="dim">{tl('Sign in (Account, above) to add trading accounts.')}</p>}>
                <TradingSettings />
              </Show>
            </Show>
            <Show when={section() === 'general'}>
              <GeneralSection />
            </Show>
            <Show when={section() === 'themes'}>
              <ThemesSection />
            </Show>
            <Show when={section() === 'layouts'}>
              <LayoutsSection />
            </Show>
            <Show when={section() === 'advanced'}>
              <AdvancedSection onClose={props.onClose} />
            </Show>
          </div>
        </div>
      </div>
    </div>
  );
}
