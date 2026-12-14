/**
 * News & AI Trades. The News tab lists the stories the News Radar graded, each with a score
 * from 0 to 100 (relevance, size and how one-sided the models were), its direction, coins and
 * sources, and the price move after it once it opened a watch. The AI tab shows the AI paper
 * trader: each check both models made, the trades it opened (paper only), and its scorecard
 * next to the other paper-trade sources.
 */
import { createSignal, For, Match, onCleanup, Show, Switch } from 'solid-js';
import { errorText, type AiDecision, type NewsStory, type PaperReportSummary } from '../lib/api';
import { deskApi, summarizeFeedHealth } from '../lib/desk-api';
import { formatHm } from '../lib/timezone';
import type { NewsPanelState } from '../workspace/model';
import { patchPanel } from '../workspace/store';
import { tl } from '../lib/i18n';
import { Segmented, Tabs } from '../components/controls';

const NEWS_EVERY_MS = 30_000;
const AI_EVERY_MS = 60_000;
const STATUS_EVERY_MS = 30_000;

type NewsViewTab = 'news' | 'ai' | 'status' | 'digest';

const age = (ms: number) => {
  const m = Math.max(0, Math.round(ms / 60_000));
  if (m < 60) return `${m}m`;
  const h = Math.round(m / 60);
  return h < 48 ? `${h}h` : `${Math.round(h / 24)}d`;
};
const pct = (v: number | null | undefined, digits = 2) => (v === null || v === undefined ? '–' : `${v > 0 ? '+' : ''}${v.toFixed(digits)}%`);
const prob = (v: number | null | undefined) => (v === null || v === undefined ? '–' : `${Math.round(v * 100)}%`);
/** A return seen from the story's side: positive when the price went the way the news said. */
const withSide = (dir: string | null, v: number | null | undefined) => (v === null || v === undefined ? null : dir === 'bearish' ? -v : v);

export function NewsPanel(props: { panel: NewsPanelState }) {
  const [extraTab, setExtraTab] = createSignal<'status' | 'digest' | null>(null);
  const tab = (): NewsViewTab => extraTab() ?? props.panel.tab;
  const setTab = (t: NewsViewTab) => {
    if (t === 'news' || t === 'ai') {
      setExtraTab(null);
      patchPanel(props.panel.id, { tab: t });
    } else {
      setExtraTab(t);
    }
  };
  return (
    <div class="panelcol nw">
      <div class="toolbar">
        <Tabs
          items={[
            { id: 'news', label: tl('News'), tip: 'Important stories with their score' },
            { id: 'ai', label: tl('AI trades'), tip: 'The AI paper trader: its picks and results. Paper only, no real orders.' },
            { id: 'status', label: tl('Lanes & Eval'), tip: 'News Radar lane health, Polymarket shocks, LLM budget, and graded scorecard' },
            { id: 'digest', label: tl('Digest'), tip: 'Live daily desk report across news, AI, whales, paper trades, and MM' },
          ]}
          value={tab()}
          onChange={setTab}
        />
      </div>
      <Switch fallback={<NewsView panel={props.panel} />}>
        <Match when={tab() === 'news'}>
          <NewsView panel={props.panel} />
        </Match>
        <Match when={tab() === 'ai'}>
          <AiView />
        </Match>
        <Match when={tab() === 'status'}>
          <StatusEvalView />
        </Match>
        <Match when={tab() === 'digest'}>
          <DigestView />
        </Match>
      </Switch>
    </div>
  );
}

function usePoll<T>(load: () => Promise<T>, every: number) {
  const [data, setData] = createSignal<T | null>(null);
  const [error, setError] = createSignal<string | null>(null);
  let alive = true;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const run = async () => {
    if (!document.hidden) {
      try {
        const got = await load();
        if (!alive) return;
        setData(() => got);
        setError(null);
      } catch (e) {
        if (alive) setError(errorText(e));
      }
    }
    if (alive) timer = setTimeout(() => void run(), every);
  };
  void run();
  onCleanup(() => {
    alive = false;
    clearTimeout(timer);
  });
  const again = () => {
    clearTimeout(timer);
    void run();
  };
  return { data, error, again };
}

function NewsView(props: { panel: NewsPanelState }) {
  const min = () => props.panel.minScore;
  const { data, error, again } = usePoll(() => deskApi.newsStories(min()), NEWS_EVERY_MS);
  const setMin = (v: number) => {
    patchPanel(props.panel.id, { minScore: v });
    queueMicrotask(again);
  };
  const [now, setNow] = createSignal(Date.now());
  const tick = setInterval(() => setNow(Date.now()), 30_000);
  onCleanup(() => clearInterval(tick));

  const tip = (s: NewsStory) =>
    [
      s.headline,
      `Score ${s.score ?? '–'}: relevance ${prob(s.relevanceP)}, impact ${s.magnitude?.toFixed(1) ?? '–'}/5, bull ${prob(s.bullP)} / bear ${prob(s.bearP)}${s.modelsAgreed === false ? ', models disagree' : ''}`,
      `Sources: ${s.sources.join(', ')}`,
      s.category && `Category: ${s.category}${s.novelty ? `, ${s.novelty}` : ''}`,
    ]
      .filter(Boolean)
      .join(' | ');

  return (
    <>
      <div class="toolbar">
        <Segmented
          items={[
            { id: 0, label: tl('All'), tip: 'Every graded story' },
            { id: 20, label: '20+', tip: 'Worth a look: score 20 or more' },
            { id: 40, label: '40+', tip: 'Important: score 40 or more' },
            { id: 60, label: '60+', tip: 'Very important: score 60 or more' },
          ]}
          value={min()}
          onChange={setMin}
        />
        <span class="spacer" />
        <span class="nw-note">{tl('Last 24h')}</span>
      </div>
      <div class="nw-list">
        <Show
          when={data()}
          fallback={<div class="empty" classList={{ warn: !!error() }}>{error() ? `${tl('News not loaded:')} ${error()}` : tl('Reading the news')}</div>}
        >
          {(d) => (
            <>
              <For each={d().stories}>
                {(s) => {
                  const ret = () => s.event?.ret1hPct ?? s.event?.ret15mPct ?? null;
                  const good = () => withSide(s.direction, ret());
                  return (
                    <div class="nw-row" classList={{ bull: s.direction === 'bullish', bear: s.direction === 'bearish' }} data-tip={tip(s)}>
                      <span class="nw-score num" classList={{ hi: (s.score ?? 0) >= 60, mid: (s.score ?? 0) >= 40 && (s.score ?? 0) < 60 }}>
                        {s.score ?? '–'}
                      </span>
                      <span class="nw-main">
                        <span class="nw-head">
                          <i class="nw-dir">{s.direction === 'bullish' ? '▲' : s.direction === 'bearish' ? '▼' : '•'}</i>
                          <Show when={s.url} fallback={s.headline}>
                            {(u) => (
                              <a href={u()} target="_blank" rel="noopener noreferrer">
                                {s.headline}
                              </a>
                            )}
                          </Show>
                        </span>
                        <span class="nw-sub">
                          <b>{s.coins.join(' ')}</b>
                          <span>{age(now() - (s.publishedAt ?? s.firstSeenAt))}</span>
                          <span>
                            {s.sourceCount} {tl(s.sourceCount === 1 ? 'source' : 'sources')}
                          </span>
                          <Show when={s.state === 'watch' || s.state === 'confirmed'}>
                            <span class="nw-tag" classList={{ ok: s.state === 'confirmed' }}>
                              {tl(s.state === 'confirmed' ? 'price confirmed' : 'watching price')}
                            </span>
                          </Show>
                          <Show when={s.modelsAgreed === false}>
                            <span class="nw-tag">{tl('models disagree')}</span>
                          </Show>
                        </span>
                      </span>
                      <span class="nw-ret num" classList={{ up: (good() ?? 0) > 0, down: (good() ?? 0) < 0 }} data-tip="Price move after the story: 1h (or 15m while 1h is not in yet). Green when it went the way the news said.">
                        <Show when={s.event}>{pct(ret())}</Show>
                      </span>
                    </div>
                  );
                }}
              </For>
              <Show when={d().stories.length === 0}>
                <div class="empty">{tl('No story at this score in the last 24h.')}</div>
              </Show>
            </>
          )}
        </Show>
      </div>
    </>
  );
}

const SOURCE_LABEL: Record<string, string> = {
  ai: 'AI trader',
  gate_alert: 'Whale gate',
  consensus_shadow: 'Whale consensus',
  news_only: 'News only (4h)',
  news: 'News + tape (2h)',
};

const fmtUsd0 = (v: number) => `$${Math.round(v).toLocaleString()}`;

function ReportCard(props: { name: string; r: PaperReportSummary; main?: boolean }) {
  const start = () => props.r.startingBalanceUsd ?? 10_000;
  const end = () => props.r.endingBalanceUsd ?? start();
  const ret = () => props.r.returnPct ?? 0;
  const pnl = () => props.r.pnlUsd ?? 0;
  return (
    <div class="nw-card" classList={{ main: props.main }}>
      <b>{tl(SOURCE_LABEL[props.name] ?? props.name)}</b>
      <span class="num" data-tip="Closed trades (open trades)">
        {props.r.closedCount} ({props.r.openCount})
      </span>
      <span class="num" data-tip="Win rate">
        {props.r.winRate === null ? '–' : `${Math.round(props.r.winRate * 100)}%`}
      </span>
      <span class="num" classList={{ up: props.r.totalR > 0, down: props.r.totalR < 0 }} data-tip="Total net result in R (after VIP-0 fees & slippage)">
        {props.r.totalR >= 0 ? '+' : ''}
        {props.r.totalR.toFixed(1)}R
      </span>
      <Show when={props.r.endingBalanceUsd != null}>
        <span
          class="num nw-dim"
          style={{ 'grid-column': '1 / -1' }}
          data-tip={`Simulated ${fmtUsd0(start())} start @ ${(props.r.riskPerRPct ?? 0.4).toFixed(2)}%/R · PnL ${pnl() >= 0 ? '+' : ''}$${pnl().toFixed(2)}`}
        >
          {fmtUsd0(start())} → <span classList={{ up: pnl() > 0, down: pnl() < 0 }}>{fmtUsd0(end())}</span> ({ret() >= 0 ? '+' : ''}{ret().toFixed(1)}%)
        </span>
      </Show>
    </div>
  );
}

function AiView() {
  const { data, error } = usePoll(() => deskApi.aiTrader(168), AI_EVERY_MS);
  const [sheet, setSheet] = createSignal<string | null>(null);
  const [sheetCoin, setSheetCoin] = createSignal('');
  const showSheet = async (coin: string) => {
    if (sheetCoin() === coin && sheet()) {
      setSheet(null);
      setSheetCoin('');
      return;
    }
    setSheetCoin(coin);
    setSheet(tl('Reading…'));
    try {
      setSheet((await deskApi.aiSheet(coin)).sheet);
    } catch (e) {
      setSheet(errorText(e));
    }
  };
  const leanText = (p: AiDecision['jev']) =>
    p?.lean ? ` (leans ${p.lean} ${p.leanLongP != null ? `${prob(p.leanLongP)} up` : prob(p.leanEdge)})` : '';
  const pickText = (d: AiDecision) => `Jev: ${d.jev?.choice ?? 'no answer'}${leanText(d.jev)} · OpenAI: ${d.openai?.choice ?? 'no answer'}${leanText(d.openai)}`;
  const arrow = (p: AiDecision['jev']) => (p?.lean === 'long' ? '▲' : p?.lean === 'short' ? '▼' : '·');

  return (
    <div class="nw-list">
      <Show when={data()} fallback={<div class="empty" classList={{ warn: !!error() }}>{error() ? `${tl('AI trader not loaded:')} ${error()}` : tl('Reading')}</div>}>
        {(d) => (
          <>
            <div class="nw-status">
              <span class="nw-tag" classList={{ ok: d().status.mode === 'paper' }}>
                {d().status.mode === 'off' ? tl('AI trader is off') : d().status.mode === 'paper' ? tl('Paper trading (no real orders)') : tl('Shadow: picks only, no trades')}
              </span>
              <span>
                {d().status.coins.join(' ')} · {tl('needs')} {Math.round(d().status.minP * 100)}% · {tl('every')} {d().status.everyMin}m
              </span>
              <Show when={!d().status.configured}>
                <span class="nw-tag warn">{tl('Decision models not set up')}</span>
              </Show>
            </div>
            <div class="nw-sect">{tl('Scorecard, last 7 days')}</div>
            <div class="nw-cards">
              <Show when={d().reports.ai} fallback={<div class="nw-card main"><b>{tl('AI trader')}</b><span>{tl('No trades yet')}</span></div>}>
                {(r) => <ReportCard name="ai" r={r()} main />}
              </Show>
              <For each={Object.entries(d().reports).filter(([k]) => k !== 'ai')}>{([k, r]) => <ReportCard name={k} r={r} />}</For>
            </div>
            <div class="nw-picks">
              <For each={['long', 'short', 'skip'] as const}>
                {(a) => (
                  <Show when={d().picks[a]}>
                    {(p) => (
                      <span data-tip="Checks with this answer; average price move 4h later, seen from the side picked (skips show none)">
                        <b>{tl(a)}</b> {p().count}
                        <Show when={p().avgSignedRet4hPct !== null}>
                          {' '}
                          · {pct(p().avgSignedRet4hPct)} · {tl('hit')} {prob(p().hitRate4h)}
                        </Show>
                      </span>
                    )}
                  </Show>
                )}
              </For>
            </div>

            <Show when={d().leans}>
              {(l) => (
                <>
                  <div class="nw-sect" data-tip={`Even on a skip, each model gives long and short odds. The bigger one is its lean. We grade the lean as if it were a trade. Strong = gap of ${Math.round(l().strongEdge * 100)} points or more.`}>
                    {tl('Leans (graded even on skips)')}
                  </div>
                  <div class="nw-leans">
                    <span class="nw-dim" />
                    <span class="nw-dim">{tl('leans')}</span>
                    <span class="nw-dim">1h {tl('hit')}</span>
                    <span class="nw-dim">4h {tl('hit')}</span>
                    <span class="nw-dim">4h {tl('avg')}</span>
                    <span class="nw-dim">{tl('strong')} 4h</span>
                    <For each={[['jev', 'Jev'], ['openai', 'OpenAI'], ['both', tl('Both same side')]] as const}>
                      {([k, name]) => {
                        const m = () => l().models[k];
                        return (
                          <>
                            <b>{name}</b>
                            <span class="num">{m()?.all.count ?? 0}</span>
                            <span class="num" data-tip={`${m()?.all.graded1h ?? 0} graded`}>{prob(m()?.all.hitRate1h)}</span>
                            <span class="num" data-tip={`${m()?.all.graded4h ?? 0} graded`}>{prob(m()?.all.hitRate4h)}</span>
                            <span class="num" classList={{ up: (m()?.all.avgRet4hPct ?? 0) > 0, down: (m()?.all.avgRet4hPct ?? 0) < 0 }}>{pct(m()?.all.avgRet4hPct)}</span>
                            <span class="num" data-tip={`${m()?.strong.count ?? 0} strong leans, ${m()?.strong.graded4h ?? 0} graded`}>
                              {prob(m()?.strong.hitRate4h)} <span class="nw-dim">({m()?.strong.count ?? 0})</span>
                            </span>
                          </>
                        );
                      }}
                    </For>
                  </div>
                </>
              )}
            </Show>

            <Show when={d().open.length > 0}>
              <div class="nw-sect">{tl('Open AI trades')}</div>
              <For each={d().open}>
                {(t) => (
                  <div class="nw-trade">
                    <b classList={{ up: t.side === 'long', down: t.side === 'short' }}>{t.side.toUpperCase()}</b> {t.coin} <span class="num">@ {t.entryPrice}</span>
                    <span class="nw-dim num">
                      stop {t.stopPrice} · 2R {t.target2r} · {formatHm(t.openedAt)}
                    </span>
                  </div>
                )}
              </For>
            </Show>

            <div class="nw-sect">
              {tl('What the AI reads')}
              <For each={d().status.coins}>
                {(c) => (
                  <button class="tb nw-sheetbtn" classList={{ on: sheetCoin() === c }} onClick={() => void showSheet(c)}>
                    {c}
                  </button>
                )}
              </For>
            </div>
            <Show when={sheet()}>{(s) => <pre class="nw-sheet">{s()}</pre>}</Show>

            <div class="nw-sect">{tl('Last checks')}</div>
            <For each={d().decisions}>
              {(x) => (
                <div class="nw-dec" classList={{ trade: x.paperTradeId !== null }} data-tip={`${pickText(x)} | ${x.why}`}>
                  <span class="num nw-dim">{formatHm(x.at)}</span>
                  <b>{x.coin}</b>
                  <span class="nw-act" classList={{ up: x.action === 'long', down: x.action === 'short' }}>
                    {x.action.toUpperCase()}
                    <Show when={x.actionP !== null}> {prob(x.actionP)}</Show>
                  </span>
                  <span class="nw-dim nw-lean" data-tip="Lean of Jev / OpenAI: the side each tilted to">
                    J{arrow(x.jev)} O{arrow(x.openai)}
                  </span>
                  <span class="nw-dim nw-why">
                    {x.trigger.replace('_', ' ')} · {x.why}
                  </span>
                  <span class="num nw-ret" data-tip="Price move 4h after the check">
                    {pct(x.ret4hPct)}
                  </span>
                </div>
              )}
            </For>
            <Show when={d().decisions.length === 0}>
              <div class="empty">{tl('No checks yet. The first runs about a minute after start, then every hour and on big news or whale alerts.')}</div>
            </Show>
          </>
        )}
      </Show>
    </div>
  );
}

function StatusEvalView() {
  const { data, error, again } = usePoll(
    async () => {
      const [status, evalData, events] = await Promise.all([
        deskApi.newsStatus(),
        deskApi.newsEval(168),
        deskApi.newsEvents(72),
      ]);
      return { status, evalData, events: events.events };
    },
    STATUS_EVERY_MS,
  );

  return (
    <div class="nw-list">
      <Show
        when={data()}
        fallback={<div class="empty" classList={{ warn: !!error() }}>{error() ? `${tl('News status not loaded:')} ${error()}` : tl('Reading')}</div>}
      >
        {(bundle) => {
          const st = () => bundle().status;
          const ev = () => bundle().evalData;
          const feedHealth = () => summarizeFeedHealth(st().fastLane?.status?.feeds ?? []);
          const cats = () => Object.entries(ev().byCategory ?? {}).sort((a, b) => (b[1].count ?? 0) - (a[1].count ?? 0));
          return (
            <>
              <div class="nw-status">
                <span class="nw-tag" classList={{ ok: st().mode !== 'off' }}>
                  {tl('Mode')}: {st().mode}
                </span>
                <span class="num">
                  LLM {st().llm.usedThisHour}/{st().llm.maxPerHour}/h
                </span>
                <span class="num">
                  RSS {feedHealth().ok}/{st().fastLane?.status?.feeds?.length ?? 0}
                </span>
                <span class="num">
                  PM {st().polymarket?.enabled ? `${st().polymarket?.trackedMarkets ?? 0} mkts` : 'off'}
                </span>
                <button class="tb nw-sheetbtn" style={{ 'margin-left': 'auto' }} onClick={() => again()}>
                  {tl('Refresh')}
                </button>
              </div>

              <Show when={feedHealth().failing.length > 0}>
                <div class="nw-sect">{tl('Failing feeds')}</div>
                <For each={feedHealth().failing}>
                  {(f) => (
                    <div class="nw-trade">
                      <b>{f.name}</b> <span class="nw-dim">{f.error}</span>
                    </div>
                  )}
                </For>
              </Show>

              <div class="nw-sect">{tl('News Radar scorecard (7d)')}</div>
              <div class="nw-cards">
                <div class="nw-card main">
                  <b>{tl('Confirmed')}</b>
                  <span class="num">{ev().confirmed?.count ?? 0}</span>
                  <span class="num">1h {prob(ev().confirmed?.hitRate1h)}</span>
                  <span class="num" classList={{ up: (ev().confirmed?.avgDirRet1hPct ?? 0) > 0, down: (ev().confirmed?.avgDirRet1hPct ?? 0) < 0 }}>
                    {pct(ev().confirmed?.avgDirRet1hPct)}
                  </span>
                </div>
                <Show when={ev().expired}>
                  {(ex) => (
                    <div class="nw-card">
                      <b>{tl('Unconfirmed')}</b>
                      <span class="num">{ex().count}</span>
                      <span class="num">1h {prob(ex().hitRate1h)}</span>
                      <span class="num" classList={{ up: (ex().avgDirRet1hPct ?? 0) > 0, down: (ex().avgDirRet1hPct ?? 0) < 0 }}>
                        {pct(ex().avgDirRet1hPct)}
                      </span>
                    </div>
                  )}
                </Show>
              </div>

              <Show when={cats().length > 0}>
                <div class="nw-sect">{tl('By category (7d)')}</div>
                <div class="nw-leans">
                  <span class="nw-dim">{tl('Category')}</span>
                  <span class="nw-dim">n</span>
                  <span class="nw-dim">1h {tl('hit')}</span>
                  <span class="nw-dim">1h {tl('avg')}</span>
                  <span class="nw-dim">4h {tl('hit')}</span>
                  <span class="nw-dim">4h {tl('avg')}</span>
                  <For each={cats()}>
                    {([name, b]) => (
                      <>
                        <b>{name}</b>
                        <span class="num">{b.count}</span>
                        <span class="num">{prob(b.hitRate1h)}</span>
                        <span class="num" classList={{ up: (b.avgDirRet1hPct ?? 0) > 0, down: (b.avgDirRet1hPct ?? 0) < 0 }}>
                          {pct(b.avgDirRet1hPct)}
                        </span>
                        <span class="num">{prob(b.hitRate4h)}</span>
                        <span class="num" classList={{ up: (b.avgDirRet4hPct ?? 0) > 0, down: (b.avgDirRet4hPct ?? 0) < 0 }}>
                          {pct(b.avgDirRet4hPct)}
                        </span>
                      </>
                    )}
                  </For>
                </div>
              </Show>

              <Show when={bundle().events.length > 0}>
                <div class="nw-sect">{tl('Recent watched & confirmed events (72h)')}</div>
                <For each={bundle().events.slice(0, 15)}>
                  {(e) => (
                    <div class="nw-trade">
                      <b classList={{ up: e.direction === 'bullish', down: e.direction === 'bearish' }}>
                        {e.coin} {e.direction === 'bullish' ? '▲' : '▼'}
                      </b>{' '}
                      <span class="nw-tag" classList={{ ok: e.tapeConfirmed }}>
                        {e.category} · {e.tapeConfirmed ? 'confirmed' : e.state}
                      </span>{' '}
                      <span class="nw-dim num">
                        1h {pct(withSide(e.direction, e.ret1hPct))} · 4h {pct(withSide(e.direction, e.ret4hPct))}
                      </span>
                      <div class="nw-dim">{e.headline}</div>
                    </div>
                  )}
                </For>
              </Show>
            </>
          );
        }}
      </Show>
    </div>
  );
}

function DigestView() {
  const { data, error, again } = usePoll(() => deskApi.dailyReport(), 5 * 60_000);
  return (
    <div class="nw-list">
      <div class="nw-status">
        <span class="nw-tag ok">{tl('Daily desk digest')}</span>
        <button class="tb nw-sheetbtn" style={{ 'margin-left': 'auto' }} onClick={() => again()}>
          {tl('Refresh')}
        </button>
      </div>
      <Show
        when={data()}
        fallback={<div class="empty" classList={{ warn: !!error() }}>{error() ? `${tl('Digest not loaded:')} ${error()}` : tl('Reading')}</div>}
      >
        {(d) => <pre class="nw-sheet">{d().text}</pre>}
      </Show>
    </div>
  );
}
