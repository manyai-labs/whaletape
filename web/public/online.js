// The owner's status page: reads /api/admin/status with the admin key every
// fifteen seconds while shown. The key stays in this tab (sessionStorage) and
// goes only in the Authorization header. Everything is written as text.
'use strict';
(() => {
  const STORE = 'tradoor-admin-key';
  const EVERY_MS = 15_000;
  const $ = (id) => document.getElementById(id);
  /** Its text, and its colour: ok, bad, warn or none. */
  const set = (id, text, tone) => {
    const el = $(id);
    el.textContent = text;
    el.classList.remove('ok', 'bad', 'warn');
    if (tone) el.classList.add(tone);
  };
  const stored = () => {
    try {
      return sessionStorage.getItem(STORE) ?? '';
    } catch {
      return '';
    }
  };
  let key = stored();
  let timer = 0;

  const remember = (value) => {
    key = value;
    try {
      if (value) sessionStorage.setItem(STORE, value);
      else sessionStorage.removeItem(STORE);
    } catch {
      /* a private window: kept for this page alone */
    }
  };
  const n = (v) => (typeof v === 'number' ? v.toLocaleString('en-US') : '–');
  const clock = (ms) => new Date(ms).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' });
  const span = (secs) => {
    const d = Math.floor(secs / 86400), h = Math.floor((secs % 86400) / 3600), m = Math.floor((secs % 3600) / 60);
    return d > 0 ? `${d}d ${h}h` : h > 0 ? `${h}h ${m}m` : `${m}m`;
  };
  const pool = (p) => (p ? `${p.inUse} / ${p.max} in use${p.waiting ? ` · ${p.waiting} waiting` : ''}` : '–');

  function locked(note, bad) {
    clearTimeout(timer);
    $('gate').hidden = false;
    $('view').hidden = true;
    $('lock').hidden = true;
    set('gate-note', note, bad ? 'bad' : '');
    $('key').focus();
  }

  function show(s) {
    document.body.classList.remove('stale');
    $('gate').hidden = true;
    $('view').hidden = false;
    $('lock').hidden = false;
    const u = s.users ?? {};
    set('online', n(u.online));
    set('online-of', `${n(u.signedIn)} signed in`);
    set('recent', n(u.last15m));
    set('today', n(u.today));
    set('peak', typeof u.peakToday === 'number' ? `${n(u.peakToday)} at ${clock(u.peakAt)}` : '–');
    const t = s.telegram ?? {};
    set('bot', t.bot ? '● bot on' : '● no bot set up', t.bot ? 'ok' : 'warn');
    set('accounts', n(t.accounts));
    set('new-today', n(t.newToday));
    set('seen', n(t.seen24h));
    set('chats', n(t.alertChats));
    set('alerts-active', n(t.activeAlerts));
    set('alerts-sent', typeof t.alertsSent === 'number' ? `${n(t.alertsSent)} · ${n(t.alertsSentToday)}` : '–');
    const d = s.discord ?? {};
    set('dc-bot', d.bot ? '● bot on' : '● no bot set up', d.bot ? 'ok' : 'warn');
    set('dc-accounts', typeof d.accounts === 'number' ? `${n(d.accounts)} · ${n(d.browsers)}` : '–');
    set('dc-signins', n(d.signIns));
    set('dc-on', n(d.on));
    set('dc-new', n(d.newToday));
    set('dc-sent', typeof d.sent === 'number' ? `${n(d.sent)} · ${n(d.sentToday)}` : '–');
    set('dc-failed', n(d.failedToday), d.failedToday ? 'warn' : '');
    const w = s.push ?? {};
    set('wp-state', w.running ? '● running' : '● not running', w.running ? 'ok' : 'warn');
    set('wp-devices', typeof w.devices === 'number' ? `${n(w.devices)} · ${n(w.browsers)}` : '–');
    set('wp-kinds', typeof w.devices === 'number' ? `${n(w.apple)} · ${n(w.android)} · ${n(w.desktop)}` : '–');
    set('wp-on', n(w.on));
    set('wp-new', n(w.newToday));
    set('wp-sent', typeof w.sent === 'number' ? `${n(w.sent)} · ${n(w.sentToday)}` : '–');
    set('wp-failed', typeof w.failedToday === 'number' ? `${n(w.failedToday)} · ${n(w.expiredToday)}` : '–', w.failedToday ? 'warn' : '');
    const v = s.server ?? {};
    const db = v.db ?? {};
    set('state', db.ok ? '● ok' : '● database not answering', db.ok ? 'ok' : 'bad');
    set('up', `${v.version ?? '?'} · ${span(v.upSecs ?? 0)}`);
    set('db', db.ok ? `${db.ms} ms` : 'no answer', db.ok ? (db.ms > 200 ? 'warn' : '') : 'bad');
    set('requests', pool(v.requests), v.requests?.waiting ? 'warn' : '');
    set('work', pool(v.work), v.work?.waiting ? 'warn' : '');
    set('memory', typeof v.memoryMb === 'number' ? `${v.memoryMb} MB` : '–');
    set('load', Array.isArray(v.load) ? v.load.map((x) => x.toFixed(2)).join('  ') : '–');
    set('when', `updated ${new Date().toLocaleTimeString('en-GB')}`);
    const fx = s.scripts ?? {};
    set('fx-total', n(fx.total));
    set('fx-authors', n(fx.authors));
    set('fx-public', n(fx.public));
    set('fx-new', n(fx.newToday));
    set('fx-removed', n(fx.removed), fx.removed ? 'warn' : '');
    const dk = s.desk ?? {};
    const llms = Array.isArray(dk.llm) ? dk.llm.filter((p) => p.configured) : [];
    const cooled = llms.filter((p) => p.cooldownUntil);
    set('dk-llm', llms.length ? `${llms.length - cooled.length}/${llms.length} ok${cooled.length ? ` (${cooled.map((p) => p.id).join(',')} cooled)` : ''}` : 'none', cooled.length ? 'warn' : llms.length ? 'ok' : '');
    const dec = dk.decisions ?? {};
    set('dk-dec', dec.mode ? `${dec.mode}${dec.configured ? '' : ' (no keys)'}` : '–', dec.configured ? 'ok' : 'warn');
    const nw = dk.news ?? {};
    const failFeeds = Array.isArray(nw.feedsFailing) ? nw.feedsFailing : [];
    set('dk-news', nw.mode ? `${nw.mode} · ${n(nw.llmUsedHour)}/${n(nw.llmMaxHour)} LLM/h` : '–', nw.mode && nw.mode !== 'off' ? 'ok' : '');
    set('dk-lanes', typeof nw.feedsTotal === 'number' ? `RSS ${nw.feedsTotal - failFeeds.length}/${nw.feedsTotal} · PM ${nw.pmEnabled ? n(nw.pmMarkets) : 'off'}` : '–', failFeeds.length ? 'warn' : '');
    const ai = dk.aiTrader ?? {};
    set('dk-ai', ai.mode ? `${ai.mode}${ai.liveBudget ? '' : ' (shadow)'} · ${n(ai.checks)} chks` : '–', ai.failures ? 'warn' : '');
    const mm = dk.marketMaker ?? {};
    const mmStrats = Array.isArray(mm.strategies) ? mm.strategies : [];
    const mmBad = mmStrats.filter((x) => x.riskState && x.riskState !== 'normal');
    set('dk-mm', mm.on ? `paper (${mm.refreshMs ?? '?'}ms) · ${mmStrats.map((x) => `${x.strategy}:${x.fills}`).join(' ')}` : 'off', mmBad.length ? 'warn' : mm.on ? 'ok' : '');
    const liqBad = Array.isArray(dk.liqRetrying) ? dk.liqRetrying : [];
    const issues = [];
    if (cooled.length) issues.push(`LLM cooldown: ${cooled.map((p) => `${p.id} (${p.cooldownReason ?? 'billing'})`).join('; ')}`);
    if (failFeeds.length) issues.push(`Failing RSS: ${failFeeds.join(', ')}`);
    if (mmBad.length) issues.push(`MM risk: ${mmBad.map((x) => `${x.strategy}=${x.riskState}`).join(', ')}`);
    if (liqBad.length) issues.push(`Liq WS retrying: ${liqBad.join(', ')}`);
    set('dk-state', issues.length ? `● ${issues.length} warning${issues.length === 1 ? '' : 's'}` : '● healthy', issues.length ? 'warn' : 'ok');
    set('dk-note', issues.join(' · '), issues.length ? 'warn' : '');
    graph(u.history ?? [], u.sampleMs ?? 300_000, s.now ?? Date.now());
    days(s.notifyDays);
    if (!announced) void announcement();
  }

  // ---- the graph: the most on screen at once in each five minutes, the last day.
  const SVG = 'http://www.w3.org/2000/svg';
  const svg = (tag, attrs) => {
    const e = document.createElementNS(SVG, tag);
    for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, String(v));
    return e;
  };
  let points = [];
  function graph(history, step, now) {
    const box = $('graph');
    const W = 700, H = 150, top = 8, bottom = 18, left = 30;
    const from = now - 86_400_000;
    points = history.filter((p) => p[0] >= from - step);
    const most = Math.max(4, ...points.map((p) => p[1]));
    // A round top for the scale: 4, 5, 10, 20, 25, 50…
    const nice = [1, 2, 2.5, 5, 10].map((m) => m * 10 ** Math.floor(Math.log10(most))).find((v) => v >= most) ?? most;
    const x = (at) => left + ((at - from) / 86_400_000) * (W - left);
    const y = (v) => top + (1 - v / nice) * (H - top - bottom);
    const parts = [];
    for (let i = 0; i <= 4; i++) {
      const v = (nice * i) / 4;
      parts.push(svg('line', { class: 'grid', x1: left, x2: W, y1: y(v), y2: y(v) }));
      const t = svg('text', { x: left - 6, y: y(v) + 3, 'text-anchor': 'end' });
      t.textContent = Number.isInteger(v) ? String(v) : v.toFixed(1);
      parts.push(t);
    }
    // An hour mark every six hours, on the hour.
    const hour = 3_600_000;
    for (let at = Math.ceil(from / (6 * hour)) * 6 * hour; at <= now; at += 6 * hour) {
      parts.push(svg('line', { class: 'grid', x1: x(at), x2: x(at), y1: top, y2: H - bottom }));
      const t = svg('text', { x: x(at), y: H - 4, 'text-anchor': 'middle' });
      t.textContent = clock(at);
      parts.push(t);
    }
    if (points.length) {
      // Gaps of more than a sample (a restart) are left as gaps.
      let d = '';
      let area = '';
      let run = [];
      const flush = () => {
        if (!run.length) return;
        d += run.map((p, i) => `${i ? 'L' : 'M'}${x(Math.max(p[0], from)).toFixed(1)},${y(p[1]).toFixed(1)}`).join('');
        area += `M${x(Math.max(run[0][0], from)).toFixed(1)},${y(0)}` + run.map((p) => `L${x(Math.max(p[0], from)).toFixed(1)},${y(p[1]).toFixed(1)}`).join('') + `L${x(Math.max(run[run.length - 1][0], from)).toFixed(1)},${y(0)}Z`;
        run = [];
      };
      for (const p of points) {
        if (run.length && p[0] - run[run.length - 1][0] > step * 1.5) flush();
        run.push(p);
      }
      flush();
      parts.push(svg('path', { class: 'area', d: area }), svg('path', { class: 'line', d, 'vector-effect': 'non-scaling-stroke' }));
      const last = points[points.length - 1];
      parts.push(svg('circle', { class: 'dot', cx: x(last[0]), cy: y(last[1]), r: 2.5 }));
    } else {
      const t = svg('text', { x: (W + left) / 2, y: H / 2, 'text-anchor': 'middle' });
      t.textContent = 'No samples yet: one is kept every five minutes.';
      parts.push(t);
    }
    box.replaceChildren(...parts);
  }
  $('graph').addEventListener('mousemove', (e) => {
    if (!points.length) return;
    const r = $('graph').getBoundingClientRect();
    const frac = (e.clientX - r.left) / r.width;
    const left = 30 / 700;
    const at = Date.now() - 86_400_000 + ((frac - left) / (1 - left)) * 86_400_000;
    const near = points.reduce((a, p) => (Math.abs(p[0] - at) < Math.abs(a[0] - at) ? p : a));
    set('graph-tip', `${clock(near[0])}: ${n(near[1])} on screen at most`);
  });
  $('graph').addEventListener('mouseleave', () => set('graph-tip', 'The most on screen at once in each five minutes, the last 24 hours.'));

  // ---- alert messages a day, per channel.
  function days(rows) {
    const body = $('nd-rows');
    if (!Array.isArray(rows)) return body.replaceChildren(tr([['Not read.', 'zero', 4]]));
    if (!rows.length) return body.replaceChildren(tr([['None sent this week.', 'zero', 4]]));
    const label = (ms) => new Date(ms).toLocaleDateString('en-GB', { weekday: 'short', day: '2-digit', month: 'short', timeZone: 'UTC' });
    const by = new Map();
    for (const r of rows) {
      if (!by.has(r.day)) by.set(r.day, {});
      by.get(r.day)[r.channel] = r;
    }
    // Sent plain, refused and expired in yellow when there are any, nothing dim.
    const of = (r, keys) => {
      const vs = keys.map((k) => r?.[k] ?? 0);
      const parts = vs.flatMap((v, i) => [...(i ? [el('span', 'zero', ' · ')] : []), el('span', !v ? 'zero' : i ? 'warn' : '', n(v))]);
      return [parts];
    };
    body.replaceChildren(...[...by].sort((a, b) => b[0] - a[0]).map(([day, c]) => tr([[label(day)], of(c.telegram, ['sent']), of(c.discord, ['sent', 'failed']), of(c.push, ['sent', 'failed', 'expired'])])));
  }
  function tr(cells) {
    const row = document.createElement('tr');
    for (const [text, cls, span] of cells) {
      const td = el('td', cls || '', Array.isArray(text) ? undefined : text);
      if (Array.isArray(text)) td.append(...text);
      if (span) td.colSpan = span;
      row.append(td);
    }
    return row;
  }

  // ---- Frost Script moderation: private or public, the last changed first.
  let showing = 'all';
  let kind = 'private';
  let scriptsRead = 0;
  let scriptsAsked = 0;
  const admin = (path, init = {}) => fetch(path, { ...init, cache: 'no-store', headers: { authorization: `Bearer ${key}`, ...(init.body ? { 'content-type': 'application/json' } : {}) } });
  const el = (tag, cls, text) => {
    const e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text !== undefined) e.textContent = text;
    return e;
  };
  const when = (ms) => new Date(ms).toLocaleString('en-GB', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' });

  async function scripts() {
    scriptsRead = Date.now();
    // Switched again before this answers: only the last asked is shown.
    const asked = ++scriptsAsked;
    const list = $('fx-list');
    const q = `?public=${kind === 'public'}&removed=${showing === 'removed'}`;
    let res;
    try {
      res = await admin(`/api/admin/scripts${q}`);
    } catch {
      res = null;
    }
    if (asked !== scriptsAsked) return;
    if (!res?.ok) {
      list.replaceChildren(el('div', 'empty', res ? `The server answered ${res.status}.` : 'No answer from the server.'));
      return;
    }
    const { scripts: rows } = await res.json();
    if (asked !== scriptsAsked) return;
    const which = `${showing === 'removed' ? 'removed ' : ''}${kind} scripts`;
    // The server gives the newest 300 at most.
    set('fx-summary', rows.length ? `${n(rows.length)} ${which}${rows.length >= 300 ? ', the newest 300' : ''}` : `No ${which}`);
    if (!rows.length) {
      list.replaceChildren(el('div', 'empty', `No ${which}.`));
      return;
    }
    list.replaceChildren(...rows.map(row));
    find();
  }

  /** Only the rows whose name or author holds what is typed. */
  function find() {
    const q = $('fx-find').value.trim().toLowerCase();
    let shown = 0;
    for (const box of $('fx-list').querySelectorAll('.script')) {
      box.hidden = q !== '' && !box.dataset.find.includes(q);
      if (!box.hidden) shown += 1;
    }
    const none = $('fx-list').querySelector('.none');
    if (q && shown === 0 && !none) $('fx-list').append(el('div', 'empty none', 'Nothing matches.'));
    else if ((!q || shown > 0) && none) none.remove();
  }

  function row(s) {
    const box = el('div', 'script');
    box.dataset.find = `${s.name} ${s.author} ${s.authorId} ${s.username ?? ''} ${s.about ?? ''}`.toLowerCase();
    const head = el('div', 'head');
    head.append(el('span', 'name', s.name), el('span', s.public ? 'pub' : 'meta', s.public ? `public as @${s.username ?? '?'}` : 'private'), el('span', 'meta', `by ${s.author} · ${s.authorId} · ${when(s.updated)} · ${(s.size / 1024).toFixed(1)} kB${s.checks ? ' · no mistakes' : ''}`));
    if (!s.checks) head.append(el('span', 'mistake', 'has a mistake'));
    if (s.removed) head.append(el('span', 'gone', `removed${s.why ? `: ${s.why}` : ''}`));
    if (s.public) {
      const shown = el('a', 'meta', 'on the showcase ↗');
      shown.href = `/community.html#${encodeURIComponent(s.id)}`;
      shown.target = '_blank';
      shown.rel = 'noopener';
      head.append(shown);
    }
    const acts = el('span', 'acts');
    const view = el('button', '', 'Source');
    let pre = null;
    view.onclick = async () => {
      if (pre) {
        pre.remove();
        pre = null;
        return;
      }
      const r = await admin(`/api/admin/scripts/${encodeURIComponent(s.id)}`).catch(() => null);
      pre = el('pre', '', r?.ok ? (await r.json()).source : 'Not read.');
      box.append(pre);
    };
    acts.append(view);
    const act = async (action, why) => {
      const r = await admin(`/api/admin/scripts/${encodeURIComponent(s.id)}`, { method: 'POST', body: JSON.stringify({ action, why }) }).catch(() => null);
      if (!r?.ok) alert(`Not done: the server answered ${r ? r.status : 'nothing'}.`);
      void scripts();
      void read();
    };
    if (s.removed) {
      const back = el('button', '', 'Restore');
      back.onclick = () => act('restore');
      acts.append(back);
    } else {
      const off = el('button', 'danger', 'Remove');
      off.title = 'Hidden and run for no one, kept: its author sees why, and Restore brings it back';
      off.onclick = () => {
        const why = prompt(`Remove "${s.name}"? It is kept, and runs for no one. Why, for its author:`, '');
        if (why !== null) void act('remove', why);
      };
      acts.append(off);
    }
    const del = el('button', 'danger', 'Delete');
    del.title = 'Gone for good, for its author too: cannot be undone';
    del.onclick = () => {
      if (confirm(`Delete "${s.name}" for good? This cannot be undone.`)) void act('delete');
    };
    acts.append(del);
    head.append(acts);
    box.append(head);
    if (s.about) box.append(el('p', 'about', s.about));
    return box;
  }

  // ---- tradoor messenger: the newest messages, each taken down, or all its sender's with a mute.
  let messagesRead = 0;
  async function messages() {
    messagesRead = Date.now();
    const list = $('ms-list');
    const res = await admin('/api/admin/messenger').catch(() => null);
    if (!res?.ok) {
      list.replaceChildren(el('div', 'empty', res ? `The server answered ${res.status}.` : 'No answer from the server.'));
      return;
    }
    const { messages: rows, accountsOnly } = await res.json();
    brake(accountsOnly === true);
    set('ms-summary', rows.length ? `${n(rows.length)} ${rows.length === 1 ? 'message' : 'messages'}` : 'No messages');
    if (!rows.length) {
      list.replaceChildren(el('div', 'empty', 'No messages yet.'));
      return;
    }
    list.replaceChildren(
      ...rows.map((m) => {
        const box = el('div', 'script');
        const head = el('div', 'head');
        head.append(el('span', m.signed ? 'pub' : 'name', m.name), el('span', 'meta', `${m.sender} · ${when(m.at)}`));
        if (m.reports) head.append(el('span', 'gone', `⚑ ${n(m.reports)} ${m.reports === 1 ? 'report' : 'reports'}`));
        const acts = el('span', 'acts');
        const act = async (body, ask) => {
          if (ask && !confirm(ask)) return;
          const r = await admin(`/api/admin/messenger/${m.id}`, { method: 'POST', body: JSON.stringify(body) }).catch(() => null);
          if (!r?.ok) alert(`Not done: the server answered ${r ? r.status : 'nothing'}.`);
          void messages();
        };
        const down = el('button', 'danger', 'Take down');
        down.onclick = () => act({});
        const day = el('button', 'danger', 'All + mute a day');
        day.onclick = () => act({ all: true, hours: 24 }, `Take down every message of ${m.name} and mute them for a day?`);
        const week = el('button', 'danger', 'All + mute a week');
        week.onclick = () => act({ all: true, hours: 168 }, `Take down every message of ${m.name} and mute them for a week?`);
        acts.append(down, day, week);
        head.append(acts);
        box.append(head, el('p', 'about', m.text));
        return box;
      }),
    );
  }
  /** The brake: only signed-in accounts with a username write while it is on. */
  function brake(on) {
    const b = $('ms-brake');
    b.textContent = on ? 'Accounts only: on' : 'Accounts only: off';
    b.setAttribute('aria-pressed', String(on));
    b.classList.toggle('on', on);
  }
  $('ms-brake').addEventListener('click', async () => {
    const on = $('ms-brake').getAttribute('aria-pressed') !== 'true';
    if (on && !confirm('Let only signed-in accounts with a username write? Guests can still read.')) return;
    const r = await admin('/api/admin/messenger-mode', { method: 'POST', body: JSON.stringify({ accountsOnly: on }) }).catch(() => null);
    if (!r?.ok) alert(`Not done: the server answered ${r ? r.status : 'nothing'}.`);
    else brake((await r.json()).accountsOnly === true);
  });
  $('ms-refresh').addEventListener('click', () => void messages());
  $('ms-fold').addEventListener('toggle', () => {
    if ($('ms-fold').open && Date.now() - messagesRead > 5_000) void messages();
  });

  // ---- the announcement atop the app: what is up, put up anew, or taken down.
  let announced = false;
  async function announcement() {
    announced = true;
    const r = await admin('/api/admin/announcement').catch(() => null);
    if (!r?.ok) return set('an-state', '● not read', 'bad');
    const { current } = await r.json();
    if (current) {
      $('an-title').value = current.title;
      $('an-body').value = current.body;
      $('an-link').value = current.link ?? '';
      $('an-tone').value = current.tone;
      $('an-place').value = current.place ?? 'bar';
      $('an-image').value = current.image ?? '';
      const ends = current.ends ? `, ends ${when(current.ends)}` : '';
      set('an-state', current.ends && current.ends <= Date.now() ? `● ended ${when(current.ends)}` : `● up since ${when(current.id)}${ends}`, current.ends && current.ends <= Date.now() ? 'warn' : 'ok');
    } else {
      set('an-state', '● none up', 'warn');
    }
  }
  $('an-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const body = { title: $('an-title').value, body: $('an-body').value, link: $('an-link').value || null, tone: $('an-tone').value, place: $('an-place').value, image: $('an-image').value || null, days: Number($('an-days').value) };
    const r = await admin('/api/admin/announcement', { method: 'PUT', body: JSON.stringify(body) }).catch(() => null);
    if (r?.ok) {
      set('an-note', 'Published: every reader sees it within a few minutes.');
      void announcement();
    } else {
      const why = r ? (await r.json().catch(() => ({}))).error : null;
      set('an-note', `Not published: ${why ?? 'no answer from the server'}.`, 'bad');
    }
  });
  $('an-down').addEventListener('click', async () => {
    if (!confirm('Take the announcement down for everyone?')) return;
    const r = await admin('/api/admin/announcement', { method: 'DELETE' }).catch(() => null);
    set('an-note', r?.ok ? 'Taken down.' : 'Not taken down: no answer from the server.', r?.ok ? '' : 'bad');
    void announcement();
  });

  for (const b of document.querySelectorAll('[data-show]')) {
    b.addEventListener('click', () => {
      showing = b.dataset.show;
      for (const x of document.querySelectorAll('[data-show]')) x.classList.toggle('on', x === b);
      void scripts();
    });
  }
  for (const b of document.querySelectorAll('[data-kind]')) {
    b.addEventListener('click', () => {
      kind = b.dataset.kind;
      for (const x of document.querySelectorAll('[data-kind]')) x.classList.toggle('on', x === b);
      void scripts();
    });
  }
  $('fx-refresh').addEventListener('click', () => void scripts());
  $('fx-find').addEventListener('input', find);

  // ---- the sections, one shown at a time, kept in the address's #.
  const TABS = ['dashboard', 'scripts', 'messenger'];
  let tab = 'dashboard';
  function open(name) {
    tab = TABS.includes(name) ? name : 'dashboard';
    for (const t of TABS) $(`tab-${t}`).hidden = t !== tab;
    for (const b of document.querySelectorAll('[data-tab]')) {
      b.classList.toggle('on', b.dataset.tab === tab);
      b.setAttribute('aria-selected', String(b.dataset.tab === tab));
    }
    // A list is read only when its section is shown.
    if (key && tab === 'scripts' && Date.now() - scriptsRead > 5_000) void scripts();
  }
  for (const b of document.querySelectorAll('[data-tab]')) {
    b.addEventListener('click', () => {
      history.replaceState(null, '', b.dataset.tab === 'dashboard' ? location.pathname : `#${b.dataset.tab}`);
      open(b.dataset.tab);
    });
  }
  open(location.hash.slice(1));

  async function read() {
    clearTimeout(timer);
    if (!key) return locked('Kept in this tab only, until it is closed.');
    let res;
    try {
      res = await fetch('/api/admin/status', { headers: { authorization: `Bearer ${key}` }, cache: 'no-store' });
    } catch {
      res = null;
    }
    if (res?.status === 401) {
      remember('');
      return locked('That key is not the one the server holds.', true);
    }
    if (res?.status === 404) return locked('The status page is off on this server: set TRADOOR_ADMIN_KEY and restart it.', true);
    if (res?.status === 429) return locked('Too many wrong keys from here: wait a minute.', true);
    if (res?.ok) {
      show(await res.json());
    } else {
      // Kept on screen, faded, with when it was last read.
      document.body.classList.add('stale');
      set('state', res ? `● the server answered ${res.status}` : '● no answer', 'bad');
    }
    if (key && tab === 'scripts' && Date.now() - scriptsRead > 60_000) void scripts();
    if (key && $('ms-fold').open && Date.now() - messagesRead > 15_000) void messages();
    if (document.visibilityState === 'visible') timer = setTimeout(read, EVERY_MS);
  }

  $('form').addEventListener('submit', (e) => {
    e.preventDefault();
    // Left in the field, so a password manager can offer to keep it.
    remember($('key').value.trim());
    void read();
  });
  $('lock').addEventListener('click', () => {
    remember('');
    $('key').value = '';
    locked('Locked. The key is gone from this tab.');
  });
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible' && key) void read();
    else clearTimeout(timer);
  });
  void read();
})();
