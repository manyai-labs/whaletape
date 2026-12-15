/**
 * Who this browser is to the server. Before signing in: an id of its own, 128
 * random bits made on first use and kept, sent with every request, so its
 * drawings and layouts are its alone — another browser, or a private window,
 * starts empty; knowing the id is what makes them its, and pasting it in
 * Settings carries them by hand. Signed in with Telegram: a session of the
 * account instead, a token of this browser's own that signing out ends. An
 * account's id alone opens nothing (bins/server session).
 * The token is the server's to keep, in an httpOnly cookie no script reads:
 * the page holds only a mark that it is signed in and asks for the cookie
 * (`x-tradoor-session: cookie`). A browser that still holds the token itself,
 * from before, moves it into the cookie once (`keepSessionInCookie`).
 */
import { readPref, writePref } from './prefs';

export const OWNER_KEY = 'owner';
export const OWNER_PATTERN = /^[A-Za-z0-9-]{16,64}$/;
const SESSION_KEY = 'session';
/** The mark of a session kept in the cookie; a whole token is one from before. */
const MARK_PATTERN = /^[0-9a-f]{16}$/;
const TOKEN_PATTERN = /^[0-9a-f]{64}$/;
/** A word for the next load, after a sign-out it did not ask for. */
const NOTICE_KEY = 'signedOutNotice';

let cached: string | null = null;

export function ownerId(): string {
  if (cached) return cached;
  const stored = readPref(OWNER_KEY);
  cached = stored && OWNER_PATTERN.test(stored) ? stored : freshOwnerId();
  if (cached !== stored) writePref(OWNER_KEY, cached);
  return cached;
}

export function freshOwnerId(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join('');
}

/** Take another id from the next load on — the page reads it once — and load again. */
export function switchOwner(id: string): void {
  writePref(OWNER_KEY, id);
  location.reload();
}

/** Whether this browser is signed in: the session's mark (or a token from before). */
export function session(): string | null {
  const s = readPref(SESSION_KEY);
  return s && (MARK_PATTERN.test(s) || TOKEN_PATTERN.test(s)) ? s : null;
}

/** What `x-tradoor-session` carries for what is held: the cookie's, or a token from before. */
export function sessionHeader(held: string): string {
  return TOKEN_PATTERN.test(held) ? held : 'cookie';
}

/** The header the server knows this browser by. */
export function authHeaders(): Record<string, string> {
  const s = session();
  return s ? { 'x-tradoor-session': sessionHeader(s) } : { 'x-tradoor-owner': ownerId() };
}

/** Whose this browser's copy of its layout is: the session's account, or the browser's own. */
export function identity(): string {
  const s = session();
  return s ? `session:${s.slice(0, 16)}` : ownerId();
}

/** Signed in: the server set the cookie, and `mark` says so from the next load on. */
export function holdSession(mark: string): void {
  writePref(SESSION_KEY, mark);
  location.reload();
}

/**
 * A token kept in the page from before the cookie: handed to the server, which
 * puts it in the cookie, and replaced by its first sixteen characters — the
 * same `identity()`, so the layout and scripts kept here stay this browser's.
 */
export async function keepSessionInCookie(): Promise<void> {
  const held = readPref(SESSION_KEY);
  if (!held || !TOKEN_PATTERN.test(held)) return;
  try {
    const res = await fetch('/api/account/session', { method: 'POST', headers: { 'x-tradoor-session': held } });
    if (res.ok && readPref(SESSION_KEY) === held) writePref(SESSION_KEY, held.slice(0, 16));
  } catch {
    // Kept as it is: the next load tries again, and the token still works meanwhile.
  }
}

/** A Discord sign-in this browser started, kept until it is collected: `state:time`. */
const DISCORD_KEY = 'discordPending';

/** Remember a Discord sign-in on its way, for whichever load comes back from it. */
export function awaitDiscord(state: string): void {
  writePref(DISCORD_KEY, `${state}:${Date.now()}`);
}

/**
 * A Discord sign-in this browser started and no tab collected — Discord's page
 * took the tab it began in, and the reader came back by the Back button, the
 * page's own link (`?discord=`) or a new tab: collected here, once, within the
 * fifteen minutes the server keeps it.
 */
export async function collectDiscord(): Promise<void> {
  const fromLink = new URLSearchParams(location.search).get('discord');
  if (fromLink) history.replaceState(null, '', location.pathname + location.hash);
  const [kept, at] = (readPref(DISCORD_KEY) ?? '').split(':');
  const state = fromLink ?? (Date.now() - Number(at) < 15 * 60_000 ? kept : '');
  if (!state || !/^[a-z0-9]{8,64}$/.test(state)) return;
  try {
    const got = await (await fetch(`/api/discord/collect/${state}`, { headers: authHeaders() })).json();
    if (got.state === 'waiting') return;
    writePref(DISCORD_KEY, '');
    if (got.state === 'done' && typeof got.session === 'string') holdSession(got.session);
  } catch {
    // Kept: the next load tries again.
  }
}

let leaving = false;

/**
 * Signed out — by asking, from another browser, or because the server no
 * longer takes what this one holds: the session is dropped and the browser
 * starts again as a new one, empty until it signs in. Many requests may say so
 * at once; the first one does it.
 */
export function startOver(notice?: string): void {
  if (leaving) return;
  leaving = true;
  writePref(SESSION_KEY, '');
  writePref(OWNER_KEY, freshOwnerId());
  if (notice) writePref(NOTICE_KEY, notice);
  location.reload();
}

/** What the last load left to say about being signed out, said once. */
export function takeNotice(): string | null {
  const n = readPref(NOTICE_KEY);
  if (n) writePref(NOTICE_KEY, '');
  return n || null;
}

/** The server's answer when what this browser holds no longer opens anything. */
export const SIGNED_OUT = 'Signed out of this browser. Sign in in Settings → Account to open your account here again.';
