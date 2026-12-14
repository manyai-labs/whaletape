/// <reference lib="deno.ns" />
import { assertEquals } from 'jsr:@std/assert@1';
import {
  buildNewsEventsPath,
  buildNewsStoriesPath,
  summarizeFeedHealth,
  type NewsFeedHealth,
} from './desk-model.ts';

Deno.test('summarizeFeedHealth counts healthy and failing feeds accurately', () => {
  const feeds: NewsFeedHealth[] = [
    { name: 'CoinDesk', prefilter: true, lastOk: 1000, error: null },
    { name: 'Federal Reserve', prefilter: true, lastOk: 0, error: 'HTTP 404', fails: 3 },
    { name: 'BoJ', prefilter: false, lastOk: 1000, error: '' },
  ];
  const res = summarizeFeedHealth(feeds);
  assertEquals(res.ok, 2);
  assertEquals(res.failing.map((f) => f.name), ['Federal Reserve']);
});

Deno.test('buildNewsStoriesPath and buildNewsEventsPath construct clean API queries', () => {
  const now = 1_770_000_000_000;
  assertEquals(
    buildNewsStoriesPath(70, 24, now),
    `/api/news/stories?minScore=70&limit=100&since=${now - 24 * 3_600_000}`,
  );
  assertEquals(
    buildNewsEventsPath(72, undefined, now),
    `/api/news/events?since=${now - 72 * 3_600_000}`,
  );
  assertEquals(
    buildNewsEventsPath(72, 'BTC/USDT', now),
    `/api/news/events?since=${now - 72 * 3_600_000}&coin=BTC%2FUSDT`,
  );
});
