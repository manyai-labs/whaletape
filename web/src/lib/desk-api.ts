/**
 * Desk API helpers (News Radar status/eval/events, AI Trader, Daily Digest,
 * Multimodal Visual Verify, and Live Execution status/kill). Kept outside
 * `lib/api.ts` so lazy-loaded panels do not grow the initial `app js` bundle.
 */
import { json, type AiTraderData, type NewsStory } from './api';
import {
  buildNewsEventsPath,
  buildNewsStoriesPath,
  summarizeFeedHealth,
  type NewsEvalBucket,
  type NewsEvalData,
  type NewsEventRow,
  type NewsFeedHealth,
  type NewsStatusData,
  type VisualVerifyResponse,
} from './desk-model';

export {
  buildNewsEventsPath,
  buildNewsStoriesPath,
  summarizeFeedHealth,
  type NewsEvalBucket,
  type NewsEvalData,
  type NewsEventRow,
  type NewsFeedHealth,
  type NewsStatusData,
  type VisualVerifyResponse,
};

export const deskApi = {
  newsStories: (minScore: number, hours = 24) =>
    json<{ stories: NewsStory[]; now: number }>(buildNewsStoriesPath(minScore, hours)),
  newsStatus: () => json<NewsStatusData>('/api/news/status'),
  newsEval: (hours = 168) => json<NewsEvalData>(`/api/news/eval?hours=${hours}`),
  newsEvents: (hours = 72, coin?: string) =>
    json<{ events: NewsEventRow[]; now: number }>(buildNewsEventsPath(hours, coin)),
  aiTrader: (hours = 168) => json<AiTraderData>(`/api/ai-trader?hours=${hours}`),
  aiSheet: (coin: string) => json<{ coin: string; sheet: string }>(`/api/ai-trader/sheet?coin=${encodeURIComponent(coin)}`),
  dailyReport: () => json<{ text: string; now: number }>('/api/daily-report'),
  visualVerify: (coin: string, minutes = 180) =>
    json<VisualVerifyResponse>('/api/whales/visual/verify', { method: 'POST', body: { coin, minutes } }),
};
