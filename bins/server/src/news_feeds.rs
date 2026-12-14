//! News Radar, step 1a: the fast lane. A short list of RSS and Atom feeds read
//! directly, each on its own conditional request, so a headline is here within
//! about a minute of the publisher listing it.
//!
//! The list is data: `TRADOOR_NEWS_FEEDS` names a JSON file of
//! `[{"name": "...", "url": "...", "prefilter": false}]`; without it the
//! built-in list is used. Every built-in address answered 200 with items when
//! it was added.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use flate2::read::GzDecoder;
use serde::Deserialize;
use tradoor_store::now_ms;

use crate::news_classify::passes_prefilter;
use crate::news_story::{clean_text, MAX_SNIPPET_CHARS, MAX_TITLE_CHARS};

const FEED_TIMEOUT: Duration = Duration::from_secs(12);
/// The largest feed body read; the rest is a broken or hostile feed.
const MAX_FEED_BYTES: usize = 4 * 1024 * 1024;
/// Explicit XML Accept and Accept-Language headers (required by Akamai-fronted feeds such as BLS).
const FEED_ACCEPT: &str = "application/rss+xml, application/atom+xml, application/xml, text/xml, */*";
const FEED_ACCEPT_LANG: &str = "en-US,en;q=0.9";
/// A failing feed is logged at most this often.
const FAIL_LOG_EVERY_MS: i64 = 60 * 60_000;
/// Newest items taken from one feed in one read.
const ITEMS_PER_READ: usize = 40;
const HOUR_MS: i64 = 60 * 60_000;
/// Non-baseline whole-hour timestamps in this age band are date/hour-rounded
/// origin stamps (e.g. EF `00:00:00 GMT`, CISA/NIST `12:00:00 +0000`, OpenAI
/// `00:00`/`09:00 GMT`) that would otherwise be dropped by `FRESH_MS = 90m`.
const DATE_ONLY_MIN_AGE_MS: i64 = 90 * 60_000;
const DATE_ONLY_MAX_AGE_MS: i64 = 36 * HOUR_MS;

/// `(name, url, prefilter)`: feeds with `prefilter == false` are Tier-1A
/// primary origins or focused crypto outlets; feeds with `prefilter == true`
/// run through `passes_prefilter` inside `FastLane` so off-topic articles do
/// not consume LLM budget.
const DEFAULT_FEEDS: &[(&str, &str, bool)] = &[
    // Focused crypto outlets & US regulators
    ("Cointelegraph", "https://cointelegraph.com/rss", false),
    ("The Block", "https://www.theblock.co/rss.xml", false),
    ("Decrypt", "https://decrypt.co/feed", false),
    ("Bitcoin Magazine", "https://bitcoinmagazine.com/feed", false),
    ("CryptoSlate", "https://cryptoslate.com/feed/", false),
    ("DL News", "https://www.dlnews.com/arc/outboundfeeds/rss/", false),
    ("Crypto Briefing", "https://cryptobriefing.com/feed/", true),
    ("Federal Reserve", "https://www.federalreserve.gov/feeds/press_all.xml", false),
    ("SEC", "https://www.sec.gov/news/pressreleases.rss", false),
    ("CNBC Finance", "https://www.cnbc.com/id/10000664/device/rss/rss.html", true),
    // Tier-1A primary origins (AI labs, protocol security, central banks).
    // BLS feeds (cpi/empsit/ppi) are intentionally omitted: AkamaiGHost blocks reqwest/rustls
    // TLS fingerprints with HTTP 403, and econ.rs + fast TG wires already deliver live prints.
    ("OpenAI", "https://openai.com/news/rss.xml", false),
    ("Google DeepMind", "https://deepmind.google/blog/rss.xml", false),
    ("Ethereum Foundation", "https://blog.ethereum.org/en/feed.xml", false),
    ("CISA News", "https://www.cisa.gov/news.xml", false),
    ("NIST", "https://www.nist.gov/news-events/news/rss.xml", false),
    ("Bank of Japan", "https://www.boj.or.jp/en/rss/whatsnew.xml", false),
    ("ECB", "https://www.ecb.europa.eu/rss/press.html", false),
    // Broader security & Bitcoin research origins (keyword-prefiltered)
    ("CISA Advisories", "https://www.cisa.gov/cybersecurity-advisories/all.xml", true),
    ("Delving Bitcoin", "https://delvingbitcoin.org/latest.rss", true),
];

/// One article as any lane found it, before it is stored.
#[derive(Clone, Debug, Default)]
pub struct RawItem {
    pub lane: &'static str,
    pub source: String,
    pub title: String,
    pub url: String,
    pub snippet: String,
    pub published_at: Option<i64>,
    pub wm_credibility: Option<i32>,
    pub wm_corroboration: Option<i32>,
    pub wm_phase: Option<String>,
    pub wm_threat_level: Option<String>,
    /// From the first read of a source after a start: old news, not an event.
    pub baseline: bool,
    /// Explicitly bypass keyword prefiltering in classification (Tier-1A origins
    /// and high-velocity HN shock triggers).
    pub bypass_prefilter: bool,
    /// Optional velocity context line injected into the classifier prompt.
    pub velocity_note: Option<String>,
    /// Optional lane-specific metadata persisted to `news_story.meta_json`.
    pub meta_json: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct FeedSpec {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub fallback_url: Option<String>,
    #[serde(default)]
    pub prefilter: bool,
}

#[derive(Default)]
struct FeedState {
    etag: Option<String>,
    last_modified: Option<String>,
    read_once: bool,
    last_ok: i64,
    last_fail_log: i64,
    last_error: Option<String>,
    consecutive_fails: u32,
    next_try_at: i64,
}

/// Exponential backoff for failing feeds: 5m -> 15m -> 45m -> 60m cap.
pub fn feed_backoff_ms(consecutive_fails: u32) -> i64 {
    match consecutive_fails {
        0 => 0,
        1 => 5 * 60_000,
        2 => 15 * 60_000,
        3 => 45 * 60_000,
        _ => 60 * 60_000,
    }
}

pub struct FastLane {
    http: reqwest::Client,
    feeds: Vec<FeedSpec>,
    state: Mutex<HashMap<String, FeedState>>,
}

/// The feed list: the file when it reads as one, the built-in list otherwise.
pub fn load_feed_list(path: &str) -> Vec<FeedSpec> {
    let path = path.trim();
    if !path.is_empty() {
        match std::fs::read_to_string(Path::new(path)).map_err(|e| e.to_string()).and_then(|s| serde_json::from_str::<Vec<FeedSpec>>(&s).map_err(|e| e.to_string())) {
            Ok(list) => {
                let list: Vec<FeedSpec> = list.into_iter().filter(|f| !f.name.trim().is_empty() && f.url.starts_with("http")).collect();
                if !list.is_empty() {
                    return list;
                }
                tracing::warn!(path, "news feed list is empty; using the built-in list");
            }
            Err(e) => tracing::warn!(path, error = %e, "news feed list not read; using the built-in list"),
        }
    }
    DEFAULT_FEEDS
        .iter()
        .map(|(n, u, p)| FeedSpec {
            name: (*n).to_string(),
            url: (*u).to_string(),
            fallback_url: (*n == "Federal Reserve")
                .then(|| "https://www.federalreserve.gov/feeds/press_monetary.xml".to_string()),
            prefilter: *p,
        })
        .collect()
}

/// Promote exact whole-hour timestamps aged `90m..=36h` to `now` on non-baseline
/// reads so date-only origin feeds (EF, CISA, NIST, OpenAI) are not silently
/// dropped by `FRESH_MS = 90m`.
pub fn normalize_published_at(published_at: Option<i64>, now: i64, baseline: bool) -> Option<i64> {
    let p = published_at?;
    if !baseline {
        let age = now - p;
        if (DATE_ONLY_MIN_AGE_MS..=DATE_ONLY_MAX_AGE_MS).contains(&age) && p.rem_euclid(HOUR_MS) == 0 {
            return Some(now);
        }
    }
    Some(p)
}

/// Gunzip when a server sends raw gzip bytes (e.g. Google Frontend without
/// `Accept-Encoding`), capped at `MAX_FEED_BYTES` to guard against gzip bombs.
fn decode_body(bytes: &[u8]) -> Result<Cow<'_, [u8]>, String> {
    if !bytes.starts_with(&[0x1f, 0x8b]) {
        return Ok(Cow::Borrowed(bytes));
    }
    let mut out = Vec::new();
    GzDecoder::new(bytes)
        .take((MAX_FEED_BYTES + 1) as u64)
        .read_to_end(&mut out)
        .map_err(|e| format!("gzip decode failed: {e}"))?;
    if out.len() > MAX_FEED_BYTES {
        return Err(format!("decoded feed exceeds {MAX_FEED_BYTES} bytes"));
    }
    Ok(Cow::Owned(out))
}

/// Parse an RSS or Atom body into items, newest first.
/// Distinguishes invalid XML (`Err`) from a valid XML feed with zero items (`Ok(vec![])`).
pub fn parse_feed_checked(source: &str, body: &[u8], baseline: bool) -> Result<Vec<RawItem>, String> {
    let feed = feed_rs::parser::parse(body).map_err(|_| "invalid feed XML".to_string())?;
    let mut out: Vec<RawItem> = feed
        .entries
        .into_iter()
        .filter_map(|e| {
            let title = clean_text(&e.title.map(|t| t.content).unwrap_or_default(), MAX_TITLE_CHARS);
            if title.chars().count() < 12 {
                return None;
            }
            let url = e.links.first().map(|l| l.href.clone()).filter(|u| u.starts_with("http")).unwrap_or_default();
            let raw_snippet = e
                .summary
                .map(|s| s.content)
                .filter(|s| !s.trim().is_empty())
                .or_else(|| e.content.and_then(|c| c.body))
                .unwrap_or_default();
            let snippet = clean_text(&raw_snippet, MAX_SNIPPET_CHARS);
            let published_at = e.published.or(e.updated).map(|d| d.timestamp().as_millisecond());
            Some(RawItem { lane: "fast", source: source.to_string(), title, url, snippet, published_at, baseline, ..RawItem::default() })
        })
        .collect();
    out.sort_by_key(|i| std::cmp::Reverse(i.published_at.unwrap_or(0)));
    out.truncate(ITEMS_PER_READ);
    Ok(out)
}

/// Parse an RSS or Atom body into items, newest first (infallible wrapper for tests).
#[cfg(test)]
pub fn parse_feed(source: &str, body: &[u8], baseline: bool) -> Vec<RawItem> {
    parse_feed_checked(source, body, baseline).unwrap_or_default()
}

impl FastLane {
    pub fn new(http: reqwest::Client, feeds: Vec<FeedSpec>) -> Self {
        Self { http, feeds, state: Mutex::new(HashMap::new()) }
    }

    pub fn feed_count(&self) -> usize {
        self.feeds.len()
    }

    /// Read every feed at once; one slow or dead feed costs the others nothing.
    pub async fn poll(&self) -> Vec<RawItem> {
        let reads = self.feeds.iter().map(|f| self.read_one(f));
        futures_util::future::join_all(reads).await.into_iter().flatten().collect()
    }

    async fn fetch_url(&self, url: &str, etag: Option<&str>, modified: Option<&str>) -> Result<Option<(Vec<u8>, Option<String>, Option<String>)>, String> {
        let mut req = self
            .http
            .get(url)
            .header("accept", FEED_ACCEPT)
            .header("accept-language", FEED_ACCEPT_LANG)
            .timeout(FEED_TIMEOUT);
        if let Some(e) = etag {
            req = req.header("if-none-match", e);
        }
        if let Some(m) = modified {
            req = req.header("if-modified-since", m);
        }
        let resp = req.send().await.map_err(|e| e.without_url().to_string())?;
        let status = resp.status();
        if status.as_u16() == 304 {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(format!("HTTP {}", status.as_u16()));
        }
        let header = |name: &str| resp.headers().get(name).and_then(|v| v.to_str().ok()).map(String::from);
        let (new_etag, new_modified) = (header("etag"), header("last-modified"));
        let bytes = resp.bytes().await.map_err(|e| e.without_url().to_string())?;
        if bytes.len() > MAX_FEED_BYTES {
            return Err(format!("feed is {} bytes", bytes.len()));
        }
        Ok(Some((bytes.to_vec(), new_etag, new_modified)))
    }

    async fn read_one(&self, feed: &FeedSpec) -> Vec<RawItem> {
        let now_before = now_ms();
        let (etag, modified, baseline, skip) = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let s = st.get(&feed.name);
            let skip = s.is_some_and(|s| s.next_try_at > now_before);
            (
                s.and_then(|s| s.etag.clone()),
                s.and_then(|s| s.last_modified.clone()),
                !s.is_some_and(|s| s.read_once),
                skip,
            )
        };
        if skip {
            return Vec::new();
        }
        let result: Result<Vec<RawItem>, String> = async {
            let fetched = match self.fetch_url(&feed.url, etag.as_deref(), modified.as_deref()).await {
                Ok(v) => v,
                Err(primary_err) => {
                    if let Some(fb) = feed.fallback_url.as_deref() {
                        match self.fetch_url(fb, None, None).await {
                            Ok(v) => v,
                            Err(_) => return Err(primary_err),
                        }
                    } else {
                        return Err(primary_err);
                    }
                }
            };
            let Some((bytes, new_etag, new_modified)) = fetched else {
                return Ok(Vec::new());
            };
            let body = decode_body(&bytes)?;
            let mut items = parse_feed_checked(&feed.name, &body, baseline)?;
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let s = st.entry(feed.name.clone()).or_default();
            s.etag = new_etag;
            s.last_modified = new_modified;
            drop(st);

            let now = now_ms();
            for item in &mut items {
                item.published_at = normalize_published_at(item.published_at, now, baseline);
                item.bypass_prefilter = !feed.prefilter;
            }
            if feed.prefilter {
                items.retain(|i| passes_prefilter(&i.title, &i.snippet, false));
            }
            Ok(items)
        }
        .await;

        let now = now_ms();
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let s = st.entry(feed.name.clone()).or_default();
        match result {
            Ok(items) => {
                s.read_once = true;
                s.last_ok = now;
                s.last_error = None;
                s.consecutive_fails = 0;
                s.next_try_at = 0;
                items
            }
            Err(e) => {
                s.consecutive_fails = s.consecutive_fails.saturating_add(1);
                s.next_try_at = now + feed_backoff_ms(s.consecutive_fails);
                if now - s.last_fail_log >= FAIL_LOG_EVERY_MS {
                    s.last_fail_log = now;
                    tracing::warn!(feed = %feed.name, fails = s.consecutive_fails, error = %e, "news feed not read");
                }
                s.last_error = Some(e);
                Vec::new()
            }
        }
    }

    /// Each feed's health, for the status endpoint.
    pub fn status(&self) -> serde_json::Value {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let feeds: Vec<serde_json::Value> = self
            .feeds
            .iter()
            .map(|f| {
                let s = st.get(&f.name);
                serde_json::json!({
                    "name": f.name,
                    "prefilter": f.prefilter,
                    "lastOk": s.map_or(0, |s| s.last_ok),
                    "error": s.and_then(|s| s.last_error.clone()),
                    "fails": s.map_or(0, |s| s.consecutive_fails),
                    "nextTryAt": s.map_or(0, |s| s.next_try_at),
                })
            })
            .collect();
        serde_json::json!({ "feeds": feeds })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RSS: &str = r#"<?xml version="1.0"?><rss version="2.0"><channel><title>T</title>
      <item><title>Bitcoin falls 6% after AI lab reports encryption flaws</title><link>https://example.com/a</link>
        <pubDate>Sat, 05 Dec 2026 20:00:00 GMT</pubDate><description>&lt;p&gt;Traders &amp;amp; funds sold.&lt;/p&gt;</description></item>
      <item><title>Too short</title><link>https://example.com/b</link></item>
      <item><title>Federal Reserve announces new liquidity facility for banks</title><link>https://example.com/c</link>
        <pubDate>Sat, 05 Dec 2026 21:00:00 GMT</pubDate></item>
    </channel></rss>"#;

    const ATOM_CONTENT: &str = r#"<?xml version="1.0" encoding="utf-8"?>
    <feed xmlns="http://www.w3.org/2005/Atom">
      <title>BLS CPI</title>
      <entry>
        <id>tag:bls.gov,2026:cpi-oct</id>
        <title>CPI for all items increases 0.4% in October; shelter rises</title>
        <link href="https://www.bls.gov/news.release/archives/cpi_11102026.htm"/>
        <published>2026-11-10T07:55:47-05:00</published>
        <updated>2026-11-10T07:55:47-05:00</updated>
        <content type="html">&lt;p&gt;The Consumer Price Index for All Urban Consumers rose 0.4 percent.&lt;/p&gt;</content>
      </entry>
    </feed>"#;

    #[test]
    fn parses_rss_newest_first_and_drops_short_titles() {
        let items = parse_feed("Test", RSS.as_bytes(), false);
        assert_eq!(items.len(), 2);
        assert!(items[0].title.starts_with("Federal Reserve"));
        assert_eq!(items[1].url, "https://example.com/a");
        assert_eq!(items[1].snippet, "Traders & funds sold.");
        assert_eq!(items[1].published_at, Some(1_796_500_800_000));
        assert_eq!(items[0].lane, "fast");
    }

    #[test]
    fn parses_atom_content_when_summary_missing() {
        let items = parse_feed("BLS CPI", ATOM_CONTENT.as_bytes(), false);
        assert_eq!(items.len(), 1);
        assert!(items[0].title.contains("CPI for all items"));
        assert!(items[0].snippet.contains("Consumer Price Index"));
        assert_eq!(items[0].url, "https://www.bls.gov/news.release/archives/cpi_11102026.htm");
    }

    #[test]
    fn normalizes_whole_hour_date_only_timestamps_only_when_not_baseline() {
        // 2026-12-06 00:00:00 UTC (exact whole hour)
        let midnight = 1_796_515_200_000_i64;
        // 14h30m later
        let now = midnight + 14 * HOUR_MS + 30 * 60_000;
        // Non-baseline whole-hour stamp aged 14.5h -> promoted to now.
        assert_eq!(normalize_published_at(Some(midnight), now, false), Some(now));
        // OpenAI 09:00:00 GMT aged 8.5h -> promoted to now.
        let nine_am = midnight + 9 * HOUR_MS;
        let now_openai = nine_am + 8 * HOUR_MS + 30 * 60_000;
        assert_eq!(normalize_published_at(Some(nine_am), now_openai, false), Some(now_openai));
        // Baseline startup read -> kept untouched.
        assert_eq!(normalize_published_at(Some(midnight), now, true), Some(midnight));
        // Already fresh (<90m) -> kept untouched.
        let fresh_now = midnight + 45 * 60_000;
        assert_eq!(normalize_published_at(Some(midnight), fresh_now, false), Some(midnight));
        // Too old (>36h) -> kept untouched.
        let stale_now = midnight + 37 * HOUR_MS;
        assert_eq!(normalize_published_at(Some(midnight), stale_now, false), Some(midnight));
        // Non-whole-hour real timestamp aged 3h -> kept untouched.
        let exact = midnight + 15 * 60_000;
        let later = exact + 3 * HOUR_MS;
        assert_eq!(normalize_published_at(Some(exact), later, false), Some(exact));
        // Undated -> None.
        assert_eq!(normalize_published_at(None, now, false), None);
    }

    #[test]
    fn feed_spec_prefilter_defaults_false_for_legacy_json() {
        let specs: Vec<FeedSpec> = serde_json::from_str(
            r#"[{"name":"A","url":"https://a.example/rss"},{"name":"B","url":"https://b.example/rss","prefilter":true}]"#,
        )
        .unwrap();
        assert_eq!(specs.len(), 2);
        assert!(!specs[0].prefilter);
        assert!(specs[1].prefilter);
    }

    #[test]
    fn default_feeds_match_verified_origin_list() {
        let feeds = load_feed_list("");
        assert_eq!(feeds.len(), 19);
        assert!(!feeds.iter().any(|f| f.name == "Blockworks" || f.name.starts_with("BLS ")));
        let prefiltered: Vec<&str> = feeds.iter().filter(|f| f.prefilter).map(|f| f.name.as_str()).collect();
        assert_eq!(prefiltered, vec!["Crypto Briefing", "CNBC Finance", "CISA Advisories", "Delving Bitcoin"]);
        for tier1a in ["OpenAI", "Google DeepMind", "Ethereum Foundation", "CISA News", "NIST", "Bank of Japan", "ECB"] {
            let f = feeds.iter().find(|f| f.name == tier1a).unwrap_or_else(|| panic!("missing {tier1a}"));
            assert!(!f.prefilter, "{tier1a} should be Tier-1A (prefilter=false)");
        }
    }

    #[test]
    fn decodes_gzipped_rss_and_rejects_corrupt_gzip() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;

        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(RSS.as_bytes()).unwrap();
        let gz = enc.finish().unwrap();
        assert!(gz.starts_with(&[0x1f, 0x8b]));

        let decoded = decode_body(&gz).unwrap();
        let items = parse_feed("DeepMind", &decoded, false);
        assert_eq!(items.len(), 2);
        assert!(items[0].title.starts_with("Federal Reserve"));

        // Plain bytes pass through unchanged.
        assert_eq!(decode_body(RSS.as_bytes()).unwrap().as_ref(), RSS.as_bytes());
        // Corrupt gzip payload errors cleanly.
        assert!(decode_body(&[0x1f, 0x8b, 0x08, 0x00, 0xff]).is_err());
    }

    #[test]
    fn bad_xml_is_no_items() {
        assert!(parse_feed("Test", b"not xml", false).is_empty());
    }

    #[test]
    fn built_in_list_when_no_file() {
        assert_eq!(load_feed_list("").len(), DEFAULT_FEEDS.len());
        assert_eq!(load_feed_list("/nonexistent/feeds.json").len(), DEFAULT_FEEDS.len());
    }

    #[test]
    fn distinguishes_valid_empty_feed_from_invalid_xml_and_backs_off_failures() {
        let empty_rss = br#"<?xml version="1.0"?><rss version="2.0"><channel><title>Bank of Japan</title></channel></rss>"#;
        let ok = parse_feed_checked("Bank of Japan", empty_rss, false).expect("valid empty feed must not error");
        assert!(ok.is_empty());
        assert!(parse_feed_checked("Broken", b"<html>not xml", false).is_err());

        // Backoff grows exponentially on consecutive failures and caps at 60m.
        assert_eq!(feed_backoff_ms(1), 5 * 60_000);
        assert_eq!(feed_backoff_ms(2), 15 * 60_000);
        assert_eq!(feed_backoff_ms(3), 45 * 60_000);
        assert_eq!(feed_backoff_ms(10), 60 * 60_000);

        // Federal Reserve has a monetary policy fallback URL so press_all 404 still delivers.
        let feeds = load_feed_list("");
        let fed = feeds.iter().find(|f| f.name == "Federal Reserve").unwrap();
        assert!(fed.fallback_url.as_deref().unwrap_or("").contains("press_monetary.xml"));
    }
}
