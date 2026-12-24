"""Phase 2: Internet Trend Discovery, Semantic Article Matching & Ranking Service.

Reuses the existing SQLite database (news.db) and runs as an in-process background
service alongside crypto_backend inside gateway.py.

Discovers trending topics across a rolling 48-hour window (today + yesterday) from:
  - Google Trends RSS (US, GB, IN)
  - Google News RSS (Top Stories, Technology, Business, Science)
  - Hacker News Algolia 48h Engagement API

Matches discovered trends semantically against existing verified articles in
the `headlines` table of news.db, deduplicates same-event stories, distinguishes
actual observed metrics from estimated ranking scores, caches results in memory
and SQLite (`top_stories_cache`), and handles external fetch failures gracefully.
"""

import concurrent.futures
import datetime
import email.utils
import hashlib
import json
import math
import os
import re
import sqlite3
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
from difflib import SequenceMatcher
from pathlib import Path

import requests
import db_adapter

DB_PATH = Path(os.environ.get("DB_PATH", str(Path(__file__).parent / "news.db")))
ROLLING_WINDOW_SECONDS = 48 * 3600
TREND_CACHE_TTL = int(os.environ.get("TREND_REFRESH_SECONDS", 900))  # 15 minutes
DEGRADED_RETRY_TTL = 60  # retry external feeds quickly if previous cycle was degraded
MANUAL_REFRESH_COOLDOWN = 20  # seconds
TREND_GEOS = [g.strip().upper() for g in os.environ.get("TREND_GEOS", "US,GB,IN").split(",") if g.strip()]
MAX_TOP_STORIES = 10

_STOPWORDS = {
    "the", "a", "an", "and", "or", "but", "in", "on", "at", "to", "for", "of", "with", "by",
    "from", "as", "is", "are", "was", "were", "be", "been", "being", "have", "has", "had",
    "do", "does", "did", "will", "would", "could", "should", "may", "might", "can", "it",
    "its", "this", "that", "these", "those", "you", "your", "our", "their", "they", "we",
    "he", "she", "his", "her", "who", "what", "when", "where", "why", "how", "more", "most",
    "new", "now", "still", "just", "over", "into", "out", "up", "down", "about", "after",
    "before", "here", "there", "all", "any", "some", "no", "not", "only", "own", "same",
    "so", "than", "too", "very", "news", "says", "said", "report", "reports", "reportedly",
    "today", "yesterday", "year", "years", "best", "top", "show", "hn", "pdf", "video",
    "update", "latest", "many", "much", "get", "make", "makes", "using", "via", "system",
    "systems", "model", "models", "shot", "time", "one", "two", "take", "takes", "way",
    "people", "thing", "world", "day", "week", "month", "work", "working", "open", "close",
    "pick", "grab", "ends", "available", "worth", "another", "really", "favorite", "great",
    "good", "big", "high", "low", "right", "left", "around", "under", "between", "second",
    "first", "third", "last", "minute", "nearly", "half", "off", "save", "buy", "look",
    "even", "less", "ever", "need", "back", "next", "part", "find", "finds", "policy",
    "story", "issue", "issues", "release", "releases", "call", "calls", "amid", "despite",
    "source", "free", "mac", "window", "windows", "must", "based", "built", "check", "full",
}

_SYNONYM_GROUPS = [
    {"ai", "artificial", "intelligence", "llm", "gpt", "openai", "anthropic", "claude", "gemini", "agent", "agents", "ml"},
    {"crypto", "cryptocurrency", "bitcoin", "btc", "ethereum", "eth", "solana", "blockchain", "defi", "token"},
    {"encryption", "cryptography", "post-quantum", "lattice", "quantum", "cipher", "decrypt"},
    {"security", "breach", "outage", "vulnerability", "hack", "exploit", "skimmer", "malware", "ransomware", "phishing"},
    {"chip", "chips", "gpu", "gpus", "nvidia", "amd", "silicon", "semiconductor", "ryzen", "epyc", "server", "servers"},
    {"cyber", "monday", "deals", "deal", "discount", "discounted", "sale", "holiday"},
    {"steam", "valve", "gaming", "game", "switch", "nintendo", "playstation", "xbox"},
    {"startup", "startups", "funding", "venture", "vc", "seed", "acquisition", "ipo", "raised"},
]

_lock = threading.Lock()
_cached_payload: dict | None = None
_last_fetch_ts: float = 0.0
_poller_started = False


def _connect_db():
    db_file = Path(os.environ.get("DB_PATH", str(DB_PATH)))
    conn = db_adapter.connect(db_file, timeout=30, wal=True)
    conn.row_factory = sqlite3.Row
    return conn


def init_trend_tables():
    conn = _connect_db()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS discovered_trends (
            trend_key      TEXT PRIMARY KEY,
            topic          TEXT NOT NULL,
            origin         TEXT NOT NULL,
            traffic        INTEGER DEFAULT 0,
            prev_traffic   INTEGER DEFAULT 0,
            hn_points      INTEGER DEFAULT 0,
            prev_hn_points INTEGER DEFAULT 0,
            hn_comments    INTEGER DEFAULT 0,
            mentions       INTEGER DEFAULT 1,
            prev_mentions  INTEGER DEFAULT 1,
            sources_json   TEXT DEFAULT '[]',
            context        TEXT DEFAULT '',
            pub_ts         INTEGER NOT NULL,
            first_seen_at  INTEGER NOT NULL,
            last_seen_at   INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS top_stories_cache (
            id           INTEGER PRIMARY KEY CHECK (id = 1),
            payload_json TEXT NOT NULL,
            updated_at   INTEGER NOT NULL
        )
        """
    )
    conn.commit()
    conn.close()


init_trend_tables()


def normalize_tokens(text: str) -> list[str]:
    low = (text or "").lower()
    low = re.sub(r"['’`]", "", low)
    words = re.findall(r"[a-z0-9]+", low)
    out = []
    for w in words:
        if len(w) <= 1 or w in _STOPWORDS or w.isdigit():
            continue
        if len(w) > 4 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        out.append(w)
    return out


def extract_entities(text: str) -> set[str]:
    ents = set()
    for m in re.findall(r"\b(?:[A-Z][a-zA-Z0-9]+|[A-Z]{2,}[0-9]*)\b", text or ""):
        low = m.lower().strip()
        if len(low) > 4 and low.endswith("s") and not low.endswith("ss"):
            low = low[:-1]
        if low not in _STOPWORDS and len(low) >= 2 and not low.isdigit():
            ents.add(low)
    return ents


def concept_groups_for(tokens: set[str]) -> set[int]:
    hits = set()
    for idx, grp in enumerate(_SYNONYM_GROUPS):
        if tokens & grp:
            hits.add(idx)
    return hits


def parse_traffic(val: str) -> int:
    if not val:
        return 0
    s = val.strip().upper().replace(",", "").replace("+", "")
    mult = 1
    if s.endswith("K"):
        mult = 1000
        s = s[:-1]
    elif s.endswith("M"):
        mult = 1_000_000
        s = s[:-1]
    try:
        return int(float(s) * mult)
    except Exception:
        return 0


def parse_pubdate(val: str, fallback_ts: float) -> float:
    if not val:
        return fallback_ts
    try:
        dt = email.utils.parsedate_to_datetime(val)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return dt.timestamp()
    except Exception:
        return fallback_ts


def _infer_category(title: str, source: str) -> str:
    t = (title or "").lower()
    s = (source or "").lower()
    if re.search(r"\b(ai|llm|gpt|openai|anthropic|claude|gemini|deepseek|neural|machine learning)\b", t) or "ai" in s:
        return "AI & ML"
    if re.search(r"\b(security|breach|skimmer|vulnerability|exploit|cve|malware|ransomware|privacy|hack|outage)\b", t) or "security" in s:
        return "Security"
    if re.search(r"\b(bitcoin|btc|ethereum|eth|solana|crypto|blockchain|defi|token)\b", t):
        return "Crypto & Web3"
    if "startup" in s or "venture" in s or re.search(r"\b(startup|funding|seed|series\s+[a-d]|venture|ipo|raised|acquisition)\b", t):
        return "Startups & VC"
    if "ars" in s or re.search(r"\b(space|nasa|physics|quantum|biology|proofs|theorem|chip|silicon|amd|nvidia)\b", t):
        return "Science & Chips"
    return "Tech & Web"


def _extract_domain(url: str) -> str:
    try:
        host = urllib.parse.urlparse(url or "").hostname or ""
        return host[4:] if host.startswith("www.") else (host or "news.ycombinator.com")
    except Exception:
        return "news.ycombinator.com"


# ── External Trend Fetchers (Rolling 48-hour window) ─────────────────────────

def _fetch_google_trends(now: float, cutoff: float) -> tuple[list[dict], list[str]]:
    results = []
    errors = []
    headers = {"User-Agent": "NewsPulse-TrendDiscovery/2.0"}
    for geo in TREND_GEOS:
        url = f"https://trends.google.com/trending/rss?geo={urllib.parse.quote(geo)}"
        try:
            r = requests.get(url, timeout=8, headers=headers)
            r.raise_for_status()
            root = ET.fromstring(r.content)
            for it in root.findall(".//item"):
                title = (it.findtext("title") or "").strip()
                traffic = 0
                pub_ts = now
                news_titles = []
                sources = set()
                for ch in it:
                    tag = ch.tag.split("}")[-1]
                    if tag == "approx_traffic":
                        traffic = parse_traffic(ch.text or "")
                    elif tag == "pubDate":
                        pub_ts = parse_pubdate(ch.text or "", now)
                    elif tag == "news_item":
                        nt = ""
                        ns = ""
                        for sub in ch:
                            stag = sub.tag.split("}")[-1]
                            if stag == "news_item_title" and sub.text:
                                nt = sub.text.strip()
                            elif stag == "news_item_source" and sub.text:
                                ns = sub.text.strip()
                        if nt:
                            news_titles.append(nt)
                        if ns:
                            sources.add(ns)
                if title and pub_ts >= cutoff:
                    results.append({
                        "topic": title,
                        "context": " | ".join([title] + news_titles),
                        "origin": f"google_trends_{geo}",
                        "traffic": traffic,
                        "hn_points": 0,
                        "hn_comments": 0,
                        "mentions": max(1, len(news_titles)),
                        "sources": sorted(sources),
                        "pub_ts": int(pub_ts),
                    })
        except Exception as e:
            errors.append(f"google_trends_{geo}: {e}")
    return results, errors


def _fetch_google_news(now: float, cutoff: float) -> tuple[list[dict], list[str]]:
    feeds = [
        ("google_news_top", "https://news.google.com/rss?hl=en-US&gl=US&ceid=US:en"),
        ("google_news_tech", "https://news.google.com/rss/headlines/section/topic/TECHNOLOGY?hl=en-US&gl=US&ceid=US:en"),
        ("google_news_biz", "https://news.google.com/rss/headlines/section/topic/BUSINESS?hl=en-US&gl=US&ceid=US:en"),
        ("google_news_sci", "https://news.google.com/rss/headlines/section/topic/SCIENCE?hl=en-US&gl=US&ceid=US:en"),
    ]
    results = []
    errors = []
    headers = {"User-Agent": "NewsPulse-TrendDiscovery/2.0"}
    for origin, url in feeds:
        try:
            r = requests.get(url, timeout=9, headers=headers)
            r.raise_for_status()
            root = ET.fromstring(r.content)
            for it in root.findall(".//item"):
                raw_t = (it.findtext("title") or "").strip()
                pub_ts = parse_pubdate(it.findtext("pubDate") or "", now)
                src = (it.findtext("source") or "").strip()
                clean_t = raw_t.rsplit(" - ", 1)[0].strip() if " - " in raw_t else raw_t
                if clean_t and pub_ts >= cutoff:
                    results.append({
                        "topic": clean_t,
                        "context": clean_t,
                        "origin": origin,
                        "traffic": 0,
                        "hn_points": 0,
                        "hn_comments": 0,
                        "mentions": 1,
                        "sources": [src] if src else [],
                        "pub_ts": int(pub_ts),
                    })
        except Exception as e:
            errors.append(f"{origin}: {e}")
    return results, errors


def _fetch_hn_48h(now: float, cutoff: float) -> tuple[list[dict], list[str]]:
    url = f"https://hn.algolia.com/api/v1/search?tags=story&numericFilters=created_at_i>{int(cutoff)}&hitsPerPage=60"
    results = []
    errors = []
    try:
        r = requests.get(url, timeout=9, headers={"User-Agent": "NewsPulse-TrendDiscovery/2.0"})
        r.raise_for_status()
        for h in r.json().get("hits", []):
            title = (h.get("title") or "").strip()
            pts = int(h.get("points") or 0)
            cmts = int(h.get("num_comments") or 0)
            ts = int(h.get("created_at_i") or now)
            if title and pts >= 40:
                results.append({
                    "topic": title,
                    "context": title,
                    "origin": "hn_algolia_48h",
                    "traffic": 0,
                    "hn_points": pts,
                    "hn_comments": cmts,
                    "mentions": 1,
                    "sources": ["Hacker News"],
                    "pub_ts": ts,
                })
    except Exception as e:
        errors.append(f"hn_algolia_48h: {e}")
    return results, errors


# ── Trend Snapshot Persistence & Growth Tracking (SQLite news.db) ────────────

def _has_db_backing() -> bool:
    return db_adapter.is_turso_enabled() or Path(os.environ.get("DB_PATH", str(DB_PATH))).exists()


def _persist_and_load_window_trends(fresh_trends: list[dict], now: float, cutoff: float) -> list[dict]:
    """Upsert newly discovered trends into news.db / Turso preserving previous snapshots
    for growth computation, prune >48h entries, and return the active 48h pool."""
    conn = _connect_db()
    now_i = int(now)
    cutoff_i = int(cutoff)

    try:
        conn.execute(
            "DELETE FROM discovered_trends WHERE pub_ts < ? AND last_seen_at < ?",
            (cutoff_i, cutoff_i),
        )

        # Load existing window rows in ONE query instead of 1 SELECT per trend (huge speedup on Turso)
        existing_map: dict[str, dict] = {}
        for er in conn.execute(
            "SELECT trend_key, traffic, hn_points, mentions, first_seen_at, sources_json "
            "FROM discovered_trends WHERE pub_ts >= ? OR last_seen_at >= ?",
            (cutoff_i, cutoff_i),
        ).fetchall():
            existing_map[er["trend_key"]] = dict(er)

        upsert_rows = []
        for tr in fresh_trends:
            key_raw = f"{tr['origin']}::{tr['topic'].lower().strip()}"
            trend_key = hashlib.sha256(key_raw.encode("utf-8")).hexdigest()[:32]
            existing = existing_map.get(trend_key)

            merged_sources = set(tr.get("sources") or [])
            if existing:
                try:
                    merged_sources.update(json.loads(existing.get("sources_json") or "[]"))
                except Exception:
                    pass
                prev_traffic = int(existing.get("traffic") or 0)
                prev_hn_points = int(existing.get("hn_points") or 0)
                prev_mentions = int(existing.get("mentions") or 1)
                first_seen = int(existing.get("first_seen_at") or now_i)
            else:
                prev_traffic = int(tr.get("traffic") or 0)
                prev_hn_points = int(tr.get("hn_points") or 0)
                prev_mentions = int(tr.get("mentions") or 1)
                first_seen = now_i

            upsert_rows.append((
                trend_key,
                tr["topic"],
                tr["origin"],
                int(tr.get("traffic") or 0),
                prev_traffic,
                int(tr.get("hn_points") or 0),
                prev_hn_points,
                int(tr.get("hn_comments") or 0),
                int(tr.get("mentions") or 1),
                prev_mentions,
                json.dumps(sorted(merged_sources)),
                tr.get("context") or tr["topic"],
                int(tr.get("pub_ts") or now_i),
                first_seen,
                now_i,
            ))

        if upsert_rows:
            conn.executemany(
                """
                INSERT INTO discovered_trends (
                    trend_key, topic, origin, traffic, prev_traffic,
                    hn_points, prev_hn_points, hn_comments, mentions, prev_mentions,
                    sources_json, context, pub_ts, first_seen_at, last_seen_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(trend_key) DO UPDATE SET
                    traffic        = MAX(discovered_trends.traffic, excluded.traffic),
                    prev_traffic   = excluded.prev_traffic,
                    hn_points      = MAX(discovered_trends.hn_points, excluded.hn_points),
                    prev_hn_points = excluded.prev_hn_points,
                    hn_comments    = MAX(discovered_trends.hn_comments, excluded.hn_comments),
                    mentions       = MAX(discovered_trends.mentions, excluded.mentions),
                    prev_mentions  = excluded.prev_mentions,
                    sources_json   = excluded.sources_json,
                    context        = excluded.context,
                    pub_ts         = MAX(discovered_trends.pub_ts, excluded.pub_ts),
                    last_seen_at   = excluded.last_seen_at
                """,
                upsert_rows,
            )

        conn.commit()
        rows = conn.execute(
            """
            SELECT topic, origin, traffic, prev_traffic, hn_points, prev_hn_points,
                   hn_comments, mentions, prev_mentions, sources_json, context,
                   pub_ts, first_seen_at, last_seen_at
            FROM discovered_trends
            WHERE pub_ts >= ? OR last_seen_at >= ?
            ORDER BY last_seen_at DESC, pub_ts DESC
            """,
            (cutoff_i, cutoff_i),
        ).fetchall()

        out = []
        for r in rows:
            try:
                srcs = json.loads(r["sources_json"] or "[]")
            except Exception:
                srcs = []
            out.append({
                "topic": r["topic"],
                "origin": r["origin"],
                "traffic": int(r["traffic"] or 0),
                "prev_traffic": int(r["prev_traffic"] or 0),
                "hn_points": int(r["hn_points"] or 0),
                "prev_hn_points": int(r["prev_hn_points"] or 0),
                "hn_comments": int(r["hn_comments"] or 0),
                "mentions": int(r["mentions"] or 1),
                "prev_mentions": int(r["prev_mentions"] or 1),
                "sources": srcs,
                "context": r["context"] or r["topic"],
                "pub_ts": int(r["pub_ts"] or now_i),
                "first_seen_at": int(r["first_seen_at"] or now_i),
                "last_seen_at": int(r["last_seen_at"] or now_i),
            })
        return out
    finally:
        conn.close()


# ── Semantic Matching, Ranking & Event Deduplication ─────────────────────────

def _load_db_articles(limit: int = 100) -> list[dict]:
    if not _has_db_backing():
        return []
    conn = _connect_db()
    try:
        rows = conn.execute(
            "SELECT id, title, url, time, score, author, source FROM headlines ORDER BY time DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def rank_trending_stories(db_articles: list[dict], window_trends: list[dict], now: float | None = None) -> list[dict]:
    """Match discovered trends against verified DB headlines, score, and deduplicate events."""
    if now is None:
        now = time.time()
    if not db_articles or not window_trends:
        return []

    # Compute document frequency across existing headlines for IDF specificity
    df: dict[str, int] = {}
    for a in db_articles:
        for tok in set(normalize_tokens(a.get("title") or "")):
            df[tok] = df.get(tok, 0) + 1
    total_docs = max(1, len(db_articles))
    idf = {tok: math.log((total_docs + 1) / (cnt + 0.5)) + 1.0 for tok, cnt in df.items()}

    candidates = []

    for a in db_articles:
        a_title = a.get("title") or ""
        a_toks = set(normalize_tokens(a_title))
        a_url_words = re.sub(r"[^a-z0-9]+", " ", urllib.parse.urlparse(a.get("url") or "").path.lower())
        a_url_toks = set(normalize_tokens(a_url_words))
        a_ents = extract_entities(a_title)
        if not a_toks:
            continue

        best_match = 0.0
        best_topic = ""
        matched_origins: set[str] = set()
        matched_sources: set[str] = {a.get("source") or "HN"}
        observed_gt_traffic = 0
        observed_hn_pts = 0
        observed_hn_cmts = 0
        growth_delta = 0
        internet_mentions = 0
        latest_trend_ts = int(a.get("time") or now)

        for tr in window_trends:
            t_ctx = tr.get("context") or tr.get("topic") or ""
            t_toks = set(normalize_tokens(t_ctx))
            t_ents = extract_entities(t_ctx)
            if not t_toks:
                continue

            common = a_toks & t_toks
            url_common = (a_url_toks & t_toks) - common
            ent_common = a_ents & t_ents

            # Concept alignment ONLY on non-entity tokens so an entity cannot double-count itself
            a_non_ent_grps = concept_groups_for((a_toks | a_url_toks) - ent_common)
            t_non_ent_grps = concept_groups_for(t_toks - ent_common)
            distinct_grp_common = a_non_ent_grps & t_non_ent_grps

            non_ent_common = common - ent_common
            idf_overlap = sum(idf.get(t, 1.5) for t in common) + 0.35 * sum(idf.get(t, 1.2) for t in url_common)
            min_len = max(1, min(len(a_toks), len(t_toks)))
            overlap_ratio = len(common) / min_len
            seq_ratio = SequenceMatcher(None, a_title.lower(), (tr.get("topic") or "").lower()).ratio()

            is_exact_or_near = seq_ratio >= 0.62
            is_multi_token = (len(common) >= 3 and idf_overlap >= 8.0 and overlap_ratio >= 0.34)
            is_strong_two_token = (len(common) >= 2 and idf_overlap >= 7.2 and overlap_ratio >= 0.45)
            is_entity_plus_context = (
                len(ent_common) >= 1
                and (
                    (len(non_ent_common) >= 2 and idf_overlap >= 7.2)
                    or (len(non_ent_common) >= 1 and len(distinct_grp_common) >= 1 and idf_overlap >= 6.8)
                )
            )
            is_google_trend_direct = (
                str(tr.get("origin", "")).startswith("google_trends_")
                and len(common) >= 2
                and idf_overlap >= 5.2
            )

            if is_exact_or_near or is_multi_token or is_strong_two_token or is_entity_plus_context or is_google_trend_direct:
                match_score = (
                    idf_overlap
                    + len(ent_common) * 1.8
                    + len(distinct_grp_common) * 0.9
                    + seq_ratio * 3.5
                )
                internet_mentions += int(tr.get("mentions") or 1)
                matched_origins.add(tr["origin"])
                matched_sources.update(tr.get("sources") or [])
                observed_gt_traffic = max(observed_gt_traffic, int(tr.get("traffic") or 0))
                observed_hn_pts = max(observed_hn_pts, int(tr.get("hn_points") or 0))
                observed_hn_cmts = max(observed_hn_cmts, int(tr.get("hn_comments") or 0))
                latest_trend_ts = max(latest_trend_ts, int(tr.get("pub_ts") or now))

                # Observed growth across snapshots
                t_delta = max(0, int(tr.get("traffic") or 0) - int(tr.get("prev_traffic") or 0))
                h_delta = max(0, int(tr.get("hn_points") or 0) - int(tr.get("prev_hn_points") or 0))
                growth_delta = max(growth_delta, t_delta + h_delta)

                if match_score > best_match:
                    best_match = match_score
                    best_topic = tr.get("topic") or ""

        if internet_mentions <= 0:
            continue

        pub_ts = int(a.get("time") or now)
        age_hours = max(1.0, (now - pub_ts) / 3600.0)
        db_score = int(a.get("score") or 0)

        # Multi-factor ranking components (clearly separated from raw observed metrics)
        effective_hn = max(observed_hn_pts, db_score if (a.get("source") == "HN") else 0)
        popularity_comp = math.log1p(observed_gt_traffic) * 2.4 + math.log1p(effective_hn + 2 * observed_hn_cmts) * 3.8
        velocity = (effective_hn + 2 * observed_hn_cmts) / max(1.5, age_hours)
        growth_comp = math.log1p(growth_delta) * 1.5 + math.log1p(velocity) * 2.8
        momentum_comp = len(matched_origins) * 3.5
        coverage_comp = math.log1p(internet_mentions) * 4.5
        diversity_comp = len(matched_sources) * 3.0
        recency_comp = max(0.2, 1.0 - (age_hours / 60.0)) * 10.0
        match_conf = min(1.0, best_match / 14.0)
        relevance_comp = match_conf * 10.0

        ranking_score = round(
            popularity_comp + growth_comp + momentum_comp + coverage_comp + diversity_comp + recency_comp + relevance_comp,
            2,
        )

        domain = _extract_domain(a.get("url") or "")
        source_name = a.get("source") or (
            "TechCrunch" if "techcrunch.com" in domain else
            "The Verge" if "theverge.com" in domain else
            "Ars Technica" if "arstechnica.com" in domain else
            "HN"
        )
        category = _infer_category(a_title, source_name)
        window_bucket = "today" if age_hours <= 24.0 else "yesterday"

        candidates.append({
            "_toks": a_toks,
            "_ents": a_ents,
            "_sources": set(matched_sources),
            "_matched_db_articles": 1,
            "article": {
                "id": a["id"],
                "title": a_title,
                "url": a.get("url") or f"https://news.ycombinator.com/item?id={a['id']}",
                "time": pub_ts,
                "score": db_score,
                "author": a.get("author") or "Unknown",
                "source": source_name,
                "domain": domain,
            },
            "category": category,
            "trend": {
                "topic": best_topic,
                "window_bucket": window_bucket,
                "trend_source_types": sorted(matched_origins),
                "related_sources": sorted(matched_sources),
                "actual_metrics": {
                    "google_trends_traffic": observed_gt_traffic if observed_gt_traffic > 0 else None,
                    "hn_points": effective_hn if effective_hn > 0 else None,
                    "hn_comments": observed_hn_cmts if observed_hn_cmts > 0 else None,
                    "internet_mentions": internet_mentions,
                    "unique_sources": len(matched_sources),
                    "matched_db_articles": 1,
                    "observed_growth_delta": growth_delta if growth_delta > 0 else None,
                },
                "estimated_scores": {
                    "is_estimated": True,
                    "score_basis": "weighted_ranking_estimate",
                    "ranking_score": ranking_score,
                    "popularity_component": round(popularity_comp, 2),
                    "growth_component": round(growth_comp, 2),
                    "momentum_component": round(momentum_comp, 2),
                    "coverage_component": round(coverage_comp, 2),
                    "diversity_component": round(diversity_comp, 2),
                    "recency_relevance_component": round(recency_comp + relevance_comp, 2),
                    "match_confidence": round(match_conf, 3),
                },
                "latest_trend_ts": latest_trend_ts,
            },
        })

    candidates.sort(key=lambda item: item["trend"]["estimated_scores"]["ranking_score"], reverse=True)

    # Event-level deduplication: prevent duplicate events appearing under different headlines
    selected = []
    for cand in candidates:
        is_duplicate_event = False
        for chosen in selected:
            shared_toks = cand["_toks"] & chosen["_toks"]
            union_toks = cand["_toks"] | chosen["_toks"]
            jaccard = len(shared_toks) / max(1, len(union_toks))
            shared_ents = cand["_ents"] & chosen["_ents"]
            seq = SequenceMatcher(None, cand["article"]["title"].lower(), chosen["article"]["title"].lower()).ratio()
            same_cyber_monday = ("cyber" in shared_toks and "monday" in shared_toks)
            same_topic = (
                bool(cand["trend"]["topic"])
                and cand["trend"]["topic"].lower() == chosen["trend"]["topic"].lower()
                and len(shared_ents) >= 1
            )
            same_event = (
                same_cyber_monday
                or same_topic
                or jaccard >= 0.30
                or seq >= 0.50
                or (len(shared_ents) >= 1 and len(shared_toks - shared_ents) >= 1 and jaccard >= 0.20)
            )
            if same_event:
                chosen["_sources"].update(cand["_sources"])
                chosen["_matched_db_articles"] += 1
                chosen["trend"]["related_sources"] = sorted(chosen["_sources"])
                chosen["trend"]["actual_metrics"]["unique_sources"] = len(chosen["_sources"])
                chosen["trend"]["actual_metrics"]["matched_db_articles"] = chosen["_matched_db_articles"]
                is_duplicate_event = True
                break

        if not is_duplicate_event:
            selected.append(cand)
            if len(selected) >= MAX_TOP_STORIES:
                break

    final_stories = []
    for rank_idx, item in enumerate(selected, 1):
        item.pop("_toks", None)
        item.pop("_ents", None)
        item.pop("_sources", None)
        item.pop("_matched_db_articles", None)
        item["rank"] = rank_idx
        final_stories.append(item)

    return final_stories


# ── Cache & Background Scheduler ─────────────────────────────────────────────

def _load_db_cache() -> dict | None:
    if not _has_db_backing():
        return None
    conn = _connect_db()
    try:
        row = conn.execute("SELECT payload_json, updated_at FROM top_stories_cache WHERE id = 1").fetchone()
        if not row:
            return None
        payload = json.loads(row["payload_json"])
        payload["cached"] = True
        return payload
    except Exception:
        return None
    finally:
        conn.close()


def _save_db_cache(payload: dict, now: float):
    conn = _connect_db()
    try:
        conn.execute(
            """
            INSERT INTO top_stories_cache (id, payload_json, updated_at)
            VALUES (1, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                payload_json = excluded.payload_json,
                updated_at   = excluded.updated_at
            """,
            (json.dumps(payload), int(now)),
        )
        conn.commit()
    finally:
        conn.close()


def refresh_top_stories(force: bool = False) -> dict:
    """Run live trend discovery, match against verified news.db articles, rank, and cache."""
    global _cached_payload, _last_fetch_ts

    now = time.time()
    with _lock:
        if not force and _cached_payload:
            ttl = TREND_CACHE_TTL if _cached_payload.get("status") == "ok" else DEGRADED_RETRY_TTL
            if (now - _last_fetch_ts) < ttl:
                out = _filter_to_verified_db_stories(dict(_cached_payload))
                out["cached"] = True
                return out
        if force and _cached_payload and _cached_payload.get("status") == "ok" and (now - _last_fetch_ts) < MANUAL_REFRESH_COOLDOWN:
            out = _filter_to_verified_db_stories(dict(_cached_payload))
            out["cached"] = True
            out["cooldown_active"] = True
            return out

    cutoff = now - ROLLING_WINDOW_SECONDS

    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        f_gt = pool.submit(_fetch_google_trends, now, cutoff)
        f_gn = pool.submit(_fetch_google_news, now, cutoff)
        f_hn = pool.submit(_fetch_hn_48h, now, cutoff)
        gt_trends, gt_errors = f_gt.result()
        gn_trends, gn_errors = f_gn.result()
        hn_trends, hn_errors = f_hn.result()

    all_errors = gt_errors + gn_errors + hn_errors
    fresh_trends = gt_trends + gn_trends + hn_trends

    source_summary = {
        "google_trends": {"count": len(gt_trends), "ok": len(gt_errors) < len(TREND_GEOS)},
        "google_news": {"count": len(gn_trends), "ok": len(gn_errors) < 4},
        "hn_algolia_48h": {"count": len(hn_trends), "ok": len(hn_errors) == 0},
    }

    # Persist into 48h SQLite pool and retrieve full 48h active trend window
    window_trends = _persist_and_load_window_trends(fresh_trends, now, cutoff)
    db_articles = _load_db_articles(100)
    stories = rank_trending_stories(db_articles, window_trends, now=now)

    # If all outbound fetches failed and yielded 0 matches, keep last known good cached payload
    if not fresh_trends and not stories:
        fallback = _cached_payload or _load_db_cache()
        if fallback:
            fallback_copy = dict(fallback)
            fallback_copy["status"] = "degraded"
            fallback_copy["cached"] = True
            fallback_copy["source_errors"] = all_errors
            return fallback_copy

    payload = {
        "status": "degraded" if (all_errors and not fresh_trends) else "ok",
        "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "last_updated": int(now),
        "window_hours": 48,
        "count": len(stories),
        "cached": False,
        "discovery_sources": source_summary,
        "source_errors": all_errors,
        "stories": stories,
    }

    with _lock:
        _cached_payload = payload
        _last_fetch_ts = now

    _save_db_cache(payload, now)
    return payload


def _filter_to_verified_db_stories(payload: dict) -> dict:
    """Guarantee cached stories still exist in the live `headlines` table of news.db / Turso."""
    stories = payload.get("stories")
    if not stories or not _has_db_backing():
        return payload
    conn = _connect_db()
    try:
        valid_ids = {r["id"] for r in conn.execute("SELECT id FROM headlines").fetchall()}
    finally:
        conn.close()
    filtered = [s for s in stories if (s.get("article") or {}).get("id") in valid_ids]
    if len(filtered) == len(stories):
        return payload
    out = dict(payload)
    for idx, s in enumerate(filtered, 1):
        s["rank"] = idx
    out["stories"] = filtered
    out["count"] = len(filtered)
    return out


def get_top_stories(force_refresh: bool = False) -> dict:
    """Fast read helper for API requests; returns fresh cache or triggers discovery."""
    global _cached_payload, _last_fetch_ts
    now = time.time()
    if not force_refresh:
        with _lock:
            if _cached_payload:
                ttl = TREND_CACHE_TTL if _cached_payload.get("status") == "ok" else DEGRADED_RETRY_TTL
                if (now - _last_fetch_ts) < ttl:
                    out = _filter_to_verified_db_stories(dict(_cached_payload))
                    out["cached"] = True
                    return out
        disk_cache = _load_db_cache()
        if disk_cache:
            disk_ttl = TREND_CACHE_TTL if disk_cache.get("status") == "ok" else DEGRADED_RETRY_TTL
            if (now - int(disk_cache.get("last_updated") or 0)) < disk_ttl:
                disk_cache = _filter_to_verified_db_stories(disk_cache)
                with _lock:
                    _cached_payload = disk_cache
                    _last_fetch_ts = float(disk_cache.get("last_updated") or now)
                return disk_cache
    return refresh_top_stories(force=force_refresh)


def _poller_loop():
    time.sleep(2)
    while True:
        try:
            res = refresh_top_stories(force=False)
            print(f"[trends] updated top stories: count={res.get('count', 0)} status={res.get('status')}")
        except Exception as e:
            print("[trends] poller error:", e)
        time.sleep(TREND_CACHE_TTL)


def start_trends_poller():
    init_trend_tables()
    global _poller_started
    if _poller_started:
        return
    _poller_started = True
    threading.Thread(target=_poller_loop, daemon=True).start()
