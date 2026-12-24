"""Phase 3: Smart Notification Preferences, Quiet Hours, Digests & Sender Enforcement.

Stores per-user notification preferences and inbox/queue rows in SQLite (reusing news.db
via auth_backend.get_db_path() and auth_backend._db_lock). Enforces:
  - Channel switches (email_enabled, in_app_enabled)
  - Topic filters (ai, startups, venture, security, crypto, openai)
  - Priority filter (all vs important only)
  - Delivery frequency (instant, daily digest, weekly digest)
  - Quiet hours evaluated in the user's validated IANA time zone (DST-aware)
"""

import datetime
import hashlib
import json
import re
import threading
import time
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import auth_backend
import email_service

AVAILABLE_TOPICS = [
    {"id": "ai", "label": "AI & Machine Learning"},
    {"id": "startups", "label": "Startups"},
    {"id": "venture", "label": "Venture & Funding"},
    {"id": "security", "label": "Security"},
    {"id": "crypto", "label": "Crypto & Bitcoin"},
    {"id": "openai", "label": "OpenAI & LLMs"},
]
ALLOWED_TOPIC_IDS = {t["id"] for t in AVAILABLE_TOPICS}
DEFAULT_TOPICS = ["ai", "startups", "venture", "security", "openai"]
ALLOWED_FREQUENCIES = ("instant", "daily", "weekly")
ALLOWED_PRIORITIES = ("all", "important")

DAILY_SECONDS = 86400
WEEKLY_SECONDS = 7 * 86400
_HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")

_TOPIC_KEYWORDS = {
    "openai": ["openai", "chatgpt", "altman", "sora", "o1", "o3", "gpt-"],
    "ai": ["ai", "llm", "gpt", "claude", "gemini", "deepmind", "machine learning", "anthropic", "neural", "model"],
    "startups": ["startup", "startups", "founder", "founders", "incubator", "accelerator", "y combinator", "yc", "stealth"],
    "venture": ["venture", "funding", "raises", "raised", "fundraise", "valuation", "series a", "series b", "seed round", "ipo", "acquisition", "acquires", "sequoia", "a16z"],
    "security": ["security", "vulnerability", "cve", "hack", "breach", "exploit", "malware", "ransomware", "zero-day", "patch", "phishing", "quantum"],
    "crypto": ["crypto", "bitcoin", "btc", "ethereum", "eth", "solana", "sol", "blockchain", "xrp", "defi", "hyperliquid"],
}

_IMPORTANT_KEYWORDS = (
    "breaking", "critical", "zero-day", "cve-", "breach", "hacked", "exploit", "ransomware",
    "emergency", "outage", "surge", "crash", "urgent", "important", "major",
)

_flusher_started = False
_flusher_lock = threading.Lock()


def default_preferences() -> dict:
    return {
        "email_enabled": True,
        "in_app_enabled": True,
        "topics": list(DEFAULT_TOPICS),
        "frequency": "instant",
        "priority": "all",
        "quiet_enabled": False,
        "quiet_start": "22:00",
        "quiet_end": "07:00",
        "timezone": "UTC",
        "last_digest_sent_at": 0,
    }


def _row_to_prefs(row) -> dict:
    if not row:
        return default_preferences()
    try:
        topics = json.loads(row["topics_json"])
        if not isinstance(topics, list):
            topics = list(DEFAULT_TOPICS)
        topics = [t for t in topics if t in ALLOWED_TOPIC_IDS]
    except Exception:
        topics = list(DEFAULT_TOPICS)
    return {
        "email_enabled": bool(row["email_enabled"]),
        "in_app_enabled": bool(row["in_app_enabled"]),
        "topics": topics,
        "frequency": row["frequency"] if row["frequency"] in ALLOWED_FREQUENCIES else "instant",
        "priority": row["priority"] if row["priority"] in ALLOWED_PRIORITIES else "all",
        "quiet_enabled": bool(row["quiet_enabled"]),
        "quiet_start": row["quiet_start"],
        "quiet_end": row["quiet_end"],
        "timezone": row["timezone"],
        "last_digest_sent_at": int(row["last_digest_sent_at"] or 0),
        "updated_at": int(row["updated_at"] or 0),
    }


def validate_preferences(payload: dict) -> tuple[bool, dict, str]:
    if not isinstance(payload, dict):
        return False, {}, "Invalid preferences payload."

    def _to_bool(val, field_name):
        if not isinstance(val, bool):
            raise ValueError(f"{field_name} must be true or false.")
        return val

    try:
        email_enabled = _to_bool(payload.get("email_enabled", True), "email_enabled")
        in_app_enabled = _to_bool(payload.get("in_app_enabled", True), "in_app_enabled")
        quiet_enabled = _to_bool(payload.get("quiet_enabled", False), "quiet_enabled")
    except ValueError as exc:
        return False, {}, str(exc)

    raw_topics = payload.get("topics", DEFAULT_TOPICS)
    if not isinstance(raw_topics, list):
        return False, {}, "Topics must be a list."
    clean_topics = []
    seen = set()
    for t in raw_topics:
        if not isinstance(t, str):
            return False, {}, "Each topic must be a string."
        slug = t.strip().lower()
        if slug not in ALLOWED_TOPIC_IDS:
            return False, {}, f"Unsupported topic: {t}"
        if slug not in seen:
            seen.add(slug)
            clean_topics.append(slug)

    frequency = str(payload.get("frequency", "instant")).strip().lower()
    if frequency not in ALLOWED_FREQUENCIES:
        return False, {}, "Frequency must be instant, daily, or weekly."

    priority = str(payload.get("priority", "all")).strip().lower()
    if priority not in ALLOWED_PRIORITIES:
        return False, {}, "Priority must be all or important."

    quiet_start = str(payload.get("quiet_start", "22:00")).strip()
    quiet_end = str(payload.get("quiet_end", "07:00")).strip()
    if not _HHMM_RE.match(quiet_start) or not _HHMM_RE.match(quiet_end):
        return False, {}, "Quiet hours must use 24-hour HH:MM format."

    tz_name = str(payload.get("timezone", "UTC")).strip()
    if not tz_name or len(tz_name) > 80:
        return False, {}, "Please choose a valid time zone."
    try:
        ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, ValueError, KeyError):
        return False, {}, f"Unknown time zone: {tz_name}"

    return True, {
        "email_enabled": email_enabled,
        "in_app_enabled": in_app_enabled,
        "topics": clean_topics,
        "frequency": frequency,
        "priority": priority,
        "quiet_enabled": quiet_enabled,
        "quiet_start": quiet_start,
        "quiet_end": quiet_end,
        "timezone": tz_name,
    }, ""


def get_preferences(user_id: int) -> dict:
    with auth_backend._db_lock:
        conn = auth_backend._connect()
        try:
            row = conn.execute(
                "SELECT * FROM user_notification_prefs WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            return _row_to_prefs(row)
        finally:
            conn.close()


def save_preferences(user_id: int, payload: dict) -> tuple[int, dict]:
    ok, clean, err = validate_preferences(payload)
    if not ok:
        return 400, {"error": err}

    now = int(time.time())
    with auth_backend._db_lock:
        conn = auth_backend._connect()
        try:
            exists = conn.execute("SELECT id FROM users WHERE id = ?", (user_id,)).fetchone()
            if not exists:
                return 404, {"error": "Account not found."}
            conn.execute(
                """
                INSERT INTO user_notification_prefs
                    (user_id, email_enabled, in_app_enabled, topics_json, frequency,
                     priority, quiet_enabled, quiet_start, quiet_end, timezone, last_digest_sent_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    email_enabled = excluded.email_enabled,
                    in_app_enabled = excluded.in_app_enabled,
                    topics_json = excluded.topics_json,
                    frequency = excluded.frequency,
                    priority = excluded.priority,
                    quiet_enabled = excluded.quiet_enabled,
                    quiet_start = excluded.quiet_start,
                    quiet_end = excluded.quiet_end,
                    timezone = excluded.timezone,
                    updated_at = excluded.updated_at
                """,
                (
                    user_id,
                    int(clean["email_enabled"]),
                    int(clean["in_app_enabled"]),
                    json.dumps(clean["topics"]),
                    clean["frequency"],
                    clean["priority"],
                    int(clean["quiet_enabled"]),
                    clean["quiet_start"],
                    clean["quiet_end"],
                    clean["timezone"],
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM user_notification_prefs WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            conn.commit()
            return 200, {
                "ok": True,
                "preferences": _row_to_prefs(row),
                "message": "Notification preferences saved.",
            }
        finally:
            conn.close()


def _parse_minutes(hhmm: str) -> int:
    hh, mm = hhmm.split(":", 1)
    return int(hh) * 60 + int(mm)


def is_in_quiet_hours(prefs: dict, now_ts: Optional[float] = None) -> bool:
    """Return True if now_ts falls inside the user's configured quiet-hours window in their IANA TZ."""
    if not prefs.get("quiet_enabled"):
        return False
    start_s = prefs.get("quiet_start", "22:00")
    end_s = prefs.get("quiet_end", "07:00")
    if not _HHMM_RE.match(start_s) or not _HHMM_RE.match(end_s):
        return False
    start_min = _parse_minutes(start_s)
    end_min = _parse_minutes(end_s)
    if start_min == end_min:
        return False

    ts = time.time() if now_ts is None else now_ts
    try:
        tz = ZoneInfo(prefs.get("timezone") or "UTC")
    except (ZoneInfoNotFoundError, ValueError, KeyError):
        tz = ZoneInfo("UTC")

    local_dt = datetime.datetime.fromtimestamp(ts, tz=tz)
    cur_min = local_dt.hour * 60 + local_dt.minute
    if start_min < end_min:
        return start_min <= cur_min < end_min
    # Overnight window (e.g., 22:00 -> 07:00)
    return cur_min >= start_min or cur_min < end_min


def classify_event(event: dict) -> tuple[list[str], str]:
    """Infer topic slugs and priority ('important' | 'normal') from a notification event."""
    if event.get("topics") and isinstance(event["topics"], list):
        topics = [str(t).strip().lower() for t in event["topics"] if str(t).strip().lower() in ALLOWED_TOPIC_IDS]
    elif event.get("topic"):
        slug = str(event["topic"]).strip().lower()
        topics = [slug] if slug in ALLOWED_TOPIC_IDS else []
    else:
        topics = []

    text = f"{event.get('flow', '')} {event.get('title', '')} {event.get('reply', '')} {event.get('body', '')}".lower()
    if not topics:
        for slug, words in _TOPIC_KEYWORDS.items():
            for w in words:
                if " " in w or "-" in w:
                    if w in text:
                        topics.append(slug)
                        break
                elif re.search(r"\b" + re.escape(w) + r"\b", text):
                    topics.append(slug)
                    break

    explicit_prio = str(event.get("priority", "")).strip().lower()
    if explicit_prio in ("important", "high", "urgent", "critical"):
        priority = "important"
    elif explicit_prio == "normal":
        priority = "normal"
    else:
        is_imp = any(k in text for k in _IMPORTANT_KEYWORDS)
        # Treat large crypto swings (>=5%) as important
        if not is_imp and "crypto alert" in text:
            m = re.search(r"([+-]?\d+(?:\.\d+)?)%", text)
            if m and abs(float(m.group(1))) >= 5.0:
                is_imp = True
        priority = "important" if is_imp else "normal"

    return topics, priority


def _event_fields(event: dict) -> tuple[str, str, str, str]:
    title = str(event.get("title") or "").strip()
    body = str(event.get("body") or event.get("reply") or "").strip()
    if not title:
        for line in body.splitlines():
            if "Headline:" in line:
                title = line.replace("Headline:", "").strip()
                break
        if not title:
            title = (body.splitlines()[0] if body else event.get("flow") or "News Pulse Update").strip()[:120]
    url = str(event.get("url") or "").strip()
    raw_key = str(event.get("event_key") or "").strip()
    if not raw_key:
        raw_key = hashlib.sha256(f"{title}|{body[:200]}|{url}".encode("utf-8")).hexdigest()[:32]
    return title[:180], body[:1000], url[:500], raw_key


def dispatch_event(event: dict, now_ts: Optional[float] = None) -> dict:
    """Evaluate a notification event against every verified user's preferences.

    Returns summary counts: {matched, delivered_email, delivered_in_app, queued}.
    """
    ts = int(time.time() if now_ts is None else now_ts)
    topics, priority = classify_event(event)
    if not topics:
        return {"matched": 0, "delivered_email": 0, "delivered_in_app": 0, "queued": 0}

    title, body, url, event_key = _event_fields(event)
    primary_topic = topics[0]
    stats = {"matched": 0, "delivered_email": 0, "delivered_in_app": 0, "queued": 0}

    email_jobs = []
    with auth_backend._db_lock:
        conn = auth_backend._connect()
        try:
            users = conn.execute(
                """
                SELECT u.id, u.username, u.gmail_raw,
                       p.email_enabled, p.in_app_enabled, p.topics_json,
                       p.frequency, p.priority, p.quiet_enabled, p.quiet_start,
                       p.quiet_end, p.timezone, p.last_digest_sent_at, p.updated_at
                FROM users u
                LEFT JOIN user_notification_prefs p ON p.user_id = u.id
                WHERE u.email_verified = 1
                """
            ).fetchall()

            for u in users:
                prefs = _row_to_prefs(u) if u["topics_json"] is not None else default_preferences()
                if not prefs["email_enabled"] and not prefs["in_app_enabled"]:
                    continue
                user_topics = set(prefs["topics"])
                matched_topics = [t for t in topics if t in user_topics]
                if not matched_topics:
                    continue
                if prefs["priority"] == "important" and priority != "important":
                    continue

                stats["matched"] += 1
                freq = prefs["frequency"]
                in_quiet = is_in_quiet_hours(prefs, ts)
                send_now = (freq == "instant") and (not in_quiet)

                in_app_now = 1 if (send_now and prefs["in_app_enabled"]) else 0
                pending_in_app = 1 if ((not send_now) and prefs["in_app_enabled"]) else 0
                pending_email = 1 if prefs["email_enabled"] else 0

                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO notifications
                        (user_id, topic, priority, title, body, url, event_key,
                         in_app_delivered, email_delivered, pending_in_app, pending_email,
                         is_read, created_at, delivered_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, ?)
                    """,
                    (
                        u["id"], matched_topics[0], priority, title, body, url, event_key,
                        in_app_now, pending_in_app, pending_email, ts,
                        ts if in_app_now else None,
                    ),
                )
                if cur.rowcount == 0:
                    continue  # Duplicate event already handled for this user
                notif_id = cur.lastrowid

                if in_app_now:
                    stats["delivered_in_app"] += 1
                if send_now and prefs["email_enabled"]:
                    email_jobs.append((notif_id, u["gmail_raw"], u["username"], title, body, matched_topics[0], priority, url))
                elif pending_email or pending_in_app:
                    stats["queued"] += 1

            conn.commit()
        finally:
            conn.close()

    # Send emails outside DB lock
    for notif_id, to_email, username, t, b, top, prio, u_url in email_jobs:
        if email_service.send_alert_email(to_email, username, t, b, top, prio, u_url):
            stats["delivered_email"] += 1
            with auth_backend._db_lock:
                conn = auth_backend._connect()
                try:
                    conn.execute(
                        "UPDATE notifications SET email_delivered = 1, pending_email = 0, delivered_at = ? WHERE id = ?",
                        (ts, notif_id),
                    )
                    conn.commit()
                finally:
                    conn.close()

    return stats


def flush_due_notifications(now_ts: Optional[float] = None) -> dict:
    """Deliver deferred quiet-hour alerts and due daily/weekly digests."""
    ts = int(time.time() if now_ts is None else now_ts)
    result = {"users_processed": 0, "instant_flushed": 0, "digests_sent": 0, "in_app_flushed": 0}

    with auth_backend._db_lock:
        conn = auth_backend._connect()
        try:
            users = conn.execute(
                """
                SELECT DISTINCT u.id, u.username, u.gmail_raw,
                       p.email_enabled, p.in_app_enabled, p.topics_json,
                       p.frequency, p.priority, p.quiet_enabled, p.quiet_start,
                       p.quiet_end, p.timezone, p.last_digest_sent_at, p.updated_at
                FROM users u
                JOIN notifications n ON n.user_id = u.id
                LEFT JOIN user_notification_prefs p ON p.user_id = u.id
                WHERE u.email_verified = 1 AND (n.pending_email = 1 OR n.pending_in_app = 1)
                """
            ).fetchall()

            user_batches = []
            for u in users:
                prefs = _row_to_prefs(u) if u["topics_json"] is not None else default_preferences()
                if is_in_quiet_hours(prefs, ts):
                    continue  # Honor quiet hours before flushing anything

                pending = conn.execute(
                    """
                    SELECT id, topic, priority, title, body, url, pending_email, pending_in_app, created_at
                    FROM notifications
                    WHERE user_id = ? AND (pending_email = 1 OR pending_in_app = 1)
                    ORDER BY created_at ASC, id ASC
                    """,
                    (u["id"],),
                ).fetchall()
                if not pending:
                    continue

                freq = prefs["frequency"]
                if freq in ("daily", "weekly"):
                    interval = DAILY_SECONDS if freq == "daily" else WEEKLY_SECONDS
                    last_sent = prefs["last_digest_sent_at"]
                    reference = last_sent if last_sent > 0 else pending[0]["created_at"]
                    if ts - reference < interval:
                        continue

                user_batches.append((dict(u), prefs, [dict(p) for p in pending]))
        finally:
            conn.close()

    for u, prefs, pending in user_batches:
        result["users_processed"] += 1
        freq = prefs["frequency"]
        email_items = [p for p in pending if p["pending_email"]]
        in_app_ids = [p["id"] for p in pending if p["pending_in_app"]]

        delivered_email_ids = []
        if email_items and prefs["email_enabled"]:
            if freq == "instant":
                for p in email_items:
                    if email_service.send_alert_email(
                        u["gmail_raw"], u["username"], p["title"], p["body"], p["topic"], p["priority"], p["url"] or ""
                    ):
                        delivered_email_ids.append(p["id"])
                        result["instant_flushed"] += 1
            else:
                if email_service.send_digest_email(u["gmail_raw"], u["username"], freq, email_items):
                    delivered_email_ids = [p["id"] for p in email_items]
                    result["digests_sent"] += 1

        with auth_backend._db_lock:
            conn = auth_backend._connect()
            try:
                if in_app_ids:
                    placeholders = ",".join("?" for _ in in_app_ids)
                    conn.execute(
                        f"UPDATE notifications SET in_app_delivered = 1, pending_in_app = 0, delivered_at = ? "
                        f"WHERE user_id = ? AND id IN ({placeholders})",
                        [ts, u["id"], *in_app_ids],
                    )
                    result["in_app_flushed"] += len(in_app_ids)
                if delivered_email_ids:
                    placeholders = ",".join("?" for _ in delivered_email_ids)
                    conn.execute(
                        f"UPDATE notifications SET email_delivered = 1, pending_email = 0, delivered_at = ? "
                        f"WHERE user_id = ? AND id IN ({placeholders})",
                        [ts, u["id"], *delivered_email_ids],
                    )
                if freq in ("daily", "weekly") and (delivered_email_ids or in_app_ids):
                    conn.execute(
                        "UPDATE user_notification_prefs SET last_digest_sent_at = ? WHERE user_id = ?",
                        (ts, u["id"]),
                    )
                conn.commit()
            finally:
                conn.close()

    return result


def get_user_inbox(user_id: int, limit: int = 30) -> list[dict]:
    lim = max(1, min(100, int(limit)))
    with auth_backend._db_lock:
        conn = auth_backend._connect()
        try:
            rows = conn.execute(
                """
                SELECT id, topic, priority, title, body, url, is_read, created_at, delivered_at
                FROM notifications
                WHERE user_id = ? AND in_app_delivered = 1
                ORDER BY COALESCE(delivered_at, created_at) DESC, id DESC
                LIMIT ?
                """,
                (user_id, lim),
            ).fetchall()
            return [
                {
                    "id": r["id"],
                    "topic": r["topic"],
                    "priority": r["priority"],
                    "title": r["title"],
                    "body": r["body"],
                    "url": r["url"] or "",
                    "is_read": bool(r["is_read"]),
                    "created_at": r["created_at"],
                    "delivered_at": r["delivered_at"] or r["created_at"],
                }
                for r in rows
            ]
        finally:
            conn.close()


def mark_notifications_read(user_id: int, notification_ids: Optional[list[int]] = None) -> int:
    with auth_backend._db_lock:
        conn = auth_backend._connect()
        try:
            if notification_ids:
                ids = [int(i) for i in notification_ids if str(i).isdigit()]
                if not ids:
                    return 0
                placeholders = ",".join("?" for _ in ids)
                cur = conn.execute(
                    f"UPDATE notifications SET is_read = 1 WHERE user_id = ? AND id IN ({placeholders})",
                    [user_id, *ids],
                )
            else:
                cur = conn.execute(
                    "UPDATE notifications SET is_read = 1 WHERE user_id = ? AND in_app_delivered = 1 AND is_read = 0",
                    (user_id,),
                )
            conn.commit()
            return cur.rowcount
        finally:
            conn.close()


def start_notification_flusher(interval_seconds: int = 60):
    global _flusher_started
    with _flusher_lock:
        if _flusher_started:
            return
        _flusher_started = True

    def _loop():
        while True:
            time.sleep(interval_seconds)
            try:
                flush_due_notifications()
            except Exception as exc:
                print(f"[notifications] flusher error: {exc}")

    threading.Thread(target=_loop, daemon=True).start()
