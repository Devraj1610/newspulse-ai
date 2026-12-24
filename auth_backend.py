"""Phase 1: Authentication, Security, Schema Migrations & Session Management.

Uses SQLite (reusing news.db via DB_PATH) with versioned idempotent migrations,
Argon2id password hashing, Gmail canonical uniqueness, HTTP-only session tokens
(stored only as SHA-256 hashes), CSRF tokens, single-use verification/reset
tokens, and persistent sliding-window rate limiting.
"""

import hashlib
import hmac
import io
import os
import re
import secrets
import sqlite3
import threading
import time
from pathlib import Path
from typing import Optional

import requests
from argon2 import PasswordHasher, Type
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
from PIL import Image, ImageOps, UnidentifiedImageError

import db_adapter
import email_service

_DEFAULT_DB_PATH = str(Path(__file__).parent / "news.db")
_DEFAULT_AVATAR_DIR = str(Path(__file__).parent / "uploads" / "avatars")
_db_lock = threading.Lock()

# Avatar upload limits & constraints (Phase 2)
MAX_AVATAR_BYTES = 2 * 1024 * 1024  # 2 MB
AVATAR_SIZE_PX = 256
_AVATAR_FILENAME_RE = re.compile(r"^[a-f0-9]{32}\.webp$")
_ALLOWED_IMAGE_FORMATS = {"JPEG", "PNG", "WEBP"}
Image.MAX_IMAGE_PIXELS = 25_000_000  # guard against decompression bombs

# Argon2id configuration (OWASP-recommended baseline)
_ph = PasswordHasher(time_cost=2, memory_cost=65536, parallelism=2, hash_len=32, salt_len=16, type=Type.ID)
_DUMMY_HASH = _ph.hash("DummyPasswordForTimingMitigation!9876")

# Generic user-facing messages (prevent account enumeration)
MSG_REGISTER_GENERIC = (
    "If this Gmail address is eligible, we've sent an email with next steps. "
    "Please check your inbox."
)
MSG_LOGIN_GENERIC = "Invalid email or password, or account not yet verified."
MSG_FORGOT_GENERIC = "If an account exists for that Gmail address, we've sent a password reset link."
MSG_RESEND_GENERIC = "If an unverified account exists for that Gmail address, we've sent a confirmation link."
MSG_VERIFY_INVALID = "This verification link is invalid or has expired."
MSG_RESET_INVALID = "This password reset link is invalid or has expired."
MSG_RATE_LIMITED = "Too many requests. Please wait a moment and try again."

# Bundled common/breached passwords (checked offline; normalized lowercase)
_COMMON_PASSWORDS = {
    "password", "password1", "password12", "password123", "password1234",
    "password123!", "password@123", "p@ssw0rd1234", "qwertyuiop12", "qwerty123456",
    "123456789012", "1234567890123", "012345678901", "111111111111", "000000000000",
    "aaaaaaaaaaaa", "letmein12345", "welcome12345", "admin1234567", "iloveyou1234",
    "sunshine1234", "monkey123456", "football1234", "baseball1234", "dragon123456",
    "princess1234", "trustno11234", "superman1234", "batman123456", "master123456",
    "shadow123456", "qwertyqwerty", "abc123abc123", "passw0rd1234", "changeme1234",
    "secret123456", "default12345", "login1234567", "access123456", "freedom12345",
    "whatever1234", "charlie12345", "michael12345", "jessica12345", "ashley123456",
    "123123123123", "123412341234", "1q2w3e4r5t6y", "zaq12wsx3edc", "asdfghjkl123",
    "newspulse123", "newspulse2026", "google123456", "gmail1234567", "correcthorse",
    "correcthorsebatterystaple", "thisismypassword", "mynewpassword", "testpassword",
    "strongpassword", "securepassword", "passwordpassword", "qwertyuiopasdf",
}

# Rate limit defaults: action -> (max_requests, window_seconds)
RATE_LIMIT_RULES = {
    "register_ip": (12, 300),
    "register_email": (5, 900),
    "login_ip": (15, 300),
    "login_email": (8, 900),
    "forgot_ip": (8, 900),
    "forgot_email": (4, 900),
    "reset_ip": (12, 900),
    "verify_ip": (20, 900),
    "resend_ip": (8, 900),
    "resend_email": (4, 900),
    "avatar_ip": (20, 300),
    "avatar_user": (12, 300),
    "profile_user": (30, 300),
    "password_change_user": (8, 900),
}

_GMAIL_LOCAL_RE = re.compile(r"^[a-z0-9.+]+$")
_EMAIL_LOCAL_RE = re.compile(r"^[a-z0-9.!#$%&'*+/=?^_`{|}~-]+$")
_DOMAIN_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")
_GOOGLE_CONSUMER_DOMAINS = {"gmail.com", "googlemail.com"}


def require_email_verification() -> bool:
    """When False (default), signup logs the user in immediately and login does not wait for email verification."""
    return os.environ.get("REQUIRE_EMAIL_VERIFICATION", "false").strip().lower() in ("1", "true", "yes")


def min_password_length() -> int:
    """Configurable minimum password length (default 1 = any non-empty password; set 12 for strict policy)."""
    raw = os.environ.get("MIN_PASSWORD_LENGTH", "1").strip()
    try:
        return max(1, min(128, int(raw)))
    except ValueError:
        return 1


def get_db_path() -> str:
    return os.environ.get("DB_PATH", _DEFAULT_DB_PATH)


def get_avatar_dir() -> Path:
    raw = os.environ.get("AVATAR_DIR", _DEFAULT_AVATAR_DIR)
    p = Path(raw)
    if not p.is_absolute():
        p = Path(__file__).parent / p
    return p.resolve()


def _session_ttl() -> int:
    return int(os.environ.get("SESSION_TTL_SECONDS", 604800))


def _verify_ttl() -> int:
    return int(os.environ.get("VERIFY_TOKEN_TTL_SECONDS", 86400))


def _reset_ttl() -> int:
    return int(os.environ.get("RESET_TOKEN_TTL_SECONDS", 3600))


def _connect():
    conn = db_adapter.connect(get_db_path(), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _hash_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def _hash_ip(ip: str) -> str:
    return hashlib.sha256((ip or "unknown").encode("utf-8")).hexdigest()[:32]


# ── Versioned Migrations ─────────────────────────────────────────────────────
def _migration_001_auth_core(conn: sqlite3.Connection):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS users (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            username          TEXT NOT NULL,
            gmail_raw         TEXT NOT NULL,
            gmail_canonical   TEXT NOT NULL UNIQUE,
            password_hash     TEXT NOT NULL,
            email_verified    INTEGER NOT NULL DEFAULT 0,
            email_verified_at INTEGER,
            created_at        INTEGER NOT NULL,
            updated_at        INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sessions (
            id_hash      TEXT PRIMARY KEY,
            user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            csrf_token   TEXT NOT NULL,
            created_at   INTEGER NOT NULL,
            expires_at   INTEGER NOT NULL,
            last_seen_at INTEGER NOT NULL,
            ip_hash      TEXT,
            user_agent   TEXT
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sessions_user ON sessions(user_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sessions_expires ON sessions(expires_at)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS auth_tokens (
            token_hash TEXT PRIMARY KEY,
            user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            purpose    TEXT NOT NULL CHECK (purpose IN ('verify_email', 'reset_password')),
            expires_at INTEGER NOT NULL,
            used_at    INTEGER,
            created_at INTEGER NOT NULL
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_auth_tokens_user ON auth_tokens(user_id, purpose)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_auth_tokens_expires ON auth_tokens(expires_at)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS rate_limits (
            bucket_key   TEXT PRIMARY KEY,
            count        INTEGER NOT NULL,
            window_start INTEGER NOT NULL,
            blocked_until INTEGER
        )
        """
    )


def _migration_002_user_profile(conn: sqlite3.Connection):
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(users)").fetchall()}
    if "avatar_filename" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN avatar_filename TEXT")
    if "avatar_mime" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN avatar_mime TEXT")
    if "avatar_updated_at" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN avatar_updated_at INTEGER")


def _migration_003_smart_notifications(conn: sqlite3.Connection):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS user_notification_prefs (
            user_id             INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            email_enabled       INTEGER NOT NULL DEFAULT 1,
            in_app_enabled      INTEGER NOT NULL DEFAULT 1,
            topics_json         TEXT NOT NULL DEFAULT '["ai","startups","venture","security","openai"]',
            frequency           TEXT NOT NULL DEFAULT 'instant' CHECK (frequency IN ('instant','daily','weekly')),
            priority            TEXT NOT NULL DEFAULT 'all' CHECK (priority IN ('all','important')),
            quiet_enabled       INTEGER NOT NULL DEFAULT 0,
            quiet_start         TEXT NOT NULL DEFAULT '22:00',
            quiet_end           TEXT NOT NULL DEFAULT '07:00',
            timezone            TEXT NOT NULL DEFAULT 'UTC',
            last_digest_sent_at INTEGER NOT NULL DEFAULT 0,
            updated_at          INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS notifications (
            id               INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id          INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            topic            TEXT NOT NULL,
            priority         TEXT NOT NULL CHECK (priority IN ('normal','important')),
            title            TEXT NOT NULL,
            body             TEXT NOT NULL,
            url              TEXT,
            event_key        TEXT,
            in_app_delivered INTEGER NOT NULL DEFAULT 0,
            email_delivered  INTEGER NOT NULL DEFAULT 0,
            pending_in_app   INTEGER NOT NULL DEFAULT 0,
            pending_email    INTEGER NOT NULL DEFAULT 0,
            is_read          INTEGER NOT NULL DEFAULT 0,
            created_at       INTEGER NOT NULL,
            delivered_at     INTEGER
        )
        """
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_notif_user_event ON notifications(user_id, event_key) WHERE event_key IS NOT NULL"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_notif_user_inbox ON notifications(user_id, in_app_delivered, created_at DESC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_notif_pending ON notifications(pending_email, pending_in_app, user_id)"
    )


def _migration_004_avatar_blob(conn):
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(users)").fetchall()}
    if "avatar_data" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN avatar_data BLOB")


def _migration_005_user_ask_ai_chats(conn):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ask_conversations (
            id         TEXT PRIMARY KEY,
            user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            title      TEXT NOT NULL DEFAULT 'New Chat',
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_ask_conv_user_updated ON ask_conversations(user_id, updated_at DESC)"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ask_messages (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            conversation_id TEXT NOT NULL REFERENCES ask_conversations(id) ON DELETE CASCADE,
            user_id         INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            role            TEXT NOT NULL CHECK (role IN ('user', 'assistant')),
            content         TEXT NOT NULL,
            created_at      INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_ask_msg_conv_id ON ask_messages(conversation_id, id ASC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_ask_msg_user_conv ON ask_messages(user_id, conversation_id)"
    )


MIGRATIONS = [
    ("001_auth_core", _migration_001_auth_core),
    ("002_user_profile", _migration_002_user_profile),
    ("003_smart_notifications", _migration_003_smart_notifications),
    ("004_avatar_blob", _migration_004_avatar_blob),
    ("005_user_ask_ai_chats", _migration_005_user_ask_ai_chats),
]


def init_auth_db():
    """Run all pending idempotent schema migrations."""
    with _db_lock:
        conn = _connect()
        try:
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
            except sqlite3.OperationalError:
                pass
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version    TEXT PRIMARY KEY,
                    applied_at INTEGER NOT NULL
                )
                """
            )
            applied = {
                row["version"]
                for row in conn.execute("SELECT version FROM schema_migrations").fetchall()
            }
            now = int(time.time())
            for version, fn in MIGRATIONS:
                if version not in applied:
                    fn(conn)
                    conn.execute(
                        "INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)",
                        (version, now),
                    )
            conn.commit()
        finally:
            conn.close()


# ── Validation & Normalization ───────────────────────────────────────────────
def validate_username(username: str) -> tuple[bool, str, str]:
    """Validate username: non-empty after trim, max 50 chars, no control chars."""
    if not isinstance(username, str):
        return False, "", "Username must be text."
    cleaned = username.strip()
    if not cleaned:
        return False, "", "Username is required."
    if len(cleaned) > 50:
        return False, "", "Username must be 50 characters or fewer."
    if _CONTROL_CHARS_RE.search(cleaned):
        return False, "", "Username contains invalid characters."
    return True, cleaned, ""


def normalize_gmail(email: str) -> tuple[bool, str, str, str]:
    """Validate any Google Mail / email address (@gmail.com, @googlemail.com, or Google Workspace domain).

    For @gmail.com and @googlemail.com: ignores case, dots '.' before '@', and '+suffix' before '@',
    mapping both domains to '@gmail.com' for canonical uniqueness.
    For custom/Workspace domains: ignores case and '+suffix' before '@'.
    Returns (ok, display_email, canonical_email, error_message).
    """
    if not isinstance(email, str):
        return False, "", "", "Please enter a valid Google email address."
    raw = email.strip().lower()
    if not raw or len(raw) > 254 or raw.count("@") != 1:
        return False, "", "", "Please enter a valid Google email address."
    local, domain = raw.split("@", 1)
    if not local or not domain or len(local) > 64 or len(domain) > 253:
        return False, "", "", "Please enter a valid Google email address."
    if local.startswith(".") or local.endswith(".") or ".." in local:
        return False, "", "", "Please enter a valid Google email address."

    if domain in _GOOGLE_CONSUMER_DOMAINS:
        if not _GMAIL_LOCAL_RE.match(local):
            return False, "", "", "Please enter a valid Google email address."
        base = local.split("+", 1)[0].replace(".", "")
        if not base or not re.match(r"^[a-z0-9]+$", base):
            return False, "", "", "Please enter a valid Google email address."
        return True, raw, f"{base}@gmail.com", ""

    # Allow Google Workspace / custom-domain Google accounts (e.g. @school.edu, @company.com)
    if "." not in domain or ".." in domain or domain.startswith(".") or domain.endswith("."):
        return False, "", "", "Please enter a valid Google email address."
    labels = domain.split(".")
    if any(not _DOMAIN_LABEL_RE.match(lbl) for lbl in labels):
        return False, "", "", "Please enter a valid Google email address."
    if len(labels[-1]) < 2 or not labels[-1].isalpha():
        return False, "", "", "Please enter a valid Google email address."
    if not _EMAIL_LOCAL_RE.match(local):
        return False, "", "", "Please enter a valid Google email address."

    base = local.split("+", 1)[0]
    if not base or base.startswith(".") or base.endswith(".") or ".." in base:
        return False, "", "", "Please enter a valid Google email address."
    return True, raw, f"{base}@{domain}", ""


def _check_hibp_breached(password: str) -> bool:
    """Optional Have I Been Pwned k-anonymity range check (first 5 SHA-1 hex chars only)."""
    if os.environ.get("BREACHED_PW_CHECK", "false").strip().lower() not in ("1", "true", "yes"):
        return False
    sha1 = hashlib.sha1(password.encode("utf-8")).hexdigest().upper()
    prefix, suffix = sha1[:5], sha1[5:]
    try:
        resp = requests.get(
            f"https://api.pwnedpasswords.com/range/{prefix}",
            headers={"User-Agent": "NewsPulse-AuthCheck/1.0", "Add-Padding": "true"},
            timeout=4,
        )
        if resp.status_code != 200:
            return False
        for line in resp.text.splitlines():
            parts = line.split(":", 1)
            if len(parts) == 2 and parts[0].strip().upper() == suffix:
                count_str = parts[1].strip()
                if count_str.isdigit() and int(count_str) > 0:
                    return True
    except Exception:
        # Fail open gracefully if network/API is unavailable
        return False
    return False


def validate_password(password: str, username: str = "", gmail_canonical: str = "") -> tuple[bool, str]:
    """Validate password length (any non-empty length by default; strict policy when MIN_PASSWORD_LENGTH >= 12)."""
    min_len = min_password_length()
    if not isinstance(password, str):
        return False, "Password is required."
    if len(password) < min_len:
        if min_len == 1:
            return False, "Password is required."
        return False, f"Password must be at least {min_len} characters long."
    if len(password) > 128:
        return False, "Password must be 128 characters or fewer."

    pw_lower = password.strip().lower()
    if not pw_lower:
        return False, "Password cannot be blank."

    # Enforce strict common/repeated/reuse checks when strict minimum length (>= 12) is active
    if min_len >= 12:
        if len(set(pw_lower)) <= 2:
            return False, "Please choose a stronger password that is not easy to guess."

        if pw_lower in _COMMON_PASSWORDS or pw_lower.replace(" ", "") in _COMMON_PASSWORDS:
            return False, "That password is too common. Please choose a stronger password."

        if username and pw_lower == username.strip().lower():
            return False, "Password must not be the same as your username."
        if gmail_canonical and "@" in gmail_canonical:
            local = gmail_canonical.split("@", 1)[0]
            if local and pw_lower == local:
                return False, "Password must not be the same as your email address."

    if _check_hibp_breached(password):
        return False, "This password appears in a known data breach. Please choose a different password."

    return True, ""


def hash_password(password: str) -> str:
    return _ph.hash(password)


def verify_password(password_hash: str, password: str) -> tuple[bool, bool]:
    """Verify Argon2id hash. Returns (valid, needs_rehash)."""
    try:
        _ph.verify(password_hash, password)
        return True, _ph.check_needs_rehash(password_hash)
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False, False


# ── Rate Limiting ────────────────────────────────────────────────────────────
def check_rate_limit(rule_name: str, identifier: str) -> tuple[bool, int]:
    """Enforce persistent fixed-window rate limit. Returns (allowed, retry_after_seconds)."""
    limit, window = RATE_LIMIT_RULES.get(rule_name, (20, 300))
    now = int(time.time())
    ident_hash = hashlib.sha256((identifier or "unknown").encode("utf-8")).hexdigest()[:32]
    bucket_key = f"{rule_name}:{ident_hash}"

    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT count, window_start, blocked_until FROM rate_limits WHERE bucket_key = ?",
                (bucket_key,),
            ).fetchone()
            if row is None or now >= row["window_start"] + window:
                conn.execute(
                    "INSERT INTO rate_limits (bucket_key, count, window_start, blocked_until) "
                    "VALUES (?, 1, ?, NULL) "
                    "ON CONFLICT(bucket_key) DO UPDATE SET count=1, window_start=?, blocked_until=NULL",
                    (bucket_key, now, now),
                )
                conn.commit()
                return True, 0

            new_count = row["count"] + 1
            if new_count > limit:
                retry_after = max(1, (row["window_start"] + window) - now)
                conn.execute(
                    "UPDATE rate_limits SET count=?, blocked_until=? WHERE bucket_key=?",
                    (new_count, now + retry_after, bucket_key),
                )
                conn.commit()
                return False, retry_after

            conn.execute(
                "UPDATE rate_limits SET count=? WHERE bucket_key=?",
                (new_count, bucket_key),
            )
            conn.commit()
            return True, 0
        finally:
            conn.close()


# ── Token & Session Helpers ──────────────────────────────────────────────────
def _create_auth_token(conn: sqlite3.Connection, user_id: int, purpose: str, ttl: int) -> str:
    raw = secrets.token_urlsafe(32)
    now = int(time.time())
    conn.execute(
        "INSERT INTO auth_tokens (token_hash, user_id, purpose, expires_at, used_at, created_at) "
        "VALUES (?, ?, ?, ?, NULL, ?)",
        (_hash_token(raw), user_id, purpose, now + ttl, now),
    )
    return raw


def _create_session_row(conn: sqlite3.Connection, user_id: int, ip: str, user_agent: str) -> tuple[str, str, int]:
    raw_session = secrets.token_urlsafe(32)
    csrf_token = secrets.token_urlsafe(32)
    now = int(time.time())
    ttl = _session_ttl()
    expires_at = now + ttl
    conn.execute(
        "INSERT INTO sessions (id_hash, user_id, csrf_token, created_at, expires_at, last_seen_at, ip_hash, user_agent) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (_hash_token(raw_session), user_id, csrf_token, now, expires_at, now, _hash_ip(ip), (user_agent or "")[:200]),
    )
    return raw_session, csrf_token, ttl


def _public_user(row: sqlite3.Row) -> dict:
    keys = row.keys()
    avatar_filename = row["avatar_filename"] if "avatar_filename" in keys else None
    avatar_updated_at = row["avatar_updated_at"] if "avatar_updated_at" in keys else None
    has_avatar = bool(avatar_filename and _AVATAR_FILENAME_RE.match(avatar_filename))
    avatar_url = f"/api/profile/avatar?v={int(avatar_updated_at or 0)}" if has_avatar else None
    return {
        "id": row["id"],
        "username": row["username"],
        "gmail": row["gmail_raw"],
        "email_verified": bool(row["email_verified"]),
        "created_at": row["created_at"],
        "has_avatar": has_avatar,
        "avatar_url": avatar_url,
        "avatar_updated_at": avatar_updated_at if has_avatar else None,
    }


def get_session(raw_session_token: str) -> Optional[dict]:
    """Return active session + public user dict if valid, else None."""
    if not raw_session_token or len(raw_session_token) < 20:
        return None
    now = int(time.time())
    token_hash = _hash_token(raw_session_token)
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                """
                SELECT s.id_hash, s.csrf_token, s.expires_at,
                       u.id, u.username, u.gmail_raw, u.email_verified, u.created_at,
                       u.avatar_filename, u.avatar_updated_at
                FROM sessions s
                JOIN users u ON u.id = s.user_id
                WHERE s.id_hash = ?
                """,
                (token_hash,),
            ).fetchone()
            if not row or row["expires_at"] < now:
                if row:
                    conn.execute("DELETE FROM sessions WHERE id_hash = ?", (token_hash,))
                    conn.commit()
                return None
            conn.execute("UPDATE sessions SET last_seen_at = ? WHERE id_hash = ?", (now, token_hash))
            conn.commit()
            return {
                "csrf_token": row["csrf_token"],
                "user": _public_user(row),
            }
        finally:
            conn.close()


def delete_session(raw_session_token: str):
    if not raw_session_token:
        return
    token_hash = _hash_token(raw_session_token)
    with _db_lock:
        conn = _connect()
        try:
            conn.execute("DELETE FROM sessions WHERE id_hash = ?", (token_hash,))
            conn.commit()
        finally:
            conn.close()


def constant_time_equals(a: str, b: str) -> bool:
    if not a or not b:
        return False
    return hmac.compare_digest(a.encode("utf-8"), b.encode("utf-8"))


# ── Core Auth Actions ────────────────────────────────────────────────────────
def register_user(
    username: str,
    email: str,
    password: str,
    ip: str = "",
    user_agent: str = "",
    previous_session_token: str = "",
) -> tuple[int, dict, Optional[tuple[str, str, int]]]:
    """Register a new Google mail account or notify owner if canonical address already exists.

    Never modifies an existing account on duplicate signup.
    When REQUIRE_EMAIL_VERIFICATION=false (default), creates an active session immediately
    for instantaneous login without sending login-instruction emails.
    """
    ok_u, clean_username, err_u = validate_username(username)
    if not ok_u:
        return 400, {"error": err_u}, None

    ok_e, display_gmail, canon_gmail, err_e = normalize_gmail(email)
    if not ok_e:
        return 400, {"error": err_e}, None

    ok_p, err_p = validate_password(password, clean_username, canon_gmail)
    if not ok_p:
        return 400, {"error": err_p}, None

    need_verify = require_email_verification()
    pw_hash = hash_password(password)
    now = int(time.time())
    is_duplicate = False
    notify_email = display_gmail
    token_to_send = ""
    verify_name = clean_username
    sess_info = None
    created_user = None

    with _db_lock:
        conn = _connect()
        try:
            existing = conn.execute(
                "SELECT id, gmail_raw FROM users WHERE gmail_canonical = ?",
                (canon_gmail,),
            ).fetchone()
            if existing is not None:
                is_duplicate = True
                if need_verify:
                    notify_email = existing["gmail_raw"]
                    token_to_send = _create_auth_token(conn, existing["id"], "reset_password", _reset_ttl())
                    conn.commit()
            else:
                try:
                    verified_flag = 0 if need_verify else 1
                    verified_ts = None if need_verify else now
                    cur = conn.execute(
                        """
                        INSERT INTO users
                            (username, gmail_raw, gmail_canonical, password_hash, email_verified, email_verified_at, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (clean_username, display_gmail, canon_gmail, pw_hash, verified_flag, verified_ts, now, now),
                    )
                    user_id = cur.lastrowid
                    if need_verify:
                        token_to_send = _create_auth_token(conn, user_id, "verify_email", _verify_ttl())
                    else:
                        if previous_session_token:
                            conn.execute("DELETE FROM sessions WHERE id_hash = ?", (_hash_token(previous_session_token),))
                        sess_info = _create_session_row(conn, user_id, ip, user_agent)
                        row = conn.execute(
                            """
                            SELECT id, username, gmail_raw, email_verified, created_at,
                                   avatar_filename, avatar_updated_at
                            FROM users WHERE id = ?
                            """,
                            (user_id,),
                        ).fetchone()
                        created_user = _public_user(row)
                    conn.commit()
                except sqlite3.IntegrityError:
                    # Race condition safety net backed by UNIQUE constraint
                    is_duplicate = True
                    if need_verify:
                        existing = conn.execute(
                            "SELECT id, gmail_raw FROM users WHERE gmail_canonical = ?",
                            (canon_gmail,),
                        ).fetchone()
                        if existing is not None:
                            notify_email = existing["gmail_raw"]
                            token_to_send = _create_auth_token(conn, existing["id"], "reset_password", _reset_ttl())
                            conn.commit()
        finally:
            conn.close()

    if token_to_send:
        if is_duplicate and need_verify:
            email_service.send_duplicate_signup_notice(notify_email, token_to_send)
        elif need_verify:
            email_service.send_verification_email(notify_email, verify_name, token_to_send)

    if is_duplicate and not need_verify:
        return 409, {"error": "An account with this email already exists. Please sign in instead."}, None

    if not is_duplicate and not need_verify and sess_info is not None:
        return 200, {"ok": True, "auto_login": True, "user": created_user, "csrf_token": sess_info[1]}, sess_info

    return 202, {"ok": True, "message": MSG_REGISTER_GENERIC}, None


def verify_email_token(raw_token: str) -> tuple[int, dict]:
    if not raw_token or not isinstance(raw_token, str) or len(raw_token) < 20:
        return 400, {"error": MSG_VERIFY_INVALID}
    now = int(time.time())
    token_hash = _hash_token(raw_token.strip())

    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT token_hash, user_id, expires_at, used_at FROM auth_tokens "
                "WHERE token_hash = ? AND purpose = 'verify_email'",
                (token_hash,),
            ).fetchone()
            if not row or row["used_at"] is not None or row["expires_at"] < now:
                return 400, {"error": MSG_VERIFY_INVALID}
            conn.execute("UPDATE auth_tokens SET used_at = ? WHERE token_hash = ?", (now, token_hash))
            conn.execute(
                "UPDATE users SET email_verified = 1, email_verified_at = ?, updated_at = ? WHERE id = ?",
                (now, now, row["user_id"]),
            )
            conn.commit()
            return 200, {"ok": True, "message": "Your Gmail address has been verified. You can now sign in."}
        finally:
            conn.close()


def resend_verification(email: str) -> tuple[int, dict]:
    ok_e, _display, canon_gmail, _err = normalize_gmail(email)
    if not ok_e:
        return 202, {"ok": True, "message": MSG_RESEND_GENERIC}

    token_to_send = ""
    notify_email = ""
    username = ""
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT id, username, gmail_raw, email_verified FROM users WHERE gmail_canonical = ?",
                (canon_gmail,),
            ).fetchone()
            if row and not row["email_verified"]:
                notify_email = row["gmail_raw"]
                username = row["username"]
                token_to_send = _create_auth_token(conn, row["id"], "verify_email", _verify_ttl())
                conn.commit()
        finally:
            conn.close()

    if token_to_send:
        email_service.send_verification_email(notify_email, username, token_to_send)

    return 202, {"ok": True, "message": MSG_RESEND_GENERIC}


def login_user(
    email: str,
    password: str,
    ip: str = "",
    user_agent: str = "",
    previous_session_token: str = "",
) -> tuple[int, dict, Optional[tuple[str, str, int]]]:
    """Authenticate a verified Gmail account and rotate session token.

    Returns (status_code, json_payload, session_tuple_or_None).
    session_tuple = (raw_session_token, csrf_token, max_age_seconds)
    """
    ok_e, _display, canon_gmail, _err = normalize_gmail(email)
    if not ok_e or not isinstance(password, str) or not password:
        verify_password(_DUMMY_HASH, password or "invalid")
        return 401, {"error": MSG_LOGIN_GENERIC}, None

    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                """
                SELECT id, username, gmail_raw, password_hash, email_verified, created_at,
                       avatar_filename, avatar_updated_at
                FROM users WHERE gmail_canonical = ?
                """,
                (canon_gmail,),
            ).fetchone()

            if not row:
                verify_password(_DUMMY_HASH, password)
                return 401, {"error": MSG_LOGIN_GENERIC}, None

            valid, needs_rehash = verify_password(row["password_hash"], password)
            if not valid or (require_email_verification() and not row["email_verified"]):
                return 401, {"error": MSG_LOGIN_GENERIC}, None

            if needs_rehash:
                conn.execute(
                    "UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?",
                    (hash_password(password), int(time.time()), row["id"]),
                )

            # Rotate out any pre-existing session cookie
            if previous_session_token:
                conn.execute("DELETE FROM sessions WHERE id_hash = ?", (_hash_token(previous_session_token),))

            raw_session, csrf_token, ttl = _create_session_row(conn, row["id"], ip, user_agent)
            conn.commit()
            user = _public_user(row)
        finally:
            conn.close()

    return 200, {"ok": True, "user": user, "csrf_token": csrf_token}, (raw_session, csrf_token, ttl)


def request_password_reset(email: str) -> tuple[int, dict]:
    ok_e, _display, canon_gmail, _err = normalize_gmail(email)
    if not ok_e:
        return 202, {"ok": True, "message": MSG_FORGOT_GENERIC}

    token_to_send = ""
    notify_email = ""
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT id, gmail_raw FROM users WHERE gmail_canonical = ?",
                (canon_gmail,),
            ).fetchone()
            if row:
                notify_email = row["gmail_raw"]
                token_to_send = _create_auth_token(conn, row["id"], "reset_password", _reset_ttl())
                conn.commit()
        finally:
            conn.close()

    if token_to_send:
        email_service.send_password_reset_email(notify_email, token_to_send)

    return 202, {"ok": True, "message": MSG_FORGOT_GENERIC}


def reset_password(raw_token: str, new_password: str) -> tuple[int, dict]:
    if not raw_token or not isinstance(raw_token, str) or len(raw_token) < 20:
        return 400, {"error": MSG_RESET_INVALID}

    now = int(time.time())
    token_hash = _hash_token(raw_token.strip())

    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                """
                SELECT t.token_hash, t.user_id, t.expires_at, t.used_at,
                       u.username, u.gmail_canonical
                FROM auth_tokens t
                JOIN users u ON u.id = t.user_id
                WHERE t.token_hash = ? AND t.purpose = 'reset_password'
                """,
                (token_hash,),
            ).fetchone()
            if not row or row["used_at"] is not None or row["expires_at"] < now:
                return 400, {"error": MSG_RESET_INVALID}

            ok_p, err_p = validate_password(new_password, row["username"], row["gmail_canonical"])
            if not ok_p:
                return 400, {"error": err_p}

            new_hash = hash_password(new_password)
            conn.execute("UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?", (new_hash, now, row["user_id"]))
            # Mark all reset tokens for this user used
            conn.execute(
                "UPDATE auth_tokens SET used_at = ? WHERE user_id = ? AND purpose = 'reset_password' AND used_at IS NULL",
                (now, row["user_id"]),
            )
            # Invalidate all existing sessions on password reset
            conn.execute("DELETE FROM sessions WHERE user_id = ?", (row["user_id"],))
            conn.commit()
            return 200, {"ok": True, "message": "Password updated successfully. Please sign in with your new password."}
        finally:
            conn.close()


# ── Phase 2: User Profile & Safe Avatar Storage ──────────────────────────────
def _sniff_image_format(data: bytes) -> Optional[str]:
    """Verify real image file signature via magic bytes (never trusts extension or Content-Type)."""
    if len(data) < 12:
        return None
    if data.startswith(b"\xff\xd8\xff"):
        return "JPEG"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "PNG"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "WEBP"
    return None


def _safe_avatar_path(filename: str) -> Optional[Path]:
    if not filename or not _AVATAR_FILENAME_RE.match(filename):
        return None
    avatar_dir = get_avatar_dir()
    candidate = (avatar_dir / filename).resolve()
    if candidate.parent != avatar_dir:
        return None
    return candidate


def _delete_avatar_file(filename: Optional[str]):
    if not filename:
        return
    path = _safe_avatar_path(filename)
    if path and path.exists():
        try:
            path.unlink()
        except OSError:
            pass


def get_user_profile(user_id: int) -> Optional[dict]:
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                """
                SELECT id, username, gmail_raw, email_verified, created_at,
                       avatar_filename, avatar_updated_at
                FROM users WHERE id = ?
                """,
                (user_id,),
            ).fetchone()
            return _public_user(row) if row else None
        finally:
            conn.close()


def update_user_profile(user_id: int, username: str) -> tuple[int, dict]:
    ok_u, clean_username, err_u = validate_username(username)
    if not ok_u:
        return 400, {"error": err_u}

    now = int(time.time())
    with _db_lock:
        conn = _connect()
        try:
            cur = conn.execute(
                "UPDATE users SET username = ?, updated_at = ? WHERE id = ?",
                (clean_username, now, user_id),
            )
            if cur.rowcount == 0:
                return 404, {"error": "Account not found."}
            row = conn.execute(
                """
                SELECT id, username, gmail_raw, email_verified, created_at,
                       avatar_filename, avatar_updated_at
                FROM users WHERE id = ?
                """,
                (user_id,),
            ).fetchone()
            conn.commit()
            return 200, {"ok": True, "user": _public_user(row), "message": "Profile updated."}
        finally:
            conn.close()


def change_user_password(
    user_id: int,
    current_password: str,
    new_password: str,
    keep_session_token: str = "",
) -> tuple[int, dict]:
    """Verify current password, validate new password policy, update hash, and revoke other sessions."""
    if not isinstance(current_password, str) or not current_password:
        return 400, {"error": "Current password is required."}
    if not isinstance(new_password, str) or not new_password:
        return 400, {"error": "New password is required."}

    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT id, username, gmail_canonical, password_hash FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            if not row:
                return 404, {"error": "Account not found."}

            valid, _needs_rehash = verify_password(row["password_hash"], current_password)
            if not valid:
                return 401, {"error": "Current password is incorrect."}

            if constant_time_equals(current_password, new_password):
                return 400, {"error": "New password must be different from your current password."}

            ok_p, err_p = validate_password(new_password, row["username"], row["gmail_canonical"])
            if not ok_p:
                return 400, {"error": err_p}

            now = int(time.time())
            new_hash = hash_password(new_password)
            conn.execute(
                "UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?",
                (new_hash, now, user_id),
            )
            # Revoke all other sessions for this user while keeping the active session signed in
            if keep_session_token:
                conn.execute(
                    "DELETE FROM sessions WHERE user_id = ? AND id_hash != ?",
                    (user_id, _hash_token(keep_session_token)),
                )
            else:
                conn.execute("DELETE FROM sessions WHERE user_id = ?", (user_id,))
            conn.commit()
            return 200, {"ok": True, "message": "Password updated successfully."}
        finally:
            conn.close()


def save_user_avatar(user_id: int, raw_bytes: bytes) -> tuple[int, dict]:
    """Validate real image type, enforce <=2 MB, resize/strip metadata, and save safely."""
    if not raw_bytes:
        return 400, {"error": "Please choose an image file to upload."}
    if len(raw_bytes) > MAX_AVATAR_BYTES:
        return 413, {"error": "Profile photo must be 2 MB or smaller."}

    sniffed = _sniff_image_format(raw_bytes)
    if sniffed not in _ALLOWED_IMAGE_FORMATS:
        return 400, {"error": "Only JPG, PNG, or WebP images are allowed."}

    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            if (img.format or "").upper() not in _ALLOWED_IMAGE_FORMATS:
                return 400, {"error": "Only JPG, PNG, or WebP images are allowed."}
            if (img.format or "").upper() != sniffed:
                return 400, {"error": "Image file content does not match its header."}
            img.load()
            img = ImageOps.exif_transpose(img)
            # Reject animated/multi-frame abuse by reading first frame only
            if img.mode in ("RGBA", "LA") or (img.mode == "P" and "transparency" in img.info):
                img = img.convert("RGBA")
            else:
                img = img.convert("RGB")
            # Resize & center-crop to clean square thumbnail (max 256x256)
            resample = getattr(Image, "Resampling", Image).LANCZOS
            thumb = ImageOps.fit(img, (AVATAR_SIZE_PX, AVATAR_SIZE_PX), method=resample)
            out = io.BytesIO()
            # Re-encoding drops all EXIF/GPS/embedded metadata chunks
            thumb.save(out, format="WEBP", quality=85, method=4)
            processed_bytes = out.getvalue()
            if not processed_bytes:
                return 500, {"error": "Could not encode profile photo."}
    except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError):
        return 400, {"error": "Could not read image. Please upload a valid JPG, PNG, or WebP file."}

    use_db_blob = db_adapter.is_turso_enabled()
    filename = f"{secrets.token_hex(16)}.webp"
    if not use_db_blob:
        avatar_dir = get_avatar_dir()
        avatar_dir.mkdir(parents=True, exist_ok=True)
        dest = (avatar_dir / filename).resolve()
        if dest.parent != avatar_dir:
            return 500, {"error": "Unable to store profile photo safely."}

        tmp_dest = (avatar_dir / f".tmp-{secrets.token_hex(8)}").resolve()
        try:
            tmp_dest.write_bytes(processed_bytes)
            tmp_dest.replace(dest)
        except OSError:
            try:
                if tmp_dest.exists():
                    tmp_dest.unlink()
            except OSError:
                pass
            return 500, {"error": "Unable to save profile photo."}

    now = int(time.time())
    old_filename = None
    with _db_lock:
        conn = _connect()
        try:
            prev = conn.execute("SELECT avatar_filename FROM users WHERE id = ?", (user_id,)).fetchone()
            if not prev:
                if not use_db_blob:
                    _delete_avatar_file(filename)
                return 404, {"error": "Account not found."}
            old_filename = prev["avatar_filename"]
            blob_val = processed_bytes if use_db_blob else None
            conn.execute(
                "UPDATE users SET avatar_filename = ?, avatar_mime = 'image/webp', avatar_data = ?, avatar_updated_at = ?, updated_at = ? "
                "WHERE id = ?",
                (filename, blob_val, now, now, user_id),
            )
            row = conn.execute(
                """
                SELECT id, username, gmail_raw, email_verified, created_at,
                       avatar_filename, avatar_updated_at
                FROM users WHERE id = ?
                """,
                (user_id,),
            ).fetchone()
            conn.commit()
        finally:
            conn.close()

    if not use_db_blob and old_filename and old_filename != filename:
        _delete_avatar_file(old_filename)

    return 200, {"ok": True, "user": _public_user(row), "message": "Profile photo updated."}


def remove_user_avatar(user_id: int) -> tuple[int, dict]:
    now = int(time.time())
    old_filename = None
    with _db_lock:
        conn = _connect()
        try:
            prev = conn.execute("SELECT avatar_filename FROM users WHERE id = ?", (user_id,)).fetchone()
            if not prev:
                return 404, {"error": "Account not found."}
            old_filename = prev["avatar_filename"]
            conn.execute(
                "UPDATE users SET avatar_filename = NULL, avatar_mime = NULL, avatar_data = NULL, avatar_updated_at = NULL, updated_at = ? "
                "WHERE id = ?",
                (now, user_id),
            )
            row = conn.execute(
                """
                SELECT id, username, gmail_raw, email_verified, created_at,
                       avatar_filename, avatar_updated_at
                FROM users WHERE id = ?
                """,
                (user_id,),
            ).fetchone()
            conn.commit()
        finally:
            conn.close()

    _delete_avatar_file(old_filename)
    return 200, {"ok": True, "user": _public_user(row), "message": "Profile photo removed."}


def get_user_avatar_bytes(user_id: int) -> Optional[tuple[bytes, str]]:
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT avatar_filename, avatar_mime, avatar_data FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
        finally:
            conn.close()
    if not row:
        return None
    mime = row["avatar_mime"] or "image/webp"
    if row["avatar_data"]:
        return bytes(row["avatar_data"]), mime
    if not row["avatar_filename"]:
        return None
    path = _safe_avatar_path(row["avatar_filename"])
    if not path or not path.is_file():
        return None
    try:
        return path.read_bytes(), mime
    except OSError:
        return None


# ── Per-User Ask AI Chat History (Isolated & Persistent) ─────────────────────
_CONV_ID_RE = re.compile(r"^[A-Za-z0-9_-]{6,80}$")


def _clean_conv_id(conv_id: str) -> str:
    raw = str(conv_id or "").strip()
    if raw and _CONV_ID_RE.match(raw):
        return raw
    return f"conv_{int(time.time() * 1000)}_{secrets.token_hex(4)}"


def _derive_chat_title(question: str, max_len: int = 38) -> str:
    t = re.sub(r"\s+", " ", str(question or "")).strip()
    if not t:
        return "New Chat"
    if len(t) <= max_len:
        return t
    cut = t[:max_len]
    sp = cut.rfind(" ")
    if sp > 16:
        cut = cut[:sp]
    return cut.rstrip(",.:; ") + "…"


def get_user_ask_conversations(user_id: int) -> list[dict]:
    """Return all Ask AI conversations and messages owned strictly by `user_id`."""
    with _db_lock:
        conn = _connect()
        try:
            convs = conn.execute(
                """
                SELECT id, title, created_at, updated_at
                FROM ask_conversations
                WHERE user_id = ?
                ORDER BY updated_at DESC
                LIMIT 100
                """,
                (user_id,),
            ).fetchall()
            if not convs:
                return []
            msgs = conn.execute(
                """
                SELECT id, conversation_id, role, content, created_at
                FROM ask_messages
                WHERE user_id = ?
                ORDER BY id ASC
                """,
                (user_id,),
            ).fetchall()
        finally:
            conn.close()

    by_conv: dict[str, list[dict]] = {}
    for m in msgs:
        cid = m["conversation_id"]
        by_conv.setdefault(cid, []).append(
            {
                "id": m["id"],
                "conversation_id": cid,
                "role": m["role"],
                "content": m["content"],
                "timestamp": int(m["created_at"] or 0),
            }
        )

    out = []
    for c in convs:
        cid = c["id"]
        out.append(
            {
                "id": cid,
                "title": c["title"] or "New Chat",
                "createdAt": int(c["created_at"] or 0),
                "updatedAt": int(c["updated_at"] or 0),
                "messages": by_conv.get(cid, []),
            }
        )
    return out


def check_ask_conversation_owner(user_id: int, conv_id: str) -> tuple[bool, bool]:
    """Return (exists, owned_by_user) for a given conversation ID."""
    cid = str(conv_id or "").strip()
    if not cid:
        return False, True
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT user_id FROM ask_conversations WHERE id = ?",
                (cid,),
            ).fetchone()
        finally:
            conn.close()
    if not row:
        return False, True
    return True, (int(row["user_id"]) == int(user_id))


def create_user_ask_conversation(user_id: int, conv_id: str = "", title: str = "New Chat") -> tuple[int, dict]:
    cid = _clean_conv_id(conv_id)
    clean_title = (str(title or "New Chat").strip() or "New Chat")[:80]
    now_ms = int(time.time() * 1000)
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT user_id, title, created_at, updated_at FROM ask_conversations WHERE id = ?",
                (cid,),
            ).fetchone()
            if row is not None:
                if int(row["user_id"]) != int(user_id):
                    return 403, {"error": "Forbidden: conversation belongs to another user."}
                return 200, {
                    "ok": True,
                    "conversation": {
                        "id": cid,
                        "title": row["title"] or "New Chat",
                        "createdAt": int(row["created_at"] or now_ms),
                        "updatedAt": int(row["updated_at"] or now_ms),
                        "messages": [],
                    },
                }
            conn.execute(
                """
                INSERT INTO ask_conversations (id, user_id, title, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (cid, user_id, clean_title, now_ms, now_ms),
            )
            conn.commit()
        finally:
            conn.close()
    return 201, {
        "ok": True,
        "conversation": {
            "id": cid,
            "title": clean_title,
            "createdAt": now_ms,
            "updatedAt": now_ms,
            "messages": [],
        },
    }


def append_ask_exchange(
    user_id: int,
    conv_id: str,
    question: str,
    answer: str,
    title: str = "",
) -> tuple[int, dict]:
    """Persist one user+assistant Ask AI turn strictly under `user_id`."""
    cid = _clean_conv_id(conv_id)
    q_text = str(question or "").strip()
    a_text = str(answer or "").strip()
    if not q_text or not a_text:
        return 400, {"error": "Question and answer cannot be empty."}
    now_ms = int(time.time() * 1000)
    desired_title = (str(title or "").strip() or _derive_chat_title(q_text))[:80]

    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT user_id, title FROM ask_conversations WHERE id = ?",
                (cid,),
            ).fetchone()
            if row is not None:
                if int(row["user_id"]) != int(user_id):
                    return 403, {"error": "Forbidden: conversation belongs to another user."}
                cur_title = (row["title"] or "").strip()
                new_title = desired_title if (not cur_title or cur_title == "New Chat") else cur_title
                conn.execute(
                    "UPDATE ask_conversations SET title = ?, updated_at = ? WHERE id = ? AND user_id = ?",
                    (new_title, now_ms, cid, user_id),
                )
            else:
                new_title = desired_title
                conn.execute(
                    """
                    INSERT INTO ask_conversations (id, user_id, title, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (cid, user_id, new_title, now_ms, now_ms),
                )
            conn.execute(
                """
                INSERT INTO ask_messages (conversation_id, user_id, role, content, created_at)
                VALUES (?, ?, 'user', ?, ?)
                """,
                (cid, user_id, q_text, now_ms),
            )
            conn.execute(
                """
                INSERT INTO ask_messages (conversation_id, user_id, role, content, created_at)
                VALUES (?, ?, 'assistant', ?, ?)
                """,
                (cid, user_id, a_text, now_ms + 1),
            )
            conn.commit()
        finally:
            conn.close()
    return 200, {"ok": True, "conversation_id": cid, "title": new_title, "updatedAt": now_ms + 1}


def delete_user_ask_conversation(user_id: int, conv_id: str) -> tuple[int, dict]:
    cid = str(conv_id or "").strip()
    if not cid:
        return 400, {"error": "Conversation ID is required."}
    with _db_lock:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT user_id FROM ask_conversations WHERE id = ?",
                (cid,),
            ).fetchone()
            if not row:
                return 404, {"error": "Conversation not found."}
            if int(row["user_id"]) != int(user_id):
                return 403, {"error": "Forbidden: you can only delete your own chats."}
            conn.execute("DELETE FROM ask_messages WHERE conversation_id = ? AND user_id = ?", (cid, user_id))
            conn.execute("DELETE FROM ask_conversations WHERE id = ? AND user_id = ?", (cid, user_id))
            conn.commit()
        finally:
            conn.close()
    return 200, {"ok": True, "deleted": cid}
