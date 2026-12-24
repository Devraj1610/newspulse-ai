"""Middleware: one address for everything.
  /                           -> the dashboard page (index.html)
  /api/headlines?limit=N      -> proxied to the news service
  /api/headlines/stream       -> live Server-Sent Events, proxied
  /api/health                 -> is the gateway / news service up?
  /api/bot-events             -> last 50 Cosmitude bot-flow triggers (GET)
  /api/bot-event              -> bot.py reports a flow trigger here (POST)
  /api/summarize              -> AI summary for a story (GET/POST)
  /api/explain                -> AI ELI15 explanation (GET/POST)
  /api/news/summary           -> AI summary of top 5-10 headlines (POST)
  /api/crypto                 -> current top 10 coins (GET)
  /api/crypto/history         -> price series for a coin (GET)
  /api/crypto/stream          -> live SSE of price updates (GET)
  /api/crypto/summary         -> AI market summary (POST)
  /api/crypto/eli15           -> AI crypto ELI15 (POST)
  /api/ask                    -> general Q&A with news+crypto context (POST)
  /api/top-stories            -> ranked trending Top 10 stories matched to DB (GET)
  /api/top-stories/refresh    -> trigger backend trend discovery refresh (POST)
The dashboard and the Cosmitude bot both talk to this, never to the news service directly.
"""
import datetime, hashlib, json, os, queue, re, secrets, time, threading, urllib.parse
from collections import deque
from email.parser import BytesParser
from email.policy import default as email_default_policy
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs
import requests
import db_adapter

# ── Tiny .env loader (stdlib only, no python-dotenv) ─────────────────────────
def _load_dotenv(path=None):
    target = Path(path) if path else (Path(__file__).parent / ".env")
    try:
        with open(target, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, _, v = line.partition("=")
                k = k.strip(); v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v
    except FileNotFoundError:
        pass

_load_dotenv()

BACKEND       = os.environ.get("BACKEND_URL", "http://127.0.0.1:8000")
PORT          = int(os.environ.get("PORT") or os.environ.get("GATEWAY_PORT") or 8080)
DB_PATH       = os.environ.get("DB_PATH", str(Path(__file__).parent / "news.db"))
try:
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
except Exception:
    pass
INDEX         = Path(__file__).parent / "index.html"
GEMINI_KEY    = os.environ.get("GEMINI_API_KEY", "")
GEMINI_MODEL  = os.environ.get("GEMINI_MODEL", "gemini-3-flash-preview")
GEMINI_URL    = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
GEMINI_CACHE_TTL = 300   # seconds

# ── Try to import crypto_backend (starts when available) ─────────────────────
try:
    import crypto_backend as _crypto
    _crypto.start_crypto_poller()
    _HAS_CRYPTO = True
except ImportError:
    _HAS_CRYPTO = False
    print("[gateway] crypto_backend not found — crypto endpoints disabled.")

# ── Try to import trends_backend (starts when available) ─────────────────────
try:
    import trends_backend as _trends
    _trends.start_trends_poller()
    _HAS_TRENDS = True
except ImportError:
    _HAS_TRENDS = False
    print("[gateway] trends_backend not found — top-stories trend endpoints disabled.")

# ── Try to import auth_backend (Phase 1 login & security) ────────────────────
try:
    import auth_backend as _auth
    _auth.init_auth_db()
    _HAS_AUTH = True
except ImportError as _auth_exc:
    _auth = None
    _HAS_AUTH = False
    print(f"[gateway] auth_backend unavailable — auth endpoints disabled ({_auth_exc}).")

# ── Try to import notifications_service (Phase 3 smart notifications) ────────
try:
    import notifications_service as _notif
    _HAS_NOTIF = _HAS_AUTH
    if _HAS_NOTIF:
        _notif.start_notification_flusher(interval_seconds=60)
except ImportError as _notif_exc:
    _notif = None
    _HAS_NOTIF = False
    print(f"[gateway] notifications_service unavailable ({_notif_exc}).")

SESSION_COOKIE = "np_session"
CSRF_COOKIE = "np_csrf"


def _cookie_secure() -> bool:
    return os.environ.get("COOKIE_SECURE", "true").strip().lower() not in ("0", "false", "no")


def _trusted_origins() -> set[str]:
    raw = os.environ.get("TRUSTED_ORIGINS", "http://localhost:8080,http://127.0.0.1:8080")
    origins = {item.strip().rstrip("/").lower() for item in raw.split(",") if item.strip()}
    app_base = os.environ.get("APP_BASE_URL", "").strip().rstrip("/")
    if app_base:
        parsed = urlparse(app_base)
        if parsed.scheme and parsed.netloc:
            origins.add(f"{parsed.scheme}://{parsed.netloc}".lower())
    return origins


def _build_cookie_header(name: str, value: str, max_age: int, http_only: bool = True, secure: bool | None = None) -> str:
    parts = [f"{name}={value}", "Path=/", "SameSite=Lax", f"Max-Age={max(0, int(max_age))}"]
    if http_only:
        parts.append("HttpOnly")
    if (secure if secure is not None else _cookie_secure()):
        parts.append("Secure")
    return "; ".join(parts)

# ── In-memory stores (with disk persistence for notifications) ───────────────
BOT_EVENTS_FILE = Path(os.environ.get("BOT_EVENTS_PATH", str(Path(DB_PATH).parent / "bot_events.json")))
_bot_events  = deque(maxlen=100)
_events_lock = threading.Lock()

def _load_bot_events():
    if BOT_EVENTS_FILE.exists():
        try:
            data = json.loads(BOT_EVENTS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                for item in reversed(data[:100]):
                    _bot_events.appendleft(item)
        except Exception as e:
            print("[gateway] error loading bot_events:", e)

_load_bot_events()

def _save_bot_events():
    try:
        BOT_EVENTS_FILE.write_text(json.dumps(list(_bot_events)[:100], indent=2), encoding="utf-8")
    except Exception as e:
        print("[gateway] error saving bot_events:", e)

def _get_valid_bot_events():
    """Ensure news notifications only show articles that currently exist in news.db / Turso."""
    db_path = Path(DB_PATH)
    events = list(_bot_events)
    if not db_adapter.is_turso_enabled() and not db_path.exists():
        return events
    conn = None
    try:
        conn = db_adapter.connect(db_path, timeout=5)
        valid = []
        for ev in events:
            reply = ev.get("reply", "")
            if "Headline:" in reply:
                title_line = [line for line in reply.split("\n") if "Headline:" in line]
                title = title_line[0].replace("Headline:", "").strip() if title_line else ""
                if title:
                    found = conn.execute("SELECT id FROM headlines WHERE title LIKE ?", ("%" + title[:25] + "%",)).fetchone()
                    if found:
                        valid.append(ev)
                else:
                    valid.append(ev)
            else:
                valid.append(ev)
        return valid
    except Exception:
        return events
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

_ai_cache: dict[str, tuple[float, object]] = {}  # hash -> (expires_at, result)
_cache_lock = threading.Lock()

# ── GitHub Trending Pool & Cache (Emerging Tech & Breakthrough Projects) ─────
_github_pages = {}  # page -> (expires, repos)
_github_current_page = 1
_github_lock = threading.Lock()

def get_github_trending(force_refresh=False, page=1):
    """Fetch newly created & rapidly growing repositories in emerging technologies.
    Cycles through pages and diverse technology queries so every refresh shows brand new repos.
    Cached per page for 90 seconds to stay safely under GitHub API limits."""
    global _github_current_page
    with _github_lock:
        if force_refresh:
            _github_current_page = (_github_current_page % 5) + 1
            target_page = _github_current_page
        else:
            target_page = page

        cached = _github_pages.get(target_page)
        if cached and time.time() < cached[0] and cached[1] and not force_refresh:
            return cached[1]

    import datetime, urllib.parse
    cutoff = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=45)).strftime('%Y-%m-%d')

    # Query variations rotated by target page to ensure completely fresh domains
    query_variants = [
        f'created:>{cutoff} ai OR llm OR agents OR neural stars:>20',
        f'created:>{cutoff} "deep learning" OR diffusion OR vision stars:>15',
        f'created:>{cutoff} robotics OR autonomous OR agentic stars:>15',
        f'created:>{cutoff} quantum OR webgpu OR compiler stars:>15',
        f'created:>{cutoff} machine-learning OR gpt OR generative stars:>20',
    ]
    chosen_query = query_variants[(target_page - 1) % len(query_variants)]
    api_page = ((target_page - 1) // len(query_variants)) + 1

    url = (
        'https://api.github.com/search/repositories?'
        f'q={urllib.parse.quote(chosen_query)}&sort=stars&order=desc&per_page=6&page={api_page}'
    )

    try:
        r = requests.get(
            url,
            timeout=10,
            headers={
                'Accept': 'application/vnd.github.v3+json',
                'User-Agent': 'NewsPulse-EmergingTech/2.0'
            }
        )
        if r.status_code == 200:
            items = r.json().get('items', [])
            if items:
                repos = [{
                    'name': item.get('full_name', ''),
                    'description': item.get('description', '') or 'Cutting-edge technology repository.',
                    'stars': item.get('stargazers_count', 0),
                    'language': item.get('language', '') or 'Tech',
                    'url': item.get('html_url', ''),
                    'created_at': (item.get('created_at', '') or '')[:10],
                } for item in items]
                with _github_lock:
                    _github_pages[target_page] = (time.time() + 90, repos)
                return repos
        elif r.status_code in (403, 429):
            print("[github] API rate-limited; serving cached page if available.")
    except Exception as e:
        print("[github] fetch error:", e)

    # Return any previously cached page or fallback
    with _github_lock:
        if target_page in _github_pages and _github_pages[target_page][1]:
            return _github_pages[target_page][1]
        for p in _github_pages:
            if _github_pages[p][1]:
                return _github_pages[p][1]
        return []


# ── Live Web Search Helper ───────────────────────────────────────────────────
def _live_web_search(query: str, max_results: int = 5) -> list[str]:
    """Perform real-time internet search via DuckDuckGo to ground AI in current facts."""
    if not query:
        return []
    try:
        clean_q = re.sub(r'[\r\n\t]+', ' ', query).strip()
        url = "https://html.duckduckgo.com/html/?q=" + urllib.parse.quote(clean_q)
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.5"
        }
        r = requests.get(url, headers=headers, timeout=6)
        if not r.ok:
            return []
        
        matches = re.findall(r'<a class="result__snippet[^"]*"[^>]*>(.*?)</a>', r.text, re.DOTALL)
        snippets = []
        for m in matches[:max_results]:
            clean = re.sub(r'<[^>]+>', '', m).strip()
            clean = clean.replace('&quot;', '"').replace('&#x27;', "'").replace('&amp;', '&').replace('&lt;', '<').replace('&gt;', '>')
            if clean and len(clean) > 20:
                snippets.append(clean)
        return snippets
    except Exception as e:
        print("[web_search] error:", e)
        return []

# ── Gemini AI helper ─────────────────────────────────────────────────────────
_AI_OFFLINE = not bool(GEMINI_KEY)

def _gemini_call(prompt: str) -> str | None:
    """Call Gemini REST API with candidate model fallbacks to guarantee uptime and freshness."""
    if not GEMINI_KEY:
        return None
    h = hashlib.sha256(prompt.encode()).hexdigest()
    with _cache_lock:
        if h in _ai_cache:
            exp, val = _ai_cache[h]
            if time.time() < exp:
                return val

    candidate_models = [
        GEMINI_MODEL,
        "gemini-3-flash-preview",
        "gemini-flash-lite-latest",
        "gemini-flash-latest",
        "gemini-3.1-flash-lite",
    ]
    seen = set()
    models_to_try = [m for m in candidate_models if m and not (m in seen or seen.add(m))]

    for model_name in models_to_try:
        try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent"
            payload = {"contents": [{"parts": [{"text": prompt}]}]}
            r = requests.post(
                url,
                headers={"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"},
                json=payload,
                timeout=25,
            )
            if r.status_code == 200:
                cand = r.json().get("candidates", [{}])[0]
                parts = cand.get("content", {}).get("parts", [])
                text = "".join(p.get("text", "") for p in parts if "text" in p)
                if text:
                    with _cache_lock:
                        _ai_cache[h] = (time.time() + GEMINI_CACHE_TTL, text)
                    return text
            elif r.status_code in (404, 429, 503):
                continue
        except Exception as e:
            print(f"[gemini] model {model_name} error:", e)
            continue
    return None

# ── Rule-based fallbacks ──────────────────────────────────────────────────────
def generate_summary(title, url=""):
    clean_title = title.strip()
    t_lower = clean_title.lower()
    if any(k in t_lower for k in ['ai', 'llm', 'gpt', 'openai', 'model', 'claude', 'gemini', 'deepmind', 'machine learning']):
        topic  = "Artificial Intelligence"
        impact = "Affects developers, tech companies, and automation workflows by advancing AI capabilities."
        points = [
            "Introduces state-of-the-art model optimizations or benchmark results.",
            "Changes how developers build intelligent applications.",
            "Accelerates industry competition across foundation model providers."
        ]
    elif any(k in t_lower for k in ['security', 'vulnerability', 'cve', 'hack', 'breach', 'exploit', 'quantum']):
        topic  = "Cybersecurity & Infrastructure"
        impact = "Critical for systems engineers and security analysts."
        points = [
            "Highlights new security vector or architectural vulnerability.",
            "Requires system admins to review dependency versions.",
            "Emphasizes the necessity of proactive defense."
        ]
    elif any(k in t_lower for k in ['linux', 'kernel', 'rust', 'python', 'git', 'sql', 'compiler', 'code']):
        topic  = "Software Engineering & Developer Tooling"
        impact = "Directly improves developer productivity, performance, or system stability."
        points = [
            "Refines core developer APIs or system performance primitives.",
            "Reduces overhead and memory footprints for production deployments.",
            "Modernizes codebases with safety and speed improvements."
        ]
    else:
        topic  = "Technology & Tech Industry"
        impact = "Provides key insights into tech trends, open-source innovations, and digital infrastructure."
        points = [
            f"Discusses key developments regarding '{clean_title}'.",
            "Reflects ongoing architectural shifts in modern technology ecosystems.",
            "Warrants observation for software builders and tech practitioners."
        ]
    return {
        "title": clean_title,
        "summary": f"Recent update in {topic} regarding: '{clean_title}'.",
        "why_it_matters": impact,
        "key_points": points,
        "source": url or "Hacker News",
        "ai_mode": False,
    }

def generate_eli15(title):
    clean_title = title.strip()
    t_lower = clean_title.lower()
    if "quantum" in t_lower:
        simple = "Scientists are building super-fast new computers, so we need stronger digital locks that those computers can't break."
    elif any(k in t_lower for k in ["llm", "gpt", "ai"]):
        simple = "Imagine an ultra-smart reading assistant that read the entire internet and can now answer complex questions, write code, or solve problems for you."
    elif any(k in t_lower for k in ["kernel", "linux"]):
        simple = "The kernel is like the engine of an operating system. This news is about giving the computer engine a tune-up so it runs faster and safer."
    elif any(k in t_lower for k in ["security", "cve", "vulnerability"]):
        simple = "A secret backdoor or hole was found in a computer program, and engineers are patching it so hackers can't get in."
    elif any(k in t_lower for k in ["rust", "compiler"]):
        simple = "Programmers are using newer programming languages that catch human mistakes automatically before the software ever runs."
    else:
        simple = f"In simple terms: Engineers are improving how '{clean_title}' works to make tech faster, safer, or easier to use."
    return {"title": clean_title, "simple_explanation": simple, "ai_mode": False}


# ── Gateway HTTP handler ──────────────────────────────────────────────────────
class Gateway(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json", cookies=None, extra_headers=None, no_store=False):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "strict-origin-when-cross-origin")
        self.send_header("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
        if no_store:
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
            self.send_header("Pragma", "no-cache")
        if cookies:
            for c in cookies:
                self.send_header("Set-Cookie", c)
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self, max_bytes=None):
        raw_len = self.headers.get("Content-Length", "0")
        try:
            length = int(raw_len)
        except ValueError:
            raise ValueError("Invalid Content-Length")
        if length < 0:
            raise ValueError("Invalid Content-Length")
        if max_bytes is not None and length > max_bytes:
            raise ValueError("Request body too large")
        return json.loads(self.rfile.read(length)) if length else {}

    def _get_cookies(self) -> dict[str, str]:
        cookie_hdr = self.headers.get("Cookie", "")
        if not cookie_hdr:
            return {}
        jar = SimpleCookie()
        try:
            jar.load(cookie_hdr)
        except Exception:
            return {}
        return {k: m.value for k, m in jar.items()}

    def _client_ip(self) -> str:
        if os.environ.get("TRUST_PROXY", "false").strip().lower() in ("1", "true", "yes"):
            xff = self.headers.get("X-Forwarded-For", "").strip()
            if xff:
                return xff.split(",", 1)[0].strip()
        return self.client_address[0] if self.client_address else "unknown"

    def _get_active_session(self):
        if not _HAS_AUTH:
            return None
        token = self._get_cookies().get(SESSION_COOKIE, "")
        return _auth.get_session(token) if token else None

    def _origin_is_trusted(self) -> bool:
        origin = self.headers.get("Origin", "").strip()
        referer = self.headers.get("Referer", "").strip()
        if not origin and not referer:
            return True  # Non-browser / same-origin direct client; CSRF token still enforced.
        allowed = _trusted_origins()
        host = self.headers.get("Host", "").strip().lower()
        if host:
            allowed.add(f"http://{host}")
            allowed.add(f"https://{host}")
        candidate = origin or referer
        parsed = urlparse(candidate)
        cand_origin = f"{parsed.scheme}://{parsed.netloc}".rstrip("/").lower()
        return cand_origin in allowed

    def _verify_csrf(self, session=None) -> bool:
        if not self._origin_is_trusted():
            return False
        sent = self.headers.get("X-CSRF-Token", "").strip()
        if not sent:
            return False
        if session is not None:
            return _auth.constant_time_equals(sent, session.get("csrf_token", ""))
        cookie_csrf = self._get_cookies().get(CSRF_COOKIE, "")
        return _auth.constant_time_equals(sent, cookie_csrf)

    def _rate_limit_or_429(self, checks: list[tuple[str, str]]) -> bool:
        for rule, ident in checks:
            allowed, retry_after = _auth.check_rate_limit(rule, ident)
            if not allowed:
                self._send(
                    429,
                    {"error": _auth.MSG_RATE_LIMITED},
                    extra_headers={"Retry-After": str(retry_after)},
                    no_store=True,
                )
                return False
        return True

    def _ensure_csrf_cookie(self, session=None):
        if session is not None:
            token = session["csrf_token"]
            cookie = _build_cookie_header(CSRF_COOKIE, token, max_age=604800, http_only=False)
            return token, cookie
        existing = self._get_cookies().get(CSRF_COOKIE, "")
        if existing and len(existing) >= 20:
            return existing, None
        token = secrets.token_urlsafe(32)
        cookie = _build_cookie_header(CSRF_COOKIE, token, max_age=86400, http_only=False)
        return token, cookie

    # ── GET ───────────────────────────────────────────────────────────────────
    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)

        if u.path in ("/", "/index.html"):
            self._send(200, INDEX.read_bytes(), "text/html; charset=utf-8")

        elif u.path == "/presentation.html":
            pres_file = Path(__file__).parent / "presentation.html"
            if pres_file.exists():
                self._send(200, pres_file.read_bytes(), "text/html; charset=utf-8")
            else:
                self._send(404, {"error": "presentation not found"})

        elif u.path == "/api/health":
            try:
                requests.get(f"{BACKEND}/headlines?limit=1", timeout=3).raise_for_status()
                self._send(200, {"gateway": "ok", "news_service": "ok", "ai": not _AI_OFFLINE, "crypto": _HAS_CRYPTO, "trends": _HAS_TRENDS, "auth": _HAS_AUTH, "notifications": _HAS_NOTIF})
            except Exception:
                self._send(200, {"gateway": "ok", "news_service": "down", "ai": not _AI_OFFLINE, "crypto": _HAS_CRYPTO, "trends": _HAS_TRENDS, "auth": _HAS_AUTH, "notifications": _HAS_NOTIF})

        elif u.path == "/api/config":
            sse_base = os.environ.get("PUBLIC_SSE_BASE_URL", "").strip().rstrip("/")
            return self._send(
                200,
                {
                    "sse_base_url": sse_base,
                    "db_mode": "turso" if db_adapter.is_turso_enabled() else "sqlite",
                },
                no_store=True,
            )

        elif u.path == "/api/auth/csrf":
            if not _HAS_AUTH:
                return self._send(503, {"error": "auth service unavailable"}, no_store=True)
            session = self._get_active_session()
            token, set_cookie = self._ensure_csrf_cookie(session)
            cookies = [set_cookie] if set_cookie else None
            self._send(200, {"csrf_token": token}, cookies=cookies, no_store=True)

        elif u.path == "/api/auth/me":
            if not _HAS_AUTH:
                return self._send(503, {"error": "auth service unavailable"}, no_store=True)
            req_ver = _auth.require_email_verification()
            session = self._get_active_session()
            if not session:
                token, set_cookie = self._ensure_csrf_cookie(None)
                cookies = [set_cookie] if set_cookie else None
                return self._send(200, {"authenticated": False, "csrf_token": token, "require_email_verification": req_ver}, cookies=cookies, no_store=True)
            self._send(200, {"authenticated": True, "user": session["user"], "csrf_token": session["csrf_token"], "require_email_verification": req_ver}, no_store=True)

        # ── Phase 2 Personal Dashboard / Profile Endpoints (auth required) ──
        elif u.path == "/api/profile":
            self._handle_profile_get(q)

        elif u.path == "/api/profile/avatar":
            self._handle_avatar_get(q)

        elif re.match(r"^/api/users/(\d+)/(profile|avatar)$", u.path):
            m = re.match(r"^/api/users/(\d+)/(profile|avatar)$", u.path)
            target_id = int(m.group(1))
            resource = m.group(2)
            self._handle_scoped_user_get(target_id, resource)

        # ── Phase 3 Smart Notification Endpoints (auth required) ─────────────
        elif u.path == "/api/notifications/preferences":
            self._handle_notif_prefs_get(q)

        elif u.path == "/api/notifications":
            self._handle_notif_inbox_get(q)

        elif u.path == "/api/headlines/stream":
            self._stream_news()

        elif u.path == "/api/headlines":
            try:
                r = requests.get(f"{BACKEND}/headlines", params=u.query and dict(
                    p.split("=", 1) for p in u.query.split("&") if "=" in p), timeout=10)
                self._send(r.status_code, r.content)
            except Exception:
                self._send(502, {"error": "news service unreachable"})

        elif u.path == "/api/bot-events":
            with _events_lock:
                self._send(200, _get_valid_bot_events())

        elif u.path == "/api/summarize":
            title = q.get("title", [""])[0]
            url   = q.get("url",   [""])[0]
            self._send(200, self._do_summarize(title, url))

        elif u.path == "/api/explain":
            title = q.get("title", [""])[0]
            self._send(200, self._do_explain(title))

        elif u.path == "/api/crypto":
            if not _HAS_CRYPTO:
                self._send(503, {"error": "crypto service not running"})
            else:
                self._send(200, _crypto.get_current_crypto())

        elif u.path == "/api/crypto/history":
            if not _HAS_CRYPTO:
                self._send(503, {"error": "crypto service not running"})
            else:
                coin    = q.get("coin", ["bitcoin"])[0]
                minutes = int(q.get("minutes", ["60"])[0])
                self._send(200, _crypto.get_crypto_history(coin, minutes))

        elif u.path == "/api/crypto/stream":
            if not _HAS_CRYPTO:
                self._send(503, {"error": "crypto service not running"})
            else:
                self._stream_crypto()

        elif u.path == "/api/github":
            force = q.get("refresh", ["0"])[0] in ("1", "true")
            page = int(q.get("page", ["1"])[0]) if q.get("page", ["1"])[0].isdigit() else 1
            self._send(200, get_github_trending(force_refresh=force, page=page))

        elif u.path == "/api/top-stories":
            if not _HAS_TRENDS:
                self._send(503, {"error": "trends discovery service unavailable"})
            else:
                try:
                    force = q.get("refresh", ["0"])[0] in ("1", "true")
                    self._send(200, _trends.get_top_stories(force_refresh=force))
                except Exception as exc:
                    self._send(500, {"error": f"top stories discovery failed: {exc}"})

        else:
            self._send(404, {"error": "not found"})

    # ── POST ──────────────────────────────────────────────────────────────────
    def do_POST(self):
        u = urlparse(self.path)

        if u.path == "/api/bot-event":
            try:
                event = self._read_json()
                event.setdefault("ts", time.time())
                ev_key = str(event.get("event_key") or "").strip()
                reply_sig = str(event.get("reply") or "").strip()[:140]
                is_dup = False
                with _events_lock:
                    for existing in _bot_events:
                        if ev_key and str(existing.get("event_key") or "") == ev_key:
                            is_dup = True
                            break
                        if not ev_key and existing.get("flow") == event.get("flow") and str(existing.get("reply") or "").strip()[:140] == reply_sig:
                            if abs(float(event.get("ts", 0)) - float(existing.get("ts", 0))) < 300:
                                is_dup = True
                                break
                    if not is_dup:
                        _bot_events.appendleft(event)
                        _save_bot_events()
                if not is_dup and _HAS_NOTIF:
                    try:
                        _notif.dispatch_event(event)
                    except Exception as _dispatch_exc:
                        print("[notifications] dispatch error:", _dispatch_exc)
                if not is_dup:
                    print(f"[bot-event] flow={event.get('flow')!r} mobile={event.get('mobile')!r}")
                self._send(200, {"ok": True, "duplicate": is_dup})
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        elif u.path == "/api/summarize":
            try:
                body = self._read_json()
                self._send(200, self._do_summarize(body.get("title", ""), body.get("url", "")))
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        elif u.path == "/api/explain":
            try:
                body = self._read_json()
                self._send(200, self._do_explain(body.get("title", "")))
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        elif u.path == "/api/news/summary":
            try:
                body = self._read_json()
                headlines = body.get("headlines", [])
                self._send(200, self._do_news_summary(headlines))
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        elif u.path == "/api/crypto/summary":
            try:
                body = self._read_json()
                self._send(200, self._do_crypto_summary(body.get("coins", [])))
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        elif u.path == "/api/crypto/eli15":
            try:
                body = self._read_json()
                self._send(200, self._do_crypto_eli15(body.get("coins", [])))
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        elif u.path == "/api/ask":
            try:
                body = self._read_json()
                self._send(200, self._do_ask(
                    body.get("question", ""),
                    body.get("history", []),
                    body.get("conversation_id", "")
                ))
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        elif u.path == "/api/top-stories/refresh":
            if not _HAS_TRENDS:
                self._send(503, {"error": "trends discovery service unavailable"})
            else:
                try:
                    self._send(200, _trends.refresh_top_stories(force=True))
                except Exception as exc:
                    self._send(500, {"error": f"top stories refresh failed: {exc}"})

        # ── Phase 1 Authentication Endpoints ─────────────────────────────────
        elif u.path.startswith("/api/auth/"):
            try:
                self._handle_auth_post(u.path)
            except Exception as exc:
                print(f"[auth] error on {u.path}:", exc)
                self._send(503, {"error": "Authentication service is briefly busy. Please try again."}, no_store=True)

        # ── Phase 2 Personal Dashboard / Profile Endpoints ───────────────────
        elif u.path in ("/api/profile", "/api/profile/password", "/api/profile/avatar", "/api/profile/avatar/delete"):
            self._handle_profile_write(u.path, parse_qs(u.query))

        elif re.match(r"^/api/users/(\d+)/(profile|avatar)$", u.path):
            m = re.match(r"^/api/users/(\d+)/(profile|avatar)$", u.path)
            self._handle_scoped_user_write(int(m.group(1)), m.group(2), parse_qs(u.query))

        # ── Phase 3 Smart Notification Endpoints ─────────────────────────────
        elif u.path == "/api/notifications/preferences":
            self._handle_notif_prefs_write(parse_qs(u.query))

        elif u.path == "/api/notifications/read":
            self._handle_notif_read_write()

        else:
            self._send(404, {"error": "not found"})

    # ── PATCH / PUT / DELETE (Phase 2 & 3) ────────────────────────────────────
    def do_PUT(self):
        u = urlparse(self.path)
        if u.path == "/api/notifications/preferences":
            return self._handle_notif_prefs_write(parse_qs(u.query))
        self._drain_small_body()
        self._send(404, {"error": "not found"}, no_store=True)

    def do_PATCH(self):
        u = urlparse(self.path)
        if u.path == "/api/profile":
            return self._handle_profile_write(u.path, parse_qs(u.query))
        if u.path == "/api/notifications/preferences":
            return self._handle_notif_prefs_write(parse_qs(u.query))
        m = re.match(r"^/api/users/(\d+)/profile$", u.path)
        if m:
            return self._handle_scoped_user_write(int(m.group(1)), "profile", parse_qs(u.query))
        self._drain_small_body()
        self._send(404, {"error": "not found"}, no_store=True)

    def _handle_notif_prefs_get(self, q: dict):
        if not _HAS_NOTIF:
            return self._send(503, {"error": "notifications service unavailable"}, no_store=True)
        session = self._require_session_or_401()
        if not session:
            return
        if "user_id" in q and q["user_id"] and q["user_id"][0].strip() != str(session["user"]["id"]):
            return self._send(403, {"error": "Forbidden: you can only view your own preferences."}, no_store=True)
        prefs = _notif.get_preferences(session["user"]["id"])
        return self._send(
            200,
            {"ok": True, "preferences": prefs, "available_topics": _notif.AVAILABLE_TOPICS},
            no_store=True,
        )

    def _handle_notif_prefs_write(self, q: dict):
        if not _HAS_NOTIF:
            self._drain_small_body()
            return self._send(503, {"error": "notifications service unavailable"}, no_store=True)
        session = self._require_session_or_401()
        if not session:
            return
        if not self._verify_csrf(session):
            self._drain_small_body()
            return self._send(403, {"error": "Invalid or missing CSRF token. Please refresh and try again."}, no_store=True)
        user_id = session["user"]["id"]
        if "user_id" in q and q["user_id"] and q["user_id"][0].strip() != str(user_id):
            self._drain_small_body()
            return self._send(403, {"error": "Forbidden: you can only edit your own preferences."}, no_store=True)
        try:
            body = self._read_json(max_bytes=8192)
            if not isinstance(body, dict):
                return self._send(400, {"error": "Invalid JSON body."}, no_store=True)
        except Exception:
            return self._send(400, {"error": "Invalid request payload."}, no_store=True)
        if "user_id" in body and str(body["user_id"]) != str(user_id):
            return self._send(403, {"error": "Forbidden: you can only edit your own preferences."}, no_store=True)
        code, payload = _notif.save_preferences(user_id, body)
        return self._send(code, payload, no_store=True)

    def _handle_notif_inbox_get(self, q: dict):
        if not _HAS_NOTIF:
            return self._send(503, {"error": "notifications service unavailable"}, no_store=True)
        session = self._require_session_or_401()
        if not session:
            return
        if "user_id" in q and q["user_id"] and q["user_id"][0].strip() != str(session["user"]["id"]):
            return self._send(403, {"error": "Forbidden: you can only view your own notifications."}, no_store=True)
        try:
            limit = int(q.get("limit", ["30"])[0])
        except ValueError:
            limit = 30
        items = _notif.get_user_inbox(session["user"]["id"], limit=limit)
        unread = sum(1 for it in items if not it["is_read"])
        return self._send(200, {"ok": True, "notifications": items, "unread_count": unread}, no_store=True)

    def _handle_notif_read_write(self):
        if not _HAS_NOTIF:
            self._drain_small_body()
            return self._send(503, {"error": "notifications service unavailable"}, no_store=True)
        session = self._require_session_or_401()
        if not session:
            return
        if not self._verify_csrf(session):
            self._drain_small_body()
            return self._send(403, {"error": "Invalid or missing CSRF token. Please refresh and try again."}, no_store=True)
        try:
            body = self._read_json(max_bytes=4096)
            if not isinstance(body, dict):
                body = {}
        except Exception:
            return self._send(400, {"error": "Invalid request payload."}, no_store=True)
        ids = body.get("ids") if isinstance(body.get("ids"), list) else None
        updated = _notif.mark_notifications_read(session["user"]["id"], ids)
        return self._send(200, {"ok": True, "updated": updated}, no_store=True)

    def do_DELETE(self):
        u = urlparse(self.path)
        if u.path == "/api/profile/avatar":
            return self._handle_profile_write("/api/profile/avatar/delete", parse_qs(u.query))
        m = re.match(r"^/api/users/(\d+)/avatar$", u.path)
        if m:
            return self._handle_scoped_user_write(int(m.group(1)), "avatar_delete", parse_qs(u.query))
        self._drain_small_body()
        self._send(404, {"error": "not found"}, no_store=True)

    def _drain_small_body(self, cap=262144):
        try:
            cl = int(self.headers.get("Content-Length", "0"))
            if 0 < cl <= cap:
                self.rfile.read(cl)
        except Exception:
            pass

    def _parse_multipart_upload(self, content_type: str, raw_body: bytes) -> tuple[bytes | None, dict[str, str]]:
        """Parse multipart/form-data cleanly using stdlib email.parser (Python 3.14 safe)."""
        fields: dict[str, str] = {}
        file_bytes: bytes | None = None
        msg_bytes = f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode("latin-1") + raw_body
        msg = BytesParser(policy=email_default_policy).parsebytes(msg_bytes)
        if not msg.is_multipart():
            return None, fields
        for part in msg.iter_parts():
            name = part.get_param("name", header="content-disposition")
            filename = part.get_filename()
            payload = part.get_payload(decode=True) or b""
            if filename or name in ("avatar", "photo", "file"):
                if file_bytes is None and filename is not None:
                    file_bytes = payload
                elif file_bytes is None and name in ("avatar", "photo", "file") and payload:
                    file_bytes = payload
            elif name:
                fields[name] = payload.decode("utf-8", errors="ignore").strip()
        return file_bytes, fields

    def _require_session_or_401(self):
        if not _HAS_AUTH:
            self._drain_small_body()
            self._send(503, {"error": "auth service unavailable"}, no_store=True)
            return None
        session = self._get_active_session()
        if not session:
            self._drain_small_body()
            self._send(401, {"error": "Authentication required."}, no_store=True)
            return None
        return session

    def _handle_profile_get(self, q: dict):
        session = self._require_session_or_401()
        if not session:
            return
        if "user_id" in q and q["user_id"]:
            req_id = q["user_id"][0].strip()
            if req_id != str(session["user"]["id"]):
                return self._send(403, {"error": "Forbidden: you can only view your own profile."}, no_store=True)
        profile = _auth.get_user_profile(session["user"]["id"])
        if not profile:
            return self._send(404, {"error": "Account not found."}, no_store=True)
        return self._send(200, {"ok": True, "user": profile}, no_store=True)

    def _handle_avatar_get(self, q: dict):
        session = self._require_session_or_401()
        if not session:
            return
        if "user_id" in q and q["user_id"]:
            req_id = q["user_id"][0].strip()
            if req_id != str(session["user"]["id"]):
                return self._send(403, {"error": "Forbidden: you can only view your own profile photo."}, no_store=True)
        found = _auth.get_user_avatar_bytes(session["user"]["id"])
        if not found:
            return self._send(404, {"error": "No profile photo set."}, no_store=True)
        img_bytes, mime = found
        return self._send(
            200,
            img_bytes,
            ctype=mime,
            extra_headers={
                "Cache-Control": "private, no-store, max-age=0",
                "Content-Disposition": 'inline; filename="avatar.webp"',
            },
            no_store=True,
        )

    def _handle_scoped_user_get(self, target_id: int, resource: str):
        session = self._require_session_or_401()
        if not session:
            return
        if target_id != session["user"]["id"]:
            return self._send(403, {"error": "Forbidden: you can only access your own data."}, no_store=True)
        if resource == "profile":
            return self._handle_profile_get({})
        return self._handle_avatar_get({})

    def _handle_scoped_user_write(self, target_id: int, resource: str, q: dict):
        session = self._require_session_or_401()
        if not session:
            return
        if target_id != session["user"]["id"]:
            self._drain_small_body()
            return self._send(403, {"error": "Forbidden: you can only edit your own data."}, no_store=True)
        if resource == "profile":
            return self._handle_profile_write("/api/profile", q)
        if resource == "avatar_delete":
            return self._handle_profile_write("/api/profile/avatar/delete", q)
        return self._handle_profile_write("/api/profile/avatar", q)

    def _handle_profile_write(self, path: str, q: dict):
        session = self._require_session_or_401()
        if not session:
            return
        if not self._verify_csrf(session):
            self._drain_small_body()
            return self._send(403, {"error": "Invalid or missing CSRF token. Please refresh and try again."}, no_store=True)

        user_id = session["user"]["id"]
        if "user_id" in q and q["user_id"] and q["user_id"][0].strip() != str(user_id):
            self._drain_small_body()
            return self._send(403, {"error": "Forbidden: you can only edit your own data."}, no_store=True)

        ip = self._client_ip()

        if path == "/api/profile":
            if not self._rate_limit_or_429([("profile_user", str(user_id))]):
                self._drain_small_body()
                return
            try:
                body = self._read_json(max_bytes=4096)
                if not isinstance(body, dict):
                    return self._send(400, {"error": "Invalid JSON body."}, no_store=True)
            except Exception:
                return self._send(400, {"error": "Invalid request payload."}, no_store=True)
            # Reject explicit attempts to edit another user's record
            for key in ("user_id", "id"):
                if key in body and str(body[key]) != str(user_id):
                    return self._send(403, {"error": "Forbidden: you can only edit your own profile."}, no_store=True)
            code, payload = _auth.update_user_profile(user_id, body.get("username", ""))
            return self._send(code, payload, no_store=True)

        if path == "/api/profile/password":
            if not self._rate_limit_or_429([("password_change_user", str(user_id))]):
                self._drain_small_body()
                return
            try:
                body = self._read_json(max_bytes=4096)
                if not isinstance(body, dict):
                    return self._send(400, {"error": "Invalid JSON body."}, no_store=True)
            except Exception:
                return self._send(400, {"error": "Invalid request payload."}, no_store=True)
            for key in ("user_id", "id"):
                if key in body and str(body[key]) != str(user_id):
                    return self._send(403, {"error": "Forbidden: you can only edit your own account."}, no_store=True)
            cur_tok = self._get_cookies().get(SESSION_COOKIE, "")
            code, payload = _auth.change_user_password(
                user_id,
                body.get("current_password", ""),
                body.get("new_password", ""),
                keep_session_token=cur_tok,
            )
            return self._send(code, payload, no_store=True)

        if path == "/api/profile/avatar/delete":
            if not self._rate_limit_or_429([("avatar_user", str(user_id)), ("avatar_ip", ip)]):
                self._drain_small_body()
                return
            self._drain_small_body(cap=4096)
            code, payload = _auth.remove_user_avatar(user_id)
            return self._send(code, payload, no_store=True)

        # POST /api/profile/avatar (upload or replace)
        if not self._rate_limit_or_429([("avatar_user", str(user_id)), ("avatar_ip", ip)]):
            self._drain_small_body(cap=3 * 1024 * 1024)
            return

        max_upload_wire = _auth.MAX_AVATAR_BYTES + 65536
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self._send(400, {"error": "Invalid Content-Length."}, no_store=True)
        if length <= 0:
            return self._send(400, {"error": "Please choose an image file to upload."}, no_store=True)
        if length > max_upload_wire:
            self._drain_small_body(cap=3 * 1024 * 1024)
            return self._send(413, {"error": "Profile photo must be 2 MB or smaller."}, no_store=True)

        raw_body = self.rfile.read(length)
        ctype = self.headers.get("Content-Type", "")
        if "multipart/form-data" in ctype.lower():
            file_bytes, fields = self._parse_multipart_upload(ctype, raw_body)
            if "user_id" in fields and fields["user_id"] != str(user_id):
                return self._send(403, {"error": "Forbidden: you can only edit your own profile photo."}, no_store=True)
            if file_bytes is None:
                return self._send(400, {"error": "No image file found in upload."}, no_store=True)
        else:
            file_bytes = raw_body

        code, payload = _auth.save_user_avatar(user_id, file_bytes)
        return self._send(code, payload, no_store=True)

    def _handle_auth_post(self, path: str):
        if not _HAS_AUTH:
            return self._send(503, {"error": "auth service unavailable"}, no_store=True)

        session = self._get_active_session()
        if not self._verify_csrf(session):
            # Drain small request body before replying so Windows sockets don't RST on early 403
            try:
                cl = int(self.headers.get("Content-Length", "0"))
                if 0 < cl <= 65536:
                    self.rfile.read(cl)
            except Exception:
                pass
            return self._send(403, {"error": "Invalid or missing CSRF token. Please refresh and try again."}, no_store=True)

        try:
            body = self._read_json(max_bytes=16384)
            if not isinstance(body, dict):
                return self._send(400, {"error": "Invalid JSON body."}, no_store=True)
        except Exception:
            return self._send(400, {"error": "Invalid request payload."}, no_store=True)

        ip = self._client_ip()

        if path == "/api/auth/register":
            raw_email = str(body.get("gmail", body.get("email", "")) or "")
            ok_e, _disp, canon_e, _err_e = _auth.normalize_gmail(raw_email)
            checks = [("register_ip", ip)]
            if ok_e:
                checks.append(("register_email", canon_e))
            if not self._rate_limit_or_429(checks):
                return
            prev_tok = self._get_cookies().get(SESSION_COOKIE, "")
            code, payload, sess_info = _auth.register_user(
                body.get("username", ""),
                raw_email,
                body.get("password", ""),
                ip=ip,
                user_agent=self.headers.get("User-Agent", ""),
                previous_session_token=prev_tok,
            )
            cookies = None
            if sess_info is not None:
                raw_session, csrf_tok, ttl = sess_info
                cookies = [
                    _build_cookie_header(SESSION_COOKIE, raw_session, max_age=ttl, http_only=True),
                    _build_cookie_header(CSRF_COOKIE, csrf_tok, max_age=ttl, http_only=False),
                ]
            return self._send(code, payload, cookies=cookies, no_store=True)

        elif path == "/api/auth/verify-email":
            if not self._rate_limit_or_429([("verify_ip", ip)]):
                return
            code, payload = _auth.verify_email_token(body.get("token", ""))
            return self._send(code, payload, no_store=True)

        elif path == "/api/auth/resend-verification":
            raw_email = str(body.get("gmail", body.get("email", "")) or "")
            ok_e, _disp, canon_e, _err_e = _auth.normalize_gmail(raw_email)
            checks = [("resend_ip", ip)]
            if ok_e:
                checks.append(("resend_email", canon_e))
            if not self._rate_limit_or_429(checks):
                return
            code, payload = _auth.resend_verification(raw_email)
            return self._send(code, payload, no_store=True)

        elif path == "/api/auth/login":
            raw_email = str(body.get("gmail", body.get("email", "")) or "")
            ok_e, _disp, canon_e, _err_e = _auth.normalize_gmail(raw_email)
            checks = [("login_ip", ip)]
            if ok_e:
                checks.append(("login_email", canon_e))
            if not self._rate_limit_or_429(checks):
                return
            prev_tok = self._get_cookies().get(SESSION_COOKIE, "")
            code, payload, sess_info = _auth.login_user(
                raw_email,
                body.get("password", ""),
                ip=ip,
                user_agent=self.headers.get("User-Agent", ""),
                previous_session_token=prev_tok,
            )
            cookies = None
            if sess_info is not None:
                raw_session, csrf_tok, ttl = sess_info
                cookies = [
                    _build_cookie_header(SESSION_COOKIE, raw_session, max_age=ttl, http_only=True),
                    _build_cookie_header(CSRF_COOKIE, csrf_tok, max_age=ttl, http_only=False),
                ]
            return self._send(code, payload, cookies=cookies, no_store=True)

        elif path == "/api/auth/logout":
            raw_session = self._get_cookies().get(SESSION_COOKIE, "")
            if raw_session:
                _auth.delete_session(raw_session)
            new_csrf = secrets.token_urlsafe(32)
            cookies = [
                _build_cookie_header(SESSION_COOKIE, "", max_age=0, http_only=True),
                _build_cookie_header(CSRF_COOKIE, new_csrf, max_age=86400, http_only=False),
            ]
            return self._send(200, {"ok": True, "csrf_token": new_csrf}, cookies=cookies, no_store=True)

        elif path == "/api/auth/forgot-password":
            raw_email = str(body.get("gmail", body.get("email", "")) or "")
            ok_e, _disp, canon_e, _err_e = _auth.normalize_gmail(raw_email)
            checks = [("forgot_ip", ip)]
            if ok_e:
                checks.append(("forgot_email", canon_e))
            if not self._rate_limit_or_429(checks):
                return
            code, payload = _auth.request_password_reset(raw_email)
            return self._send(code, payload, no_store=True)

        elif path == "/api/auth/reset-password":
            if not self._rate_limit_or_429([("reset_ip", ip)]):
                return
            code, payload = _auth.reset_password(
                body.get("token", ""),
                body.get("password", ""),
            )
            cookies = None
            if code == 200:
                new_csrf = secrets.token_urlsafe(32)
                cookies = [
                    _build_cookie_header(SESSION_COOKIE, "", max_age=0, http_only=True),
                    _build_cookie_header(CSRF_COOKIE, new_csrf, max_age=86400, http_only=False),
                ]
                payload["csrf_token"] = new_csrf
            return self._send(code, payload, cookies=cookies, no_store=True)

        return self._send(404, {"error": "not found"}, no_store=True)

    # ── AI action helpers ─────────────────────────────────────────────────────
    def _do_summarize(self, title, url=""):
        if not title:
            return {"error": "title required"}
        if GEMINI_KEY:
            prompt = (
                f"Summarize this tech news headline in a structured way:\n"
                f"Headline: {title}\nURL: {url or 'N/A'}\n\n"
                "Return JSON with keys: title, summary (2-3 sentences), why_it_matters (1 sentence), "
                "key_points (list of 3 strings). No markdown fences, just raw JSON."
            )
            text = _gemini_call(prompt)
            if text:
                try:
                    clean = text.strip().lstrip('```json').lstrip('```').rstrip('```').strip()
                    result = json.loads(clean)
                    result["ai_mode"] = True
                    result["source"] = url or "Hacker News"
                    return result
                except Exception:
                    pass  # fall through to rule-based
        result = generate_summary(title, url)
        result["ai_offline"] = not bool(GEMINI_KEY)
        return result

    def _do_explain(self, title):
        if not title:
            return {"error": "title required"}
        if GEMINI_KEY:
            prompt = (
                f"Explain this tech news headline to a curious 15-year-old in 2-3 sentences:\n"
                f"Headline: {title}\n"
                "Be friendly, use simple analogies, avoid jargon. Return plain text only."
            )
            text = _gemini_call(prompt)
            if text:
                return {"title": title, "simple_explanation": text.strip(), "ai_mode": True}
        result = generate_eli15(title)
        result["ai_offline"] = not bool(GEMINI_KEY)
        return result

    def _do_news_summary(self, headlines: list):
        if not headlines:
            return {"error": "no headlines provided"}
        items_text = "\n".join(f"- {h}" for h in headlines[:10])
        if GEMINI_KEY:
            prompt = (
                "You are a tech news editor. Summarize the following top news headlines into a "
                "cohesive 3-4 sentence news brief for a busy reader. Mention key themes, companies, "
                "and trends. Conclude with 1 sentence about what to watch next.\n\n"
                f"Headlines:\n{items_text}\n\nReturn plain text only."
            )
            text = _gemini_call(prompt)
            if text:
                return {"summary": text.strip(), "count": len(headlines), "ai_mode": True}
        # fallback
        summary = f"Today's top {len(headlines)} stories cover: " + "; ".join(str(h)[:60] for h in headlines[:5]) + "."
        return {"summary": summary, "count": len(headlines), "ai_mode": False, "ai_offline": not bool(GEMINI_KEY)}

    def _do_crypto_summary(self, coins: list):
        if not coins:
            coins = _crypto.get_current_crypto() if _HAS_CRYPTO else []
        if not coins:
            return {"error": "no crypto data available"}
        coin_lines = "\n".join(
            f"- {c['name']} ({c['symbol']}): ${c['price']:,.2f}, 24h {c['change_24h']:+.2f}%"
            for c in coins[:10]
        )
        if GEMINI_KEY:
            prompt = (
                "You are a professional cryptocurrency market analyst. "
                "Provide a detailed daily market behavior breakdown that explicitly explains the behavior of EVERY cryptocurrency in the list below for today.\n\n"
                f"Tracked Cryptocurrencies Today:\n{coin_lines}\n\n"
                "Requirements:\n"
                "1. Mention EVERY cryptocurrency from the list by name and symbol.\n"
                "2. For each coin, write a clear, dedicated bullet point or sentence explaining its exact behavior today (trend, strength, gain or drop, volatility).\n"
                "3. Conclude with an overall market sentiment takeaway.\n"
                "4. End with a non-financial advice disclaimer.\n"
                "Return clean, readable text."
            )
            text = _gemini_call(prompt)
            if text:
                return {"summary": text.strip(), "ai_mode": True}
        # Detailed fallback explaining every coin
        lines = ["Today's Cryptocurrency Market Behavior:"]
        for c in coins[:10]:
            pct = c.get("change_24h", 0) or 0
            if pct > 3:
                desc = "surging strongly with aggressive buy-side momentum"
            elif pct > 0:
                desc = "holding moderate upward gains in stable trading"
            elif pct > -3:
                desc = "experiencing minor profit-taking and consolidation"
            else:
                desc = "facing steep sell-off pressure and downside volatility"
            lines.append(f"• {c['name']} ({c['symbol']}): ${c['price']:,.2f} ({pct:+.2f}% 24h) — {desc}.")
        lines.append("\nNot financial advice.")
        return {"summary": "\n".join(lines), "ai_mode": False, "ai_offline": not bool(GEMINI_KEY)}

    def _do_crypto_eli15(self, coins: list):
        if not coins:
            coins = _crypto.get_current_crypto() if _HAS_CRYPTO else []
        if not coins:
            return {"error": "no crypto data available"}
        coin_lines = "\n".join(
            f"- {c['name']} ({c['symbol']}): ${c['price']:,.2f}, 24h {c['change_24h']:+.2f}%"
            for c in coins[:10]
        )
        if GEMINI_KEY:
            prompt = (
                "Explain the behavior of EVERY cryptocurrency in this list to a curious 15-year-old using simple, fun terms and clear everyday analogies.\n\n"
                f"Coins Today:\n{coin_lines}\n\n"
                "Instructions:\n"
                "1. Go through EVERY single coin listed above by name.\n"
                "2. For each coin, give a fun 1-2 sentence explanation of what it is and how it behaved today (whether it climbed like a rocket, stayed steady like a rock, or dipped down, and why in simple words).\n"
                "3. Keep the language simple, engaging, and friendly.\n"
                "4. Conclude with: 'Remember, crypto moves fast — this is not financial advice!'"
            )
            text = _gemini_call(prompt)
            if text:
                return {"explanation": text.strip(), "ai_mode": True}
        # Detailed fallback explaining every coin
        lines = ["Today's Crypto Market Explained for 15-Year-Olds:"]
        for c in coins[:10]:
            pct = c.get("change_24h", 0) or 0
            if pct > 2:
                vibe = "People were super excited buying it up today, like a sneaker drop!"
            elif pct >= 0:
                vibe = "Cruising smoothly along, staying pretty calm and steady today."
            else:
                vibe = "Taking a little breather and dipping down like a roller coaster."
            lines.append(f"• {c['name']} ({c['symbol']}): Worth ${c['price']:,.2f} ({pct:+.2f}% today) — {vibe}")
        lines.append("\nRemember, crypto moves fast — this is not financial advice!")
        return {"explanation": "\n".join(lines), "ai_mode": False, "ai_offline": not bool(GEMINI_KEY)}

    def _do_ask(self, question: str, history: list, conversation_id: str = ""):
        if not question:
            return {"error": "question required"}
        if not GEMINI_KEY:
            return {
                "answer": "AI is offline. Please set GEMINI_API_KEY in your .env file.",
                "ai_mode": False,
                "ai_offline": True,
                "conversation_id": conversation_id,
            }
        # Build context from latest news + crypto
        news_ctx = ""
        try:
            r = requests.get(f"{BACKEND}/headlines?limit=20", timeout=5)
            if r.ok:
                headlines = [h.get("title", "") for h in r.json()[:20]]
                news_ctx = "Latest news headlines:\n" + "\n".join(f"- {h}" for h in headlines)
        except Exception:
            pass

        crypto_ctx = ""
        if _HAS_CRYPTO:
            try:
                coins = _crypto.get_current_crypto()
                crypto_ctx = "\nLive crypto prices:\n" + "\n".join(
                    f"- {c['name']}: ${c['price']:,.2f} (24h {c['change_24h']:+.2f}%)"
                    for c in coins[:10]
                )
            except Exception:
                pass

        # Context Limiting: keep system prompt + most recent messages (up to 10 messages)
        # and truncate individually long messages to avoid token exhaustion.
        history_ctx = ""
        if history and isinstance(history, list):
            trimmed = history[-10:] if len(history) > 10 else history
            hist_lines = []
            for m in trimmed:
                if not isinstance(m, dict):
                    continue
                role = "User" if m.get("role") == "user" else "Assistant"
                content = str(m.get("content", "")).strip()
                if len(content) > 1200:
                    content = content[:1197] + "..."
                if content:
                    hist_lines.append(f"{role}: {content}")
            if hist_lines:
                history_ctx = "\nPrevious conversation history:\n" + "\n".join(hist_lines)

        # Real-time Web Search grounding
        web_ctx = ""
        try:
            web_snippets = _live_web_search(question)
            if web_snippets:
                web_ctx = "\nLive Internet Search Results (current as of today):\n" + "\n".join(f"- {s}" for s in web_snippets)
        except Exception as e:
            print("[gateway] web search error:", e)

        today_str = datetime.datetime.now().strftime("%B %Y")

        prompt = (
            f"You are News Pulse AI — an expert, comprehensive technology, markets, and cryptocurrency assistant.\n"
            f"Today's date is: {today_str}.\n\n"
            f"{news_ctx}\n{crypto_ctx}\n{web_ctx}\n{history_ctx}\n\n"
            "SOURCES (use in this order):\n"
            "1. APP DATA: the Top Stories, Live Crypto prices and live alerts provided above. Treat these as the primary source for this app.\n"
            "2. INTERNET SEARCH: The Live Internet Search Results provided above contain up-to-date real-world facts from the web. Use them directly to answer questions about recent hardware, releases, prices, companies, and current events. Never answer from obsolete memory.\n"
            "3. GENERAL KNOWLEDGE: only for background and explanations that don't change over time.\n"
            "If sources disagree, prefer the most recent one and mention the difference.\n\n"
            "HOW TO ANSWER:\n"
            "- Start with a direct answer in 1-2 sentences.\n"
            "- Then give supporting details as short bullet points (max 5), with key numbers, names and dates in bold.\n"
            "- For 'why is X up/down' questions, use three short parts: Current price and change, Likely reasons, What to watch.\n"
            "- For 'explain this headline' questions, use two parts: What happened, Why it matters.\n"
            "- Do NOT include a 'Sources:' line or citations list in the answer; provide only the direct answer and content.\n"
            "- Keep answers under 150 words unless the user asks for more detail.\n"
            "- Use plain language. Don't repeat the question or add filler.\n"
            "- Use earlier messages in this conversation to understand follow-up questions.\n"
            "- If you can't find reliable information, say so and share what you did find. Never invent prices, quotes, numbers or sources.\n"
            "- For crypto and finance, give information, not financial advice. Add a one-line reminder only if the user asks whether to buy or sell.\n\n"
            f"User question: {question}"
        )
        text = _gemini_call(prompt)
        if text:
            clean_text = re.sub(r'(?i)\n+\s*\*{0,2}sources?\*{0,2}:.*$', '', text.strip()).strip()
            return {"answer": clean_text or text.strip(), "ai_mode": True, "conversation_id": conversation_id}
        return {"answer": "Sorry, I couldn't get a response right now. Please try again.", "ai_mode": False, "conversation_id": conversation_id}

    # ── SSE streams ───────────────────────────────────────────────────────────
    def _stream_news(self):
        try:
            r = requests.get(f"{BACKEND}/headlines/stream", stream=True, timeout=(5, None))
        except Exception:
            return self._send(502, {"error": "news service unreachable"})
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        try:
            for chunk in r.iter_content(chunk_size=None):
                if chunk:
                    self.wfile.write(chunk)
                    self.wfile.flush()
        except Exception:
            pass
        finally:
            r.close()

    def _stream_crypto(self):
        q = queue.Queue(maxsize=20)
        _crypto.subscribe_crypto(q)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        # push current state immediately
        try:
            current = _crypto.get_current_crypto()
            if current:
                data = json.dumps(current)
                self.wfile.write(f"data: {data}\n\n".encode())
                self.wfile.flush()
        except Exception:
            pass
        # then wait for updates
        try:
            while True:
                try:
                    coins = q.get(timeout=15)
                    data = json.dumps(coins)
                    self.wfile.write(f"data: {data}\n\n".encode())
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            _crypto.unsubscribe_crypto(q)

    def log_message(self, *a):
        pass


class _GatewayServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    ai_status = "Gemini AI active" if GEMINI_KEY else "AI offline (set GEMINI_API_KEY)"
    print(f"Gateway on http://localhost:{PORT}  ->  news at {BACKEND}  |  {ai_status}")
    _GatewayServer(("0.0.0.0", PORT), Gateway).serve_forever()
