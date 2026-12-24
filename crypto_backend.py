"""Crypto price poller: fetches top 10 coins from CoinGecko every ~30s,
stores snapshots in SQLite crypto_prices table, serves JSON + SSE stream.

Public API (imported by gateway.py):
  get_current_crypto()              -> list of latest coin dicts
  get_crypto_history(coin_id, mins) -> list of {ts, price} dicts
  subscribe_crypto(queue)           -> register SSE subscriber
  unsubscribe_crypto(queue)         -> unregister SSE subscriber
  start_crypto_poller()             -> start background polling thread
"""
import json, os, queue, sqlite3, threading, time
import requests
import db_adapter

DB_PATH      = os.environ.get("DB_PATH", "news.db")
if not db_adapter.is_turso_enabled():
    _db_parent = os.path.dirname(os.path.abspath(DB_PATH))
    if _db_parent:
        os.makedirs(_db_parent, exist_ok=True)
_default_poll = 60 if db_adapter.is_turso_enabled() else 30
_default_retention_days = 7 if db_adapter.is_turso_enabled() else 35
POLL_SECONDS = int(os.environ.get("CRYPTO_POLL_SECONDS", _default_poll))
RETENTION_DAYS = int(os.environ.get("CRYPTO_RETENTION_DAYS", _default_retention_days))
COINGECKO_URL = (
    "https://api.coingecko.com/api/v3/coins/markets"
    "?vs_currency=usd&order=market_cap_desc&per_page=10"
    "&sparkline=true&price_change_percentage=1h,24h,7d"
)

# ── SQLite / Turso setup ─────────────────────────────────────────────────────
_db  = db_adapter.connect(DB_PATH, timeout=30, check_same_thread=False, wal=True)
_lock = threading.Lock()

with _lock:
    _db.execute("""
        CREATE TABLE IF NOT EXISTS crypto_prices (
            id      INTEGER PRIMARY KEY AUTOINCREMENT,
            coin_id TEXT NOT NULL,
            symbol  TEXT,
            name    TEXT,
            price   REAL,
            change_1h  REAL,
            change_24h REAL,
            change_7d  REAL,
            market_cap REAL,
            volume     REAL,
            ts      INTEGER NOT NULL
        )
    """)
    _db.commit()

# ── In-memory cache & subscriber registry ────────────────────────────────────
_latest_coins: list = []          # last successful fetch
_cache_lock   = threading.Lock()
_subscribers: list[queue.Queue] = []
_sub_lock     = threading.Lock()


def _prune_old(cutoff_ts: int):
    """Delete rows older than cutoff_ts (epoch seconds)."""
    with _lock:
        try:
            _db.execute("DELETE FROM crypto_prices WHERE ts < ?", (cutoff_ts,))
            _db.commit()
        except Exception:
            try:
                _db.rollback()
            except Exception:
                pass
            raise


def _save_snapshot(coins: list):
    """Persist a batch of coin snapshots and broadcast to SSE subscribers."""
    now = int(time.time())
    rows = []
    for c in coins:
        pct = c.get("price_change_percentage_24h_in_currency") or c.get("price_change_percentage_24h") or 0
        pct1h = (c.get("price_change_percentage_1h_in_currency") or 0)
        pct7d = (c.get("price_change_percentage_7d_in_currency") or 0)
        rows.append((
            c["id"], c.get("symbol","").upper(), c.get("name",""),
            c.get("current_price", 0),
            pct1h, pct, pct7d,
            c.get("market_cap", 0),
            c.get("total_volume", 0),
            now,
        ))
    with _lock:
        try:
            _db.executemany(
                "INSERT INTO crypto_prices "
                "(coin_id,symbol,name,price,change_1h,change_24h,change_7d,market_cap,volume,ts) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
            _db.commit()
        except Exception:
            try:
                _db.rollback()
            except Exception:
                pass
            raise
    # prune rows older than RETENTION_DAYS (default 7 on Turso, 35 locally)
    _prune_old(now - RETENTION_DAYS * 86400)
    # broadcast to SSE subscribers
    snapshot = [_coin_to_dict(c) for c in coins]
    with _sub_lock:
        dead = []
        for q in _subscribers:
            try:
                q.put_nowait(snapshot)
            except queue.Full:
                dead.append(q)
        for q in dead:
            _subscribers.remove(q)


def _coin_to_dict(c: dict) -> dict:
    """Normalise a raw CoinGecko coin object to our public shape."""
    pct24 = c.get("price_change_percentage_24h_in_currency") or c.get("price_change_percentage_24h") or 0
    return {
        "id":         c["id"],
        "symbol":     c.get("symbol", "").upper(),
        "name":       c.get("name", ""),
        "price":      c.get("current_price", 0),
        "change_1h":  c.get("price_change_percentage_1h_in_currency") or 0,
        "change_24h": pct24,
        "change_7d":  c.get("price_change_percentage_7d_in_currency") or 0,
        "market_cap": c.get("market_cap", 0),
        "volume":     c.get("total_volume", 0),
        "sparkline":  (c.get("sparkline_in_7d") or {}).get("price", []),
        "image":      c.get("image", ""),
    }


def _fetch_coins() -> list | None:
    """Fetch from CoinGecko; return list of raw dicts, or None on error."""
    try:
        r = requests.get(COINGECKO_URL, timeout=15,
                         headers={"Accept": "application/json"})
        if r.status_code == 429:
            print("[crypto] CoinGecko rate-limited (429), backing off.")
            return None
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print("[crypto] Fetch error:", e)
        return None


def _load_latest_from_db() -> list:
    """Seed in-memory coins from the latest persisted crypto_prices snapshot (avoids blank UI on CoinGecko 429)."""
    try:
        with _lock:
            row = _db.execute("SELECT MAX(ts) FROM crypto_prices").fetchone()
            if not row or row[0] is None:
                return []
            latest_ts = row[0]
            rows = _db.execute(
                "SELECT coin_id, symbol, name, price, change_1h, change_24h, change_7d, market_cap, volume "
                "FROM crypto_prices WHERE ts = ? ORDER BY market_cap DESC LIMIT 10",
                (latest_ts,),
            ).fetchall()
        coins = []
        for r in rows:
            coins.append({
                "id": r[0],
                "symbol": (r[1] or "").lower(),
                "name": r[2] or r[0],
                "current_price": r[3] or 0,
                "price_change_percentage_1h_in_currency": r[4] or 0,
                "price_change_percentage_24h_in_currency": r[5] or 0,
                "price_change_percentage_7d_in_currency": r[6] or 0,
                "market_cap": r[7] or 0,
                "total_volume": r[8] or 0,
                "sparkline_in_7d": {"price": []},
                "image": "",
            })
        return coins
    except Exception as e:
        print("[crypto] DB seed error:", e)
        return []


def _poll_loop():
    global _latest_coins
    seed = _load_latest_from_db()
    if seed:
        with _cache_lock:
            if not _latest_coins:
                _latest_coins = seed
        print(f"[crypto] Seeded {len(seed)} coins from DB snapshot.")
    backoff = POLL_SECONDS
    while True:
        coins = _fetch_coins()
        if coins:
            with _cache_lock:
                _latest_coins = coins
            _save_snapshot(coins)
            print(f"[crypto] Updated {len(coins)} coins.")
            backoff = POLL_SECONDS          # reset backoff on success
        else:
            backoff = min(backoff * 2, 300) # exponential backoff, max 5 min
        time.sleep(backoff)


# ── Public API ────────────────────────────────────────────────────────────────

def get_current_crypto() -> list:
    """Return the latest coin snapshot as a list of normalised dicts."""
    with _cache_lock:
        return [_coin_to_dict(c) for c in _latest_coins]


_chart_cache: dict[str, tuple[float, list]] = {}
_chart_lock = threading.Lock()

_COINBASE_PRODUCTS = {
    "bitcoin": "BTC-USD",
    "ethereum": "ETH-USD",
    "solana": "SOL-USD",
    "ripple": "XRP-USD",
    "dogecoin": "DOGE-USD",
    "cardano": "ADA-USD",
    "chainlink": "LINK-USD",
    "avalanche-2": "AVAX-USD",
    "polkadot": "DOT-USD",
    "litecoin": "LTC-USD",
    "tether": "USDT-USD",
    "hyperliquid": "HYPE-USD",
}

_KRAKEN_PAIRS = {
    "bitcoin": "XBTUSD",
    "ethereum": "ETHUSD",
    "binancecoin": "BNBUSD",
    "solana": "SOLUSD",
    "ripple": "XRPUSD",
    "tron": "TRXUSD",
    "usd-coin": "USDCUSD",
    "tether": "USDTUSD",
    "dogecoin": "DOGEUSD",
    "cardano": "ADAUSD",
    "hyperliquid": "HYPEUSD",
}

_BINANCE_SYMBOLS = {
    "bitcoin": "BTCUSDT",
    "ethereum": "ETHUSDT",
    "binancecoin": "BNBUSDT",
    "solana": "SOLUSDT",
    "ripple": "XRPUSDT",
    "tron": "TRXUSDT",
    "dogecoin": "DOGEUSDT",
    "cardano": "ADAUSDT",
    "chainlink": "LINKUSDT",
    "avalanche-2": "AVAXUSDT",
    "polkadot": "DOTUSDT",
    "litecoin": "LTCUSDT",
}


def _fetch_coinbase_candles(coin_id: str, minutes: int, cutoff: int) -> list:
    product = _COINBASE_PRODUCTS.get(coin_id)
    if not product:
        return []
    granularity = 300 if minutes <= 60 else (3600 if minutes <= 1440 else 86400)
    try:
        r = requests.get(
            f"https://api.exchange.coinbase.com/products/{product}/candles?granularity={granularity}",
            timeout=6,
            headers={"User-Agent": "NewsPulse/2.0", "Accept": "application/json"},
        )
        if r.status_code != 200:
            return []
        data = r.json()
        if not isinstance(data, list) or len(data) < 2:
            return []
        # Coinbase returns [ts, low, high, open, close, volume] newest-first
        pts = [
            {"ts": int(c[0]), "price": round(float(c[4]), 4)}
            for c in data
            if isinstance(c, list) and len(c) >= 5 and int(c[0]) >= cutoff
        ]
        pts.sort(key=lambda p: p["ts"])
        return pts if len(pts) >= 2 else []
    except Exception:
        return []


def _fetch_kraken_ohlc(coin_id: str, minutes: int, cutoff: int) -> list:
    pair = _KRAKEN_PAIRS.get(coin_id)
    if not pair:
        return []
    interval = 5 if minutes <= 60 else (60 if minutes <= 1440 else 1440)
    try:
        r = requests.get(
            f"https://api.kraken.com/0/public/OHLC?pair={pair}&interval={interval}&since={cutoff}",
            timeout=6,
            headers={"User-Agent": "NewsPulse/2.0", "Accept": "application/json"},
        )
        if r.status_code != 200:
            return []
        body = r.json()
        if body.get("error"):
            return []
        res = body.get("result", {})
        rows = next((v for k, v in res.items() if k != "last" and isinstance(v, list)), [])
        pts = [
            {"ts": int(c[0]), "price": round(float(c[4]), 4)}
            for c in rows
            if isinstance(c, list) and len(c) >= 5 and int(c[0]) >= cutoff
        ]
        return pts if len(pts) >= 2 else []
    except Exception:
        return []


def _fetch_binance_klines(coin_id: str, minutes: int) -> list:
    sym = _BINANCE_SYMBOLS.get(coin_id)
    if not sym:
        return []
    if minutes <= 60:
        interval, limit = "5m", 13
    elif minutes <= 1440:
        interval, limit = "1h", 25
    else:
        interval, limit = "1d", 31
    try:
        r = requests.get(
            f"https://api.binance.com/api/v3/klines?symbol={sym}&interval={interval}&limit={limit}",
            timeout=6,
            headers={"Accept": "application/json"},
        )
        if r.status_code != 200:
            return []
        data = r.json()
        if not isinstance(data, list) or len(data) < 2:
            return []
        return [{"ts": int(k[0] / 1000), "price": round(float(k[4]), 4)} for k in data]
    except Exception:
        return []


def get_crypto_history(coin_id: str, minutes: int = 60) -> list:
    """Return {ts, price} rows for `coin_id` over the last `minutes` minutes.
    Supports 1h (60), 1d (1440), and 1m (43200)."""
    now = int(time.time())
    cutoff = now - minutes * 60

    # 1. Check local SQLite / Turso store
    with _lock:
        rows = _db.execute(
            "SELECT ts, price FROM crypto_prices "
            "WHERE coin_id = ? AND ts >= ? ORDER BY ts ASC",
            (coin_id, cutoff),
        ).fetchall()

    # If DB has good spread (at least 15 points covering >70% of the range), use it
    if len(rows) >= 15 and (rows[-1][0] - rows[0][0]) >= (minutes * 60 * 0.7):
        return [{"ts": r[0], "price": r[1]} for r in rows]

    days = "1" if minutes <= 1440 else "30"
    cache_key = f"{coin_id}_{days}"

    # 2. Check in-memory market_chart cache (CoinGecko or Binance)
    with _chart_lock:
        if cache_key in _chart_cache:
            exp, cached_data = _chart_cache[cache_key]
            if time.time() < exp:
                return [p for p in cached_data if p["ts"] >= cutoff]
        bn_key = f"{coin_id}_{minutes}_bn"
        if bn_key in _chart_cache:
            exp, cached_data = _chart_cache[bn_key]
            if time.time() < exp:
                return cached_data

    # 3. Attempt CoinGecko market_chart fetch
    try:
        url = f"https://api.coingecko.com/api/v3/coins/{coin_id}/market_chart?vs_currency=usd&days={days}"
        r = requests.get(url, timeout=8, headers={"Accept": "application/json"})
        if r.status_code == 200:
            prices_data = r.json().get("prices", [])
            if prices_data:
                chart_points = [{"ts": int(p[0] / 1000), "price": round(float(p[1]), 4)} for p in prices_data]
                with _chart_lock:
                    _chart_cache[cache_key] = (time.time() + 600, chart_points) # 10m cache
                return [p for p in chart_points if p["ts"] >= cutoff]
    except Exception as e:
        print(f"[crypto] market_chart fetch error for {coin_id}:", e)

    # 3b. Free exchange fallbacks (Coinbase -> Kraken -> Binance) when CoinGecko rate-limits (429)
    for fetcher in (
        lambda: _fetch_coinbase_candles(coin_id, minutes, cutoff),
        lambda: _fetch_kraken_ohlc(coin_id, minutes, cutoff),
        lambda: _fetch_binance_klines(coin_id, minutes),
    ):
        pts = fetcher()
        if len(pts) >= 2:
            with _chart_lock:
                _chart_cache[f"{coin_id}_{minutes}_bn"] = (time.time() + 300, pts)
            return pts

    # 4. Fallback: Only use DB rows directly when we have at least 2 points to draw a line
    if len(rows) >= 2:
        return [{"ts": r[0], "price": r[1]} for r in rows]

    # 5. Smart Fallback using latest coin sparkline & 1h/24h/7d change metrics
    coin_obj = None
    with _cache_lock:
        for c in _latest_coins:
            if c.get("id") == coin_id:
                coin_obj = c
                break

    if coin_obj:
        cur_price = float(coin_obj.get("current_price", 0) or 0)
        spark = (coin_obj.get("sparkline_in_7d") or {}).get("price", [])
        if cur_price > 0 and not spark:
            ch1 = float(coin_obj.get("price_change_percentage_1h_in_currency", 0) or 0) / 100.0
            ch24 = float(coin_obj.get("price_change_percentage_24h_in_currency", 0) or 0) / 100.0
            ch7 = float(coin_obj.get("price_change_percentage_7d_in_currency", 0) or 0) / 100.0
            if minutes <= 60:
                base = cur_price / (1 + ch1) if (1 + ch1) > 0.1 else cur_price
                steps, step_sec = 12, 300
            elif minutes <= 1440:
                base = cur_price / (1 + ch24) if (1 + ch24) > 0.1 else cur_price
                steps, step_sec = 24, 3600
            else:
                base = cur_price / (1 + ch7) if (1 + ch7) > 0.1 else cur_price
                steps, step_sec = 30, 86400
            return [
                {"ts": now - (steps - 1 - i) * step_sec, "price": round(base + (cur_price - base) * (i / max(1, steps - 1)), 4)}
                for i in range(steps)
            ]
        if spark and cur_price > 0:
            points = []
            if minutes <= 60:
                # Last hour: take last 2 spark points and interpolate 12 points
                p_start = spark[-2] if len(spark) >= 2 else cur_price * (1 - (coin_obj.get("price_change_percentage_1h_in_currency", 0) or 0)/100)
                for i in range(12):
                    t = now - (11 - i) * 300
                    ratio = i / 11.0
                    val = p_start + (cur_price - p_start) * ratio
                    points.append({"ts": t, "price": round(val, 4)})
            elif minutes <= 1440:
                # 24 hours: last 24 points of sparkline
                spark_24 = spark[-24:] if len(spark) >= 24 else spark
                n = len(spark_24)
                for i, p in enumerate(spark_24):
                    t = now - (n - 1 - i) * 3600
                    points.append({"ts": t, "price": round(float(p), 4)})
            else:
                # 30 days: 30 daily points constructed from 7d trend and current price
                ch7 = float(coin_obj.get("price_change_percentage_7d_in_currency", 0) or 0) / 100.0
                base_30 = cur_price * (1 - ch7 * 2.2) # estimated 30d base
                for i in range(30):
                    t = now - (29 - i) * 86400
                    prog = i / 29.0
                    val = base_30 + (cur_price - base_30) * (prog ** 1.3)
                    # add small organic variance based on sparkline if available
                    if spark:
                        var = (spark[i % len(spark)] - sum(spark)/len(spark)) / (sum(spark)/len(spark) or 1) * (val * 0.03)
                        val += var
                    points.append({"ts": t, "price": round(val, 4)})
            return points

    return [{"ts": now, "price": 0}]


def subscribe_crypto(q: queue.Queue):
    with _sub_lock:
        _subscribers.append(q)


def unsubscribe_crypto(q: queue.Queue):
    with _sub_lock:
        if q in _subscribers:
            _subscribers.remove(q)


def start_crypto_poller():
    """Launch the background polling thread (call once at startup)."""
    t = threading.Thread(target=_poll_loop, daemon=True, name="crypto-poller")
    t.start()
    print(f"[crypto] Poller started (interval ~{POLL_SECONDS}s).")
