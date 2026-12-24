"""Drop-in SQLite / Turso (libSQL HTTP API) database adapter.

When TURSO_DATABASE_URL (and TURSO_AUTH_TOKEN) are set, connects to Turso over
HTTPS using the existing `requests` library (zero native C/Rust dependencies).
When unset, uses standard local `sqlite3` with WAL mode and busy_timeout.

Public API:
  is_turso_enabled() -> bool
  connect(db_path=None, timeout=30, check_same_thread=False, wal=False)
"""
from __future__ import annotations

import base64
import os
import sqlite3
import threading
import time
from typing import Any, Iterable, Sequence

import requests

_thread_local = threading.local()


def _turso_url() -> str:
    raw = os.environ.get("TURSO_DATABASE_URL", "").strip()
    if not raw:
        return ""
    if raw.startswith("libsql://"):
        return "https://" + raw[len("libsql://"):].rstrip("/")
    if raw.startswith("wss://"):
        return "https://" + raw[len("wss://"):].rstrip("/")
    if raw.startswith("ws://"):
        return "http://" + raw[len("ws://"):].rstrip("/")
    return raw.rstrip("/")


def _turso_token() -> str:
    return os.environ.get("TURSO_AUTH_TOKEN", "").strip()


def is_turso_enabled() -> bool:
    return bool(_turso_url() and _turso_token())


def _get_session() -> requests.Session:
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        _thread_local.session = sess
    return sess


def _encode_arg(val: Any) -> dict[str, Any]:
    if val is None:
        return {"type": "null"}
    if isinstance(val, bool):
        return {"type": "integer", "value": "1" if val else "0"}
    if isinstance(val, int):
        return {"type": "integer", "value": str(val)}
    if isinstance(val, float):
        return {"type": "float", "value": val}
    if isinstance(val, (bytes, bytearray, memoryview)):
        return {
            "type": "blob",
            "base64": base64.b64encode(bytes(val)).decode("ascii"),
        }
    return {"type": "text", "value": str(val)}


def _decode_cell(cell: dict[str, Any]) -> Any:
    ctype = cell.get("type")
    if ctype == "null":
        return None
    if ctype == "integer":
        return int(cell.get("value", 0))
    if ctype == "float":
        return float(cell.get("value", 0.0))
    if ctype == "blob":
        b64 = str(cell.get("base64", "") or "").strip()
        if not b64:
            return b""
        # Pad base64 if server omits trailing '='
        pad = -len(b64) % 4
        if pad:
            b64 += "=" * pad
        return base64.b64decode(b64)
    return cell.get("value", "")


def _is_skipped_pragma(sql: str) -> bool:
    norm = " ".join(sql.strip().lower().split()).rstrip(";")
    if not norm.startswith("pragma "):
        return False
    return (
        norm.startswith("pragma journal_mode")
        or norm.startswith("pragma busy_timeout")
        or norm.startswith("pragma synchronous")
    )


def _raise_turso_error(err: dict[str, Any] | str):
    if isinstance(err, dict):
        msg = str(err.get("message") or err)
        code = str(err.get("code") or "")
    else:
        msg = str(err)
        code = ""
    combined = f"{code} {msg}".lower()
    if "constraint" in combined or "unique" in combined or "foreign key" in combined:
        raise sqlite3.IntegrityError(msg)
    raise sqlite3.OperationalError(msg)


class DictRow:
    """Minimal sqlite3.Row-compatible object supporting index, key, dict(), and iteration."""

    __slots__ = ("_cols", "_vals", "_map")

    def __init__(self, cols: list[str], vals: tuple[Any, ...]):
        self._cols = cols
        self._vals = vals
        self._map = {c: v for c, v in zip(cols, vals)}

    def __getitem__(self, key: int | slice | str) -> Any:
        if isinstance(key, str):
            return self._map[key]
        return self._vals[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self._map.get(key, default)

    def keys(self) -> list[str]:
        return list(self._cols)

    def __iter__(self):
        return iter(self._vals)

    def __len__(self) -> int:
        return len(self._vals)

    def __contains__(self, item: Any) -> bool:
        return item in self._vals

    def __repr__(self) -> str:
        return f"DictRow({self._map!r})"


class TursoCursor:
    def __init__(
        self,
        cols: list[str] | None = None,
        rows: list[Any] | None = None,
        rowcount: int = 0,
        lastrowid: int | None = None,
    ):
        self.description = [(c, None, None, None, None, None, None) for c in (cols or [])]
        self._rows = list(rows or [])
        self._idx = 0
        self.rowcount = rowcount
        self.lastrowid = lastrowid

    def fetchone(self) -> Any:
        if self._idx >= len(self._rows):
            return None
        val = self._rows[self._idx]
        self._idx += 1
        return val

    def fetchall(self) -> list[Any]:
        rem = self._rows[self._idx:]
        self._idx = len(self._rows)
        return rem

    def __iter__(self):
        return iter(self._rows[self._idx:])


class TursoConnection:
    """Thread-safe sqlite3-compatible wrapper around Turso's /v2/pipeline HTTP API."""

    def __init__(self, base_url: str, auth_token: str, timeout: float = 20.0):
        self._pipeline_url = f"{base_url}/v2/pipeline"
        self._headers = {
            "Authorization": f"Bearer {auth_token}",
            "Content-Type": "application/json",
        }
        self._timeout = timeout
        self.row_factory: Any = None
        self.in_transaction = False
        self._closed = False

    def _post_pipeline(self, requests_list: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if self._closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed database.")
        body = {"requests": [*requests_list, {"type": "close"}]}
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                resp = _get_session().post(
                    self._pipeline_url,
                    headers=self._headers,
                    json=body,
                    timeout=self._timeout,
                )
                if resp.status_code >= 500 and attempt < 2:
                    time.sleep(0.25 * (attempt + 1))
                    continue
                if resp.status_code >= 400:
                    raise sqlite3.OperationalError(
                        f"Turso HTTP {resp.status_code}: {resp.text[:300]}"
                    )
                data = resp.json()
                return data.get("results", [])
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_exc = exc
                if attempt < 2:
                    time.sleep(0.25 * (attempt + 1))
                    continue
        raise sqlite3.OperationalError(f"Turso request failed: {last_exc}")

    def _parse_exec_result(self, entry: dict[str, Any]) -> TursoCursor:
        if entry.get("type") == "error":
            _raise_turso_error(entry.get("error", "Turso query error"))
        res = entry.get("response", {}).get("result", {})
        cols = [c.get("name", "") for c in res.get("cols", [])]
        raw_rows = res.get("rows", [])
        use_dict = self.row_factory is sqlite3.Row
        parsed_rows: list[Any] = []
        for r in raw_rows:
            vals = tuple(_decode_cell(cell) for cell in r)
            parsed_rows.append(DictRow(cols, vals) if use_dict else vals)
        rowcount = int(res.get("affected_row_count", 0) or 0)
        raw_lid = res.get("last_insert_rowid")
        lastrowid = int(raw_lid) if raw_lid is not None else None
        return TursoCursor(cols=cols, rows=parsed_rows, rowcount=rowcount, lastrowid=lastrowid)

    def execute(self, sql: str, parameters: Sequence[Any] | Iterable[Any] = ()) -> TursoCursor:
        if _is_skipped_pragma(sql):
            return TursoCursor(rowcount=0)
        stmt: dict[str, Any] = {"sql": sql}
        params = list(parameters) if parameters else []
        if params:
            stmt["args"] = [_encode_arg(p) for p in params]
        results = self._post_pipeline([{"type": "execute", "stmt": stmt}])
        if not results:
            return TursoCursor(rowcount=0)
        return self._parse_exec_result(results[0])

    def executemany(self, sql: str, seq_of_parameters: Iterable[Sequence[Any]]) -> TursoCursor:
        if _is_skipped_pragma(sql):
            return TursoCursor(rowcount=0)
        reqs: list[dict[str, Any]] = []
        for params in seq_of_parameters:
            stmt: dict[str, Any] = {"sql": sql}
            p_list = list(params) if params else []
            if p_list:
                stmt["args"] = [_encode_arg(p) for p in p_list]
            reqs.append({"type": "execute", "stmt": stmt})
        if not reqs:
            return TursoCursor(rowcount=0)
        total_rowcount = 0
        lastrowid = None
        # Batch up to 100 statements per HTTP request
        for i in range(0, len(reqs), 100):
            chunk = reqs[i:i + 100]
            results = self._post_pipeline(chunk)
            for entry in results[:len(chunk)]:
                cur = self._parse_exec_result(entry)
                total_rowcount += cur.rowcount
                if cur.lastrowid is not None:
                    lastrowid = cur.lastrowid
        return TursoCursor(rowcount=total_rowcount, lastrowid=lastrowid)

    def commit(self):
        # Turso HTTP pipeline executes statements atomically in autocommit mode.
        self.in_transaction = False

    def rollback(self):
        self.in_transaction = False

    def close(self):
        self._closed = True


def connect(
    db_path: str | os.PathLike[str] | None = None,
    timeout: float = 30.0,
    check_same_thread: bool = False,
    wal: bool = False,
):
    """Return a TursoConnection when Turso env vars are set, otherwise local sqlite3.Connection."""
    url = _turso_url()
    token = _turso_token()
    if url and token:
        return TursoConnection(url, token, timeout=timeout)

    target = str(db_path or os.environ.get("DB_PATH", "news.db"))
    parent = os.path.dirname(os.path.abspath(target))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(target, timeout=timeout, check_same_thread=check_same_thread)
    try:
        conn.execute(f"PRAGMA busy_timeout={int(max(5, timeout) * 1000)};")
        if wal:
            conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        pass
    return conn
