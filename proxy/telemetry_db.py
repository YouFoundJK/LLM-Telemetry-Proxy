#!/usr/bin/env python3
"""
Telemetry database, model mapping, token budget, and server load monitoring.
Part of the LLM Telemetry Proxy.
"""

import os
import sys
import time
import json
import uuid
import sqlite3
import asyncio
from datetime import datetime, timezone, timedelta
from pathlib import Path
from collections import deque
from typing import Optional, Dict, Any, Tuple, List, Union

import aiohttp

try:
    from proxy.repo_paths import (
        resolve_repo_root,
        REPO_ROOT,
        ensure_optional_columns,
        ensure_telemetry_meta,
        find_model_mapping_path,
        resolve_model_from_mapping,
    )
    from proxy.env_secrets import redact_secrets
except ImportError:
    from repo_paths import (
        resolve_repo_root,
        REPO_ROOT,
        ensure_optional_columns,
        ensure_telemetry_meta,
        find_model_mapping_path,
        resolve_model_from_mapping,
    )
    from env_secrets import redact_secrets

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_env_db_path = os.environ.get("TELEMETRY_DB_PATH")
DB_PATH = Path(_env_db_path) if _env_db_path else (REPO_ROOT / "data" / "llm_telemetry.db")
TOKEN_BUDGET_FILE = REPO_ROOT / "data" / "token_budget.json"
STATUS_API = "https://llm.ai.e-infra.cz/status/api/v1/models"
DAILY_TOKEN_LIMIT = 480_000_000  # 480 million tokens


def format_time_remaining(seconds: int) -> str:
    if seconds <= 0:
        return "0m"
    hrs = seconds // 3600
    mins = (seconds % 3600) // 60
    secs = seconds % 60
    if hrs > 0:
        return f"{hrs}h {mins}m" if mins > 0 else f"{hrs}h"
    if mins > 0:
        return f"{mins}m"
    if secs > 0:
        return "< 1m"
    return "0m"


def read_persisted_daily_limit(state_file: Optional[Path] = None) -> Optional[int]:
    """Read persisted daily_limit from token_budget.json if present and valid."""
    sf = Path(state_file) if state_file is not None else TOKEN_BUDGET_FILE
    if not sf.exists():
        return None
    try:
        with open(sf, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            raw = data.get("daily_limit")
            if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw >= 0:
                return int(raw)
    except Exception:
        pass
    return None


def persist_daily_token_limit(daily_limit: int, state_file: Optional[Path] = None) -> bool:
    """Persist daily_limit into token_budget.json while preserving existing usage history."""
    sf = Path(state_file) if state_file is not None else TOKEN_BUDGET_FILE
    limit = max(0, int(daily_limit))
    try:
        data: Dict[str, Any] = {}
        if sf.exists():
            try:
                with open(sf, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    data = loaded
            except Exception:
                data = {}
        now_utc = datetime.now(timezone.utc)
        total_used = int(data.get("total_used") or 0)
        remaining = max(0, limit - total_used)
        pct = round((total_used / limit) * 100, 2) if limit > 0 else 0.0
        data["daily_limit"] = limit
        data["remaining"] = remaining
        data["percentage_used"] = pct
        data["updated_at"] = now_utc.isoformat()
        data.setdefault("recent_usage", [])
        sf.parent.mkdir(parents=True, exist_ok=True)
        temp_file = sf.with_suffix(".tmp")
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        temp_file.replace(sf)
        return True
    except Exception:
        return False


class RollingTokenBudget:
    """Rolling 24-hour token budget with hard enforcement and persistence across restarts."""

    def __init__(
        self,
        daily_limit: Optional[int] = None,
        db_path: Path = None,
        state_file: Path = None,
        persist_on_init: Optional[bool] = None,
    ):
        self.db_path = db_path if db_path is not None else DB_PATH
        self.state_file = state_file if state_file is not None else TOKEN_BUDGET_FILE
        if daily_limit is None:
            persisted = read_persisted_daily_limit(self.state_file)
            self.daily_limit = persisted if persisted is not None else DAILY_TOKEN_LIMIT
        else:
            self.daily_limit = max(0, int(daily_limit))
        if persist_on_init is None:
            persist_on_init = daily_limit is not None
        self._usage = deque()
        self._load_state(save=bool(persist_on_init))

    def _load_state(self, save: bool = False):
        now_utc = datetime.now(timezone.utc)
        start_of_today = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
        cutoff = start_of_today.timestamp()
        cutoff_iso = start_of_today.isoformat()
        temp_usage = []

        try:
            if self.db_path and Path(self.db_path).exists():
                conn = sqlite3.connect(str(self.db_path), timeout=5.0)
                cur = conn.cursor()
                cur.execute("""
                    SELECT timestamp, input_tokens, output_tokens, calls_count
                    FROM api_calls
                    WHERE timestamp >= ?
                    ORDER BY timestamp ASC
                """, (cutoff_iso,))
                rows = cur.fetchall()
                conn.close()

                for row in rows:
                    ts_str, in_tok, out_tok, calls_cnt = row
                    total_tok = (in_tok or 0) + (out_tok or 0)
                    if total_tok <= 0:
                        continue
                    try:
                        dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        if dt.timestamp() >= cutoff:
                            temp_usage.append((dt.timestamp(), total_tok))
                    except Exception:
                        pass
        except Exception as e:
            print(f"[telemetry] Error loading token budget from DB: {e}", file=sys.stderr)

        if not temp_usage and self.state_file and Path(self.state_file).exists():
            try:
                with open(self.state_file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    for r in data.get("recent_usage", []):
                        ts, cnt = r.get("ts", 0), r.get("tokens", 0)
                        if ts >= cutoff and cnt > 0:
                            temp_usage.append((ts, cnt))
            except Exception as e:
                print(f"[telemetry] Error reading {self.state_file}: {e}", file=sys.stderr)

        if temp_usage:
            # Consolidate historical entries into 1-minute buckets to bound RAM usage
            bucketed = {}
            for ts, cnt in sorted(temp_usage, key=lambda x: x[0]):
                b_ts = int(ts // 60) * 60
                bucketed[b_ts] = bucketed.get(b_ts, 0) + cnt
            self._usage = deque(sorted(bucketed.items(), key=lambda x: x[0]))

        if save:
            self._save_state()

    def _save_state(self):
        if not self.state_file:
            return
        try:
            now_utc = datetime.now(timezone.utc)
            start_of_today = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
            cutoff = start_of_today.timestamp()
            while self._usage and self._usage[0][0] < cutoff:
                self._usage.popleft()

            current_usage = sum(count for _, count in self._usage)
            remaining = max(0, self.daily_limit - current_usage)
            percentage_used = (current_usage / self.daily_limit) * 100 if self.daily_limit > 0 else 0

            now = time.time()
            oldest_ts = self._usage[0][0] if self._usage else None
            newest_ts = self._usage[-1][0] if self._usage else None
            next_reset_seconds = max(0, int((oldest_ts + 86400) - now)) if oldest_ts else 0
            full_reset_seconds = max(0, int((newest_ts + 86400) - now)) if newest_ts else 0

            tomorrow_midnight = (now_utc + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
            daily_reset_seconds = max(0, int((tomorrow_midnight - now_utc).total_seconds()))
            daily_reset_formatted = format_time_remaining(daily_reset_seconds)

            recent_list = [{"ts": round(ts, 2), "tokens": cnt} for ts, cnt in self._usage]

            state_data = {
                "daily_limit": self.daily_limit,
                "total_used": current_usage,
                "remaining": remaining,
                "percentage_used": round(percentage_used, 2),
                "daily_reset_seconds": daily_reset_seconds,
                "daily_reset_formatted": daily_reset_formatted,
                "next_reset_seconds": next_reset_seconds,
                "full_reset_seconds": full_reset_seconds,
                "next_reset_formatted": format_time_remaining(next_reset_seconds) if oldest_ts else None,
                "full_reset_formatted": format_time_remaining(full_reset_seconds) if newest_ts else None,
                "server_time": now_utc.isoformat(),
                "reset_time_utc": tomorrow_midnight.isoformat(),
                "updated_at": now_utc.isoformat(),
                "recent_usage": recent_list[-5000:],
            }

            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            temp_file = self.state_file.with_suffix(".tmp")
            with open(temp_file, "w", encoding="utf-8") as f:
                json.dump(state_data, f, indent=2)
            temp_file.replace(self.state_file)
        except Exception:
            pass

    def record_and_check(self, input_tokens: int, output_tokens: int) -> tuple[bool, dict]:
        now = time.time()
        bucket_ts = int(now // 60) * 60
        tok_delta = input_tokens + output_tokens

        # Aggregate requests occurring in the same 60-second window to prevent unbounded deque growth
        if self._usage and self._usage[-1][0] >= bucket_ts:
            last_ts, last_cnt = self._usage[-1]
            self._usage[-1] = (last_ts, last_cnt + tok_delta)
        else:
            self._usage.append((bucket_ts, tok_delta))

        now_utc = datetime.now(timezone.utc)
        start_of_today = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
        cutoff = start_of_today.timestamp()
        while self._usage and self._usage[0][0] < cutoff:
            self._usage.popleft()

        current_usage = sum(count for _, count in self._usage)
        remaining = max(0, self.daily_limit - current_usage)
        percentage_used = (current_usage / self.daily_limit) * 100 if self.daily_limit > 0 else 0

        tomorrow_midnight = (now_utc + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        daily_reset_seconds = max(0, int((tomorrow_midnight - now_utc).total_seconds()))
        daily_reset_formatted = format_time_remaining(daily_reset_seconds)

        oldest_ts = self._usage[0][0] if self._usage else None
        newest_ts = self._usage[-1][0] if self._usage else None
        next_reset_seconds = max(0, int((oldest_ts + 86400) - now)) if oldest_ts else 0
        full_reset_seconds = max(0, int((newest_ts + 86400) - now)) if newest_ts else 0

        status = {
            "total_used": current_usage,
            "remaining": remaining,
            "percentage_used": round(percentage_used, 2),
            "daily_limit": self.daily_limit,
            "daily_reset_seconds": daily_reset_seconds,
            "daily_reset_formatted": daily_reset_formatted,
            "next_reset_seconds": next_reset_seconds,
            "full_reset_seconds": full_reset_seconds,
            "next_reset_formatted": format_time_remaining(next_reset_seconds) if oldest_ts else None,
            "full_reset_formatted": format_time_remaining(full_reset_seconds) if newest_ts else None,
            "server_time": now_utc.isoformat(),
            "reset_time_utc": tomorrow_midnight.isoformat(),
        }

        self._save_state()
        return (self.daily_limit <= 0 or current_usage < self.daily_limit), status

    def set_daily_limit(self, new_limit: int) -> dict:
        self.daily_limit = max(0, int(new_limit))
        self._save_state()
        return self.get_status()

    def get_status(self) -> dict:
        now = time.time()
        now_utc = datetime.now(timezone.utc)
        start_of_today = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
        cutoff = start_of_today.timestamp()
        while self._usage and self._usage[0][0] < cutoff:
            self._usage.popleft()

        current_usage = sum(count for _, count in self._usage)
        remaining = max(0, self.daily_limit - current_usage)
        percentage_used = (current_usage / self.daily_limit) * 100 if self.daily_limit > 0 else 0

        tomorrow_midnight = (now_utc + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        daily_reset_seconds = max(0, int((tomorrow_midnight - now_utc).total_seconds()))
        daily_reset_formatted = format_time_remaining(daily_reset_seconds)

        oldest_ts = self._usage[0][0] if self._usage else None
        newest_ts = self._usage[-1][0] if self._usage else None
        next_reset_seconds = max(0, int((oldest_ts + 86400) - now)) if oldest_ts else 0
        full_reset_seconds = max(0, int((newest_ts + 86400) - now)) if newest_ts else 0

        return {
            "total_used": current_usage,
            "remaining": remaining,
            "percentage_used": round(percentage_used, 2),
            "daily_limit": self.daily_limit,
            "daily_reset_seconds": daily_reset_seconds,
            "daily_reset_formatted": daily_reset_formatted,
            "next_reset_seconds": next_reset_seconds,
            "full_reset_seconds": full_reset_seconds,
            "next_reset_formatted": format_time_remaining(next_reset_seconds) if oldest_ts else None,
            "full_reset_formatted": format_time_remaining(full_reset_seconds) if newest_ts else None,
            "server_time": now_utc.isoformat(),
            "reset_time_utc": tomorrow_midnight.isoformat(),
            "oldest_token_ts": oldest_ts,
            "newest_token_ts": newest_ts,
        }


_token_budget = RollingTokenBudget(
    daily_limit=None,
    db_path=DB_PATH,
    state_file=TOKEN_BUDGET_FILE,
    persist_on_init=False,
)


# ── SQLite ──────────────────────────────────────────────────────────────────
def _configure_db_pragmas(conn: sqlite3.Connection):
    """Apply high-performance SQLite PRAGMAs for concurrent WAL mode and memory tuning."""
    try:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA temp_store = MEMORY;")
        conn.execute("PRAGMA cache_size = -32000;")
        conn.execute("PRAGMA busy_timeout = 5000;")
    except Exception:
        pass


def get_db():
    conn = sqlite3.connect(str(DB_PATH), timeout=10.0)
    conn.row_factory = sqlite3.Row
    _configure_db_pragmas(conn)
    return conn


def _ensure_optional_columns(conn, table: str):
    """Resiliently ensure columns exist for older database files."""
    ensure_optional_columns(conn, table)


def init_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    if DB_PATH.exists() and DB_PATH.stat().st_size == 0:
        try:
            DB_PATH.unlink()
        except OSError:
            pass
    conn = sqlite3.connect(str(DB_PATH), timeout=10.0)
    _configure_db_pragmas(conn)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS api_calls (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp     TEXT    NOT NULL,
            model         TEXT,
            endpoint      TEXT,
            input_tokens  INTEGER,
            output_tokens INTEGER,
            ttfb_ms       REAL,
            total_ms      REAL,
            tokens_per_s  REAL,
            server_running REAL,
            server_tok_s  REAL,
            server_model  TEXT,
            status_code   INTEGER,
            error         TEXT,
            call_type     TEXT DEFAULT 'chat',
            calls_count   INTEGER DEFAULT 1,
            route_name    TEXT,
            upstream_url  TEXT,
            retries_attempted INTEGER DEFAULT 0,
            absorbed_429  INTEGER DEFAULT 0
        )
    """)
    _ensure_optional_columns(conn, "api_calls")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS proxy_calls (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp     TEXT    NOT NULL,
            endpoint      TEXT,
            method        TEXT,
            call_type     TEXT,
            model         TEXT,
            status_code   INTEGER,
            error         TEXT,
            logged        INTEGER DEFAULT 0,
            ttfb_ms       REAL,
            total_ms      REAL,
            calls_count   INTEGER DEFAULT 1,
            route_name    TEXT,
            upstream_url  TEXT,
            retries_attempted INTEGER DEFAULT 0,
            absorbed_429  INTEGER DEFAULT 0
        )
    """)
    _ensure_optional_columns(conn, "proxy_calls")

    conn.execute("CREATE INDEX IF NOT EXISTS idx_ts ON api_calls(timestamp)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_model ON api_calls(model)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_type ON api_calls(call_type)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_api_calls_ts_id ON api_calls(timestamp DESC, id DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_api_calls_model_ts ON api_calls(model, timestamp DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_proxy_ts ON proxy_calls(timestamp)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_proxy_calls_ts_id ON proxy_calls(timestamp DESC, id DESC)")

    ensure_telemetry_meta(conn)

    conn.commit()
    conn.close()


# ── Real-Time Model Mapping Resolution (Held in Server RAM) ──────────────────
_model_mapping_cache = {}
_model_mapping_mtime = 0


def load_model_mapping():
    global _model_mapping_cache, _model_mapping_mtime
    p = find_model_mapping_path(REPO_ROOT)
    if p and p.exists():
        try:
            mtime = p.stat().st_mtime
            if mtime != _model_mapping_mtime or not _model_mapping_cache:
                with open(p, "r", encoding="utf-8") as f:
                    _model_mapping_cache = json.load(f)
                _model_mapping_mtime = mtime
            return _model_mapping_cache
        except Exception:
            pass
    return _model_mapping_cache


def resolve_canonical_model(model_name: str, timestamp: str = None) -> str:
    return resolve_model_from_mapping(
        model_name, load_model_mapping(), timestamp=timestamp, default_empty="Unknown"
    )


def _insert_with_fallback(table, full_cols, full_vals, legacy_cols, legacy_vals):
    try:
        conn = sqlite3.connect(str(DB_PATH), timeout=10.0)
        _configure_db_pragmas(conn)
        try:
            placeholders = ", ".join(["?"] * len(full_vals))
            conn.execute(f"INSERT INTO {table} ({', '.join(full_cols)}) VALUES ({placeholders})", full_vals)
        except sqlite3.OperationalError:
            _ensure_optional_columns(conn, table)
            try:
                placeholders = ", ".join(["?"] * len(full_vals))
                conn.execute(f"INSERT INTO {table} ({', '.join(full_cols)}) VALUES ({placeholders})", full_vals)
            except Exception:
                fb_placeholders = ", ".join(["?"] * len(legacy_vals))
                conn.execute(f"INSERT INTO {table} ({', '.join(legacy_cols)}) VALUES ({fb_placeholders})", legacy_vals)
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[telemetry] {table} log error: {e}", file=sys.stderr)


def log_call(model, endpoint, input_tokens, output_tokens,
             ttfb_ms, total_ms, tokens_per_s,
             server_running, server_tok_s, server_model,
             status_code, error, call_type='chat',
             route_name=None, upstream_url=None,
             retries_attempted=0, absorbed_429=0):
    model = resolve_canonical_model(model)
    endpoint = redact_secrets(endpoint)
    error = redact_secrets(error)
    upstream_url = redact_secrets(upstream_url)
    full_cols = [
        "timestamp", "model", "endpoint", "input_tokens", "output_tokens",
        "ttfb_ms", "total_ms", "tokens_per_s", "server_running", "server_tok_s",
        "server_model", "status_code", "error", "call_type", "calls_count",
        "route_name", "upstream_url", "retries_attempted", "absorbed_429"
    ]
    full_vals = (
        datetime.now(timezone.utc).isoformat(), model, endpoint, input_tokens, output_tokens,
        ttfb_ms, total_ms, tokens_per_s, server_running, server_tok_s,
        server_model, status_code, error, call_type, 1,
        route_name, upstream_url, int(retries_attempted or 0), int(absorbed_429 or 0)
    )
    legacy_cols = [
        "timestamp", "model", "endpoint", "input_tokens", "output_tokens",
        "ttfb_ms", "total_ms", "tokens_per_s", "server_running", "server_tok_s",
        "server_model", "status_code", "error", "call_type", "calls_count"
    ]
    legacy_vals = (
        datetime.now(timezone.utc).isoformat(), model, endpoint, input_tokens, output_tokens,
        ttfb_ms, total_ms, tokens_per_s, server_running, server_tok_s,
        server_model, status_code, error, call_type, 1
    )
    _insert_with_fallback("api_calls", full_cols, full_vals, legacy_cols, legacy_vals)


def log_proxy_call(endpoint, method, call_type, model, status_code, error, logged, ttfb_ms, total_ms,
                   route_name=None, upstream_url=None,
                   retries_attempted=0, absorbed_429=0):
    model = resolve_canonical_model(model)
    endpoint = redact_secrets(endpoint)
    error = redact_secrets(error)
    upstream_url = redact_secrets(upstream_url)
    full_cols = [
        "timestamp", "endpoint", "method", "call_type", "model", "status_code",
        "error", "logged", "ttfb_ms", "total_ms", "calls_count",
        "route_name", "upstream_url", "retries_attempted", "absorbed_429"
    ]
    full_vals = (
        datetime.now(timezone.utc).isoformat(), endpoint, method, call_type, model, status_code,
        error, logged, ttfb_ms, total_ms, 1,
        route_name, upstream_url, int(retries_attempted or 0), int(absorbed_429 or 0)
    )
    legacy_cols = [
        "timestamp", "endpoint", "method", "call_type", "model", "status_code",
        "error", "logged", "ttfb_ms", "total_ms", "calls_count"
    ]
    legacy_vals = (
        datetime.now(timezone.utc).isoformat(), endpoint, method, call_type, model, status_code,
        error, logged, ttfb_ms, total_ms, 1
    )
    _insert_with_fallback("proxy_calls", full_cols, full_vals, legacy_cols, legacy_vals)


def classify_endpoint(path):
    if "/chat/completions" in path or "/completions" in path:
        return "chat"
    if "/embeddings" in path:
        return "embedding"
    if path.endswith("/models") and "/models/" not in path:
        return "model_list"
    if "/models/" in path:
        return "model_info"
    if "/props" in path:
        return "props"
    if "/rerank" in path:
        return "rerank"
    return "other"


# ── Server Load Cache & Persistent Status Session ───────────────────────────
_load_cache = {"data": None, "ts": 0}
_load_cache_lock = asyncio.Lock()
_status_session: Optional[aiohttp.ClientSession] = None


async def _get_status_session() -> aiohttp.ClientSession:
    """Retrieve or lazily initialize a shared persistent session for status monitoring."""
    global _status_session
    # If cache was reset (e.g. in test fixtures), allow recreating the session
    if _load_cache["data"] is None and _load_cache["ts"] == 0 and _status_session is not None:
        _status_session = None

    if _status_session is None or getattr(_status_session, "closed", False):
        try:
            connector = aiohttp.TCPConnector(
                limit=5,
                keepalive_timeout=60.0,
                enable_cleanup_closed=True,
                force_close=False,
            )
            _status_session = aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=5, connect=3),
            )
        except TypeError:
            # Fallback if ClientSession was patched or mocked with a custom constructor signature
            _status_session = aiohttp.ClientSession()
    return _status_session


async def close_status_session():
    """Cleanly close the shared status session during application shutdown."""
    global _status_session
    if _status_session is not None:
        try:
            if hasattr(_status_session, "close"):
                res = _status_session.close()
                if asyncio.iscoroutine(res):
                    await res
        except Exception:
            pass
        _status_session = None


async def fetch_server_load(model_hint=None):
    if not model_hint:
        return None, None, None

    now = time.time()
    if _load_cache["data"] and (now - _load_cache["ts"]) < 10:
        data = _load_cache["data"]
    else:
        async with _load_cache_lock:
            if _load_cache["data"] and (now - _load_cache["ts"]) < 10:
                data = _load_cache["data"]
            else:
                try:
                    session = await _get_status_session()
                    get_call = session.get(STATUS_API)
                    if hasattr(get_call, "__aenter__"):
                        async with get_call as resp:
                            raw = await resp.json()
                    else:
                        resp = get_call
                        raw = await resp.json()
                    data = {}
                    for m in raw:
                        if not isinstance(m, dict) or m.get("status") not in ("online",):
                            continue
                        name = m.get("model_name") or m.get("container", "?")
                        latest = m.get("latest") or {}
                        running = 0 if isinstance(latest.get("num_requests_running"), dict) else (latest.get("num_requests_running", 0) or 0)
                        tok_s = 0.0 if isinstance(latest.get("num_requests_running"), dict) else (latest.get("generation_tokens_rate", 0.0) or 0.0)
                        data[name] = {
                            "status": m.get("status", "online"),
                            "running": running,
                            "tok_s": tok_s,
                            "kv_cache": latest.get("kv_cache_usage_perc", 0) or 0,
                            "waiting": latest.get("num_requests_waiting", 0) or 0,
                        }
                    _load_cache["data"] = data
                    _load_cache["ts"] = time.time()
                except Exception as e:
                    print(f"[telemetry] status API fetch failed: {redact_secrets(str(e))}", file=sys.stderr)
                    return None, None, None

    if not data:
        return None, None, None

    norm_data = {k.lower().strip(): k for k in data.keys()}
    m_str = str(model_hint).strip().lower()
    canon_str = str(resolve_canonical_model(model_hint)).strip().lower()

    if m_str in norm_data:
        target_name = norm_data[m_str]
        return data[target_name]["running"], data[target_name]["tok_s"], target_name

    if canon_str in norm_data:
        target_name = norm_data[canon_str]
        return data[target_name]["running"], data[target_name]["tok_s"], target_name

    mapping = load_model_mapping() or {}
    raw_mapping_val = mapping.get(m_str)
    if isinstance(raw_mapping_val, dict):
        for mapped_target in raw_mapping_val.values():
            if str(mapped_target).strip().lower() in norm_data:
                target_name = norm_data[str(mapped_target).strip().lower()]
                return data[target_name]["running"], data[target_name]["tok_s"], target_name

    m_no_think = m_str.replace("-thinking", "").replace("_thinking", "")
    if m_no_think in norm_data:
        target_name = norm_data[m_no_think]
        return data[target_name]["running"], data[target_name]["tok_s"], target_name

    canon_no_think = canon_str.replace("-thinking", "").replace("_thinking", "")
    if canon_no_think in norm_data:
        target_name = norm_data[canon_no_think]
        return data[target_name]["running"], data[target_name]["tok_s"], target_name

    for norm_name, original_name in norm_data.items():
        if norm_name == m_str or norm_name == canon_str:
            return data[original_name]["running"], data[original_name]["tok_s"], original_name

    return None, None, None
