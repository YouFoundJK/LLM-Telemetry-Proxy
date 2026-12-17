#!/usr/bin/env python3
"""
Central repository path resolution, SQLite schema initialization, and model mapping helpers
for the on-demand Dashboard and short-lived maintenance tools.
"""

import json
import os
import sqlite3
import sys
import uuid
from pathlib import Path
from typing import Any, Optional, Tuple


def resolve_repo_root(start_file: Optional[Path] = None) -> Path:
    """Locate the repository root across direct execution and dashboard/ imports."""
    for env_key in ("LLM_PROXY_REPO_ROOT", "REPO_ROOT"):
        val = os.environ.get(env_key)
        if val and Path(val).is_dir():
            return Path(val).resolve()

    start = (start_file or Path(__file__)).resolve()
    for p in [start.parent] + list(start.parents):
        if ((p / "Cargo.toml").is_file() and (p / "crates").is_dir()) or (
            p / "dashboard" / "server.py"
        ).is_file():
            return p

    try:
        cwd = Path.cwd().resolve()
        for p in [cwd] + list(cwd.parents):
            if ((p / "Cargo.toml").is_file() and (p / "crates").is_dir()) or (
                p / "dashboard" / "server.py"
            ).is_file():
                return p
    except Exception:
        pass

    p = start.parent
    if p.name == "dashboard":
        return p.parent
    return p.parent


REPO_ROOT = resolve_repo_root()


# ── Shared Telemetry Schema & Model Mapping Helpers ──────────────────────────
OPTIONAL_TELEMETRY_COLUMNS: Tuple[Tuple[str, str, Optional[str]], ...] = (
    ("call_type", "TEXT", "'chat'"),
    ("calls_count", "INTEGER", "1"),
    ("route_name", "TEXT", None),
    ("upstream_url", "TEXT", None),
    ("retries_attempted", "INTEGER", "0"),
    ("absorbed_429", "INTEGER", "0"),
)


def _configure_db_pragmas(conn: sqlite3.Connection) -> None:
    """Apply SQLite PRAGMAs for concurrent WAL mode and memory tuning."""
    try:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA temp_store = MEMORY;")
        conn.execute("PRAGMA cache_size = -32000;")
        conn.execute("PRAGMA busy_timeout = 5000;")
    except Exception:
        pass


def ensure_optional_columns(conn: sqlite3.Connection, table: str) -> None:
    """Resiliently ensure optional telemetry columns exist on older SQLite DBs."""
    for col, col_type, default_val in OPTIONAL_TELEMETRY_COLUMNS:
        try:
            sql = f"ALTER TABLE {table} ADD COLUMN {col} {col_type}"
            if default_val is not None:
                sql += f" DEFAULT {default_val}"
            conn.execute(sql)
        except sqlite3.OperationalError:
            pass


def ensure_telemetry_meta(conn: sqlite3.Connection) -> None:
    """Ensure _telemetry_meta table exists and is seeded with instance ID & compaction version."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS _telemetry_meta (
            key TEXT PRIMARY KEY,
            value TEXT
        )
        """
    )
    cur = conn.execute("SELECT value FROM _telemetry_meta WHERE key = 'db_instance_id'")
    if not cur.fetchone():
        conn.execute(
            "INSERT OR IGNORE INTO _telemetry_meta (key, value) VALUES ('db_instance_id', ?)",
            (uuid.uuid4().hex,),
        )
    cur = conn.execute("SELECT value FROM _telemetry_meta WHERE key = 'compaction_version'")
    if not cur.fetchone():
        conn.execute(
            "INSERT OR IGNORE INTO _telemetry_meta (key, value) VALUES ('compaction_version', '1')"
        )


def init_db(db_path: Optional[Path | str] = None) -> None:
    """Initialize SQLite telemetry tables and composite indexes if missing."""
    if db_path is not None:
        target = Path(db_path)
    else:
        env_db = os.environ.get("TELEMETRY_DB_PATH")
        target = Path(env_db) if env_db else (REPO_ROOT / "data" / "llm_telemetry.db")

    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() and target.stat().st_size == 0:
        try:
            target.unlink()
        except OSError:
            pass

    conn = sqlite3.connect(str(target), timeout=10.0)
    _configure_db_pragmas(conn)
    conn.execute(
        """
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
        """
    )
    ensure_optional_columns(conn, "api_calls")

    conn.execute(
        """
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
        """
    )
    ensure_optional_columns(conn, "proxy_calls")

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


def find_model_mapping_path(repo_root: Optional[Path] = None) -> Optional[Path]:
    root = repo_root or REPO_ROOT
    for p in (
        root / "data" / "model_mapping.json",
        root / "model_mapping.json",
        root / "data" / "model_mappings.json",
    ):
        if p.exists():
            return p
    return None


def load_model_mapping_file(repo_root: Optional[Path] = None) -> dict:
    path = find_model_mapping_path(repo_root)
    if not path:
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception as e:
        print(f"[telemetry] Error loading model_mapping.json from {path}: {e}", file=sys.stderr)
        return {}


def resolve_model_from_mapping(
    model_name: Optional[str],
    mapping: Optional[dict],
    timestamp: Optional[str] = None,
    default_empty: Optional[str] = None,
) -> Optional[str]:
    """Resolve an alias to its canonical model name (supports date-effective dict tiers)."""
    if not model_name:
        return default_empty
    if not mapping:
        return model_name
    m_lower = str(model_name).lower().strip()

    target: Any = mapping.get(m_lower)
    if target is None:
        for k, v in mapping.items():
            if k.lower().strip() == m_lower:
                target = v
                break

    if target is None:
        return model_name
    if isinstance(target, str):
        return target
    if isinstance(target, dict):
        sorted_dates = sorted(target.keys())
        if not sorted_dates:
            return model_name
        if not timestamp:
            return target[sorted_dates[-1]]
        ts_date = str(timestamp)[:10]
        matched_date = sorted_dates[0]
        for d in sorted_dates:
            if d <= ts_date:
                matched_date = d
            else:
                break
        return target[matched_date]
    if isinstance(target, list):
        return target[0] if target else model_name
    return model_name
