#!/usr/bin/env python3
"""
Central repository path resolution helper for LLM Telemetry Proxy.
Works seamlessly across standard Python execution and Nuitka standalone binary executions.
"""

import json
import os
import sqlite3
import sys
import uuid
from pathlib import Path
from typing import Any, Optional, Tuple


def resolve_repo_root(start_file: Optional[Path] = None) -> Path:
    """Accurately locate the repository root under Python and Nuitka standalone binary execution."""
    # 1. Environment variable override from dashboard.sh / start.sh
    for env_key in ("LLM_PROXY_REPO_ROOT", "REPO_ROOT"):
        val = os.environ.get(env_key)
        if val and Path(val).is_dir():
            return Path(val).resolve()

    # 2. Check parents of start_file for repository indicators
    start = (start_file or Path(__file__)).resolve()
    for p in [start.parent] + list(start.parents):
        if (p / "proxy" / "llm_telemetry_proxy.py").is_file():
            return p
        if (p / "proxy").is_dir() and ((p / "dashboard").is_dir() or (p / "data").is_dir()):
            return p

    # 3. Check current working directory
    try:
        cwd = Path.cwd().resolve()
        for p in [cwd] + list(cwd.parents):
            if (p / "proxy" / "llm_telemetry_proxy.py").is_file():
                return p
            if (p / "proxy").is_dir() and ((p / "dashboard").is_dir() or (p / "data").is_dir()):
                return p
    except Exception:
        pass

    # 4. Fallback for Nuitka standalone directories (dist/<name>.dist/<name>.bin or dist/<name>.bin)
    p = start.parent
    if p.name.endswith(".dist"):
        return p.parent.parent
    if p.name == "dist":
        return p.parent
    return p.parent


REPO_ROOT = resolve_repo_root()
DIST_DIR = REPO_ROOT / "dist"
DIST_MODULES_DIR = DIST_DIR / "modules"


def setup_native_modules_path() -> bool:
    """
    Conditionally configure sys.path to load pre-compiled native C-extension modules
    from dist/modules if they exist and native execution is not explicitly disabled.

    Respects USE_NATIVE_BINARY=0 or USE_NATIVE_MODULES=0 to guarantee pure Python execution.
    Returns True if dist/modules was added to sys.path, False otherwise.
    """
    for env_key in ("USE_NATIVE_BINARY", "USE_NATIVE_MODULES", "LLM_PROXY_NATIVE"):
        if os.environ.get(env_key, "").strip() == "0":
            return False

    if DIST_MODULES_DIR.is_dir():
        dist_mod_str = str(DIST_MODULES_DIR)
        if dist_mod_str not in sys.path:
            sys.path.insert(0, dist_mod_str)
        return True
    return False


# ── Shared Telemetry Schema & Model Mapping Helpers ──────────────────────────
OPTIONAL_TELEMETRY_COLUMNS: Tuple[Tuple[str, str, Optional[str]], ...] = (
    ("call_type", "TEXT", "'chat'"),
    ("calls_count", "INTEGER", "1"),
    ("route_name", "TEXT", None),
    ("upstream_url", "TEXT", None),
    ("retries_attempted", "INTEGER", "0"),
    ("absorbed_429", "INTEGER", "0"),
)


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
