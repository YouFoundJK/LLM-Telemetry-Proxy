#!/usr/bin/env python3
"""
LLM Telemetry Database Compressor.
Keeps the most recent 30 days of telemetry untouched as raw per-call rows,
and rolls up older historical data into deterministic 30-day summary buckets.
"""

from __future__ import annotations

import argparse
from array import array
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import time
import urllib.parse
from typing import Any, Callable, Dict, List, Optional, Tuple


try:
    from dashboard.repo_paths import (
        resolve_repo_root,
        REPO_ROOT,
        OPTIONAL_TELEMETRY_COLUMNS,
        ensure_optional_columns,
        ensure_telemetry_meta,
        load_model_mapping_file,
        resolve_model_from_mapping,
    )
except ImportError:
    _repo_guess = Path(__file__).resolve().parent.parent
    if str(_repo_guess) not in sys.path:
        sys.path.insert(0, str(_repo_guess))
    from dashboard.repo_paths import (
        resolve_repo_root,
        REPO_ROOT,
        OPTIONAL_TELEMETRY_COLUMNS,
        ensure_optional_columns,
        ensure_telemetry_meta,
        load_model_mapping_file,
        resolve_model_from_mapping,
    )


DEFAULT_KEEP_DAYS = 30
DEFAULT_BUCKET_DAYS = 30
BASE_EPOCH = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

_env_db_path = os.environ.get("TELEMETRY_DB_PATH")
DB_PATH = Path(_env_db_path) if _env_db_path else (REPO_ROOT / "data" / "llm_telemetry.db")


def resolve_db_path(db_path: Optional[Path | str] = None) -> Path:
    if db_path is not None:
        return Path(db_path)
    env_val = os.environ.get("TELEMETRY_DB_PATH")
    if env_val:
        return Path(env_val)
    return DB_PATH


def _total_db_footprint_bytes(db_path: Path) -> int:
    total = 0
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total


def parse_utc_timestamp(ts_str: Optional[str]) -> Optional[datetime]:
    """Parse ISO-8601 or SQLite datetime('now') strings into a UTC-aware datetime."""
    if not ts_str or not isinstance(ts_str, str):
        return None
    s = ts_str.strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def get_bucket_timestamp(dt_utc: datetime, bucket_days: int = DEFAULT_BUCKET_DAYS) -> str:
    """Snap a UTC-aware datetime to the start of its fixed bucket_days-wide epoch bucket."""
    bucket_secs = bucket_days * 86400
    bucket_idx = int((dt_utc - BASE_EPOCH).total_seconds() // bucket_secs)
    bucket_start = BASE_EPOCH + timedelta(days=bucket_idx * bucket_days)
    return bucket_start.isoformat()


_RE_TS = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:\s*UTC|Z|[+-]\d{2}:?\d{2})?")
_RE_REQ_ID = re.compile(r"(request[ _-]?id\s*[:=]\s*)[A-Za-z0-9_-]+", re.IGNORECASE)
_RE_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_RE_HEX = re.compile(r"\b[0-9a-fA-F]{24,}\b")
_RE_PREFIX_ID = re.compile(r"\b(chatcmpl|req|cmpl)-[A-Za-z0-9_-]+")
_RE_ENGINE_NUM = re.compile(r"\b([a-z_]*(?:tokens|seconds|generation|rank))=\d+(?:\.\d+)?")
_RE_CTX_TOKENS = re.compile(r"\b\d+\s+(tokens|of\s+\w+\s+input)\b", re.IGNORECASE)


def normalize_error_for_rollup(err: Optional[str]) -> Optional[str]:
    """
    Normalize high-cardinality per-request error details (IDs, timestamps, hex keys,
    dynamic token/pressure counters) while preserving readability and 100% idempotency.
    """
    if err is None:
        return None
    s = str(err).strip()
    if not s:
        return None
    s = _RE_TS.sub("<ts>", s)
    s = _RE_REQ_ID.sub(r"\1<id>", s)
    s = _RE_UUID.sub("<uuid>", s)
    s = _RE_HEX.sub("<hex>", s)
    s = _RE_PREFIX_ID.sub(r"\1-<id>", s)
    s = _RE_ENGINE_NUM.sub(r"\1=<n>", s)
    s = _RE_CTX_TOKENS.sub(r"<n> \1", s)
    if len(s) > 240:
        s = s[:240].rstrip()
    return s or None


def load_model_mapping() -> dict:
    return load_model_mapping_file(REPO_ROOT)


def get_resolved_model(model_name: Optional[str], mapping: dict, timestamp: Optional[str] = None) -> Optional[str]:
    return resolve_model_from_mapping(model_name, mapping, timestamp=timestamp, default_empty=None)


def _open_ro_db(db_path: Path) -> sqlite3.Connection:
    path_str = str(db_path)
    clean_path = path_str.replace("\\", "/")
    if path_str.startswith("\\\\") or path_str.startswith("//"):
        uri = f"file:////{clean_path.lstrip('/')}?mode=ro"
    else:
        abs_path = db_path.resolve().as_posix()
        if not abs_path.startswith("/"):
            abs_path = "/" + abs_path
        uri = f"file:{urllib.parse.quote(abs_path)}?mode=ro"

    try:
        conn = sqlite3.connect(uri, uri=True, timeout=30.0)
    except Exception:
        conn = sqlite3.connect(str(db_path), timeout=30.0)

    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA query_only = ON;")
        conn.execute("PRAGMA temp_store = MEMORY;")
        conn.execute("PRAGMA cache_size = -64000;")
        conn.execute("PRAGMA busy_timeout = 30000;")
    except Exception:
        pass
    return conn


def _open_rw_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA busy_timeout = 60000;")
    conn.execute("PRAGMA temp_store = MEMORY;")
    conn.execute("PRAGMA cache_size = -64000;")
    return conn


def run_migrations(conn: sqlite3.Connection) -> None:
    for table in ("api_calls", "proxy_calls"):
        ensure_optional_columns(conn, table)
    ensure_telemetry_meta(conn)


@contextmanager
def _exclusive_compress_lock(db_path: Path):
    """
    Acquire a non-blocking OS-level file lock.
    The lock file is intentionally NOT unlinked on release to prevent the classic
    POSIX inode-unlink race where a second process locks a new inode at the same path.
    """
    lock_path = Path(str(db_path) + ".compress.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o666)
    locked = False
    try:
        if sys.platform == "win32":
            import msvcrt
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                locked = True
            except OSError as exc:
                raise RuntimeError(f"Another database compression process is already running ({lock_path}).") from exc
        else:
            import fcntl
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
            except OSError as exc:
                raise RuntimeError(f"Another database compression process is already running ({lock_path}).") from exc

        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        yield lock_path
    finally:
        if locked:
            try:
                if sys.platform == "win32":
                    import msvcrt
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_UN)
            except Exception:
                pass
        os.close(fd)


def create_online_backup(src_conn: sqlite3.Connection, db_path: Path) -> Path:
    backup_path = db_path.with_suffix(".db.bak")
    for stale in (backup_path, Path(str(backup_path) + "-wal"), Path(str(backup_path) + "-shm")):
        if stale.exists():
            stale.unlink()

    bck_conn = sqlite3.connect(str(backup_path), timeout=60.0)
    try:
        src_conn.backup(bck_conn, pages=2000, sleep=0.005)
        chk = bck_conn.execute("PRAGMA quick_check").fetchone()
        if not chk or chk[0] != "ok":
            raise RuntimeError(f"Online backup quick_check failed: {chk}")
    except Exception:
        try:
            bck_conn.close()
        except Exception:
            pass
        for leftover in (backup_path, Path(str(backup_path) + "-wal"), Path(str(backup_path) + "-shm")):
            try:
                leftover.unlink(missing_ok=True)
            except Exception:
                pass
        raise
    else:
        bck_conn.close()

    print(f"[OK] Verified WAL-safe online backup created at: {backup_path}")
    return backup_path


@dataclass(frozen=True)
class TableCompactionSpec:
    table: str
    base_columns: Tuple[str, ...]
    sum_columns: Tuple[str, ...]
    weighted_avg_columns: Tuple[str, ...]
    frequent_columns: Tuple[str, ...]
    group_key_fn: Callable[[sqlite3.Row, str, Optional[str], Optional[str]], Tuple[Any, ...]]
    insert_sql: str


def _api_group_key(r: sqlite3.Row, bucket_ts: str, resolved_model: Optional[str], norm_err: Optional[str]) -> Tuple[Any, ...]:
    return (bucket_ts, resolved_model, r["endpoint"], r["call_type"], r["status_code"], norm_err, r["route_name"])


def _proxy_group_key(r: sqlite3.Row, bucket_ts: str, resolved_model: Optional[str], norm_err: Optional[str]) -> Tuple[Any, ...]:
    return (bucket_ts, r["endpoint"], r["method"], r["call_type"], resolved_model, r["status_code"], norm_err, r["logged"], r["route_name"])


_API_SPEC = TableCompactionSpec(
    table="api_calls",
    base_columns=(
        "id", "timestamp", "model", "endpoint", "input_tokens", "output_tokens",
        "ttfb_ms", "total_ms", "tokens_per_s", "server_running", "server_tok_s",
        "server_model", "status_code", "error", "call_type",
    ),
    sum_columns=("input_tokens", "output_tokens", "retries_attempted", "absorbed_429"),
    weighted_avg_columns=("ttfb_ms", "total_ms", "tokens_per_s", "server_running", "server_tok_s"),
    frequent_columns=("server_model", "upstream_url"),
    group_key_fn=_api_group_key,
    insert_sql="""
        INSERT INTO api_calls
            (id, timestamp, model, endpoint, input_tokens, output_tokens,
             ttfb_ms, total_ms, tokens_per_s, server_running, server_tok_s,
             server_model, status_code, error, call_type, calls_count,
             route_name, upstream_url, retries_attempted, absorbed_429)
        VALUES
            (:id, :timestamp, :model, :endpoint, :input_tokens, :output_tokens,
             :ttfb_ms, :total_ms, :tokens_per_s, :server_running, :server_tok_s,
             :server_model, :status_code, :error, :call_type, :calls_count,
             :route_name, :upstream_url, :retries_attempted, :absorbed_429)
    """,
)

_PROXY_SPEC = TableCompactionSpec(
    table="proxy_calls",
    base_columns=(
        "id", "timestamp", "endpoint", "method", "call_type", "model",
        "status_code", "error", "logged", "ttfb_ms", "total_ms",
    ),
    sum_columns=("retries_attempted", "absorbed_429"),
    weighted_avg_columns=("ttfb_ms", "total_ms"),
    frequent_columns=("upstream_url",),
    group_key_fn=_proxy_group_key,
    insert_sql="""
        INSERT INTO proxy_calls
            (id, timestamp, endpoint, method, call_type, model,
             status_code, error, logged, ttfb_ms, total_ms, calls_count,
             route_name, upstream_url, retries_attempted, absorbed_429)
        VALUES
            (:id, :timestamp, :endpoint, :method, :call_type, :model,
             :status_code, :error, :logged, :ttfb_ms, :total_ms, :calls_count,
             :route_name, :upstream_url, :retries_attempted, :absorbed_429)
    """,
)

_OPTIONAL_COMPACT_COLS = tuple(col for col, _, _ in OPTIONAL_TELEMETRY_COLUMNS if col != "call_type")


def _new_group_accumulator(spec: TableCompactionSpec, row_id: int, fixed_fields: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "id": row_id,
        "fixed": fixed_fields,
        "calls_count": 0,
        "sums": {c: 0 for c in spec.sum_columns},
        "avg_sums": {c: 0.0 for c in spec.weighted_avg_columns},
        "avg_cnts": {c: 0 for c in spec.weighted_avg_columns},
        "freqs": {c: Counter() for c in spec.frequent_columns},
    }


def _plan_table_compaction(
    conn: sqlite3.Connection,
    spec: TableCompactionSpec,
    cutoff_dt: datetime,
    query_bound_str: str,
    bucket_days: int,
    mapping: dict,
) -> Dict[str, Any]:
    avail_cols = {r[1] for r in conn.execute(f"PRAGMA table_info({spec.table})").fetchall()}
    select_cols = list(spec.base_columns)
    for opt in _OPTIONAL_COMPACT_COLS:
        select_cols.append(opt if opt in avail_cols else f"NULL AS {opt}")

    cur = conn.execute(
        f"SELECT {', '.join(select_cols)} FROM {spec.table} WHERE timestamp < ? ORDER BY id ASC",
        (query_bound_str,),
    )

    buckets: Dict[str, Dict[str, Any]] = {}
    total_candidates = 0
    invalid_ts = 0

    for r in cur:
        dt_utc = parse_utc_timestamp(r["timestamp"])
        if dt_utc is None:
            invalid_ts += 1
            continue
        if dt_utc >= cutoff_dt:
            continue

        total_candidates += 1
        bucket_ts = get_bucket_timestamp(dt_utc, bucket_days=bucket_days)
        raw_model = r["model"]
        resolved_model = get_resolved_model(raw_model, mapping, r["timestamp"])
        raw_err = r["error"]
        norm_err = normalize_error_for_rollup(raw_err)
        raw_calls_count = r["calls_count"]
        c_count = raw_calls_count if raw_calls_count is not None else 1

        b = buckets.get(bucket_ts)
        if b is None:
            b = {
                "ids": array("q"),
                "groups": {},
                "dirty": False,
                "row_count": 0,
                "raw_calls_sum": 0,
                "raw_sums": {c: 0 for c in spec.sum_columns},
            }
            buckets[bucket_ts] = b

        b["ids"].append(r["id"])
        b["row_count"] += 1
        b["raw_calls_sum"] += c_count
        for c in spec.sum_columns:
            b["raw_sums"][c] += r[c] or 0

        if (
            r["timestamp"] != bucket_ts
            or raw_model != resolved_model
            or (raw_err or None) != norm_err
            or raw_calls_count is None
        ):
            b["dirty"] = True

        key = spec.group_key_fn(r, bucket_ts, resolved_model, norm_err)
        acc = b["groups"].get(key)
        if acc is None:
            fixed_fields = {
                "timestamp": bucket_ts,
                "model": resolved_model,
                "endpoint": r["endpoint"],
                "call_type": r["call_type"],
                "status_code": r["status_code"],
                "error": norm_err,
                "route_name": r["route_name"],
            }
            if spec.table == "proxy_calls":
                fixed_fields["method"] = r["method"]
                fixed_fields["logged"] = r["logged"]
            acc = _new_group_accumulator(spec, r["id"], fixed_fields)
            b["groups"][key] = acc
        elif r["id"] < acc["id"]:
            acc["id"] = r["id"]

        acc["calls_count"] += c_count
        for c in spec.sum_columns:
            acc["sums"][c] += r[c] or 0
        for c in spec.weighted_avg_columns:
            val = r[c]
            if val is not None:
                acc["avg_sums"][c] += val * c_count
                acc["avg_cnts"][c] += c_count
        for c in spec.frequent_columns:
            val = r[c]
            if val:
                acc["freqs"][c][val] += c_count

    dirty_ids: List[int] = []
    aggregated_rows: List[Dict[str, Any]] = []
    dirty_buckets = 0
    clean_skipped_rows = 0
    sum_del_calls = 0
    sum_del_cols = {c: 0 for c in spec.sum_columns}

    for bucket_ts in sorted(buckets.keys()):
        b = buckets[bucket_ts]
        if b["row_count"] > len(b["groups"]):
            b["dirty"] = True

        if not b["dirty"]:
            clean_skipped_rows += b["row_count"]
            continue

        dirty_buckets += 1
        dirty_ids.extend(b["ids"])
        sum_del_calls += b["raw_calls_sum"]
        for c in spec.sum_columns:
            sum_del_cols[c] += b["raw_sums"][c]

        for acc in b["groups"].values():
            row_dict = {
                "id": acc["id"],
                "calls_count": acc["calls_count"],
                **acc["fixed"],
            }
            for c in spec.sum_columns:
                row_dict[c] = acc["sums"][c]
            for c in spec.weighted_avg_columns:
                cnt = acc["avg_cnts"][c]
                row_dict[c] = acc["avg_sums"][c] / cnt if cnt > 0 else None
            for c in spec.frequent_columns:
                freq = acc["freqs"][c]
                row_dict[c] = freq.most_common(1)[0][0] if freq else None
            aggregated_rows.append(row_dict)

    aggregated_rows.sort(key=lambda r: (r["timestamp"], r["id"]))

    return {
        "total_candidates": total_candidates,
        "invalid_ts": invalid_ts,
        "dirty_buckets": dirty_buckets,
        "clean_skipped_rows": clean_skipped_rows,
        "dirty_ids": dirty_ids,
        "aggregated": aggregated_rows,
        "sum_del_calls": sum_del_calls,
        "sum_del_cols": sum_del_cols,
    }


def _verify_plan_invariants(spec: TableCompactionSpec, plan: Dict[str, Any]) -> None:
    ins_calls = sum(r["calls_count"] for r in plan["aggregated"])
    if ins_calls != plan["sum_del_calls"]:
        raise RuntimeError(f"Pre-flight calls_count invariant failed for {spec.table}: {ins_calls} != {plan['sum_del_calls']}")
    for c in spec.sum_columns:
        ins_val = sum(r[c] for r in plan["aggregated"])
        if ins_val != plan["sum_del_cols"][c]:
            raise RuntimeError(f"Pre-flight {c} invariant failed for {spec.table}: {ins_val} != {plan['sum_del_cols'][c]}")


def _delete_ids_chunked(conn: sqlite3.Connection, table: str, ids: List[int], chunk_size: int = 900) -> int:
    deleted = 0
    for i in range(0, len(ids), chunk_size):
        chunk = ids[i:i + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        cur = conn.execute(f"DELETE FROM {table} WHERE id IN ({placeholders})", chunk)
        deleted += cur.rowcount if cur.rowcount is not None else 0
    return deleted


def _check_free_disk_space(target_dir: Path, required_bytes: int, purpose: str) -> None:
    free_bytes = shutil.disk_usage(target_dir).free
    if free_bytes < required_bytes:
        raise RuntimeError(
            f"Insufficient free disk space for {purpose}: "
            f"{free_bytes / (1024 * 1024):.1f} MB free, need at least {required_bytes / (1024 * 1024):.1f} MB."
        )


def _run_vacuum_with_retry(conn: sqlite3.Connection, retries: int = 3) -> None:
    for attempt in range(retries):
        try:
            conn.execute("VACUUM")
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            return
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < retries - 1:
                time.sleep(0.5 * (attempt + 1))
                continue
            raise


def compress(
    dry_run: bool = False,
    db_path: Optional[Path | str] = None,
    keep_days: int = DEFAULT_KEEP_DAYS,
    bucket_days: int = DEFAULT_BUCKET_DAYS,
    keep_backup: bool = False,
    skip_disk_check: bool = False,
    skip_vacuum: bool = False,
) -> Dict[str, Any]:
    if keep_days < 0:
        raise ValueError("keep_days must be >= 0")
    if bucket_days < 1:
        raise ValueError("bucket_days must be >= 1")

    target_db = resolve_db_path(db_path)
    if not target_db.exists():
        raise FileNotFoundError(f"Database not found at {target_db}")

    now_utc = datetime.now(timezone.utc)
    cutoff_dt = now_utc - timedelta(days=keep_days)
    cutoff_str = cutoff_dt.isoformat()
    query_bound_str = (cutoff_dt + timedelta(days=1)).isoformat()

    size_before_bytes = _total_db_footprint_bytes(target_db)
    mapping = load_model_mapping()

    if dry_run:
        conn = _open_ro_db(target_db)
        try:
            api_total_before = conn.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0]
            proxy_total_before = conn.execute("SELECT COUNT(*) FROM proxy_calls").fetchone()[0]
            try:
                cur_ver = conn.execute("SELECT value FROM _telemetry_meta WHERE key = 'compaction_version'").fetchone()
                comp_ver = int(cur_ver[0]) if cur_ver and cur_ver[0] and str(cur_ver[0]).isdigit() else 1
            except sqlite3.OperationalError:
                comp_ver = 1

            print(f"[DRY RUN] Retention: keep last {keep_days}d untouched; rollup cutoff: {cutoff_str} ({bucket_days}-day buckets)")
            api_plan = _plan_table_compaction(conn, _API_SPEC, cutoff_dt, query_bound_str, bucket_days, mapping)
            proxy_plan = _plan_table_compaction(conn, _PROXY_SPEC, cutoff_dt, query_bound_str, bucket_days, mapping)

            if api_plan["invalid_ts"] or proxy_plan["invalid_ts"]:
                print(
                    f"[WARNING] Skipped unparseable timestamps: api_calls={api_plan['invalid_ts']}, proxy_calls={proxy_plan['invalid_ts']}",
                    file=sys.stderr,
                )

            print(
                f"api_calls: {len(api_plan['dirty_ids'])} dirty rows across {api_plan['dirty_buckets']} bucket(s) "
                f"-> {len(api_plan['aggregated'])} rolled-up rows (skipped {api_plan['clean_skipped_rows']} already-compacted rows)."
            )
            for idx, row in enumerate(api_plan["aggregated"][:10]):
                print(
                    f"  {idx+1}. ts={row['timestamp']} model={row['model']} route={row['route_name']} "
                    f"calls={row['calls_count']} in={row['input_tokens']} out={row['output_tokens']}"
                )
            if len(api_plan["aggregated"]) > 10:
                print(f"  ... and {len(api_plan['aggregated']) - 10} more rows.")

            print(
                f"proxy_calls: {len(proxy_plan['dirty_ids'])} dirty rows across {proxy_plan['dirty_buckets']} bucket(s) "
                f"-> {len(proxy_plan['aggregated'])} rolled-up rows (skipped {proxy_plan['clean_skipped_rows']} already-compacted rows)."
            )
            for idx, row in enumerate(proxy_plan["aggregated"][:10]):
                print(
                    f"  {idx+1}. ts={row['timestamp']} endpoint={row['endpoint']} calls={row['calls_count']} logged={row['logged']}"
                )
            if len(proxy_plan["aggregated"]) > 10:
                print(f"  ... and {len(proxy_plan['aggregated']) - 10} more rows.")

            return {
                "compressed": False,
                "dry_run": True,
                "cutoff": cutoff_str,
                "api_rows_before": api_total_before,
                "api_rows_after": api_total_before - len(api_plan["dirty_ids"]) + len(api_plan["aggregated"]),
                "proxy_rows_before": proxy_total_before,
                "proxy_rows_after": proxy_total_before - len(proxy_plan["dirty_ids"]) + len(proxy_plan["aggregated"]),
                "size_before_bytes": size_before_bytes,
                "size_after_bytes": size_before_bytes,
                "compaction_version": comp_ver,
            }
        finally:
            conn.close()

    with _exclusive_compress_lock(target_db):
        conn = _open_rw_db(target_db)
        backup_path: Optional[Path] = None
        tx_committed = False
        try:
            run_migrations(conn)
            conn.commit()

            api_total_before = conn.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0]
            proxy_total_before = conn.execute("SELECT COUNT(*) FROM proxy_calls").fetchone()[0]
            cur_ver_row = conn.execute("SELECT value FROM _telemetry_meta WHERE key = 'compaction_version'").fetchone()
            curr_ver = int(cur_ver_row[0]) if cur_ver_row and cur_ver_row[0] and str(cur_ver_row[0]).isdigit() else 1

            print(f"Compressing data older than: {cutoff_str} (keep_days={keep_days}, bucket_days={bucket_days})")
            api_plan = _plan_table_compaction(conn, _API_SPEC, cutoff_dt, query_bound_str, bucket_days, mapping)
            proxy_plan = _plan_table_compaction(conn, _PROXY_SPEC, cutoff_dt, query_bound_str, bucket_days, mapping)

            if api_plan["invalid_ts"] or proxy_plan["invalid_ts"]:
                print(
                    f"[WARNING] Skipped unparseable timestamps: api_calls={api_plan['invalid_ts']}, proxy_calls={proxy_plan['invalid_ts']}",
                    file=sys.stderr,
                )

            print(
                f"api_calls: {len(api_plan['dirty_ids'])} dirty rows across {api_plan['dirty_buckets']} bucket(s) "
                f"-> {len(api_plan['aggregated'])} rolled-up rows (skipped {api_plan['clean_skipped_rows']} already-compacted rows)."
            )
            print(
                f"proxy_calls: {len(proxy_plan['dirty_ids'])} dirty rows across {proxy_plan['dirty_buckets']} bucket(s) "
                f"-> {len(proxy_plan['aggregated'])} rolled-up rows (skipped {proxy_plan['clean_skipped_rows']} already-compacted rows)."
            )

            if not api_plan["dirty_ids"] and not proxy_plan["dirty_ids"]:
                print("No uncompacted historical data to compress. Database is already up to date.")
                tx_committed = True
                return {
                    "compressed": False,
                    "dry_run": False,
                    "cutoff": cutoff_str,
                    "api_rows_before": api_total_before,
                    "api_rows_after": api_total_before,
                    "proxy_rows_before": proxy_total_before,
                    "proxy_rows_after": proxy_total_before,
                    "size_before_bytes": size_before_bytes,
                    "size_after_bytes": _total_db_footprint_bytes(target_db),
                    "compaction_version": curr_ver,
                }

            _verify_plan_invariants(_API_SPEC, api_plan)
            _verify_plan_invariants(_PROXY_SPEC, proxy_plan)

            if not skip_disk_check:
                # Require headroom for online .db.bak (and VACUUM while .db.bak stays on disk when keep_backup=True)
                mult = 2.25 if keep_backup else 1.2
                _check_free_disk_space(target_db.parent, int(size_before_bytes * mult) + 16 * 1024 * 1024, "online backup")

            backup_path = create_online_backup(conn, target_db)

            # Guard against secondary index desync (e.g. from prior non-WAL copies) before DELETE
            integ_msgs = [str(r[0]) for r in conn.execute("PRAGMA integrity_check(20)").fetchall()]
            if integ_msgs != ["ok"]:
                if all("index " in m.lower() for m in integ_msgs):
                    print(
                        f"[WARNING] Detected secondary index desync ({len(integ_msgs)} issue(s)); running REINDEX before compaction...",
                        file=sys.stderr,
                    )
                    conn.execute("REINDEX")
                    conn.commit()
                    recheck = [str(r[0]) for r in conn.execute("PRAGMA integrity_check(20)").fetchall()]
                    if recheck != ["ok"]:
                        raise RuntimeError(f"Database integrity_check failed even after REINDEX: {recheck}")
                else:
                    raise RuntimeError(f"Database integrity_check failed before compaction: {integ_msgs}")

            conn.execute("BEGIN IMMEDIATE")
            try:
                for spec, plan in ((_API_SPEC, api_plan), (_PROXY_SPEC, proxy_plan)):
                    if not plan["dirty_ids"]:
                        continue
                    del_cnt = _delete_ids_chunked(conn, spec.table, plan["dirty_ids"])
                    if del_cnt != len(plan["dirty_ids"]):
                        raise RuntimeError(
                            f"{spec.table} delete count mismatch: expected {len(plan['dirty_ids'])}, deleted {del_cnt}"
                        )
                    conn.executemany(spec.insert_sql, plan["aggregated"])

                new_ver = curr_ver + 1
                now_iso = datetime.now(timezone.utc).isoformat()
                conn.execute(
                    "INSERT OR REPLACE INTO _telemetry_meta (key, value) VALUES ('compaction_version', ?)",
                    (str(new_ver),),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO _telemetry_meta (key, value) VALUES ('last_compaction_ts', ?)",
                    (now_iso,),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO _telemetry_meta (key, value) VALUES ('last_compaction_keep_days', ?)",
                    (str(keep_days),),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO _telemetry_meta (key, value) VALUES ('last_compaction_bucket_days', ?)",
                    (str(bucket_days),),
                )
                conn.commit()
                tx_committed = True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise

            print(f"[OK] Data successfully compressed. DB compaction version advanced to {new_ver}.")

            # Release .db.bak before VACUUM (when not keep_backup) so VACUUM doesn't require 3x peak disk
            if not keep_backup and backup_path and backup_path.exists():
                try:
                    backup_path.unlink()
                    print(f"Cleaned up backup file: {backup_path}")
                    backup_path = None
                except Exception as ex:
                    print(f"Warning: could not clean up backup file: {ex}", file=sys.stderr)

            vacuum_warning: Optional[str] = None
            if not skip_vacuum:
                try:
                    if not skip_disk_check:
                        current_footprint = _total_db_footprint_bytes(target_db)
                        _check_free_disk_space(target_db.parent, int(current_footprint * 1.15) + 16 * 1024 * 1024, "VACUUM")
                    print("Vacuuming database and truncating WAL to reclaim disk space...")
                    _run_vacuum_with_retry(conn)
                    size_after_vac = _total_db_footprint_bytes(target_db)
                    saved_mb = (size_before_bytes - size_after_vac) / (1024 * 1024)
                    print(
                        f"[OK] Database vacuumed: {size_before_bytes / (1024 * 1024):.2f} MB -> "
                        f"{size_after_vac / (1024 * 1024):.2f} MB (saved {saved_mb:.2f} MB)."
                    )
                except Exception as vac_err:
                    vacuum_warning = str(vac_err)
                    print(
                        f"[WARNING] Data compaction committed at v{new_ver}, but space reclamation (VACUUM) failed: {vacuum_warning}",
                        file=sys.stderr,
                    )

            api_total_after = conn.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0]
            proxy_total_after = conn.execute("SELECT COUNT(*) FROM proxy_calls").fetchone()[0]
            size_after_bytes = _total_db_footprint_bytes(target_db)
            backup_retained = bool(keep_backup and backup_path and backup_path.exists())
            if backup_retained:
                bak_mb = backup_path.stat().st_size / (1024 * 1024)
                print(f"[OK] Pre-compression database backup retained at: {backup_path} ({bak_mb:.2f} MB)")

            result: Dict[str, Any] = {
                "compressed": True,
                "dry_run": False,
                "cutoff": cutoff_str,
                "api_rows_before": api_total_before,
                "api_rows_after": api_total_after,
                "proxy_rows_before": proxy_total_before,
                "proxy_rows_after": proxy_total_after,
                "size_before_bytes": size_before_bytes,
                "size_after_bytes": size_after_bytes,
                "compaction_version": new_ver,
                "backup_retained": backup_retained,
                "backup_path": str(backup_path) if backup_retained else None,
            }
            if vacuum_warning:
                result["vacuum_warning"] = vacuum_warning
            return result
        finally:
            conn.close()
            if not tx_committed and backup_path and backup_path.exists():
                print(
                    f"[WARNING] Compaction transaction did not commit; preserved backup at: {backup_path}",
                    file=sys.stderr,
                )


def main() -> None:
    p = argparse.ArgumentParser(description="LLM Telemetry Database Compressor")
    p.add_argument("--dry-run", action="store_true", help="Perform a read-only dry run without modifying the database")
    p.add_argument("--db", type=str, default=None, help="Path to SQLite telemetry database")
    p.add_argument("--keep-days", type=int, default=DEFAULT_KEEP_DAYS, help="Days of recent raw data to keep untouched (default: 30)")
    p.add_argument("--bucket-days", type=int, default=DEFAULT_BUCKET_DAYS, help="Rollup bucket size in days (default: 30)")
    p.add_argument("--keep-backup", action="store_true", help="Keep .db.bak file on disk after successful compaction")
    p.add_argument("--skip-disk-check", action="store_true", help="Bypass pre-flight free disk space checks")
    p.add_argument("--skip-vacuum", action="store_true", help="Skip VACUUM / WAL truncate after committing rollup rows")
    args = p.parse_args()

    try:
        compress(
            dry_run=args.dry_run,
            db_path=args.db,
            keep_days=args.keep_days,
            bucket_days=args.bucket_days,
            keep_backup=args.keep_backup,
            skip_disk_check=args.skip_disk_check,
            skip_vacuum=args.skip_vacuum,
        )
    except (FileNotFoundError, ValueError, RuntimeError) as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
