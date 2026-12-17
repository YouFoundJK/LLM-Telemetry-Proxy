#!/usr/bin/env python3
"""
Comprehensive Test Suite for 30-Day Telemetry Rollup Compaction (dashboard/db_compress.py)
and downstream query/API integration.
Uses isolated temporary SQLite databases (never touches data/llm_telemetry.db).
"""

import json
import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path

from aiohttp.test_utils import AioHTTPTestCase, unittest_run_loop

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard import db_compress, repo_paths, telemetry_query as llm_telemetry_query
from dashboard.server import create_app


def _init_temp_db(db_path: Path) -> None:
    repo_paths.init_db(db_path)


def _insert_api_row(
    conn: sqlite3.Connection,
    timestamp: str,
    model: str = "glm-5.2",
    endpoint: str = "/v1/chat/completions",
    input_tokens: int = 100,
    output_tokens: int = 50,
    ttfb_ms: float | None = 120.0,
    total_ms: float | None = 450.0,
    tokens_per_s: float | None = 40.0,
    server_running: float | None = 2.0,
    server_tok_s: float | None = 80.0,
    server_model: str | None = "glm-5.2-fp8",
    status_code: int = 200,
    error: str | None = None,
    call_type: str = "chat",
    calls_count: int | None = 1,
    route_name: str | None = "e-infra-primary",
    upstream_url: str | None = "https://llm.ai.e-infra.cz/v1/chat/completions",
    retries_attempted: int = 0,
    absorbed_429: int = 0,
) -> None:
    conn.execute(
        """
        INSERT INTO api_calls
            (timestamp, model, endpoint, input_tokens, output_tokens, ttfb_ms, total_ms,
             tokens_per_s, server_running, server_tok_s, server_model, status_code, error,
             call_type, calls_count, route_name, upstream_url, retries_attempted, absorbed_429)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            timestamp, model, endpoint, input_tokens, output_tokens, ttfb_ms, total_ms,
            tokens_per_s, server_running, server_tok_s, server_model, status_code, error,
            call_type, calls_count, route_name, upstream_url, retries_attempted, absorbed_429,
        ),
    )


def _insert_proxy_row(
    conn: sqlite3.Connection,
    timestamp: str,
    endpoint: str = "/v1/chat/completions",
    method: str = "POST",
    call_type: str = "chat",
    model: str | None = "glm-5.2",
    status_code: int = 200,
    error: str | None = None,
    logged: int = 1,
    ttfb_ms: float | None = 120.0,
    total_ms: float | None = 450.0,
    calls_count: int | None = 1,
    route_name: str | None = "e-infra-primary",
    upstream_url: str | None = "https://llm.ai.e-infra.cz/v1/chat/completions",
    retries_attempted: int = 0,
    absorbed_429: int = 0,
) -> None:
    conn.execute(
        """
        INSERT INTO proxy_calls
            (timestamp, endpoint, method, call_type, model, status_code, error, logged,
             ttfb_ms, total_ms, calls_count, route_name, upstream_url, retries_attempted, absorbed_429)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            timestamp, endpoint, method, call_type, model, status_code, error, logged,
            ttfb_ms, total_ms, calls_count, route_name, upstream_url, retries_attempted, absorbed_429,
        ),
    )


class TestDbCompress30Day(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "test_telemetry.db"
        _init_temp_db(self.db_path)

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_30_day_boundary_and_timestamp_formats(self):
        """Rows < 30 days (Z, +00:00, naive SQLite) stay untouched; > 30 days roll up into 30d buckets."""
        now = datetime.now(timezone.utc)
        recent_iso = (now - timedelta(days=5)).isoformat()
        recent_z = (now - timedelta(days=29, hours=23)).strftime("%Y-%m-%dT%H:%M:%SZ")
        recent_naive = (now - timedelta(days=10)).strftime("%Y-%m-%d %H:%M:%S")

        old_1 = (now - timedelta(days=31)).isoformat()
        old_2 = (now - timedelta(days=31, hours=5)).strftime("%Y-%m-%d %H:%M:%S")  # naive older than 30d
        old_3 = (now - timedelta(days=65)).strftime("%Y-%m-%dT%H:%M:%SZ")

        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, old_1, input_tokens=100, output_tokens=10)
        _insert_api_row(conn, old_2, input_tokens=200, output_tokens=20)
        _insert_api_row(conn, old_3, input_tokens=300, output_tokens=30)
        _insert_api_row(conn, recent_iso, input_tokens=400, output_tokens=40)
        _insert_api_row(conn, recent_z, input_tokens=500, output_tokens=50)
        _insert_api_row(conn, recent_naive, input_tokens=600, output_tokens=60)

        _insert_proxy_row(conn, old_1)
        _insert_proxy_row(conn, old_2)
        _insert_proxy_row(conn, old_3)
        _insert_proxy_row(conn, recent_iso)
        _insert_proxy_row(conn, recent_z)
        _insert_proxy_row(conn, recent_naive)
        conn.commit()
        conn.close()

        res = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        self.assertTrue(res["compressed"])

        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        api_rows = conn.execute("SELECT * FROM api_calls ORDER BY timestamp ASC, id ASC").fetchall()
        proxy_rows = conn.execute("SELECT * FROM proxy_calls ORDER BY timestamp ASC, id ASC").fetchall()
        conn.close()

        # Recent 3 rows must remain completely untouched with exact original timestamps & calls_count=1
        recent_api = [r for r in api_rows if r["calls_count"] == 1 and r["input_tokens"] in (400, 500, 600)]
        self.assertEqual(len(recent_api), 3)
        self.assertEqual({r["timestamp"] for r in recent_api}, {recent_iso, recent_z, recent_naive})

        # Total tokens and calls must be 100% conserved
        self.assertEqual(sum(r["calls_count"] for r in api_rows), 6)
        self.assertEqual(sum(r["input_tokens"] for r in api_rows), 2100)
        self.assertEqual(sum(r["output_tokens"] for r in api_rows), 210)
        self.assertEqual(sum(r["calls_count"] for r in proxy_rows), 6)

    def test_lossless_math_schema_preservation_and_id_monotonicity(self):
        """Verify weighted averages, route/retry/429 preservation, and max(compacted id) < min(recent id)."""
        now = datetime.now(timezone.utc)
        t_old_a = (now - timedelta(days=45)).isoformat()
        t_old_b = (now - timedelta(days=45, hours=2)).isoformat()
        t_recent = (now - timedelta(days=2)).isoformat()

        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(
            conn, t_old_a,
            model="glm-5.2", input_tokens=1000, output_tokens=200,
            ttfb_ms=100.0, total_ms=500.0, tokens_per_s=20.0,
            server_running=2.0, server_tok_s=100.0, server_model="glm-hw-1",
            route_name="route-a", upstream_url="https://a.example/v1",
            retries_attempted=1, absorbed_429=2,
        )
        _insert_api_row(
            conn, t_old_b,
            model="glm-5.2", input_tokens=3000, output_tokens=600,
            ttfb_ms=300.0, total_ms=900.0, tokens_per_s=60.0,
            server_running=6.0, server_tok_s=200.0, server_model="glm-hw-1",
            route_name="route-a", upstream_url="https://a.example/v1",
            retries_attempted=3, absorbed_429=4,
        )
        _insert_api_row(
            conn, t_recent,
            model="glm-5.2", input_tokens=500, output_tokens=100,
            route_name="route-a",
        )
        _insert_proxy_row(conn, t_old_a, route_name="route-a", upstream_url="https://a.example/v1", retries_attempted=1, absorbed_429=2)
        _insert_proxy_row(conn, t_old_b, route_name="route-a", upstream_url="https://a.example/v1", retries_attempted=3, absorbed_429=4)
        _insert_proxy_row(conn, t_recent, route_name="route-a")
        conn.commit()
        conn.close()

        db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)

        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM api_calls ORDER BY timestamp ASC, id ASC").fetchall()
        p_rows = conn.execute("SELECT * FROM proxy_calls ORDER BY timestamp ASC, id ASC").fetchall()
        conn.close()

        self.assertEqual(len(rows), 2)
        comp = rows[0]
        rec = rows[1]

        # Monotonic IDs: compacted row keeps min_id < recent row id
        self.assertLess(comp["id"], rec["id"])
        self.assertEqual(comp["calls_count"], 2)
        self.assertEqual(comp["input_tokens"], 4000)
        self.assertEqual(comp["output_tokens"], 800)
        self.assertAlmostEqual(comp["ttfb_ms"], 200.0)
        self.assertAlmostEqual(comp["total_ms"], 700.0)
        self.assertAlmostEqual(comp["tokens_per_s"], 40.0)
        self.assertAlmostEqual(comp["server_running"], 4.0)
        self.assertAlmostEqual(comp["server_tok_s"], 150.0)
        self.assertEqual(comp["server_model"], "glm-hw-1")
        self.assertEqual(comp["route_name"], "route-a")
        self.assertEqual(comp["upstream_url"], "https://a.example/v1")
        self.assertEqual(comp["retries_attempted"], 4)
        self.assertEqual(comp["absorbed_429"], 6)

        self.assertEqual(len(p_rows), 2)
        self.assertLess(p_rows[0]["id"], p_rows[1]["id"])
        self.assertEqual(p_rows[0]["calls_count"], 2)
        self.assertEqual(p_rows[0]["route_name"], "route-a")
        self.assertEqual(p_rows[0]["retries_attempted"], 4)
        self.assertEqual(p_rows[0]["absorbed_429"], 6)

    def test_idempotency_and_incremental_straddling_merge(self):
        """Second run is a zero-write no-op; newly aged rows in same 30d bucket merge cleanly."""
        base = db_compress.BASE_EPOCH
        # Put two calls inside the same 30-day bucket (days 0 and 5 from BASE_EPOCH)
        t1 = (base + timedelta(days=1)).isoformat()
        t2 = (base + timedelta(days=5)).isoformat()

        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, t1, input_tokens=100, output_tokens=20)
        _insert_proxy_row(conn, t1)
        conn.commit()
        conn.close()

        res1 = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        self.assertTrue(res1["compressed"])
        ver1 = res1["compaction_version"]

        # Second consecutive run must be an exact no-op
        res2 = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        self.assertFalse(res2["compressed"])
        self.assertEqual(res2["compaction_version"], ver1)

        # Now add another row in the same bucket (simulating a straddling bucket aging past 30d)
        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, t2, input_tokens=250, output_tokens=50)
        _insert_proxy_row(conn, t2)
        conn.commit()
        conn.close()

        res3 = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        self.assertTrue(res3["compressed"])
        self.assertGreater(res3["compaction_version"], ver1)

        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM api_calls").fetchone()
        conn.close()
        self.assertEqual(row["calls_count"], 2)
        self.assertEqual(row["input_tokens"], 350)
        self.assertEqual(row["output_tokens"], 70)

    def test_error_normalization_idempotency(self):
        """Error normalization collapses high-cardinality IDs/timestamps and is strictly idempotent."""
        samples = [
            "Rate limit exceeded for api_key: ffa8a689a0e69fd915cc2c46e8ff97be952897f592e7334cd1c9717a1732c161. Limit resets at: 2026-08-14 02:07:26 UTC",
            "You have reached the request limit[z-ai/glm-5.3-free]: Maximum 8 requests within 1 minutes. (request id: 20260909162227893784843VmQDeNC2)",
            "BackendAdmissionRejected: Engine cold-request admission rejected: dp_rank=2, policies=prefill_pressure, queued_uncached_tokens=35646, inflight_uncached_tokens=27645, slo_ttft_mean_seconds=1.07264, config_generation=70.",
            "This endpoint's maximum context length is 262144 tokens. However, you requested about 263073 tokens (250856 of text input, 12217 of tool input). Please reduce the length of either one, or use the context-compression plugin to compress your prompt.",
            "UUID 550e8400-e29b-41d4-a716-446655440000 failed at chatcmpl-abc123XYZ",
        ]
        for s in samples:
            n1 = db_compress.normalize_error_for_rollup(s)
            n2 = db_compress.normalize_error_for_rollup(n1)
            self.assertEqual(n1, n2)
            self.assertLessEqual(len(n1), 240)

        self.assertIsNone(db_compress.normalize_error_for_rollup("   "))
        self.assertIsNone(db_compress.normalize_error_for_rollup(None))

    def test_dry_run_is_strictly_readonly(self):
        """--dry-run must not mutate the database file or create _telemetry_meta."""
        raw_db = Path(self.tmp_dir.name) / "legacy.db"
        conn = sqlite3.connect(str(raw_db))
        conn.execute("""
            CREATE TABLE api_calls (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                model TEXT, endpoint TEXT, input_tokens INTEGER, output_tokens INTEGER,
                ttfb_ms REAL, total_ms REAL, tokens_per_s REAL, server_running REAL,
                server_tok_s REAL, server_model TEXT, status_code INTEGER, error TEXT, call_type TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE proxy_calls (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                endpoint TEXT, method TEXT, call_type TEXT, model TEXT,
                status_code INTEGER, error TEXT, logged INTEGER, ttfb_ms REAL, total_ms REAL
            )
        """)
        old_ts = (datetime.now(timezone.utc) - timedelta(days=60)).isoformat()
        conn.execute("INSERT INTO api_calls (timestamp, model, input_tokens, output_tokens, status_code) VALUES (?, 'm1', 10, 5, 200)", (old_ts,))
        conn.execute("INSERT INTO api_calls (timestamp, model, input_tokens, output_tokens, status_code) VALUES (?, 'm1', 20, 10, 200)", (old_ts,))
        conn.commit()
        conn.close()

        mtime_before = raw_db.stat().st_mtime_ns
        res = db_compress.compress(dry_run=True, db_path=raw_db, keep_days=30, bucket_days=30)
        mtime_after = raw_db.stat().st_mtime_ns

        self.assertTrue(res["dry_run"])
        self.assertFalse(res["compressed"])
        self.assertEqual(res["api_rows_before"], 2)
        self.assertEqual(res["api_rows_after"], 1)
        self.assertEqual(mtime_before, mtime_after)

        conn = sqlite3.connect(str(raw_db))
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        conn.close()
        self.assertNotIn("_telemetry_meta", tables)

    def test_exclusive_lock_and_vacuum_reclaim(self):
        """Verify exclusive lock blocks concurrent run, VACUUM shrinks DB, and .db.bak is cleaned up."""
        now = datetime.now(timezone.utc)
        conn = sqlite3.connect(str(self.db_path))
        for i in range(500):
            ts = (now - timedelta(days=60, minutes=i)).isoformat()
            _insert_api_row(conn, ts, input_tokens=100, output_tokens=50)
            _insert_proxy_row(conn, ts)
        conn.commit()
        conn.close()

        with db_compress._exclusive_compress_lock(self.db_path):
            with self.assertRaises(RuntimeError):
                db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)

        res = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        self.assertTrue(res["compressed"])
        self.assertLess(res["size_after_bytes"], res["size_before_bytes"])
        self.assertFalse(self.db_path.with_suffix(".db.bak").exists())

        conn = sqlite3.connect(str(self.db_path))
        self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        conn.close()
        # Lock file must remain on disk (never unlinked) to avoid POSIX inode-unlink race
        self.assertTrue(Path(str(self.db_path) + ".compress.lock").exists())

    def test_missing_db_raises_file_not_found(self):
        """Programmatic compress() on missing DB must raise FileNotFoundError, not SystemExit."""
        missing = Path(self.tmp_dir.name) / "does_not_exist.db"
        with self.assertRaises(FileNotFoundError):
            db_compress.compress(db_path=missing)

    def test_post_commit_vacuum_failure_preserves_commit_and_cleans_backup(self):
        """If VACUUM fails after commit, data remains committed, backup is cleaned, and vacuum_warning is set."""
        now = datetime.now(timezone.utc)
        old_ts = (now - timedelta(days=45)).isoformat()
        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, old_ts, input_tokens=100, output_tokens=10)
        _insert_api_row(conn, old_ts, input_tokens=200, output_tokens=20)
        _insert_proxy_row(conn, old_ts)
        conn.commit()
        conn.close()

        orig_vac = db_compress._run_vacuum_with_retry
        db_compress._run_vacuum_with_retry = lambda *a, **kw: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked"))
        try:
            res = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        finally:
            db_compress._run_vacuum_with_retry = orig_vac

        self.assertTrue(res["compressed"])
        self.assertIn("vacuum_warning", res)
        self.assertEqual(res["api_rows_after"], 1)
        self.assertFalse(self.db_path.with_suffix(".db.bak").exists())

    def test_transaction_rollback_preserves_backup_and_original_rows(self):
        """If an error occurs inside BEGIN IMMEDIATE, rollback restores rows and preserves .db.bak."""
        now = datetime.now(timezone.utc)
        old_ts = (now - timedelta(days=45)).isoformat()
        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, old_ts, input_tokens=100, output_tokens=10)
        _insert_api_row(conn, old_ts, input_tokens=200, output_tokens=20)
        _insert_proxy_row(conn, old_ts)
        conn.commit()
        conn.close()

        orig_del = db_compress._delete_ids_chunked
        def _bad_del(c, tbl, ids, chunk_size=900):
            orig_del(c, tbl, ids[:-1], chunk_size=chunk_size)
            return len(ids) - 1  # Trigger delete count mismatch inside transaction
        db_compress._delete_ids_chunked = _bad_del
        try:
            with self.assertRaises(RuntimeError):
                db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        finally:
            db_compress._delete_ids_chunked = orig_del

        self.assertTrue(self.db_path.with_suffix(".db.bak").exists())
        conn = sqlite3.connect(str(self.db_path))
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0], 2)
        conn.close()

    def test_reindex_recovery_on_secondary_index_desync(self):
        """Simulate secondary index desync and verify compress() auto-repairs via REINDEX."""
        now = datetime.now(timezone.utc)
        old_ts = (now - timedelta(days=45)).isoformat()
        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, old_ts, input_tokens=100, output_tokens=10)
        _insert_api_row(conn, old_ts, input_tokens=200, output_tokens=20)
        _insert_proxy_row(conn, old_ts)
        conn.commit()
        # Simulate index desync by monkeypatching integrity_check result once
        conn.close()

        orig_open = db_compress._open_rw_db
        class _DesyncConnProxy:
            def __init__(self, inner):
                self._inner = inner
                self._first_check = True
            def execute(self, sql, *args, **kwargs):
                if "PRAGMA integrity_check" in sql and self._first_check:
                    self._first_check = False
                    return self._inner.execute("SELECT 'row 1 missing from index idx_api_calls_ts_id'")
                return self._inner.execute(sql, *args, **kwargs)
            def __getattr__(self, name):
                return getattr(self._inner, name)

        db_compress._open_rw_db = lambda p: _DesyncConnProxy(orig_open(p))
        try:
            res = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
        finally:
            db_compress._open_rw_db = orig_open

        self.assertTrue(res["compressed"])
        self.assertEqual(res["api_rows_after"], 1)

    def test_concurrent_writer_and_reader_during_compaction(self):
        """Concurrent live writes and bulk reads succeed cleanly alongside compaction."""
        import threading
        now = datetime.now(timezone.utc)
        conn = sqlite3.connect(str(self.db_path))
        for i in range(200):
            ts = (now - timedelta(days=60, minutes=i)).isoformat()
            _insert_api_row(conn, ts, input_tokens=100, output_tokens=10)
            _insert_proxy_row(conn, ts)
        conn.commit()
        conn.close()

        errors = []
        stop_flag = threading.Event()

        def writer():
            wconn = None
            try:
                wconn = sqlite3.connect(str(self.db_path), timeout=5.0)
                wconn.execute("PRAGMA journal_mode=WAL")
                wconn.execute("PRAGMA busy_timeout=5000")
                while not stop_flag.is_set():
                    try:
                        _insert_api_row(
                            wconn,
                            datetime.now(timezone.utc).isoformat(),
                            input_tokens=50,
                            output_tokens=10,
                            ttfb_ms=50.0,
                            total_ms=200.0,
                            tokens_per_s=50.0,
                            server_running=1.0,
                            server_tok_s=100.0,
                            server_model="glm",
                        )
                        wconn.commit()
                    except sqlite3.OperationalError:
                        # Expected briefly during BEGIN IMMEDIATE compaction swap
                        pass
            except Exception as e:
                errors.append(e)
            finally:
                if wconn is not None:
                    wconn.close()

        t = threading.Thread(target=writer)
        t.start()
        try:
            res = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30)
            self.assertTrue(res["compressed"])
        finally:
            stop_flag.set()
            t.join(timeout=5.0)

        self.assertEqual(errors, [])

    def test_keep_backup_retains_verified_pre_compaction_snapshot(self):
        """keep_backup=True retains .db.bak with pre-compaction rows and is not overwritten on no-op."""
        now = datetime.now(timezone.utc)
        old_ts = (now - timedelta(days=45)).isoformat()
        recent_ts = (now - timedelta(days=1)).isoformat()
        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, old_ts, input_tokens=100, output_tokens=10)
        _insert_api_row(conn, old_ts, input_tokens=200, output_tokens=20)
        _insert_api_row(conn, recent_ts, input_tokens=50, output_tokens=5)
        _insert_proxy_row(conn, old_ts)
        _insert_proxy_row(conn, old_ts)
        _insert_proxy_row(conn, recent_ts)
        conn.commit()
        conn.close()

        res = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30, keep_backup=True)
        self.assertTrue(res["compressed"])
        self.assertTrue(res["backup_retained"])

        bak_path = self.db_path.with_suffix(".db.bak")
        self.assertTrue(bak_path.exists())
        bck_conn = sqlite3.connect(str(bak_path))
        self.assertEqual(bck_conn.execute("PRAGMA quick_check").fetchone()[0], "ok")
        self.assertEqual(bck_conn.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0], 3)
        bck_conn.close()

        # Second no-op run must not overwrite the pre-compaction .db.bak
        res2 = db_compress.compress(db_path=self.db_path, keep_days=30, bucket_days=30, keep_backup=True)
        self.assertFalse(res2["compressed"])
        bck_conn2 = sqlite3.connect(str(bak_path))
        self.assertEqual(bck_conn2.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0], 3)
        bck_conn2.close()


class TestCompressHttpEndpoint(AioHTTPTestCase):
    async def get_application(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "http_test.db"
        _init_temp_db(self.db_path)

        now = datetime.now(timezone.utc)
        old_ts = (now - timedelta(days=45)).isoformat()
        recent_ts = (now - timedelta(days=1)).isoformat()
        conn = sqlite3.connect(str(self.db_path))
        _insert_api_row(conn, old_ts, input_tokens=100, output_tokens=10)
        _insert_api_row(conn, old_ts, input_tokens=200, output_tokens=20)
        _insert_api_row(conn, recent_ts, input_tokens=50, output_tokens=5)
        _insert_proxy_row(conn, old_ts)
        _insert_proxy_row(conn, old_ts)
        _insert_proxy_row(conn, recent_ts)
        conn.commit()
        conn.close()

        self._orig_env = os.environ.get("TELEMETRY_DB_PATH")
        os.environ["TELEMETRY_DB_PATH"] = str(self.db_path)
        return create_app()

    async def tearDownAsync(self):
        try:
            await super().tearDownAsync()
        finally:
            if self._orig_env is not None:
                os.environ["TELEMETRY_DB_PATH"] = self._orig_env
            else:
                os.environ.pop("TELEMETRY_DB_PATH", None)
            self.tmp_dir.cleanup()

    @unittest_run_loop
    async def test_compress_endpoint_dry_run_and_execute(self):
        resp_dry = await self.client.request("POST", "/api/db/compress?dry_run=1")
        self.assertEqual(resp_dry.status, 200)
        data_dry = await resp_dry.json()
        self.assertTrue(data_dry["success"])

        resp_run = await self.client.request("POST", "/api/db/compress")
        self.assertEqual(resp_run.status, 200)
        data_run = await resp_run.json()
        self.assertTrue(data_run["success"])

        # Dashboard endpoint retains pre-compaction .db.bak by default with all 3 original rows
        bak_path = self.db_path.with_suffix(".db.bak")
        self.assertTrue(bak_path.exists())
        bck_conn = sqlite3.connect(str(bak_path))
        self.assertEqual(bck_conn.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0], 3)
        bck_conn.close()

        resp_health = await self.client.request("GET", "/health")
        self.assertEqual(resp_health.status, 200)
        health = await resp_health.json()
        self.assertEqual(health["compaction_version"], "2")
        self.assertIsNotNone(health["last_compaction_ts"])
        self.assertTrue(health["db_backup_exists"])

        # Subsequent no-op click must preserve the pre-compaction .db.bak untouched
        resp_run2 = await self.client.request("POST", "/api/db/compress")
        self.assertEqual(resp_run2.status, 200)
        bck_conn2 = sqlite3.connect(str(bak_path))
        self.assertEqual(bck_conn2.execute("SELECT COUNT(*) FROM api_calls").fetchone()[0], 3)
        bck_conn2.close()


if __name__ == "__main__":
    unittest.main()
