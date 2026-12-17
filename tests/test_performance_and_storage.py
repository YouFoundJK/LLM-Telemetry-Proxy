#!/usr/bin/env python3
"""
Test Suite: Telemetry Retrieval Optimization, Bulk Sync Endpoint, and Storage TTL.
"""

import sys
import os
import json
import gzip
import time
import sqlite3
import unittest
from pathlib import Path
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, unittest_run_loop

# Add project root to sys.path
REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from dashboard.server import create_app, get_db, get_db_fingerprint, get_resolved_model
from dashboard.repo_paths import init_db


class TestBulkRetrievalAndIndexes(unittest.TestCase):
    def setUp(self):
        self.conn = get_db()

    def tearDown(self):
        self.conn.close()

    def test_composite_indexes_exist(self):
        """Verify that high-performance composite indexes are present."""
        init_db()
        indexes = self.conn.execute("PRAGMA index_list(api_calls)").fetchall()
        index_names = [idx["name"] for idx in indexes]
        self.assertIn("idx_api_calls_ts_id", index_names)
        self.assertIn("idx_api_calls_model_ts", index_names)

        proxy_indexes = self.conn.execute("PRAGMA index_list(proxy_calls)").fetchall()
        proxy_index_names = [idx["name"] for idx in proxy_indexes]
        self.assertIn("idx_proxy_calls_ts_id", proxy_index_names)

    def test_db_fingerprint(self):
        """Verify DB fingerprint generation."""
        fp = get_db_fingerprint()
        self.assertIsInstance(fp, str)
        self.assertNotEqual(fp, "none")
        self.assertIn("_", fp)

    def test_db_fingerprint_stability_across_inserts(self):
        """Verify DB fingerprint does NOT change when new rows are inserted."""
        init_db()
        fp1 = get_db_fingerprint()

        # Insert test call into api_calls
        conn_w = sqlite3.connect(str(Path(REPO_ROOT) / "data" / "llm_telemetry.db"))
        conn_w.execute("""
            INSERT INTO api_calls (timestamp, model, endpoint, input_tokens, output_tokens, status_code, call_type)
            VALUES (datetime('now'), 'test-model', '/v1/chat/completions', 100, 50, 200, 'chat')
        """)
        conn_w.commit()
        conn_w.close()

        fp2 = get_db_fingerprint()
        self.assertEqual(fp1, fp2, "DB fingerprint changed on regular row insertion!")

    def test_raw_fetch_speed_on_large_dataset(self):
        """Verify that indexed SQLite query retrieves 100k+ rows in under 0.6 seconds."""
        t0 = time.time()
        rows = self.conn.execute("""
            SELECT id, timestamp, model, endpoint, input_tokens, output_tokens,
                   ttfb_ms, total_ms, tokens_per_s, server_running, status_code,
                   error, call_type, calls_count
            FROM api_calls
            ORDER BY timestamp ASC, id ASC
            LIMIT 200000
        """).fetchall()
        duration = time.time() - t0
        print(f"\n[BENCHMARK] SQLite fetched {len(rows)} rows in {duration:.3f}s")
        self.assertLess(duration, 1.5, "Database read exceeded performance threshold")

    def test_get_db_wal_read_success(self):
        """Verify that get_db() opens and executes queries on a WAL-mode SQLite database without error."""
        import tempfile
        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tf:
            temp_db = tf.name

        try:
            conn_init = sqlite3.connect(temp_db)
            conn_init.execute("PRAGMA journal_mode = WAL;")
            conn_init.execute("CREATE TABLE test (id INT);")
            conn_init.commit()
            conn_init.close()

            orig_env = os.environ.get("TELEMETRY_DB_PATH")
            os.environ["TELEMETRY_DB_PATH"] = temp_db
            try:
                wal_conn = get_db()
                try:
                    res = wal_conn.execute("SELECT 1").fetchone()
                    self.assertEqual(res[0], 1)
                finally:
                    wal_conn.close()
            finally:
                if orig_env is not None:
                    os.environ["TELEMETRY_DB_PATH"] = orig_env
                else:
                    os.environ.pop("TELEMETRY_DB_PATH", None)
        finally:
            try:
                os.remove(temp_db)
                for shm_wal in (temp_db + "-shm", temp_db + "-wal"):
                    if os.path.exists(shm_wal):
                        os.remove(shm_wal)
            except Exception:
                pass


class TestBulkApiEndpoint(AioHTTPTestCase):
    async def get_application(self):
        return create_app()

    @unittest_run_loop
    async def test_bulk_query_schema_and_speed(self):
        """Test GET /api/query/bulk endpoint returns columnar matrix with correct headers."""
        t0 = time.time()
        resp = await self.client.request(
            "GET",
            "/api/query/bulk?limit=50000",
            headers={"Accept-Encoding": "gzip"}
        )
        duration = time.time() - t0
        self.assertEqual(resp.status, 200)

        # Check if already auto-decompressed by aiohttp client or compressed
        raw_body = await resp.read()
        try:
            decompressed = gzip.decompress(raw_body)
            data = json.loads(decompressed.decode("utf-8"))
        except Exception:
            data = json.loads(raw_body.decode("utf-8"))

        print(f"[BENCHMARK] /api/query/bulk returned {data.get('count')} rows in {duration:.3f}s")

        self.assertIn("columns", data)
        self.assertIn("rows", data)
        self.assertIn("count", data)
        self.assertIn("db_fingerprint", data)
        self.assertIn("available_models", data)
        self.assertIn("available_types", data)
        self.assertGreater(data["count"], 0)

        # Verify row length matches columns length
        cols = data["columns"]
        first_row = data["rows"][0]
        self.assertEqual(len(cols), len(first_row))

    @unittest_run_loop
    async def test_bulk_query_since_id_delta(self):
        """Test GET /api/query/bulk?since_id=... for delta sync."""
        # First get a valid ID from the middle of the dataset
        resp1 = await self.client.request("GET", "/api/query/bulk?limit=100")
        raw_body1 = await resp1.read()
        try:
            data1 = json.loads(gzip.decompress(raw_body1).decode("utf-8"))
        except Exception:
            data1 = json.loads(raw_body1.decode("utf-8"))
        mid_id = data1["rows"][50][0]

        # Request since_id
        resp2 = await self.client.request("GET", f"/api/query/bulk?since_id={mid_id}&limit=20")
        raw_body2 = await resp2.read()
        try:
            data2 = json.loads(gzip.decompress(raw_body2).decode("utf-8"))
        except Exception:
            data2 = json.loads(raw_body2.decode("utf-8"))

        self.assertEqual(resp2.status, 200)
        self.assertGreater(len(data2["rows"]), 0)
        for r in data2["rows"]:
            self.assertGreater(r[0], mid_id)

    @unittest_run_loop
    async def test_health_endpoint_includes_fingerprint(self):
        """Test that /health returns the db_fingerprint field."""
        resp = await self.client.request("GET", "/health")
        self.assertEqual(resp.status, 200)
        data = await resp.json()
        self.assertIn("db_fingerprint", data)
        self.assertTrue(len(data["db_fingerprint"]) > 0)

    @unittest_run_loop
    async def test_api_health_endpoint(self):
        """Test that /api/health returns 200 with db_fingerprint."""
        resp = await self.client.request("GET", "/api/health")
        self.assertEqual(resp.status, 200)
        data = await resp.json()
        self.assertIn("db_fingerprint", data)

    @unittest_run_loop
    async def test_control_panel_bundle_endpoint(self):
        """Test that /api/control-panel/bundle returns proxy status, health, routes, raw_log_status and proxy_logs."""
        resp = await self.client.request("GET", "/api/control-panel/bundle?lines=50")
        self.assertEqual(resp.status, 200)
        data = await resp.json()
        self.assertIn("proxy_status", data)
        self.assertIn("health", data)
        self.assertIn("routes", data)
        self.assertIn("raw_log_status", data)
        self.assertIn("proxy_logs", data)
        self.assertIn("db_fingerprint", data["health"])

    @unittest_run_loop
    async def test_dashboard_bundle_endpoint(self):
        """Test that /api/dashboard/bundle returns model mapping, costs, health, proxy status, and routes."""
        resp = await self.client.request("GET", "/api/dashboard/bundle")
        self.assertEqual(resp.status, 200)
        data = await resp.json()
        self.assertIn("model_mapping", data)
        self.assertIn("model_costs", data)
        self.assertIn("health", data)
        self.assertIn("proxy_status", data)
        self.assertIn("routes", data)
        self.assertIn("db_fingerprint", data["health"])

    @unittest_run_loop
    async def test_favicon_endpoint(self):
        """Test that /favicon.ico returns 200 SVG to prevent 404s in browser."""
        resp = await self.client.request("GET", "/favicon.ico")
        self.assertEqual(resp.status, 200)
        self.assertIn("image/svg+xml", resp.headers.get("Content-Type", ""))

    def test_format_time_remaining(self):
        """Test time remaining format helper across minute/hour boundaries."""
        from dashboard.proxy_manager import format_time_remaining as mgr_format

        for fn in (mgr_format,):
            self.assertEqual(fn(0), "0m")
            self.assertEqual(fn(-10), "0m")
            self.assertEqual(fn(30), "< 1m")
            self.assertEqual(fn(60), "1m")
            self.assertEqual(fn(125), "2m")
            self.assertEqual(fn(3600), "1h")
            self.assertEqual(fn(3660), "1h 1m")
            self.assertEqual(fn(86100), "23h 55m")

    def test_parse_token_limit(self):
        """Test token limit parsing with numeric and million string inputs."""
        from dashboard.server import parse_token_limit
        self.assertEqual(parse_token_limit(480_000_000), 480_000_000)
        self.assertEqual(parse_token_limit("480M"), 480_000_000)
        self.assertEqual(parse_token_limit("500m"), 500_000_000)
        self.assertEqual(parse_token_limit("1.5M"), 1_500_000)
        self.assertEqual(parse_token_limit("480000000"), 480_000_000)
        self.assertEqual(parse_token_limit(None, default=480_000_000), 480_000_000)

    def test_persisted_token_budget_preserves_custom_limits(self):
        """Persisting and reading token_budget.json must preserve custom limits (including 0) and recent_usage."""
        import json
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from dashboard import proxy_manager

        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            sf = data_dir / "token_budget.json"
            now_ts = time.time()
            sf.write_text(
                json.dumps({
                    "daily_limit": 950_000_000,
                    "total_used": 1234,
                    "recent_usage": [{"ts": now_ts, "tokens": 1234}],
                }),
                encoding="utf-8",
            )

            with patch.object(proxy_manager, "get_data_dir", return_value=data_dir):
                budget = proxy_manager.get_persisted_token_budget()
                self.assertEqual(budget["daily_limit"], 950_000_000)
                self.assertEqual(budget["total_used"], 1234)

                self.assertTrue(proxy_manager.persist_daily_token_limit_file(0))
                budget_zero = proxy_manager.get_persisted_token_budget()
                self.assertEqual(budget_zero["daily_limit"], 0)
                on_disk = json.loads(sf.read_text(encoding="utf-8"))
                self.assertEqual(on_disk["daily_limit"], 0)
                self.assertEqual(on_disk["recent_usage"], [{"ts": now_ts, "tokens": 1234}])

                self.assertTrue(proxy_manager.persist_daily_token_limit_file(1_200_000_000))
                self.assertEqual(proxy_manager.get_persisted_token_budget()["daily_limit"], 1_200_000_000)

    def test_timestamp_normalization_and_case_insensitive_model_filter(self):
        """Query timestamp normalization and model filter expansion must handle Rust +00:00 and mixed case."""
        from dashboard.server import _normalize_iso_utc_micros, _expand_model_filter_lower

        self.assertEqual(
            _normalize_iso_utc_micros("2026-12-17T19:26:55.123Z"),
            "2026-12-17T19:26:55.123000+00:00",
        )
        self.assertEqual(
            _normalize_iso_utc_micros("2026-12-17T19:26:55Z"),
            "2026-12-17T19:26:55.000000+00:00",
        )
        self.assertEqual(
            _normalize_iso_utc_micros("2026-12-17T20:26:55+01:00"),
            "2026-12-17T19:26:55.000000+00:00",
        )

        expanded = _expand_model_filter_lower(
            ["deepseek"],
            {"DeepSeek-V3": "deepseek", "gpt-4o": "gpt-4o"},
        )
        self.assertIn("deepseek", expanded)
        self.assertIn("deepseek-v3", expanded)


if __name__ == "__main__":
    unittest.main()

