import asyncio
import json
import sqlite3
import tempfile
from pathlib import Path

from aiohttp.test_utils import make_mocked_request

from dashboard import server


def _seed_db(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE api_calls (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp         TEXT    NOT NULL,
            model             TEXT,
            endpoint          TEXT,
            input_tokens      INTEGER,
            output_tokens     INTEGER,
            ttfb_ms           REAL,
            total_ms          REAL,
            tokens_per_s      REAL,
            server_running    REAL,
            server_tok_s      REAL,
            server_model      TEXT,
            status_code       INTEGER,
            error             TEXT,
            call_type         TEXT DEFAULT 'chat',
            calls_count       INTEGER DEFAULT 1,
            route_name        TEXT,
            upstream_url      TEXT,
            retries_attempted INTEGER DEFAULT 0,
            absorbed_429      INTEGER DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE proxy_calls (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp         TEXT    NOT NULL,
            endpoint          TEXT,
            method            TEXT,
            call_type         TEXT,
            model             TEXT,
            status_code       INTEGER,
            error             TEXT,
            logged            INTEGER DEFAULT 0,
            ttfb_ms           REAL,
            total_ms          REAL,
            calls_count       INTEGER DEFAULT 1,
            route_name        TEXT,
            upstream_url      TEXT,
            retries_attempted INTEGER DEFAULT 0,
            absorbed_429      INTEGER DEFAULT 0
        )
        """
    )
    conn.execute(
        "CREATE TABLE _telemetry_meta (key TEXT PRIMARY KEY, value TEXT)"
    )
    conn.execute("INSERT INTO _telemetry_meta VALUES ('db_instance_id', 'testinst')")
    conn.execute("INSERT INTO _telemetry_meta VALUES ('compaction_version', '1')")

    rows = [
        ("2026-12-26T10:00:00.000000+00:00", "model-a", "/v1/chat/completions", 10, 20, 10.0, 50.0, 40.0, 1.0, 200, None, "chat", 1, "RouteA", "https://a.example/v1"),
        ("2026-12-26T10:01:00.000000+00:00", "model-a", "/v1/chat/completions", 10, 0, 12.0, 40.0, 0.0, 1.0, 500, "boom", "chat", 1, "RouteA", "https://a.example/v1"),
        ("2026-12-26T10:02:00.000000+00:00", "model-b", "/v1/chat/completions", 15, 30, 11.0, 60.0, 50.0, 2.0, 200, None, "chat", 1, "RouteB", "https://b.example/v1"),
        ("2026-12-26T10:03:00.000000+00:00", "model-c", "/v1/chat/completions", 20, 40, 13.0, 70.0, 60.0, 1.0, 200, None, "chat", 1, "RouteC", "https://c.example/v1"),
    ]
    conn.executemany(
        """
        INSERT INTO api_calls (
            timestamp, model, endpoint, input_tokens, output_tokens,
            ttfb_ms, total_ms, tokens_per_s, server_running, status_code,
            error, call_type, calls_count, route_name, upstream_url
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.executemany(
        """
        INSERT INTO proxy_calls (
            timestamp, endpoint, method, call_type, model, status_code,
            error, logged, ttfb_ms, total_ms, calls_count, route_name, upstream_url
        ) VALUES (?, ?, 'POST', ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)
        """,
        [(r[0], r[2], r[11], r[1], r[9], r[10], r[5], r[6], r[12], r[13], r[14]) for r in rows],
    )
    conn.commit()
    conn.close()


def _reset_cache() -> None:
    server._metadata_cache["models"] = None
    server._metadata_cache["types"] = None
    server._metadata_cache["routes"] = None
    server._metadata_cache["last_fetched"] = 0.0


def test_query_and_bulk_route_filtering(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "telemetry.db"
        _seed_db(db_path)
        monkeypatch.setattr(server, "get_db_path", lambda: db_path)
        monkeypatch.setattr(server, "load_model_mapping", lambda: {})
        _reset_cache()

        async def _run():
            # Unfiltered /api/query returns all rows and available_routes
            req_all = make_mocked_request("GET", "/api/query")
            resp_all = await server.handle_query(req_all)
            data_all = json.loads(resp_all.text)
            assert len(data_all["calls"]) == 4
            assert data_all["available_routes"] == ["RouteA", "RouteB", "RouteC"]

            # Filtered /api/query for RouteA includes both success and error
            req_a = make_mocked_request("GET", "/api/query?route=RouteA")
            resp_a = await server.handle_query(req_a)
            data_a = json.loads(resp_a.text)
            assert len(data_a["calls"]) == 2
            assert {c["route_name"] for c in data_a["calls"]} == {"RouteA"}
            assert {c["status_code"] for c in data_a["calls"]} == {200, 500}

            # Filtered /api/query for multiple routes
            req_bc = make_mocked_request("GET", "/api/query?route=RouteB&route=RouteC")
            resp_bc = await server.handle_query(req_bc)
            data_bc = json.loads(resp_bc.text)
            assert len(data_bc["calls"]) == 2
            assert {c["route_name"] for c in data_bc["calls"]} == {"RouteB", "RouteC"}

            # Unfiltered /api/query/bulk returns available_routes
            _reset_cache()
            req_bulk_all = make_mocked_request("GET", "/api/query/bulk")
            resp_bulk_all = await server.handle_query_bulk(req_bulk_all)
            data_bulk_all = json.loads(resp_bulk_all.body.decode("utf-8"))
            assert data_bulk_all["count"] == 4
            assert data_bulk_all["available_routes"] == ["RouteA", "RouteB", "RouteC"]

            # Filtered /api/query/bulk for RouteB returns only the successful RouteB call
            req_bulk_b = make_mocked_request("GET", "/api/query/bulk?route=RouteB")
            resp_bulk_b = await server.handle_query_bulk(req_bulk_b)
            data_bulk_b = json.loads(resp_bulk_b.body.decode("utf-8"))
            assert data_bulk_b["count"] == 1
            route_idx = data_bulk_b["columns"].index("route_name")
            status_idx = data_bulk_b["columns"].index("status_code")
            assert data_bulk_b["rows"][0][route_idx] == "RouteB"
            assert data_bulk_b["rows"][0][status_idx] == 200

            # Empty ?route= param ignored; non-existent route returns 0 rows
            req_empty = make_mocked_request("GET", "/api/query?route=")
            data_empty = json.loads((await server.handle_query(req_empty)).text)
            assert len(data_empty["calls"]) == 4

            req_none = make_mocked_request("GET", "/api/query?route=DoesNotExist")
            data_none = json.loads((await server.handle_query(req_none)).text)
            assert len(data_none["calls"]) == 0

            # group_by=model respects route filter
            req_grp = make_mocked_request("GET", "/api/query?route=RouteA&group_by=model")
            data_grp = json.loads((await server.handle_query(req_grp)).text)
            assert len(data_grp["groups"]) == 1
            assert data_grp["groups"][0]["model"] == "model-a"
            assert data_grp["groups"][0]["calls"] == 2

            # _metadata_cache refreshes when models is populated but routes is None
            server._metadata_cache["models"] = ["stale"]
            server._metadata_cache["routes"] = None
            server._metadata_cache["last_fetched"] = 9999999999.0
            req_cache = make_mocked_request("GET", "/api/query")
            data_cache = json.loads((await server.handle_query(req_cache)).text)
            assert data_cache["available_routes"] == ["RouteA", "RouteB", "RouteC"]

        asyncio.run(_run())


def test_legacy_and_mismatched_route_schemas(monkeypatch):
    # 1. Legacy DB where api_calls lacks route_name
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "legacy.db"
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "CREATE TABLE api_calls (id INTEGER PRIMARY KEY, timestamp TEXT, model TEXT, endpoint TEXT, input_tokens INTEGER, output_tokens INTEGER, ttfb_ms REAL, total_ms REAL, tokens_per_s REAL, server_running REAL, status_code INTEGER, error TEXT, call_type TEXT DEFAULT 'chat', calls_count INTEGER DEFAULT 1)"
        )
        conn.execute(
            "INSERT INTO api_calls (timestamp, model, endpoint, input_tokens, output_tokens, ttfb_ms, total_ms, tokens_per_s, server_running, status_code) VALUES ('2026-12-26T10:00:00.000000+00:00', 'm1', '/v1/chat/completions', 1, 2, 3.0, 4.0, 5.0, 1.0, 200)"
        )
        conn.commit()
        conn.close()

        monkeypatch.setattr(server, "get_db_path", lambda: db_path)
        monkeypatch.setattr(server, "load_model_mapping", lambda: {})
        _reset_cache()

        async def _run_legacy():
            req = make_mocked_request("GET", "/api/query?route=RouteA")
            data = json.loads((await server.handle_query(req)).text)
            assert data["calls"] == []
            assert data["available_routes"] == []

            req_bulk = make_mocked_request("GET", "/api/query/bulk?route=RouteA")
            data_bulk = json.loads((await server.handle_query_bulk(req_bulk)).body.decode("utf-8"))
            assert data_bulk["count"] == 0
            assert data_bulk["available_routes"] == []

        asyncio.run(_run_legacy())

    # 2. Mismatched schema: api_calls has route_name, proxy_calls does not
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "mismatched.db"
        _seed_db(db_path)
        conn = sqlite3.connect(str(db_path))
        conn.execute("DROP TABLE proxy_calls")
        conn.execute(
            "CREATE TABLE proxy_calls (id INTEGER PRIMARY KEY, timestamp TEXT, endpoint TEXT, method TEXT, call_type TEXT, model TEXT, status_code INTEGER, error TEXT, logged INTEGER DEFAULT 0, ttfb_ms REAL, total_ms REAL, calls_count INTEGER DEFAULT 1)"
        )
        conn.execute(
            "INSERT INTO proxy_calls (timestamp, endpoint, method, call_type, model, status_code, logged, ttfb_ms, total_ms, calls_count) VALUES ('2026-12-26T10:00:00.000000+00:00', '/v1/chat/completions', 'POST', 'chat', 'model-a', 200, 1, 10.0, 50.0, 1)"
        )
        conn.commit()
        conn.close()

        monkeypatch.setattr(server, "get_db_path", lambda: db_path)
        monkeypatch.setattr(server, "load_model_mapping", lambda: {})
        _reset_cache()

        async def _run_mismatched():
            req = make_mocked_request("GET", "/api/query?route=RouteA")
            data = json.loads((await server.handle_query(req)).text)
            assert len(data["calls"]) == 2
            assert data["proxy_stats"] is not None
            assert (data["proxy_stats"]["total_calls"] or 0) == 0

        asyncio.run(_run_mismatched())
