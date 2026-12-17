"""Tests for /api/server-status endpoint lifecycle metadata partitioning."""

from unittest.mock import patch
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase

import dashboard.server as server


class _FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeSession:
    def __init__(self, payload, status=200):
        self._payload = payload
        self._status = status

    def get(self, url, timeout=None):
        return _FakeResponse(self._payload, status=self._status)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class TestServerStatusApi(AioHTTPTestCase):
    async def get_application(self):
        app = web.Application()
        app.router.add_get("/api/server-status", server.handle_server_status)
        return app

    async def test_partitions_online_down_and_archived_models(self):
        fake_upstream_payload = [
            "invalid-non-dict-entry",
            {
                "status": "online",
                "model_name": "Gemma4",
                "first_seen": "2026-06-01T00:00:00Z",
                "last_seen": "2026-12-17T16:21:38Z",
                "latest": {
                    "num_requests_running": 3,
                    "generation_tokens_rate": 42.5,
                    "kv_cache_usage_perc": 0.25,
                    "num_requests_waiting": 1,
                },
            },
            {
                "status": "down",
                "model_name": "Qwen3.8-27b",
                "last_seen": "2026-12-15T19:24:38Z",
            },
            {
                "status": "archived",
                "model_name": "Kimi-k3",
                "last_seen": "2026-11-04T11:17:38Z",
            },
        ]

        with patch("dashboard.server.aiohttp.ClientSession", return_value=_FakeSession(fake_upstream_payload)):
            resp = await self.client.get("/api/server-status")
            self.assertEqual(resp.status, 200)
            body = await resp.json()

        self.assertEqual(len(body["models"]), 1)
        self.assertEqual(body["models"][0]["name"], "Gemma4")
        self.assertEqual(body["models"][0]["running"], 3)
        self.assertEqual(body["models"][0]["tokens_per_s"], 42.5)

        self.assertEqual(
            body["down_models"],
            [{"name": "Qwen3.8-27b", "status": "down", "last_seen": "2026-12-15T19:24:38Z"}],
        )
        self.assertEqual(body["archived_models"], ["Kimi-k3"])
        self.assertIn("fetched_at", body)

    async def test_handles_null_latest_and_non_list_payload(self):
        null_latest_payload = [
            {
                "status": "online",
                "model_name": "NullLatestModel",
                "latest": {
                    "num_requests_running": None,
                    "generation_tokens_rate": None,
                    "kv_cache_usage_perc": None,
                    "num_requests_waiting": None,
                },
            },
            {
                "status": "online",
                "model_name": "   ",
            },
        ]
        with patch("dashboard.server.aiohttp.ClientSession", return_value=_FakeSession(null_latest_payload)):
            resp = await self.client.get("/api/server-status")
            self.assertEqual(resp.status, 200)
            body = await resp.json()
        self.assertEqual(len(body["models"]), 1)
        self.assertEqual(body["models"][0]["name"], "NullLatestModel")
        self.assertEqual(body["models"][0]["running"], 0)
        self.assertEqual(body["models"][0]["tokens_per_s"], 0.0)
        self.assertEqual(body["models"][0]["kv_cache"], 0)
        self.assertEqual(body["models"][0]["waiting"], 0)

        with patch("dashboard.server.aiohttp.ClientSession", return_value=_FakeSession({"error": "bad upstream"})):
            resp = await self.client.get("/api/server-status")
            self.assertEqual(resp.status, 502)

        with patch("dashboard.server.aiohttp.ClientSession", return_value=_FakeSession([], status=500)):
            resp = await self.client.get("/api/server-status")
            self.assertEqual(resp.status, 502)
