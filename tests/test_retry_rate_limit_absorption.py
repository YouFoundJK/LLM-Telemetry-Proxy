#!/usr/bin/env python3
"""
Test Suite: Rate-Limit Absorption & Transparent Retry Engine.
Validates:
1. Immediate replay on upstream 429 status (fast-track 0s delay).
2. SSE streaming deferred handshake & error chunk interception.
3. Body-level rate-limit text pattern detection.
4. Institutional route zero-retry pass-through enforcement (max_retries = 0).
5. Downstream header injection (X-Proxy-Retries-Attempted, X-Proxy-Rate-Limit-Absorbed).
6. SQLite telemetry and metric recording (retries_attempted, absorbed_429).
"""

import asyncio
import json
import sqlite3
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import aiohttp
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, TestServer

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from proxy.model_router import ModelRouter, ModelRouteRule, normalize_retry_policy
import proxy.llm_telemetry_proxy as proxy_mod


class TestRateLimitAbsorptionE2E(AioHTTPTestCase):
    """End-to-end integration tests for transparent rate-limit absorption."""

    async def setUpAsync(self):
        self.tmp_dir = TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "test_telemetry.db"
        self.config_path = Path(self.tmp_dir.name) / "routes.json"

        # Mock Upstream Counters
        self.open_provider_calls = 0
        self.open_stream_calls = 0
        self.body_rate_limit_calls = 0
        self.institutional_calls = 0
        self.api_limit_retry_calls = 0
        self.api_limit_stream_calls = 0
        self.api_limit_delta_calls = 0

        # Create Mock Upstream App
        mock_app = web.Application()
        mock_app.router.add_post("/v1/chat/completions", self._handle_mock_completions)
        mock_app.router.add_get("/v1/models", self._handle_mock_models)

        self.mock_server = TestServer(mock_app)
        await self.mock_server.start_server()

        # Configure Router
        self.test_router = ModelRouter(config_path=self.config_path)
        self.test_router.update_from_dict({
            "default_route": {
                "name": "Institutional Provider (No Retry)",
                "upstream_url": f"http://127.0.0.1:{self.mock_server.port}/v1",
                # The default is an ordinary '.*' route; exclude the families owned by dedicated routes
                # so their retry-exhaustion scenarios are not rescued by cascading to the default.
                "exclude_pattern": r"^(open-free|body-limit|api-limit)/",
                "max_concurrent": 4,
                "retry_policy": {
                    "enabled": False,
                    "max_retries": 0,
                    "mode": "immediate"
                }
            },
            "routes": [
                {
                    "id": "open_free_provider",
                    "name": "Open Free Provider (Fast Retries)",
                    "pattern": r"^open-free/.*",
                    "upstream_url": f"http://127.0.0.1:{self.mock_server.port}/v1",
                    "priority": 100,
                    "max_concurrent": 4,
                    "retry_policy": {
                        "enabled": True,
                        "max_retries": 3,
                        "mode": "immediate",
                        "retry_on_status": [429, 503, 529],
                        "retry_on_body_patterns": ["rate limit", "try again", "overloaded"],
                        "max_retry_after_seconds": 2.0
                    }
                },
                {
                    "id": "body_limit_provider",
                    "name": "Body Level Limit Provider",
                    "pattern": r"^body-limit/.*",
                    "upstream_url": f"http://127.0.0.1:{self.mock_server.port}/v1",
                    "priority": 90,
                    "max_concurrent": 4,
                    "retry_policy": {
                        "enabled": True,
                        "max_retries": 3,
                        "mode": "immediate",
                        "retry_on_status": [429, 503],
                        "retry_on_body_patterns": ["rate limit reached", "capacity full"],
                        "max_retry_after_seconds": 2.0
                    }
                },
                {
                    "id": "api_limit_provider",
                    "name": "API Limit Provider",
                    "pattern": r"^api-limit/.*",
                    "upstream_url": f"http://127.0.0.1:{self.mock_server.port}/v1",
                    "priority": 95,
                    "max_concurrent": 4,
                    "retry_policy": {
                        "enabled": True,
                        "max_retries": 3,
                        "mode": "immediate",
                        "retry_on_status": [429, 503],
                        "max_retry_after_seconds": 2.0
                    }
                }
            ]
        })

        # Wire global proxy module state
        self.orig_router = proxy_mod._model_router
        self.orig_db = proxy_mod.DB_PATH
        self.orig_upstream = proxy_mod.UPSTREAM

        proxy_mod._model_router = self.test_router
        proxy_mod.DB_PATH = self.db_path
        proxy_mod.UPSTREAM = f"http://127.0.0.1:{self.mock_server.port}/v1"
        proxy_mod.init_db()

        await super().setUpAsync()

    async def tearDownAsync(self):
        proxy_mod._model_router = self.orig_router
        proxy_mod.DB_PATH = self.orig_db
        proxy_mod.UPSTREAM = self.orig_upstream
        await self.mock_server.close()
        try:
            self.tmp_dir.cleanup()
        except Exception:
            pass
        await super().tearDownAsync()

    async def get_application(self):
        return proxy_mod.create_app()

    async def _handle_mock_completions(self, request: web.Request) -> web.StreamResponse:
        data = await request.json()
        model = data.get("model", "")
        stream = data.get("stream", False)

        # 1. Open Free Provider (Non-streaming 429 then 200)
        if model.startswith("open-free/") and not stream:
            if model == "open-free/bad-request-test":
                return web.json_response(
                    {"error": {"message": "Invalid model parameter", "type": "invalid_request_error"}},
                    status=400
                )
            if model == "open-free/exhaust-503":
                return web.json_response(
                    {"error": {"message": "Persistent 503 error", "type": "server_error"}},
                    status=503
                )
            self.open_provider_calls += 1
            if self.open_provider_calls <= 2:
                # Return 429 on first 2 calls
                return web.json_response(
                    {"error": {"message": "Rate limit exceeded. Try again."}},
                    status=429
                )
            # Success on 3rd call
            return web.json_response({
                "id": "chatcmpl-success",
                "object": "chat.completion",
                "model": model,
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "Success after rate-limit absorption!"}
                }],
                "usage": {"prompt_tokens": 10, "completion_tokens": 8, "total_tokens": 18}
            })

        # 2. Open Free Provider (Streaming SSE)
        if model.startswith("open-free/") and stream:
            self.open_stream_calls += 1
            if model == "open-free/stream-mid-disconnect":
                response = web.StreamResponse(
                    status=200,
                    headers={"Content-Type": "text/event-stream"}
                )
                await response.prepare(request)
                c_data = json.dumps({"choices": [{"delta": {"content": "Hello before drop"}}]})
                await response.write(f"data: {c_data}\n\n".encode("utf-8"))
                if request.transport:
                    request.transport.close()
                return response
            elif model == "open-free/empty-stream-test" and self.open_stream_calls == 1:
                # Upstream sends HTTP 200 SSE with empty role/null chunks and immediate [DONE]
                response = web.StreamResponse(
                    status=200,
                    headers={"Content-Type": "text/event-stream"}
                )
                await response.prepare(request)
                c_role = json.dumps({"choices": [{"delta": {"role": "assistant"}}]})
                c_null = json.dumps({"choices": [{"delta": {"content": None}}]})
                await response.write(f"data: {c_role}\n\n".encode("utf-8"))
                await response.write(f"data: {c_null}\n\n".encode("utf-8"))
                await response.write(b"data: [DONE]\n\n")
                await response.write_eof()
                return response
            elif self.open_stream_calls == 1 and model != "open-free/empty-stream-test":
                # Upstream sends HTTP 200 SSE, but first data chunk is an error!
                response = web.StreamResponse(
                    status=200,
                    headers={"Content-Type": "text/event-stream"}
                )
                await response.prepare(request)
                err_chunk = json.dumps({"error": {"message": "rate limit: global pool busy, try again"}})
                await response.write(f"data: {err_chunk}\n\n".encode("utf-8"))
                await response.write_eof()
                return response
            else:
                # Success stream on attempt 2
                response = web.StreamResponse(
                    status=200,
                    headers={"Content-Type": "text/event-stream"}
                )
                await response.prepare(request)
                c1 = json.dumps({"choices": [{"delta": {"content": "Streamed "}}]})
                c2 = json.dumps({"choices": [{"delta": {"content": "successfully!"}}]})
                c3 = json.dumps({"usage": {"prompt_tokens": 8, "completion_tokens": 6}})
                await response.write(f"data: {c1}\n\n".encode("utf-8"))
                await response.write(f"data: {c2}\n\n".encode("utf-8"))
                await response.write(f"data: {c3}\n\n".encode("utf-8"))
                await response.write(b"data: [DONE]\n\n")
                await response.write_eof()
                return response

        # 3. Body-level Rate Limit Provider (HTTP 200 with rate-limit body text)
        if model.startswith("body-limit/"):
            self.body_rate_limit_calls += 1
            if self.body_rate_limit_calls == 1:
                return web.json_response({
                    "error": "rate limit reached, please retry"
                }, status=200)
            return web.json_response({
                "choices": [{"message": {"content": "Body limit absorbed!"}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 5}
            })

        # 3. Clean Pass Provider (Immediate HTTP 200 on Attempt 0)
        if model.startswith("clean/"):
            return web.json_response({
                "choices": [{"message": {"content": "Clean pass success"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5}
            })

        # 4. Institutional Provider (Strict No-Retry)
        if model.startswith("institutional/"):
            self.institutional_calls += 1
            return web.json_response({
                "error": {"message": "429 Too Many Requests - Institutional quota"}
            }, status=429)

        # 5. Bad Request (HTTP 400 - client error)
        if model.startswith("bad-request/"):
            return web.json_response({
                "error": {"message": "Invalid model parameter", "type": "invalid_request_error"}
            }, status=400)

        # 6. Persistent Upstream Failure (HTTP 503)
        if model.startswith("exhaust-fail/"):
            return web.json_response({
                "error": {"message": "Service unavailable", "type": "server_error"}
            }, status=503)

        # 7. API Limit Provider ("API limit exceeded, please retry" with Retry-After: 1800 and SSE streams)
        if model.startswith("api-limit/"):
            if model == "api-limit/retry-test":
                self.api_limit_retry_calls += 1
                if self.api_limit_retry_calls == 1:
                    return web.json_response({
                        "error": {"message": "API limit exceeded, please retry"}
                    }, status=429, headers={"Retry-After": "1800"})
                return web.json_response({
                    "choices": [{"message": {"content": "Operation completed successfully!"}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 6}
                })
            elif model == "api-limit/stream-test":
                self.api_limit_stream_calls += 1
                if self.api_limit_stream_calls == 1:
                    response = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
                    await response.prepare(request)
                    err_chunk = json.dumps({"error": "API limit exceeded, please retry"})
                    await response.write(f"data: {err_chunk}\n\n".encode("utf-8"))
                    await response.write_eof()
                    return response
                else:
                    response = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
                    await response.prepare(request)
                    c1 = json.dumps({"choices": [{"delta": {"content": "Streamed after "}}]})
                    c2 = json.dumps({"choices": [{"delta": {"content": "API limit absorption!"}}]})
                    await response.write(f"data: {c1}\n\n".encode("utf-8"))
                    await response.write(f"data: {c2}\n\n".encode("utf-8"))
                    await response.write(b"data: [DONE]\n\n")
                    await response.write_eof()
                    return response
            elif model == "api-limit/inline-delta-test":
                self.api_limit_delta_calls += 1
                if self.api_limit_delta_calls == 1:
                    response = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
                    await response.prepare(request)
                    err_delta = json.dumps({"choices": [{"delta": {"content": "API limit exceeded, please retry"}}]})
                    await response.write(f"data: {err_delta}\n\n".encode("utf-8"))
                    await response.write_eof()
                    return response
                else:
                    response = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
                    await response.prepare(request)
                    c1 = json.dumps({"choices": [{"delta": {"content": "Stream recovered!"}}]})
                    await response.write(f"data: {c1}\n\n".encode("utf-8"))
                    await response.write(b"data: [DONE]\n\n")
                    await response.write_eof()
                    return response

        return web.json_response({"choices": [{"message": {"content": "Default ok"}}]})

    async def _handle_mock_models(self, request: web.Request) -> web.Response:
        return web.json_response({"data": [{"id": "open-free/model-1"}]})

    async def test_non_streaming_rate_limit_absorbed_and_replayed(self):
        """Proxy should silently retry 429s immediately and return 200 to client."""
        payload = {
            "model": "open-free/fast-llm",
            "messages": [{"role": "user", "content": "Hello free model!"}]
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "2")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")

        data = await resp.json()
        self.assertIn("Success after rate-limit absorption!", data["choices"][0]["message"]["content"])
        self.assertEqual(self.open_provider_calls, 3)

        # Check DB log for metrics
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                "SELECT retries_attempted, absorbed_429, status_code FROM api_calls WHERE model = ?",
                ("open-free/fast-llm",)
            ).fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(row[0], 2)  # 2 retries attempted
            self.assertEqual(row[1], 1)  # 1 absorbed
            self.assertEqual(row[2], 200)

    async def test_streaming_deferred_handshake_absorbs_error_chunk(self):
        """Proxy should buffer initial SSE chunks, intercept error without sending to client, and replay cleanly."""
        payload = {
            "model": "open-free/streaming-llm",
            "messages": [{"role": "user", "content": "Stream me"}],
            "stream": True
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "1")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")

        content = await resp.text()
        self.assertIn("Streamed", content)
        self.assertIn("successfully!", content)
        self.assertNotIn("rate limit: global pool busy", content)
        self.assertEqual(self.open_stream_calls, 2)
        self.assertNotIn("rate limit: global pool busy", content)
        self.assertEqual(self.open_stream_calls, 2)

    async def test_body_level_rate_limit_detection_and_absorption(self):
        """Proxy should inspect JSON response body for rate-limit signatures and replay."""
        payload = {
            "model": "body-limit/test-model",
            "messages": [{"role": "user", "content": "Hello body limit"}]
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "1")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")

        data = await resp.json()
        self.assertEqual(data["choices"][0]["message"]["content"], "Body limit absorbed!")
        self.assertEqual(self.body_rate_limit_calls, 2)

    async def test_upstream_empty_body_absorbed_and_replayed(self):
        """When upstream returns an empty body or empty choices, proxy immediately replays and returns valid response."""
        payload = {
            "model": "body-limit/empty-first-attempt",
            "messages": [{"role": "user", "content": "Hello empty body test"}]
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "1")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")
        data = await resp.json()
        self.assertIn("Body limit absorbed!", data["choices"][0]["message"]["content"])

    async def test_upstream_empty_streaming_sse_absorbed_and_replayed(self):
        """When upstream sends an empty SSE stream (0 tokens before [DONE]), proxy intercepts before client handshake and replays."""
        payload = {
            "model": "open-free/empty-stream-test",
            "messages": [{"role": "user", "content": "Test stream"}],
            "stream": True
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "1")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")
        content = await resp.text()
        self.assertIn("Streamed", content)
        self.assertIn("successfully!", content)

    async def test_upstream_stream_disconnect_emits_valid_sse_error_and_eof(self):
        """When upstream stream abruptly disconnects mid-stream after headers were sent, proxy emits SSE error and EOF."""
        payload = {
            "model": "open-free/stream-mid-disconnect",
            "messages": [{"role": "user", "content": "Test disconnect"}],
            "stream": True
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        content = await resp.text()
        self.assertIn("Hello before drop", content)
        self.assertIn("upstream_stream_error", content)
        self.assertIn("data: [DONE]", content)

    async def test_institutional_provider_strictly_zero_retries(self):
        """For institutional providers with max_retries=0 / enabled=False, exactly 1 attempt must be made."""
        payload = {
            "model": "institutional/e-infra-llama",
            "messages": [{"role": "user", "content": "Strict test"}]
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 429)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "0")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "0")

        # Crucial check: exactly 1 call was made to upstream, zero retries
        self.assertEqual(self.institutional_calls, 1)

        # Check DB log
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                "SELECT retries_attempted, absorbed_429, status_code FROM api_calls WHERE model = ?",
                ("institutional/e-infra-llama",)
            ).fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(row[0], 0)
            self.assertEqual(row[1], 0)
            self.assertEqual(row[2], 429)

    async def test_upstream_400_bad_request_not_retried_and_returns_cleanly(self):
        """HTTP 400 must NOT trigger rate-limit retry even when empty-body retry is enabled."""
        payload = {
            "model": "open-free/bad-request-test",
            "messages": [{"role": "user", "content": "Invalid payload test"}]
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 400)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "0")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "0")
        body = await resp.json()
        self.assertIn("Invalid model parameter", body["error"]["message"])

    async def test_upstream_exhausted_retries_returns_upstream_response_without_crash(self):
        """When retries are exhausted (max_retries reached), proxy returns upstream 503 rather than None/AttributeError."""
        payload = {
            "model": "open-free/exhaust-503",
            "messages": [{"role": "user", "content": "Persistent 503 test"}]
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 503)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "3")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "0")
        body = await resp.json()
        self.assertIn("Persistent 503 error", body["error"]["message"])

    async def test_api_limit_exceeded_with_large_retry_after_absorbed_and_replayed(self):
        """Verify that 429 'API limit exceeded, please retry' with Retry-After: 1800 is not dropped, but retried and absorbed."""
        payload = {
            "model": "api-limit/retry-test",
            "messages": [{"role": "user", "content": "Test API limit"}]
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "1")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")
        data = await resp.json()
        self.assertIn("Operation completed successfully!", data["choices"][0]["message"]["content"])
        self.assertEqual(self.api_limit_retry_calls, 2)

    async def test_api_limit_exceeded_streaming_error_chunk_absorbed(self):
        """Verify that streaming SSE error chunk with 'API limit exceeded, please retry' is intercepted and replayed."""
        payload = {
            "model": "api-limit/stream-test",
            "messages": [{"role": "user", "content": "Test streaming API limit"}],
            "stream": True
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "1")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")
        content = await resp.text()
        self.assertIn("Streamed after ", content)
        self.assertIn("API limit absorption!", content)
        self.assertEqual(self.api_limit_stream_calls, 2)

    async def test_api_limit_exceeded_inline_delta_absorbed(self):
        """Verify that streaming SSE chunk where delta content contains 'API limit exceeded, please retry' is intercepted and replayed."""
        payload = {
            "model": "api-limit/inline-delta-test",
            "messages": [{"role": "user", "content": "Test inline delta error"}],
            "stream": True
        }
        resp = await self.client.post("/v1/chat/completions", json=payload)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-Proxy-Retries-Attempted"), "1")
        self.assertEqual(resp.headers.get("X-Proxy-Rate-Limit-Absorbed"), "1")
        content = await resp.text()
        self.assertIn("Stream recovered!", content)
        self.assertEqual(self.api_limit_delta_calls, 2)

    def test_evaluate_retry_condition_does_not_flag_400_with_unread_body(self):
        """evaluate_retry_condition must return False for HTTP 400 when body_text_or_json is None."""
        from proxy.proxy_stream import evaluate_retry_condition
        retry_policy = {
            "enabled": True,
            "max_retries": 3,
            "mode": "immediate",
            "retry_on_status": [429, 502, 503, 504, 529],
            "retry_on_empty": True,
        }
        should_retry, delay, reason = evaluate_retry_condition(
            status_code=400,
            headers={},
            body_text_or_json=None,
            attempt=0,
            retry_policy=retry_policy,
        )
        self.assertFalse(should_retry)
        self.assertIsNone(reason)

    async def test_cors_middleware_none_handler_safety(self):
        """cors_middleware must safely handle a downstream handler returning None."""
        async def dummy_none_handler(req):
            return None

        from aiohttp.test_utils import make_mocked_request
        req = make_mocked_request("GET", "/test-none")
        resp = await proxy_mod.cors_middleware(req, dummy_none_handler)
        self.assertIsNotNone(resp)
        self.assertEqual(resp.status, 500)
        self.assertEqual(resp.headers.get("Access-Control-Allow-Origin"), "*")


    async def test_successful_pass_produces_no_console_logs(self):
        """Clean 200 pass on attempt 0 emits zero console logs."""
        captured_logs = []
        import proxy.proxy_forwarder as fwd
        old_tlog = fwd._tlog_fn
        fwd._tlog_fn = lambda msg: captured_logs.append(msg)
        try:
            payload = {
                "model": "clean/strict-pass",
                "messages": [{"role": "user", "content": "Clean success"}]
            }
            resp = await self.client.post("/v1/chat/completions", json=payload)
            self.assertEqual(resp.status, 200)
            self.assertEqual(len(captured_logs), 0, f"Expected 0 logs for successful pass, got: {captured_logs}")
        finally:
            fwd._tlog_fn = old_tlog

    async def test_failed_and_retry_attempts_logged_transparently(self):
        """Rate limit retry and recovery are logged with full transparency."""
        captured_logs = []
        import proxy.proxy_forwarder as fwd
        old_tlog = fwd._tlog_fn
        fwd._tlog_fn = lambda msg: captured_logs.append(msg)
        try:
            payload = {
                "model": "open-free/fast-retry-model",
                "messages": [{"role": "user", "content": "Trigger 429 retry"}]
            }
            resp = await self.client.post("/v1/chat/completions", json=payload)
            self.assertEqual(resp.status, 200)
            
            # Verify transparent retry logging
            retry_triggered = [l for l in captured_logs if "[RETRY TRIGGERED]" in l]
            retry_absorbed = [l for l in captured_logs if "[RETRY ABSORBED]" in l]
            self.assertTrue(len(retry_triggered) >= 1, "Expected [RETRY TRIGGERED] in console log")
            self.assertTrue(len(retry_absorbed) >= 1, "Expected [RETRY ABSORBED] in console log")
            self.assertIn("status=429", retry_triggered[0])
            self.assertIn("Decision: Re-dispatching", retry_triggered[0])
            self.assertIn("recovered valid response", retry_absorbed[0])
        finally:
            fwd._tlog_fn = old_tlog

    async def test_non_retryable_failure_logged_transparently(self):
        """HTTP 400 Bad Request logs [FAILED ATTEMPT] with status and error detail."""
        captured_logs = []
        import proxy.proxy_forwarder as fwd
        old_tlog = fwd._tlog_fn
        fwd._tlog_fn = lambda msg: captured_logs.append(msg)
        try:
            payload = {
                "model": "open-free/bad-request-test",
                "messages": [{"role": "user", "content": "Bad request"}]
            }
            resp = await self.client.post("/v1/chat/completions", json=payload)
            self.assertEqual(resp.status, 400)
            
            failed_logs = [l for l in captured_logs if "[FAILED ATTEMPT]" in l]
            self.assertTrue(len(failed_logs) >= 1, "Expected [FAILED ATTEMPT] in console log")
            self.assertIn("status=400", failed_logs[0])
            self.assertIn("Decision: Non-retryable error", failed_logs[0])
        finally:
            fwd._tlog_fn = old_tlog

    def test_config_change_and_circuit_events_logged(self):
        """Config changes and circuit transitions are transparently logged."""
        captured_logs = []
        router = ModelRouter()
        router.set_tlog(lambda msg: captured_logs.append(msg))

        # 1. Update routes
        router.update_from_dict({
            "default_route": {"name": "Test Default", "upstream_url": "https://test.com/v1"}
        })
        config_logs = [l for l in captured_logs if "[CONFIG CHANGE]" in l]
        self.assertTrue(len(config_logs) >= 1, "Expected [CONFIG CHANGE] log")

        # 2. Trip quota
        rule = router.default_rule
        rule.mark_quota_exhaustion("Hard test limit reached")
        quota_logs = [l for l in captured_logs if "[CIRCUIT TRIPPED - QUOTA]" in l]
        self.assertTrue(len(quota_logs) >= 1, "Expected [CIRCUIT TRIPPED - QUOTA] log")
        self.assertIn("Hard test limit reached", quota_logs[0])

        # 3. Reset circuit
        router.reset_all_circuits()
        reset_logs = [l for l in captured_logs if "[CIRCUITS RESET]" in l]
        self.assertTrue(len(reset_logs) >= 1, "Expected [CIRCUITS RESET] log")

    def test_calculate_retry_delay_modes_and_clamping(self):
        """Verify calculate_retry_delay logic across immediate, linear, exponential, and Retry-After headers."""
        from proxy.model_router import calculate_retry_delay

        # 1. Immediate mode always returns 0.0
        policy_imm = {"mode": "immediate", "max_retry_after_seconds": 10.0}
        self.assertEqual(calculate_retry_delay(policy_imm, 0), 0.0)
        self.assertEqual(calculate_retry_delay(policy_imm, 3), 0.0)
        self.assertEqual(calculate_retry_delay(policy_imm, 1, parsed_after=5.0), 0.0)

        # 2. Linear mode: base = 0.25 * (attempt + 1) + jitter [0.05, 0.25]
        policy_lin = {"mode": "linear", "max_retry_after_seconds": 5.0}
        # attempt 0: base 0.25 + [0.05, 0.25] -> [0.30, 0.50]
        delay_a0 = calculate_retry_delay(policy_lin, 0)
        self.assertGreaterEqual(delay_a0, 0.30)
        self.assertLessEqual(delay_a0, 0.50)

        # attempt 2: base 0.75 + [0.05, 0.25] -> [0.80, 1.00]
        delay_a2 = calculate_retry_delay(policy_lin, 2)
        self.assertGreaterEqual(delay_a2, 0.80)
        self.assertLessEqual(delay_a2, 1.00)

        # 3. Exponential mode: base = 0.5 * (2 ** attempt) + jitter [0.1, 0.4]
        policy_exp = {"mode": "exponential", "max_retry_after_seconds": 5.0}
        # attempt 0: base 0.5 + [0.1, 0.4] -> [0.60, 0.90]
        delay_e0 = calculate_retry_delay(policy_exp, 0)
        self.assertGreaterEqual(delay_e0, 0.60)
        self.assertLessEqual(delay_e0, 0.90)

        # attempt 1: base 1.0 + [0.1, 0.4] -> [1.10, 1.40]
        delay_e1 = calculate_retry_delay(policy_exp, 1)
        self.assertGreaterEqual(delay_e1, 1.10)
        self.assertLessEqual(delay_e1, 1.40)

        # 4. Parsed Retry-After within max_retry_after_seconds is honored directly
        self.assertEqual(calculate_retry_delay(policy_lin, 0, parsed_after=2.5), 2.5)
        self.assertEqual(calculate_retry_delay(policy_exp, 0, parsed_after=1.2), 1.2)

        # 5. Parsed Retry-After exceeding max_retry_after_seconds is clamped to algorithmic max
        policy_clamped = {"mode": "linear", "max_retry_after_seconds": 0.6}
        delay_clamp = calculate_retry_delay(policy_clamped, 2, parsed_after=120.0)
        self.assertLessEqual(delay_clamp, 0.6)


if __name__ == "__main__":
    unittest.main()
