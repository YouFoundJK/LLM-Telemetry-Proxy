#!/usr/bin/env python3
"""
Test Suite: Equal-priority pooling (default is an ordinary route), per-route request
rewrites, self-healing parameter repair, and .env-backed route secrets.
"""

import asyncio
import json
import os
import sqlite3
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, TestServer

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import proxy.llm_telemetry_proxy as proxy_mod
import proxy.payload_inspector as inspector_mod
import proxy.telemetry_db as telemetry_db_mod
from proxy.model_router import ModelRouter
from proxy.env_secrets import (
    EnvSecretStore, parse_env_text, route_key_env_name,
    redact_secrets, register_secret,
)
from proxy.request_rewriter import (
    CompiledRewriter, classify_upstream_error, nearest_supported_value,
    normalize_rewrites, suggest_fixes, rule_signature,
)
import proxy.proxy_forwarder as forwarder_mod
import dashboard.server as dash_srv

LITELLM_ERR = (
    "litellm.UnsupportedParamsError: openai does not support parameters: ['reasoning_effort'], "
    "for model=glm-5.3-flash. To drop these, set `litellm.drop_params=True` or for proxy:\n\n"
    "`litellm_settings:\n drop_params: true`\n. \n If you want to use these params dynamically send "
    "allowed_openai_params=['reasoning_effort'] in your request."
)
VLLM_VALUE_ERR = (
    'litellm.BadRequestError: Hosted_vllmException - {"object":"error","message":"Unexpected reasoning '
    'effort minimal. Supported types are xhigh (default), medium, and low.","type":"BadRequest","param":null,"code":400}.'
)


# ── Rewrite engine ──────────────────────────────────────────────────────────
class TestRewriteEngine(unittest.TestCase):

    def test_actions_apply_without_mutating_input(self):
        payload = {"model": "m", "reasoning_effort": "minimal", "max_tokens": 10, "logprobs": True,
                   "chat_template_kwargs": {"a": 1}}
        original = json.loads(json.dumps(payload))
        rw = CompiledRewriter(normalize_rewrites([
            {"param": "reasoning_effort", "action": "map_values", "values": {"minimal": "low"}},
            {"param": "reasoning_effort", "action": "allow"},
            {"param": "max_tokens", "action": "rename", "to": "max_completion_tokens"},
            {"param": "logprobs", "action": "drop"},
            {"param": "chat_template_kwargs.enable_thinking", "action": "set", "value": True},
        ]))
        out, fired = rw.apply(payload, "m")
        self.assertEqual(payload, original, "input payload must never be mutated")
        self.assertEqual(out["reasoning_effort"], "low")
        self.assertEqual(out["allowed_openai_params"], ["reasoning_effort"])
        self.assertNotIn("max_tokens", out)
        self.assertEqual(out["max_completion_tokens"], 10)
        self.assertNotIn("logprobs", out)
        self.assertEqual(out["chat_template_kwargs"], {"a": 1, "enable_thinking": True})
        self.assertEqual(len(fired), 5)

    def test_noop_and_model_filter(self):
        rw = CompiledRewriter(normalize_rewrites([
            {"param": "reasoning_effort", "action": "allow", "models": "^glm-"},
        ]))
        self.assertEqual(rw.apply({"model": "glm-5", "messages": []}, "glm-5"), (None, []))  # param absent
        self.assertEqual(rw.apply({"model": "qwen", "reasoning_effort": "low"}, "qwen"), (None, []))  # model filtered
        out, fired = rw.apply({"model": "glm-5", "reasoning_effort": "low"}, "glm-5")
        self.assertEqual(out["allowed_openai_params"], ["reasoning_effort"])

    def test_invalid_rules_are_dropped(self):
        rules = normalize_rewrites([
            {"param": "", "action": "drop"},
            {"param": "x", "action": "bogus"},
            {"param": "model", "action": "drop"},
            {"param": "x", "action": "rename"},
            {"param": "x", "action": "map_values", "values": {}},
            {"param": "x", "action": "drop", "models": "(["},
            {"param": "ok", "action": "drop"},
        ])
        self.assertEqual([r["param"] for r in rules], ["ok"])


# ── Error classifier & repair suggestions ───────────────────────────────────
class TestClassifier(unittest.TestCase):

    def test_litellm_unsupported_param_suggests_allow_then_drop(self):
        body = {"error": {"message": LITELLM_ERR, "type": "None", "param": None, "code": "400"}}
        err = classify_upstream_error(400, body)
        self.assertEqual(err.kind, "unsupported_param")
        self.assertEqual(err.params, ["reasoning_effort"])

        payload = {"model": "glm-5.3-flash", "reasoning_effort": "high"}
        tried = set()
        fixes = suggest_fixes(err, payload, tried, "glm-5.3-flash")
        self.assertEqual([(f["param"], f["action"]) for f in fixes], [("reasoning_effort", "allow")])
        self.assertEqual(fixes[0]["models"], r"^glm\-5\.3\-flash$")
        tried |= {rule_signature(f) for f in fixes}
        fixes2 = suggest_fixes(err, payload, tried, "glm-5.3-flash")
        self.assertEqual([(f["param"], f["action"]) for f in fixes2], [("reasoning_effort", "drop")])

    def test_vllm_unsupported_value_maps_to_nearest(self):
        err = classify_upstream_error(400, {"error": {"message": VLLM_VALUE_ERR}})
        self.assertEqual(err.kind, "unsupported_value")
        self.assertEqual(err.params, ["reasoning_effort"])
        self.assertEqual(err.value, "minimal")
        self.assertEqual(set(err.supported), {"xhigh", "medium", "low"})
        fixes = suggest_fixes(err, {"reasoning_effort": "minimal"}, set(), "qwen")
        self.assertEqual(fixes[0]["action"], "map_values")
        self.assertEqual(fixes[0]["values"], {"minimal": "low"})

    def test_openai_rename_and_unknown(self):
        err = classify_upstream_error(400, {"error": {"message": "Unsupported parameter: 'max_tokens' is not supported with this model. Use 'max_completion_tokens' instead."}})
        self.assertEqual((err.kind, err.params, err.rename_to), ("renamed_param", ["max_tokens"], "max_completion_tokens"))
        err2 = classify_upstream_error(422, {"detail": [{"type": "extra_forbidden", "loc": ["body", "top_k"], "msg": "Extra inputs are not permitted"}]})
        self.assertEqual((err2.kind, err2.params), ("unknown_param", ["top_k"]))
        # Never auto-drop structural params
        err3 = classify_upstream_error(400, {"error": {"message": "Unrecognized request argument supplied: tools"}})
        self.assertEqual(suggest_fixes(err3, {"tools": []}, set(), "m"), [])

    def test_model_not_found_and_ignored_errors(self):
        self.assertEqual(classify_upstream_error(400, {"error": {"message": "Invalid model name passed in model=foo"}}).kind, "model_not_found")
        self.assertEqual(classify_upstream_error(404, {"error": {"message": "The model `x` does not exist"}}).kind, "model_not_found")
        self.assertIsNone(classify_upstream_error(429, {"error": {"message": LITELLM_ERR}}))
        self.assertIsNone(classify_upstream_error(400, {"error": {"message": "context length exceeded"}}))
        self.assertIsNone(classify_upstream_error(200, {}))


# ── Pooling ─────────────────────────────────────────────────────────────────
class TestEqualPriorityPooling(unittest.TestCase):

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.router = ModelRouter(config_path=Path(self.tmp.name) / "model_routes.json")

    def tearDown(self):
        self.tmp.cleanup()

    def test_default_and_custom_catch_all_pool_equally_at_same_priority(self):
        async def run():
            self.router.update_from_dict({
                "default_route": {"name": "e-INFRA", "upstream_url": "https://einfra/v1", "priority": 0, "max_concurrent": 4},
                "routes": [{"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": "https://mff/v1", "priority": 0, "max_concurrent": 4}],
            })
            chain = self.router.resolve_chain("glm-5.3-flash")
            self.assertEqual({c.route_id for c in chain}, {"default", "mff"})
            picks = []
            held = []
            for _ in range(8):
                cand, lim, acquired = await self.router.select_admission_route(chain)
                self.assertTrue(acquired)
                picks.append(cand.route_id)
                held.append(lim)
            self.assertEqual(picks.count("default"), 4)
            self.assertEqual(picks.count("mff"), 4)
            for lim in held:
                await lim.release()

            # Sequential (released each time) traffic alternates instead of sticking to one route
            seq = []
            for _ in range(6):
                cand, lim, _ = await self.router.select_admission_route(chain)
                seq.append(cand.route_id)
                await lim.release()
            self.assertEqual(seq.count("default"), 3)
            self.assertEqual(seq.count("mff"), 3)
        asyncio.run(run())

    def test_higher_priority_custom_route_gets_traffic_first_and_default_is_spillover(self):
        async def run():
            self.router.update_from_dict({
                "default_route": {"upstream_url": "https://einfra/v1", "priority": 0},
                "routes": [{"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": "https://mff/v1", "priority": 10, "max_concurrent": 1}],
            })
            chain = self.router.resolve_chain("m")
            c1, l1, a1 = await self.router.select_admission_route(chain)
            c2, l2, a2 = await self.router.select_admission_route(chain)
            self.assertEqual((c1.route_id, a1), ("mff", True))
            self.assertEqual((c2.route_id, a2), ("default", True))
            await l1.release()
            await l2.release()
        asyncio.run(run())

    def test_default_respects_its_own_exclude_and_disable(self):
        self.router.update_from_dict({
            "default_route": {"upstream_url": "https://einfra/v1", "exclude_pattern": "^stealth/"},
            "routes": [{"id": "or", "name": "OR", "pattern": "^stealth/", "upstream_url": "https://or/v1", "priority": 90}],
        })
        self.assertEqual([c.route_id for c in self.router.resolve_chain("stealth/x")], ["or"])
        self.assertEqual([c.route_id for c in self.router.resolve_chain("glm")], ["default"])

    def test_modelless_calls_use_catch_all_routes(self):
        self.router.update_from_dict({
            "default_route": {"upstream_url": "https://einfra/v1", "enabled": False},
            "routes": [
                {"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": "https://mff/v1", "priority": 0},
                {"id": "or", "name": "OR", "pattern": "^stealth/", "upstream_url": "https://or/v1", "priority": 90},
            ],
        })
        self.assertEqual([c.route_id for c in self.router.resolve_chain(None)], ["mff"])

    def test_get_limiter_never_falls_back_to_default_for_known_route(self):
        self.router.update_from_dict({
            "default_route": {"upstream_url": "https://einfra/v1"},
            "routes": [{"id": "off", "name": "Off", "pattern": ".*", "upstream_url": "https://x/v1", "enabled": False}],
        })
        self.assertIs(self.router.get_limiter("off"), self.router.get_rule("off").limiter)
        self.assertIsNot(self.router.get_limiter("off"), self.router.default_rule.limiter)


# ── Secrets in .env ─────────────────────────────────────────────────────────
class TestEnvSecrets(unittest.TestCase):

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.cfg = self.dir / "model_routes.json"
        self.env = self.dir / ".env"

    def tearDown(self):
        self.tmp.cleanup()

    def _write_cfg(self, data):
        self.cfg.write_text(json.dumps(data), encoding="utf-8")

    def test_plaintext_keys_are_migrated_to_env_and_resolved(self):
        self.env.write_text("# my stuff\nOTHER_VAR=keep-me\n", encoding="utf-8")
        self._write_cfg({
            "default_route": {"name": "D", "upstream_url": "https://d/v1", "api_key": "default-secret-1234567"},
            "routes": [{"id": "route_abc", "name": "R", "pattern": ".*", "upstream_url": "https://r/v1", "api_key": "sk-route-secret-999999"}],
        })
        router = ModelRouter(config_path=self.cfg)
        self.assertEqual(router.get_rule("route_abc").api_key, "sk-route-secret-999999")

        saved_text = self.cfg.read_text(encoding="utf-8")
        self.assertNotIn("sk-route-secret-999999", saved_text)
        self.assertNotIn("default-secret-1234567", saved_text)
        saved = json.loads(saved_text)
        self.assertNotIn("api_key", saved["routes"][0])
        self.assertEqual(saved["routes"][0]["api_key_env"], route_key_env_name("route_abc"))

        env_vals = parse_env_text(self.env.read_text(encoding="utf-8"))
        self.assertEqual(env_vals["OTHER_VAR"], "keep-me")
        self.assertIn("# my stuff", self.env.read_text(encoding="utf-8"))
        self.assertEqual(env_vals[route_key_env_name("route_abc")], "sk-route-secret-999999")
        self.assertEqual(env_vals[route_key_env_name("default")], "default-secret-1234567")

        reloaded = ModelRouter(config_path=self.cfg)
        self.assertEqual(reloaded.get_rule("route_abc").api_key, "sk-route-secret-999999")
        self.assertEqual(reloaded.default_rule.api_key, "default-secret-1234567")

    def test_masked_roundtrip_new_key_and_clear(self):
        router = ModelRouter(config_path=self.cfg)
        router.update_from_dict({"default_route": {"upstream_url": "https://d/v1"},
                                 "routes": [{"id": "r1", "name": "R", "pattern": ".*", "upstream_url": "https://r/v1", "api_key": "sk-first-key-123456"}]})
        self.assertTrue(router.save())
        masked = router.to_dict(mask_keys=True)
        self.assertEqual(masked["routes"][0]["api_key"], "sk-f...3456")

        # Dashboard echoes the masked key back: secret preserved
        router.update_from_dict(masked)
        self.assertEqual(router.get_rule("r1").api_key, "sk-first-key-123456")

        # A fresh router (e.g. the live proxy) receiving a masked key it doesn't hold resolves it from .env
        other = ModelRouter(config_path=self.cfg)
        other.get_rule("r1").api_key = None
        other.update_from_dict(masked)
        self.assertEqual(other.get_rule("r1").api_key, "sk-first-key-123456")

        # New key replaces it in .env
        masked["routes"][0]["api_key"] = "sk-second-key-654321"
        router.update_from_dict(masked)
        self.assertTrue(router.save())
        self.assertEqual(EnvSecretStore(self.env).get(route_key_env_name("r1")), "sk-second-key-654321")

        # Clearing removes it from .env and the JSON reference
        masked["routes"][0]["api_key"] = ""
        router.update_from_dict(masked)
        self.assertTrue(router.save())
        self.assertNotIn(route_key_env_name("r1"), parse_env_text(self.env.read_text(encoding="utf-8")))
        self.assertIsNone(json.loads(self.cfg.read_text(encoding="utf-8"))["routes"][0]["api_key_env"])

    def test_custom_env_var_reference(self):
        self.env.write_text("MY_OPENROUTER_KEY=sk-or-custom-000000\n", encoding="utf-8")
        self._write_cfg({"default_route": {"upstream_url": "https://d/v1"},
                         "routes": [{"id": "r1", "name": "R", "pattern": ".*", "upstream_url": "https://r/v1", "api_key_env": "MY_OPENROUTER_KEY"}]})
        router = ModelRouter(config_path=self.cfg)
        self.assertEqual(router.get_rule("r1").api_key, "sk-or-custom-000000")
        self.assertTrue(router.save())
        self.assertEqual(parse_env_text(self.env.read_text(encoding="utf-8"))["MY_OPENROUTER_KEY"], "sk-or-custom-000000")


# ── Rewrite persistence through dashboard saves ─────────────────────────────
class TestRewritePersistence(unittest.TestCase):

    def test_learned_rules_survive_stale_dashboard_saves(self):
        with TemporaryDirectory() as d:
            cfg = Path(d) / "model_routes.json"
            router = ModelRouter(config_path=cfg)
            router.update_from_dict({"default_route": {"upstream_url": "https://d/v1"},
                                     "routes": [{"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": "https://m/v1",
                                                 "request_rewrites": [{"id": "rw_manual", "param": "temperature", "action": "drop"}]}]})
            self.assertTrue(router.save())
            stale_snapshot = router.to_dict(mask_keys=True)  # dashboard loaded the page
            import time as _t
            _t.sleep(1.1)

            added = router.learn_rewrites("mff", [{"param": "reasoning_effort", "action": "allow", "models": "^glm$"}], "evidence", persist=True)
            self.assertEqual(len(added), 1)
            on_disk = json.loads(cfg.read_text(encoding="utf-8"))
            self.assertEqual(len(on_disk["routes"][0]["request_rewrites"]), 2)

            # Dashboard saves its stale copy (doesn't know about the learned rule): learned rule kept
            router.update_from_dict(stale_snapshot)
            params = [r["param"] for r in router.get_rule("mff").request_rewrites]
            self.assertIn("reasoning_effort", params)
            self.assertIn("temperature", params)

            # User explicitly deletes the auto rule with a fresh snapshot: deletion honoured
            fresh = router.to_dict(mask_keys=True)
            fresh["routes"][0]["request_rewrites"] = [r for r in fresh["routes"][0]["request_rewrites"] if r["param"] != "reasoning_effort"]
            router.update_from_dict(fresh)
            self.assertEqual([r["param"] for r in router.get_rule("mff").request_rewrites], ["temperature"])

            # Payload without the key at all keeps existing rules
            no_key = router.to_dict(mask_keys=True)
            del no_key["routes"][0]["request_rewrites"]
            router.update_from_dict(no_key)
            self.assertEqual([r["param"] for r in router.get_rule("mff").request_rewrites], ["temperature"])

            # Learned rules are deduplicated
            router.learn_rewrites("mff", [{"param": "temperature", "action": "drop"}], "dup", persist=False)
            self.assertEqual(len(router.get_rule("mff").request_rewrites), 1)


# ── End-to-end self-healing through the forwarder ───────────────────────────
class TestSelfHealingEndToEnd(AioHTTPTestCase):

    async def setUpAsync(self):
        self.mff_bodies = []
        self.mff_raw = []
        self.einfra_bodies = []
        self.einfra_raw = []
        self.mff_mode = "litellm"

        async def mff(request):
            raw = await request.read()
            body = json.loads(raw)
            self.mff_raw.append(raw)
            self.mff_bodies.append(body)
            model = body.get("model")
            if model == "only-on-einfra":
                return web.json_response({"error": {"message": f"Invalid model name passed in model={model}"}}, status=400)
            if "reasoning_effort" in body:
                allowed = body.get("allowed_openai_params") or []
                if self.mff_mode == "litellm" and "reasoning_effort" not in allowed:
                    return web.json_response({"error": {"message": LITELLM_ERR, "type": "None", "param": None, "code": "400"}}, status=400)
                if self.mff_mode == "strict":
                    return web.json_response({"error": {"message": LITELLM_ERR, "type": "None", "param": None, "code": "400"}}, status=400)
                if self.mff_mode == "vllm" and body["reasoning_effort"] not in ("low", "medium", "xhigh"):
                    return web.json_response({"error": {"message": VLLM_VALUE_ERR}}, status=400)
            if body.get("stream"):
                resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
                await resp.prepare(request)
                await resp.write(b'data: {"choices":[{"delta":{"content":"streamed hi"}}]}\n\n')
                await resp.write(b"data: [DONE]\n\n")
                await resp.write_eof()
                return resp
            return web.json_response({"choices": [{"message": {"role": "assistant", "content": "hi from MFF"}}],
                                      "usage": {"prompt_tokens": 3, "completion_tokens": 3}})

        async def einfra(request):
            raw = await request.read()
            body = json.loads(raw)
            self.einfra_raw.append(raw)
            self.einfra_bodies.append(body)
            if body.get("model") == "only-on-mff-failing":
                return web.json_response({"error": {"message": "Invalid model name passed in model=only-on-mff-failing"}}, status=400)
            return web.json_response({"choices": [{"message": {"role": "assistant", "content": "hi from e-INFRA"}}],
                                      "usage": {"prompt_tokens": 3, "completion_tokens": 3}})

        self.mff_app = web.Application()
        self.mff_app.router.add_post("/v1/chat/completions", mff)
        self.mff_srv = TestServer(self.mff_app)
        await self.mff_srv.start_server()

        self.einfra_app = web.Application()
        self.einfra_app.router.add_post("/v1/chat/completions", einfra)
        self.einfra_srv = TestServer(self.einfra_app)
        await self.einfra_srv.start_server()

        self.tmp = TemporaryDirectory()
        self.cfg = Path(self.tmp.name) / "model_routes.json"
        self.router = ModelRouter(config_path=self.cfg)
        self._configure(default_prio=0, mff_prio=10)
        self.router.save()
        await super().setUpAsync()

    def _configure(self, default_prio, mff_prio, default_enabled=True, mff_rewrites=None):
        no_retry = {"enabled": False, "max_retries": 0}
        self.router.update_from_dict({
            "default_route": {"name": "e-INFRA", "upstream_url": f"http://127.0.0.1:{self.einfra_srv.port}/v1",
                              "priority": default_prio, "enabled": default_enabled, "retry_policy": no_retry},
            "routes": [{"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": f"http://127.0.0.1:{self.mff_srv.port}/v1",
                        "priority": mff_prio, "retry_policy": no_retry, "request_rewrites": mff_rewrites or []}],
        })

    async def tearDownAsync(self):
        await forwarder_mod.flush_pending_persists()
        await self.mff_srv.close()
        await self.einfra_srv.close()
        self.tmp.cleanup()
        await super().tearDownAsync()

    async def get_application(self):
        app = web.Application()
        forwarder_mod.set_forwarder_globals(self.router, "http://unused/v1", "upstream_session", 0, lambda m: None)
        app.router.add_route("*", "/v1/{tail:.*}", forwarder_mod.handle_proxy)
        return app

    async def _chat(self, model="glm-5.3-flash", **extra):
        payload = {"model": model, "messages": [{"role": "user", "content": "hi"}], **extra}
        return await self.client.post("/v1/chat/completions", json=payload)

    async def test_litellm_reasoning_effort_repaired_learned_and_applied_preflight(self):
        resp = await self._chat(reasoning_effort="high")
        self.assertEqual(resp.status, 200)
        self.assertIn("reasoning_effort:allow", resp.headers.get("X-Proxy-Rewrites", ""))
        self.assertEqual((await resp.json())["choices"][0]["message"]["content"], "hi from MFF")
        self.assertEqual(len(self.mff_bodies), 2)  # failed once, repaired once
        self.assertEqual(self.mff_bodies[1]["reasoning_effort"], "high", "semantics preserved (not dropped)")
        self.assertEqual(self.mff_bodies[1]["allowed_openai_params"], ["reasoning_effort"])

        rule = self.router.get_rule("mff")
        self.assertEqual(rule.request_rewrites[0]["action"], "allow")
        self.assertEqual(rule.request_rewrites[0]["source"], "auto")
        self.assertEqual(rule.get_circuit_state(), "CLOSED")
        self.assertEqual(rule._consecutive_failures, 0)

        await forwarder_mod.flush_pending_persists()  # learned rule is persisted off the event loop
        on_disk = json.loads(self.cfg.read_text(encoding="utf-8"))
        self.assertEqual(on_disk["routes"][0]["request_rewrites"][0]["param"], "reasoning_effort")

        # Next request: fixed before sending, single upstream call
        self.mff_bodies.clear()
        resp2 = await self._chat(reasoning_effort="low")
        self.assertEqual(resp2.status, 200)
        self.assertEqual(len(self.mff_bodies), 1)
        self.assertEqual(self.mff_bodies[0]["allowed_openai_params"], ["reasoning_effort"])
        self.assertEqual(self.einfra_bodies, [], "e-INFRA must not receive anything")

    async def test_allow_not_enough_falls_back_to_drop(self):
        self.mff_mode = "strict"
        resp = await self._chat(reasoning_effort="high")
        self.assertEqual(resp.status, 200)
        self.assertEqual(len(self.mff_bodies), 3)  # original, allow, drop
        self.assertNotIn("reasoning_effort", self.mff_bodies[2])
        learned = self.router.get_rule("mff").request_rewrites
        self.assertEqual([(r["param"], r["action"]) for r in learned], [("reasoning_effort", "drop")])

    async def test_vllm_value_mismatch_is_mapped(self):
        self.mff_mode = "vllm"
        resp = await self._chat(reasoning_effort="minimal")
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.mff_bodies[-1]["reasoning_effort"], "low")
        learned = self.router.get_rule("mff").request_rewrites[0]
        self.assertEqual((learned["action"], learned["values"]), ("map_values", {"minimal": "low"}))

    async def test_streaming_request_is_repaired(self):
        resp = await self._chat(reasoning_effort="high", stream=True)
        self.assertEqual(resp.status, 200)
        text = await resp.text()
        self.assertIn("streamed hi", text)
        self.assertIn("reasoning_effort:allow", resp.headers.get("X-Proxy-Rewrites", ""))
        self.assertEqual(self.router.get_rule("mff").request_rewrites[0]["action"], "allow")

    async def test_routes_without_rewrites_receive_identical_bytes(self):
        self._configure(default_prio=10, mff_prio=0)  # e-INFRA first, it has no rewrites
        resp = await self.client.post("/v1/chat/completions",
                                      data=b'{"model":"glm-5.3-flash","messages":[],"reasoning_effort":"high"}',
                                      headers={"Content-Type": "application/json"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.einfra_raw[0], b'{"model":"glm-5.3-flash","messages":[],"reasoning_effort":"high"}')
        self.assertIsNone(resp.headers.get("X-Proxy-Rewrites"))

    async def test_rewrites_are_scoped_to_their_route_on_cascade(self):
        # MFF (prio 10) has a manual rule; it says the model isn't served, request cascades to e-INFRA unmodified.
        self._configure(default_prio=0, mff_prio=10, mff_rewrites=[{"param": "reasoning_effort", "action": "allow"}])
        resp = await self._chat(model="only-on-einfra", reasoning_effort="high")
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.mff_bodies[0]["allowed_openai_params"], ["reasoning_effort"])
        self.assertNotIn("allowed_openai_params", self.einfra_bodies[0])
        mff_rule = self.router.get_rule("mff")
        self.assertEqual(mff_rule._consecutive_failures, 0, "model-not-served must not count as a route failure")
        self.assertEqual(mff_rule.get_circuit_state(), "CLOSED")

    async def test_equal_priority_pool_splits_real_traffic(self):
        self._configure(default_prio=0, mff_prio=0)
        for _ in range(6):
            r = await self._chat()
            self.assertEqual(r.status, 200)
        self.assertEqual(len(self.mff_bodies), 3)
        self.assertEqual(len(self.einfra_bodies), 3)


# ── Universal Proxy Access Key & Dashboard Auth ─────────────────────────────
class TestUniversalProxyAuth(AioHTTPTestCase):

    async def setUpAsync(self):
        self.einfra_headers = []
        self.mff_headers = []
        self.keyless_headers = []

        async def _capture(bucket, tag, request):
            bucket.append({k.lower(): v for k, v in request.headers.items()})
            return web.json_response({"choices": [{"message": {"role": "assistant", "content": tag}}],
                                      "usage": {"prompt_tokens": 2, "completion_tokens": 2}})

        async def _models(request):
            return web.json_response({"object": "list", "data": [{"id": "glm-5.3-flash"}]})

        self.einfra_app = web.Application()
        self.einfra_app.router.add_post("/v1/chat/completions", lambda r: _capture(self.einfra_headers, "einfra", r))
        self.einfra_app.router.add_get("/v1/models", _models)
        self.einfra_srv = TestServer(self.einfra_app)
        await self.einfra_srv.start_server()

        self.mff_app = web.Application()
        self.mff_app.router.add_post("/v1/chat/completions", lambda r: _capture(self.mff_headers, "mff", r))
        self.mff_srv = TestServer(self.mff_app)
        await self.mff_srv.start_server()

        self.keyless_app = web.Application()
        self.keyless_app.router.add_post("/v1/chat/completions", lambda r: _capture(self.keyless_headers, "keyless", r))
        self.keyless_srv = TestServer(self.keyless_app)
        await self.keyless_srv.start_server()

        self.tmp = TemporaryDirectory()
        self.cfg = Path(self.tmp.name) / "model_routes.json"
        self.env_file = Path(self.tmp.name) / ".env"
        self.proxy_key = "sk-proxy-unit-test-key-123456"
        self.env_store = EnvSecretStore(self.env_file)
        self.env_store.set("LLM_PROXY_ACCESS_KEYS", f"laptop:{self.proxy_key}")

        self.orig_db = proxy_mod.DB_PATH
        self.orig_upstream = proxy_mod.UPSTREAM
        self.orig_router = proxy_mod._model_router

        proxy_mod.DB_PATH = Path(self.tmp.name) / "telemetry.db"
        proxy_mod.init_db()
        proxy_mod.UPSTREAM = f"http://127.0.0.1:{self.einfra_srv.port}/v1"

        self.router = ModelRouter(config_path=self.cfg)
        no_retry = {"enabled": False, "max_retries": 0}
        self.router.update_from_dict({
            "default_route": {
                "name": "e-INFRA",
                "upstream_url": f"http://127.0.0.1:{self.einfra_srv.port}/v1",
                "api_key": "sk-einfra-secret-1111",
                "priority": 0,
                "enabled": True,
                "retry_policy": no_retry,
            },
            "routes": [
                {
                    "id": "mff",
                    "name": "MFF",
                    "pattern": "^glm-",
                    "upstream_url": f"http://127.0.0.1:{self.mff_srv.port}/v1",
                    "api_key": "sk-mff-secret-2222",
                    "priority": 0,
                    "enabled": True,
                    "retry_policy": no_retry,
                },
                {
                    "id": "keyless",
                    "name": "Keyless",
                    "pattern": "^keyless-model$",
                    "upstream_url": f"http://127.0.0.1:{self.keyless_srv.port}/v1",
                    "priority": 50,
                    "enabled": True,
                    "retry_policy": no_retry,
                },
            ],
        })
        self.router.save()
        proxy_mod._model_router = self.router
        await super().setUpAsync()

    async def tearDownAsync(self):
        await forwarder_mod.flush_pending_persists()
        proxy_mod._model_router = self.orig_router
        proxy_mod.UPSTREAM = self.orig_upstream
        proxy_mod.DB_PATH = self.orig_db
        await self.einfra_srv.close()
        await self.mff_srv.close()
        await self.keyless_srv.close()
        self.tmp.cleanup()
        await super().tearDownAsync()

    async def get_application(self):
        return proxy_mod.create_app()

    async def test_401_enforcement_and_cors(self):
        for method, path in [
            ("POST", "/v1/chat/completions"),
            ("GET", "/v1/models"),
            ("GET", "/v1/routes"),
            ("GET", "/health"),
        ]:
            resp = await self.client.request(method, path)
            self.assertEqual(resp.status, 401, f"{method} {path} must require auth")
            self.assertIn("Bearer", resp.headers.get("WWW-Authenticate", ""))
            self.assertEqual(resp.headers.get("Access-Control-Allow-Origin"), "*")

        bad = await self.client.post(
            "/v1/chat/completions",
            json={"model": "glm-5.3-flash", "messages": []},
            headers={"Authorization": "Bearer sk-wrong-key-00000000"},
        )
        self.assertEqual(bad.status, 401)

        opt = await self.client.request("OPTIONS", "/v1/chat/completions")
        self.assertEqual(opt.status, 200)
        allow_hdrs = opt.headers.get("Access-Control-Allow-Headers", "").lower()
        self.assertIn("x-proxy-key", allow_hdrs)
        self.assertIn("x-api-key", allow_hdrs)

    async def test_key_swap_across_equal_priority_pool_without_leaking_proxy_key(self):
        for _ in range(6):
            r = await self.client.post(
                "/v1/chat/completions",
                json={"model": "glm-5.3-flash", "messages": [{"role": "user", "content": "hi"}]},
                headers={"Authorization": f"Bearer {self.proxy_key}"},
            )
            self.assertEqual(r.status, 200)
        self.assertEqual(len(self.einfra_headers), 3)
        self.assertEqual(len(self.mff_headers), 3)
        for h in self.einfra_headers:
            self.assertEqual(h.get("authorization"), "Bearer sk-einfra-secret-1111")
            self.assertNotIn(self.proxy_key, str(h))
        for h in self.mff_headers:
            self.assertEqual(h.get("authorization"), "Bearer sk-mff-secret-2222")
            self.assertNotIn(self.proxy_key, str(h))

    async def test_dual_header_zero_leak_on_keyless_route(self):
        r = await self.client.post(
            "/v1/chat/completions",
            json={"model": "keyless-model", "messages": []},
            headers={
                "Authorization": f"Bearer {self.proxy_key}",
                "x-api-key": self.proxy_key,
                "api-key": self.proxy_key,
            },
        )
        self.assertEqual(r.status, 200)
        self.assertEqual(len(self.keyless_headers), 1)
        sent = self.keyless_headers[0]
        for h in ("authorization", "x-api-key", "api-key", "x-proxy-key"):
            self.assertNotIn(h, sent, f"proxy key header {h!r} leaked upstream")

    async def test_byo_key_mode_with_x_proxy_key(self):
        # Keyless route receives client's own Authorization header; X-Proxy-Key is stripped
        r1 = await self.client.post(
            "/v1/chat/completions",
            json={"model": "keyless-model", "messages": []},
            headers={"X-Proxy-Key": self.proxy_key, "Authorization": "Bearer sk-client-own-upstream"},
        )
        self.assertEqual(r1.status, 200)
        self.assertEqual(self.keyless_headers[-1].get("authorization"), "Bearer sk-client-own-upstream")
        self.assertNotIn("x-proxy-key", self.keyless_headers[-1])

        # Keyed route replaces client's Authorization with the route's stored .env key
        r2 = await self.client.post(
            "/v1/chat/completions",
            json={"model": "other-model", "messages": []},
            headers={"X-Proxy-Key": self.proxy_key, "Authorization": "Bearer sk-client-own-upstream"},
        )
        self.assertEqual(r2.status, 200)
        self.assertEqual(self.einfra_headers[-1].get("authorization"), "Bearer sk-einfra-secret-1111")

    async def test_hot_reload_rotation_and_disable(self):
        new_key = "sk-proxy-rotated-key-987654"
        self.env_store.set("LLM_PROXY_ACCESS_KEYS", f"rotated:{new_key}")
        proxy_mod._proxy_authenticator.reload_now()

        old_r = await self.client.get("/v1/models", headers={"Authorization": f"Bearer {self.proxy_key}"})
        self.assertEqual(old_r.status, 401)
        new_r = await self.client.get("/v1/models", headers={"Authorization": f"Bearer {new_key}"})
        self.assertEqual(new_r.status, 200)

        self.env_store.delete("LLM_PROXY_ACCESS_KEYS")
        proxy_mod._proxy_authenticator.reload_now()
        open_r = await self.client.get("/v1/models")
        self.assertEqual(open_r.status, 200)


class TestDashboardProxyAuthEndpoints(AioHTTPTestCase):

    async def setUpAsync(self):
        self.tmp = TemporaryDirectory()
        self.cfg = Path(self.tmp.name) / "model_routes.json"
        self.orig_db = proxy_mod.DB_PATH
        self.orig_upstream = proxy_mod.UPSTREAM
        self.orig_router = proxy_mod._model_router
        self.orig_get_routes = dash_srv.get_routes_config_path
        self.orig_get_port = dash_srv.get_active_proxy_port

        proxy_mod.DB_PATH = Path(self.tmp.name) / "telemetry.db"
        proxy_mod.init_db()
        proxy_mod.UPSTREAM = "http://127.0.0.1:9/v1"
        self.router = ModelRouter(config_path=self.cfg)
        self.router.save()
        proxy_mod._model_router = self.router

        self.proxy_srv = TestServer(proxy_mod.create_app())
        await self.proxy_srv.start_server()

        dash_srv.get_routes_config_path = lambda: self.cfg
        dash_srv.get_active_proxy_port = lambda: self.proxy_srv.port
        await super().setUpAsync()

    async def tearDownAsync(self):
        await forwarder_mod.flush_pending_persists()
        dash_srv.get_routes_config_path = self.orig_get_routes
        dash_srv.get_active_proxy_port = self.orig_get_port
        proxy_mod._model_router = self.orig_router
        proxy_mod.UPSTREAM = self.orig_upstream
        proxy_mod.DB_PATH = self.orig_db
        await self.proxy_srv.close()
        self.tmp.cleanup()
        await super().tearDownAsync()

    async def get_application(self):
        return dash_srv.create_app()

    async def test_dashboard_proxy_auth_lifecycle_and_authenticated_reset(self):
        r0 = await self.client.get("/api/proxy/auth")
        self.assertEqual(r0.status, 200)
        self.assertFalse((await r0.json())["enabled"])

        # Generate key -> saved to temp .env
        r1 = await self.client.post("/api/proxy/auth", json={"generate": True})
        self.assertEqual(r1.status, 200)
        d1 = await r1.json()
        self.assertTrue(d1["enabled"])
        self.assertTrue(d1["generated_key"].startswith("sk-proxy-"))
        gen_key = d1["generated_key"]

        # GET /api/proxy/auth must only return masked_key
        r2 = await self.client.get("/api/proxy/auth")
        d2 = await r2.json()
        self.assertTrue(d2["enabled"])
        self.assertNotEqual(d2["masked_key"], gen_key)
        self.assertIn("...", d2["masked_key"])

        # Too-short key rejected with 400
        r3 = await self.client.post("/api/proxy/auth", json={"access_key": "too-short"})
        self.assertEqual(r3.status, 400)

        # Masked echo preserves existing key
        r4 = await self.client.post("/api/proxy/auth", json={"access_key": d2["masked_key"]})
        self.assertEqual(r4.status, 200)
        self.assertEqual(EnvSecretStore(Path(self.tmp.name) / ".env").get("LLM_PROXY_ACCESS_KEYS"), gen_key)

        # Dashboard bridge to auth-protected live proxy succeeds using _proxy_headers()
        proxy_mod._proxy_authenticator.reload_now()
        r5 = await self.client.post("/api/proxy/routes/default/reset-cooldown")
        self.assertEqual(r5.status, 200)
        self.assertTrue((await r5.json()).get("success"))

        # Empty access_key disables auth
        r6 = await self.client.post("/api/proxy/auth", json={"access_key": ""})
        self.assertEqual(r6.status, 200)
        self.assertFalse((await r6.json())["enabled"])


# ── Audit Regressions ───────────────────────────────────────────────────────
class TestAuditRegressionsSync(unittest.TestCase):

    def test_classifier_openai_values_numeric_quota_and_redos(self):
        # FN1/FN2/FN4: full OpenAI dict with type/code + trailing period on 'high'.
        err = classify_upstream_error(400, {
            "error": {
                "message": "Unsupported value: 'reasoning_effort' does not support 'minimal' with this model. Supported values are: 'low', 'medium', and 'high'.",
                "type": "invalid_request_error",
                "param": "reasoning_effort",
                "code": "unsupported_value",
            }
        })
        self.assertEqual(err.kind, "unsupported_value")
        self.assertEqual(err.params, ["reasoning_effort"])
        self.assertEqual(err.supported, ["low", "medium", "high"])

        # FN3: Only the default (1) value is supported -> numeric 1
        err_temp = classify_upstream_error(400, {
            "error": {"message": "Unsupported value: 'temperature' does not support '0.2' with this model. Only the default (1) value is supported."}
        })
        fixes = suggest_fixes(err_temp, {"temperature": 0.2}, set(), "o1")
        self.assertEqual(fixes[0]["action"], "map_values")
        mapped_val = fixes[0]["values"]["0.2"]
        self.assertIsInstance(mapped_val, (int, float))
        self.assertEqual(mapped_val, 1)

        # FP3: quota error with code=model_not_found must return None
        self.assertIsNone(classify_upstream_error(429, {
            "error": {"message": "You exceeded your current quota, please check your plan and billing details.", "code": "model_not_found"}
        }))

        # FP4: 'no such model endpoint' must not classify as model_not_found
        self.assertIsNone(classify_upstream_error(404, "404: no such model endpoint /v1/chat/completions"))

        # Alias ranking
        self.assertEqual(nearest_supported_value("max", ["low", "medium", "xhigh"]), "xhigh")

        # ReDoS resistance on 200 KiB input and 4 KiB whitespace-padded _RE_MODEL_NOT_FOUND input
        t0 = time.perf_counter()
        classify_upstream_error(400, "Unexpected " + ("a " * 100000) + "!")
        classify_upstream_error(400, (" " * 4000) + "not allowed")
        self.assertLess(time.perf_counter() - t0, 0.1)

        # Boolean coercion in suggest_fixes
        err_bool = classify_upstream_error(400, {
            "error": {"message": "Unsupported value: 'store' does not support 'true' with this model. Only the default (false) value is supported."}
        })
        fixes_bool = suggest_fixes(err_bool, {"store": True}, set(), "o3")
        self.assertIs(fixes_bool[0]["values"]["true"], False)

    def test_env_bom_inline_comments_external_env_and_explicit_save(self):
        parsed = parse_env_text("\ufeffFOO=bar\nQUOTED=\"hello # world\" # trailing comment\n")
        self.assertEqual(parsed["FOO"], "bar")
        self.assertEqual(parsed["QUOTED"], "hello # world")

        with TemporaryDirectory() as td:
            cfg = Path(td) / "model_routes.json"
            os.environ["EXT_ONLY_TEST_KEY"] = "secret-from-os-env"
            try:
                router = ModelRouter(config_path=cfg)
                router.update_from_dict({
                    "routes": [{"id": "ext", "name": "Ext", "pattern": ".*", "upstream_url": "http://u/v1", "api_key_env": "EXT_ONLY_TEST_KEY"}]
                })
                self.assertEqual(router.get_rule("ext").api_key, "secret-from-os-env")
                router.save()
                env_file = Path(td) / ".env"
                self.assertFalse(env_file.exists() and "EXT_ONLY_TEST_KEY" in env_file.read_text(encoding="utf-8"))
            finally:
                os.environ.pop("EXT_ONLY_TEST_KEY", None)

            reloaded = ModelRouter(config_path=cfg)
            self.assertEqual(reloaded.to_dict(mask_keys=True)["routes"][0]["api_key_env"], "EXT_ONLY_TEST_KEY")

            explicit = Path(td) / "explicit.json"
            self.assertTrue(ModelRouter().save(explicit))
            self.assertTrue(explicit.exists())

    def test_microsecond_learned_merge_deleted_route_and_bool_map_values(self):
        rw = CompiledRewriter(normalize_rewrites([{"param": "flag", "action": "map_values", "values": {"true": False}}]))
        out, fired = rw.apply({"model": "m", "flag": True}, "m")
        self.assertIs(out["flag"], False)
        self.assertEqual(len(fired), 1)

        with TemporaryDirectory() as td:
            cfg = Path(td) / "model_routes.json"
            router = ModelRouter(config_path=cfg)
            router.update_from_dict({
                "routes": [{"id": "r1", "name": "R1", "pattern": ".*", "upstream_url": "http://u/v1"}]
            })
            router.save()
            snap = router.to_dict(mask_keys=True)["snapshot_at"]
            time.sleep(0.02)
            # Learn a rule milliseconds after snapshot_at (same whole second)
            router.learn_rewrites("r1", [{"param": "reasoning_effort", "action": "allow", "models": "^m$"}], evidence="err")
            # User save without the auto rule should still preserve the newly learned rule
            router.update_from_dict({
                "snapshot_at": snap,
                "routes": [{"id": "r1", "name": "R1", "pattern": ".*", "upstream_url": "http://u/v1", "request_rewrites": []}],
            })
            self.assertEqual(len(router.get_rule("r1").request_rewrites), 1)

            # Deleting route in memory then running _merge_learned_into_disk must not crash or resurrect
            router.update_from_dict({"routes": []})
            router.save()
            router._merge_learned_into_disk("r1", [{"param": "x", "action": "drop"}])
            self.assertEqual(json.loads(cfg.read_text(encoding="utf-8"))["routes"], [])


class TestAuditRegressionsAsync(AioHTTPTestCase):

    async def setUpAsync(self):
        self.mff_hits = []
        self.einfra_hits = []
        self.fast_hits = []

        async def mff(request):
            body = await request.json()
            self.mff_hits.append(body.get("model"))
            if body.get("model") in ("only-on-einfra", "nowhere-model"):
                return web.json_response({"error": {"message": f"Invalid model name passed in model={body.get('model')}"}}, status=400)
            return web.json_response({"choices": [{"message": {"role": "assistant", "content": "mff"}}]})

        async def einfra(request):
            body = await request.json()
            self.einfra_hits.append(body.get("model"))
            if body.get("model") == "nowhere-model":
                return web.json_response({"error": {"message": "Invalid model name passed in model=nowhere-model"}}, status=400)
            return web.json_response({"choices": [{"message": {"role": "assistant", "content": "einfra"}}]})

        async def fast(request):
            body = await request.json()
            self.fast_hits.append(body.get("model"))
            return web.json_response({"choices": [{"message": {"role": "assistant", "content": "fast"}}]})

        self.mff_srv = TestServer(web.Application())
        self.mff_srv.app.router.add_post("/v1/chat/completions", mff)
        await self.mff_srv.start_server()

        self.einfra_srv = TestServer(web.Application())
        self.einfra_srv.app.router.add_post("/v1/chat/completions", einfra)
        await self.einfra_srv.start_server()

        self.fast_srv = TestServer(web.Application())
        self.fast_srv.app.router.add_post("/v1/chat/completions", fast)
        await self.fast_srv.start_server()

        self.tmp = TemporaryDirectory()
        self.cfg = Path(self.tmp.name) / "model_routes.json"
        self.router = ModelRouter(config_path=self.cfg)
        no_retry = {"enabled": False, "max_retries": 0}
        self.router.update_from_dict({
            "default_route": {"name": "e-INFRA", "upstream_url": f"http://127.0.0.1:{self.einfra_srv.port}/v1", "priority": 0, "retry_policy": no_retry},
            "routes": [{"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": f"http://127.0.0.1:{self.mff_srv.port}/v1", "priority": 0, "retry_policy": no_retry}],
        })
        self.router.save()
        await super().setUpAsync()

    async def tearDownAsync(self):
        await forwarder_mod.flush_pending_persists()
        await self.mff_srv.close()
        await self.einfra_srv.close()
        await self.fast_srv.close()
        self.tmp.cleanup()
        await super().tearDownAsync()

    async def get_application(self):
        app = web.Application()
        forwarder_mod.set_forwarder_globals(self.router, "http://unused/v1", "upstream_session", 0, lambda m: None)
        app.router.add_route("*", "/v1/{tail:.*}", forwarder_mod.handle_proxy)
        return app

    async def test_half_open_canary_released_after_model_not_found_cascade(self):
        mff = self.router.get_rule("mff")
        for _ in range(3):
            mff.mark_outage_failure(reason="boom")
        mff._cooldown_until = time.monotonic() - 1.0
        self.assertEqual(mff.get_circuit_state(), "HALF_OPEN")

        # Force mff to be selected first for this probe
        self.router._rr_counters[0] = 1
        r = await self.client.post("/v1/chat/completions", json={"model": "only-on-einfra", "messages": []})
        self.assertEqual(r.status, 200)
        self.assertFalse(mff._canary_in_flight)

        self.mff_hits.clear()
        self.einfra_hits.clear()
        for _ in range(6):
            ok = await self.client.post("/v1/chat/completions", json={"model": "glm-5.3-flash", "messages": []})
            self.assertEqual(ok.status, 200)
        self.assertEqual(len(self.mff_hits), 3)
        self.assertEqual(len(self.einfra_hits), 3)

    async def test_spillover_parity_and_negative_model_cache(self):
        no_retry = {"enabled": False, "max_retries": 0}
        self.router.update_from_dict({
            "default_route": {"name": "e-INFRA", "upstream_url": f"http://127.0.0.1:{self.einfra_srv.port}/v1", "priority": 0, "retry_policy": no_retry},
            "routes": [
                {"id": "fast", "name": "Fast", "pattern": ".*", "upstream_url": f"http://127.0.0.1:{self.fast_srv.port}/v1", "priority": 10, "max_concurrent": 1, "retry_policy": no_retry},
                {"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": f"http://127.0.0.1:{self.mff_srv.port}/v1", "priority": 0, "retry_policy": no_retry},
            ],
        })
        fast_rule = self.router.get_rule("fast")
        fast_rule.limiter._active_count = 1  # saturate higher-priority tier
        try:
            for _ in range(6):
                r = await self.client.post("/v1/chat/completions", json={"model": "glm-5.3-flash", "messages": []})
                self.assertEqual(r.status, 200)
            self.assertEqual(len(self.mff_hits), 3)
            self.assertEqual(len(self.einfra_hits), 3)
            self.assertEqual(len(self.fast_hits), 0)
        finally:
            fast_rule.limiter._active_count = 0

        # Negative model cache: mff rejects only-on-einfra at most once across 8 requests
        self.router.update_from_dict({
            "default_route": {"name": "e-INFRA", "upstream_url": f"http://127.0.0.1:{self.einfra_srv.port}/v1", "priority": 0, "retry_policy": no_retry},
            "routes": [{"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": f"http://127.0.0.1:{self.mff_srv.port}/v1", "priority": 0, "retry_policy": no_retry}],
        })
        self.mff_hits.clear()
        self.einfra_hits.clear()
        for _ in range(8):
            r = await self.client.post("/v1/chat/completions", json={"model": "only-on-einfra", "messages": []})
            self.assertEqual(r.status, 200)
        self.assertLessEqual(len(self.mff_hits), 1)
        self.assertEqual(len(self.einfra_hits), 8)

        # If ALL routes reject with model_not_found, return upstream 400 (not 503)
        r_none = await self.client.post("/v1/chat/completions", json={"model": "nowhere-model", "messages": []})
        self.assertEqual(r_none.status, 400)

    async def test_concurrent_half_open_canary_probes_and_preacquired_cleanup(self):
        # 1. Two concurrent select_admission_route calls on a HALF_OPEN route must not admit two canary probes
        no_retry = {"enabled": False, "max_retries": 0}
        self.router.update_from_dict({
            "default_route": {"name": "e-INFRA", "upstream_url": f"http://127.0.0.1:{self.einfra_srv.port}/v1", "priority": 0, "enabled": True, "retry_policy": no_retry},
            "routes": [{"id": "mff", "name": "MFF", "pattern": ".*", "upstream_url": f"http://127.0.0.1:{self.mff_srv.port}/v1", "priority": 10, "max_concurrent": 2, "retry_policy": no_retry}],
        })
        mff = self.router.get_rule("mff")
        for _ in range(3):
            mff.mark_outage_failure(reason="boom")
        mff._cooldown_until = time.monotonic() - 1.0
        self.assertEqual(mff.get_circuit_state(), "HALF_OPEN")

        orig_try = mff.limiter.try_acquire
        async def _slow_try():
            await asyncio.sleep(0.01)
            return await orig_try()
        mff.limiter.try_acquire = _slow_try

        chain = self.router.resolve_chain("glm-5.3-flash")
        (r1, l1, a1), (r2, l2, a2) = await asyncio.gather(
            self.router.select_admission_route(chain),
            self.router.select_admission_route(chain),
        )
        mff.limiter.try_acquire = orig_try
        # Release any acquired slot/canary cleanly
        for res, lim, acq in ((r1, l1, a1), (r2, l2, a2)):
            if acq and lim is not None:
                await lim.release()
            if res and res.canary_probe:
                self.router.release_route_canary(res.route_id)
        admitted_probes = sum(1 for res in (r1, r2) if res is not None and res.canary_probe)
        self.assertEqual(admitted_probes, 1, "Only one concurrent HALF_OPEN canary probe may be admitted")

        # 2. Exception before slot_context on a pre-acquired HALF_OPEN route must not raise UnboundLocalError or leak slot/canary
        class _BoomRewriter:
            def apply(self, payload, model):
                raise RuntimeError("boom before slot_context")

        mff.rewriter = _BoomRewriter()
        mff._cooldown_until = time.monotonic() - 1.0
        try:
            resp = await self.client.post("/v1/chat/completions", json={"model": "glm-5.3-flash", "messages": []})
            self.assertEqual(resp.status, 502)
            self.assertEqual(mff.limiter.active, 0)
            self.assertFalse(mff._canary_in_flight)
        finally:
            mff.rewriter = None


class TestZeroSecretLeakage(AioHTTPTestCase):
    UPSTREAM_SECRET = "sk-live-industry-credit-9988776655443322"
    PROXY_SECRET = "sk-proxy-master-gate-1122334455667788"

    async def setUpAsync(self):
        self.mode = "auth_echo_401"
        self.tlog_lines = []

        async def upstream(request):
            if self.mode == "auth_echo_401":
                return web.json_response(
                    {
                        "error": {
                            "message": f"Incorrect API key provided: {self.UPSTREAM_SECRET}. You can find your API key at https://platform.openai.com/account/api-keys.",
                            "type": "invalid_request_error",
                            "code": "invalid_api_key",
                        }
                    },
                    status=401,
                    headers={"X-Echo-Auth": self.UPSTREAM_SECRET, "Set-Cookie": f"session={self.UPSTREAM_SECRET}"},
                )
            if self.mode == "param_echo_400":
                body = await request.json()
                if "logprobs" in body:
                    return web.json_response(
                        {"error": {"message": f"Unsupported parameter: 'logprobs' for key={self.UPSTREAM_SECRET}"}},
                        status=400,
                    )
                return web.json_response({"choices": [{"message": {"role": "assistant", "content": "repaired"}}]})
            if self.mode == "conn_url_leak":
                raise ConnectionResetError(
                    f"Cannot connect to https://user:{self.UPSTREAM_SECRET}@host/v1?api_key={self.UPSTREAM_SECRET}"
                )
            return web.json_response({"ok": True})

        self.srv = TestServer(web.Application())
        self.srv.app.router.add_post("/v1/chat/completions", upstream)
        await self.srv.start_server()

        self.tmp = TemporaryDirectory()
        self.cfg = Path(self.tmp.name) / "model_routes.json"
        self.env_file = Path(self.tmp.name) / ".env"
        self.logger_file = Path(self.tmp.name) / "payloads.jsonl"
        self.db_path = Path(self.tmp.name) / "telemetry.db"

        EnvSecretStore(self.env_file).set("LLM_PROXY_ACCESS_KEYS", f"test:{self.PROXY_SECRET}")

        self.orig_db = proxy_mod.DB_PATH
        self.orig_telemetry_db = telemetry_db_mod.DB_PATH
        self.orig_upstream = proxy_mod.UPSTREAM
        self.orig_router = proxy_mod._model_router
        self.orig_logger_file = inspector_mod.LOGGER_FILE
        self.orig_raw_enabled = inspector_mod._raw_logging_enabled
        self.orig_tlog = proxy_mod._tlog

        proxy_mod.DB_PATH = self.db_path
        telemetry_db_mod.DB_PATH = self.db_path
        proxy_mod.init_db()
        proxy_mod.UPSTREAM = f"http://127.0.0.1:{self.srv.port}/v1"
        inspector_mod.LOGGER_FILE = self.logger_file
        inspector_mod._raw_logging_enabled = True

        self.router = ModelRouter(config_path=self.cfg)
        self.router.update_from_dict({
            "default_route": {
                "name": "e-INFRA",
                "upstream_url": f"http://127.0.0.1:{self.srv.port}/v1",
                "api_key": self.UPSTREAM_SECRET,
                "priority": 0,
                "enabled": True,
                "retry_policy": {"enabled": False, "max_retries": 0},
                "circuit_breaker": {"enabled": True, "consecutive_failures_threshold": 1, "outage_cooldown_seconds": 60},
            },
            "routes": [],
        })
        self.router.save()
        proxy_mod._model_router = self.router
        await super().setUpAsync()

    async def tearDownAsync(self):
        await forwarder_mod.flush_pending_persists()
        proxy_mod._model_router = self.orig_router
        proxy_mod.UPSTREAM = self.orig_upstream
        proxy_mod.DB_PATH = self.orig_db
        telemetry_db_mod.DB_PATH = self.orig_telemetry_db
        inspector_mod.LOGGER_FILE = self.orig_logger_file
        inspector_mod._raw_logging_enabled = self.orig_raw_enabled
        await self.srv.close()
        self.tmp.cleanup()
        await super().tearDownAsync()

    async def get_application(self):
        app = proxy_mod.create_app()
        tlog_capture = lambda msg: self.tlog_lines.append(msg)
        self.router.set_tlog(tlog_capture)
        inspector_mod.set_admin_router(self.router, proxy_mod.DEFAULT_UPSTREAM, tlog_capture)
        forwarder_mod.set_forwarder_globals(
            self.router, proxy_mod.DEFAULT_UPSTREAM, proxy_mod.UPSTREAM_SESSION_KEY,
            0, tlog_capture, authenticator=proxy_mod._proxy_authenticator,
        )
        return app

    def _assert_no_secrets(self, text: str, context: str):
        self.assertNotIn(self.UPSTREAM_SECRET, text, f"UPSTREAM_SECRET leaked in {context}")
        self.assertNotIn(self.PROXY_SECRET, text, f"PROXY_SECRET leaked in {context}")

    def _dump_db_strings(self) -> str:
        conn = sqlite3.connect(str(self.db_path))
        try:
            chunks = []
            for tbl in ("api_calls", "proxy_calls"):
                for row in conn.execute(f"SELECT * FROM {tbl}").fetchall():
                    chunks.append(" ".join(str(x) for x in row if x is not None))
            return "\n".join(chunks)
        finally:
            conn.close()

    async def test_401_key_echo_never_leaks_to_logs_db_raw_inspector_or_client(self):
        self.mode = "auth_echo_401"
        resp = await self.client.post(
            "/v1/chat/completions",
            json={"model": "glm-5.3-flash", "messages": [{"role": "user", "content": "hi"}]},
            headers={"Authorization": f"Bearer {self.PROXY_SECRET}"},
        )
        self.assertEqual(resp.status, 401)
        body_text = await resp.text()
        self._assert_no_secrets(body_text, "401 response body")
        self._assert_no_secrets(" ".join(f"{k}:{v}" for k, v in resp.headers.items()), "401 response headers")
        self.assertIn("[REDACTED]", body_text)
        self._assert_no_secrets("\n".join(self.tlog_lines), "_tlog output")
        self._assert_no_secrets(self._dump_db_strings(), "SQLite DB")
        raw_jsonl = self.logger_file.read_text(encoding="utf-8") if self.logger_file.exists() else ""
        self._assert_no_secrets(raw_jsonl, "raw payloads.jsonl")

    async def test_learned_rewrite_evidence_and_circuit_reason_scrub_secrets(self):
        # 1. Self-healing 400 error echoing secret must scrub evidence in model_routes.json
        self.mode = "param_echo_400"
        r1 = await self.client.post(
            "/v1/chat/completions",
            json={"model": "glm-5.3-flash", "messages": [], "logprobs": True},
            headers={"Authorization": f"Bearer {self.PROXY_SECRET}"},
        )
        self.assertEqual(r1.status, 200)
        await forwarder_mod.flush_pending_persists()
        routes_disk = self.cfg.read_text(encoding="utf-8")
        self._assert_no_secrets(routes_disk, "model_routes.json learned evidence")
        self._assert_no_secrets("\n".join(self.tlog_lines), "_tlog after self-healing")

        # 2. Connection error containing userinfo + ?api_key= secret must scrub cooldown_reason, 502, DB, and logs
        import aiohttp as _aiohttp
        orig_req = _aiohttp.ClientSession.request
        def _boom_req(sess, method, url, *args, **kwargs):
            if str(url).startswith(f"http://127.0.0.1:{self.srv.port}"):
                raise _aiohttp.ClientConnectionError(
                    f"Cannot connect to https://user:{self.UPSTREAM_SECRET}@host/v1?api_key={self.UPSTREAM_SECRET}"
                )
            return orig_req(sess, method, url, *args, **kwargs)
        _aiohttp.ClientSession.request = _boom_req
        try:
            r2 = await self.client.post(
                "/v1/chat/completions",
                json={"model": "glm-5.3-flash", "messages": []},
                headers={"Authorization": f"Bearer {self.PROXY_SECRET}"},
            )
        finally:
            _aiohttp.ClientSession.request = orig_req
        self.assertEqual(r2.status, 502)
        self._assert_no_secrets(await r2.text(), "502 response body")
        routes_api = await self.client.get("/v1/routes", headers={"Authorization": f"Bearer {self.PROXY_SECRET}"})
        self.assertEqual(routes_api.status, 200)
        self._assert_no_secrets(await routes_api.text(), "GET /v1/routes cooldown_reason")
        self._assert_no_secrets("\n".join(self.tlog_lines), "_tlog after conn error")
        self._assert_no_secrets(self._dump_db_strings(), "SQLite DB after conn error")

    def test_redact_secrets_patterns_and_env_var_name_preservation(self):
        register_secret("my-custom-8ch-key")
        sample = (
            "api_key_env=LLM_PROXY_KEY_ROUTE_ABC "
            "Authorization: Bearer abcdefgh12345678 "
            "Basic dXNlcjpwYXNzd29yZA== "
            "AIzaSyDummyGoogleKey123456789012345 "
            "gsk_groqSecretToken1234567890 "
            "hf_huggingFaceSecret12345678 "
            "https://u:p%40ss@example.com/v1?api_key=my-custom-8ch-key "
            "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signature1234"
        )
        redacted = redact_secrets(sample)
        self.assertIn("api_key_env=LLM_PROXY_KEY_ROUTE_ABC", redacted)
        for leaked in (
            "abcdefgh12345678", "dXNlcjpwYXNzd29yZA==", "AIzaSyDummyGoogleKey123456789012345",
            "gsk_groqSecretToken1234567890", "hf_huggingFaceSecret12345678",
            "p%40ss", "my-custom-8ch-key", "signature1234",
        ):
            self.assertNotIn(leaked, redacted)


if __name__ == "__main__":
    unittest.main()
