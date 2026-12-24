# -*- coding: utf-8 -*-
"""
Model Route Configuration & .env Secret Sync for the on-demand Dashboard.

Runtime routing, concurrency limiting, circuit breaking, and self-healing rewrites
are handled by Rust `llm-proxy`. This module provides lightweight config CRUD,
regex preview resolution, and .env secret management for `dashboard/server.py`.
"""

import json
import os
import re
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from dashboard.env_secrets import (
        EnvSecretStore,
        default_env_path_for,
        route_key_env_name,
        is_valid_env_name,
        MANAGED_KEY_PREFIX,
        register_secret,
        redact_secrets,
    )
except ImportError:
    from env_secrets import (
        EnvSecretStore,
        default_env_path_for,
        route_key_env_name,
        is_valid_env_name,
        MANAGED_KEY_PREFIX,
        register_secret,
        redact_secrets,
    )

DEFAULT_UPSTREAM_URL = "https://llm.ai.e-infra.cz/v1"

DEFAULT_ROUTE_TIMEOUT: Dict[str, float] = {
    "connect": 10.0,
    "first_byte": 25.0,
    "sock_read": 300.0,
    "total": 600.0,
}

DEFAULT_RETRY_POLICY: Dict[str, Any] = {
    "enabled": True,
    "max_retries": 3,
    "mode": "immediate",
    "retry_on_status": [429, 502, 503, 504, 529],
    "retry_on_body_patterns": [
        "rate limit", "rate_limit", "rate_limit_exceeded",
        "api limit", "api_limit", "api limit exceeded", "limit exceeded",
        "please retry", "retry later", "try again", "overloaded", "capacity",
        "too many requests", "resource exhausted", "quota exceeded", "temporarily unavailable",
        "max_parallel_requests", "concurrency limit",
        "no response was returned", "no response returned", "sorry, no response",
        "server disconnected", "connection closed", "empty response",
    ],
    "retry_on_empty": True,
    "retry_on_disconnect": True,
    "retry_on_timeout": False,
    "max_retry_after_seconds": 10.0,
}

DEFAULT_CIRCUIT_BREAKER: Dict[str, Any] = {
    "enabled": True,
    "consecutive_failures_threshold": 3,
    "quota_cooldown_seconds": 1800.0,
    "outage_cooldown_seconds": 300.0,
    "backoff_multiplier": 1.5,
    "max_cooldown_seconds": 7200.0,
}

VALID_ACTIONS = ("allow", "rename", "map_values", "set", "drop")


# ── Rewrite Schema Normalization ─────────────────────────────────────────────
def normalize_rewrite_rule(rule: Any) -> Optional[Dict[str, Any]]:
    """Validate and normalize a single rewrite rule dict. Returns None if invalid."""
    if not isinstance(rule, dict):
        return None
    param = str(rule.get("param") or "").strip()
    action = str(rule.get("action") or "").strip().lower()
    if not param or action not in VALID_ACTIONS:
        return None
    root = param.split(".", 1)[0]
    source = "auto" if str(rule.get("source", "manual")).lower() == "auto" else "manual"
    if root in ("model",) and not (source != "auto" and action in ("set", "map_values")):
        return None

    out: Dict[str, Any] = {
        "id": str(rule.get("id") or f"rw_{uuid.uuid4().hex[:8]}"),
        "enabled": bool(rule.get("enabled", True)),
        "param": param,
        "action": action,
        "models": (str(rule["models"]).strip() or None) if rule.get("models") else None,
        "source": "auto" if str(rule.get("source", "manual")).lower() == "auto" else "manual",
    }
    if action == "rename":
        to = str(rule.get("to") or "").strip()
        if not to or to == param:
            return None
        out["to"] = to
    elif action == "map_values":
        vals = rule.get("values")
        if not isinstance(vals, dict) or not vals:
            return None
        out["values"] = {str(k): v for k, v in vals.items()}
    elif action == "set":
        if "value" not in rule:
            return None
        out["value"] = rule.get("value")

    if out["models"]:
        try:
            re.compile(out["models"])
        except re.error:
            return None

    for meta in ("note", "learned_at", "evidence", "hits", "last_applied"):
        if meta in rule and rule[meta] is not None:
            out[meta] = rule[meta]
    if "hits" in out:
        try:
            out["hits"] = max(0, int(out["hits"]))
        except (TypeError, ValueError):
            out["hits"] = 0
    if isinstance(out.get("evidence"), str):
        out["evidence"] = out["evidence"][:400]
    return out


def normalize_rewrites(rules: Any) -> List[Dict[str, Any]]:
    if not isinstance(rules, list):
        return []
    out, seen_ids = [], set()
    for r in rules:
        n = normalize_rewrite_rule(r)
        if not n:
            continue
        if n["id"] in seen_ids:
            n["id"] = f"rw_{uuid.uuid4().hex[:8]}"
        seen_ids.add(n["id"])
        out.append(n)
    return out


def rule_signature(rule: Dict[str, Any]) -> Tuple:
    """Identity of a rule's *effect*, used to deduplicate learned rules."""
    extra = None
    if rule.get("action") == "rename":
        extra = rule.get("to")
    elif rule.get("action") == "map_values":
        extra = tuple(sorted((str(k), str(v)) for k, v in (rule.get("values") or {}).items()))
    elif rule.get("action") == "set":
        extra = repr(rule.get("value"))
    return (rule.get("param"), rule.get("action"), rule.get("models") or None, extra)


# ── Policy & Key Helpers ─────────────────────────────────────────────────────
def normalize_timeout(timeout: Optional[Dict[str, Any]]) -> Dict[str, float]:
    """Ensure timeout dict has valid schema, proper types, and sensible defaults."""
    merged = dict(DEFAULT_ROUTE_TIMEOUT)
    if not isinstance(timeout, dict):
        return merged
    for k in ("connect", "first_byte", "sock_read", "total"):
        if k in timeout and timeout[k] is not None:
            try:
                merged[k] = max(0.5, float(timeout[k]))
            except (ValueError, TypeError):
                pass
    return merged


def normalize_retry_policy(policy: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Ensure retry policy dict has valid schema, proper types, and sensible defaults."""
    merged = dict(DEFAULT_RETRY_POLICY)
    if not isinstance(policy, dict):
        return merged
    for k, v in policy.items():
        merged[k] = v

    try:
        merged["max_retries"] = max(0, int(merged.get("max_retries", 3)))
    except (ValueError, TypeError):
        merged["max_retries"] = 3

    merged["enabled"] = bool(merged.get("enabled", True)) and (merged["max_retries"] > 0)
    mode_raw = str(merged.get("mode", "")).lower().strip()
    merged["mode"] = mode_raw if mode_raw in ("linear", "exponential", "immediate") else "immediate"
    merged["retry_on_empty"] = bool(merged.get("retry_on_empty", True))
    merged["retry_on_disconnect"] = bool(merged.get("retry_on_disconnect", True))
    merged["retry_on_timeout"] = bool(merged.get("retry_on_timeout", False))

    if not isinstance(merged.get("retry_on_status"), (list, set, tuple)):
        merged["retry_on_status"] = [429, 502, 503, 504, 529]
    else:
        try:
            merged["retry_on_status"] = [int(s) for s in merged["retry_on_status"]]
        except (ValueError, TypeError):
            merged["retry_on_status"] = [429, 502, 503, 504, 529]

    if not isinstance(merged.get("retry_on_body_patterns"), list):
        merged["retry_on_body_patterns"] = list(DEFAULT_RETRY_POLICY["retry_on_body_patterns"])
    else:
        user_pats = [str(p).strip().lower() for p in merged["retry_on_body_patterns"] if str(p).strip()]
        for dp in DEFAULT_RETRY_POLICY["retry_on_body_patterns"]:
            if dp.lower() not in user_pats:
                user_pats.append(dp.lower())
        merged["retry_on_body_patterns"] = user_pats

    try:
        merged["max_retry_after_seconds"] = max(0.0, float(merged.get("max_retry_after_seconds", 10.0)))
    except (ValueError, TypeError):
        merged["max_retry_after_seconds"] = 10.0

    return merged


def normalize_circuit_breaker(cb: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Ensure circuit breaker configuration has valid schema, proper types, and sensible defaults."""
    merged = dict(DEFAULT_CIRCUIT_BREAKER)
    if not isinstance(cb, dict):
        return merged
    for k, v in cb.items():
        merged[k] = v

    merged["enabled"] = bool(merged.get("enabled", True))
    try:
        merged["consecutive_failures_threshold"] = max(1, int(merged.get("consecutive_failures_threshold", 3)))
    except (ValueError, TypeError):
        merged["consecutive_failures_threshold"] = 3

    for sec_field in ("quota_cooldown_seconds", "outage_cooldown_seconds", "max_cooldown_seconds"):
        try:
            merged[sec_field] = max(1.0, float(merged.get(sec_field, DEFAULT_CIRCUIT_BREAKER[sec_field])))
        except (ValueError, TypeError):
            merged[sec_field] = DEFAULT_CIRCUIT_BREAKER[sec_field]

    try:
        merged["backoff_multiplier"] = max(1.0, float(merged.get("backoff_multiplier", 1.5)))
    except (ValueError, TypeError):
        merged["backoff_multiplier"] = 1.5

    return merged


def mask_api_key(key: Optional[str]) -> Optional[str]:
    """Return a masked representation of an API key for safe display and logging."""
    if not key:
        return None
    key_str = str(key).strip()
    if not key_str:
        return None
    if len(key_str) > 10:
        return f"{key_str[:4]}...{key_str[-4:]}"
    return "***"


_MASKED_KEY_RE = re.compile(r"^(?:.{4}\.\.\..{4}|\*\*\*)$")


def _looks_masked(value: Optional[str]) -> bool:
    return bool(value) and bool(_MASKED_KEY_RE.match(str(value).strip()))


def _offline_limiter_stats(max_concurrent: int, slot_cooldown_ms: int, max_rpm: int) -> Dict[str, Any]:
    return {
        "max_concurrent": max_concurrent,
        "active": 0,
        "queued": 0,
        "slot_cooldown_ms": slot_cooldown_ms,
        "max_rpm": max_rpm,
        "current_rpm": 0,
        "total_admitted": 0,
        "total_queued": 0,
        "total_retries_429": 0,
        "total_retries_attempted": 0,
        "total_retries_absorbed": 0,
        "total_retries_failed": 0,
        "peak_active": 0,
    }


@dataclass
class RouteResolutionResult:
    route_id: Optional[str]
    route_name: str
    upstream_url: str
    is_default: bool = False
    pattern_matched: Optional[str] = None
    max_concurrent: int = 4
    slot_cooldown_ms: int = 50
    max_rpm: int = -1
    timeout: Optional[Dict[str, float]] = None
    fallback_upstream_url: Optional[str] = None
    retry_policy: Optional[Dict[str, Any]] = None
    circuit_breaker: Optional[Dict[str, Any]] = None
    api_key: Optional[str] = None
    priority: int = 10
    strategy: str = "inherit"
    exclude_pattern: Optional[str] = None
    is_cooling_down: bool = False
    cooldown_remaining: float = 0.0
    circuit_state: str = "CLOSED"
    canary_probe: bool = False


class ModelRouteRule:
    def __init__(
        self,
        id: str,
        name: str,
        pattern: str,
        upstream_url: str,
        api_key: Optional[str] = None,
        enabled: bool = True,
        priority: int = 10,
        max_concurrent: int = 4,
        slot_cooldown_ms: int = 50,
        max_rpm: int = -1,
        timeout: Optional[Dict[str, Any]] = None,
        fallback_upstream_url: Optional[str] = None,
        retry_policy: Optional[Dict[str, Any]] = None,
        circuit_breaker: Optional[Dict[str, Any]] = None,
        strategy: str = "inherit",
        exclude_pattern: Optional[str] = None,
        is_default: bool = False,
        api_key_env: Optional[str] = None,
        request_rewrites: Optional[List[Dict[str, Any]]] = None,
        upstream_model: Optional[str] = None,
    ):
        self.id = str(id) if id else f"route_{uuid.uuid4().hex[:8]}"
        self.api_key_env = str(api_key_env).strip() if is_valid_env_name(api_key_env) else None
        self.request_rewrites: List[Dict[str, Any]] = normalize_rewrites(request_rewrites)
        self.name = str(name).strip() if name else "Custom Route"
        self.pattern = str(pattern).strip() if pattern is not None else ".*"
        self.upstream_url = str(upstream_url).strip().rstrip("/")
        self.api_key = str(api_key).strip() if api_key and str(api_key).strip() else None
        register_secret(self.api_key)
        self._secret_dirty: bool = bool(self.api_key and not self.api_key_env)
        self.enabled = bool(enabled)
        self.priority = int(priority)
        self.strategy = str(strategy).strip().lower() if strategy else "inherit"
        self.max_concurrent = max(1, int(max_concurrent))
        self.slot_cooldown_ms = max(0, int(slot_cooldown_ms))
        self.max_rpm = int(max_rpm) if max_rpm is not None else -1
        self.timeout = normalize_timeout(timeout)
        self.fallback_upstream_url = str(fallback_upstream_url).strip().rstrip("/") if fallback_upstream_url else None
        self.retry_policy = normalize_retry_policy(retry_policy)
        self.circuit_breaker = normalize_circuit_breaker(circuit_breaker)
        self.exclude_pattern = str(exclude_pattern).strip() if exclude_pattern and str(exclude_pattern).strip() else None
        self.upstream_model = str(upstream_model).strip() if upstream_model and str(upstream_model).strip() else None
        self.is_default = bool(is_default) or (self.id == "default")

        self._compiled: Optional[re.Pattern] = None
        self._compiled_exclude: Optional[re.Pattern] = None
        self._compile_regex()

    def set_rewrites(self, rules: Optional[List[Dict[str, Any]]]) -> None:
        self.request_rewrites = normalize_rewrites(rules)

    def is_catch_all(self) -> bool:
        return not self.pattern or self.pattern == ".*"

    def accepts_modelless(self) -> bool:
        return self.enabled and self.is_catch_all()

    def _compile_regex(self) -> None:
        if not self.pattern or self.pattern == ".*":
            self._compiled = None
        else:
            try:
                self._compiled = re.compile(self.pattern, re.IGNORECASE)
            except re.error as e:
                print(f"[ModelRouter] Invalid regex pattern '{self.pattern}' for rule '{self.name}': {e}", file=sys.stderr)
                self._compiled = None

        if not self.exclude_pattern:
            self._compiled_exclude = None
        else:
            try:
                self._compiled_exclude = re.compile(self.exclude_pattern, re.IGNORECASE)
            except re.error as e:
                print(f"[ModelRouter] Invalid exclude regex pattern '{self.exclude_pattern}' for rule '{self.name}': {e}", file=sys.stderr)
                self._compiled_exclude = None

    def matches(self, model_name: str) -> bool:
        if not self.enabled or not model_name:
            return False
        clean_name = str(model_name).strip()
        if self._compiled_exclude and self._compiled_exclude.search(clean_name):
            return False
        if not self.pattern or self.pattern == ".*":
            return True
        if not self._compiled:
            return False
        return bool(self._compiled.search(clean_name))

    def to_config_dict(self) -> Dict[str, Any]:
        """Dictionary suitable for persisting to model_routes.json (secrets stay in .env)."""
        return {
            "id": self.id,
            "name": self.name,
            "pattern": self.pattern,
            "upstream_url": self.upstream_url,
            "api_key_env": self.api_key_env,
            "enabled": self.enabled,
            "priority": self.priority,
            "max_concurrent": self.max_concurrent,
            "slot_cooldown_ms": self.slot_cooldown_ms,
            "max_rpm": self.max_rpm,
            "timeout": self.timeout,
            "fallback_upstream_url": self.fallback_upstream_url,
            "retry_policy": self.retry_policy,
            "circuit_breaker": self.circuit_breaker,
            "exclude_pattern": self.exclude_pattern,
            "upstream_model": self.upstream_model,
            "request_rewrites": [dict(r) for r in self.request_rewrites],
            "is_default": self.is_default,
        }

    def to_dict(self, mask_keys: bool = False) -> Dict[str, Any]:
        """Dictionary for dashboard API responses."""
        return {
            "id": self.id,
            "name": self.name,
            "pattern": self.pattern,
            "upstream_url": self.upstream_url,
            "api_key": mask_api_key(self.api_key) if mask_keys else self.api_key,
            "api_key_env": self.api_key_env,
            "has_api_key": bool(self.api_key),
            "enabled": self.enabled,
            "priority": self.priority,
            "strategy": "balanced",
            "max_concurrent": self.max_concurrent,
            "slot_cooldown_ms": self.slot_cooldown_ms,
            "max_rpm": self.max_rpm,
            "timeout": self.timeout,
            "fallback_upstream_url": self.fallback_upstream_url,
            "retry_policy": self.retry_policy,
            "circuit_breaker": self.circuit_breaker,
            "exclude_pattern": self.exclude_pattern,
            "upstream_model": self.upstream_model,
            "request_rewrites": [dict(r) for r in self.request_rewrites],
            "is_default": self.is_default,
            "circuit_state": "CLOSED",
            "is_cooling_down": False,
            "cooldown_remaining_seconds": 0.0,
            "cooldown_reason": None,
            "consecutive_failures": 0,
            "limiter_stats": _offline_limiter_stats(self.max_concurrent, self.slot_cooldown_ms, self.max_rpm),
        }


class ModelRouter:
    """Config-only model router for dashboard CRUD, secret syncing, and route testing."""

    def __init__(self, config_path: Optional[Any] = None, tlog_fn: Optional[Any] = None, env_path: Optional[Any] = None):
        self.config_path = Path(config_path) if config_path else None
        self._tlog_fn: Optional[Any] = (lambda msg: tlog_fn(redact_secrets(str(msg)))) if tlog_fn else None
        self.env_path = Path(env_path) if env_path else default_env_path_for(self.config_path)
        self.secrets = EnvSecretStore(self.env_path)
        self._known_env_names: set = set()
        self._save_lock = threading.RLock()
        self.routing_strategy = "balanced"
        self.default_upstream_url = DEFAULT_UPSTREAM_URL
        self.default_name = "Default Upstream (e-INFRA)"
        self.default_api_key: Optional[str] = None
        self.default_max_concurrent = 4
        self.default_slot_cooldown_ms = 50
        self.default_max_rpm = -1
        self.default_timeout = normalize_timeout(None)
        self.default_fallback_upstream_url = None
        self.default_retry_policy = normalize_retry_policy(None)
        self.default_circuit_breaker = normalize_circuit_breaker(None)
        self.default_rule = ModelRouteRule(
            id="default",
            name=self.default_name,
            pattern=".*",
            upstream_url=self.default_upstream_url,
            api_key=self.default_api_key,
            enabled=True,
            priority=0,
            strategy="inherit",
            max_concurrent=self.default_max_concurrent,
            slot_cooldown_ms=self.default_slot_cooldown_ms,
            max_rpm=self.default_max_rpm,
            timeout=self.default_timeout,
            fallback_upstream_url=self.default_fallback_upstream_url,
            retry_policy=self.default_retry_policy,
            circuit_breaker=self.default_circuit_breaker,
            is_default=True,
        )
        self.rules: List[ModelRouteRule] = [self.default_rule]

        if self.config_path and self.config_path.exists():
            self.load()

    def _resolve_route_key(self, rdata: Dict[str, Any], route_id: str) -> Tuple[Optional[str], Optional[str], bool, bool]:
        raw = rdata.get("api_key")
        raw = str(raw).strip() if raw is not None and str(raw).strip() else None
        env_name = rdata.get("api_key_env")
        env_name = str(env_name).strip() if is_valid_env_name(env_name) else None
        if raw:
            name = env_name or route_key_env_name(route_id)
            self._known_env_names.add(name)
            return raw, name, True, True
        if env_name:
            self._known_env_names.add(env_name)
            val = self.secrets.get(env_name)
            return val, env_name, False, False
        return None, None, False, False

    def _sync_secrets(self, target_secrets: Optional[EnvSecretStore] = None) -> bool:
        store = target_secrets or self.secrets
        all_rules = [r for r in self.rules if not r.is_default and r.id != "default"]
        if self.default_rule:
            all_rules.append(self.default_rule)

        file_keys = store.all_names()
        updates: Dict[str, Optional[str]] = {}
        referenced = set()
        for rule in all_rules:
            if rule.api_key:
                if not rule.api_key_env:
                    rule.api_key_env = route_key_env_name(rule.id)
                if rule._secret_dirty or (rule.api_key_env in file_keys) or (os.environ.get(rule.api_key_env) != rule.api_key):
                    updates[rule.api_key_env] = rule.api_key
            if rule.api_key_env:
                referenced.add(rule.api_key_env)

        for name in file_keys:
            if name.startswith(MANAGED_KEY_PREFIX) and name not in referenced and name in self._known_env_names:
                updates[name] = None
        self._known_env_names |= referenced

        if not updates:
            for rule in all_rules:
                rule._secret_dirty = False
            return True
        ok = store.apply(updates)
        if ok:
            for rule in all_rules:
                rule._secret_dirty = False
        return ok

    def load(self, path: Optional[Any] = None) -> bool:
        target_path = Path(path) if path else self.config_path
        if not target_path or not target_path.exists():
            return False

        try:
            with open(target_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            self.routing_strategy = "balanced"
            def_route = data.get("default_route", {}) or {}
            routes_data = data.get("routes", []) or []
            explicit_def_rule_data = None
            for r in routes_data:
                if r.get("is_default") or r.get("id") == "default":
                    explicit_def_rule_data = r
                    break

            if explicit_def_rule_data:
                def_source = dict(def_route)
                def_source.update(explicit_def_rule_data)
            else:
                def_source = def_route

            needs_migration = False
            def_key, def_key_env, def_migrate, def_dirty = self._resolve_route_key(def_source, "default")
            needs_migration = needs_migration or def_migrate

            self.default_upstream_url = def_source.get("upstream_url", DEFAULT_UPSTREAM_URL).rstrip("/")
            self.default_name = def_source.get("name", "Default Upstream")
            self.default_api_key = def_key
            self.default_max_concurrent = max(1, int(def_source.get("max_concurrent", 4)))
            self.default_slot_cooldown_ms = max(0, int(def_source.get("slot_cooldown_ms", 50)))
            self.default_max_rpm = int(def_source.get("max_rpm", -1)) if def_source.get("max_rpm") is not None else -1
            self.default_timeout = normalize_timeout(def_source.get("timeout"))
            self.default_fallback_upstream_url = def_source.get("fallback_upstream_url")
            self.default_retry_policy = normalize_retry_policy(def_source.get("retry_policy"))
            self.default_circuit_breaker = normalize_circuit_breaker(def_source.get("circuit_breaker"))

            self.default_rule = ModelRouteRule(
                id="default",
                name=self.default_name,
                pattern=def_source.get("pattern", ".*"),
                upstream_url=self.default_upstream_url,
                api_key=self.default_api_key,
                api_key_env=def_key_env,
                enabled=bool(def_source.get("enabled", True)),
                priority=int(def_source.get("priority", 0)),
                max_concurrent=self.default_max_concurrent,
                slot_cooldown_ms=self.default_slot_cooldown_ms,
                max_rpm=self.default_max_rpm,
                timeout=self.default_timeout,
                fallback_upstream_url=self.default_fallback_upstream_url,
                retry_policy=self.default_retry_policy,
                circuit_breaker=self.default_circuit_breaker,
                exclude_pattern=def_source.get("exclude_pattern"),
                request_rewrites=def_source.get("request_rewrites"),
                upstream_model=def_source.get("upstream_model"),
                is_default=True,
            )
            self.default_rule._secret_dirty = def_dirty

            loaded_rules = []
            for r in routes_data:
                r_id = r.get("id")
                if r_id == "default" or r.get("is_default"):
                    continue
                r_id = r_id or f"route_{uuid.uuid4().hex[:8]}"
                key_val, key_env, migrate, dirty = self._resolve_route_key(r, r_id)
                needs_migration = needs_migration or migrate
                rule = ModelRouteRule(
                    id=r_id,
                    name=r.get("name", ""),
                    pattern=r.get("pattern", ""),
                    upstream_url=r.get("upstream_url", DEFAULT_UPSTREAM_URL),
                    api_key=key_val,
                    api_key_env=key_env,
                    enabled=r.get("enabled", True),
                    priority=r.get("priority", 10),
                    max_concurrent=r.get("max_concurrent", 4),
                    slot_cooldown_ms=r.get("slot_cooldown_ms", 50),
                    max_rpm=r.get("max_rpm", -1),
                    timeout=r.get("timeout"),
                    fallback_upstream_url=r.get("fallback_upstream_url"),
                    retry_policy=r.get("retry_policy"),
                    circuit_breaker=r.get("circuit_breaker"),
                    exclude_pattern=r.get("exclude_pattern"),
                    request_rewrites=r.get("request_rewrites"),
                    upstream_model=r.get("upstream_model"),
                    is_default=False,
                )
                rule._secret_dirty = dirty
                loaded_rules.append(rule)

            loaded_rules.sort(key=lambda x: x.priority, reverse=True)
            self.rules = loaded_rules

            if needs_migration and target_path == self.config_path:
                self.save()
            return True
        except Exception as e:
            print(f"[ModelRouter] Error loading configuration from {target_path}: {e}", file=sys.stderr)
            return False

    def save(self, path: Optional[Path] = None) -> bool:
        target_path = Path(path) if path else self.config_path
        if not target_path:
            return False

        with self._save_lock:
            target_store = self.secrets
            if target_store.path is None:
                target_store = EnvSecretStore(default_env_path_for(target_path))
            if not self._sync_secrets(target_store):
                print(
                    f"[ModelRouter] Refusing to save {target_path}: could not write API keys to {target_store.path}",
                    file=sys.stderr,
                )
                return False

            data = {
                "default_route": self.default_rule.to_config_dict(),
                "routes": [r.to_config_dict() for r in self.rules if not r.is_default and r.id != "default"],
            }

            try:
                target_path.parent.mkdir(parents=True, exist_ok=True)
                temp_path = target_path.with_name(f"{target_path.stem}.tmp_{os.getpid()}_{time.time_ns()}.json")
                with open(temp_path, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2)

                try:
                    os.replace(temp_path, target_path)
                except Exception:
                    with open(target_path, "w", encoding="utf-8") as f:
                        json.dump(data, f, indent=2)
                    try:
                        if temp_path.exists():
                            temp_path.unlink(missing_ok=True)
                    except Exception:
                        pass

                if sys.platform != "win32":
                    try:
                        os.chmod(target_path, 0o600)
                    except Exception:
                        pass
                return True
            except Exception as e:
                print(f"[ModelRouter] Error saving configuration to {target_path}: {e}", file=sys.stderr)
                try:
                    with open(target_path, "w", encoding="utf-8") as f:
                        json.dump(data, f, indent=2)
                    return True
                except Exception as e2:
                    print(f"[ModelRouter] Direct fallback save also failed to {target_path}: {e2}", file=sys.stderr)
                    return False

    def _rule_to_result(self, rule: ModelRouteRule) -> RouteResolutionResult:
        return RouteResolutionResult(
            route_id=rule.id,
            route_name=rule.name,
            upstream_url=rule.upstream_url,
            is_default=rule.is_default,
            pattern_matched=rule.pattern,
            exclude_pattern=rule.exclude_pattern,
            max_concurrent=rule.max_concurrent,
            slot_cooldown_ms=rule.slot_cooldown_ms,
            max_rpm=rule.max_rpm,
            timeout=rule.timeout,
            fallback_upstream_url=rule.fallback_upstream_url,
            retry_policy=rule.retry_policy,
            circuit_breaker=rule.circuit_breaker,
            api_key=rule.api_key,
            priority=rule.priority,
            strategy=rule.strategy,
        )

    def all_rules(self) -> List[ModelRouteRule]:
        rules = []
        if self.default_rule:
            rules.append(self.default_rule)
        rules.extend(r for r in self.rules if not r.is_default and r.id != "default")
        return rules

    def resolve_chain(self, model_name: Optional[str]) -> List[RouteResolutionResult]:
        clean_name = str(model_name).strip() if model_name else ""
        if clean_name:
            matched = [r for r in self.all_rules() if r.matches(clean_name)]
        else:
            matched = [r for r in self.all_rules() if r.accepts_modelless()]
        matched.sort(key=lambda x: x.priority, reverse=True)
        return [self._rule_to_result(r) for r in matched]

    def resolve(self, model_name: Optional[str]) -> Optional[RouteResolutionResult]:
        chain = self.resolve_chain(model_name)
        return chain[0] if chain else None

    def get_rule(self, route_id: Optional[str] = None) -> Optional[ModelRouteRule]:
        if not route_id or route_id == "default" or (self.default_rule and self.default_rule.id == route_id):
            return self.default_rule
        for r in self.rules:
            if r.id == route_id:
                return r
        return None

    def get_all_limiters_stats(self) -> Dict[str, Any]:
        routes_stats = []
        for r in self.rules:
            if r.is_default or r.id == "default":
                continue
            routes_stats.append({
                "id": r.id,
                "name": r.name,
                "pattern": r.pattern,
                "exclude_pattern": r.exclude_pattern,
                "upstream_url": r.upstream_url,
                "has_api_key": bool(r.api_key),
                "enabled": r.enabled,
                "is_default": False,
                "max_rpm": r.max_rpm,
                "timeout": r.timeout,
                "fallback_upstream_url": r.fallback_upstream_url,
                "retry_policy": r.retry_policy,
                "circuit_breaker": r.circuit_breaker,
                "circuit_state": "CLOSED",
                "is_cooling_down": False,
                "cooldown_remaining_seconds": 0.0,
                "cooldown_reason": None,
                "consecutive_failures": 0,
                "stats": _offline_limiter_stats(r.max_concurrent, r.slot_cooldown_ms, r.max_rpm),
            })

        def_rule = self.default_rule
        def_max_c = def_rule.max_concurrent if def_rule else self.default_max_concurrent
        def_cd_ms = def_rule.slot_cooldown_ms if def_rule else self.default_slot_cooldown_ms
        def_rpm = def_rule.max_rpm if def_rule else self.default_max_rpm
        return {
            "default": {
                "id": "default",
                "name": def_rule.name if def_rule else self.default_name,
                "pattern": def_rule.pattern if def_rule else ".*",
                "exclude_pattern": def_rule.exclude_pattern if def_rule else None,
                "upstream_url": def_rule.upstream_url if def_rule else self.default_upstream_url,
                "has_api_key": bool(def_rule.api_key if def_rule else self.default_api_key),
                "enabled": def_rule.enabled if def_rule else True,
                "is_default": True,
                "max_rpm": def_rpm,
                "timeout": def_rule.timeout if def_rule else self.default_timeout,
                "fallback_upstream_url": def_rule.fallback_upstream_url if def_rule else self.default_fallback_upstream_url,
                "retry_policy": def_rule.retry_policy if def_rule else self.default_retry_policy,
                "circuit_breaker": def_rule.circuit_breaker if def_rule else DEFAULT_CIRCUIT_BREAKER,
                "circuit_state": "CLOSED",
                "is_cooling_down": False,
                "cooldown_remaining_seconds": 0.0,
                "cooldown_reason": None,
                "consecutive_failures": 0,
                "stats": _offline_limiter_stats(def_max_c, def_cd_ms, def_rpm),
            },
            "routes": routes_stats,
        }

    def to_dict(self, mask_keys: bool = False) -> Dict[str, Any]:
        def_dict = self.default_rule.to_dict(mask_keys=mask_keys)
        custom_dicts = [r.to_dict(mask_keys=mask_keys) for r in self.rules if not r.is_default and r.id != "default"]
        return {
            "routing_strategy": "balanced",
            "snapshot_at": time.time(),
            "env_file": str(self.env_path) if self.env_path else None,
            "default_route": def_dict,
            "routes": custom_dicts,
            "limiters_summary": self.get_all_limiters_stats(),
        }

    def _incoming_key(
        self,
        rdata: Dict[str, Any],
        existing: Optional[ModelRouteRule],
        route_id: str,
        null_clears: bool,
    ) -> Tuple[Optional[str], Optional[str], bool]:
        ex_key = existing.api_key if existing else None
        ex_env = existing.api_key_env if existing else None
        ex_dirty = existing._secret_dirty if existing else False

        env_in = rdata.get("api_key_env") if "api_key_env" in rdata else ex_env
        env_in = str(env_in).strip() if is_valid_env_name(env_in) else None

        if "api_key" in rdata:
            incoming = rdata.get("api_key")
            if incoming is None:
                if null_clears:
                    if env_in and "api_key_env" in rdata and rdata.get("api_key_env"):
                        return self.secrets.get(env_in), env_in, False
                    return None, None, False
                if env_in and env_in != ex_env:
                    return self.secrets.get(env_in), env_in, False
                return ex_key, ex_env, ex_dirty
            s = str(incoming).strip()
            if not s:
                return None, None, False
            if ex_key and s == mask_api_key(ex_key):
                return ex_key, ex_env or env_in, ex_dirty
            if _looks_masked(s):
                env_name = env_in or ex_env or route_key_env_name(route_id)
                return (self.secrets.get(env_name) or ex_key), env_name, False
            return s, env_in or ex_env or route_key_env_name(route_id), True

        if env_in and env_in != ex_env:
            return self.secrets.get(env_in), env_in, False
        return ex_key, ex_env, ex_dirty

    @staticmethod
    def _merge_incoming_rewrites(
        existing: Optional[ModelRouteRule],
        rdata: Dict[str, Any],
        snapshot_at: Optional[float],
    ) -> List[Dict[str, Any]]:
        ex_rules = existing.request_rewrites if existing else []
        if "request_rewrites" not in rdata:
            return [dict(r) for r in ex_rules]
        incoming = normalize_rewrites(rdata.get("request_rewrites"))
        ex_by_id = {r["id"]: r for r in ex_rules}
        for r in incoming:
            ex = ex_by_id.get(r["id"])
            if ex and "hits" in ex:
                r["hits"] = max(int(r.get("hits", 0) or 0), int(ex.get("hits", 0) or 0))
                if ex.get("last_applied"):
                    r["last_applied"] = ex["last_applied"]
        if snapshot_at:
            incoming_ids = {r["id"] for r in incoming}
            incoming_sigs = {rule_signature(r) for r in incoming}
            for r in ex_rules:
                if r.get("source") != "auto" or r["id"] in incoming_ids or rule_signature(r) in incoming_sigs:
                    continue
                learned = r.get("learned_at")
                try:
                    from datetime import datetime as _dt
                    learned_ts = _dt.fromisoformat(str(learned)).timestamp() if learned else 0.0
                except Exception:
                    learned_ts = 0.0
                if learned_ts > float(snapshot_at):
                    incoming.append(dict(r))
        return incoming

    def update_from_dict(self, data: Dict[str, Any]) -> None:
        snapshot_at = data.get("snapshot_at")
        try:
            snapshot_at = float(snapshot_at) if snapshot_at is not None else None
        except (TypeError, ValueError):
            snapshot_at = None

        routes_data = data.get("routes", []) or []
        def_rule_data = None
        for r in routes_data:
            if r.get("id") == "default" or r.get("is_default"):
                def_rule_data = r
                break
        if not def_rule_data and "default_route" in data:
            def_rule_data = data["default_route"]

        if def_rule_data:
            if "upstream_url" in def_rule_data:
                self.default_upstream_url = str(def_rule_data["upstream_url"]).strip().rstrip("/")
                self.default_rule.upstream_url = self.default_upstream_url
            if "name" in def_rule_data:
                self.default_name = str(def_rule_data["name"]).strip()
                self.default_rule.name = self.default_name
            if "pattern" in def_rule_data:
                self.default_rule.pattern = str(def_rule_data["pattern"] or "").strip() or ".*"
            if "exclude_pattern" in def_rule_data:
                self.default_rule.exclude_pattern = str(def_rule_data["exclude_pattern"]).strip() if def_rule_data["exclude_pattern"] else None
            if "enabled" in def_rule_data:
                self.default_rule.enabled = bool(def_rule_data["enabled"])
            if "priority" in def_rule_data and def_rule_data["priority"] is not None:
                self.default_rule.priority = int(def_rule_data["priority"])
            if "api_key" in def_rule_data or "api_key_env" in def_rule_data:
                key, env, def_dirty = self._incoming_key(def_rule_data, self.default_rule, "default", null_clears=True)
                self.default_api_key = key
                self.default_rule.api_key = key
                self.default_rule.api_key_env = env
                self.default_rule._secret_dirty = def_dirty
            if "max_concurrent" in def_rule_data:
                self.default_max_concurrent = max(1, int(def_rule_data["max_concurrent"]))
                self.default_rule.max_concurrent = self.default_max_concurrent
            if "slot_cooldown_ms" in def_rule_data:
                self.default_slot_cooldown_ms = max(0, int(def_rule_data["slot_cooldown_ms"]))
                self.default_rule.slot_cooldown_ms = self.default_slot_cooldown_ms
            if "max_rpm" in def_rule_data:
                self.default_max_rpm = int(def_rule_data["max_rpm"]) if def_rule_data["max_rpm"] is not None else -1
                self.default_rule.max_rpm = self.default_max_rpm
            if "timeout" in def_rule_data:
                self.default_timeout = normalize_timeout(def_rule_data["timeout"])
                self.default_rule.timeout = self.default_timeout
            if "fallback_upstream_url" in def_rule_data:
                self.default_fallback_upstream_url = def_rule_data["fallback_upstream_url"]
                self.default_rule.fallback_upstream_url = self.default_fallback_upstream_url
            if "retry_policy" in def_rule_data:
                self.default_retry_policy = normalize_retry_policy(def_rule_data["retry_policy"])
                self.default_rule.retry_policy = self.default_retry_policy
            if "circuit_breaker" in def_rule_data:
                self.default_circuit_breaker = normalize_circuit_breaker(def_rule_data["circuit_breaker"])
                self.default_rule.circuit_breaker = self.default_circuit_breaker
            if "request_rewrites" in def_rule_data:
                self.default_rule.set_rewrites(self._merge_incoming_rewrites(self.default_rule, def_rule_data, snapshot_at))

            self.default_rule._compile_regex()

        existing_rules_map = {r.id: r for r in self.rules}
        new_custom_rules = []
        for i, r in enumerate(routes_data):
            r_id = r.get("id")
            if r_id == "default" or r.get("is_default"):
                continue

            r_id = r_id or f"route_{uuid.uuid4().hex[:8]}"
            existing = existing_rules_map.get(r_id)

            priority_val = r.get("priority", 100 - i * 10)
            max_c = max(1, int(r.get("max_concurrent", 4)))
            slot_cd = max(0, int(r.get("slot_cooldown_ms", 50)))
            rpm_val = int(r.get("max_rpm", -1)) if r.get("max_rpm") is not None else -1
            api_key_val, api_key_env_val, key_dirty = self._incoming_key(r, existing, r_id, null_clears=False)

            rule = ModelRouteRule(
                id=r_id,
                name=r.get("name", ""),
                pattern=r.get("pattern", ""),
                upstream_url=r.get("upstream_url", self.default_upstream_url),
                api_key=api_key_val,
                api_key_env=api_key_env_val,
                enabled=r.get("enabled", True),
                priority=priority_val,
                max_concurrent=max_c,
                slot_cooldown_ms=slot_cd,
                max_rpm=rpm_val,
                timeout=r.get("timeout"),
                fallback_upstream_url=r.get("fallback_upstream_url"),
                retry_policy=r.get("retry_policy"),
                circuit_breaker=r.get("circuit_breaker"),
                exclude_pattern=r.get("exclude_pattern"),
                request_rewrites=self._merge_incoming_rewrites(existing, r, snapshot_at),
                is_default=False,
            )
            rule._secret_dirty = key_dirty
            new_custom_rules.append(rule)

        new_custom_rules.sort(key=lambda x: x.priority, reverse=True)
        self.rules = new_custom_rules
