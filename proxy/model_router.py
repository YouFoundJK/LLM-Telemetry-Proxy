# -*- coding: utf-8 -*-
"""
Model Router & Upstream Concurrency Manager

High-performance in-memory regex matcher and persistent router configuration.
Routes incoming inference calls dynamically based on model name patterns
and enforces per-route maximum API concurrency limits.
Client API keys pass through directly to the target upstream.
"""

import asyncio
import json
import os
import random
import re
import sys
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from proxy.env_secrets import EnvSecretStore, default_env_path_for, route_key_env_name, is_valid_env_name, MANAGED_KEY_PREFIX, register_secret, redact_secrets
    from proxy.request_rewriter import normalize_rewrites, compile_rewriter, rule_signature, stamp_learned
except ImportError:  # pragma: no cover - flat-module execution
    from env_secrets import EnvSecretStore, default_env_path_for, route_key_env_name, is_valid_env_name, MANAGED_KEY_PREFIX, register_secret, redact_secrets
    from request_rewriter import normalize_rewrites, compile_rewriter, rule_signature, stamp_learned

DEFAULT_UPSTREAM_URL = "https://llm.ai.e-infra.cz/v1"

DEFAULT_ROUTE_TIMEOUT: Dict[str, float] = {
    "connect": 10.0,
    "first_byte": 25.0,
    "sock_read": 300.0,
    "total": 600.0,
}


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


DEFAULT_RETRY_POLICY: Dict[str, Any] = {
    "enabled": True,
    "max_retries": 3,
    "mode": "immediate",  # "immediate" (zero-delay), "linear" (jittered linear), or "exponential" (backoff)
    "retry_on_status": [429, 502, 503, 504, 529],
    "retry_on_body_patterns": [
        "rate limit", "rate_limit", "rate_limit_exceeded",
        "api limit", "api_limit", "api limit exceeded", "limit exceeded",
        "please retry", "retry later", "try again", "overloaded", "capacity",
        "too many requests", "resource exhausted", "quota exceeded", "temporarily unavailable",
        "max_parallel_requests", "concurrency limit",
        "no response was returned", "no response returned", "sorry, no response",
        "server disconnected", "connection closed", "empty response"
    ],
    "retry_on_empty": True,
    "retry_on_disconnect": True,
    "retry_on_timeout": False,
    "max_retry_after_seconds": 10.0,
}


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
    if mode_raw in ("linear", "exponential", "immediate"):
        merged["mode"] = mode_raw
    else:
        merged["mode"] = "immediate"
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


def calculate_retry_delay(
    retry_policy: Optional[Dict[str, Any]],
    attempt: int,
    parsed_after: Optional[float] = None,
) -> float:
    """
    Centralized, DRY calculation of retry delay adhering to policy mode, attempt index,
    jitter distribution, and Retry-After header clamping.
    """
    if not retry_policy:
        return 0.0

    max_retry_after = float(retry_policy.get("max_retry_after_seconds", 10.0))
    mode = str(retry_policy.get("mode", "immediate")).lower()

    if mode == "immediate":
        return 0.0

    if parsed_after is not None and 0.0 <= parsed_after <= max_retry_after:
        return parsed_after

    if mode == "linear":
        base_linear = 0.25 * (attempt + 1)
        jitter = random.uniform(0.05, 0.25)
        return min(max_retry_after, base_linear + jitter)

    # Exponential backoff (default fallback)
    base_exp = 0.5 * (2 ** attempt)
    jitter = random.uniform(0.1, 0.4)
    return min(max_retry_after, base_exp + jitter)


DEFAULT_CIRCUIT_BREAKER: Dict[str, Any] = {
    "enabled": True,
    "consecutive_failures_threshold": 3,
    "quota_cooldown_seconds": 1800.0,   # 30 minutes
    "outage_cooldown_seconds": 300.0,    # 5 minutes
    "backoff_multiplier": 1.5,
    "max_cooldown_seconds": 7200.0,      # 2 hours max
}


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


QUOTA_ERROR_PATTERNS = (
    "quota",
    "free-models-per-day",
    "insufficient_quota",
    "insufficient quota",
    "exceeded your current quota",
    "billing",
    "credit balance",
    "out of credits",
    "zero balance",
    "insufficient funds",
    "monthly quota",
    "daily quota",
    "rate limit exceeded: free-models-per-day",
)


def is_quota_exhaustion(
    status_code: Optional[int] = None,
    body_text_or_json: Optional[Any] = None,
    reason: Optional[str] = None,
) -> Tuple[bool, str]:
    """
    Determine if an HTTP response, error message, or body indicates hard quota or free-tier exhaustion.
    Returns (is_exhausted, detected_reason).
    """
    if status_code == 402:
        return True, "HTTP 402 Payment Required: Quota or credits exhausted"

    text_to_check = []
    if reason:
        text_to_check.append(str(reason))

    if body_text_or_json:
        if isinstance(body_text_or_json, dict):
            err = body_text_or_json.get("error")
            if isinstance(err, dict):
                text_to_check.append(str(err.get("message", "")))
                text_to_check.append(str(err.get("type", "")))
                text_to_check.append(str(err.get("code", "")))
            elif err:
                text_to_check.append(str(err))
            for k in ("message", "detail", "error_description"):
                if k in body_text_or_json and body_text_or_json[k]:
                    text_to_check.append(str(body_text_or_json[k]))
        elif isinstance(body_text_or_json, (str, bytes)):
            raw = body_text_or_json.decode("utf-8", errors="ignore") if isinstance(body_text_or_json, bytes) else body_text_or_json
            text_to_check.append(raw)

    combined = " ".join(text_to_check).lower()
    for pattern in QUOTA_ERROR_PATTERNS:
        if pattern in combined:
            return True, f"Quota exhaustion detected ({pattern})"

    return False, ""


def build_upstream_url(upstream_base: str, path: str) -> str:
    """
    Assemble target upstream URL cleanly, avoiding duplicate '/v1' path segments.
    """
    base = upstream_base.rstrip("/")
    req_path = path if path.startswith("/") else f"/{path}"

    if base.endswith("/v1") and req_path.startswith("/v1/"):
        return f"{base}{req_path[3:]}"
    if base.endswith("/v1") and req_path == "/v1":
        return base
    return f"{base}{req_path}"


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


def apply_upstream_api_key(headers: Dict[str, Any], api_key: Optional[str]) -> Dict[str, Any]:
    """
    If an upstream api_key is configured, replace incoming client Authorization/API-Key headers.
    Returns the modified headers dictionary.
    """
    if not api_key:
        return headers
    key_str = str(api_key).strip()
    if not key_str:
        return headers

    bearer_val = key_str if key_str.lower().startswith("bearer ") else f"Bearer {key_str}"
    for k in list(headers.keys()):
        if str(k).lower() == "authorization":
            del headers[k]
    headers["Authorization"] = bearer_val

    raw_key = key_str[7:].strip() if key_str.lower().startswith("bearer ") else key_str
    for k in list(headers.keys()):
        if str(k).lower() in ("api-key", "x-api-key"):
            headers[k] = raw_key

    return headers


# ── Concurrency & RPM Limiter ────────────────────────────────────────────────
class _SlotContextManager:
    """Async context manager helper for limiter.slot()."""
    def __init__(self, limiter: 'UpstreamConcurrencyLimiter'):
        self.limiter = limiter

    async def __aenter__(self):
        await self.limiter.acquire()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.limiter.release()


class AcquiredSlot:
    """
    Async context manager wrapper for a slot that was either try_acquired or needs normal acquire.
    If already_acquired=True, __aenter__ is a no-op and __aexit__ safely releases the slot.
    """
    def __init__(self, limiter: 'UpstreamConcurrencyLimiter', already_acquired: bool = False):
        self.limiter = limiter
        self.already_acquired = already_acquired

    async def __aenter__(self):
        if not self.already_acquired:
            await self.limiter.acquire()
            self.already_acquired = True
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.already_acquired:
            await self.limiter.release()
            self.already_acquired = False


class UpstreamConcurrencyLimiter:
    """
    Asynchronous concurrency and RPM limiter with strict FIFO queuing, slot cooldown gaps,
    rolling 60-second RPM pacing, and cancellation safety.
    """

    def __init__(
        self,
        max_concurrent: int = 4,
        slot_cooldown_seconds: float = 0.05,
        max_rpm: int = -1,
        slot_cooldown_ms: Optional[int] = None,
    ):
        if slot_cooldown_ms is not None:
            slot_cooldown_seconds = slot_cooldown_ms / 1000.0
        self.max_concurrent = max(1, int(max_concurrent))
        self.slot_cooldown_seconds = max(0.0, float(slot_cooldown_seconds))
        self.max_rpm = int(max_rpm) if max_rpm is not None else -1
        self._active_count = 0
        self._waiters = deque()  # deque of asyncio.Future
        self._lock = asyncio.Lock()
        self._last_release_time = 0.0
        self._rpm_history = deque()  # deque of float monotonic timestamps
        self._total_admitted = 0
        self._total_queued = 0
        self._peak_active = 0
        self._total_retries_429 = 0
        self._total_retries_attempted = 0
        self._total_retries_absorbed = 0
        self._total_retries_failed = 0

    @property
    def active(self) -> int:
        return self._active_count

    @property
    def queued(self) -> int:
        return len(self._waiters)

    @property
    def queue_depth(self) -> int:
        return len(self._waiters)

    def has_immediate_capacity(self) -> bool:
        """Inspect without waiting whether a slot can be admitted immediately."""
        now = time.monotonic()
        while self._rpm_history and (now - self._rpm_history[0]) >= 60.0:
            self._rpm_history.popleft()

        can_admit_conc = (self._active_count < self.max_concurrent)
        can_admit_rpm = (self.max_rpm <= 0) or (len(self._rpm_history) < self.max_rpm)
        return bool(not self._waiters and can_admit_conc and can_admit_rpm)

    async def try_acquire(self) -> bool:
        """
        Atomically acquire a concurrency slot if immediately available without queuing.
        Returns True if acquired immediately, False otherwise.
        """
        async with self._lock:
            now = time.monotonic()
            while self._rpm_history and (now - self._rpm_history[0]) >= 60.0:
                self._rpm_history.popleft()

            can_admit_conc = (self._active_count < self.max_concurrent)
            can_admit_rpm = (self.max_rpm <= 0) or (len(self._rpm_history) < self.max_rpm)

            if not self._waiters and can_admit_conc and can_admit_rpm:
                self._active_count += 1
                self._total_admitted += 1
                self._peak_active = max(self._peak_active, self._active_count)
                if self.max_rpm > 0:
                    self._rpm_history.append(now)
                return True
            return False

    def record_429_retry(self):
        self._total_retries_429 += 1
        self._total_retries_attempted += 1

    def record_retry_attempt(self):
        self._total_retries_429 += 1
        self._total_retries_attempted += 1

    def record_retry_absorbed(self):
        self._total_retries_absorbed += 1

    def record_retry_failed(self):
        self._total_retries_failed += 1

    def get_stats(self) -> dict:
        now = time.monotonic()
        recent_rpm = sum(1 for t in self._rpm_history if (now - t) < 60.0)
        return {
            "max_concurrent": self.max_concurrent,
            "active": self._active_count,
            "queued": len(self._waiters),
            "slot_cooldown_ms": int(round(self.slot_cooldown_seconds * 1000)),
            "max_rpm": self.max_rpm,
            "current_rpm": recent_rpm,
            "total_admitted": self._total_admitted,
            "total_queued": self._total_queued,
            "total_retries_429": self._total_retries_429,
            "total_retries_attempted": self._total_retries_attempted,
            "total_retries_absorbed": self._total_retries_absorbed,
            "total_retries_failed": self._total_retries_failed,
            "peak_active": self._peak_active,
        }

    def slot(self):
        """Returns an async context manager for acquiring and releasing a concurrency slot."""
        return _SlotContextManager(self)

    def _schedule_rpm_check(self, delay: float):
        """Schedule an asynchronous check once RPM window capacity reopens."""
        async def _tick():
            await asyncio.sleep(delay)
            async with self._lock:
                self._dispatch_next()
        asyncio.create_task(_tick())

    def _dispatch_next(self):
        """Must be called while holding self._lock."""
        now = time.monotonic()
        while self._rpm_history and (now - self._rpm_history[0]) >= 60.0:
            self._rpm_history.popleft()

        while self._waiters:
            if self._active_count >= self.max_concurrent:
                return

            if self.max_rpm > 0 and len(self._rpm_history) >= self.max_rpm:
                wait_sec = max(0.01, (self._rpm_history[0] + 60.0) - now)
                self._schedule_rpm_check(wait_sec)
                return

            fut = self._waiters.popleft()
            if not fut.done() and not fut.cancelled():
                self._active_count += 1
                self._total_admitted += 1
                self._peak_active = max(self._peak_active, self._active_count)
                if self.max_rpm > 0:
                    self._rpm_history.append(now)
                fut.set_result(None)
                return

    async def acquire(self):
        """Acquire a concurrency slot, waiting in FIFO order if max_concurrent or max_rpm is reached."""
        async with self._lock:
            now = time.monotonic()
            while self._rpm_history and (now - self._rpm_history[0]) >= 60.0:
                self._rpm_history.popleft()

            can_admit_conc = (self._active_count < self.max_concurrent)
            can_admit_rpm = (self.max_rpm <= 0) or (len(self._rpm_history) < self.max_rpm)

            # If we have capacity and no waiters are queued, admit immediately without delay!
            if not self._waiters and can_admit_conc and can_admit_rpm:
                self._active_count += 1
                self._total_admitted += 1
                self._peak_active = max(self._peak_active, self._active_count)
                if self.max_rpm > 0:
                    self._rpm_history.append(now)
                return

            loop = asyncio.get_running_loop()
            fut = loop.create_future()
            self._waiters.append(fut)
            self._total_queued += 1

            # If concurrency capacity is free but RPM is exhausted, schedule a wakeup
            if can_admit_conc and not can_admit_rpm and self._rpm_history:
                wait_sec = max(0.01, (self._rpm_history[0] + 60.0) - now)
                self._schedule_rpm_check(wait_sec)

        try:
            await fut
        except asyncio.CancelledError:
            async with self._lock:
                if fut in self._waiters:
                    self._waiters.remove(fut)
                elif fut.done() and not fut.cancelled():
                    self._schedule_handover_or_decrement()
            raise

    async def release(self):
        """Release a concurrency slot."""
        async with self._lock:
            self._schedule_handover_or_decrement()

    def _schedule_handover_or_decrement(self):
        """Must be called while holding self._lock."""
        self._last_release_time = time.monotonic()
        if not self._waiters:
            self._active_count = max(0, self._active_count - 1)
            return

        asyncio.create_task(self._cooldown_and_dispatch())

    async def _cooldown_and_dispatch(self):
        if self.slot_cooldown_seconds > 0:
            await asyncio.sleep(self.slot_cooldown_seconds)

        async with self._lock:
            now = time.monotonic()
            while self._rpm_history and (now - self._rpm_history[0]) >= 60.0:
                self._rpm_history.popleft()

            while self._waiters:
                fut = self._waiters.popleft()
                if not fut.done() and not fut.cancelled():
                    # If RPM limit is exceeded, we must decrement active count and wait for RPM window
                    if self.max_rpm > 0 and len(self._rpm_history) >= self.max_rpm:
                        self._active_count = max(0, self._active_count - 1)
                        # Re-insert waiter at head of line
                        self._waiters.appendleft(fut)
                        wait_sec = max(0.01, (self._rpm_history[0] + 60.0) - now)
                        self._schedule_rpm_check(wait_sec)
                        return

                    self._total_admitted += 1
                    if self.max_rpm > 0:
                        self._rpm_history.append(now)
                    fut.set_result(None)
                    return
            self._active_count = max(0, self._active_count - 1)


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
        limiter: Optional[UpstreamConcurrencyLimiter] = None,
        strategy: str = "inherit",
        exclude_pattern: Optional[str] = None,
        is_default: bool = False,
        api_key_env: Optional[str] = None,
        request_rewrites: Optional[List[Dict[str, Any]]] = None,
    ):
        self.id = str(id) if id else f"route_{uuid.uuid4().hex[:8]}"
        self.api_key_env = str(api_key_env).strip() if is_valid_env_name(api_key_env) else None
        self.request_rewrites: List[Dict[str, Any]] = normalize_rewrites(request_rewrites)
        self.rewriter = compile_rewriter(self.request_rewrites)
        self.name = str(name).strip() if name else "Custom Route"
        self.pattern = str(pattern).strip() if pattern is not None else ".*"
        self.upstream_url = str(upstream_url).strip().rstrip("/")
        self.api_key = str(api_key).strip() if api_key and str(api_key).strip() else None
        register_secret(self.api_key)
        self._secret_dirty: bool = bool(self.api_key and not self.api_key_env)
        self._unsupported_models: Dict[str, float] = {}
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
        self.is_default = bool(is_default) or (self.id == "default")
        
        self.limiter = limiter or UpstreamConcurrencyLimiter(
            max_concurrent=self.max_concurrent,
            slot_cooldown_seconds=self.slot_cooldown_ms / 1000.0,
            max_rpm=self.max_rpm,
        )
        self.limiter.max_concurrent = self.max_concurrent
        self.limiter.slot_cooldown_seconds = self.slot_cooldown_ms / 1000.0
        self.limiter.max_rpm = self.max_rpm

        self._circuit_state: str = "CLOSED"
        self._cooldown_until: float = 0.0
        self._current_cooldown_duration: float = 0.0
        self._cooldown_reason: Optional[str] = None
        self._consecutive_failures: int = 0
        self._canary_in_flight: bool = False
        self._tlog_fn: Optional[Any] = None

        self._compiled: Optional[re.Pattern] = None
        self._compiled_exclude: Optional[re.Pattern] = None
        self._compile_regex()

    def set_tlog(self, fn: Optional[Any]):
        self._tlog_fn = (lambda msg: fn(redact_secrets(str(msg)))) if fn else None

    def set_rewrites(self, rules: Optional[List[Dict[str, Any]]]):
        """Replace this route's request rewrite rules and recompile the hot-path rewriter."""
        self.request_rewrites = normalize_rewrites(rules)
        self.rewriter = compile_rewriter(self.request_rewrites)

    def is_catch_all(self) -> bool:
        return not self.pattern or self.pattern == ".*"

    def accepts_modelless(self) -> bool:
        """Model-less calls (/v1/models, /props) go to enabled catch-all routes."""
        return self.enabled and self.is_catch_all()

    def get_circuit_state(self) -> str:
        """Evaluate circuit breaker state with automatic transition from OPEN to HALF_OPEN upon cooldown expiration."""
        if not self.circuit_breaker.get("enabled", True):
            return "CLOSED"
        if self._circuit_state == "OPEN":
            if time.monotonic() >= self._cooldown_until:
                self._circuit_state = "HALF_OPEN"
                self._canary_in_flight = False
                if getattr(self, "_tlog_fn", None):
                    self._tlog_fn(f"[telemetry] [CIRCUIT STATE CHANGE] route='{self.name}' ({self.id}) cooldown expired. State: OPEN -> HALF_OPEN (admitting canary probe).")
        return self._circuit_state

    def is_available_for_admission(self) -> bool:
        """Check if route is eligible to receive requests (CLOSED, or HALF_OPEN with no canary in flight)."""
        state = self.get_circuit_state()
        if state == "CLOSED":
            return True
        if state == "HALF_OPEN":
            return not self._canary_in_flight
        return False

    def is_cooling_down(self) -> bool:
        return self.get_circuit_state() == "OPEN"

    def cooldown_remaining(self) -> float:
        if self.get_circuit_state() == "OPEN":
            return max(0.0, self._cooldown_until - time.monotonic())
        return 0.0

    def mark_success(self):
        """Reset failures and restore circuit to healthy CLOSED state."""
        was_half = (self._circuit_state == "HALF_OPEN")
        self._consecutive_failures = 0
        self._circuit_state = "CLOSED"
        self._cooldown_until = 0.0
        self._current_cooldown_duration = 0.0
        self._cooldown_reason = None
        self._canary_in_flight = False
        if was_half and getattr(self, "_tlog_fn", None):
            self._tlog_fn(f"[telemetry] [CIRCUIT RESTORED] route='{self.name}' ({self.id}) canary probe succeeded! State: HALF_OPEN -> CLOSED (healthy).")

    def mark_quota_exhaustion(self, reason: str = "Quota Exceeded"):
        """Instant circuit breaker trip for hard quota limit (default 30m / 1800s)."""
        if not self.circuit_breaker.get("enabled", True):
            return
        cooldown = float(self.circuit_breaker.get("quota_cooldown_seconds", 1800.0))
        self._circuit_state = "OPEN"
        self._current_cooldown_duration = cooldown
        self._cooldown_until = time.monotonic() + cooldown
        self._cooldown_reason = redact_secrets(str(reason)) if reason else "Hard quota limit exceeded"
        self._canary_in_flight = False
        if getattr(self, "_tlog_fn", None):
            self._tlog_fn(f"[telemetry] [CIRCUIT TRIPPED - QUOTA] route='{self.name}' ({self.id}) hard quota limit reached: '{self._cooldown_reason}'. Cooldown={cooldown:.0f}s. State -> OPEN.")

    def mark_outage_failure(self, reason: str = "Upstream failure"):
        """Record outage failure (502/503/timeout/disconnect), tripping after threshold (default 3) or backing off if canary fails."""
        if not self.circuit_breaker.get("enabled", True):
            return
        self._consecutive_failures += 1
        state = self.get_circuit_state()

        if state == "HALF_OPEN":
            base_cd = self._current_cooldown_duration or float(self.circuit_breaker.get("outage_cooldown_seconds", 300.0))
            mult = float(self.circuit_breaker.get("backoff_multiplier", 1.5))
            max_cd = float(self.circuit_breaker.get("max_cooldown_seconds", 7200.0))
            cooldown = min(max_cd, base_cd * mult)
            self._circuit_state = "OPEN"
            self._current_cooldown_duration = cooldown
            self._cooldown_until = time.monotonic() + cooldown
            self._cooldown_reason = f"Canary probe failed: {redact_secrets(str(reason))}"
            self._canary_in_flight = False
            if getattr(self, "_tlog_fn", None):
                self._tlog_fn(f"[telemetry] [CIRCUIT TRIPPED - CANARY FAILED] route='{self.name}' ({self.id}) canary probe failed: '{reason}'. Cooldown={cooldown:.0f}s. State -> OPEN.")
        else:
            threshold = int(self.circuit_breaker.get("consecutive_failures_threshold", 3))
            if self._consecutive_failures >= threshold:
                cooldown = float(self.circuit_breaker.get("outage_cooldown_seconds", 300.0))
                self._circuit_state = "OPEN"
                self._current_cooldown_duration = cooldown
                self._cooldown_until = time.monotonic() + cooldown
                self._cooldown_reason = redact_secrets(str(reason)) if reason else f"{self._consecutive_failures} consecutive outage failures"
                self._canary_in_flight = False
                if getattr(self, "_tlog_fn", None):
                    self._tlog_fn(f"[telemetry] [CIRCUIT TRIPPED - OUTAGE] route='{self.name}' ({self.id}) reached {self._consecutive_failures} consecutive failures: '{reason}'. Cooldown={cooldown:.0f}s. State -> OPEN.")

    def mark_failure(self, reason: str = "", cooldown_seconds: float = 60.0):
        self.mark_outage_failure(reason=reason)

    def mark_cooldown(self, seconds: float = 60.0, reason: str = ""):
        self._circuit_state = "OPEN"
        self._current_cooldown_duration = max(0.001, float(seconds))
        self._cooldown_until = time.monotonic() + self._current_cooldown_duration
        self._cooldown_reason = redact_secrets(str(reason).strip()) if reason else "Manual cooldown"
        self._canary_in_flight = False

    def reset_circuit(self):
        self.mark_success()
        self.clear_unsupported_models()

    def mark_model_unsupported(self, model_name: Optional[str], ttl_seconds: float = 1800.0):
        """Remember for a TTL that this route does not serve ``model_name``."""
        if not model_name:
            return
        key = str(model_name).strip().lower()
        if not key:
            return
        if len(self._unsupported_models) > 512:
            now = time.monotonic()
            self._unsupported_models = {k: v for k, v in self._unsupported_models.items() if v > now}
            if len(self._unsupported_models) > 512:
                self._unsupported_models.clear()
        self._unsupported_models[key] = time.monotonic() + max(1.0, float(ttl_seconds))

    def is_model_marked_unsupported(self, model_name: Optional[str]) -> bool:
        if not model_name or not self._unsupported_models:
            return False
        key = str(model_name).strip().lower()
        exp = self._unsupported_models.get(key)
        if exp is None:
            return False
        if time.monotonic() < exp:
            return True
        self._unsupported_models.pop(key, None)
        return False

    def clear_unsupported_models(self):
        self._unsupported_models.clear()

    def release_canary(self):
        """Release canary in-flight flag without changing circuit state."""
        self._canary_in_flight = False

    def _compile_regex(self):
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
        # 1. Negative / Exclude regex check: if matched, this route is immediately disqualified
        if self._compiled_exclude and self._compiled_exclude.search(clean_name):
            return False
        # 2. Positive pattern check (catch-all if empty or '.*')
        if not self.pattern or self.pattern == ".*":
            return True
        if not self._compiled:
            return False
        return bool(self._compiled.search(clean_name))

    def to_config_dict(self) -> Dict[str, Any]:
        """
        Clean dictionary suitable for persisting to JSON configuration file.
        Secrets are NEVER written here: only the env var name (api_key_env) that holds the key.
        """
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
            "request_rewrites": [dict(r) for r in self.request_rewrites],
            "is_default": self.is_default,
        }

    def to_dict(self, mask_keys: bool = False) -> Dict[str, Any]:
        """Dictionary for API responses with live metrics."""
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
            "request_rewrites": [dict(r) for r in self.request_rewrites],
            "is_default": self.is_default,
            "circuit_state": self.get_circuit_state(),
            "is_cooling_down": self.is_cooling_down(),
            "cooldown_remaining_seconds": round(self.cooldown_remaining(), 1),
            "cooldown_reason": self._cooldown_reason if self.is_cooling_down() else None,
            "consecutive_failures": self._consecutive_failures,
            "limiter_stats": self.limiter.get_stats(),
        }


class ModelRouter:
    """
    Thread-safe, microsecond-latency model router and per-upstream concurrency limiter.
    """

    def __init__(self, config_path: Optional[Any] = None, tlog_fn: Optional[Any] = None, env_path: Optional[Any] = None):
        self.config_path = Path(config_path) if config_path else None
        self._tlog_fn: Optional[Any] = tlog_fn
        # Secrets live in a git-ignored .env file; model_routes.json only references them by name.
        self.env_path = Path(env_path) if env_path else default_env_path_for(self.config_path)
        self.secrets = EnvSecretStore(self.env_path)
        self._known_env_names: set = set()
        self._save_lock = threading.RLock()
        self.routing_strategy = "balanced"
        self._rr_counter = 0
        self._rr_counters: Dict[Tuple[Any, ...], int] = {}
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
        self.default_limiter = UpstreamConcurrencyLimiter(
            max_concurrent=self.default_max_concurrent,
            slot_cooldown_seconds=self.default_slot_cooldown_ms / 1000.0,
            max_rpm=self.default_max_rpm,
        )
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
            limiter=self.default_limiter,
            is_default=True,
        )
        self.rules: List[ModelRouteRule] = [self.default_rule]

        if self._tlog_fn:
            self.set_tlog(self._tlog_fn)

        if self.config_path and self.config_path.exists():
            self.load()

    def set_tlog(self, fn: Optional[Any]):
        self._tlog_fn = (lambda msg: fn(redact_secrets(str(msg)))) if fn else None
        for rule in self.rules:
            rule.set_tlog(fn)
        if self.default_rule:
            self.default_rule.set_tlog(fn)

    # ── Secrets (.env) ───────────────────────────────────────────────────
    def _resolve_route_key(self, rdata: Dict[str, Any], route_id: str) -> Tuple[Optional[str], Optional[str], bool, bool]:
        """
        Resolve a route's API key from config data.
        Returns (api_key, api_key_env, needs_migration, secret_dirty).
        A raw "api_key" found in the JSON is a legacy plaintext secret that must be migrated to .env.
        """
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
            if not val and getattr(self, "_tlog_fn", None):
                self._tlog_fn(f"[telemetry] [SECRETS] route '{route_id}' references env var '{env_name}' but it is not set in {self.env_path} or the process environment. Client keys will pass through.")
            return val, env_name, False, False
        return None, None, False, False

    def _sync_secrets(self, target_secrets: Optional[EnvSecretStore] = None) -> bool:
        """
        Write dirty/managed route API keys to the .env file under their env var name and
        prune managed (LLM_PROXY_KEY_*) entries that no route references anymore.
        Externally injected os.environ secrets referenced by api_key_env are NOT copied into .env.
        """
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
            # Only prune names this router has itself managed, never unrelated .env entries.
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

            # Equal-priority routes are always pooled; the legacy strategy switch is ignored.
            self.routing_strategy = "balanced"
            def_route = data.get("default_route", {}) or {}

            # Check if routes array contains an explicit default rule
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
            def_enabled = bool(def_source.get("enabled", True))
            def_exclude_pattern = def_source.get("exclude_pattern")
            def_priority = int(def_source.get("priority", 0))

            self.default_limiter.max_concurrent = self.default_max_concurrent
            self.default_limiter.slot_cooldown_seconds = self.default_slot_cooldown_ms / 1000.0
            self.default_limiter.max_rpm = self.default_max_rpm

            self.default_rule = ModelRouteRule(
                id="default",
                name=self.default_name,
                pattern=def_source.get("pattern", ".*"),
                upstream_url=self.default_upstream_url,
                api_key=self.default_api_key,
                api_key_env=def_key_env,
                enabled=def_enabled,
                priority=def_priority,
                max_concurrent=self.default_max_concurrent,
                slot_cooldown_ms=self.default_slot_cooldown_ms,
                max_rpm=self.default_max_rpm,
                timeout=self.default_timeout,
                fallback_upstream_url=self.default_fallback_upstream_url,
                retry_policy=self.default_retry_policy,
                circuit_breaker=self.default_circuit_breaker,
                limiter=self.default_limiter,
                exclude_pattern=def_exclude_pattern,
                request_rewrites=def_source.get("request_rewrites"),
                is_default=True,
            )
            self.default_rule._secret_dirty = def_dirty

            existing_rules_map = {r.id: r for r in self.rules}
            loaded_rules = []
            for r in routes_data:
                r_id = r.get("id")
                if r_id == "default" or r.get("is_default"):
                    continue
                r_id = r_id or f"route_{uuid.uuid4().hex[:8]}"
                existing = existing_rules_map.get(r_id)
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
                    limiter=existing.limiter if existing else None,
                    is_default=False,
                )
                rule._secret_dirty = dirty
                loaded_rules.append(rule)

            loaded_rules.sort(key=lambda x: x.priority, reverse=True)
            self.rules = loaded_rules
            for rule in self.rules:
                rule.set_tlog(self._tlog_fn)
            if self.default_rule:
                self.default_rule.set_tlog(self._tlog_fn)
            if getattr(self, "_tlog_fn", None):
                self._tlog_fn(f"[telemetry] [CONFIG RELOAD] Routes loaded from {target_path.name}: {len(self.rules)} rules active, default route='{self.default_name}' ({self.default_upstream_url})")

            if needs_migration and target_path == self.config_path:
                # Move plaintext keys out of the JSON into the git-ignored .env file.
                if self.save():
                    msg = f"[telemetry] [SECRETS MIGRATED] Plaintext API keys moved from {target_path.name} to {self.env_path} (JSON now stores only env var names)."
                    if getattr(self, "_tlog_fn", None):
                        self._tlog_fn(msg)
                    else:
                        print(msg, file=sys.stderr)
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
            # 1. Secrets first. If the .env write fails we must not write a JSON that lost its keys.
            if not self._sync_secrets(target_store):
                print(f"[ModelRouter] Refusing to save {target_path}: could not write API keys to {target_store.path}", file=sys.stderr)
                return False

            def_dict = self.default_rule.to_config_dict()
            data = {
                "default_route": def_dict,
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
                    # Direct write fallback if os.replace encounters Windows file lock issues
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

    # ── Learned request rewrites ─────────────────────────────────────────
    def learn_rewrites(self, route_id: Optional[str], rules: List[Dict[str, Any]], evidence: str = "", persist: bool = True) -> List[Dict[str, Any]]:
        """
        Attach repair rules that were proven to work onto a route, deduplicated by effect,
        and persist them to model_routes.json. Returns the rules that were actually added.
        """
        rule_obj = self.get_rule(route_id)
        if not rule_obj or not rules:
            return []
        existing_sigs = {rule_signature(r) for r in rule_obj.request_rewrites}
        added = []
        for r in rules:
            stamped = stamp_learned(r, evidence)
            if rule_signature(stamped) in existing_sigs:
                continue
            existing_sigs.add(rule_signature(stamped))
            added.append(stamped)
        if not added:
            return []
        rule_obj.set_rewrites(rule_obj.request_rewrites + added)
        if getattr(self, "_tlog_fn", None):
            from_desc = ", ".join(f"{a['param']}:{a['action']}" for a in added)
            self._tlog_fn(f"[telemetry] [REWRITE LEARNED] route='{rule_obj.name}' ({rule_obj.id}) saved {len(added)} rule(s): {from_desc}. Evidence: '{(evidence or '')[:160]}'")
        if persist and self.config_path:
            self._merge_learned_into_disk(rule_obj.id, added)
        return added

    def _merge_learned_into_disk(self, route_id: str, added: List[Dict[str, Any]]):
        """
        Persist learned rules by merging them into the on-disk config, so concurrent edits
        from the dashboard (which saves the same file) are not clobbered.
        """
        with self._save_lock:
            try:
                data = {}
                if self.config_path.exists():
                    with open(self.config_path, "r", encoding="utf-8") as f:
                        data = json.load(f) or {}
                target = None
                if route_id == "default":
                    target = data.setdefault("default_route", {})
                else:
                    for r in data.get("routes", []) or []:
                        if r.get("id") == route_id:
                            target = r
                            break
                if target is None:
                    # Route was removed on disk by another process; never clobber disk with stale memory.
                    if not self.config_path.exists():
                        self.save()
                    return
                current = normalize_rewrites(target.get("request_rewrites"))
                sigs = {rule_signature(r) for r in current}
                for a in added:
                    if rule_signature(a) not in sigs:
                        current.append(a)
                        sigs.add(rule_signature(a))
                target["request_rewrites"] = current
                tmp = self.config_path.with_name(f"{self.config_path.stem}.tmp_{os.getpid()}_{time.time_ns()}.json")
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2)
                try:
                    os.replace(tmp, self.config_path)
                except Exception:
                    with open(self.config_path, "w", encoding="utf-8") as f:
                        json.dump(data, f, indent=2)
                    try:
                        tmp.unlink(missing_ok=True)
                    except Exception:
                        pass
            except Exception as e:
                print(f"[ModelRouter] Failed to persist learned rewrites for {route_id}: {e}", file=sys.stderr)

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
            is_cooling_down=rule.is_cooling_down(),
            cooldown_remaining=rule.cooldown_remaining(),
            circuit_state=rule.get_circuit_state(),
            canary_probe=False,
        )

    def all_rules(self) -> List[ModelRouteRule]:
        """Every route, the default included, as one flat list (default first, then custom routes)."""
        rules = []
        if self.default_rule:
            rules.append(self.default_rule)
        rules.extend(r for r in self.rules if not r.is_default and r.id != "default")
        return rules

    def resolve_chain(self, model_name: Optional[str]) -> List[RouteResolutionResult]:
        """
        Resolve all candidate routes for the requested model name, highest priority first.

        The default route is an ordinary route here: it competes on its own pattern,
        exclude_pattern and priority exactly like every other route. Routes that share
        a priority form one balanced pool in select_admission_route().

        Routes that recently reported 'model not found' for this model are skipped
        (unless every matching route did, in which case all are returned so the caller
        still gets an authentic upstream error).

        Model-less calls (e.g. /v1/models, /props) carry no model name; they go to the
        enabled catch-all routes (pattern '.*'), in priority order.
        """
        clean_name = str(model_name).strip() if model_name else ""
        if clean_name:
            raw_matched = [r for r in self.all_rules() if r.matches(clean_name)]
            matched = [r for r in raw_matched if not r.is_model_marked_unsupported(clean_name)]
            if not matched:
                matched = raw_matched
        else:
            matched = [r for r in self.all_rules() if r.accepts_modelless()]
        # Stable sort: equal priorities keep config order (default first for deterministic /v1/models).
        matched.sort(key=lambda x: x.priority, reverse=True)
        return [self._rule_to_result(r) for r in matched]

    def resolve(self, model_name: Optional[str]) -> Optional[RouteResolutionResult]:
        """
        Resolve highest-priority target upstream for the requested model name.
        Executes in microsecond time.
        """
        chain = self.resolve_chain(model_name)
        return chain[0] if chain else None

    async def select_admission_route(
        self, candidates: List[RouteResolutionResult]
    ) -> Tuple[Optional[RouteResolutionResult], Optional[UpstreamConcurrencyLimiter], bool]:
        """
        Select an admission route following priority precedence and circuit breaker availability:
        - Filters candidates based on circuit breaker availability (CLOSED or HALF_OPEN canary).
        - If all routes are cooling down (OPEN or canary in flight), triggers Safety Valve to emergency
          probe the candidate closest to cooldown expiration.
        - Supports 'priority' spillover and 'balanced' (least-conn / round-robin) modes.
        - Atomically marks canary probes in flight on selected HALF_OPEN or emergency candidate.
        """
        if not candidates:
            return None, None, False

        rules_by_id = {r.id: r for r in self.all_rules()}

        # Refresh candidate circuit breaker states
        for c in candidates:
            r = rules_by_id.get(c.route_id)
            if r:
                c.circuit_state = r.get_circuit_state()
                c.is_cooling_down = r.is_cooling_down()
                c.cooldown_remaining = r.cooldown_remaining()

        # Eligible candidates: CLOSED, or HALF_OPEN with no canary in flight
        available_candidates = [
            c for c in candidates
            if (rules_by_id[c.route_id].is_available_for_admission() if c.route_id in rules_by_id else not c.is_cooling_down)
        ]

        if available_candidates:
            pool = available_candidates
        else:
            # Safety Valve: All routes are cooling down. Emergency probe the route closest to expiration!
            min_remaining = min(c.cooldown_remaining for c in candidates)
            pool = [c for c in candidates if c.cooldown_remaining == min_remaining]

        allow_emergency = not available_candidates

        async def _try_acquire_cand(cand: RouteResolutionResult, lim: UpstreamConcurrencyLimiter) -> Optional[bool]:
            r = rules_by_id.get(cand.route_id)
            claimed_canary = False
            if r and r.get_circuit_state() in ("HALF_OPEN", "OPEN"):
                if r._canary_in_flight and not allow_emergency:
                    return None
                r._canary_in_flight = True
                cand.canary_probe = True
                claimed_canary = True
            try:
                acquired = await lim.try_acquire()
            except BaseException:
                if claimed_canary and r:
                    r._canary_in_flight = False
                    cand.canary_probe = False
                raise
            if not acquired and claimed_canary and r:
                r._canary_in_flight = False
                cand.canary_probe = False
            return acquired

        if len(pool) == 1:
            r_only = rules_by_id.get(pool[0].route_id)
            limiter = r_only.limiter if r_only else self.get_limiter(pool[0].route_id)
            acquired = await _try_acquire_cand(pool[0], limiter)
            if acquired is None:
                return None, None, False
            return pool[0], limiter, acquired

        # ── Priority tiers, each tier an equal-share balanced pool ──────────
        # Higher priority tiers are always tried first. Inside a tier every route
        # (the default included) gets an equal share: least relative load wins,
        # per-tier round-robin breaks ties. Lower tiers only receive spillover.
        prio_map: Dict[int, List[RouteResolutionResult]] = {}
        for cand in pool:
            prio_map.setdefault(cand.priority, []).append(cand)

        sorted_prios = sorted(prio_map.keys(), reverse=True)
        if len(self._rr_counters) > 1024:
            self._rr_counters.clear()

        for prio in sorted_prios:
            tier_candidates = prio_map[prio]
            tier_len = len(tier_candidates)
            if tier_len == 1:
                cand = tier_candidates[0]
                r_c = rules_by_id.get(cand.route_id)
                limiter = r_c.limiter if r_c else self.get_limiter(cand.route_id)
                if await _try_acquire_cand(cand, limiter):
                    return cand, limiter, True
                continue

            tier_key = (prio, tuple(c.route_id for c in tier_candidates))
            cur_rr = self._rr_counters.get(tier_key, 0) + 1
            self._rr_counters[tier_key] = cur_rr

            def tier_sort_key(item: Tuple[int, RouteResolutionResult]):
                idx, c = item
                r_c = rules_by_id.get(c.route_id)
                lim = r_c.limiter if r_c else self.get_limiter(c.route_id)
                load_ratio = lim.active / max(1, lim.max_concurrent)
                return (lim.queued > 0, load_ratio, lim.active, (idx - cur_rr) % tier_len)

            indexed_tier = list(enumerate(tier_candidates))
            indexed_tier.sort(key=tier_sort_key)

            for _, cand in indexed_tier:
                r_c = rules_by_id.get(cand.route_id)
                limiter = r_c.limiter if r_c else self.get_limiter(cand.route_id)
                if await _try_acquire_cand(cand, limiter):
                    return cand, limiter, True

        all_limiters = [
            (c, rules_by_id[c.route_id].limiter if c.route_id in rules_by_id else self.get_limiter(c.route_id))
            for c in pool
        ]
        min_queued = min(lim.queued for _, lim in all_limiters)
        min_q_candidates = [c for c, lim in all_limiters if lim.queued == min_queued]

        max_prio = max(c.priority for c in min_q_candidates)
        top_tier_tied = [c for c in min_q_candidates if c.priority == max_prio]

        tied_key = ("q", max_prio, tuple(c.route_id for c in top_tier_tied))
        q_rr = self._rr_counters.get(tied_key, 0) + 1
        self._rr_counters[tied_key] = q_rr
        picked_cand = top_tier_tied[q_rr % len(top_tier_tied)]
        r_p = rules_by_id.get(picked_cand.route_id)
        if r_p and r_p.get_circuit_state() in ("HALF_OPEN", "OPEN"):
            r_p._canary_in_flight = True
            picked_cand.canary_probe = True
        return picked_cand, (r_p.limiter if r_p else self.get_limiter(picked_cand.route_id)), False

    def get_rule(self, route_id: Optional[str] = None) -> Optional[ModelRouteRule]:
        """
        Get the ModelRouteRule instance for a specific route ID.
        """
        if not route_id or route_id == "default" or (self.default_rule and self.default_rule.id == route_id):
            return self.default_rule
        for r in self.rules:
            if r.id == route_id:
                return r
        return self.default_rule if (self.default_rule and self.default_rule.id == route_id) else None

    def mark_route_success(self, route_id: Optional[str]):
        """Mark route as successful, resetting consecutive failures and restoring circuit to CLOSED."""
        rule = self.get_rule(route_id)
        if rule:
            rule.mark_success()

    def mark_route_quota_exhaustion(self, route_id: Optional[str], reason: str = "Quota Exceeded"):
        """Instant circuit breaker trip for hard quota limit (default 30m / 1800s)."""
        rule = self.get_rule(route_id)
        if rule:
            rule.mark_quota_exhaustion(reason=reason)

    def mark_route_outage_failure(self, route_id: Optional[str], reason: str = "Upstream failure"):
        """Record outage failure, tripping circuit after consecutive failure threshold or backing off canary."""
        rule = self.get_rule(route_id)
        if rule:
            rule.mark_outage_failure(reason=reason)

    def mark_route_failure(self, route_id: Optional[str], reason: str = "", cooldown_seconds: float = 60.0):
        """Record route failure, automatically entering cooldown if threshold is reached."""
        rule = self.get_rule(route_id)
        if rule:
            rule.mark_failure(reason=reason, cooldown_seconds=cooldown_seconds)

    def mark_route_cooldown(self, route_id: Optional[str], seconds: float = 60.0, reason: str = ""):
        """Immediately place route in cooldown."""
        rule = self.get_rule(route_id)
        if rule:
            rule.mark_cooldown(seconds=seconds, reason=reason)

    def reset_route_circuit(self, route_id: Optional[str]):
        """Manually reset circuit breaker to healthy CLOSED state."""
        rule = self.get_rule(route_id)
        if rule:
            rule.reset_circuit()
            if getattr(self, "_tlog_fn", None):
                self._tlog_fn(f"[telemetry] [CIRCUIT RESET] route='{rule.name}' ({route_id}) circuit manually reset to CLOSED.")

    def reset_all_circuits(self):
        """Manually reset all circuit breakers."""
        for rule in self.rules:
            rule.reset_circuit()
        if self.default_rule:
            self.default_rule.reset_circuit()
        if getattr(self, "_tlog_fn", None):
            self._tlog_fn("[telemetry] [CIRCUITS RESET] All route circuit breakers reset to CLOSED.")

    def release_route_canary(self, route_id: Optional[str]):
        """Release canary in-flight flag without changing circuit state."""
        rule = self.get_rule(route_id)
        if rule:
            rule.release_canary()

    def mark_route_model_unsupported(self, route_id: Optional[str], model_name: Optional[str], ttl_seconds: float = 1800.0):
        """Record that ``route_id`` does not serve ``model_name`` so pools skip it for a TTL."""
        rule = self.get_rule(route_id)
        if rule and model_name:
            rule.mark_model_unsupported(model_name, ttl_seconds=ttl_seconds)

    def get_limiter(self, route_id: Optional[str] = None) -> UpstreamConcurrencyLimiter:
        """
        Get the concurrency limiter for a specific route, or the default limiter.
        """
        if not route_id or route_id == "default" or (self.default_rule and self.default_rule.id == route_id):
            return self.default_rule.limiter if self.default_rule else self.default_limiter
        for rule in self.rules:
            if rule.id == route_id:
                return rule.limiter
        return self.default_rule.limiter if self.default_rule else self.default_limiter

    def get_all_limiters_stats(self) -> Dict[str, Any]:
        """
        Return live concurrency, queue, and circuit breaker metrics across all active routes and the default router.
        """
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
                "circuit_state": r.get_circuit_state(),
                "is_cooling_down": r.is_cooling_down(),
                "cooldown_remaining_seconds": round(r.cooldown_remaining(), 1),
                "cooldown_reason": r._cooldown_reason if r.is_cooling_down() else None,
                "consecutive_failures": r._consecutive_failures,
                "stats": r.limiter.get_stats(),
            })

        def_rule = self.default_rule
        def_stats = def_rule.limiter.get_stats() if def_rule else self.default_limiter.get_stats()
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
                "max_rpm": def_rule.max_rpm if def_rule else self.default_max_rpm,
                "timeout": def_rule.timeout if def_rule else self.default_timeout,
                "fallback_upstream_url": def_rule.fallback_upstream_url if def_rule else self.default_fallback_upstream_url,
                "retry_policy": def_rule.retry_policy if def_rule else self.default_retry_policy,
                "circuit_breaker": def_rule.circuit_breaker if def_rule else DEFAULT_CIRCUIT_BREAKER,
                "circuit_state": def_rule.get_circuit_state() if def_rule else "CLOSED",
                "is_cooling_down": def_rule.is_cooling_down() if def_rule else False,
                "cooldown_remaining_seconds": round(def_rule.cooldown_remaining(), 1) if def_rule else 0.0,
                "cooldown_reason": def_rule._cooldown_reason if (def_rule and def_rule.is_cooling_down()) else None,
                "consecutive_failures": def_rule._consecutive_failures if def_rule else 0,
                "stats": def_stats,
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

    # ── Incoming-update helpers ──────────────────────────────────────────
    def _incoming_key(self, rdata: Dict[str, Any], existing: Optional[ModelRouteRule], route_id: str,
                      null_clears: bool) -> Tuple[Optional[str], Optional[str], bool]:
        """
        Work out (api_key, api_key_env, secret_dirty) for a route from an API/dashboard payload.
        - masked key echoed back      -> keep existing secret
        - empty string                -> clear key and its env reference
        - new raw key                 -> becomes the secret (written to .env on save)
        - api_key_env only            -> resolve the secret from .env / environment
        """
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
                # A masked placeholder never becomes a secret: resolve the real key from .env instead.
                env_name = env_in or ex_env or route_key_env_name(route_id)
                return (self.secrets.get(env_name) or ex_key), env_name, False
            return s, env_in or ex_env or route_key_env_name(route_id), True

        if env_in and env_in != ex_env:
            return self.secrets.get(env_in), env_in, False
        return ex_key, ex_env, ex_dirty

    @staticmethod
    def _merge_incoming_rewrites(existing: Optional[ModelRouteRule], rdata: Dict[str, Any],
                                 snapshot_at: Optional[float]) -> List[Dict[str, Any]]:
        """
        Merge request_rewrites from a dashboard/API payload.
        - Key absent: keep existing rules untouched.
        - Key present: the payload is authoritative (lets users delete rules), except
          auto-learned rules created *after* the client's snapshot, which the client
          could not have known about. Those are preserved.
        """
        ex_rules = existing.request_rewrites if existing else []
        if "request_rewrites" not in rdata:
            return [dict(r) for r in ex_rules]
        incoming = normalize_rewrites(rdata.get("request_rewrites"))
        # Keep live hit counters for rules the client echoed back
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
        """
        Update router state from a dict, preserving live limiter instances.
        The default rule is preserved and cannot be removed.
        """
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
                self.default_limiter.max_concurrent = self.default_max_concurrent
                self.default_rule.limiter.max_concurrent = self.default_max_concurrent
            if "slot_cooldown_ms" in def_rule_data:
                self.default_slot_cooldown_ms = max(0, int(def_rule_data["slot_cooldown_ms"]))
                self.default_rule.slot_cooldown_ms = self.default_slot_cooldown_ms
                self.default_limiter.slot_cooldown_seconds = self.default_slot_cooldown_ms / 1000.0
                self.default_rule.limiter.slot_cooldown_seconds = self.default_slot_cooldown_ms / 1000.0
            if "max_rpm" in def_rule_data:
                self.default_max_rpm = int(def_rule_data["max_rpm"]) if def_rule_data["max_rpm"] is not None else -1
                self.default_rule.max_rpm = self.default_max_rpm
                self.default_limiter.max_rpm = self.default_max_rpm
                self.default_rule.limiter.max_rpm = self.default_max_rpm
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
            to_val = r.get("timeout")
            fb_val = r.get("fallback_upstream_url")
            r_policy = r.get("retry_policy")
            cb_val = r.get("circuit_breaker")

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
                timeout=to_val,
                fallback_upstream_url=fb_val,
                retry_policy=r_policy,
                circuit_breaker=cb_val,
                exclude_pattern=r.get("exclude_pattern"),
                request_rewrites=self._merge_incoming_rewrites(existing, r, snapshot_at),
                limiter=existing.limiter if existing else None,
                is_default=False,
            )
            rule._secret_dirty = key_dirty
            new_custom_rules.append(rule)

        new_custom_rules.sort(key=lambda x: x.priority, reverse=True)
        self.rules = new_custom_rules
        for rule in self.rules:
            rule.set_tlog(self._tlog_fn)
        if self.default_rule:
            self.default_rule.set_tlog(self._tlog_fn)
        if getattr(self, "_tlog_fn", None):
            self._tlog_fn(f"[telemetry] [CONFIG CHANGE] Routes updated: {len(self.rules)} custom rules, default='{self.default_name}' ({self.default_upstream_url})")
