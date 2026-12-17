# -*- coding: utf-8 -*-
"""
Proxy access authentication.

When one or more proxy access keys are configured, every request to the proxy must
present one of them. The proxy key only authenticates the *client against this proxy*;
it is never forwarded upstream. After routing, the forwarder swaps in the route's own
upstream key (``api_key_env`` in model_routes.json).

Configuration (in the git-ignored ``.env`` file, or the process environment):

    LLM_PROXY_ACCESS_KEYS=sk-proxy-laptop-xxxxxxxx,ci:sk-proxy-ci-yyyyyyyy

  - Comma-separated. An optional ``label:`` prefix names a key for the logs.
  - Empty / unset  -> authentication disabled (legacy open mode, a warning is logged).
  - The file is re-read when it changes, so keys can be rotated without a restart.

Clients may present the proxy key in either of two ways:

  1. ``Authorization: Bearer <proxy key>`` (or ``x-api-key`` / ``api-key``)
       -> standard OpenAI-SDK usage. The header is consumed by the proxy; routes
          without a stored upstream key are then forwarded without credentials.
  2. ``X-Proxy-Key: <proxy key>``
       -> the client's own ``Authorization`` header is left intact and is passed
          through to routes that have no stored upstream key (BYO-key mode).
"""

import hmac
import hashlib
import os
import re
import secrets
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from aiohttp import web

try:
    from proxy.env_secrets import EnvSecretStore, register_secret, redact_secrets
    from proxy.repo_paths import REPO_ROOT
except ImportError:  # pragma: no cover - flat-module execution
    from env_secrets import EnvSecretStore, register_secret, redact_secrets
    from repo_paths import REPO_ROOT

ACCESS_KEYS_ENV = "LLM_PROXY_ACCESS_KEYS"
ACCESS_KEY_ALIAS_ENV = "LLM_PROXY_API_KEY"
PROXY_KEY_HEADER = "X-Proxy-Key"
MIN_KEY_LENGTH = 16

_STANDARD_AUTH_HEADERS = ("authorization", "x-api-key", "api-key")
_ALL_SENSITIVE_AUTH_HEADERS = ("authorization", "x-api-key", "api-key", "proxy-authorization", "x-auth-token")
_LABEL_RE = re.compile(r"^([A-Za-z0-9_.-]{1,40}):(.+)$")

# request keys set by the middleware
AUTH_INFO_KEY = "proxy_auth"


def generate_proxy_access_key() -> str:
    """Generate a high-entropy proxy access key."""
    return f"sk-proxy-{secrets.token_urlsafe(32)}"


def default_env_file() -> Path:
    override = os.environ.get("LLM_PROXY_ENV_FILE")
    return Path(override) if override else (REPO_ROOT / ".env")


def key_fingerprint(key: str) -> str:
    """Non-reversible short id for logs (never log the key itself)."""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:8]


def parse_access_keys(raw: Optional[str]) -> List[Tuple[str, str]]:
    """Parse 'k1,label:k2' into [(label, key)]. Keys shorter than MIN_KEY_LENGTH are rejected."""
    out: List[Tuple[str, str]] = []
    if not raw:
        return out
    for i, item in enumerate(str(raw).split(",")):
        item = item.strip()
        if not item:
            continue
        m = _LABEL_RE.match(item)
        label, key = (m.group(1), m.group(2).strip()) if m else (f"key{i + 1}", item)
        if len(key) < MIN_KEY_LENGTH:
            print(f"[proxy-auth] Ignoring access key '{label}': shorter than {MIN_KEY_LENGTH} characters.", file=sys.stderr)
            continue
        register_secret(key)
        out.append((label, key))
    return out


class ProxyAuthenticator:
    """Holds the configured access keys (hot-reloaded from .env) and verifies presented credentials."""

    def __init__(self, env_file: Optional[Path] = None, tlog=None, reload_interval: float = 0.25):
        self.store = EnvSecretStore(env_file or default_env_file())
        raw_tlog = tlog or (lambda msg: print(msg, file=sys.stderr, flush=True))
        self._tlog = lambda msg: raw_tlog(redact_secrets(str(msg)))
        self._reload_interval = reload_interval
        self._keys: List[Tuple[str, bytes]] = []
        self._raw_cache: Optional[str] = None
        self._last_check = 0.0
        self._failures: Dict[str, Tuple[int, float]] = {}
        self._reload(force=True)

    def set_env_file(self, env_file: Optional[Path]):
        """Point the authenticator at a different .env file and reload immediately."""
        self.store = EnvSecretStore(env_file) if env_file is not None else EnvSecretStore(None)
        self._raw_cache = None
        self._reload(force=True)

    def reload_now(self):
        self._reload(force=True)

    def _reload(self, force: bool = False):
        now = time.monotonic()
        if not force and (now - self._last_check) < self._reload_interval:
            return
        self._last_check = now
        raw = self.store.get(ACCESS_KEYS_ENV) or self.store.get(ACCESS_KEY_ALIAS_ENV) or ""
        if raw == self._raw_cache:
            return
        was_enabled = bool(self._keys)
        self._raw_cache = raw
        self._keys = [(label, key.encode("utf-8")) for label, key in parse_access_keys(raw)]
        if self._keys:
            labels = ", ".join(f"{l}#{key_fingerprint(k.decode())}" for l, k in self._keys)
            self._tlog(f"[telemetry] [PROXY AUTH] Enabled with {len(self._keys)} access key(s): {labels}")
        elif was_enabled or force:
            self._tlog(f"[telemetry] [PROXY AUTH] DISABLED: no {ACCESS_KEYS_ENV} configured in {self.store.path}. "
                       f"Anyone who can reach this port can use the stored upstream keys.")

    @property
    def enabled(self) -> bool:
        self._reload()
        return bool(self._keys)

    def verify(self, presented: Optional[str]) -> Optional[str]:
        """Return the matching key's label, or None. Constant-time per configured key."""
        self._reload()
        if not presented or not self._keys:
            return None
        cand = presented.encode("utf-8")
        match = None
        for label, key in self._keys:
            if hmac.compare_digest(cand, key):  # evaluate all keys; no early exit
                match = label
        return match

    @staticmethod
    def presented_credentials(headers) -> List[Tuple[str, str]]:
        """All candidate credentials in priority order: [(header_name_lower, value)]."""
        found: List[Tuple[str, str]] = []
        xk = headers.get(PROXY_KEY_HEADER)
        if xk:
            found.append((PROXY_KEY_HEADER.lower(), xk.strip()))
        auth = headers.get("Authorization")
        if auth:
            val = auth.strip()
            if val.lower().startswith("bearer "):
                val = val[7:].strip()
            found.append(("authorization", val))
        for h in ("x-api-key", "api-key"):
            v = headers.get(h)
            if v:
                found.append((h, v.strip()))
        return found

    def authenticate(self, headers) -> Tuple[Optional[str], Optional[str]]:
        """Returns (label, header_used) on success, (None, None) on failure."""
        for header, value in self.presented_credentials(headers):
            label = self.verify(value)
            if label:
                return label, header
        return None, None

    def note_failure(self, remote: Optional[str]) -> int:
        ip = remote or "?"
        count, first = self._failures.get(ip, (0, time.monotonic()))
        if time.monotonic() - first > 600:
            count, first = 0, time.monotonic()
        count += 1
        self._failures[ip] = (count, first)
        if len(self._failures) > 10000:
            self._failures.clear()
        return count


def strip_proxy_credentials(
    headers: Dict[str, str],
    auth_info: Optional[dict],
    authenticator: Optional[ProxyAuthenticator] = None,
) -> Dict[str, str]:
    """
    Remove the proxy access key from outgoing upstream headers.
    - X-Proxy-Key is always removed.
    - If the client authenticated with a standard header (Authorization / x-api-key / api-key),
      that header carried the *proxy* key and is removed, so it can never leak upstream.
    - If ``authenticator`` is provided and enabled, any auth header whose value matches a
      configured proxy key is also stripped (prevents dual-header leakage).
    """
    for k in list(headers.keys()):
        if str(k).lower() == PROXY_KEY_HEADER.lower():
            del headers[k]
    if auth_info and auth_info.get("header") in _STANDARD_AUTH_HEADERS:
        used = auth_info["header"]
        for k in list(headers.keys()):
            if str(k).lower() == used:
                del headers[k]
    if authenticator is not None and authenticator.enabled:
        for k in list(headers.keys()):
            if str(k).lower() in _ALL_SENSITIVE_AUTH_HEADERS:
                val = str(headers[k]).strip()
                if val.lower().startswith("bearer "):
                    val = val[7:].strip()
                if authenticator.verify(val) is not None:
                    del headers[k]
    return headers


def _unauthorized(message: str, status: int = 401) -> web.Response:
    return web.json_response(
        {"error": {"message": message, "type": "invalid_request_error", "code": "invalid_api_key"}},
        status=status,
        headers={"WWW-Authenticate": 'Bearer realm="llm-proxy"'},
    )


def make_auth_middleware(authenticator: ProxyAuthenticator):
    @web.middleware
    async def proxy_auth_middleware(request: web.Request, handler):
        if request.method == "OPTIONS" or not authenticator.enabled:
            return await handler(request)
        label, header = authenticator.authenticate(request.headers)
        if not label:
            n = authenticator.note_failure(request.remote)
            if n <= 5 or n % 50 == 0:
                authenticator._tlog(f"[telemetry] [PROXY AUTH REJECTED] {request.method} {request.path} from {request.remote} "
                                    f"(missing or invalid proxy key; {n} failure(s) from this address in 10 min)")
            presented = bool(authenticator.presented_credentials(request.headers))
            return _unauthorized(
                "Invalid proxy API key." if presented else
                f"Missing proxy API key. Send 'Authorization: Bearer <proxy key>' or '{PROXY_KEY_HEADER}: <proxy key>'."
            )
        request[AUTH_INFO_KEY] = {"label": label, "header": header}
        return await handler(request)

    return proxy_auth_middleware


def proxy_auth_headers(env_file: Optional[Path] = None) -> Dict[str, str]:
    """Headers internal tools (e.g. the dashboard) should send to the local proxy."""
    store = EnvSecretStore(env_file or default_env_file())
    raw = store.get(ACCESS_KEYS_ENV) or store.get(ACCESS_KEY_ALIAS_ENV) or ""
    keys = parse_access_keys(raw)
    return {PROXY_KEY_HEADER: keys[0][1]} if keys else {}
