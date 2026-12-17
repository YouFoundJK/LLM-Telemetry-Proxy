# -*- coding: utf-8 -*-
"""
Env-file secret store for upstream API keys.

Route API keys are never written to model_routes.json. The JSON only stores the
*name* of an environment variable (``api_key_env``); the actual secret lives in a
git-ignored ``.env`` file (default: ``<repo>/.env``) and is resolved at runtime.

Resolution order for a variable name:
  1. The managed ``.env`` file (source of truth, written by the dashboard/API).
  2. The process environment (``os.environ``), for deployments that inject secrets.
"""

import os
import re
import sys
import threading
import time
import urllib.parse
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

MANAGED_KEY_PREFIX = "LLM_PROXY_KEY_"

_ENV_LINE_RE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$")
_SECRET_KEY_MARKERS = ("KEY", "TOKEN", "SECRET", "PASSWORD", "AUTH")

_SECRETS_LOCK = threading.Lock()
_KNOWN_SECRETS: set = set()
_SORTED_SECRETS: Tuple[str, ...] = ()

_RE_URL_USERINFO = re.compile(r"(https?://)([^/\s:@]+):([^@\s/]+)@", re.IGNORECASE)
_RE_URL_QUERY_SECRET = re.compile(
    r"([?&](?:api[_-]?key|access[_-]?key|secret|token|key|auth|sig|signature)=)([^&#\s'\"]+)",
    re.IGNORECASE,
)
_RE_AUTH_SCHEME = re.compile(r"\b(Bearer|Basic)\s+([A-Za-z0-9._~+/=*-]{8,})", re.IGNORECASE)
_RE_KEY_ECHO = re.compile(r"(Incorrect API key provided:\s*)([^\s'\",.]+)", re.IGNORECASE)
_RE_TOKEN_PREFIX = re.compile(
    r"\b(?:sk-[A-Za-z0-9_*-]{10,}|AIza[0-9A-Za-z_-]{20,}|gsk_[A-Za-z0-9_-]{16,}|"
    r"xai-[A-Za-z0-9_-]{16,}|hf_[A-Za-z0-9]{16,}|gh[pousr]_[A-Za-z0-9]{16,}|"
    r"glpat-[A-Za-z0-9_-]{16,}|eyJ[A-Za-z0-9_-]{12,}\.eyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{8,})\b"
)
_RE_KV_SECRET = re.compile(
    r"\b(api[_-]?key|access[_-]?key|secret[_-]?key|auth[_-]?token|x-api-key|x-proxy-key|"
    r"proxy-authorization|authorization|anthropic-api-key|x-goog-api-key)\b"
    r"(\s*['\"]?\s*[:=]\s*['\"]?)(?!LLM_PROXY_KEY_[A-Z0-9_]+\b)(?:Bearer\s+|Basic\s+)?([A-Za-z0-9._~+/=*-]{8,})",
    re.IGNORECASE,
)
_SENSITIVE_DICT_KEYS = frozenset({
    "api_key", "apikey", "access_key", "secret", "token", "authorization",
    "x-api-key", "x-proxy-key", "proxy-authorization", "x-auth-token",
    "anthropic-api-key", "x-goog-api-key", "x-openai-api-key", "cookie", "set-cookie",
})


def _is_secret_var_name(name: Optional[str]) -> bool:
    if not name:
        return False
    up = str(name).upper()
    return up.startswith("LLM_PROXY_") or any(m in up for m in _SECRET_KEY_MARKERS)


def register_secret(secret: Optional[str]) -> None:
    """Register a runtime secret so it is scrubbed from all logs, DB rows, and error surfaces."""
    global _SORTED_SECRETS
    if not secret or not isinstance(secret, str):
        return
    s = secret.strip()
    if len(s) < 8:
        return
    candidates = [s]
    quoted = urllib.parse.quote(s, safe="")
    if quoted != s and len(quoted) >= 8:
        candidates.append(quoted)
    with _SECRETS_LOCK:
        added = False
        for c in candidates:
            if c not in _KNOWN_SECRETS:
                _KNOWN_SECRETS.add(c)
                added = True
        if added:
            _SORTED_SECRETS = tuple(sorted(_KNOWN_SECRETS, key=len, reverse=True))


def redact_known_secrets(text: Optional[str]) -> Optional[str]:
    """Replace any registered secret literal in ``text`` with ``[REDACTED]``."""
    if not text or not isinstance(text, str):
        return text
    secrets_tuple = _SORTED_SECRETS
    if not secrets_tuple:
        return text
    out = text
    for sec in secrets_tuple:
        if sec in out:
            out = out.replace(sec, "[REDACTED]")
    return out


def redact_known_secrets_bytes(data: Optional[bytes]) -> Optional[bytes]:
    """Replace any registered secret literal in ``data`` bytes with ``b'[REDACTED]'``."""
    if not data or not isinstance(data, (bytes, bytearray)):
        return data
    secrets_tuple = _SORTED_SECRETS
    if not secrets_tuple:
        return data
    out = bytes(data)
    for sec in secrets_tuple:
        sb = sec.encode("utf-8", errors="ignore")
        if sb and sb in out:
            out = out.replace(sb, b"[REDACTED]")
    return out


def redact_secrets(text: Optional[str]) -> Optional[str]:
    """Scrub registered secrets and common credential patterns (Bearer, sk-..., URL creds, etc.) from ``text``."""
    if text is None or not isinstance(text, str) or not text:
        return text
    out = redact_known_secrets(text)
    out = _RE_URL_USERINFO.sub(r"\1\2:[REDACTED]@", out)
    out = _RE_URL_QUERY_SECRET.sub(r"\1[REDACTED]", out)
    out = _RE_AUTH_SCHEME.sub(r"\1 [REDACTED]", out)
    out = _RE_KEY_ECHO.sub(r"\1[REDACTED]", out)
    out = _RE_TOKEN_PREFIX.sub("[REDACTED]", out)
    out = _RE_KV_SECRET.sub(r"\1\2[REDACTED]", out)
    return out


def redact_secrets_in_obj(obj: Any, _depth: int = 0) -> Any:
    """Return a deep copy of ``obj`` with sensitive dict values and string secrets scrubbed."""
    if _depth >= 12:
        return obj
    if isinstance(obj, str):
        return redact_secrets(obj)
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if str(k).lower() in _SENSITIVE_DICT_KEYS and v is not None:
                out[k] = "[REDACTED]"
            else:
                out[k] = redact_secrets_in_obj(v, _depth + 1)
        return out
    if isinstance(obj, list):
        return [redact_secrets_in_obj(v, _depth + 1) for v in obj]
    if isinstance(obj, tuple):
        return tuple(redact_secrets_in_obj(v, _depth + 1) for v in obj)
    return obj


def route_key_env_name(route_id: Optional[str]) -> str:
    """Deterministic env var name for a route's API key, e.g. route_s8fxqii -> LLM_PROXY_KEY_ROUTE_S8FXQII."""
    rid = str(route_id or "default").upper()
    rid = re.sub(r"[^A-Z0-9]+", "_", rid).strip("_") or "DEFAULT"
    return f"{MANAGED_KEY_PREFIX}{rid}"


def is_valid_env_name(name: Optional[str]) -> bool:
    return bool(name) and bool(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(name)))


def _unquote(raw: str) -> str:
    val = raw.strip()
    if len(val) >= 2 and val[0] in ("'", '"'):
        q = val[0]
        i = 1
        end = -1
        while i < len(val):
            ch = val[i]
            if q == '"' and ch == "\\":
                i += 2
                continue
            if ch == q:
                end = i
                break
            i += 1
        if end != -1:
            after = val[end + 1:].strip()
            if not after or after.startswith("#"):
                inner = val[1:end]
                if q == '"':
                    inner = re.sub(r'\\(["\\])', r"\1", inner)
                return inner
    # Strip trailing inline comment for unquoted values ("KEY=value # note")
    hash_idx = val.find(" #")
    if hash_idx != -1:
        val = val[:hash_idx].rstrip()
    return val


def _quote(value: str) -> str:
    """Quote values that contain characters that would break a naive .env parser."""
    if value == "" or re.search(r"[\s#'\"\\]", value):
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return value


def parse_env_text(text: str) -> Dict[str, str]:
    text = text.lstrip("\ufeff")
    out: Dict[str, str] = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        m = _ENV_LINE_RE.match(line)
        if m:
            out[m.group(1)] = _unquote(m.group(2))
    return out


class EnvSecretStore:
    """Thread-safe reader/writer for a .env file with mtime-based caching."""

    _locks: Dict[str, threading.RLock] = {}
    _locks_guard = threading.Lock()

    def __init__(self, path: Optional[Path]):
        self.path = Path(path) if path else None
        self._cache: Dict[str, str] = {}
        self._cache_mtime: Optional[float] = None
        key = str(self.path.resolve()) if self.path else "<none>"
        with EnvSecretStore._locks_guard:
            self._lock = EnvSecretStore._locks.setdefault(key, threading.RLock())

    # ── Reading ──────────────────────────────────────────────────────────
    def _read_file(self) -> Dict[str, str]:
        if not self.path or not self.path.exists():
            self._cache, self._cache_mtime = {}, None
            return self._cache
        try:
            mtime = self.path.stat().st_mtime
            if self._cache_mtime is not None and mtime == self._cache_mtime:
                return self._cache
            text = self.path.read_text(encoding="utf-8-sig")
            self._cache = parse_env_text(text)
            self._cache_mtime = mtime
            for k, v in self._cache.items():
                if _is_secret_var_name(k):
                    register_secret(v)
        except Exception as e:
            print(f"[EnvSecretStore] Failed reading {self.path}: {e}", file=sys.stderr)
        return self._cache

    def get(self, name: Optional[str]) -> Optional[str]:
        if not is_valid_env_name(name):
            return None
        with self._lock:
            val = self._read_file().get(name)
        if val is None:
            val = os.environ.get(name)
        val = val.strip() if isinstance(val, str) else None
        if val and _is_secret_var_name(name):
            register_secret(val)
        return val or None

    def all_names(self):
        with self._lock:
            return set(self._read_file().keys())

    # ── Writing ──────────────────────────────────────────────────────────
    def _rewrite(self, updates: Dict[str, Optional[str]]) -> bool:
        """Apply updates (value None = delete) while preserving comments and unrelated lines."""
        if not self.path or not updates:
            return False
        with self._lock:
            lines = []
            if self.path.exists():
                try:
                    lines = self.path.read_text(encoding="utf-8-sig").splitlines()
                except Exception as e:
                    print(f"[EnvSecretStore] Failed reading {self.path}: {e}", file=sys.stderr)
                    return False

            pending = dict(updates)
            new_lines = []
            for line in lines:
                m = _ENV_LINE_RE.match(line) if line.strip() and not line.strip().startswith("#") else None
                if m and m.group(1) in pending:
                    name = m.group(1)
                    val = pending.pop(name)
                    if val is not None:
                        new_lines.append(f"{name}={_quote(val)}")
                    continue
                new_lines.append(line)

            additions = [(k, v) for k, v in pending.items() if v is not None]
            if additions:
                if not any(l.strip() == "# Upstream route API keys (managed by LLM proxy, referenced from data/model_routes.json)" for l in new_lines):
                    if new_lines and new_lines[-1].strip():
                        new_lines.append("")
                    new_lines.append("# Upstream route API keys (managed by LLM proxy, referenced from data/model_routes.json)")
                for k, v in additions:
                    new_lines.append(f"{k}={_quote(v)}")

            content = "\n".join(new_lines).rstrip("\n") + "\n"
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                tmp = self.path.with_name(f"{self.path.name}.tmp_{os.getpid()}_{time.time_ns()}")
                with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                    f.write(content)
                if sys.platform != "win32":
                    try:
                        os.chmod(tmp, 0o600)
                    except Exception:
                        pass
                try:
                    os.replace(tmp, self.path)
                except Exception:
                    with open(self.path, "w", encoding="utf-8", newline="\n") as f:
                        f.write(content)
                    try:
                        tmp.unlink(missing_ok=True)
                    except Exception:
                        pass
                self._cache_mtime = None
                return True
            except Exception as e:
                print(f"[EnvSecretStore] Failed writing {self.path}: {e}", file=sys.stderr)
                return False

    def set(self, name: str, value: str) -> bool:
        if not is_valid_env_name(name) or value is None:
            return False
        with self._lock:
            if self._read_file().get(name) == value:
                return True
            return self._rewrite({name: str(value)})

    def delete(self, name: str) -> bool:
        if not is_valid_env_name(name):
            return False
        with self._lock:
            if name not in self._read_file():
                return True
            return self._rewrite({name: None})

    def apply(self, updates: Dict[str, Optional[str]]) -> bool:
        """Batch set/delete. Skips no-op updates."""
        with self._lock:
            current = self._read_file()
            effective = {}
            for k, v in updates.items():
                if not is_valid_env_name(k):
                    continue
                if v is None and k not in current:
                    continue
                if v is not None and current.get(k) == v:
                    continue
                effective[k] = v
            if not effective:
                return True
            return self._rewrite(effective)


def default_env_path_for(config_path: Optional[Path]) -> Optional[Path]:
    """
    Locate the .env file that belongs to a routes config file.
    - LLM_PROXY_ENV_FILE overrides everything.
    - <repo>/data/model_routes.json -> <repo>/.env
    - any other location            -> <config dir>/.env
    """
    override = os.environ.get("LLM_PROXY_ENV_FILE")
    if override:
        return Path(override)
    if not config_path:
        return None
    cfg = Path(config_path)
    if cfg.parent.name == "data":
        return cfg.parent.parent / ".env"
    return cfg.parent / ".env"
