# -*- coding: utf-8 -*-
"""
Slim proxy access key helpers for the on-demand Dashboard.
Runtime request authentication is handled by Rust llm-proxy (crates/llm-proxy/src/auth.rs).
"""

import hashlib
import os
import re
import secrets
import sys
from pathlib import Path
from typing import Dict, List, Optional, Tuple

try:
    from dashboard.env_secrets import EnvSecretStore, register_secret
    from dashboard.repo_paths import REPO_ROOT
except ImportError:
    from env_secrets import EnvSecretStore, register_secret
    from repo_paths import REPO_ROOT

ACCESS_KEYS_ENV = "LLM_PROXY_ACCESS_KEYS"
ACCESS_KEY_ALIAS_ENV = "LLM_PROXY_API_KEY"
PROXY_KEY_HEADER = "X-Proxy-Key"
MIN_KEY_LENGTH = 16

_LABEL_RE = re.compile(r"^([A-Za-z0-9_.-]{1,40}):(.+)$")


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
            print(
                f"[proxy-auth] Ignoring access key '{label}': shorter than {MIN_KEY_LENGTH} characters.",
                file=sys.stderr,
            )
            continue
        register_secret(key)
        out.append((label, key))
    return out


def proxy_auth_headers(env_file: Optional[Path] = None) -> Dict[str, str]:
    """Headers internal tools (e.g. the dashboard) should send to the local proxy."""
    store = EnvSecretStore(env_file or default_env_file())
    raw = store.get(ACCESS_KEYS_ENV) or store.get(ACCESS_KEY_ALIAS_ENV) or ""
    keys = parse_access_keys(raw)
    return {PROXY_KEY_HEADER: keys[0][1]} if keys else {}
