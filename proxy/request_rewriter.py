# -*- coding: utf-8 -*-
"""
Per-route request rewrites + upstream parameter-error classifier.

A route may carry a ``request_rewrites`` list in model_routes.json. Each rule
adjusts the outgoing JSON body for that route only, e.g.:

    {"param": "reasoning_effort", "action": "allow"}                      # LiteLLM passthrough
    {"param": "reasoning_effort", "action": "map_values", "values": {"minimal": "low"}}
    {"param": "max_tokens", "action": "rename", "to": "max_completion_tokens"}
    {"param": "chat_template_kwargs.enable_thinking", "action": "set", "value": true}
    {"param": "logprobs", "action": "drop"}

Routes without rules pay nothing: their compiled rewriter is ``None`` and the
original request bytes are forwarded untouched.

The classifier turns upstream 4xx bodies into structured ``ParamError``s so the
forwarder can repair the request, retry, and persist the working fix on the route.
"""

import copy
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

try:
    from proxy.env_secrets import redact_secrets
except ImportError:  # pragma: no cover - flat-module execution
    from env_secrets import redact_secrets

VALID_ACTIONS = ("allow", "rename", "map_values", "set", "drop")

# Params that may be dropped automatically by the repair loop (optional sampling/metadata knobs).
# Anything else (messages, tools, response_format, ...) is never auto-dropped.
AUTO_DROPPABLE_PARAMS = frozenset({
    "reasoning_effort", "temperature", "top_p", "top_k", "min_p", "seed",
    "parallel_tool_calls", "logprobs", "top_logprobs", "frequency_penalty",
    "presence_penalty", "repetition_penalty", "service_tier", "store",
    "metadata", "user", "logit_bias", "verbosity", "prompt_cache_key",
    "safety_identifier", "thinking", "reasoning", "include_reasoning",
    "chat_template_kwargs", "stream_options", "modalities", "prediction",
})

NEVER_TOUCH_PARAMS = frozenset({"model", "messages", "prompt", "input", "tools", "tool_choice", "response_format", "stream"})

REASONING_SCALE = ["none", "minimal", "low", "medium", "high", "xhigh"]
REASONING_RANKS = {
    "off": 0, "none": 0,
    "minimal": 1,
    "low": 2,
    "medium": 3, "med": 3,
    "high": 4,
    "xhigh": 5, "max": 5,
}

MAX_REPAIRS_PER_ROUTE = 3


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ── Rule normalization ──────────────────────────────────────────────────────
def normalize_rewrite_rule(rule: Any) -> Optional[Dict[str, Any]]:
    """Validate and normalize a single rewrite rule dict. Returns None if invalid."""
    if not isinstance(rule, dict):
        return None
    param = str(rule.get("param") or "").strip()
    action = str(rule.get("action") or "").strip().lower()
    if not param or action not in VALID_ACTIONS:
        return None
    root = param.split(".", 1)[0]
    if root in ("model",):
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


# ── Dotted-path helpers ─────────────────────────────────────────────────────
_MISSING = object()


def _get_path(obj: Dict[str, Any], path: str) -> Any:
    cur: Any = obj
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return _MISSING
        cur = cur[part]
    return cur


def _ensure_parent(obj: Dict[str, Any], path: str) -> Tuple[Dict[str, Any], str]:
    """Return (parent_dict, leaf_key), creating/copying intermediate dicts so the original is never mutated."""
    parts = path.split(".")
    cur = obj
    for part in parts[:-1]:
        nxt = cur.get(part)
        nxt = dict(nxt) if isinstance(nxt, dict) else {}
        cur[part] = nxt
        cur = nxt
    return cur, parts[-1]


def _del_path(obj: Dict[str, Any], path: str) -> bool:
    if _get_path(obj, path) is _MISSING:
        return False
    parent, leaf = _ensure_parent(obj, path)
    parent.pop(leaf, None)
    return True


def _set_path(obj: Dict[str, Any], path: str, value: Any):
    parent, leaf = _ensure_parent(obj, path)
    parent[leaf] = value


# ── Applying rules ──────────────────────────────────────────────────────────
def apply_rule(body: Dict[str, Any], rule: Dict[str, Any]) -> bool:
    """Apply one normalized rule to a (shallow-copied) body in place. Returns True if it changed the body."""
    param, action = rule["param"], rule["action"]
    current = _get_path(body, param)

    if action == "set":
        if current is not _MISSING and current == rule.get("value"):
            return False
        _set_path(body, param, copy.deepcopy(rule.get("value")))
        return True

    if current is _MISSING:
        return False

    if action == "allow":
        allowed = body.get("allowed_openai_params")
        allowed = list(allowed) if isinstance(allowed, list) else []
        root = param.split(".", 1)[0]
        if root in allowed:
            return False
        allowed.append(root)
        body["allowed_openai_params"] = allowed
        return True

    if action == "drop":
        return _del_path(body, param)

    if action == "rename":
        _del_path(body, param)
        _set_path(body, rule["to"], current)
        return True

    if action == "map_values":
        mapping = rule.get("values") or {}
        if isinstance(current, str):
            lookup_keys = [current]
        elif isinstance(current, bool):
            lookup_keys = ["true" if current else "false", str(current)]
        else:
            lookup_keys = [str(current)]
        for key in lookup_keys:
            if key in mapping:
                new_val = mapping[key]
                if new_val is None:
                    return _del_path(body, param)
                if new_val == current and type(new_val) is type(current):
                    return False
                _set_path(body, param, new_val)
                return True
        return False

    return False


def _header_safe(text: str) -> str:
    cleaned = re.sub(r"[\r\n\x00-\x1f\x7f]+", " ", str(text or ""))
    return cleaned.encode("latin-1", "replace").decode("latin-1")


def describe_rule(rule: Dict[str, Any]) -> str:
    a = rule["action"]
    if a == "rename":
        s = f"{rule['param']}:rename->{rule['to']}"
    elif a == "map_values":
        pairs = ",".join(f"{k}->{v}" for k, v in (rule.get("values") or {}).items())
        s = f"{rule['param']}:map({pairs})"
    elif a == "set":
        s = f"{rule['param']}:set"
    else:
        s = f"{rule['param']}:{a}"
    return _header_safe(s)


class CompiledRewriter:
    """Pre-compiled, enabled rules for a single route."""

    __slots__ = ("rules", "_model_res")

    def __init__(self, rules: List[Dict[str, Any]]):
        self.rules = [r for r in rules if r.get("enabled", True)]
        self._model_res = []
        for r in self.rules:
            pat = r.get("models")
            self._model_res.append(re.compile(pat, re.IGNORECASE) if pat else None)

    def __bool__(self):
        return bool(self.rules)

    def apply(self, payload: Dict[str, Any], model: Optional[str]) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        """
        Apply matching rules. Never mutates ``payload``.
        Returns (new_payload or None if nothing changed, list of rules that fired).
        """
        if not isinstance(payload, dict) or not self.rules:
            return None, []
        model_s = str(model or "")
        body: Optional[Dict[str, Any]] = None
        fired: List[Dict[str, Any]] = []
        for rule, mre in zip(self.rules, self._model_res):
            if mre is not None and not mre.search(model_s):
                continue
            if body is None:
                body = dict(payload)
            if apply_rule(body, rule):
                fired.append(rule)
        if not fired:
            return None, []
        return body, fired


def compile_rewriter(rules: List[Dict[str, Any]]) -> Optional[CompiledRewriter]:
    rw = CompiledRewriter(rules or [])
    return rw if rw else None


# ── Upstream error classification ───────────────────────────────────────────
@dataclass
class ParamError:
    kind: str                         # "unsupported_param" | "unsupported_value" | "unknown_param" | "renamed_param" | "model_not_found"
    params: List[str] = field(default_factory=list)
    value: Optional[str] = None
    supported: List[str] = field(default_factory=list)
    rename_to: Optional[str] = None
    litellm_allow_hint: bool = False
    snippet: str = ""


def _error_text(body: Any) -> str:
    """Flatten the human-readable parts of an upstream error body into newline-separated lines (capped at 4 KiB)."""
    parts: List[str] = []
    total_len = 0

    def walk(v: Any, depth: int = 0):
        nonlocal total_len
        if depth > 4 or v is None or total_len >= 4096:
            return
        if isinstance(v, str):
            chunk = v[:4096 - total_len]
            parts.append(chunk)
            total_len += len(chunk) + 1
        elif isinstance(v, dict):
            for k in ("message", "error", "detail", "msg", "type", "code", "param", "loc"):
                if k in v:
                    walk(v[k], depth + 1)
                    if total_len >= 4096:
                        break
        elif isinstance(v, (list, tuple)):
            for item in v[:20]:
                walk(item, depth + 1)
                if total_len >= 4096:
                    break
        elif isinstance(v, (int, float)):
            s = str(v)
            parts.append(s)
            total_len += len(s) + 1

    if isinstance(body, (bytes, bytearray)):
        body = body[:16384].decode("utf-8", errors="replace")
    elif isinstance(body, str):
        body = body[:16384]
    walk(body)
    return "\n".join(parts)[:4096]


_RE_LITELLM_UNSUPPORTED = re.compile(r"does not support parameters?:\s*\[([^\[\]\r\n]{1,300})\]", re.IGNORECASE)
_RE_LITELLM_ALLOW_HINT = re.compile(r"allowed_openai_params", re.IGNORECASE)
_RE_VLLM_UNEXPECTED_VALUE = re.compile(
    r"Unexpected\s+([a-z_]{1,32}(?:\s+[a-z_]{1,32}){0,3})\s+['\"]?([\w.-]{1,64})['\"]?\s*\.\s*Supported (?:types|values) are\s+([^\r\n\"\}]{1,200})",
    re.IGNORECASE,
)
_RE_OPENAI_UNSUPPORTED_VALUE = re.compile(
    r"Unsupported value:\s*'([\w.]{1,64})'\s+does not support\s+['\"]?([\w.-]{1,64})['\"]?[^\r\n]{0,120}?Supported values are:?\s*([^\r\n\"\}]{1,200})",
    re.IGNORECASE,
)
_RE_OPENAI_ONLY_DEFAULT = re.compile(
    r"Unsupported value:\s*'([\w.]{1,64})'\s+does not support\s+['\"]?([\w.-]{1,64})['\"]?[^\r\n]{0,120}?Only the default\s*\(([\w.-]{1,64})\)\s*value is supported",
    re.IGNORECASE,
)
_RE_OPENAI_RENAMED = re.compile(r"Unsupported parameter:\s*'([\w.]{1,64})'[^\r\n]{0,160}?[Uu]se\s+'([\w.]{1,64})'\s+instead", re.IGNORECASE)
_RE_OPENAI_UNSUPPORTED = re.compile(r"Unsupported parameter:\s*'([\w.]{1,64})'", re.IGNORECASE)
_RE_UNRECOGNIZED_ARG = re.compile(r"Unrecognized request arguments? supplied:\s*([\w., \t]{1,200})(?:[\r\n.]|$)", re.IGNORECASE)
_RE_NOT_SUPPORTED_WITH_MODEL = re.compile(r"['\"]([\w.]{1,64})['\"]\s+is not supported (?:with|by|for) this model", re.IGNORECASE)
_RE_EXTRA_FORBIDDEN = re.compile(r"extra[_ ]forbidden|Extra inputs are not permitted", re.IGNORECASE)
_RE_MODEL_NOT_FOUND = re.compile(
    r"(invalid model name|model[_ ]not[_ ]found|no such model(?!\s+(?:endpoint|route|path)\b)|unknown model|"
    r"(?<!inputs: )model\s+['\"`]?[\w./:@-]{1,128}['\"`]?\s+(?:is\s+)?(?:not found|does not exist|not available)|"
    r"(?:(?:key|team|user)\s+)?not allowed to access model|does not have access to model|"
    r"the model\s+[`'\"]?[\w./:@-]{1,128}[`'\"]?\s+does not exist)",
    re.IGNORECASE,
)


def _parse_list(raw: str) -> List[str]:
    raw = re.sub(r"\(default\)", "", raw, flags=re.IGNORECASE)
    tokens = re.split(r",|\band\b|\bor\b|/", raw)
    out = []
    for t in tokens:
        t = t.strip(" '\"`.").strip()
        if t and re.fullmatch(r"[\w.-]+", t):
            out.append(t)
    return out


def _extra_forbidden_params(body: Any) -> List[str]:
    """Pull offending field names out of pydantic-style 422 'detail' arrays."""
    found: List[str] = []
    detail = body.get("detail") if isinstance(body, dict) else None
    if isinstance(body, dict) and isinstance(body.get("error"), dict) and not detail:
        detail = body["error"].get("detail")
    if isinstance(detail, list):
        for d in detail:
            if not isinstance(d, dict):
                continue
            if "extra" in str(d.get("type", "")).lower() or "not permitted" in str(d.get("msg", "")).lower():
                loc = d.get("loc")
                if isinstance(loc, (list, tuple)) and loc:
                    name = str(loc[-1])
                    if name and name not in ("body",):
                        found.append(name)
    return found


def classify_upstream_error(status_code: Optional[int], body: Any) -> Optional[ParamError]:
    """
    Classify a 4xx upstream response into a repairable parameter error or a
    model-not-found (route incompatible) error. Returns None for anything else.
    """
    if status_code is None or status_code < 400 or status_code >= 500:
        return None
    if status_code not in (400, 401, 403, 404, 405, 409, 422):
        return None

    text = _error_text(body)
    if not text and isinstance(body, (bytes, bytearray, str)):
        text = (body[:4096].decode("utf-8", errors="replace") if isinstance(body, (bytes, bytearray)) else body[:4096])
    snippet = re.sub(r"\s+", " ", text).strip()[:300]

    # Never misclassify hard quota / billing exhaustion as a param or model-not-found error.
    if status_code == 402:
        return None
    try:
        from proxy.model_router import QUOTA_ERROR_PATTERNS
    except ImportError:
        from model_router import QUOTA_ERROR_PATTERNS
    text_lower = text.lower()
    if any(pat in text_lower for pat in QUOTA_ERROR_PATTERNS):
        return None

    m = _RE_LITELLM_UNSUPPORTED.search(text)
    if m:
        params = [p for p in _parse_list(m.group(1)) if p]
        if params:
            return ParamError(
                kind="unsupported_param", params=params,
                litellm_allow_hint=bool(_RE_LITELLM_ALLOW_HINT.search(text)) or "litellm" in text_lower,
                snippet=snippet,
            )

    m = _RE_OPENAI_UNSUPPORTED_VALUE.search(text)
    if m:
        return ParamError(kind="unsupported_value", params=[m.group(1)], value=m.group(2),
                          supported=_parse_list(m.group(3)), snippet=snippet)

    m = _RE_OPENAI_ONLY_DEFAULT.search(text)
    if m:
        return ParamError(kind="unsupported_value", params=[m.group(1)], value=m.group(2),
                          supported=[m.group(3)], snippet=snippet)

    m = _RE_VLLM_UNEXPECTED_VALUE.search(text)
    if m:
        pname = re.sub(r"\s+", "_", m.group(1).strip().lower())
        return ParamError(kind="unsupported_value", params=[pname], value=m.group(2),
                          supported=_parse_list(m.group(3)), snippet=snippet)

    m = _RE_OPENAI_RENAMED.search(text)
    if m:
        return ParamError(kind="renamed_param", params=[m.group(1)], rename_to=m.group(2), snippet=snippet)

    m = _RE_OPENAI_UNSUPPORTED.search(text) or _RE_NOT_SUPPORTED_WITH_MODEL.search(text)
    if m:
        return ParamError(kind="unknown_param", params=[m.group(1)], snippet=snippet)

    m = _RE_UNRECOGNIZED_ARG.search(text)
    if m:
        params = [p for p in _parse_list(m.group(1)) if p]
        if params:
            return ParamError(kind="unknown_param", params=params, snippet=snippet)

    if _RE_EXTRA_FORBIDDEN.search(text) or (isinstance(body, dict) and _extra_forbidden_params(body)):
        params = _extra_forbidden_params(body) if isinstance(body, dict) else []
        if params:
            return ParamError(kind="unknown_param", params=params, snippet=snippet)

    if _RE_MODEL_NOT_FOUND.search(text):
        return ParamError(kind="model_not_found", snippet=snippet)

    return None


def nearest_supported_value(value: str, supported: List[str]) -> Optional[str]:
    """Pick the closest supported value on the reasoning-effort scale, preferring the lower neighbour on ties."""
    if not supported:
        return None
    sup_lower = {s.lower(): s for s in supported}
    v = str(value).lower()
    if v in sup_lower:
        return None
    if v in REASONING_RANKS:
        vi = REASONING_RANKS[v]
        ranked = [(abs(REASONING_RANKS[s] - vi), REASONING_RANKS[s] > vi, sup_lower[s])
                  for s in sup_lower if s in REASONING_RANKS]
        if ranked:
            ranked.sort()
            return ranked[0][2]
    return supported[0]


def _coerce_like(target: str, original: Any) -> Any:
    """Preserve boolean/numeric type when suggesting a replacement for a bool/int/float parameter."""
    if isinstance(original, bool):
        low = str(target).strip().lower()
        if low == "true":
            return True
        if low == "false":
            return False
        return target
    if isinstance(original, (int, float)):
        try:
            if isinstance(original, int) and re.fullmatch(r"-?\d+", str(target).strip()):
                return int(target)
            return float(target) if "." in str(target) else int(target)
        except (ValueError, TypeError):
            try:
                return float(target)
            except (ValueError, TypeError):
                return target
    return target


def suggest_fixes(err: ParamError, payload: Dict[str, Any], tried: set, model: Optional[str] = None) -> List[Dict[str, Any]]:
    """
    Produce the next set of rewrite rules to try for ``err`` (least lossy first).
    ``tried`` holds rule signatures already attempted for this request; they are skipped.
    Rules are scoped to the failing model.
    """
    if not isinstance(payload, dict) or err.kind == "model_not_found":
        return []
    scope = f"^{re.escape(model)}$" if model else None
    fixes: List[Dict[str, Any]] = []

    def candidate(rule: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        n = normalize_rewrite_rule({**rule, "models": scope, "source": "auto"})
        if not n or rule_signature(n) in tried:
            return None
        return n

    for param in err.params:
        root = param.split(".", 1)[0]
        if root in NEVER_TOUCH_PARAMS:
            continue
        present = _get_path(payload, param) is not _MISSING

        if err.kind == "unsupported_param":
            # Ladder: LiteLLM passthrough first (keeps semantics), then drop.
            already_allowed = root in (payload.get("allowed_openai_params") or [])
            ladder = []
            if not already_allowed:
                ladder.append({"param": param, "action": "allow"})
            if root in AUTO_DROPPABLE_PARAMS:
                ladder.append({"param": param, "action": "drop"})
            for step in ladder:
                c = candidate(step)
                if c:
                    fixes.append(c)
                    break

        elif err.kind == "unsupported_value":
            if not present or err.value is None:
                continue
            cur_val = _get_path(payload, param)
            target = nearest_supported_value(err.value, err.supported)
            if target is not None:
                typed_target = _coerce_like(target, cur_val)
                c = candidate({"param": param, "action": "map_values", "values": {str(err.value): typed_target}})
                if c:
                    fixes.append(c)
                    continue
            if root in AUTO_DROPPABLE_PARAMS:
                c = candidate({"param": param, "action": "drop"})
                if c:
                    fixes.append(c)

        elif err.kind == "renamed_param":
            if present and err.rename_to:
                c = candidate({"param": param, "action": "rename", "to": err.rename_to})
                if c:
                    fixes.append(c)

        elif err.kind == "unknown_param":
            if present and root in AUTO_DROPPABLE_PARAMS:
                c = candidate({"param": param, "action": "drop"})
                if c:
                    fixes.append(c)

    return fixes


def stamp_learned(rule: Dict[str, Any], evidence: str) -> Dict[str, Any]:
    out = dict(rule)
    out["source"] = "auto"
    out["learned_at"] = _now_iso()
    ev = (redact_secrets((evidence or "").strip()) or "")[:240]
    out["evidence"] = ev
    out.setdefault("hits", 0)
    return out
