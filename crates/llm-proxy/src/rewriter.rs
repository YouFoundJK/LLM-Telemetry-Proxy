use crate::secrets::global_scrubber;
use proxy_types::{utc_iso_now, RewriteAction, RewriteRule, QUOTA_ERROR_PATTERNS};
use regex::{escape, Regex};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;
use uuid::Uuid;

pub const MAX_REPAIRS_PER_ROUTE: usize = 3;

const AUTO_DROPPABLE_PARAMS: &[&str] = &[
    "reasoning_effort",
    "temperature",
    "top_p",
    "top_k",
    "min_p",
    "seed",
    "parallel_tool_calls",
    "logprobs",
    "top_logprobs",
    "frequency_penalty",
    "presence_penalty",
    "repetition_penalty",
    "service_tier",
    "store",
    "metadata",
    "user",
    "logit_bias",
    "verbosity",
    "prompt_cache_key",
    "safety_identifier",
    "thinking",
    "reasoning",
    "include_reasoning",
    "chat_template_kwargs",
    "stream_options",
    "modalities",
    "prediction",
];

const NEVER_TOUCH_PARAMS: &[&str] = &[
    "model",
    "messages",
    "prompt",
    "input",
    "tools",
    "tool_choice",
    "response_format",
    "stream",
];

static RE_LITELLM_UNSUPPORTED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)does not support parameters?:\s*\[([^\[\]\r\n]+)\]").unwrap());
static RE_LITELLM_ALLOW_HINT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)allowed_openai_params").unwrap());
static RE_VLLM_UNEXPECTED_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)Unexpected\s+([a-z_]+(?:\s+[a-z_]+){0,3})\s+['"]?([A-Za-z0-9_.-]+)['"]?\s*\.\s*Supported (?:types|values) are\s+([^\r\n"\}]+)"#).unwrap()
});
static RE_OPENAI_UNSUPPORTED_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)Unsupported value:\s*'([A-Za-z0-9_.]+)'\s+does not support\s+['"]?([A-Za-z0-9_.-]+)['"]?[^\r\n]*?Supported values are:?\s*([^\r\n"\}]+)"#).unwrap()
});
static RE_OPENAI_ONLY_DEFAULT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)Unsupported value:\s*'([A-Za-z0-9_.]+)'\s+does not support\s+['"]?([A-Za-z0-9_.-]+)['"]?[^\r\n]*?Only the default\s*\(([A-Za-z0-9_.-]+)\)\s*value is supported"#).unwrap()
});
static RE_OPENAI_RENAMED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)Unsupported parameter:\s*'([A-Za-z0-9_.]+)'[^\r\n]*?[Uu]se\s+'([A-Za-z0-9_.]+)'\s+instead").unwrap()
});
static RE_OPENAI_UNSUPPORTED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)Unsupported parameter:\s*'([A-Za-z0-9_.]+)'").unwrap());
static RE_UNRECOGNIZED_ARG: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)Unrecognized request arguments? supplied:\s*([A-Za-z0-9_., \t]+)(?:[\r\n.]|$)").unwrap());
static RE_NOT_SUPPORTED_WITH_MODEL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)['"]([A-Za-z0-9_.]+)['"]\s+is not supported (?:with|by|for) this model"#).unwrap());
static RE_EXTRA_FORBIDDEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)extra[_ ]forbidden|Extra inputs are not permitted").unwrap());
static RE_MODEL_NOT_FOUND: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(invalid model name|model[_ ]not[_ ]found|no such model|unknown model|model\s+['"`]?[A-Za-z0-9_./:@-]+['"`]?\s+(?:is\s+)?(?:not found|does not exist|not available)|(?:(?:key|team|user)\s+)?not allowed to access model|does not have access to model|the model\s+[`'" ]?[A-Za-z0-9_./:@-]+[`'" ]?\s+does not exist)"#,
    )
    .unwrap()
});
static RE_DEFAULT_TAG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\(default\)").unwrap());
static RE_LIST_SPLIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i),|\band\b|\bor\b|/").unwrap());
static RE_VALID_TOKEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_.-]+$").unwrap());
static RE_INT_STR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^-?\d+$").unwrap());

fn gen_rule_id() -> String {
    let hex = Uuid::new_v4().simple().to_string();
    format!("rw_{}", &hex[..8])
}

pub fn normalize_rewrite_rule(mut rule: RewriteRule) -> Option<RewriteRule> {
    let param = rule.param.trim().to_string();
    if param.is_empty() {
        return None;
    }
    let root = param.split('.').next().unwrap_or("");
    let is_manual_model_rewrite = root == "model"
        && !rule.source.eq_ignore_ascii_case("auto")
        && matches!(rule.action, RewriteAction::Set | RewriteAction::MapValues);
    if root == "model" && !is_manual_model_rewrite {
        return None;
    }
    rule.param = param.clone();
    if rule.id.trim().is_empty() {
        rule.id = gen_rule_id();
    }
    rule.models = rule
        .models
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    if let Some(pat) = rule.models.as_deref() {
        if Regex::new(pat).is_err() {
            return None;
        }
    }
    rule.source = if rule.source.eq_ignore_ascii_case("auto") {
        "auto".to_string()
    } else {
        "manual".to_string()
    };

    match rule.action {
        RewriteAction::Rename => {
            let to = rule.to.as_deref().map(str::trim).unwrap_or("");
            if to.is_empty() || to == param {
                return None;
            }
            rule.to = Some(to.to_string());
        }
        RewriteAction::MapValues => {
            let vals = rule.values.as_ref()?;
            if vals.is_empty() {
                return None;
            }
        }
        RewriteAction::Set => {
            rule.value.as_ref()?;
        }
        RewriteAction::Allow | RewriteAction::Drop => {}
    }

    if let Some(ev) = rule.evidence.as_mut() {
        if ev.len() > 400 {
            ev.truncate(400);
        }
    }
    Some(rule)
}

pub fn normalize_rewrites(rules: Vec<RewriteRule>) -> Vec<RewriteRule> {
    let mut out = Vec::new();
    let mut seen_ids = HashSet::new();
    for r in rules {
        let Some(mut n) = normalize_rewrite_rule(r) else {
            continue;
        };
        while !seen_ids.insert(n.id.clone()) {
            n.id = gen_rule_id();
        }
        out.push(n);
    }
    out
}

pub fn rule_signature(rule: &RewriteRule) -> (String, RewriteAction, Option<String>, String) {
    let extra = match rule.action {
        RewriteAction::Rename => rule.to.clone().unwrap_or_default(),
        RewriteAction::MapValues => {
            let mut pairs: Vec<String> = rule
                .values
                .as_ref()
                .map(|m| m.iter().map(|(k, v)| format!("{k}={v}")).collect())
                .unwrap_or_default();
            pairs.sort();
            pairs.join(",")
        }
        RewriteAction::Set => rule.value.as_ref().map(|v| v.to_string()).unwrap_or_default(),
        _ => String::new(),
    };
    (
        rule.param.clone(),
        rule.action,
        rule.models.clone(),
        extra,
    )
}

pub fn describe_rule(rule: &RewriteRule) -> String {
    let s = match rule.action {
        RewriteAction::Rename => format!("{}:rename->{}", rule.param, rule.to.as_deref().unwrap_or("")),
        RewriteAction::MapValues => {
            let pairs: Vec<String> = rule
                .values
                .as_ref()
                .map(|m| m.iter().map(|(k, v)| format!("{k}->{v}")).collect())
                .unwrap_or_default();
            format!("{}:map({})", rule.param, pairs.join(","))
        }
        RewriteAction::Set => format!("{}:set", rule.param),
        RewriteAction::Allow => format!("{}:allow", rule.param),
        RewriteAction::Drop => format!("{}:drop", rule.param),
    };
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn get_path<'a>(obj: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = obj;
    for part in path.split('.') {
        cur = cur.as_object()?.get(part)?;
    }
    Some(cur)
}

fn set_path(obj: &mut Value, path: &str, value: Value) {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.is_empty() {
        return;
    }
    let mut cur = obj;
    for &part in &parts[..parts.len() - 1] {
        if !cur.is_object() {
            *cur = Value::Object(Map::new());
        }
        let map = cur.as_object_mut().unwrap();
        cur = map
            .entry(part.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !cur.is_object() {
            *cur = Value::Object(Map::new());
        }
    }
    if !cur.is_object() {
        *cur = Value::Object(Map::new());
    }
    cur.as_object_mut()
        .unwrap()
        .insert(parts[parts.len() - 1].to_string(), value);
}

fn del_path(obj: &mut Value, path: &str) -> bool {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.is_empty() || get_path(obj, path).is_none() {
        return false;
    }
    let mut cur = obj;
    for &part in &parts[..parts.len() - 1] {
        let Some(next) = cur.as_object_mut().and_then(|m| m.get_mut(part)) else {
            return false;
        };
        cur = next;
    }
    cur.as_object_mut()
        .and_then(|m| m.remove(parts[parts.len() - 1]))
        .is_some()
}

fn apply_rule(body: &mut Value, rule: &RewriteRule) -> bool {
    let root = rule.param.split('.').next().unwrap_or("");
    let is_manual_model_rewrite = root == "model"
        && !rule.source.eq_ignore_ascii_case("auto")
        && matches!(rule.action, RewriteAction::Set | RewriteAction::MapValues);
    if root == "model" && !is_manual_model_rewrite {
        return false;
    }
    if rule.action == RewriteAction::Set {
        let Some(target_val) = rule.value.as_ref() else {
            return false;
        };
        if get_path(body, &rule.param) == Some(target_val) {
            return false;
        }
        set_path(body, &rule.param, target_val.clone());
        return true;
    }

    let Some(current) = get_path(body, &rule.param).cloned() else {
        return false;
    };

    match rule.action {
        RewriteAction::Allow => {
            let Some(map) = body.as_object_mut() else {
                return false;
            };
            let entry = map
                .entry("allowed_openai_params".to_string())
                .or_insert_with(|| Value::Array(Vec::new()));
            if !entry.is_array() {
                *entry = Value::Array(Vec::new());
            }
            let arr = entry.as_array_mut().unwrap();
            if arr.iter().any(|v| v.as_str() == Some(root)) {
                return false;
            }
            arr.push(Value::String(root.to_string()));
            true
        }
        RewriteAction::Drop => del_path(body, &rule.param),
        RewriteAction::Rename => {
            let Some(to) = rule.to.as_deref() else {
                return false;
            };
            del_path(body, &rule.param);
            set_path(body, to, current);
            true
        }
        RewriteAction::MapValues => {
            let Some(mapping) = rule.values.as_ref() else {
                return false;
            };
            let lookup_keys: Vec<String> = match &current {
                Value::String(s) => vec![s.clone()],
                Value::Bool(b) => vec![if *b { "true" } else { "false" }.to_string()],
                Value::Number(n) => vec![n.to_string()],
                other => vec![other.to_string()],
            };
            for k in lookup_keys {
                if let Some(new_val) = mapping.get(&k) {
                    if new_val.is_null() {
                        return del_path(body, &rule.param);
                    }
                    if new_val == &current {
                        return false;
                    }
                    set_path(body, &rule.param, new_val.clone());
                    return true;
                }
            }
            false
        }
        RewriteAction::Set => unreachable!(),
    }
}

pub struct CompiledRewriter {
    rules: Vec<(RewriteRule, Option<Regex>)>,
}

fn rule_would_mutate(body: &Value, rule: &RewriteRule) -> bool {
    let root = rule.param.split('.').next().unwrap_or("");
    let is_manual_model_rewrite = root == "model"
        && !rule.source.eq_ignore_ascii_case("auto")
        && matches!(rule.action, RewriteAction::Set | RewriteAction::MapValues);
    if root == "model" && !is_manual_model_rewrite {
        return false;
    }
    if rule.action == RewriteAction::Set {
        let Some(target_val) = rule.value.as_ref() else {
            return false;
        };
        return get_path(body, &rule.param) != Some(target_val);
    }
    let Some(current) = get_path(body, &rule.param) else {
        return false;
    };
    match rule.action {
        RewriteAction::Allow => {
            let Some(map) = body.as_object() else {
                return false;
            };
            match map.get("allowed_openai_params").and_then(|v| v.as_array()) {
                Some(arr) => !arr.iter().any(|v| v.as_str() == Some(root)),
                None => true,
            }
        }
        RewriteAction::Drop => true,
        RewriteAction::Rename => rule.to.as_deref().is_some_and(|to| to != rule.param),
        RewriteAction::MapValues => {
            let Some(mapping) = rule.values.as_ref() else {
                return false;
            };
            let lookup = match current {
                Value::String(s) => std::borrow::Cow::Borrowed(s.as_str()),
                Value::Bool(b) => std::borrow::Cow::Borrowed(if *b { "true" } else { "false" }),
                Value::Number(n) => std::borrow::Cow::Owned(n.to_string()),
                other => std::borrow::Cow::Owned(other.to_string()),
            };
            match mapping.get(lookup.as_ref()) {
                Some(new_val) => new_val.is_null() || new_val != current,
                None => false,
            }
        }
        RewriteAction::Set => unreachable!(),
    }
}

impl CompiledRewriter {
    pub fn compile(rules: &[RewriteRule]) -> Option<Self> {
        let compiled: Vec<(RewriteRule, Option<Regex>)> = rules
            .iter()
            .filter(|r| r.enabled)
            .cloned()
            .map(|r| {
                let re = r
                    .models
                    .as_deref()
                    .and_then(|pat| Regex::new(&format!("(?i){pat}")).ok());
                (r, re)
            })
            .collect();
        if compiled.is_empty() {
            None
        } else {
            Some(Self { rules: compiled })
        }
    }

    pub fn apply(&self, payload: &Value, model: Option<&str>) -> Option<(Value, Vec<RewriteRule>)> {
        if !payload.is_object() || self.rules.is_empty() {
            return None;
        }
        let model_s = model.unwrap_or("");
        let mut body: Option<Value> = None;
        let mut fired = Vec::new();
        for (rule, mre) in &self.rules {
            if let Some(re) = mre {
                if !re.is_match(model_s) {
                    continue;
                }
            }
            let check_target = body.as_ref().unwrap_or(payload);
            if !rule_would_mutate(check_target, rule) {
                continue;
            }
            let target = body.get_or_insert_with(|| payload.clone());
            if apply_rule(target, rule) {
                fired.push(rule.clone());
            }
        }
        if fired.is_empty() {
            None
        } else {
            body.map(|b| (b, fired))
        }
    }

    pub fn rewrite_model_for_decision(&self, payload: &mut Value, model: Option<&str>) -> bool {
        if !payload.is_object() || self.rules.is_empty() {
            return false;
        }
        let model_s = model.unwrap_or("");
        let mut changed = false;
        for (rule, mre) in &self.rules {
            if rule.param != "model"
                || rule.source.eq_ignore_ascii_case("auto")
                || !matches!(rule.action, RewriteAction::Set | RewriteAction::MapValues)
            {
                continue;
            }
            if let Some(re) = mre {
                if !re.is_match(model_s) {
                    continue;
                }
            }
            if let Some(obj) = payload.as_object_mut() {
                if let Some(top_model) = obj.get("model").and_then(|v| v.as_str()) {
                    if let Some(mapped) = map_model_value(top_model, rule) {
                        obj.insert("model".to_string(), Value::String(mapped));
                        changed = true;
                    }
                }
                if let Some(Value::Array(reqs)) = obj.get_mut("requests") {
                    for item in reqs {
                        if let Some(item_obj) = item.as_object_mut() {
                            if let Some(req_model) = item_obj.get("model").and_then(|v| v.as_str())
                            {
                                if let Some(mapped) = map_model_value(req_model, rule) {
                                    item_obj.insert("model".to_string(), Value::String(mapped));
                                    changed = true;
                                }
                            }
                        }
                    }
                }
            }
        }
        changed
    }
}

fn map_model_value(current: &str, rule: &RewriteRule) -> Option<String> {
    match rule.action {
        RewriteAction::Set => {
            let target = rule.value.as_ref()?.as_str()?.trim();
            if target.is_empty() || target == current {
                None
            } else {
                Some(target.to_string())
            }
        }
        RewriteAction::MapValues => {
            let mapped = rule.values.as_ref()?.get(current)?.as_str()?.trim();
            if mapped.is_empty() || mapped == current {
                None
            } else {
                Some(mapped.to_string())
            }
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParamErrorKind {
    UnsupportedParam,
    UnsupportedValue,
    UnknownParam,
    RenamedParam,
    ModelNotFound,
}

#[derive(Debug, Clone)]
pub struct ParamError {
    pub kind: ParamErrorKind,
    pub params: Vec<String>,
    pub value: Option<String>,
    pub supported: Vec<String>,
    pub rename_to: Option<String>,
    pub litellm_allow_hint: bool,
    pub snippet: String,
}

fn flatten_error_text(body: Option<&Value>, raw_text: Option<&str>) -> String {
    let mut parts = Vec::new();
    let mut total_len = 0usize;

    fn walk(v: &Value, depth: usize, parts: &mut Vec<String>, total_len: &mut usize) {
        if depth > 4 || *total_len >= 4096 {
            return;
        }
        match v {
            Value::String(s) => {
                let take = (4096 - *total_len).min(s.len());
                let chunk: String = s.chars().take(take).collect();
                *total_len += chunk.len() + 1;
                parts.push(chunk);
            }
            Value::Object(map) => {
                for k in ["message", "error", "detail", "msg", "type", "code", "param", "loc"] {
                    if let Some(val) = map.get(k) {
                        walk(val, depth + 1, parts, total_len);
                        if *total_len >= 4096 {
                            break;
                        }
                    }
                }
            }
            Value::Array(arr) => {
                for item in arr.iter().take(20) {
                    walk(item, depth + 1, parts, total_len);
                    if *total_len >= 4096 {
                        break;
                    }
                }
            }
            Value::Number(n) => {
                let s = n.to_string();
                *total_len += s.len() + 1;
                parts.push(s);
            }
            _ => {}
        }
    }

    if let Some(val) = body {
        walk(val, 0, &mut parts, &mut total_len);
    }
    let joined = parts.join("\n");
    if !joined.is_empty() {
        return joined.chars().take(4096).collect();
    }
    raw_text.unwrap_or("").chars().take(4096).collect()
}

fn parse_list(raw: &str) -> Vec<String> {
    let cleaned = RE_DEFAULT_TAG.replace_all(raw, "");
    let mut out = Vec::new();
    for tok in RE_LIST_SPLIT.split(&cleaned) {
        let t = tok.trim_matches(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | '`' | '.'));
        if !t.is_empty() && RE_VALID_TOKEN.is_match(t) {
            out.push(t.to_string());
        }
    }
    out
}

fn extra_forbidden_params(body: Option<&Value>) -> Vec<String> {
    let Some(Value::Object(map)) = body else {
        return Vec::new();
    };
    let detail = map
        .get("detail")
        .or_else(|| map.get("error").and_then(|e| e.get("detail")));
    let Some(Value::Array(items)) = detail else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for d in items {
        let Some(obj) = d.as_object() else {
            continue;
        };
        let typ = obj.get("type").and_then(|v| v.as_str()).unwrap_or("").to_ascii_lowercase();
        let msg = obj.get("msg").and_then(|v| v.as_str()).unwrap_or("").to_ascii_lowercase();
        if typ.contains("extra") || msg.contains("not permitted") {
            if let Some(Value::Array(loc)) = obj.get("loc") {
                if let Some(last) = loc.last().and_then(|v| v.as_str()) {
                    if !last.is_empty() && last != "body" {
                        found.push(last.to_string());
                    }
                }
            }
        }
    }
    found
}

pub fn classify_upstream_error(
    status_code: Option<u16>,
    body: Option<&Value>,
    raw_text: Option<&str>,
) -> Option<ParamError> {
    let code = status_code?;
    if !matches!(code, 400 | 401 | 403 | 404 | 405 | 409 | 422) {
        return None;
    }

    let text = flatten_error_text(body, raw_text);
    let snippet: String = text
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(300)
        .collect();
    let text_lower = text.to_ascii_lowercase();

    if QUOTA_ERROR_PATTERNS.iter().any(|pat| text_lower.contains(pat)) {
        return None;
    }

    if let Some(caps) = RE_LITELLM_UNSUPPORTED.captures(&text) {
        let params = parse_list(&caps[1]);
        if !params.is_empty() {
            return Some(ParamError {
                kind: ParamErrorKind::UnsupportedParam,
                params,
                value: None,
                supported: Vec::new(),
                rename_to: None,
                litellm_allow_hint: RE_LITELLM_ALLOW_HINT.is_match(&text) || text_lower.contains("litellm"),
                snippet,
            });
        }
    }

    if let Some(caps) = RE_OPENAI_UNSUPPORTED_VALUE.captures(&text) {
        return Some(ParamError {
            kind: ParamErrorKind::UnsupportedValue,
            params: vec![caps[1].to_string()],
            value: Some(caps[2].to_string()),
            supported: parse_list(&caps[3]),
            rename_to: None,
            litellm_allow_hint: false,
            snippet,
        });
    }

    if let Some(caps) = RE_OPENAI_ONLY_DEFAULT.captures(&text) {
        return Some(ParamError {
            kind: ParamErrorKind::UnsupportedValue,
            params: vec![caps[1].to_string()],
            value: Some(caps[2].to_string()),
            supported: vec![caps[3].to_string()],
            rename_to: None,
            litellm_allow_hint: false,
            snippet,
        });
    }

    if let Some(caps) = RE_VLLM_UNEXPECTED_VALUE.captures(&text) {
        let pname = caps[1]
            .trim()
            .to_ascii_lowercase()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join("_");
        return Some(ParamError {
            kind: ParamErrorKind::UnsupportedValue,
            params: vec![pname],
            value: Some(caps[2].to_string()),
            supported: parse_list(&caps[3]),
            rename_to: None,
            litellm_allow_hint: false,
            snippet,
        });
    }

    if let Some(caps) = RE_OPENAI_RENAMED.captures(&text) {
        return Some(ParamError {
            kind: ParamErrorKind::RenamedParam,
            params: vec![caps[1].to_string()],
            value: None,
            supported: Vec::new(),
            rename_to: Some(caps[2].to_string()),
            litellm_allow_hint: false,
            snippet,
        });
    }

    if let Some(caps) = RE_OPENAI_UNSUPPORTED
        .captures(&text)
        .or_else(|| RE_NOT_SUPPORTED_WITH_MODEL.captures(&text))
    {
        return Some(ParamError {
            kind: ParamErrorKind::UnknownParam,
            params: vec![caps[1].to_string()],
            value: None,
            supported: Vec::new(),
            rename_to: None,
            litellm_allow_hint: false,
            snippet,
        });
    }

    if let Some(caps) = RE_UNRECOGNIZED_ARG.captures(&text) {
        let params = parse_list(&caps[1]);
        if !params.is_empty() {
            return Some(ParamError {
                kind: ParamErrorKind::UnknownParam,
                params,
                value: None,
                supported: Vec::new(),
                rename_to: None,
                litellm_allow_hint: false,
                snippet,
            });
        }
    }

    let extra_params = extra_forbidden_params(body);
    if RE_EXTRA_FORBIDDEN.is_match(&text) && !extra_params.is_empty() {
        return Some(ParamError {
            kind: ParamErrorKind::UnknownParam,
            params: extra_params,
            value: None,
            supported: Vec::new(),
            rename_to: None,
            litellm_allow_hint: false,
            snippet,
        });
    }

    if RE_MODEL_NOT_FOUND.is_match(&text) {
        return Some(ParamError {
            kind: ParamErrorKind::ModelNotFound,
            params: Vec::new(),
            value: None,
            supported: Vec::new(),
            rename_to: None,
            litellm_allow_hint: false,
            snippet,
        });
    }

    None
}

fn reasoning_rank(s: &str) -> Option<i32> {
    match s.to_ascii_lowercase().as_str() {
        "off" | "none" => Some(0),
        "minimal" => Some(1),
        "low" => Some(2),
        "medium" | "med" => Some(3),
        "high" => Some(4),
        "xhigh" | "max" => Some(5),
        _ => None,
    }
}

pub fn nearest_supported_value(value: &str, supported: &[String]) -> Option<String> {
    if supported.is_empty() {
        return None;
    }
    let v_lower = value.to_ascii_lowercase();
    if supported.iter().any(|s| s.eq_ignore_ascii_case(&v_lower)) {
        return None;
    }
    if let Some(vi) = reasoning_rank(&v_lower) {
        let mut ranked: Vec<(i32, bool, &String)> = supported
            .iter()
            .filter_map(|s| reasoning_rank(s).map(|si| ((si - vi).abs(), si > vi, s)))
            .collect();
        if !ranked.is_empty() {
            ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(b.2)));
            return Some(ranked[0].2.clone());
        }
    }
    Some(supported[0].clone())
}

fn coerce_like(target: &str, original: &Value) -> Value {
    match original {
        Value::Bool(_) => match target.trim().to_ascii_lowercase().as_str() {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => Value::String(target.to_string()),
        },
        Value::Number(n) => {
            let trimmed = target.trim();
            if (n.is_i64() || n.is_u64()) && RE_INT_STR.is_match(trimmed) {
                if let Ok(i) = trimmed.parse::<i64>() {
                    return Value::Number(i.into());
                }
            }
            if let Ok(f) = trimmed.parse::<f64>() {
                if let Some(num) = serde_json::Number::from_f64(f) {
                    return Value::Number(num);
                }
            }
            Value::String(target.to_string())
        }
        _ => Value::String(target.to_string()),
    }
}

pub fn suggest_fixes(
    err: &ParamError,
    payload: &Value,
    tried_sigs: &HashSet<(String, RewriteAction, Option<String>, String)>,
    model: Option<&str>,
) -> Vec<RewriteRule> {
    if !payload.is_object() || err.kind == ParamErrorKind::ModelNotFound {
        return Vec::new();
    }
    let scope = model.map(|m| format!("^{}$", escape(m)));
    let mut fixes = Vec::new();

    let candidate = |param: &str,
                     action: RewriteAction,
                     to: Option<String>,
                     values: Option<BTreeMap<String, Value>>|
     -> Option<RewriteRule> {
        let rule = RewriteRule {
            id: gen_rule_id(),
            enabled: true,
            param: param.to_string(),
            action,
            models: scope.clone(),
            source: "auto".to_string(),
            to,
            values,
            value: None,
            note: None,
            learned_at: None,
            evidence: None,
            hits: None,
            last_applied: None,
        };
        let norm = normalize_rewrite_rule(rule)?;
        if tried_sigs.contains(&rule_signature(&norm)) {
            None
        } else {
            Some(norm)
        }
    };

    for param in &err.params {
        let root = param.split('.').next().unwrap_or("");
        if NEVER_TOUCH_PARAMS.contains(&root) {
            continue;
        }
        let current_opt = get_path(payload, param);

        match err.kind {
            ParamErrorKind::UnsupportedParam => {
                let already_allowed = payload
                    .get("allowed_openai_params")
                    .and_then(|v| v.as_array())
                    .map(|arr| arr.iter().any(|x| x.as_str() == Some(root)))
                    .unwrap_or(false);
                if !already_allowed {
                    if let Some(c) = candidate(param, RewriteAction::Allow, None, None) {
                        fixes.push(c);
                        continue;
                    }
                }
                if AUTO_DROPPABLE_PARAMS.contains(&root) {
                    if let Some(c) = candidate(param, RewriteAction::Drop, None, None) {
                        fixes.push(c);
                    }
                }
            }
            ParamErrorKind::UnsupportedValue => {
                let Some(cur_val) = current_opt else {
                    continue;
                };
                let Some(err_val) = err.value.as_deref() else {
                    continue;
                };
                if let Some(target) = nearest_supported_value(err_val, &err.supported) {
                    let typed_target = coerce_like(&target, cur_val);
                    let mut map = BTreeMap::new();
                    map.insert(err_val.to_string(), typed_target);
                    if let Some(c) = candidate(param, RewriteAction::MapValues, None, Some(map)) {
                        fixes.push(c);
                        continue;
                    }
                }
                if AUTO_DROPPABLE_PARAMS.contains(&root) {
                    if let Some(c) = candidate(param, RewriteAction::Drop, None, None) {
                        fixes.push(c);
                    }
                }
            }
            ParamErrorKind::RenamedParam => {
                if current_opt.is_some() {
                    if let Some(to) = err.rename_to.as_ref() {
                        if let Some(c) = candidate(param, RewriteAction::Rename, Some(to.clone()), None) {
                            fixes.push(c);
                        }
                    }
                }
            }
            ParamErrorKind::UnknownParam => {
                if current_opt.is_some() && AUTO_DROPPABLE_PARAMS.contains(&root) {
                    if let Some(c) = candidate(param, RewriteAction::Drop, None, None) {
                        fixes.push(c);
                    }
                }
            }
            ParamErrorKind::ModelNotFound => {}
        }
    }
    fixes
}

pub fn stamp_learned(mut rule: RewriteRule, evidence: &str) -> RewriteRule {
    rule.source = "auto".to_string();
    rule.learned_at = Some(utc_iso_now());
    let scrubbed = global_scrubber()
        .redact_secrets(evidence.trim())
        .chars()
        .take(240)
        .collect();
    rule.evidence = Some(scrubbed);
    if rule.hits.is_none() {
        rule.hits = Some(0);
    }
    rule
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_compiled_rewriter_never_mutates_model_and_applies_actions() {
        let mut map = BTreeMap::new();
        map.insert("minimal".to_string(), json!("low"));
        let rules = normalize_rewrites(vec![
            RewriteRule {
                id: String::new(),
                enabled: true,
                param: "reasoning_effort".to_string(),
                action: RewriteAction::MapValues,
                models: Some("^gpt-5$".to_string()),
                source: "manual".to_string(),
                to: None,
                values: Some(map),
                value: None,
                note: None,
                learned_at: None,
                evidence: None,
                hits: None,
                last_applied: None,
            },
            RewriteRule {
                id: String::new(),
                enabled: true,
                param: "max_tokens".to_string(),
                action: RewriteAction::Rename,
                models: None,
                source: "manual".to_string(),
                to: Some("max_completion_tokens".to_string()),
                values: None,
                value: None,
                note: None,
                learned_at: None,
                evidence: None,
                hits: None,
                last_applied: None,
            },
            RewriteRule {
                id: String::new(),
                enabled: true,
                param: "chat_template_kwargs.enable_thinking".to_string(),
                action: RewriteAction::Set,
                models: None,
                source: "manual".to_string(),
                to: None,
                values: None,
                value: Some(json!(true)),
                note: None,
                learned_at: None,
                evidence: None,
                hits: None,
                last_applied: None,
            },
        ]);

        let rw = CompiledRewriter::compile(&rules).unwrap();
        let payload = json!({
            "model": "gpt-5",
            "reasoning_effort": "minimal",
            "max_tokens": 100
        });
        let (out, fired) = rw.apply(&payload, Some("gpt-5")).unwrap();
        assert_eq!(fired.len(), 3);
        assert_eq!(out["model"], "gpt-5");
        assert_eq!(out["reasoning_effort"], "low");
        assert!(out.get("max_tokens").is_none());
        assert_eq!(out["max_completion_tokens"], 100);
        assert_eq!(out["chat_template_kwargs"]["enable_thinking"], true);
    }

    #[test]
    fn test_classify_and_suggest_fixes() {
        let body = json!({
            "error": {
                "message": "Unsupported value: 'reasoning_effort' does not support 'minimal'. Supported values are: 'low', 'medium', 'high'"
            }
        });
        let err = classify_upstream_error(Some(400), Some(&body), None).unwrap();
        assert_eq!(err.kind, ParamErrorKind::UnsupportedValue);
        assert_eq!(err.params, vec!["reasoning_effort"]);

        let payload = json!({"model": "o3", "reasoning_effort": "minimal"});
        let fixes = suggest_fixes(&err, &payload, &HashSet::new(), Some("o3"));
        assert_eq!(fixes.len(), 1);
        assert_eq!(fixes[0].action, RewriteAction::MapValues);
        assert_eq!(fixes[0].values.as_ref().unwrap().get("minimal"), Some(&json!("low")));
    }

    #[test]
    fn test_all_static_regexes_compile_and_classify_model_not_found() {
        let _ = (
            &*RE_LITELLM_UNSUPPORTED,
            &*RE_LITELLM_ALLOW_HINT,
            &*RE_VLLM_UNEXPECTED_VALUE,
            &*RE_OPENAI_UNSUPPORTED_VALUE,
            &*RE_OPENAI_ONLY_DEFAULT,
            &*RE_OPENAI_RENAMED,
            &*RE_OPENAI_UNSUPPORTED,
            &*RE_UNRECOGNIZED_ARG,
            &*RE_NOT_SUPPORTED_WITH_MODEL,
            &*RE_EXTRA_FORBIDDEN,
            &*RE_MODEL_NOT_FOUND,
            &*RE_DEFAULT_TAG,
            &*RE_LIST_SPLIT,
            &*RE_VALID_TOKEN,
            &*RE_INT_STR,
        );

        let mnf = classify_upstream_error(Some(404), None, Some("The model 'gpt-99' does not exist")).unwrap();
        assert_eq!(mnf.kind, ParamErrorKind::ModelNotFound);

        let litellm = classify_upstream_error(
            Some(400),
            None,
            Some("litellm: does not support parameters: ['reasoning_effort']. Set allowed_openai_params"),
        )
        .unwrap();
        assert_eq!(litellm.kind, ParamErrorKind::UnsupportedParam);
        assert!(litellm.litellm_allow_hint);

        let vllm = classify_upstream_error(
            Some(400),
            None,
            Some("Unexpected reasoning effort 'minimal'. Supported values are low, medium, high"),
        )
        .unwrap();
        assert_eq!(vllm.kind, ParamErrorKind::UnsupportedValue);

        let only_def = classify_upstream_error(
            Some(400),
            None,
            Some("Unsupported value: 'temperature' does not support '0.5'. Only the default (1) value is supported"),
        )
        .unwrap();
        assert_eq!(only_def.kind, ParamErrorKind::UnsupportedValue);
        assert_eq!(only_def.supported, vec!["1"]);

        let renamed = classify_upstream_error(
            Some(400),
            None,
            Some("Unsupported parameter: 'max_tokens' is not supported with this model. Use 'max_completion_tokens' instead."),
        )
        .unwrap();
        assert_eq!(renamed.kind, ParamErrorKind::RenamedParam);
        assert_eq!(renamed.rename_to.as_deref(), Some("max_completion_tokens"));

        let unrec = classify_upstream_error(
            Some(400),
            None,
            Some("Unrecognized request argument supplied: seed, verbosity."),
        )
        .unwrap();
        assert_eq!(unrec.kind, ParamErrorKind::UnknownParam);
    }
}
