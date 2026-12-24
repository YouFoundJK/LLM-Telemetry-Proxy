use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallType {
    Chat,
    Decision,
    Embedding,
    ModelList,
    ModelInfo,
    Props,
    Rerank,
    Other,
}

impl CallType {
    pub fn as_str(&self) -> &'static str {
        match self {
            CallType::Chat => "chat",
            CallType::Decision => "decision",
            CallType::Embedding => "embedding",
            CallType::ModelList => "model_list",
            CallType::ModelInfo => "model_info",
            CallType::Props => "props",
            CallType::Rerank => "rerank",
            CallType::Other => "other",
        }
    }

    pub fn is_simple_forward(&self) -> bool {
        matches!(
            self,
            CallType::ModelList | CallType::ModelInfo | CallType::Props | CallType::Other
        )
    }
}

pub fn is_decision_endpoint(path: &str) -> bool {
    let trimmed = if path.len() > 1 {
        path.trim_end_matches('/')
    } else {
        path
    };
    matches!(
        trimmed,
        "/v1/systemone"
            | "/systemone"
            | "/v1/systemone/batch"
            | "/systemone/batch"
            | "/v1/systemduo"
            | "/systemduo"
            | "/v1/decisions"
            | "/decisions"
            | "/v1/decisions/batch"
            | "/decisions/batch"
            | "/api/info"
            | "/v1/info"
    ) || trimmed.starts_with("/v1/systemone/")
        || trimmed.starts_with("/systemone/")
        || trimmed.starts_with("/v1/systemduo/")
        || trimmed.starts_with("/systemduo/")
        || trimmed.starts_with("/v1/decisions/")
        || trimmed.starts_with("/decisions/")
}

pub fn classify_endpoint(path: &str) -> CallType {
    if is_decision_endpoint(path) {
        CallType::Decision
    } else if path.contains("/chat/completions") || path.contains("/completions") {
        CallType::Chat
    } else if path.contains("/embeddings") {
        CallType::Embedding
    } else if path.ends_with("/models") && !path.contains("/models/") {
        CallType::ModelList
    } else if path.contains("/models/") {
        CallType::ModelInfo
    } else if path.contains("/props") {
        CallType::Props
    } else if path.contains("/rerank") {
        CallType::Rerank
    } else {
        CallType::Other
    }
}

pub fn utc_iso_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false)
}

#[derive(Debug, Clone)]
pub struct ApiCallRecord {
    pub timestamp: String,
    pub model: String,
    pub endpoint: String,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub ttfb_ms: Option<f64>,
    pub total_ms: Option<f64>,
    pub tokens_per_s: Option<f64>,
    pub server_running: Option<f64>,
    pub server_tok_s: Option<f64>,
    pub server_model: Option<String>,
    pub status_code: Option<i64>,
    pub error: Option<String>,
    pub call_type: String,
    pub calls_count: i64,
    pub route_name: Option<String>,
    pub upstream_url: Option<String>,
    pub retries_attempted: i64,
    pub absorbed_429: i64,
}

#[derive(Debug, Clone)]
pub struct ProxyCallRecord {
    pub timestamp: String,
    pub endpoint: String,
    pub method: String,
    pub call_type: String,
    pub model: String,
    pub status_code: Option<i64>,
    pub error: Option<String>,
    pub logged: i64,
    pub ttfb_ms: Option<f64>,
    pub total_ms: Option<f64>,
    pub calls_count: i64,
    pub route_name: Option<String>,
    pub upstream_url: Option<String>,
    pub retries_attempted: i64,
    pub absorbed_429: i64,
}

#[derive(Debug, Clone)]
pub enum MappingTarget {
    Single(String),
    Dated(BTreeMap<String, String>),
}

#[derive(Debug, Clone, Default)]
pub struct ModelMapping {
    path: Option<PathBuf>,
    last_mtime: Option<SystemTime>,
    entries: HashMap<String, MappingTarget>,
}

impl ModelMapping {
    pub fn find_path(repo_root: &Path) -> Option<PathBuf> {
        let candidates = [
            repo_root.join("data").join("model_mapping.json"),
            repo_root.join("model_mapping.json"),
            repo_root.join("data").join("model_mappings.json"),
        ];
        candidates.into_iter().find(|p| p.exists())
    }

    pub fn load_from_repo(repo_root: &Path) -> Self {
        let mut m = Self {
            path: Self::find_path(repo_root),
            last_mtime: None,
            entries: HashMap::new(),
        };
        m.reload_if_changed();
        m
    }

    pub fn from_json_value(val: &Value) -> Self {
        let mut m = Self::default();
        if let Some(obj) = val.as_object() {
            m.entries = parse_mapping_obj(obj);
        }
        m
    }

    pub fn has_path(&self) -> bool {
        self.path.is_some()
    }

    pub fn reload_if_changed(&mut self) {
        let Some(p) = self.path.as_ref() else {
            return;
        };
        let Ok(meta) = fs::metadata(p) else {
            return;
        };
        let Ok(mtime) = meta.modified() else {
            return;
        };
        if self.last_mtime == Some(mtime) && !self.entries.is_empty() {
            return;
        }
        if let Ok(text) = fs::read_to_string(p) {
            if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(&text) {
                self.entries = parse_mapping_obj(&obj);
                self.last_mtime = Some(mtime);
            }
        }
    }

    pub fn resolve(
        &self,
        model_name: Option<&str>,
        timestamp: Option<&str>,
        default_empty: &str,
    ) -> String {
        let Some(raw) = model_name else {
            return default_empty.to_string();
        };
        if raw.is_empty() {
            return default_empty.to_string();
        }
        if self.entries.is_empty() {
            return raw.to_string();
        }
        let lower = raw.trim().to_ascii_lowercase();
        let Some(target) = self.entries.get(&lower) else {
            return raw.to_string();
        };
        match target {
            MappingTarget::Single(s) => s.clone(),
            MappingTarget::Dated(map) => {
                if map.is_empty() {
                    return raw.to_string();
                }
                let Some(ts) = timestamp else {
                    return map.values().next_back().cloned().unwrap_or_else(|| raw.to_string());
                };
                let ts_date: String = ts.chars().take(10).collect();
                let mut matched = map.values().next().cloned().unwrap_or_else(|| raw.to_string());
                for (d, name) in map {
                    if d.as_str() <= ts_date.as_str() {
                        matched = name.clone();
                    } else {
                        break;
                    }
                }
                matched
            }
        }
    }
}

fn parse_mapping_obj(obj: &serde_json::Map<String, Value>) -> HashMap<String, MappingTarget> {
    let mut out = HashMap::new();
    for (k, v) in obj {
        let key = k.trim().to_ascii_lowercase();
        match v {
            Value::String(s) => {
                out.insert(key, MappingTarget::Single(s.clone()));
            }
            Value::Array(arr) => {
                if let Some(Value::String(first)) = arr.first() {
                    out.insert(key, MappingTarget::Single(first.clone()));
                }
            }
            Value::Object(dates) => {
                let mut btree = BTreeMap::new();
                for (dk, dv) in dates {
                    if let Some(ds) = dv.as_str() {
                        btree.insert(dk.clone(), ds.to_string());
                    }
                }
                if !btree.is_empty() {
                    out.insert(key, MappingTarget::Dated(btree));
                }
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decision_endpoint_classification() {
        for path in [
            "/v1/systemone",
            "/systemone",
            "/v1/systemone/batch",
            "/systemone/batch",
            "/v1/systemone/batch/",
            "/v1/systemduo",
            "/systemduo",
            "/v1/decisions",
            "/v1/decisions/batch",
            "/api/info",
            "/v1/info",
        ] {
            assert!(is_decision_endpoint(path), "expected decision: {path}");
            assert_eq!(classify_endpoint(path), CallType::Decision, "path: {path}");
        }
        assert!(!CallType::Decision.is_simple_forward());
        assert_eq!(CallType::Decision.as_str(), "decision");
        assert!(!is_decision_endpoint("/v1/chat/completions"));
        assert!(!is_decision_endpoint("/v1/models"));
        assert_eq!(classify_endpoint("/v1/chat/completions"), CallType::Chat);
    }
}
