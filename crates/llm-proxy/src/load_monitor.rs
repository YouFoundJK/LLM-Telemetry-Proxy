use proxy_types::ModelMapping;
use reqwest::Client;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

pub const DEFAULT_STATUS_API: &str = "https://llm.ai.e-infra.cz/status/api/v1/models";
const CACHE_TTL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct ModelLoadEntry {
    pub running: f64,
    pub tok_s: f64,
    pub waiting: f64,
}

struct LoadCache {
    ts: Option<Instant>,
    data: HashMap<String, ModelLoadEntry>,
}

pub struct ServerLoadMonitor {
    status_url: String,
    client: Client,
    cache: Mutex<LoadCache>,
    mapping: parking_lot::RwLock<ModelMapping>,
}

impl ServerLoadMonitor {
    pub fn new(status_url: Option<String>, mapping: ModelMapping) -> Arc<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap_or_else(|_| Client::new());
        Self::with_client(status_url, mapping, client)
    }

    pub fn with_client(status_url: Option<String>, mapping: ModelMapping, client: Client) -> Arc<Self> {
        Arc::new(Self {
            status_url: status_url.unwrap_or_else(|| DEFAULT_STATUS_API.to_string()),
            client,
            cache: Mutex::new(LoadCache {
                ts: None,
                data: HashMap::new(),
            }),
            mapping: parking_lot::RwLock::new(mapping),
        })
    }

    pub fn cached_models_count(&self) -> usize {
        self.cache.try_lock().map(|g| g.data.len()).unwrap_or(0)
    }

    pub fn update_mapping(&self, mapping: ModelMapping) {
        *self.mapping.write() = mapping;
    }

    pub fn get_cached_model_queue(&self, models: &[&str]) -> Vec<(String, f64, f64)> {
        let Ok(guard) = self.cache.try_lock() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for &name in models {
            if let Some(entry) = guard.data.get(name) {
                out.push((name.to_string(), entry.running, entry.waiting));
            }
        }
        out
    }

    pub async fn fetch_server_load(&self, model_hint: Option<&str>) -> Option<(f64, f64, String)> {
        let hint = model_hint.map(str::trim).filter(|s| !s.is_empty())?;
        let data = self.get_or_refresh_cache().await?;
        self.resolve_hint(hint, &data)
    }

    async fn get_or_refresh_cache(&self) -> Option<HashMap<String, ModelLoadEntry>> {
        let mut guard = self.cache.lock().await;
        if let Some(ts) = guard.ts {
            if ts.elapsed() < CACHE_TTL && !guard.data.is_empty() {
                return Some(guard.data.clone());
            }
        }

        let resp = self
            .client
            .get(&self.status_url)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .ok()?;
        let raw: Value = resp.json().await.ok()?;
        let items = raw.as_array()?;

        let mut parsed = HashMap::new();
        for m in items {
            let Some(obj) = m.as_object() else {
                continue;
            };
            if obj.get("status").and_then(|v| v.as_str()) != Some("online") {
                continue;
            }
            let name = obj
                .get("model_name")
                .and_then(|v| v.as_str())
                .or_else(|| obj.get("container").and_then(|v| v.as_str()))
                .unwrap_or("?")
                .to_string();
            let latest = obj.get("latest").and_then(|v| v.as_object());
            let running = latest
                .and_then(|l| l.get("num_requests_running"))
                .and_then(|v| if v.is_object() { None } else { v.as_f64() })
                .unwrap_or(0.0);
            let tok_s = latest
                .and_then(|l| l.get("generation_tokens_rate"))
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let waiting = latest
                .and_then(|l| l.get("num_requests_waiting"))
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            parsed.insert(name, ModelLoadEntry { running, tok_s, waiting });
        }

        guard.data = parsed.clone();
        guard.ts = Some(Instant::now());
        Some(parsed)
    }

    fn resolve_hint(
        &self,
        hint: &str,
        data: &HashMap<String, ModelLoadEntry>,
    ) -> Option<(f64, f64, String)> {
        if data.is_empty() {
            return None;
        }
        let norm_data: HashMap<String, String> = data
            .keys()
            .map(|k| (k.trim().to_ascii_lowercase(), k.clone()))
            .collect();

        let m_str = hint.trim().to_ascii_lowercase();
        let canon_str = self
            .mapping
            .read()
            .resolve(Some(hint), None, "")
            .trim()
            .to_ascii_lowercase();

        let candidates = [
            m_str.clone(),
            canon_str.clone(),
            m_str.replace("-thinking", "").replace("_thinking", ""),
            canon_str.replace("-thinking", "").replace("_thinking", ""),
        ];

        for cand in candidates {
            if cand.is_empty() {
                continue;
            }
            if let Some(orig) = norm_data.get(&cand) {
                if let Some(entry) = data.get(orig) {
                    return Some((entry.running, entry.tok_s, orig.clone()));
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_resolve_hint_exact_canonical_and_thinking_stripped() {
        let mapping = ModelMapping::from_json_value(&json!({
            "my-alias": "Qwen/Qwen3-235B"
        }));
        let monitor = ServerLoadMonitor::new(None, mapping);
        let mut data = HashMap::new();
        data.insert(
            "Qwen/Qwen3-235B".to_string(),
            ModelLoadEntry {
                running: 3.0,
                tok_s: 42.5,
                waiting: 0.0,
            },
        );
        data.insert(
            "deepseek-r1".to_string(),
            ModelLoadEntry {
                running: 1.0,
                tok_s: 18.0,
                waiting: 0.0,
            },
        );

        let r1 = monitor.resolve_hint("my-alias", &data).unwrap();
        assert_eq!(r1, (3.0, 42.5, "Qwen/Qwen3-235B".to_string()));

        let r2 = monitor.resolve_hint("deepseek-r1-thinking", &data).unwrap();
        assert_eq!(r2, (1.0, 18.0, "deepseek-r1".to_string()));

        assert!(monitor.resolve_hint("unknown-model", &data).is_none());
    }
}
