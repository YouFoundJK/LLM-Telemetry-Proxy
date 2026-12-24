use crate::circuit::{CanaryGuard, CircuitBreaker};
use crate::limiter::{AcquiredSlot, UpstreamConcurrencyLimiter};
use crate::rewriter::{
    normalize_rewrites, rule_signature, stamp_learned, CompiledRewriter,
};
use crate::secrets::{
    default_env_path_for, global_scrubber, is_valid_env_name, route_key_env_name, EnvSecretStore,
    SecretScrubber, MANAGED_KEY_PREFIX,
};
use chrono::{DateTime, Utc};
use parking_lot::{Mutex, RwLock};
use proxy_types::{
    mask_api_key, CircuitBreakerConfig, RetryPolicy, RewriteAction, RewriteRule, RouteConfigDto,
    RouteLiveDto, RoutesConfigFileDto, TimeoutConfig, DEFAULT_UPSTREAM_URL,
};
use regex::Regex;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

fn gen_route_id() -> String {
    let hex = Uuid::new_v4().simple().to_string();
    format!("route_{}", &hex[..8])
}

fn looks_masked_str(s: &str) -> bool {
    proxy_types::looks_masked(Some(s))
}

#[derive(Clone)]
pub struct RouteCandidate {
    pub route_id: String,
    pub route_name: String,
    pub upstream_url: String,
    pub is_default: bool,
    pub pattern_matched: String,
    pub exclude_pattern: Option<String>,
    pub upstream_model: Option<String>,
    pub max_concurrent: usize,
    pub slot_cooldown_ms: u64,
    pub max_rpm: i64,
    pub timeout: TimeoutConfig,
    pub fallback_upstream_url: Option<String>,
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
    pub api_key: Option<String>,
    pub priority: i64,
    pub circuit_state: String,
    pub is_cooling_down: bool,
    pub cooldown_remaining: f64,
    pub canary_probe: bool,
    pub rewriter: Option<Arc<CompiledRewriter>>,
    pub circuit: Arc<CircuitBreaker>,
    pub limiter: Arc<UpstreamConcurrencyLimiter>,
}

pub struct ModelRouteRule {
    pub id: String,
    pub name: String,
    pub pattern: String,
    pub upstream_url: String,
    pub api_key: Option<String>,
    pub api_key_env: Option<String>,
    pub secret_dirty: bool,
    pub enabled: bool,
    pub priority: i64,
    pub max_concurrent: usize,
    pub slot_cooldown_ms: u64,
    pub max_rpm: i64,
    pub timeout: TimeoutConfig,
    pub fallback_upstream_url: Option<String>,
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
    pub exclude_pattern: Option<String>,
    pub upstream_model: Option<String>,
    pub request_rewrites: Vec<RewriteRule>,
    pub rewriter: Option<Arc<CompiledRewriter>>,
    pub is_default: bool,
    pub limiter: Arc<UpstreamConcurrencyLimiter>,
    pub circuit: Arc<CircuitBreaker>,
    compiled_pattern: Option<Regex>,
    compiled_exclude: Option<Regex>,
}

impl ModelRouteRule {
    pub fn from_dto(
        dto: RouteConfigDto,
        api_key: Option<String>,
        api_key_env: Option<String>,
        secret_dirty: bool,
        existing_limiter: Option<Arc<UpstreamConcurrencyLimiter>>,
        existing_circuit: Option<Arc<CircuitBreaker>>,
        scrubber: &Arc<SecretScrubber>,
    ) -> Self {
        let id = if dto.id.trim().is_empty() {
            gen_route_id()
        } else {
            dto.id.trim().to_string()
        };
        let is_default = dto.is_default || id == "default";
        let name = if dto.name.trim().is_empty() {
            if is_default {
                "Default Upstream (e-INFRA)".to_string()
            } else {
                "Custom Route".to_string()
            }
        } else {
            dto.name.trim().to_string()
        };
        let pattern = if dto.pattern.trim().is_empty() {
            if is_default {
                ".*".to_string()
            } else {
                String::new()
            }
        } else {
            dto.pattern.trim().to_string()
        };
        let upstream_url = dto.upstream_url.trim().trim_end_matches('/').to_string();
        let max_concurrent = dto.max_concurrent.max(1);
        let slot_cooldown_ms = dto.slot_cooldown_ms;
        let max_rpm = dto.max_rpm;
        let timeout = dto.timeout.normalized();
        let retry_policy = dto.retry_policy.normalized();
        let circuit_breaker = dto.circuit_breaker.normalized();
        let exclude_pattern = dto
            .exclude_pattern
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let upstream_model = dto
            .upstream_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let fallback_upstream_url = dto
            .fallback_upstream_url
            .as_deref()
            .map(str::trim)
            .map(|s| s.trim_end_matches('/'))
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        if let Some(k) = api_key.as_deref() {
            scrubber.register_secret(k);
        }

        let request_rewrites = normalize_rewrites(dto.request_rewrites);
        let rewriter = CompiledRewriter::compile(&request_rewrites).map(Arc::new);

        let limiter = match existing_limiter {
            Some(lim) => {
                lim.update_limits(max_concurrent, slot_cooldown_ms, max_rpm);
                lim
            }
            None => UpstreamConcurrencyLimiter::new(max_concurrent, slot_cooldown_ms, max_rpm),
        };

        let circuit = match existing_circuit {
            Some(cb) => {
                cb.update_config(circuit_breaker.clone());
                cb
            }
            None => CircuitBreaker::with_scrubber(circuit_breaker.clone(), Arc::clone(scrubber)),
        };

        let mut rule = Self {
            id,
            name,
            pattern,
            upstream_url,
            api_key,
            api_key_env,
            secret_dirty,
            enabled: dto.enabled,
            priority: dto.priority,
            max_concurrent,
            slot_cooldown_ms,
            max_rpm,
            timeout,
            fallback_upstream_url,
            retry_policy,
            circuit_breaker,
            exclude_pattern,
            upstream_model,
            request_rewrites,
            rewriter,
            is_default,
            limiter,
            circuit,
            compiled_pattern: None,
            compiled_exclude: None,
        };
        rule.compile_regexes();
        rule
    }

    fn compile_regexes(&mut self) {
        self.compiled_pattern = if self.pattern.is_empty() || self.pattern == ".*" {
            None
        } else {
            Regex::new(&format!("(?i){}", self.pattern)).ok()
        };
        self.compiled_exclude = self
            .exclude_pattern
            .as_deref()
            .and_then(|p| Regex::new(&format!("(?i){p}")).ok());
    }

    pub fn set_rewrites(&mut self, rules: Vec<RewriteRule>) {
        self.request_rewrites = normalize_rewrites(rules);
        self.rewriter = CompiledRewriter::compile(&self.request_rewrites).map(Arc::new);
    }

    pub fn is_catch_all(&self) -> bool {
        self.pattern.is_empty() || self.pattern == ".*"
    }

    pub fn accepts_modelless(&self) -> bool {
        self.enabled && self.is_catch_all()
    }

    pub fn matches(&self, model_name: &str) -> bool {
        if !self.enabled {
            return false;
        }
        let clean = model_name.trim();
        if clean.is_empty() {
            return false;
        }
        if let Some(ex) = self.compiled_exclude.as_ref() {
            if ex.is_match(clean) {
                return false;
            }
        }
        if self.is_catch_all() {
            return true;
        }
        self.compiled_pattern
            .as_ref()
            .map(|re| re.is_match(clean))
            .unwrap_or(false)
    }

    pub fn to_config_dto(&self) -> RouteConfigDto {
        RouteConfigDto {
            id: self.id.clone(),
            name: self.name.clone(),
            pattern: self.pattern.clone(),
            upstream_url: self.upstream_url.clone(),
            api_key_env: self.api_key_env.clone(),
            api_key: None, // Never persist plaintext secrets to JSON
            enabled: self.enabled,
            priority: self.priority,
            max_concurrent: self.max_concurrent,
            slot_cooldown_ms: self.slot_cooldown_ms,
            max_rpm: self.max_rpm,
            timeout: self.timeout.clone(),
            fallback_upstream_url: self.fallback_upstream_url.clone(),
            retry_policy: self.retry_policy.clone(),
            circuit_breaker: self.circuit_breaker.clone(),
            exclude_pattern: self.exclude_pattern.clone(),
            upstream_model: self.upstream_model.clone(),
            request_rewrites: self.request_rewrites.clone(),
            is_default: self.is_default,
        }
    }

    pub fn to_live_dto(&self, mask_keys: bool) -> RouteLiveDto {
        let cooling = self.circuit.is_cooling_down();
        RouteLiveDto {
            id: self.id.clone(),
            name: self.name.clone(),
            pattern: self.pattern.clone(),
            upstream_url: self.upstream_url.clone(),
            api_key: if mask_keys {
                mask_api_key(self.api_key.as_deref())
            } else {
                self.api_key.clone()
            },
            api_key_env: self.api_key_env.clone(),
            has_api_key: self.api_key.is_some(),
            enabled: self.enabled,
            priority: self.priority,
            strategy: "balanced".to_string(),
            max_concurrent: self.max_concurrent,
            slot_cooldown_ms: self.slot_cooldown_ms,
            max_rpm: self.max_rpm,
            timeout: self.timeout.clone(),
            fallback_upstream_url: self.fallback_upstream_url.clone(),
            retry_policy: self.retry_policy.clone(),
            circuit_breaker: self.circuit_breaker.clone(),
            exclude_pattern: self.exclude_pattern.clone(),
            upstream_model: self.upstream_model.clone(),
            request_rewrites: self.request_rewrites.clone(),
            is_default: self.is_default,
            circuit_state: self.circuit.get_state().as_str().to_string(),
            is_cooling_down: cooling,
            cooldown_remaining_seconds: (self.circuit.cooldown_remaining() * 10.0).round() / 10.0,
            cooldown_reason: if cooling {
                self.circuit.cooldown_reason()
            } else {
                None
            },
            consecutive_failures: self.circuit.consecutive_failures(),
            limiter_stats: self.limiter.get_stats(),
        }
    }

    fn to_candidate(&self) -> RouteCandidate {
        RouteCandidate {
            route_id: self.id.clone(),
            route_name: self.name.clone(),
            upstream_url: self.upstream_url.clone(),
            is_default: self.is_default,
            pattern_matched: self.pattern.clone(),
            exclude_pattern: self.exclude_pattern.clone(),
            upstream_model: self.upstream_model.clone(),
            max_concurrent: self.max_concurrent,
            slot_cooldown_ms: self.slot_cooldown_ms,
            max_rpm: self.max_rpm,
            timeout: self.timeout.clone(),
            fallback_upstream_url: self.fallback_upstream_url.clone(),
            retry_policy: self.retry_policy.clone(),
            circuit_breaker: self.circuit_breaker.clone(),
            api_key: self.api_key.clone(),
            priority: self.priority,
            circuit_state: self.circuit.get_state().as_str().to_string(),
            is_cooling_down: self.circuit.is_cooling_down(),
            cooldown_remaining: self.circuit.cooldown_remaining(),
            canary_probe: false,
            rewriter: self.rewriter.clone(),
            circuit: Arc::clone(&self.circuit),
            limiter: Arc::clone(&self.limiter),
        }
    }
}

struct RouterInner {
    default_rule: ModelRouteRule,
    rules: Vec<ModelRouteRule>,
    known_env_names: HashSet<String>,
    rr_counters: HashMap<String, usize>,
}

pub struct ModelRouter {
    config_path: Option<PathBuf>,
    env_path: Option<PathBuf>,
    secrets: EnvSecretStore,
    scrubber: Arc<SecretScrubber>,
    inner: RwLock<RouterInner>,
    save_lock: Mutex<()>,
}

impl ModelRouter {
    pub fn new(config_path: Option<PathBuf>, env_path: Option<PathBuf>) -> Self {
        Self::with_scrubber(config_path, env_path, Arc::clone(global_scrubber()))
    }

    pub fn with_scrubber(
        config_path: Option<PathBuf>,
        env_path: Option<PathBuf>,
        scrubber: Arc<SecretScrubber>,
    ) -> Self {
        let resolved_env = env_path.or_else(|| default_env_path_for(config_path.as_deref()));
        let secrets = EnvSecretStore::with_scrubber(resolved_env.clone(), Arc::clone(&scrubber));
        let default_dto = RouteConfigDto {
            is_default: true,
            ..RouteConfigDto::default()
        };
        let default_rule = ModelRouteRule::from_dto(
            default_dto,
            None,
            None,
            false,
            None,
            None,
            &scrubber,
        );

        let router = Self {
            config_path,
            env_path: resolved_env,
            secrets,
            scrubber,
            inner: RwLock::new(RouterInner {
                default_rule,
                rules: Vec::new(),
                known_env_names: HashSet::new(),
                rr_counters: HashMap::new(),
            }),
            save_lock: Mutex::new(()),
        };

        if let Some(p) = router.config_path.as_ref() {
            if p.exists() {
                router.load(None);
            }
        }
        router
    }

    pub fn config_path(&self) -> Option<&Path> {
        self.config_path.as_deref()
    }

    pub fn env_path(&self) -> Option<&Path> {
        self.env_path.as_deref()
    }

    fn resolve_route_key(
        &self,
        dto: &RouteConfigDto,
        route_id: &str,
        known_env_names: &mut HashSet<String>,
    ) -> (Option<String>, Option<String>, bool, bool) {
        let raw = dto
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let env_name = dto
            .api_key_env
            .as_deref()
            .map(str::trim)
            .filter(|s| is_valid_env_name(Some(s)))
            .map(ToString::to_string);

        if let Some(raw_key) = raw {
            let name = env_name.unwrap_or_else(|| route_key_env_name(Some(route_id)));
            known_env_names.insert(name.clone());
            return (Some(raw_key), Some(name), true, true);
        }
        if let Some(ename) = env_name {
            known_env_names.insert(ename.clone());
            let val = self.secrets.get(Some(&ename));
            return (val, Some(ename), false, false);
        }
        (None, None, false, false)
    }

    pub fn load(&self, path: Option<&Path>) -> bool {
        let target_path = match path.or(self.config_path.as_deref()) {
            Some(p) if p.exists() => p,
            _ => return false,
        };
        let Ok(text) = fs::read_to_string(target_path) else {
            return false;
        };
        let Ok(file_dto) = serde_json::from_str::<RoutesConfigFileDto>(&text) else {
            return false;
        };

        let mut needs_migration = false;
        {
            let mut guard = self.inner.write();
            let mut def_dto = file_dto.default_route.clone();
            if let Some(explicit_def) = file_dto
                .routes
                .iter()
                .find(|r| r.is_default || r.id == "default")
            {
                def_dto = explicit_def.clone();
            }
            def_dto.id = "default".to_string();
            def_dto.is_default = true;

            let (def_key, def_env, def_mig, def_dirty) =
                self.resolve_route_key(&def_dto, "default", &mut guard.known_env_names);
            needs_migration |= def_mig;

            let existing_def_lim = Some(Arc::clone(&guard.default_rule.limiter));
            let existing_def_cb = Some(Arc::clone(&guard.default_rule.circuit));
            guard.default_rule = ModelRouteRule::from_dto(
                def_dto,
                def_key,
                def_env,
                def_dirty,
                existing_def_lim,
                existing_def_cb,
                &self.scrubber,
            );

            let mut existing_map: HashMap<String, (Arc<UpstreamConcurrencyLimiter>, Arc<CircuitBreaker>)> =
                guard
                    .rules
                    .drain(..)
                    .map(|r| (r.id, (r.limiter, r.circuit)))
                    .collect();

            let mut loaded_rules = Vec::new();
            for mut r_dto in file_dto.routes {
                if r_dto.is_default || r_dto.id == "default" {
                    continue;
                }
                if r_dto.id.trim().is_empty() {
                    r_dto.id = gen_route_id();
                }
                let r_id = r_dto.id.clone();
                let (key_val, key_env, mig, dirty) =
                    self.resolve_route_key(&r_dto, &r_id, &mut guard.known_env_names);
                needs_migration |= mig;

                let (ex_lim, ex_cb) = existing_map
                    .remove(&r_id)
                    .map(|(l, c)| (Some(l), Some(c)))
                    .unwrap_or((None, None));
                let rule = ModelRouteRule::from_dto(
                    r_dto,
                    key_val,
                    key_env,
                    dirty,
                    ex_lim,
                    ex_cb,
                    &self.scrubber,
                );
                loaded_rules.push(rule);
            }
            loaded_rules.sort_by_key(|b| std::cmp::Reverse(b.priority));
            guard.rules = loaded_rules;
        }

        if needs_migration && path.is_none() {
            self.save(None);
        }
        true
    }

    fn sync_secrets_locked(
        guard: &mut RouterInner,
        store: &EnvSecretStore,
    ) -> bool {
        let file_keys = store.all_names();
        let mut updates: HashMap<String, Option<String>> = HashMap::new();
        let mut referenced: HashSet<String> = HashSet::new();

        for rule in std::iter::once(&mut guard.default_rule).chain(guard.rules.iter_mut()) {
            if let Some(api_key) = rule.api_key.as_ref() {
                if rule.api_key_env.is_none() {
                    rule.api_key_env = Some(route_key_env_name(Some(&rule.id)));
                }
                let env_name = rule.api_key_env.as_ref().unwrap();
                let env_differs = std::env::var(env_name).ok().as_deref() != Some(api_key.as_str());
                if rule.secret_dirty || file_keys.contains(env_name) || env_differs {
                    updates.insert(env_name.clone(), Some(api_key.clone()));
                }
            }
            if let Some(env_name) = rule.api_key_env.as_ref() {
                referenced.insert(env_name.clone());
            }
        }

        for name in &file_keys {
            if name.starts_with(MANAGED_KEY_PREFIX)
                && !referenced.contains(name)
                && guard.known_env_names.contains(name)
            {
                updates.insert(name.clone(), None);
            }
        }
        guard.known_env_names = referenced;

        if updates.is_empty() {
            guard.default_rule.secret_dirty = false;
            for r in &mut guard.rules {
                r.secret_dirty = false;
            }
            return true;
        }

        let ok = store.apply(&updates);
        if ok {
            guard.default_rule.secret_dirty = false;
            for r in &mut guard.rules {
                r.secret_dirty = false;
            }
        }
        ok
    }

    pub fn save(&self, path: Option<&Path>) -> bool {
        let Some(target_path) = path.or(self.config_path.as_deref()) else {
            return false;
        };
        let _save_guard = self.save_lock.lock();

        let fallback_store;
        let target_store = if self.secrets.path.is_some() {
            &self.secrets
        } else {
            fallback_store = EnvSecretStore::with_scrubber(
                default_env_path_for(Some(target_path)),
                Arc::clone(&self.scrubber),
            );
            &fallback_store
        };

        let dto = {
            let mut guard = self.inner.write();
            if !Self::sync_secrets_locked(&mut guard, target_store) {
                return false;
            }
            RoutesConfigFileDto {
                default_route: guard.default_rule.to_config_dto(),
                routes: guard
                    .rules
                    .iter()
                    .filter(|r| !r.is_default && r.id != "default")
                    .map(|r| r.to_config_dto())
                    .collect(),
            }
        };

        let Ok(json_text) = serde_json::to_string_pretty(&dto) else {
            return false;
        };

        if let Some(parent) = target_path.parent() {
            if fs::create_dir_all(parent).is_err() {
                return false;
            }
        }

        let ts_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let stem = target_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("model_routes");
        let tmp_path = target_path.with_file_name(format!("{stem}.tmp_{}_{}.json", std::process::id(), ts_nanos));

        if fs::write(&tmp_path, json_text.as_bytes()).is_err() {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
        }
        if fs::rename(&tmp_path, target_path).is_err() {
            let ok = fs::write(target_path, json_text.as_bytes()).is_ok();
            let _ = fs::remove_file(&tmp_path);
            return ok;
        }
        true
    }

    pub fn resolve_chain(&self, model_name: Option<&str>) -> Vec<RouteCandidate> {
        let guard = self.inner.read();
        let all: Vec<&ModelRouteRule> = std::iter::once(&guard.default_rule)
            .chain(guard.rules.iter().filter(|r| !r.is_default && r.id != "default"))
            .collect();

        let clean = model_name.map(str::trim).unwrap_or("");
        let mut matched: Vec<&ModelRouteRule> = if !clean.is_empty() {
            let raw_matched: Vec<&ModelRouteRule> =
                all.into_iter().filter(|r| r.matches(clean)).collect();
            let supported: Vec<&ModelRouteRule> = raw_matched
                .iter()
                .copied()
                .filter(|r| !r.circuit.is_model_marked_unsupported(clean))
                .collect();
            if supported.is_empty() {
                raw_matched
            } else {
                supported
            }
        } else {
            all.into_iter().filter(|r| r.accepts_modelless()).collect()
        };

        matched.sort_by_key(|b| std::cmp::Reverse(b.priority));
        matched.into_iter().map(|r| r.to_candidate()).collect()
    }

    #[allow(clippy::type_complexity)]
    pub fn select_admission_route(
        &self,
        mut candidates: Vec<RouteCandidate>,
    ) -> Option<(
        RouteCandidate,
        Arc<UpstreamConcurrencyLimiter>,
        Option<AcquiredSlot>,
        Option<CanaryGuard>,
    )> {
        if candidates.is_empty() {
            return None;
        }

        for c in &mut candidates {
            c.circuit_state = c.circuit.get_state().as_str().to_string();
            c.is_cooling_down = c.circuit.is_cooling_down();
            c.cooldown_remaining = c.circuit.cooldown_remaining();
        }

        let available: Vec<RouteCandidate> = candidates
            .iter()
            .filter(|c| c.circuit.is_available_for_admission())
            .cloned()
            .collect();

        let allow_emergency = available.is_empty();
        let pool: Vec<RouteCandidate> = if !available.is_empty() {
            available
        } else {
            let min_rem = candidates
                .iter()
                .map(|c| c.cooldown_remaining)
                .fold(f64::INFINITY, f64::min);
            candidates
                .into_iter()
                .filter(|c| (c.cooldown_remaining - min_rem).abs() < 1e-9)
                .collect()
        };

        let try_cand = |cand: &mut RouteCandidate| -> Option<(AcquiredSlot, Option<CanaryGuard>)> {
            let state = cand.circuit.get_state();
            let canary = if state != crate::circuit::CircuitState::Closed {
                let guard = cand.circuit.try_claim_canary(allow_emergency)?;
                cand.canary_probe = true;
                Some(guard)
            } else {
                None
            };
            match cand.limiter.try_acquire() {
                Some(slot) => Some((slot, canary)),
                None => {
                    cand.canary_probe = false;
                    drop(canary);
                    None
                }
            }
        };

        if pool.len() == 1 {
            let mut only = pool.into_iter().next().unwrap();
            let lim = Arc::clone(&only.limiter);
            if let Some((slot, canary)) = try_cand(&mut only) {
                return Some((only, lim, Some(slot), canary));
            }
            // Single candidate is full: return without slot so caller can await lim.acquire()
            let canary = if only.circuit.get_state() != crate::circuit::CircuitState::Closed {
                let g = only.circuit.try_claim_canary(allow_emergency)?;
                only.canary_probe = true;
                Some(g)
            } else {
                None
            };
            return Some((only, lim, None, canary));
        }

        // Priority tiers
        let mut prio_map: HashMap<i64, Vec<RouteCandidate>> = HashMap::new();
        for cand in &pool {
            prio_map.entry(cand.priority).or_default().push(cand.clone());
        }
        let mut sorted_prios: Vec<i64> = prio_map.keys().copied().collect();
        sorted_prios.sort_by(|a, b| b.cmp(a));

        for prio in sorted_prios {
            let tier = prio_map.remove(&prio).unwrap_or_default();
            let tier_len = tier.len();
            if tier_len == 1 {
                let mut cand = tier.into_iter().next().unwrap();
                let lim = Arc::clone(&cand.limiter);
                if let Some((slot, canary)) = try_cand(&mut cand) {
                    return Some((cand, lim, Some(slot), canary));
                }
                continue;
            }

            let tier_key = format!(
                "t:{prio}:{}",
                tier.iter()
                    .map(|c| c.route_id.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            );
            let cur_rr = {
                let mut guard = self.inner.write();
                if guard.rr_counters.len() > 1024 {
                    guard.rr_counters.clear();
                }
                let entry = guard.rr_counters.entry(tier_key).or_insert(0);
                *entry = entry.wrapping_add(1);
                *entry
            };

            let mut indexed: Vec<(usize, RouteCandidate)> = tier.into_iter().enumerate().collect();
            indexed.sort_by(|(idx_a, a), (idx_b, b)| {
                let qa = a.limiter.queued() > 0;
                let qb = b.limiter.queued() > 0;
                let ra = a.limiter.active() as f64 / a.limiter.max_concurrent().max(1) as f64;
                let rb = b.limiter.active() as f64 / b.limiter.max_concurrent().max(1) as f64;
                let aa = a.limiter.active();
                let ab = b.limiter.active();
                let rra = (idx_a + tier_len - (cur_rr % tier_len)) % tier_len;
                let rrb = (idx_b + tier_len - (cur_rr % tier_len)) % tier_len;
                qa.cmp(&qb)
                    .then_with(|| ra.partial_cmp(&rb).unwrap_or(std::cmp::Ordering::Equal))
                    .then_with(|| aa.cmp(&ab))
                    .then_with(|| rra.cmp(&rrb))
            });

            for (_, mut cand) in indexed {
                let lim = Arc::clone(&cand.limiter);
                if let Some((slot, canary)) = try_cand(&mut cand) {
                    return Some((cand, lim, Some(slot), canary));
                }
            }
        }

        // All tiers full -> min-queued fallback
        let min_queued = pool.iter().map(|c| c.limiter.queued()).min().unwrap_or(0);
        let min_q: Vec<RouteCandidate> = pool
            .into_iter()
            .filter(|c| c.limiter.queued() == min_queued)
            .collect();
        let max_prio = min_q.iter().map(|c| c.priority).max().unwrap_or(0);
        let mut top_tied: Vec<RouteCandidate> = min_q
            .into_iter()
            .filter(|c| c.priority == max_prio)
            .collect();

        let tied_key = format!(
            "q:{max_prio}:{}",
            top_tied
                .iter()
                .map(|c| c.route_id.as_str())
                .collect::<Vec<_>>()
                .join(",")
        );
        let q_rr = {
            let mut guard = self.inner.write();
            if guard.rr_counters.len() > 1024 {
                guard.rr_counters.clear();
            }
            let entry = guard.rr_counters.entry(tied_key).or_insert(0);
            *entry = entry.wrapping_add(1);
            *entry
        };
        let idx = q_rr % top_tied.len();
        let mut picked = top_tied.swap_remove(idx);
        let lim = Arc::clone(&picked.limiter);
        let canary = if picked.circuit.get_state() != crate::circuit::CircuitState::Closed {
            let g = picked.circuit.try_claim_canary(allow_emergency);
            if g.is_some() {
                picked.canary_probe = true;
            }
            g
        } else {
            None
        };
        Some((picked, lim, None, canary))
    }

    pub fn get_all_limiters_stats(&self) -> Value {
        let guard = self.inner.read();
        let def_live = guard.default_rule.to_live_dto(true);
        let routes_stats: Vec<Value> = guard
            .rules
            .iter()
            .filter(|r| !r.is_default && r.id != "default")
            .map(|r| {
                let live = r.to_live_dto(true);
                json!({
                    "id": live.id,
                    "name": live.name,
                    "pattern": live.pattern,
                    "exclude_pattern": live.exclude_pattern,
                    "upstream_url": live.upstream_url,
                    "has_api_key": live.has_api_key,
                    "enabled": live.enabled,
                    "is_default": false,
                    "max_rpm": live.max_rpm,
                    "timeout": live.timeout,
                    "fallback_upstream_url": live.fallback_upstream_url,
                    "retry_policy": live.retry_policy,
                    "circuit_breaker": live.circuit_breaker,
                    "circuit_state": live.circuit_state,
                    "is_cooling_down": live.is_cooling_down,
                    "cooldown_remaining_seconds": live.cooldown_remaining_seconds,
                    "cooldown_reason": live.cooldown_reason,
                    "consecutive_failures": live.consecutive_failures,
                    "stats": live.limiter_stats,
                })
            })
            .collect();

        json!({
            "default": {
                "id": "default",
                "name": def_live.name,
                "pattern": def_live.pattern,
                "exclude_pattern": def_live.exclude_pattern,
                "upstream_url": def_live.upstream_url,
                "has_api_key": def_live.has_api_key,
                "enabled": def_live.enabled,
                "is_default": true,
                "max_rpm": def_live.max_rpm,
                "timeout": def_live.timeout,
                "fallback_upstream_url": def_live.fallback_upstream_url,
                "retry_policy": def_live.retry_policy,
                "circuit_breaker": def_live.circuit_breaker,
                "circuit_state": def_live.circuit_state,
                "is_cooling_down": def_live.is_cooling_down,
                "cooldown_remaining_seconds": def_live.cooldown_remaining_seconds,
                "cooldown_reason": def_live.cooldown_reason,
                "consecutive_failures": def_live.consecutive_failures,
                "stats": def_live.limiter_stats,
            },
            "routes": routes_stats,
        })
    }

    pub fn to_dict(&self, mask_keys: bool) -> Value {
        let now_ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let guard = self.inner.read();
        let def_dict = guard.default_rule.to_live_dto(mask_keys);
        let custom_dicts: Vec<RouteLiveDto> = guard
            .rules
            .iter()
            .filter(|r| !r.is_default && r.id != "default")
            .map(|r| r.to_live_dto(mask_keys))
            .collect();
        drop(guard);

        json!({
            "routing_strategy": "balanced",
            "snapshot_at": now_ts,
            "env_file": self.env_path.as_ref().map(|p| p.to_string_lossy().to_string()),
            "default_route": def_dict,
            "routes": custom_dicts,
            "limiters_summary": self.get_all_limiters_stats(),
        })
    }

    fn incoming_key(
        &self,
        rdata: &Value,
        existing: Option<&ModelRouteRule>,
        route_id: &str,
        null_clears: bool,
    ) -> (Option<String>, Option<String>, bool) {
        let ex_key = existing.and_then(|r| r.api_key.clone());
        let ex_env = existing.and_then(|r| r.api_key_env.clone());
        let ex_dirty = existing.map(|r| r.secret_dirty).unwrap_or(false);

        let obj = rdata.as_object();
        let has_env = obj.map(|m| m.contains_key("api_key_env")).unwrap_or(false);
        let env_in = if has_env {
            obj.and_then(|m| m.get("api_key_env"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| is_valid_env_name(Some(s)))
                .map(ToString::to_string)
        } else {
            ex_env.clone()
        };

        if let Some(incoming_val) = obj.and_then(|m| m.get("api_key")) {
            if incoming_val.is_null() {
                if null_clears {
                    if let Some(ev) = env_in.as_deref() {
                        if has_env {
                            return (self.secrets.get(Some(ev)), Some(ev.to_string()), false);
                        }
                    }
                    return (None, None, false);
                }
                if env_in != ex_env {
                    if let Some(ev) = env_in.as_deref() {
                        return (self.secrets.get(Some(ev)), Some(ev.to_string()), false);
                    }
                }
                return (ex_key, ex_env, ex_dirty);
            }
            if let Some(s) = incoming_val.as_str().map(str::trim) {
                if s.is_empty() {
                    return (None, None, false);
                }
                if let Some(ek) = ex_key.as_deref() {
                    if mask_api_key(Some(ek)).as_deref() == Some(s) {
                        return (ex_key, ex_env.or(env_in), ex_dirty);
                    }
                }
                if looks_masked_str(s) {
                    let ename = env_in
                        .or(ex_env)
                        .unwrap_or_else(|| route_key_env_name(Some(route_id)));
                    let resolved = self.secrets.get(Some(&ename)).or(ex_key);
                    return (resolved, Some(ename), false);
                }
                let ename = env_in
                    .or(ex_env)
                    .unwrap_or_else(|| route_key_env_name(Some(route_id)));
                return (Some(s.to_string()), Some(ename), true);
            }
        }

        if env_in != ex_env {
            if let Some(ev) = env_in.as_deref() {
                return (self.secrets.get(Some(ev)), Some(ev.to_string()), false);
            }
        }
        (ex_key, ex_env, ex_dirty)
    }

    fn merge_incoming_rewrites(
        existing: Option<&ModelRouteRule>,
        rdata: &Value,
        snapshot_at: Option<f64>,
    ) -> Vec<RewriteRule> {
        let ex_rules = existing.map(|r| r.request_rewrites.as_slice()).unwrap_or(&[]);
        let Some(raw_rw) = rdata.get("request_rewrites") else {
            return ex_rules.to_vec();
        };
        let parsed: Vec<RewriteRule> = serde_json::from_value(raw_rw.clone()).unwrap_or_default();
        let mut incoming = normalize_rewrites(parsed);

        let ex_by_id: HashMap<&str, &RewriteRule> =
            ex_rules.iter().map(|r| (r.id.as_str(), r)).collect();
        for r in &mut incoming {
            if let Some(ex) = ex_by_id.get(r.id.as_str()) {
                if ex.hits.is_some() {
                    let merged_hits = r.hits.unwrap_or(0).max(ex.hits.unwrap_or(0));
                    r.hits = Some(merged_hits);
                    if ex.last_applied.is_some() {
                        r.last_applied = ex.last_applied.clone();
                    }
                }
            }
        }

        if let Some(snap_ts) = snapshot_at {
            let incoming_ids: HashSet<String> = incoming.iter().map(|r| r.id.clone()).collect();
            let incoming_sigs: HashSet<(String, RewriteAction, Option<String>, String)> =
                incoming.iter().map(rule_signature).collect();
            for r in ex_rules {
                if r.source != "auto"
                    || incoming_ids.contains(&r.id)
                    || incoming_sigs.contains(&rule_signature(r))
                {
                    continue;
                }
                let learned_ts = r
                    .learned_at
                    .as_deref()
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&Utc).timestamp_micros() as f64 / 1_000_000.0)
                    .unwrap_or(0.0);
                if learned_ts > snap_ts {
                    incoming.push(r.clone());
                }
            }
        }
        incoming
    }

    pub fn update_from_dict(&self, data: &Value) {
        let snapshot_at = data.get("snapshot_at").and_then(|v| v.as_f64());
        let routes_arr = data
            .get("routes")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        let def_val = routes_arr
            .iter()
            .find(|r| {
                r.get("id").and_then(|v| v.as_str()) == Some("default")
                    || r.get("is_default").and_then(|v| v.as_bool()) == Some(true)
            })
            .cloned()
            .or_else(|| data.get("default_route").cloned());

        let mut guard = self.inner.write();
        if let Some(def_v) = def_val {
            let mut dto = guard.default_rule.to_config_dto();
            if let Ok(mut parsed) = serde_json::from_value::<RouteConfigDto>(def_v.clone()) {
                parsed.id = "default".to_string();
                parsed.is_default = true;
                if parsed.pattern.trim().is_empty() {
                    parsed.pattern = ".*".to_string();
                }
                if parsed.upstream_url.trim().is_empty() {
                    parsed.upstream_url = DEFAULT_UPSTREAM_URL.to_string();
                }
                dto = parsed;
            }
            let (key, env, dirty) =
                self.incoming_key(&def_v, Some(&guard.default_rule), "default", true);
            dto.request_rewrites =
                Self::merge_incoming_rewrites(Some(&guard.default_rule), &def_v, snapshot_at);
            let lim = Some(Arc::clone(&guard.default_rule.limiter));
            let cb = Some(Arc::clone(&guard.default_rule.circuit));
            guard.default_rule = ModelRouteRule::from_dto(
                dto,
                key,
                env,
                dirty,
                lim,
                cb,
                &self.scrubber,
            );
        }

        let mut existing_map: HashMap<String, ModelRouteRule> =
            guard.rules.drain(..).map(|r| (r.id.clone(), r)).collect();

        let mut new_rules = Vec::new();
        for (i, r_val) in routes_arr.iter().enumerate() {
            let r_id_opt = r_val.get("id").and_then(|v| v.as_str());
            let is_def = r_val.get("is_default").and_then(|v| v.as_bool()) == Some(true);
            if is_def || r_id_opt == Some("default") {
                continue;
            }
            let r_id = r_id_opt
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .unwrap_or_else(gen_route_id);

            let existing = existing_map.remove(&r_id);
            let mut dto: RouteConfigDto = serde_json::from_value(r_val.clone()).unwrap_or_default();
            dto.id = r_id.clone();
            dto.is_default = false;
            if r_val.get("priority").is_none() {
                dto.priority = 100 - (i as i64) * 10;
            }
            if r_val.get("upstream_url").is_none() {
                dto.upstream_url = guard.default_rule.upstream_url.clone();
            }
            let (key, env, dirty) =
                self.incoming_key(r_val, existing.as_ref(), &r_id, false);
            dto.request_rewrites =
                Self::merge_incoming_rewrites(existing.as_ref(), r_val, snapshot_at);

            let (ex_lim, ex_cb) = existing
                .map(|e| (Some(e.limiter), Some(e.circuit)))
                .unwrap_or((None, None));
            let rule = ModelRouteRule::from_dto(
                dto,
                key,
                env,
                dirty,
                ex_lim,
                ex_cb,
                &self.scrubber,
            );
            new_rules.push(rule);
        }

        new_rules.sort_by_key(|b| std::cmp::Reverse(b.priority));
        guard.rules = new_rules;
    }

    pub fn learn_rewrites(
        &self,
        route_id: Option<&str>,
        rules: Vec<RewriteRule>,
        evidence: &str,
        persist: bool,
    ) -> Vec<RewriteRule> {
        if rules.is_empty() {
            return Vec::new();
        }
        let target_id = route_id.unwrap_or("default");
        let added = {
            let mut guard = self.inner.write();
            let rule_obj = if target_id == "default" || guard.default_rule.id == target_id {
                Some(&mut guard.default_rule)
            } else {
                guard.rules.iter_mut().find(|r| r.id == target_id)
            };
            let Some(rule_obj) = rule_obj else {
                return Vec::new();
            };

            let mut existing_sigs: HashSet<(String, RewriteAction, Option<String>, String)> =
                rule_obj.request_rewrites.iter().map(rule_signature).collect();
            let mut added = Vec::new();
            for r in rules {
                let stamped = stamp_learned(r, evidence);
                let sig = rule_signature(&stamped);
                if existing_sigs.insert(sig) {
                    added.push(stamped);
                }
            }
            if added.is_empty() {
                return Vec::new();
            }
            let mut combined = rule_obj.request_rewrites.clone();
            combined.extend(added.clone());
            rule_obj.set_rewrites(combined);
            added
        };

        if persist && self.config_path.is_some() {
            self.merge_learned_into_disk(target_id, &added);
        }
        added
    }

    pub fn merge_learned_into_disk(&self, route_id: &str, added: &[RewriteRule]) {
        let Some(cfg_path) = self.config_path.as_deref() else {
            return;
        };
        let _save_guard = self.save_lock.lock();
        if !cfg_path.exists() {
            drop(_save_guard);
            self.save(None);
            return;
        }
        let Ok(text) = fs::read_to_string(cfg_path) else {
            return;
        };
        let Ok(mut dto) = serde_json::from_str::<RoutesConfigFileDto>(&text) else {
            return;
        };

        let target = if route_id == "default" {
            Some(&mut dto.default_route)
        } else {
            dto.routes.iter_mut().find(|r| r.id == route_id)
        };
        let Some(target) = target else {
            return;
        };

        let mut current = normalize_rewrites(std::mem::take(&mut target.request_rewrites));
        let mut sigs: HashSet<(String, RewriteAction, Option<String>, String)> =
            current.iter().map(rule_signature).collect();
        for a in added {
            let sig = rule_signature(a);
            if sigs.insert(sig) {
                current.push(a.clone());
            }
        }
        target.request_rewrites = current;

        if let Ok(out) = serde_json::to_string_pretty(&dto) {
            let ts_nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let stem = cfg_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("model_routes");
            let tmp_path = cfg_path.with_file_name(format!("{stem}.tmp_{}_{}.json", std::process::id(), ts_nanos));
            if fs::write(&tmp_path, out.as_bytes()).is_ok() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
                }
                if fs::rename(&tmp_path, cfg_path).is_err() {
                    let _ = fs::write(cfg_path, out.as_bytes());
                    let _ = fs::remove_file(&tmp_path);
                }
            }
        }
    }

    pub fn reset_circuit(&self, route_id: Option<&str>) {
        let guard = self.inner.read();
        let target_id = route_id.unwrap_or("default");
        if target_id == "default" || guard.default_rule.id == target_id {
            guard.default_rule.circuit.reset();
        } else if let Some(r) = guard.rules.iter().find(|r| r.id == target_id) {
            r.circuit.reset();
        }
    }

    pub fn reset_all_circuits(&self) {
        let guard = self.inner.read();
        guard.default_rule.circuit.reset();
        for r in &guard.rules {
            r.circuit.reset();
        }
    }

    pub fn default_upstream_url(&self) -> String {
        self.inner.read().default_rule.upstream_url.clone()
    }

    pub fn active_custom_rules_count(&self) -> usize {
        self.inner
            .read()
            .rules
            .iter()
            .filter(|r| r.enabled)
            .count()
    }

    pub fn total_custom_rules_count(&self) -> usize {
        self.inner.read().rules.len()
    }

    pub fn default_limiter(&self) -> Arc<UpstreamConcurrencyLimiter> {
        Arc::clone(&self.inner.read().default_rule.limiter)
    }

    pub fn memory_counts(&self) -> (usize, usize, usize) {
        let guard = self.inner.read();
        let routes_cnt = 1 + guard.rules.len();
        let rr_keys = guard.rr_counters.len();
        let unsupported = guard.default_rule.circuit.unsupported_models_count()
            + guard
                .rules
                .iter()
                .map(|r| r.circuit.unsupported_models_count())
                .sum::<usize>();
        (routes_cnt, rr_keys, unsupported)
    }

    pub fn aggregate_limiter_counts(&self) -> (usize, usize, u64) {
        let guard = self.inner.read();
        let mut active = 0usize;
        let mut queued = 0usize;
        let mut admitted = 0u64;
        for rule in std::iter::once(&guard.default_rule)
            .chain(guard.rules.iter().filter(|r| !r.is_default && r.id != "default"))
        {
            let st = rule.limiter.get_stats();
            active += st.active;
            queued += st.queued;
            admitted += st.total_admitted;
        }
        (active, queued, admitted)
    }

    pub fn prune_expired_caches(&self) {
        {
            let guard = self.inner.read();
            for rule in std::iter::once(&guard.default_rule)
                .chain(guard.rules.iter().filter(|r| !r.is_default && r.id != "default"))
            {
                rule.limiter.sweep_closed_waiters();
                rule.circuit.prune_expired_unsupported_models();
            }
        }
        let mut guard = self.inner.write();
        if !guard.rr_counters.is_empty() {
            guard.rr_counters.clear();
            guard.rr_counters.shrink_to_fit();
        }
    }

    pub fn sweep_closed_waiters(&self) {
        let guard = self.inner.read();
        for rule in std::iter::once(&guard.default_rule)
            .chain(guard.rules.iter().filter(|r| !r.is_default && r.id != "default"))
        {
            rule.limiter.sweep_closed_waiters();
        }
    }

    pub fn get_rule_live(&self, route_id: &str, mask_keys: bool) -> Option<RouteLiveDto> {
        let guard = self.inner.read();
        if route_id == "default" || guard.default_rule.id == route_id {
            return Some(guard.default_rule.to_live_dto(mask_keys));
        }
        guard
            .rules
            .iter()
            .find(|r| r.id == route_id)
            .map(|r| r.to_live_dto(mask_keys))
    }

    pub fn apply_default_overrides(
        &self,
        max_concurrent: Option<usize>,
        slot_cooldown_ms: Option<u64>,
        retry_max: Option<u32>,
        upstream: Option<&str>,
    ) {
        let mut guard = self.inner.write();
        let def = &mut guard.default_rule;
        if let Some(up) = upstream {
            let trimmed = up.trim().trim_end_matches('/').to_string();
            if !trimmed.is_empty() {
                def.upstream_url = trimmed;
            }
        }
        if let Some(mc) = max_concurrent {
            def.max_concurrent = mc.max(1);
        }
        if let Some(cd) = slot_cooldown_ms {
            def.slot_cooldown_ms = cd;
        }
        def.limiter
            .update_limits(def.max_concurrent, def.slot_cooldown_ms, def.max_rpm);
        if let Some(rm) = retry_max {
            def.retry_policy.max_retries = rm;
            def.retry_policy.enabled = rm > 0;
        }
    }

    pub fn mark_route_success(&self, route_id: &str) {
        let guard = self.inner.read();
        if route_id == "default" || guard.default_rule.id == route_id {
            guard.default_rule.circuit.mark_success();
        } else if let Some(r) = guard.rules.iter().find(|r| r.id == route_id) {
            r.circuit.mark_success();
        }
    }

    pub fn mark_route_quota_exhaustion(&self, route_id: &str, reason: &str) {
        let guard = self.inner.read();
        if route_id == "default" || guard.default_rule.id == route_id {
            guard.default_rule.circuit.mark_quota_exhaustion(reason);
        } else if let Some(r) = guard.rules.iter().find(|r| r.id == route_id) {
            r.circuit.mark_quota_exhaustion(reason);
        }
    }

    pub fn mark_route_outage_failure(&self, route_id: &str, reason: &str) {
        let guard = self.inner.read();
        if route_id == "default" || guard.default_rule.id == route_id {
            guard.default_rule.circuit.mark_outage_failure(reason);
        } else if let Some(r) = guard.rules.iter().find(|r| r.id == route_id) {
            r.circuit.mark_outage_failure(reason);
        }
    }

    pub fn mark_route_model_unsupported(&self, route_id: &str, model: &str, ttl_secs: f64) {
        let guard = self.inner.read();
        if route_id == "default" || guard.default_rule.id == route_id {
            guard
                .default_rule
                .circuit
                .mark_model_unsupported(model, ttl_secs);
        } else if let Some(r) = guard.rules.iter().find(|r| r.id == route_id) {
            r.circuit.mark_model_unsupported(model, ttl_secs);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_chain_priority_and_unsupported_fallback() {
        let router = ModelRouter::new(None, None);
        let cfg = json!({
            "default_route": {
                "id": "default",
                "name": "Default",
                "pattern": ".*",
                "upstream_url": "https://default.example/v1",
                "priority": 0
            },
            "routes": [
                {
                    "id": "r_high",
                    "name": "High",
                    "pattern": "^gpt-.*",
                    "upstream_url": "https://high.example/v1",
                    "priority": 50,
                    "max_concurrent": 2
                },
                {
                    "id": "r_mid",
                    "name": "Mid",
                    "pattern": "^gpt-.*",
                    "exclude_pattern": "mini",
                    "upstream_url": "https://mid.example/v1",
                    "priority": 20,
                    "max_concurrent": 2
                }
            ]
        });
        router.update_from_dict(&cfg);

        let chain = router.resolve_chain(Some("gpt-4o"));
        assert_eq!(chain.len(), 3);
        assert_eq!(chain[0].route_id, "r_high");
        assert_eq!(chain[1].route_id, "r_mid");
        assert_eq!(chain[2].route_id, "default");

        let chain_mini = router.resolve_chain(Some("gpt-4o-mini"));
        assert_eq!(chain_mini.len(), 2);
        assert_eq!(chain_mini[0].route_id, "r_high");
        assert_eq!(chain_mini[1].route_id, "default");

        // Modelless goes only to catch-all
        let modelless = router.resolve_chain(None);
        assert_eq!(modelless.len(), 1);
        assert_eq!(modelless[0].route_id, "default");
    }

    #[tokio::test]
    async fn test_select_admission_balanced_pool_and_safety_valve() {
        let router = ModelRouter::new(None, None);
        let cfg = json!({
            "default_route": { "enabled": false },
            "routes": [
                {
                    "id": "pool_a",
                    "pattern": ".*",
                    "upstream_url": "https://a.example/v1",
                    "priority": 10,
                    "max_concurrent": 2
                },
                {
                    "id": "pool_b",
                    "pattern": ".*",
                    "upstream_url": "https://b.example/v1",
                    "priority": 10,
                    "max_concurrent": 2
                }
            ]
        });
        router.update_from_dict(&cfg);

        let chain = router.resolve_chain(Some("any-model"));
        let (c1, _, slot1, _) = router.select_admission_route(chain.clone()).unwrap();
        let (c2, _, slot2, _) = router.select_admission_route(chain.clone()).unwrap();
        // Equal-priority least-load picks the other route for the second concurrent request
        assert_ne!(c1.route_id, c2.route_id);
        drop(slot1);
        drop(slot2);

        // Trip both circuits -> Safety Valve emergency probe picks one
        for c in &chain {
            c.circuit.mark_quota_exhaustion("quota");
        }
        let (emerg, _, slot_e, canary_e) = router.select_admission_route(chain).unwrap();
        assert!(emerg.canary_probe);
        assert!(slot_e.is_some());
        assert!(canary_e.is_some());
    }
}
