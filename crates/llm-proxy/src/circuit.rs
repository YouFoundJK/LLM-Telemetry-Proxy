use crate::secrets::{global_scrubber, SecretScrubber};
use parking_lot::Mutex;
use proxy_types::CircuitBreakerConfig;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const MAX_UNSUPPORTED_MODELS: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

impl CircuitState {
    pub fn as_str(&self) -> &'static str {
        match self {
            CircuitState::Closed => "CLOSED",
            CircuitState::Open => "OPEN",
            CircuitState::HalfOpen => "HALF_OPEN",
        }
    }
}

struct CircuitInner {
    config: CircuitBreakerConfig,
    state: CircuitState,
    cooldown_until: Option<Instant>,
    current_cooldown_duration: f64,
    cooldown_reason: Option<String>,
    consecutive_failures: u32,
    canary_in_flight: bool,
    unsupported_models: HashMap<String, Instant>,
}

pub struct CircuitBreaker {
    inner: Mutex<CircuitInner>,
    scrubber: Arc<SecretScrubber>,
}

impl CircuitBreaker {
    pub fn new(config: CircuitBreakerConfig) -> Arc<Self> {
        Self::with_scrubber(config, Arc::clone(global_scrubber()))
    }

    pub fn with_scrubber(config: CircuitBreakerConfig, scrubber: Arc<SecretScrubber>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(CircuitInner {
                config: config.normalized(),
                state: CircuitState::Closed,
                cooldown_until: None,
                current_cooldown_duration: 0.0,
                cooldown_reason: None,
                consecutive_failures: 0,
                canary_in_flight: false,
                unsupported_models: HashMap::new(),
            }),
            scrubber,
        })
    }

    pub fn update_config(&self, config: CircuitBreakerConfig) {
        self.inner.lock().config = config.normalized();
    }

    fn evaluate_state_locked(guard: &mut CircuitInner) -> CircuitState {
        if !guard.config.enabled {
            return CircuitState::Closed;
        }
        if guard.state == CircuitState::Open {
            if let Some(until) = guard.cooldown_until {
                if Instant::now() >= until {
                    guard.state = CircuitState::HalfOpen;
                    guard.canary_in_flight = false;
                }
            }
        }
        guard.state
    }

    pub fn get_state(&self) -> CircuitState {
        let mut guard = self.inner.lock();
        Self::evaluate_state_locked(&mut guard)
    }

    pub fn is_available_for_admission(&self) -> bool {
        let mut guard = self.inner.lock();
        match Self::evaluate_state_locked(&mut guard) {
            CircuitState::Closed => true,
            CircuitState::HalfOpen => !guard.canary_in_flight,
            CircuitState::Open => false,
        }
    }

    pub fn is_cooling_down(&self) -> bool {
        self.get_state() == CircuitState::Open
    }

    pub fn cooldown_remaining(&self) -> f64 {
        let mut guard = self.inner.lock();
        if Self::evaluate_state_locked(&mut guard) == CircuitState::Open {
            if let Some(until) = guard.cooldown_until {
                let now = Instant::now();
                if until > now {
                    return (until - now).as_secs_f64();
                }
            }
        }
        0.0
    }

    pub fn cooldown_reason(&self) -> Option<String> {
        let mut guard = self.inner.lock();
        if Self::evaluate_state_locked(&mut guard) == CircuitState::Open {
            guard.cooldown_reason.clone()
        } else {
            None
        }
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.inner.lock().consecutive_failures
    }

    pub fn try_claim_canary(self: &Arc<Self>, allow_emergency: bool) -> Option<CanaryGuard> {
        let mut guard = self.inner.lock();
        let state = Self::evaluate_state_locked(&mut guard);
        match state {
            CircuitState::Closed => None,
            CircuitState::HalfOpen => {
                if guard.canary_in_flight && !allow_emergency {
                    return None;
                }
                guard.canary_in_flight = true;
                Some(CanaryGuard {
                    breaker: Arc::clone(self),
                    armed: true,
                })
            }
            CircuitState::Open => {
                if !allow_emergency {
                    return None;
                }
                guard.canary_in_flight = true;
                Some(CanaryGuard {
                    breaker: Arc::clone(self),
                    armed: true,
                })
            }
        }
    }

    fn release_canary(&self) {
        self.inner.lock().canary_in_flight = false;
    }

    pub fn mark_success(&self) {
        let mut guard = self.inner.lock();
        guard.consecutive_failures = 0;
        guard.state = CircuitState::Closed;
        guard.cooldown_until = None;
        guard.current_cooldown_duration = 0.0;
        guard.cooldown_reason = None;
        guard.canary_in_flight = false;
    }

    pub fn mark_quota_exhaustion(&self, reason: &str) {
        let mut guard = self.inner.lock();
        if !guard.config.enabled {
            return;
        }
        let cooldown = guard.config.quota_cooldown_seconds;
        guard.state = CircuitState::Open;
        guard.current_cooldown_duration = cooldown;
        guard.cooldown_until = Some(Instant::now() + safe_duration_secs(cooldown));
        let scrubbed = self.scrubber.redact_secrets(reason);
        guard.cooldown_reason = Some(if scrubbed.is_empty() {
            "Hard quota limit exceeded".to_string()
        } else {
            scrubbed.into_owned()
        });
        guard.canary_in_flight = false;
    }

    pub fn mark_outage_failure(&self, reason: &str) {
        let mut guard = self.inner.lock();
        guard.canary_in_flight = false;
        if !guard.config.enabled {
            return;
        }
        guard.consecutive_failures = guard.consecutive_failures.saturating_add(1);
        let state = Self::evaluate_state_locked(&mut guard);
        let scrubbed = self.scrubber.redact_secrets(reason);

        if state == CircuitState::HalfOpen {
            let base_cd = if guard.current_cooldown_duration > 0.0 {
                guard.current_cooldown_duration
            } else {
                guard.config.outage_cooldown_seconds
            };
            let cooldown = guard
                .config
                .max_cooldown_seconds
                .min(base_cd * guard.config.backoff_multiplier);
            guard.state = CircuitState::Open;
            guard.current_cooldown_duration = cooldown;
            guard.cooldown_until = Some(Instant::now() + safe_duration_secs(cooldown));
            guard.cooldown_reason = Some(format!("Canary probe failed: {scrubbed}"));
        } else if guard.consecutive_failures >= guard.config.consecutive_failures_threshold {
            let cooldown = guard.config.outage_cooldown_seconds;
            guard.state = CircuitState::Open;
            guard.current_cooldown_duration = cooldown;
            guard.cooldown_until = Some(Instant::now() + safe_duration_secs(cooldown));
            guard.cooldown_reason = Some(if scrubbed.is_empty() {
                format!("{} consecutive outage failures", guard.consecutive_failures)
            } else {
                scrubbed.into_owned()
            });
        }
    }

    pub fn mark_cooldown(&self, secs: f64, reason: &str) {
        let mut guard = self.inner.lock();
        let dur = if secs.is_finite() { secs.max(0.001) } else { 60.0 };
        guard.state = CircuitState::Open;
        guard.current_cooldown_duration = dur;
        guard.cooldown_until = Some(Instant::now() + safe_duration_secs(dur));
        let scrubbed = self.scrubber.redact_secrets(reason.trim());
        guard.cooldown_reason = Some(if scrubbed.is_empty() {
            "Manual cooldown".to_string()
        } else {
            scrubbed.into_owned()
        });
        guard.canary_in_flight = false;
    }

    pub fn reset(&self) {
        self.mark_success();
        self.clear_unsupported_models();
    }

    pub fn mark_model_unsupported(&self, model: &str, ttl_secs: f64) {
        let key = model.trim().to_ascii_lowercase();
        if key.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut guard = self.inner.lock();
        if guard.unsupported_models.len() >= MAX_UNSUPPORTED_MODELS {
            guard.unsupported_models.retain(|_, &mut exp| exp > now);
            if guard.unsupported_models.len() >= MAX_UNSUPPORTED_MODELS {
                guard.unsupported_models.clear();
            }
        }
        let safe_ttl = if ttl_secs.is_finite() { ttl_secs.max(1.0) } else { 1800.0 };
        guard
            .unsupported_models
            .insert(key, now + safe_duration_secs(safe_ttl));
    }

    pub fn is_model_marked_unsupported(&self, model: &str) -> bool {
        let key = model.trim().to_ascii_lowercase();
        if key.is_empty() {
            return false;
        }
        let mut guard = self.inner.lock();
        let Some(&exp) = guard.unsupported_models.get(&key) else {
            return false;
        };
        if Instant::now() < exp {
            true
        } else {
            guard.unsupported_models.remove(&key);
            false
        }
    }

    pub fn clear_unsupported_models(&self) {
        self.inner.lock().unsupported_models.clear();
    }

    pub fn unsupported_models_count(&self) -> usize {
        self.inner.lock().unsupported_models.len()
    }

    pub fn prune_expired_unsupported_models(&self) {
        let now = Instant::now();
        let mut guard = self.inner.lock();
        guard.unsupported_models.retain(|_, &mut exp| exp > now);
        if guard.unsupported_models.capacity() > 64
            && guard.unsupported_models.len() * 4 < guard.unsupported_models.capacity()
        {
            guard.unsupported_models.shrink_to_fit();
        }
    }
}

fn safe_duration_secs(secs: f64) -> Duration {
    if secs.is_finite() && secs > 0.0 {
        Duration::from_secs_f64(secs.min(86_400.0 * 30.0))
    } else {
        Duration::from_secs(1)
    }
}

pub struct CanaryGuard {
    breaker: Arc<CircuitBreaker>,
    armed: bool,
}

impl CanaryGuard {
    pub fn mark_success(mut self) {
        self.armed = false;
        self.breaker.mark_success();
    }

    pub fn mark_failure(mut self, reason: &str) {
        self.armed = false;
        self.breaker.mark_outage_failure(reason);
    }

    pub fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CanaryGuard {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            self.breaker.release_canary();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_circuit_trip_half_open_and_canary_drop() {
        let cfg = CircuitBreakerConfig {
            enabled: true,
            consecutive_failures_threshold: 2,
            quota_cooldown_seconds: 10.0,
            outage_cooldown_seconds: 0.05,
            backoff_multiplier: 2.0,
            max_cooldown_seconds: 60.0,
        };
        let cb = CircuitBreaker::new(cfg);
        assert_eq!(cb.get_state(), CircuitState::Closed);
        assert!(cb.is_available_for_admission());

        cb.mark_outage_failure("err1");
        assert_eq!(cb.get_state(), CircuitState::Closed);
        assert_eq!(cb.consecutive_failures(), 1);

        cb.mark_outage_failure("err2");
        assert_eq!(cb.get_state(), CircuitState::Open);
        assert!(!cb.is_available_for_admission());

        std::thread::sleep(Duration::from_millis(1050));
        assert_eq!(cb.get_state(), CircuitState::HalfOpen);
        assert!(cb.is_available_for_admission());

        let canary = cb.try_claim_canary(false).expect("should claim canary");
        assert!(!cb.is_available_for_admission());
        // Dropping canary without mark_success/mark_failure must release canary_in_flight
        drop(canary);
        assert!(cb.is_available_for_admission());

        let canary2 = cb.try_claim_canary(false).expect("should claim canary again");
        canary2.mark_success();
        assert_eq!(cb.get_state(), CircuitState::Closed);
        assert_eq!(cb.consecutive_failures(), 0);
    }

    #[test]
    fn test_unsupported_models_ttl_and_bound() {
        let cb = CircuitBreaker::new(CircuitBreakerConfig::default());
        cb.mark_model_unsupported("gpt-99", 60.0);
        assert!(cb.is_model_marked_unsupported("GPT-99"));
        cb.clear_unsupported_models();
        assert!(!cb.is_model_marked_unsupported("gpt-99"));
    }
}
