use chrono::{DateTime, Duration as ChronoDuration, NaiveTime, Utc};
use parking_lot::Mutex;
use proxy_types::{
    format_time_remaining, parse_token_limit_value, BudgetStatusDto, DEFAULT_DAILY_TOKEN_LIMIT,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::Notify;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RecentBucket {
    ts: i64,
    tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BudgetStateFile {
    daily_limit: u64,
    #[serde(default)]
    total_used: u64,
    #[serde(default)]
    remaining: u64,
    #[serde(default)]
    percentage_used: f64,
    #[serde(default)]
    daily_reset_seconds: i64,
    #[serde(default)]
    daily_reset_formatted: String,
    #[serde(default)]
    next_reset_seconds: i64,
    #[serde(default)]
    full_reset_seconds: i64,
    #[serde(default)]
    next_reset_formatted: Option<String>,
    #[serde(default)]
    full_reset_formatted: Option<String>,
    #[serde(default)]
    server_time: String,
    #[serde(default)]
    reset_time_utc: String,
    #[serde(default)]
    updated_at: String,
    #[serde(default)]
    recent_usage: Vec<RecentBucket>,
}

struct BudgetInner {
    daily_limit: u64,
    usage: VecDeque<(i64, u64)>,
    last_file_mtime: Option<SystemTime>,
}

pub struct RollingTokenBudget {
    inner: Mutex<BudgetInner>,
    state_file: Option<PathBuf>,
    dirty_notify: Arc<Notify>,
}

impl RollingTokenBudget {
    pub fn from_config(
        override_limit: Option<u64>,
        db_path: Option<PathBuf>,
        state_file: Option<PathBuf>,
    ) -> Arc<Self> {
        let initial_mtime = state_file
            .as_ref()
            .and_then(|p| fs::metadata(p).and_then(|m| m.modified()).ok());
        let daily_limit = override_limit
            .or_else(|| Self::read_persisted_daily_limit(state_file.as_deref()))
            .unwrap_or(DEFAULT_DAILY_TOKEN_LIMIT);
        let usage = Self::load_initial_usage(db_path.as_deref(), state_file.as_deref());
        let budget = Arc::new(Self {
            inner: Mutex::new(BudgetInner {
                daily_limit,
                usage,
                last_file_mtime: initial_mtime,
            }),
            state_file,
            dirty_notify: Arc::new(Notify::new()),
        });
        budget.flush_to_disk_sync();
        budget
    }

    pub fn new(daily_limit: u64, db_path: Option<PathBuf>, state_file: Option<PathBuf>) -> Arc<Self> {
        Self::from_config(Some(daily_limit), db_path, state_file)
    }

    fn read_persisted_daily_limit(state_file: Option<&std::path::Path>) -> Option<u64> {
        let sf = state_file?;
        let text = fs::read_to_string(sf).ok()?;
        let val: serde_json::Value = serde_json::from_str(&text).ok()?;
        val.get("daily_limit").and_then(parse_token_limit_value)
    }

    pub fn spawn_persister(self: &Arc<Self>) {
        let budget = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                budget.dirty_notify.notified().await;
                // Debounce bursts of updates into a single disk write
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                let b = Arc::clone(&budget);
                let _ = tokio::task::spawn_blocking(move || {
                    b.flush_to_disk_sync();
                })
                .await;
            }
        });
    }

    fn start_of_today_utc(now_utc: DateTime<Utc>) -> DateTime<Utc> {
        now_utc
            .date_naive()
            .and_time(NaiveTime::MIN)
            .and_utc()
    }

    fn load_initial_usage(
        db_path: Option<&std::path::Path>,
        state_file: Option<&std::path::Path>,
    ) -> VecDeque<(i64, u64)> {
        let now_utc = Utc::now();
        let start_of_today = Self::start_of_today_utc(now_utc);
        let cutoff = start_of_today.timestamp();
        let cutoff_iso = start_of_today.to_rfc3339();
        let mut temp_usage: Vec<(i64, u64)> = Vec::new();

        if let Some(p) = db_path {
            if p.exists() {
                if let Ok(conn) = Connection::open(p) {
                    if let Ok(mut stmt) = conn.prepare(
                        "SELECT timestamp, input_tokens, output_tokens FROM api_calls WHERE timestamp >= ?1 ORDER BY timestamp ASC",
                    ) {
                        if let Ok(rows) = stmt.query_map([&cutoff_iso], |row| {
                            let ts_str: String = row.get(0)?;
                            let in_tok: Option<i64> = row.get(1)?;
                            let out_tok: Option<i64> = row.get(2)?;
                            Ok((ts_str, in_tok.unwrap_or(0), out_tok.unwrap_or(0)))
                        }) {
                            for row in rows.flatten() {
                                let total = (row.1.max(0) + row.2.max(0)) as u64;
                                if total == 0 {
                                    continue;
                                }
                                if let Ok(dt) = DateTime::parse_from_rfc3339(&row.0) {
                                    let ts = dt.timestamp();
                                    if ts >= cutoff {
                                        temp_usage.push((ts, total));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        if temp_usage.is_empty() {
            if let Some(sf) = state_file {
                if sf.exists() {
                    if let Ok(text) = fs::read_to_string(sf) {
                        if let Ok(parsed) = serde_json::from_str::<BudgetStateFile>(&text) {
                            for b in parsed.recent_usage {
                                if b.ts >= cutoff && b.tokens > 0 {
                                    temp_usage.push((b.ts, b.tokens));
                                }
                            }
                        }
                    }
                }
            }
        }

        let mut bucketed: BTreeMap<i64, u64> = BTreeMap::new();
        for (ts, cnt) in temp_usage {
            let b_ts = (ts / 60) * 60;
            *bucketed.entry(b_ts).or_insert(0) += cnt;
        }
        bucketed.into_iter().collect()
    }

    fn compute_status_locked(guard: &mut BudgetInner, include_timestamps: bool) -> BudgetStatusDto {
        let now_utc = Utc::now();
        let now_ts = now_utc.timestamp();
        let start_of_today = Self::start_of_today_utc(now_utc);
        let cutoff = start_of_today.timestamp();

        while let Some(&(ts, _)) = guard.usage.front() {
            if ts < cutoff {
                guard.usage.pop_front();
            } else {
                break;
            }
        }
        if guard.usage.capacity() > 2048 && guard.usage.len() <= 1440 {
            guard.usage.shrink_to(1500);
        }

        let current_usage: u64 = guard.usage.iter().map(|(_, c)| *c).sum();
        let remaining = guard.daily_limit.saturating_sub(current_usage);
        let pct = if guard.daily_limit > 0 {
            ((current_usage as f64 / guard.daily_limit as f64) * 10000.0).round() / 100.0
        } else {
            0.0
        };

        let tomorrow_midnight = start_of_today + ChronoDuration::days(1);
        let daily_reset_seconds = (tomorrow_midnight.timestamp() - now_ts).max(0);
        let daily_reset_formatted = format_time_remaining(daily_reset_seconds);

        let oldest_ts = guard.usage.front().map(|(ts, _)| *ts);
        let newest_ts = guard.usage.back().map(|(ts, _)| *ts);
        let next_reset_seconds = oldest_ts
            .map(|t| ((t + 86_400) - now_ts).max(0))
            .unwrap_or(0);
        let full_reset_seconds = newest_ts
            .map(|t| ((t + 86_400) - now_ts).max(0))
            .unwrap_or(0);

        BudgetStatusDto {
            total_used: current_usage,
            remaining,
            percentage_used: pct,
            daily_limit: guard.daily_limit,
            daily_reset_seconds,
            daily_reset_formatted,
            next_reset_seconds,
            full_reset_seconds,
            next_reset_formatted: oldest_ts.map(|_| format_time_remaining(next_reset_seconds)),
            full_reset_formatted: newest_ts.map(|_| format_time_remaining(full_reset_seconds)),
            server_time: now_utc.to_rfc3339(),
            reset_time_utc: tomorrow_midnight.to_rfc3339(),
            oldest_token_ts: if include_timestamps {
                oldest_ts.map(|t| t as f64)
            } else {
                None
            },
            newest_token_ts: if include_timestamps {
                newest_ts.map(|t| t as f64)
            } else {
                None
            },
        }
    }

    pub fn record_and_check(&self, in_tok: u64, out_tok: u64) -> (bool, BudgetStatusDto) {
        let now_ts = Utc::now().timestamp();
        let bucket_ts = (now_ts / 60) * 60;
        let delta = in_tok.saturating_add(out_tok);

        let (within_limit, status) = {
            let mut guard = self.inner.lock();
            if let Some(last) = guard.usage.back_mut() {
                if last.0 >= bucket_ts {
                    last.1 = last.1.saturating_add(delta);
                } else {
                    guard.usage.push_back((bucket_ts, delta));
                }
            } else {
                guard.usage.push_back((bucket_ts, delta));
            }
            let status = Self::compute_status_locked(&mut guard, false);
            let ok = guard.daily_limit == 0 || status.total_used < guard.daily_limit;
            (ok, status)
        };

        self.dirty_notify.notify_one();
        (within_limit, status)
    }

    pub fn is_exceeded(&self) -> bool {
        let mut guard = self.inner.lock();
        let now_utc = Utc::now();
        let cutoff = Self::start_of_today_utc(now_utc).timestamp();
        while let Some(&(ts, _)) = guard.usage.front() {
            if ts < cutoff {
                guard.usage.pop_front();
            } else {
                break;
            }
        }
        if guard.usage.capacity() > 2048 && guard.usage.len() <= 1440 {
            guard.usage.shrink_to(1500);
        }
        let used: u64 = guard.usage.iter().map(|&(_, c)| c).sum();
        guard.daily_limit > 0 && used >= guard.daily_limit
    }

    pub fn daily_limit(&self) -> u64 {
        self.inner.lock().daily_limit
    }

    pub fn bucket_count(&self) -> usize {
        self.inner.lock().usage.len()
    }

    pub fn set_daily_limit(&self, new_limit: u64) -> BudgetStatusDto {
        let status = {
            let mut guard = self.inner.lock();
            guard.daily_limit = new_limit;
            guard.last_file_mtime = None;
            Self::compute_status_locked(&mut guard, true)
        };
        self.flush_to_disk_sync();
        status
    }

    pub fn get_status(&self) -> BudgetStatusDto {
        let mut guard = self.inner.lock();
        Self::compute_status_locked(&mut guard, true)
    }

    pub fn flush_to_disk_sync(&self) {
        let Some(state_file) = self.state_file.as_ref() else {
            return;
        };
        let state_data = {
            let mut guard = self.inner.lock();
            if let Some(prev_mtime) = guard.last_file_mtime {
                if let Ok(curr_mtime) = fs::metadata(state_file).and_then(|m| m.modified()) {
                    if curr_mtime > prev_mtime {
                        if let Some(disk_limit) = Self::read_persisted_daily_limit(Some(state_file)) {
                            guard.daily_limit = disk_limit;
                        }
                    }
                }
            }
            let status = Self::compute_status_locked(&mut guard, false);
            let len = guard.usage.len();
            let skip = len.saturating_sub(5000);
            let recent_usage: Vec<RecentBucket> = guard
                .usage
                .iter()
                .skip(skip)
                .map(|&(ts, tokens)| RecentBucket { ts, tokens })
                .collect();
            BudgetStateFile {
                daily_limit: status.daily_limit,
                total_used: status.total_used,
                remaining: status.remaining,
                percentage_used: status.percentage_used,
                daily_reset_seconds: status.daily_reset_seconds,
                daily_reset_formatted: status.daily_reset_formatted,
                next_reset_seconds: status.next_reset_seconds,
                full_reset_seconds: status.full_reset_seconds,
                next_reset_formatted: status.next_reset_formatted,
                full_reset_formatted: status.full_reset_formatted,
                server_time: status.server_time.clone(),
                reset_time_utc: status.reset_time_utc,
                updated_at: status.server_time,
                recent_usage,
            }
        };

        if let Some(parent) = state_file.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(json_str) = serde_json::to_string_pretty(&state_data) {
            let tmp = state_file.with_extension("tmp");
            if fs::write(&tmp, json_str.as_bytes()).is_ok()
                && fs::rename(&tmp, state_file).is_err()
            {
                let _ = fs::write(state_file, json_str.as_bytes());
                let _ = fs::remove_file(&tmp);
            }
            if let Ok(mtime) = fs::metadata(state_file).and_then(|m| m.modified()) {
                self.inner.lock().last_file_mtime = Some(mtime);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_budget_record_check_and_persistence() {
        let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_budget_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp_dir);
        let state_file = tmp_dir.join("token_budget.json");
        let _ = fs::remove_file(&state_file);

        let budget = RollingTokenBudget::new(1000, None, Some(state_file.clone()));
        let (ok1, st1) = budget.record_and_check(300, 200);
        assert!(ok1);
        assert_eq!(st1.total_used, 500);
        assert_eq!(st1.remaining, 500);

        let (ok2, st2) = budget.record_and_check(400, 200);
        assert!(!ok2);
        assert_eq!(st2.total_used, 1100);
        assert_eq!(st2.remaining, 0);

        budget.flush_to_disk_sync();
        assert!(state_file.exists());

        // Reload from state_file fallback
        let reloaded = RollingTokenBudget::new(1000, None, Some(state_file));
        assert_eq!(reloaded.get_status().total_used, 1100);

        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn test_daily_limit_persists_across_restarts_without_cli_override() {
        let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_budget_persist_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp_dir);
        let state_file = tmp_dir.join("token_budget.json");
        let _ = fs::remove_file(&state_file);

        let b1 = RollingTokenBudget::from_config(None, None, Some(state_file.clone()));
        assert_eq!(b1.daily_limit(), DEFAULT_DAILY_TOKEN_LIMIT);

        let st = b1.set_daily_limit(950_000_000);
        assert_eq!(st.daily_limit, 950_000_000);

        // Simulated restart with no CLI override
        let b2 = RollingTokenBudget::from_config(None, None, Some(state_file.clone()));
        assert_eq!(b2.daily_limit(), 950_000_000);

        // Cap of 0 (unlimited) also persists cleanly
        b2.set_daily_limit(0);
        let b3 = RollingTokenBudget::from_config(None, None, Some(state_file));
        assert_eq!(b3.daily_limit(), 0);

        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn test_unlimited_zero_cap_allows_requests() {
        let budget = RollingTokenBudget::new(0, None, None);
        assert!(!budget.is_exceeded());
        let (ok, st) = budget.record_and_check(500_000, 500_000);
        assert!(ok);
        assert_eq!(st.daily_limit, 0);
        assert_eq!(st.total_used, 1_000_000);
    }

    #[test]
    fn test_external_disk_edit_not_clobbered_on_shutdown_flush() {
        let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_budget_ext_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp_dir);
        let state_file = tmp_dir.join("token_budget.json");
        let _ = fs::remove_file(&state_file);

        let budget = RollingTokenBudget::from_config(None, None, Some(state_file.clone()));
        assert_eq!(budget.daily_limit(), DEFAULT_DAILY_TOKEN_LIMIT);

        // Ensure mtime strictly advances across filesystems with coarse timestamp resolution
        std::thread::sleep(std::time::Duration::from_millis(50));
        let edited = serde_json::json!({ "daily_limit": 777_000_000 });
        fs::write(&state_file, serde_json::to_string_pretty(&edited).unwrap()).unwrap();

        budget.flush_to_disk_sync();
        assert_eq!(budget.daily_limit(), 777_000_000);
        let reloaded = RollingTokenBudget::from_config(None, None, Some(state_file));
        assert_eq!(reloaded.daily_limit(), 777_000_000);

        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
