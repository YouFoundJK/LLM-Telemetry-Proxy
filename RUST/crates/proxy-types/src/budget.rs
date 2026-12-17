use serde::{Deserialize, Serialize};

pub fn format_time_remaining(seconds: i64) -> String {
    if seconds <= 0 {
        return "0m".to_string();
    }
    let hrs = seconds / 3600;
    let mins = (seconds % 3600) / 60;
    let secs = seconds % 60;
    if hrs > 0 {
        if mins > 0 {
            format!("{hrs}h {mins}m")
        } else {
            format!("{hrs}h")
        }
    } else if mins > 0 {
        format!("{mins}m")
    } else if secs > 0 {
        "< 1m".to_string()
    } else {
        "0m".to_string()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BudgetStatusDto {
    pub total_used: u64,
    pub remaining: u64,
    pub percentage_used: f64,
    pub daily_limit: u64,
    pub daily_reset_seconds: i64,
    pub daily_reset_formatted: String,
    pub next_reset_seconds: i64,
    pub full_reset_seconds: i64,
    pub next_reset_formatted: Option<String>,
    pub full_reset_formatted: Option<String>,
    pub server_time: String,
    pub reset_time_utc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oldest_token_ts: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub newest_token_ts: Option<f64>,
}
