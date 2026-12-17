use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const DEFAULT_DAILY_TOKEN_LIMIT: u64 = 480_000_000;

pub fn parse_token_limit_str(raw: &str) -> Option<u64> {
    let cleaned = raw.trim().replace(',', "").to_ascii_lowercase();
    if cleaned.is_empty() {
        return None;
    }
    if let Some(prefix) = cleaned.strip_suffix('m') {
        let v: f64 = prefix.trim().parse().ok()?;
        return (v.is_finite() && v >= 0.0).then(|| (v * 1_000_000.0).round() as u64);
    }
    if let Some(prefix) = cleaned.strip_suffix('k') {
        let v: f64 = prefix.trim().parse().ok()?;
        return (v.is_finite() && v >= 0.0).then(|| (v * 1_000.0).round() as u64);
    }
    if let Some(prefix) = cleaned.strip_suffix('b') {
        let v: f64 = prefix.trim().parse().ok()?;
        return (v.is_finite() && v >= 0.0).then(|| (v * 1_000_000_000.0).round() as u64);
    }
    if let Ok(n) = cleaned.parse::<u64>() {
        return Some(n);
    }
    let v: f64 = cleaned.parse().ok()?;
    (v.is_finite() && v >= 0.0).then(|| v.round() as u64)
}

pub fn parse_token_limit_value(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                Some(u)
            } else {
                n.as_f64()
                    .filter(|f| f.is_finite() && *f >= 0.0)
                    .map(|f| f.round() as u64)
            }
        }
        Value::String(s) => parse_token_limit_str(s),
        _ => None,
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_parse_token_limit_str_and_value() {
        assert_eq!(parse_token_limit_str("0"), Some(0));
        assert_eq!(parse_token_limit_str("480000000"), Some(480_000_000));
        assert_eq!(parse_token_limit_str("1,000,000,000"), Some(1_000_000_000));
        assert_eq!(parse_token_limit_str("480M"), Some(480_000_000));
        assert_eq!(parse_token_limit_str("500m"), Some(500_000_000));
        assert_eq!(parse_token_limit_str("1.5M"), Some(1_500_000));
        assert_eq!(parse_token_limit_str("250k"), Some(250_000));
        assert_eq!(parse_token_limit_str("1.2B"), Some(1_200_000_000));
        assert_eq!(parse_token_limit_str(""), None);
        assert_eq!(parse_token_limit_str("-5"), None);
        assert_eq!(parse_token_limit_str("-5M"), None);

        assert_eq!(parse_token_limit_value(&json!(0)), Some(0));
        assert_eq!(parse_token_limit_value(&json!(950_000_000)), Some(950_000_000));
        assert_eq!(parse_token_limit_value(&json!("750M")), Some(750_000_000));
        assert_eq!(parse_token_limit_value(&json!(null)), None);
        assert_eq!(parse_token_limit_value(&json!(-1)), None);
    }
}
