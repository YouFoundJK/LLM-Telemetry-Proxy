use serde_json::Value;

#[derive(Debug, Clone, Default)]
pub struct RequestMeta {
    pub model: Option<String>,
    pub is_stream: bool,
    pub has_stream_options: bool,
    pub estimated_input_tokens: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct UsageInfo {
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
}

pub fn extract_request_meta(body: &[u8]) -> (RequestMeta, Option<Value>) {
    if body.is_empty() {
        return (RequestMeta::default(), None);
    }
    let Ok(val) = serde_json::from_slice::<Value>(body) else {
        return (RequestMeta::default(), None);
    };
    let Some(obj) = val.as_object() else {
        return (RequestMeta::default(), Some(val));
    };
    let model = obj
        .get("model")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let is_stream = obj.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
    let has_stream_options = obj
        .get("stream_options")
        .map(|v| !v.is_null() && v.as_object().map(|m| !m.is_empty()).unwrap_or(true))
        .unwrap_or(false);
    let estimated_input_tokens = estimate_prompt_tokens_from_obj(obj);

    (
        RequestMeta {
            model,
            is_stream,
            has_stream_options,
            estimated_input_tokens,
        },
        Some(val),
    )
}

pub fn estimate_prompt_tokens_from_obj(obj: &serde_json::Map<String, Value>) -> Option<i64> {
    let mut chars_len: usize = 0;
    if let Some(Value::Array(msgs)) = obj.get("messages") {
        for msg in msgs {
            if let Some(mobj) = msg.as_object() {
                match mobj.get("content") {
                    Some(Value::String(s)) => {
                        chars_len += s.len() + 1;
                    }
                    Some(Value::Array(parts)) => {
                        for part in parts {
                            if let Some(txt) = part.get("text").and_then(|t| t.as_str()) {
                                chars_len += txt.len() + 1;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    } else if let Some(p) = obj.get("prompt") {
        chars_len = count_str_or_array_len(p);
    } else if let Some(inp) = obj.get("input") {
        chars_len = count_str_or_array_len(inp);
    }

    if chars_len > 0 {
        Some(((chars_len / 4) as i64).max(1))
    } else {
        None
    }
}

fn count_str_or_array_len(val: &Value) -> usize {
    match val {
        Value::String(s) => s.len(),
        Value::Array(arr) => {
            if arr.is_empty() {
                0
            } else {
                let total: usize = arr
                    .iter()
                    .map(|x| match x {
                        Value::String(s) => s.len(),
                        other => other.to_string().len(),
                    })
                    .sum();
                total + arr.len().saturating_sub(1)
            }
        }
        _ => 0,
    }
}

pub fn extract_usage_from_value(val: &Value) -> UsageInfo {
    let Some(u) = val.get("usage").and_then(|v| v.as_object()) else {
        return UsageInfo::default();
    };
    let prompt_tokens = u.get("prompt_tokens").and_then(|v| v.as_i64());
    let completion_tokens = u.get("completion_tokens").and_then(|v| v.as_i64());
    let reasoning_tokens = u
        .get("completion_tokens_details")
        .and_then(|d| d.as_object())
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(|v| v.as_i64())
        .or_else(|| u.get("reasoning_tokens").and_then(|v| v.as_i64()));

    UsageInfo {
        prompt_tokens,
        completion_tokens,
        reasoning_tokens,
    }
}
