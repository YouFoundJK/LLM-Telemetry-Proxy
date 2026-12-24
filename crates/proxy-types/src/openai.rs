use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::Value;
use std::borrow::Cow;
use std::fmt;

#[derive(Debug, Clone, Default)]
pub struct RequestMeta {
    pub model: Option<String>,
    pub is_stream: bool,
    pub has_stream_options: bool,
    pub estimated_input_tokens: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct FastRequestScan {
    pub meta: RequestMeta,
    pub is_json_object: bool,
    pub has_stream_options_key: bool,
}

#[derive(Debug, Clone, Default)]
pub struct UsageInfo {
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
}

/// Zero-allocation-AST single-pass scan of OpenAI-compatible request payloads.
///
/// Only allocates the short `model` string (if present); skips all unrelated
/// fields (`tools`, `temperature`, etc.) and counts message/prompt/input text
/// lengths directly from the JSON byte slice.
pub fn scan_request_meta_fast(body: &[u8]) -> FastRequestScan {
    if body.is_empty() {
        return FastRequestScan::default();
    }
    struct RootScan(FastRequestScan);

    impl<'de> Deserialize<'de> for RootScan {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct RootVisitor;
            impl<'de> Visitor<'de> for RootVisitor {
                type Value = RootScan;

                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("a JSON object or any JSON value")
                }

                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    let mut scan = FastRequestScan {
                        is_json_object: true,
                        ..Default::default()
                    };
                    let mut messages_len: usize = 0;
                    let mut has_messages = false;
                    let mut prompt_len: usize = 0;
                    let mut has_prompt = false;
                    let mut input_len: usize = 0;
                    let mut has_input = false;

                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        match key.as_ref() {
                            "model" => {
                                let v: Option<OptStr> = map.next_value()?;
                                scan.meta.model = match v {
                                    Some(OptStr(Some(s))) => Some(s.into_owned()),
                                    _ => None,
                                };
                            }
                            "stream" => {
                                let v: OptBool = map.next_value()?;
                                scan.meta.is_stream = v.0.unwrap_or(false);
                            }
                            "stream_options" => {
                                scan.has_stream_options_key = true;
                                let raw: &'de RawValue = map.next_value()?;
                                let trimmed = raw.get().trim();
                                scan.meta.has_stream_options = !trimmed.is_empty()
                                    && trimmed != "null"
                                    && !is_empty_json_object(trimmed);
                            }
                            "messages" => {
                                let len = map.next_value::<MessagesCharCounter>()?.0;
                                if let Some(n) = len {
                                    has_messages = true;
                                    messages_len = n;
                                }
                            }
                            "prompt" => {
                                let len = map.next_value::<StrOrArrayCharCounter>()?.0;
                                if let Some(n) = len {
                                    has_prompt = true;
                                    prompt_len = n;
                                }
                            }
                            "input" => {
                                let len = map.next_value::<StrOrArrayCharCounter>()?.0;
                                if let Some(n) = len {
                                    has_input = true;
                                    input_len = n;
                                }
                            }
                            _ => {
                                let _: IgnoredAny = map.next_value()?;
                            }
                        }
                    }

                    let chars_len = if has_messages {
                        messages_len
                    } else if has_prompt {
                        prompt_len
                    } else if has_input {
                        input_len
                    } else {
                        0
                    };
                    if chars_len > 0 {
                        scan.meta.estimated_input_tokens = Some(((chars_len / 4) as i64).max(1));
                    }
                    Ok(RootScan(scan))
                }

                fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(RootScan(FastRequestScan::default()))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(RootScan(FastRequestScan::default()))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(RootScan(FastRequestScan::default()))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(RootScan(FastRequestScan::default()))
                }
                fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                    Ok(RootScan(FastRequestScan::default()))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(RootScan(FastRequestScan::default()))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    while seq.next_element::<IgnoredAny>()?.is_some() {}
                    Ok(RootScan(FastRequestScan::default()))
                }
            }
            deserializer.deserialize_any(RootVisitor)
        }
    }

    struct OptStr<'a>(Option<Cow<'a, str>>);
    impl<'de> Deserialize<'de> for OptStr<'de> {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = OptStr<'de>;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("string or ignored")
                }
                fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                    Ok(OptStr(Some(Cow::Owned(v.to_string()))))
                }
                fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                    Ok(OptStr(Some(Cow::Borrowed(v))))
                }
                fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(OptStr(None))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(OptStr(None))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(OptStr(None))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(OptStr(None))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(OptStr(None))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    while seq.next_element::<IgnoredAny>()?.is_some() {}
                    Ok(OptStr(None))
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                    Ok(OptStr(None))
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    struct OptBool(Option<bool>);
    impl<'de> Deserialize<'de> for OptBool {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = OptBool;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("bool or ignored")
                }
                fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
                    Ok(OptBool(Some(v)))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(OptBool(None))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(OptBool(None))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(OptBool(None))
                }
                fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                    Ok(OptBool(None))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(OptBool(None))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    while seq.next_element::<IgnoredAny>()?.is_some() {}
                    Ok(OptBool(None))
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                    Ok(OptBool(None))
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    struct MessagesCharCounter(Option<usize>);
    impl<'de> Deserialize<'de> for MessagesCharCounter {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = MessagesCharCounter;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("messages array or ignored")
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    let mut total = 0usize;
                    while let Some(mc) = seq.next_element::<MessageCharCounter>()? {
                        total = total.saturating_add(mc.0);
                    }
                    Ok(MessagesCharCounter(Some(total)))
                }
                fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(MessagesCharCounter(None))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(MessagesCharCounter(None))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(MessagesCharCounter(None))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(MessagesCharCounter(None))
                }
                fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                    Ok(MessagesCharCounter(None))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(MessagesCharCounter(None))
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                    Ok(MessagesCharCounter(None))
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    struct MessageCharCounter(usize);
    impl<'de> Deserialize<'de> for MessageCharCounter {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = MessageCharCounter;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("message object or ignored")
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    let mut total = 0usize;
                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        if key.as_ref() == "content" {
                            total = total.saturating_add(map.next_value::<ContentCharCounter>()?.0);
                        } else {
                            let _: IgnoredAny = map.next_value()?;
                        }
                    }
                    Ok(MessageCharCounter(total))
                }
                fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(MessageCharCounter(0))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(MessageCharCounter(0))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(MessageCharCounter(0))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(MessageCharCounter(0))
                }
                fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                    Ok(MessageCharCounter(0))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(MessageCharCounter(0))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    while seq.next_element::<IgnoredAny>()?.is_some() {}
                    Ok(MessageCharCounter(0))
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    struct ContentCharCounter(usize);
    impl<'de> Deserialize<'de> for ContentCharCounter {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = ContentCharCounter;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("content string or parts array")
                }
                fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                    Ok(ContentCharCounter(v.len() + 1))
                }
                fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                    Ok(ContentCharCounter(v.len() + 1))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    let mut total = 0usize;
                    while let Some(part) = seq.next_element::<ContentPartCounter>()? {
                        total = total.saturating_add(part.0);
                    }
                    Ok(ContentCharCounter(total))
                }
                fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(ContentCharCounter(0))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(ContentCharCounter(0))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(ContentCharCounter(0))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(ContentCharCounter(0))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(ContentCharCounter(0))
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                    Ok(ContentCharCounter(0))
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    struct ContentPartCounter(usize);
    impl<'de> Deserialize<'de> for ContentPartCounter {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = ContentPartCounter;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("content part object")
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    let mut total = 0usize;
                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        if key.as_ref() == "text" {
                            if let Some(OptStr(Some(s))) = map.next_value::<Option<OptStr>>()? {
                                total = total.saturating_add(s.len() + 1);
                            }
                        } else {
                            let _: IgnoredAny = map.next_value()?;
                        }
                    }
                    Ok(ContentPartCounter(total))
                }
                fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(ContentPartCounter(0))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(ContentPartCounter(0))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(ContentPartCounter(0))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(ContentPartCounter(0))
                }
                fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                    Ok(ContentPartCounter(0))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(ContentPartCounter(0))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    while seq.next_element::<IgnoredAny>()?.is_some() {}
                    Ok(ContentPartCounter(0))
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    struct StrOrArrayCharCounter(Option<usize>);
    impl<'de> Deserialize<'de> for StrOrArrayCharCounter {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = StrOrArrayCharCounter;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("string or array")
                }
                fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                    Ok(StrOrArrayCharCounter(Some(v.len())))
                }
                fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                    Ok(StrOrArrayCharCounter(Some(v.len())))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    let mut count = 0usize;
                    let mut total = 0usize;
                    while let Some(elem) = seq.next_element::<&'de RawValue>()? {
                        let raw = elem.get();
                        let len = if raw.starts_with('"') {
                            serde_json::from_str::<Cow<'de, str>>(raw)
                                .map(|s| s.len())
                                .unwrap_or(raw.len())
                        } else {
                            raw.len()
                        };
                        total = total.saturating_add(len);
                        count += 1;
                    }
                    if count == 0 {
                        Ok(StrOrArrayCharCounter(Some(0)))
                    } else {
                        Ok(StrOrArrayCharCounter(Some(
                            total.saturating_add(count - 1),
                        )))
                    }
                }
                fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(StrOrArrayCharCounter(Some(0)))
                }
                fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(StrOrArrayCharCounter(Some(0)))
                }
                fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(StrOrArrayCharCounter(Some(0)))
                }
                fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(StrOrArrayCharCounter(Some(0)))
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(StrOrArrayCharCounter(Some(0)))
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                    Ok(StrOrArrayCharCounter(Some(0)))
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    match serde_json::from_slice::<RootScan>(body) {
        Ok(root) => root.0,
        Err(_) => FastRequestScan::default(),
    }
}

fn is_empty_json_object(trimmed: &str) -> bool {
    let bytes = trimmed.as_bytes();
    if bytes.len() < 2 || bytes[0] != b'{' || bytes[bytes.len() - 1] != b'}' {
        return false;
    }
    bytes[1..bytes.len() - 1]
        .iter()
        .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
}

/// Byte-level splice injecting `"stream_options":{"include_usage":true}` into
/// a validated non-empty JSON object buffer that does not already contain the key.
pub fn inject_stream_options_fast(body: &[u8]) -> Option<Vec<u8>> {
    const SUFFIX: &[u8] = b",\"stream_options\":{\"include_usage\":true}}";
    let mut end = body.len();
    while end > 0 && matches!(body[end - 1], b' ' | b'\t' | b'\r' | b'\n') {
        end -= 1;
    }
    if end < 2 || body[end - 1] != b'}' {
        return None;
    }
    let close_idx = end - 1;
    let mut prev = close_idx;
    while prev > 0 && matches!(body[prev - 1], b' ' | b'\t' | b'\r' | b'\n') {
        prev -= 1;
    }
    if prev == 0 || body[prev - 1] == b'{' || body[prev - 1] == b',' {
        return None;
    }
    let mut out = Vec::with_capacity(close_idx + SUFFIX.len());
    out.extend_from_slice(&body[..close_idx]);
    out.extend_from_slice(SUFFIX);
    Some(out)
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

fn extract_model_from_query(query: Option<&str>) -> Option<String> {
    let q = query?.trim().trim_start_matches('?');
    if q.is_empty() {
        return None;
    }
    for pair in q.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k == "model" {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Some(percent_decode_simple(trimmed));
            }
        }
    }
    None
}

fn percent_decode_simple(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((h << 4) | l);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub fn extract_decision_model_and_tokens(
    body: &[u8],
    query: Option<&str>,
) -> (Option<String>, Option<i64>) {
    let mut model: Option<String> = None;
    let mut chars_len: usize = 0;

    if !body.is_empty() {
        if let Ok(Value::Object(obj)) = serde_json::from_slice::<Value>(body) {
            if let Some(m) = obj
                .get("model")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                model = Some(m.to_string());
            } else if let Some(Value::Array(reqs)) = obj.get("requests") {
                for item in reqs {
                    if let Some(m) = item
                        .get("model")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        model = Some(m.to_string());
                        break;
                    }
                }
            }

            if let Some(state_val) = obj.get("state") {
                chars_len = chars_len.saturating_add(match state_val {
                    Value::String(s) => s.len(),
                    other => other.to_string().len(),
                });
            }
            if let Some(states_val) = obj.get("states") {
                chars_len = chars_len.saturating_add(match states_val {
                    Value::String(s) => s.len(),
                    other => other.to_string().len(),
                });
            }
            if let Some(reqs_val) = obj.get("requests") {
                chars_len = chars_len.saturating_add(reqs_val.to_string().len());
            }
        }
    }

    if model.is_none() {
        model = extract_model_from_query(query);
    }

    let est_tokens = if chars_len > 0 {
        Some(((chars_len / 4) as i64).max(1))
    } else {
        None
    };

    (model, est_tokens)
}

pub fn extract_usage_from_usage_obj(usage_val: &Value) -> UsageInfo {
    let Some(u) = usage_val.as_object() else {
        return UsageInfo::default();
    };
    let prompt_tokens = u
        .get("prompt_tokens")
        .or_else(|| u.get("input_tokens"))
        .and_then(|v| v.as_i64());
    let completion_tokens = u
        .get("completion_tokens")
        .or_else(|| u.get("output_tokens"))
        .and_then(|v| v.as_i64());
    let reasoning_tokens = u
        .get("completion_tokens_details")
        .and_then(|d| d.as_object())
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(|v| v.as_i64())
        .or_else(|| {
            u.get("output_tokens_details")
                .and_then(|d| d.as_object())
                .and_then(|d| d.get("reasoning_tokens"))
                .and_then(|v| v.as_i64())
        })
        .or_else(|| u.get("reasoning_tokens").and_then(|v| v.as_i64()));

    UsageInfo {
        prompt_tokens,
        completion_tokens,
        reasoning_tokens,
    }
}

pub fn extract_usage_from_value(val: &Value) -> UsageInfo {
    if let Some(u) = val.get("usage") {
        return extract_usage_from_usage_obj(u);
    }
    let items: Option<&Vec<Value>> = match val {
        Value::Array(arr) => Some(arr),
        Value::Object(obj) => obj
            .get("results")
            .or_else(|| obj.get("responses"))
            .and_then(|v| v.as_array()),
        _ => None,
    };
    let Some(arr) = items else {
        return UsageInfo::default();
    };
    let mut prompt_sum: i64 = 0;
    let mut completion_sum: i64 = 0;
    let mut reasoning_sum: i64 = 0;
    let mut has_prompt = false;
    let mut has_completion = false;
    let mut has_reasoning = false;
    for item in arr {
        if let Some(u) = item.get("usage") {
            let info = extract_usage_from_usage_obj(u);
            if let Some(p) = info.prompt_tokens {
                prompt_sum = prompt_sum.saturating_add(p);
                has_prompt = true;
            }
            if let Some(c) = info.completion_tokens {
                completion_sum = completion_sum.saturating_add(c);
                has_completion = true;
            }
            if let Some(r) = info.reasoning_tokens {
                reasoning_sum = reasoning_sum.saturating_add(r);
                has_reasoning = true;
            }
        }
    }
    UsageInfo {
        prompt_tokens: has_prompt.then_some(prompt_sum),
        completion_tokens: has_completion.then_some(completion_sum),
        reasoning_tokens: has_reasoning.then_some(reasoning_sum),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scan_request_meta_fast_matches_extract_and_handles_edge_cases() {
        // 1. Substring "stream_options" inside user message content must NOT set has_stream_options
        let body = br#"{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"explain \"stream_options\": true"}]}  "#;
        let scan = scan_request_meta_fast(body);
        assert!(scan.is_json_object);
        assert!(!scan.has_stream_options_key);
        assert!(!scan.meta.has_stream_options);
        assert!(scan.meta.is_stream);
        assert_eq!(scan.meta.model.as_deref(), Some("gpt-4o"));

        let (legacy, _) = extract_request_meta(body);
        assert_eq!(scan.meta.estimated_input_tokens, legacy.estimated_input_tokens);

        let spliced = inject_stream_options_fast(body).expect("splice succeeds");
        let parsed: Value = serde_json::from_slice(&spliced).expect("valid spliced json");
        assert_eq!(parsed["stream_options"]["include_usage"], true);

        // 2. Explicit stream_options: null
        let null_so = br#"{"model":"m1","stream":true,"stream_options":null}"#;
        let s_null = scan_request_meta_fast(null_so);
        assert!(s_null.is_json_object);
        assert!(s_null.has_stream_options_key);
        assert!(!s_null.meta.has_stream_options);

        // 3. Explicit stream_options: {}
        let empty_so = br#"{"model":"m1","stream":true,"stream_options":{ }}"#;
        let s_empty = scan_request_meta_fast(empty_so);
        assert!(s_empty.is_json_object);
        assert!(s_empty.has_stream_options_key);
        assert!(!s_empty.meta.has_stream_options);

        // 4. Multimodal content array + escaped unicode
        let mm = br#"{"model":"m2","messages":[{"role":"user","content":[{"type":"text","text":"hello\u0020world"}]}]}"#;
        let s_mm = scan_request_meta_fast(mm);
        let (l_mm, _) = extract_request_meta(mm);
        assert_eq!(s_mm.meta.estimated_input_tokens, l_mm.estimated_input_tokens);

        // 5. Invalid / non-object JSON
        let bad = br#"[1, 2, 3]"#;
        let s_bad = scan_request_meta_fast(bad);
        assert!(!s_bad.is_json_object);
        assert!(inject_stream_options_fast(bad).is_none());
        assert!(!scan_request_meta_fast(b"{invalid").is_json_object);
    }

    #[test]
    fn test_decision_model_extraction_and_usage() {
        let nested = br#"{"requests":[{"model":"vllm-sr-d3-flash","state":"hello world"},{"model":"vllm-sr-d3-flash","state":"bye"}]}"#;
        let (m, tok) = extract_decision_model_and_tokens(nested, None);
        assert_eq!(m.as_deref(), Some("vllm-sr-d3-flash"));
        assert!(tok.unwrap_or(0) > 0);

        let states_only = br#"{"states":["alpha beta","gamma delta"]}"#;
        let (m2, tok2) = extract_decision_model_and_tokens(states_only, None);
        assert_eq!(m2, None);
        assert!(tok2.unwrap_or(0) > 0);

        let (m3, _) = extract_decision_model_and_tokens(b"", Some("foo=1&model=vllm-sr%2Fd3-flash"));
        assert_eq!(m3.as_deref(), Some("vllm-sr/d3-flash"));

        let usage_single: Value = serde_json::from_str(r#"{"usage":{"input_tokens":120,"output_tokens":5}}"#).unwrap();
        let u1 = extract_usage_from_value(&usage_single);
        assert_eq!(u1.prompt_tokens, Some(120));
        assert_eq!(u1.completion_tokens, Some(5));

        let usage_batch: Value = serde_json::from_str(
            r#"[{"usage":{"input_tokens":10,"output_tokens":2}},{"usage":{"input_tokens":20,"output_tokens":3}}]"#,
        )
        .unwrap();
        let u2 = extract_usage_from_value(&usage_batch);
        assert_eq!(u2.prompt_tokens, Some(30));
        assert_eq!(u2.completion_tokens, Some(5));
    }
}
