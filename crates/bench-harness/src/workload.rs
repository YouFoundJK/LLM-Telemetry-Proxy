use futures_util::StreamExt;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadConfig {
    pub duration_secs: u64,
    pub warmup_secs: u64,
    pub concurrency: usize,
    pub seed: u64,
    pub proxy_base_url: String,
}

#[derive(Debug, Clone, Default)]
pub struct WorkloadMetrics {
    pub total_requests: u64,
    pub completed_ok: u64,
    pub failed_requests: u64,
    pub chat_requests: u64,
    pub stream_requests: u64,
    pub non_stream_requests: u64,
    pub model_list_requests: u64,
    pub status_counts: BTreeMap<u16, u64>,
    pub ttfb_ms: Vec<f64>,
    pub ttfb_overhead_ms: Vec<f64>,
    pub total_rtt_ms: Vec<f64>,
}

impl WorkloadMetrics {
    fn record(
        &mut self,
        is_chat: bool,
        is_stream: bool,
        status: Option<u16>,
        ttfb_ms: f64,
        overhead_ms: Option<f64>,
        total_rtt_ms: f64,
    ) {
        self.total_requests += 1;
        if is_chat {
            self.chat_requests += 1;
            if is_stream {
                self.stream_requests += 1;
            } else {
                self.non_stream_requests += 1;
            }
        } else {
            self.model_list_requests += 1;
        }

        if let Some(code) = status {
            *self.status_counts.entry(code).or_insert(0) += 1;
            if (200..300).contains(&code) {
                self.completed_ok += 1;
            } else {
                self.failed_requests += 1;
            }
        } else {
            self.failed_requests += 1;
        }

        if is_chat {
            self.ttfb_ms.push(ttfb_ms);
            if let Some(oh) = overhead_ms {
                self.ttfb_overhead_ms.push(oh.max(0.0));
            }
        }
        self.total_rtt_ms.push(total_rtt_ms);
    }
}

#[derive(Debug, Clone, Default)]
pub struct WorkloadResult {
    pub warmup_requests: u64,
    pub warmup_ok: u64,
    pub measurement: WorkloadMetrics,
    pub total_elapsed_secs: f64,
}

pub async fn run_workload(cfg: &WorkloadConfig) -> Result<WorkloadResult, String> {
    let client = Client::builder()
        .pool_max_idle_per_host(cfg.concurrency.saturating_mul(2).max(16))
        .timeout(Duration::from_secs(120))
        .build()
        .map_err(|e| format!("Failed building reqwest client: {e}"))?;

    let base = cfg.proxy_base_url.trim_end_matches('/').to_string();
    let start = Instant::now();
    let warmup_end = start + Duration::from_secs(cfg.warmup_secs);
    let total_end = warmup_end + Duration::from_secs(cfg.duration_secs);

    let shared = Arc::new(Mutex::new(WorkloadResult::default()));
    let mut handles = Vec::with_capacity(cfg.concurrency + 1);

    for worker_id in 0..cfg.concurrency.max(1) {
        let client = client.clone();
        let base = base.clone();
        let shared = Arc::clone(&shared);
        let worker_seed = cfg
            .seed
            .wrapping_add((worker_id as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));

        handles.push(tokio::spawn(async move {
            let mut rng = ChaCha8Rng::seed_from_u64(worker_seed);
            let mut req_idx: u64 = 0;
            while Instant::now() < total_end {
                req_idx += 1;
                let in_warmup = Instant::now() < warmup_end;
                let roll: f64 = rng.gen();
                let (is_chat, is_stream, status, ttfb_ms, overhead_ms, rtt_ms) = if roll < 0.65 {
                    execute_chat(&client, &base, true, &mut rng, worker_id, req_idx).await
                } else if roll < 0.90 {
                    execute_chat(&client, &base, false, &mut rng, worker_id, req_idx).await
                } else {
                    execute_models(&client, &base).await
                };

                let mut guard = shared.lock().await;
                if in_warmup {
                    guard.warmup_requests += 1;
                    if status.map(|c| (200..300).contains(&c)).unwrap_or(false) {
                        guard.warmup_ok += 1;
                    }
                } else {
                    guard.measurement.record(
                        is_chat,
                        is_stream,
                        status,
                        ttfb_ms,
                        overhead_ms,
                        rtt_ms,
                    );
                }
            }
        }));
    }

    // Periodic burst generator to stress FIFO queuing and slot cooldown above max_concurrent
    {
        let client = client.clone();
        let base = base.clone();
        let shared = Arc::clone(&shared);
        let burst_seed = cfg.seed ^ 0xA5A5_5A5A_1234_5678;
        let burst_size = cfg.concurrency.max(8) + 4;

        handles.push(tokio::spawn(async move {
            let mut burst_id: u64 = 0;
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                if Instant::now() >= total_end {
                    break;
                }
                burst_id += 1;
                let mut futs = Vec::with_capacity(burst_size);
                for j in 0..burst_size {
                    let c = client.clone();
                    let b = base.clone();
                    let s = Arc::clone(&shared);
                    let seed = burst_seed
                        .wrapping_add(burst_id.wrapping_mul(1000))
                        .wrapping_add(j as u64);
                    futs.push(tokio::spawn(async move {
                        let mut rng = ChaCha8Rng::seed_from_u64(seed);
                        let in_warmup = Instant::now() < warmup_end;
                        let (is_chat, is_stream, status, ttfb_ms, overhead_ms, rtt_ms) =
                            execute_chat(&c, &b, true, &mut rng, j, burst_id).await;
                        let mut guard = s.lock().await;
                        if in_warmup {
                            guard.warmup_requests += 1;
                            if status.map(|code| (200..300).contains(&code)).unwrap_or(false) {
                                guard.warmup_ok += 1;
                            }
                        } else {
                            guard.measurement.record(
                                is_chat,
                                is_stream,
                                status,
                                ttfb_ms,
                                overhead_ms,
                                rtt_ms,
                            );
                        }
                    }));
                }
                for f in futs {
                    let _ = f.await;
                }
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    let mut out = shared.lock().await.clone();
    out.total_elapsed_secs = start.elapsed().as_secs_f64();
    Ok(out)
}

async fn execute_chat(
    client: &Client,
    base_url: &str,
    stream: bool,
    rng: &mut ChaCha8Rng,
    worker_id: usize,
    req_idx: u64,
) -> (bool, bool, Option<u16>, f64, Option<f64>, f64) {
    let url = format!("{base_url}/v1/chat/completions");
    let model = if rng.gen_bool(0.5) {
        "mock-model"
    } else {
        "mock-reasoning"
    };
    let prompt_words = rng.gen_range(8..32);
    let prompt_text = format!(
        "Worker {worker_id} request {req_idx}: {}",
        "bench ".repeat(prompt_words)
    );
    let payload = json!({
        "model": model,
        "stream": stream,
        "messages": [
            { "role": "user", "content": prompt_text }
        ]
    });

    let t0 = Instant::now();
    let resp = match client.post(&url).json(&payload).send().await {
        Ok(r) => r,
        Err(_) => {
            let rtt = t0.elapsed().as_secs_f64() * 1000.0;
            return (true, stream, None, rtt, None, rtt);
        }
    };

    let status = resp.status().as_u16();
    let mock_prefill_ms = resp
        .headers()
        .get("x-mock-prefill-ms")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<f64>().ok());

    let mut ttfb_ms: Option<f64> = None;
    let mut byte_stream = resp.bytes_stream();
    while let Some(chunk) = byte_stream.next().await {
        if ttfb_ms.is_none() {
            ttfb_ms = Some(t0.elapsed().as_secs_f64() * 1000.0);
        }
        if chunk.is_err() {
            break;
        }
    }

    let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let first_byte_ms = ttfb_ms.unwrap_or(rtt_ms);
    let overhead_ms = mock_prefill_ms.map(|p| (first_byte_ms - p).max(0.0));

    (true, stream, Some(status), first_byte_ms, overhead_ms, rtt_ms)
}

async fn execute_models(
    client: &Client,
    base_url: &str,
) -> (bool, bool, Option<u16>, f64, Option<f64>, f64) {
    let url = format!("{base_url}/v1/models");
    let t0 = Instant::now();
    let resp = match client.get(&url).send().await {
        Ok(r) => r,
        Err(_) => {
            let rtt = t0.elapsed().as_secs_f64() * 1000.0;
            return (false, false, None, rtt, None, rtt);
        }
    };
    let status = resp.status().as_u16();
    let _ = resp.bytes().await;
    let rtt = t0.elapsed().as_secs_f64() * 1000.0;
    (false, false, Some(status), rtt, None, rtt)
}
