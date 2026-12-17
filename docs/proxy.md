# Proxy Gateway

The **LLM Telemetry Proxy** is an asynchronous reverse proxy built with Python `aiohttp`. It forwards requests transparently while calculating metrics, managing concurrency, and enforcing safety policies.

---

## ⚙ Core Capabilities

### 1. Adaptive Rate Limiting & Concurrency Control

Many upstream LLM providers (or private clusters) enforce strict concurrent request limits per API key or tenant (e.g., maximum 4 parallel requests). When client code fires parallel async queries, this often results in `429 Too Many Requests` errors or connection teardown race conditions.

The proxy utilizes an asynchronous FIFO concurrency manager with slot cooldown gating and transparent 429 auto-retries:

- **Strict Max Concurrency**: Gated per route by `UpstreamConcurrencyLimiter` (`max_concurrent` in `data/model_routes.json`). `--max-concurrent` / `MAX_CONCURRENT` only override the default route when explicitly set.
- **Slot Cooldown Gap (50ms)**: When active concurrency is maxed out and queued requests are waiting, a small cooldown gap (`slot_cooldown_ms` per route; `--slot-cooldown-ms` / `CONCURRENCY_SLOT_COOLDOWN_MS` override the default route when explicitly set) is strictly enforced when releasing a slot before admitting the next queued request. This ensures upstream TCP sockets, reverse proxy gateways, and vLLM/engine sequence teardown complete cleanly before the next request arrives.
- **Per-route Retry Policy**: Every route (the default included) uses its own `retry_policy`. `--retry-429-max N` / `RETRY_429_MAX` only override the default route's `max_retries` when explicitly set.

---

### 1b. Routing, Equal-Priority Pools & Per-Route Request Rewrites

**Routing.** Every route, including the default one, is an ordinary route with a `pattern`, optional `exclude_pattern` and a `priority`. For each request the proxy collects all enabled routes that match the model, then:

- **Higher priority first.** Lower priorities only receive spillover (full / cooling down / failed).
- **Equal priority = equal pool.** Routes that share a priority split traffic equally (least relative load, round-robin on ties). E.g. the default e-INFRA route at priority `0` and an MFF LiteLLM route with pattern `.*` at priority `0` share traffic 50/50.
- The default route with pattern `.*` is a valid failover candidate for every model. Use its `exclude_pattern` to keep it away from models it doesn't host.
- A route that answers *"model not found / invalid model name"* is skipped for that request **without** a circuit-breaker penalty. If no other route can serve the model, the earlier real error is returned instead of the "not found" one.
- Model-less calls (`/v1/models`, `/props`) go to the first available catch-all (`.*`) route, in priority order (deterministic, not balanced).

**Request rewrites.** Each route may carry `request_rewrites` (editable in the dashboard's route editor). Rules modify the outgoing JSON for *that route only*; routes without rules forward the original bytes untouched (zero cost).

```json
"request_rewrites": [
  {"id": "rw_1", "param": "reasoning_effort", "action": "allow", "models": "^glm-5\\.3-flash$", "source": "auto",
   "learned_at": "2026-12-17T13:40:00+00:00", "evidence": "openai does not support parameters: ['reasoning_effort']...", "hits": 42},
  {"id": "rw_2", "param": "reasoning_effort", "action": "map_values", "values": {"minimal": "low"}},
  {"id": "rw_3", "param": "max_tokens", "action": "rename", "to": "max_completion_tokens"},
  {"id": "rw_4", "param": "chat_template_kwargs.enable_thinking", "action": "set", "value": true},
  {"id": "rw_5", "param": "logprobs", "action": "drop"}
]
```

| Action | Effect |
|---|---|
| `allow` | Adds the param to `allowed_openai_params` so a LiteLLM gateway forwards it instead of rejecting it |
| `map_values` | Swaps values via a lookup table |
| `rename` | Moves the value to another key (dotted paths allowed) |
| `set` | Forces a JSON value |
| `drop` | Removes the param |

**Self-healing.** When a route answers 4xx with a recognised parameter error, the proxy repairs the request and retries the same route (max 3 repairs, separate from `max_retries`, no circuit-breaker penalty):

1. LiteLLM `does not support parameters: [...]` → `allow`, then `drop` if that's not enough (only optional params such as `reasoning_effort`, `temperature`, `top_p`, `logprobs`… are ever dropped; `messages`, `tools`, `response_format` never are).
2. vLLM/OpenAI *unsupported value* (e.g. `reasoning effort minimal`, supported `low/medium/xhigh`) → `map_values` to the nearest supported value.
3. OpenAI *renamed parameter* (`use 'max_completion_tokens' instead`) → `rename`.
4. Unknown/extra fields (`extra_forbidden`, `Unrecognized request argument`) → `drop` (optional params only).

If the repaired request succeeds, the fix is saved onto that route in `model_routes.json` as an `AUTO` rule (scoped to the failing model) and applied up-front from then on. If no fix works, the request moves to the next candidate route. Everything is logged (`[REWRITE APPLIED]`, `[REPAIR ATTEMPT]`, `[REWRITE LEARNED]`, `[REPAIR FAILED]`, `[ROUTE INCOMPATIBLE]`) and responses carry `X-Proxy-Rewrites`. To remove a learned fix, delete or disable it in the route editor (or in the JSON).

**API keys live in `.env`.** `model_routes.json` never contains secrets: each route stores only `api_key_env` (e.g. `LLM_PROXY_KEY_ROUTE_S8FXQII`), and the value lives in the git-ignored `.env` at the repo root (override with `LLM_PROXY_ENV_FILE`). Keys entered in the dashboard are written there automatically; plaintext keys found in an old JSON are migrated on load. You can also point `api_key_env` at any variable you manage yourself. The `.env` file takes precedence over the process environment. Route APIs only return masked keys.

---

### 1c. Universal Proxy Access Key (Client Authentication)

You can protect the proxy with a single universal access key so clients authenticate to the proxy and the proxy swaps in the chosen route's upstream API key before forwarding.

- **Configuration**: Set `LLM_PROXY_ACCESS_KEYS` (or `LLM_PROXY_API_KEY`) in `.env` (or manage it from the **Proxy Access Key** card in the Dashboard Control Panel via `Generate`, `Save`, `Clear`, `Copy`, backed by `GET/POST /api/proxy/auth`). Comma-separated keys with optional `label:` prefixes are supported (e.g. `laptop:sk-proxy-...,ci:sk-proxy-...`), minimum 16 characters. Changes to `.env` hot-reload automatically without restarting the proxy. When unset/empty, the proxy runs in open mode.
- **Standard SDK mode**: Configure clients with `OPENAI_API_KEY=<proxy-key>` (`Authorization: Bearer <proxy-key>`, `x-api-key`, or `api-key`). The proxy verifies the credential in constant time, strips all matching proxy credentials so they **never** leak upstream, and injects the selected route's `.env` API key.
- **BYO-key mode**: Send `X-Proxy-Key: <proxy-key>` alongside your own `Authorization: Bearer <upstream-key>`. `X-Proxy-Key` authenticates to the proxy and is stripped; keyless routes receive your `Authorization` header while keyed routes replace it with their stored `.env` key.

---

### 2. Rolling 24-Hour Token Budget Supervisor

The proxy provides hard token consumption caps to prevent runaway agent loops from exhausting monthly quotas or incurring unexpected bills.

- **Default Cap**: 480,000,000 tokens / 24 hours (configurable via `DAILY_TOKEN_LIMIT`).
- **Rolling Window**: Token usage is calculated across a continuous 86,400-second window.
- **Persistent State Across Restarts**: 
  - Restores active usage from `data/llm_telemetry.db` and fallback snapshots in `data/token_budget.json`.
- **Response Headers**:
  ```http
  X-Token-Budget-Used: 12450000
  X-Token-Budget-Remaining: 467550000
  X-Token-Budget-Percentage: 2.59
  X-Token-Budget-Limit: 480000000
  ```
- **Rejection Behavior**: If the cap is reached, requests are safely rejected with HTTP 429 and a descriptive JSON payload:
  ```json
  {
    "error": {
      "type": "token_budget_exceeded",
      "message": "🚫 DAILY TOKEN BUDGET EXCEEDED\nUsed: 480,120,000 tokens (100.0% of daily limit)..."
    }
  }
  ```

---

### 3. Canonical Model Name Resolution

To avoid fragmentation in dashboards where clients pass aliases (e.g. `glm`, `glm-5`, or `coder` instead of canonical names), the proxy utilizes `data/model_mapping.json` to canonicalize names in RAM before persisting to disk.

```json
{
  "glm-5.2": ["glm", "glm-5", "glm-5.2"],
  "deepseek-v4-flash": ["deepseek", "deepseek-v4-flash"],
  "qwen3.5-122b": ["coder", "agentic", "qwen3.5-122b"]
}
```

---

### 4. Real-Time Raw Payload Logging & Privacy Sanitizer

When debugging prompts, formatting errors, tool calling schemas, or model reasoning tokens, developers can enable **Raw Payload Logging** via the dashboard or REST API:

```bash
curl -X POST http://localhost:9090/v1/raw-log/toggle -H "Content-Type: application/json" -d '{"enabled": true}'
```

#### Privacy-Preserving Header Masking
To prevent accidental credential leaks into logs, `make_raw_payload_record` automatically sanitizes authorization headers:
- `Authorization: Bearer sk-proj-...` &rarr; `Bearer sk-p...cdef`
- `api-key`, `x-api-key`, `x-auth-token` &rarr; Masked safely

#### SSE Live Streaming
The proxy offers a Server-Sent Events (SSE) feed at `/v1/raw-log/stream` that transmits structured JSON payloads to the connected Payload Inspector UI with zero polling overhead.

---

### 5. 24/7 Production Engine & Native C-Extension Acceleration

For permanent server deployments with minimal CPU and RAM footprints, the proxy combines native C/Rust runtime accelerators with Nuitka Native C-Extension compilation (`--module`):

#### Production Accelerators & Compilation Modes

| Accelerator | Impact | How |
| :--- | :--- | :--- |
| **Native C-Extensions (`.so`)** | Native C machine code for routing, parsing, streaming, and DB logging | `./start.sh build` (Nuitka `--module`) — compiled to `dist/modules/` |
| **`uvloop`** (C / `libuv`) | 2x–3x async I/O socket throughput | `pip install uvloop` — auto-detected at startup |
| **`orjson`** (Rust SIMD) | 5x–10x faster JSON serialization | `pip install orjson` — auto-detected at startup |
| **`jemalloc`** | Zero Linux `glibc malloc` heap fragmentation | `sudo apt install libjemalloc2` — auto-preloaded by `start.sh` |

#### Measured Production Footprint

| Metric | Python Script | Native C-Modules (`.so`) |
| :--- | :--- | :--- |
| **Execution Path** | Bytecode eval loop | Native compiled C machine code |
| **Idle RAM (RSS)** | ~69 MB | **~35–45 MB** |
| **Peak RAM (under load)** | ~72 MB | **~45–50 MB** |
| **Memory Creep** | < 5 MB/hour | **< 2 MB/hour** |
| **Active OS Threads** | 2 | 2 |
| **Open FDs** | 28 | 28 |

#### Compiling Native C-Extension Modules

```bash
# Compile proxy modules to native .so shared libraries
./start.sh build

# Restart proxy (automatically prioritizes compiled .so modules)
./start.sh proxy restart
```

#### Benchmarking & Profiling Tool (`benchmark_monitor.py`)

A standalone profiler is included in `scripts/benchmark_monitor.py` to sample real-time RSS memory, CPU%, threads, open sockets, and response latencies:

```bash
# Profile current proxy for 30 minutes
python scripts/benchmark_monitor.py record --output baseline.csv --duration 1800

# Compare two benchmark recordings
python scripts/benchmark_monitor.py compare baseline.csv native.csv
```

