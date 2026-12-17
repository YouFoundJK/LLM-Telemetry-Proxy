# Architecture & Design

The LLM Telemetry Proxy and Dashboard suite is designed around the principles of **passive interception**, **zero-latency overhead**, and **self-contained durability**.

---

## 🏛 System Architecture

The architecture decouples the high-throughput inference proxy path from the analytical reporting and dashboard server.

```mermaid
flowchart TB
    subgraph Client Layer
        SDK[OpenAI SDK / Client App]
        CLI[Terminal Query CLI]
    end

    subgraph Proxy Gateway [Port 9090]
        Handler[AIOHTTP Proxy Handler]
        Sem[Concurrency Semaphore: 4 slots]
        Budget[Rolling Token Budget: 480M cap]
        Masker[Header Sanitizer]
        SSE_Engine[Raw Payload SSE Broadcaster]
    end

    subgraph Upstream Provider
        API[Upstream Inference API]
        StatusAPI[Node Load Status API]
    end

    subgraph Storage Layer [SQLite / JSON]
        DB[(llm_telemetry.db)]
        Mapping[model_mapping.json]
        Costs[model_costs.json]
        BudgetJSON[token_budget.json]
        LoggerJSONL[logger/payloads.jsonl]
    end

    subgraph Dashboard Server [Port 9118]
        DashApp[AIOHTTP Dashboard Server]
        API_Engine[Query Aggregation Engine]
        CostEngine[Dynamic Cost Calculator]
        ProcManager[Process Lifecycle Supervisor]
    end

    SDK -->|HTTP / SSE| Handler
    Handler --> Sem
    Sem -->|Forward Request| API
    StatusAPI -.->|Poll Load| Handler
    API -->|Stream Chunks| Handler
    Handler -->|Stream Back| SDK
    Handler -->|Record| Budget
    Budget -.->|Persist| BudgetJSON
    Handler -->|Asynchronous Insert| DB
    Handler -.->|Optional Stream| SSE_Engine
    SSE_Engine -.->|Raw JSONL| LoggerJSONL

    DashApp -->|Query Aggregation| DB
    DashApp -->|Read Mapping| Mapping
    DashApp -->|Read Costs| Costs
    DashApp -->|Process Control| ProcManager
    ProcManager -->|Signals / Health| Handler
    CLI -->|Read| DB
```

---

## 💾 Database Schema

The proxy maintains two primary SQLite tables in `data/llm_telemetry.db`:

### `api_calls` Table
Stores completed inference requests and metric breakdowns:

| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | `INTEGER PRIMARY KEY` | Auto-incrementing identifier. |
| `timestamp` | `TEXT` | UTC ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SS.mmmmmm+00:00`). |
| `model` | `TEXT` | Canonicalized model name (resolved via `data/model_mapping.json`). |
| `endpoint` | `TEXT` | Invoked path (e.g., `/v1/chat/completions`, `/v1/embeddings`). |
| `input_tokens` | `INTEGER` | Prompt / input token count. |
| `output_tokens` | `INTEGER` | Generated completion token count. |
| `ttfb_ms` | `REAL` | Time-To-First-Byte in milliseconds (from request dispatch to first byte). |
| `total_ms` | `REAL` | Total Round-Trip Time in milliseconds from request start to EOF. |
| `tokens_per_s` | `REAL` | Calculated generation throughput: `output_tokens / (total_ms / 1000)`. |
| `server_running` | `REAL` | Upstream active concurrent request load at time of call. |
| `server_tok_s` | `REAL` | Upstream server-wide token generation rate at time of call. |
| `server_model` | `TEXT` | Upstream matched hardware model identifier. |
| `status_code` | `INTEGER` | HTTP response code returned by upstream. |
| `error` | `TEXT` | Error message or failure type (if failed). |
| `call_type` | `TEXT` | Classified type: `chat`, `embedding`, `rerank`, `props`, `other`. |
| `calls_count` | `INTEGER` | Multiplier used for historical 30-day rolled-up aggregation (default `1`). |
| `route_name` | `TEXT` | Matched route name from `data/model_routes.json`. |
| `upstream_url` | `TEXT` | Target upstream URL used for the request. |
| `retries_attempted` | `INTEGER` | Number of transient/429 retries attempted (summed in rollups). |
| `absorbed_429` | `INTEGER` | Number of upstream 429 responses absorbed by proxy retries (summed in rollups). |

### `proxy_calls` Table
Tracks every single request hitting the gateway—including early timeouts, connection rejections, non-inference calls, and token budget blocks:

| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | `INTEGER PRIMARY KEY` | Auto-incrementing identifier. |
| `timestamp` | `TEXT` | UTC ISO-8601 timestamp. |
| `endpoint` | `TEXT` | Target path. |
| `method` | `TEXT` | HTTP Verb (`GET`, `POST`, `OPTIONS`). |
| `call_type` | `TEXT` | Call classification. |
| `model` | `TEXT` | Model name if provided (`NULL` for model-less endpoints). |
| `status_code` | `INTEGER` | HTTP status code. |
| `error` | `TEXT` | Error reason if failed. |
| `logged` | `INTEGER` | `1` if also logged to `api_calls`, `0` if skipped/failed before logging. |
| `ttfb_ms` | `REAL` | Time to first byte. |
| `total_ms` | `REAL` | Total RTT. |
| `calls_count` | `INTEGER` | Aggregation multiplier for compressed buckets. |
| `route_name` | `TEXT` | Matched route name from `data/model_routes.json`. |
| `upstream_url` | `TEXT` | Target upstream URL used for the request. |
| `retries_attempted` | `INTEGER` | Number of transient/429 retries attempted (summed in rollups). |
| `absorbed_429` | `INTEGER` | Number of upstream 429 responses absorbed by proxy retries (summed in rollups). |

---

## 🗜 Historical Compaction Strategy (`db_compress.py`)

To prevent database bloat over months of continuous production logging:

1. **30-Day Retention + 30-Day Rollups**: The most recent 30 days remain untouched as raw per-call rows. Records older than 30 days are grouped into fixed 30-day buckets aligned to `2026-01-01T00:00:00Z` (with incremental dirty-bucket skipping so already-compacted buckets are not rewritten).
2. **Lossless Dimension Preservation**: Aggregations maintain exact grouping across:
   - `model` (canonicalized)
   - `endpoint`
   - `call_type`
   - `status_code`
   - `error` (idempotently normalized to collapse per-request IDs/timestamps)
   - `route_name` (and preserves `upstream_url`, `server_model`, `retries_attempted`, `absorbed_429`)
3. **Multiplied Metric Mathematics**:
   - `input_tokens`, `output_tokens`, `retries_attempted`, and `absorbed_429` are summed.
   - `ttfb_ms`, `total_ms`, `tokens_per_s`, `server_running`, and `server_tok_s` are weighted by `calls_count`.
   - `calls_count` is incremented to represent the aggregated batch size.
4. **WAL-Safe Online Backup & Vacuum**: The compressor acquires an exclusive lock, creates a verified WAL-safe online `.db.bak` via `sqlite3.Connection.backup()`, swaps dirty buckets inside an invariant-checked `BEGIN IMMEDIATE` transaction, and reclaims space with `VACUUM` + `PRAGMA wal_checkpoint(TRUNCATE)`.
5. **Snapshot-Consistent Sync & Shared Cost Engine**: `GET /api/query/bulk` reads rows and `_telemetry_meta` (`db_fingerprint`) inside a single `BEGIN DEFERRED` WAL snapshot so browser IndexedDB caches invalidate cleanly on compaction, while `dashboard/static/js/costs.js` computes date-tiered USD costs directly from row token totals (`input_tokens`, `output_tokens`).

---

## ⚡ High-Performance Execution & Storage Pipeline

For perpetual 24/7 server deployments, the architecture integrates a dedicated multi-layer acceleration engine:

```mermaid
flowchart LR
    subgraph ExecutionLayer [Execution Runtime]
        Bin[Pre-Compiled Native Binary - Nuitka ELF]
        Py[Accelerated Python Engine]
    end

    subgraph CoreAccelerators [Core Accelerators]
        UV[uvloop - C / libuv Event Loop]
        ORJ[orjson - Rust SIMD Serialization]
        JEM[jemalloc - Anti-Fragmentation Allocator]
        GCF[gc.freeze - Permanent Generation Lock]
    end

    subgraph StorageEngine [Tuned Storage Layer]
        WAL[SQLite WAL Mode - Concurrent Readers/Writers]
        MemCache[PRAGMA cache_size = -32000 - 32MB RAM Cache]
        FastSync[PRAGMA synchronous = NORMAL - 90% Fewer fsyncs]
    end

    Bin --> UV
    Py --> UV
    UV --> ORJ
    ORJ --> GCF
    Bin --> JEM
    Py --> JEM
    GCF --> WAL
    WAL --> MemCache
    MemCache --> FastSync
```

1. **Native Pre-Compilation** _(experimental)_: Optional Nuitka compilation available, but benchmarking shows the Python script with `uvloop` + `orjson` achieves equivalent performance with lower memory usage since the proxy is I/O-bound.
2. **C-Based Async Event Loop (`uvloop`)**: Replaces standard Python asyncio with `libuv`, yielding 2x–3x higher request throughput.
3. **Rust SIMD Serialization (`fast_json` / `orjson`)**: Bypasses UTF-8 string allocations by parsing directly from incoming raw network bytes.
4. **Anti-Fragmentation Memory Management (`jemalloc`)**: Preloaded via `LD_PRELOAD` to prevent Linux `glibc malloc` heap fragmentation during months of continuous streaming allocations.
5. **Permanent GC Freezing (`gc.freeze()`)**: Moves all static routes, regexes, and pricing mappings into Python's permanent generation post-boot, stopping cyclic GC sweeps from scanning immutable memory.
6. **Concurrent SQLite WAL Engine**: Keeps disk I/O off the critical path using write-ahead logging, memory-mapped I/O, and in-memory temporary storage.

