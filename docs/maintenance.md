# Maintenance & Operations

This document covers operational best practices for maintaining the LLM Telemetry Proxy and Dashboard in production.

---

## 🗄 Database Compaction (`db_compress.py`)

As millions of LLM requests are processed, the SQLite database grows. The built-in database compressor keeps the most recent 30 days of data untouched as raw per-call rows, and aggregates historical calls older than 30 days into 30-day summary buckets.

### Manual CLI Execution

```bash
# 1. Read-only preview without modifying data
python dashboard/db_compress.py --dry-run

# 2. Execute 30-day rollup database compression (auto-cleans .db.bak on success)
python dashboard/db_compress.py

# 3. Execute and keep the verified pre-compression backup (.db.bak) on disk
python dashboard/db_compress.py --keep-backup

# 4. Additional optional flags
python dashboard/db_compress.py --db data/llm_telemetry.db --keep-days 30 --bucket-days 30 --skip-disk-check --skip-vacuum
```

### Triggering via Dashboard Control Panel & API

Click **Run Database Compression (`db_compress.py`)** in the Dashboard **Control Panel -> Database Maintenance** card, or call the HTTP endpoint:

```bash
# Preview dry-run via API
curl -X POST "http://localhost:9118/api/db/compress?dry_run=1"

# Execute compression via API (creates, verifies, and retains data/llm_telemetry.db.bak by default)
curl -X POST http://localhost:9118/api/db/compress
```

Before modifying any rows, `db_compress.py`:
1. Acquires an exclusive file lock (`<db>.compress.lock`) and checks free disk space.
2. Creates a WAL-safe online backup (`data/llm_telemetry.db.bak`) via `sqlite3.Connection.backup()` and verifies it with `PRAGMA quick_check`.
3. Automatically repairs any secondary index desync via `REINDEX` if needed.
4. Swaps dirty 30-day buckets inside an invariant-checked `BEGIN IMMEDIATE` transaction and reclaims space with `VACUUM` + `PRAGMA wal_checkpoint(TRUNCATE)`.

When triggered from the Dashboard Control Panel (or CLI with `--keep-backup`), `data/llm_telemetry.db.bak` is retained on disk and displayed in the Database Maintenance card. Subsequent no-op clicks (`0` dirty rows) return early without overwriting the saved `.db.bak`.

### Restoring from Backup (`llm_telemetry.db.bak`)

```bash
./start.sh stop
rm -f data/llm_telemetry.db-wal data/llm_telemetry.db-shm
cp data/llm_telemetry.db.bak data/llm_telemetry.db
./start.sh start
```

### Automation via Cron

To automate database compaction every Sunday at 3:00 AM:

```bash
0 3 * * 0 /path/to/llm-proxy/.venv/bin/python /path/to/llm-proxy/dashboard/db_compress.py >> /path/to/llm-proxy/data/db_compress.log 2>&1
```

---

## 💲 Model Cost Synchronization (`update_model_costs.py`)

Pricing for LLM models frequently drops across competitive providers. To keep cost metrics accurate over time without manual JSON editing:

```bash
python dashboard/update_model_costs.py
```

- Fetches latest pricing from [LiteLLM Pricing Dataset](https://raw.githubusercontent.com/BerriAI/litellm/main/model_prices_and_context_window.json).
- Checks if the new price differs from the current active tier.
- If changed, creates a new entry with the current `effective_date` while preserving past historical tiers.
- Does **not** overwrite past dates, ensuring past telemetry calculations remain accurate.

---

## 🧹 Log Rotation & Maintenance

Runtime logs and process metadata are stored in `data/`:

| Path | Purpose |
| :--- | :--- |
| `data/proxy.log` | Standard output and error logs from the proxy gateway. |
| `data/dashboard.log` | Standard output and error logs from the dashboard server. |
| `logger/payloads.jsonl` | Raw request/response payloads (when raw logging is active). |
| `data/.proxy.pid` | Process ID of the active proxy process. |
| `data/.dashboard.pid` | Process ID of the active dashboard process. |

### Clearing Logs

To clear logs safely without stopping running processes:

```bash
# Clear proxy logs
curl -X POST http://localhost:9118/api/proxy/clear-logs

# Clear raw inspector payloads
curl -X POST http://localhost:9118/api/raw-log/clear
```

---

## 🔄 Service Lifecycle Management

Use `start.sh` for reliable service control:

```bash
# Graceful restart (rebuilds Rust if sources changed)
./start.sh restart

# Stop all running project processes
./start.sh stop
```

---

## ⚡ 24/7 High-Performance Server Deployment (`systemd` + Native Rust)

### 1. Server Prerequisites (Debian/Ubuntu)

```bash
sudo apt-get update && sudo apt-get install -y build-essential
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
```

### 2. Install Dashboard Dependencies (Optional, for on-demand Web UI & `db_compress.py`)

```bash
pip install -r requirements.txt
```

### 3. Build Native Rust Binary

```bash
./start.sh build
# Optional: include 10-minute RAM & allocator telemetry logging (--features mem-prof):
./start.sh build --mem-prof
# Custom interval override at runtime (seconds, 0 disables):
#   target/release/llm-proxy --mem-log-secs 600
```

### 4. Start & Supervise (`./start.sh` or `systemd`)

```bash
./start.sh start

# Or install the systemd service:
sudo cp deploy/llm-proxy-rust.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now llm-proxy-rust
```

### 5. Statistical Soak Benchmarking (`bench-harness`)

```bash
# Run a 30-minute soak test (1800s measurement + 120s warmup)
cargo run --release -p bench-harness -- soak --duration 1800 --warmup 120 --concurrency 12 --output-dir target/bench_results
```

### 6. Automated Test Suite & Linting

```bash
# Run full Rust workspace + Dashboard/DB compaction test suites
./start.sh test

# Or run each check directly:
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --release
python -m unittest discover -s tests -p "test_*.py"
```



