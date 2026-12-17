# Rust LLM Telemetry Proxy (`RUST/`)

A ground-up Rust replacement for the 24/7 LLM Telemetry Proxy (`:9090`) with an integrated, zero-idle-RAM on-demand Dashboard Supervisor (`:9118`), a realistic zero-token mock upstream (`mock-upstream`), and a statistical Windows/Linux A/B soak benchmark suite (`bench-harness`).

Everything outside `RUST/` (Python proxy, Python dashboard, `data/`) remains **untouched** and shared seamlessly.

---

## Crate Layout

| Crate | Purpose |
| :--- | :--- |
| `crates/proxy-types` | Shared DRY contracts: routes, retry policy, circuit breaker, rewrites, SQLite telemetry records, date-tiered model mapping, OpenAI token/meta helpers. |
| `crates/llm-proxy` | Production daemon: `:9090` proxy + auth + FIFO concurrency/RPM limiter + canary circuit breaker + deferred SSE sniffer + 4xx self-healing rewriter + batched SQLite WAL writer + `:9118` lazy `dashboard/server.py` supervisor. |
| `crates/mock-upstream` | Zero-token realistic LLM upstream (`:9999`) with simulated prefill delay, paced SSE `reasoning_content` + `content` + `usage` streaming, `/status/api/v1/models`, and deterministic fault injection. |
| `crates/bench-harness` | Head-to-head Python vs. Rust soak auditor (`compare-live`) using Win32 `PrivateUsage`/`GetProcessTimes`/`GetProcessHandleCount` (or Linux `/proc`), OLS memory-leak slope + 95% CI + $p$-value, Mann-Whitney U latency significance, and 1:1 SQLite row integrity checks. |

---

## Oracle Cloud Ubuntu `aarch64` (Neoverse-N1) Setup & Native Build

Building natively on your ARM64 VM enables hardware LSE `atomics` (`tokio`/locks) and ARMv8 crypto (`rustls` AES-GCM) with zero runtime dependencies:

```bash
# 1. One-time toolchain setup (if cargo is not installed)
sudo apt-get update && sudo apt-get install -y build-essential
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"

# 2. Build optimized specifically for Neoverse-N1
cd ~/server/llm_proxy/RUST
RUSTFLAGS="-C target-cpu=native" cargo build --release -p llm-proxy

# 3. Interactive Control Center (auto-builds & enforces mutual exclusion)
cd ~/server/llm_proxy
./start.sh

# Or non-interactive CLI commands:
./start.sh rust start        # auto-build if needed + start Rust (:9090) & lazy dashboard (:9118)
./start.sh switch rust       # cleanly stop Python/any running stack and switch to Rust
./start.sh status            # unified Rust/Python/Port/RSS/systemd status
./start.sh stop              # stop ALL active project services (Rust & Python)

# Or install systemd service:
# sudo cp RUST/deploy/llm-proxy-rust.service /etc/systemd/system/
# sudo systemctl daemon-reload && sudo systemctl enable --now llm-proxy-rust
```

`RUST/deploy/start_rust.sh` delegates directly to `./start.sh rust "$@"`, so both scripts share the same lock, source-freshness rebuild check, and anti-collision guarantees (never allowing Rust and Python to run simultaneously on `:9090` / `:9118`).

---

## Windows 30-Minute A/B Soak Benchmark (Python vs. Rust)

Run a full 30-minute head-to-head soak test (`1800s` per target + `120s` warmup) against the in-process zero-token `mock-upstream` in completely isolated temp sandboxes:

```powershell
cd D:\Codes\LLM_proxy\RUST
cargo run --release -p bench-harness -- compare-live --duration 1800 --warmup 120 --concurrency 12 --output-dir target/bench_results
```

Outputs `python_samples.csv`, `rust_samples.csv`, and `comparison_report.md`.
