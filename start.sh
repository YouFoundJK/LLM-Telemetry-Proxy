#!/usr/bin/env bash
#
# Unified Interactive & CLI Supervisor for Rust LLM Telemetry Proxy & On-Demand Dashboard
#
# Enforces strict mutual exclusion across active processes/ports,
# auto-builds native Rust binaries when needed, and verifies port/health readiness.
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$SCRIPT_DIR"
export REPO_ROOT
export LLM_PROXY_REPO_ROOT="$REPO_ROOT"

# Activate Python virtualenv if present
if [[ -f "$HOME/server/.venv/bin/activate" ]]; then
    # shellcheck disable=SC1091
    source "$HOME/server/.venv/bin/activate"
elif [[ -f "$REPO_ROOT/.venv/bin/activate" ]]; then
    # shellcheck disable=SC1091
    source "$REPO_ROOT/.venv/bin/activate"
fi

# Load Cargo/Rust toolchain in non-login SSH shells
if [[ -f "$HOME/.cargo/env" ]]; then
    # shellcheck disable=SC1091
    source "$HOME/.cargo/env"
fi

resolve_python() {
    if [[ -n "${PYTHON:-}" ]] && command -v "$PYTHON" >/dev/null 2>&1; then
        echo "$PYTHON"
        return 0
    fi
    for cand in \
        "${VIRTUAL_ENV:-}/bin/python3" \
        "$REPO_ROOT/.venv/bin/python3" \
        "$HOME/server/.venv/bin/python3" \
        "$(command -v python3 2>/dev/null || true)" \
        "$(command -v python 2>/dev/null || true)"; do
        if [[ -n "$cand" && -x "$cand" ]]; then
            echo "$cand"
            return 0
        fi
    done
    echo "python3"
}

PYTHON_BIN="$(resolve_python)"

PROXY_HOST="${PROXY_HOST:-0.0.0.0}"
PROXY_PORT="${PROXY_PORT:-9090}"
DASH_HOST="${DASH_HOST:-127.0.0.1}"
DASH_PORT="${DASH_PORT:-9118}"
DASH_IDLE_SECS="${DASH_IDLE_SECS:-600}"

DATA_DIR="${LLM_PROXY_DATA_DIR:-$REPO_ROOT/data}"
PROXY_PID_FILE="$DATA_DIR/.proxy.pid"
DASHBOARD_PID_FILE="$DATA_DIR/.dashboard.pid"
DASHBOARD_PORT_FILE="$DATA_DIR/.dashboard.port"
ACTIVE_ENGINE_FILE="$DATA_DIR/.active_engine"
BUILD_FEATURES_FILE="$DATA_DIR/.rust_build_features"
LOCK_FILE="$DATA_DIR/.start_sh.lock"
PROXY_LOG_FILE="$DATA_DIR/proxy.log"
DASHBOARD_LOG_FILE="$DATA_DIR/dashboard.log"

RUST_DIR="$REPO_ROOT"
RUST_BIN="${LLM_PROXY_RUST_BIN:-$REPO_ROOT/target/release/llm-proxy}"
if [[ ! -x "$RUST_BIN" && -x "${RUST_BIN}.exe" ]]; then
    RUST_BIN="${RUST_BIN}.exe"
fi

# ── Terminal Formatting ──────────────────────────────────────────────────────

if [[ -t 1 ]] && [[ "${TERM:-dumb}" != "dumb" ]]; then
    C_RESET=$'\033[0m'
    C_BOLD=$'\033[1m'
    C_DIM=$'\033[2m'
    C_RED=$'\033[31m'
    C_GREEN=$'\033[32m'
    C_YELLOW=$'\033[33m'
    C_BLUE=$'\033[34m'
    C_CYAN=$'\033[36m'
else
    C_RESET=""
    C_BOLD=""
    C_DIM=""
    C_RED=""
    C_GREEN=""
    C_YELLOW=""
    C_BLUE=""
    C_CYAN=""
fi

info() { printf "%s[info]%s %s\n" "$C_CYAN" "$C_RESET" "$*"; }
ok()   { printf "%s[ok]%s %s\n" "$C_GREEN" "$C_RESET" "$*"; }
warn() { printf "%s[warn]%s %s\n" "$C_YELLOW" "$C_RESET" "$*"; }
err()  { printf "%s[error]%s %s\n" "$C_RED" "$C_RESET" "$*" >&2; }

is_interactive_tty() {
    [[ -t 0 && -t 1 ]]
}

# ── Concurrency Lock ─────────────────────────────────────────────────────────

LOCK_HELD=0
LOCK_MODE=""

acquire_lock() {
    if [[ "$LOCK_HELD" -eq 1 ]]; then
        return 0
    fi
    mkdir -p "$DATA_DIR"
    if command -v flock >/dev/null 2>&1; then
        exec 9>"$LOCK_FILE"
        if ! flock -w 5 9; then
            err "Another ./start.sh operation holds lock ($LOCK_FILE). Wait and retry."
            exit 1
        fi
        LOCK_HELD=1
        LOCK_MODE="flock"
    else
        local lock_dir="${LOCK_FILE}.d"
        local waited=0
        while ! mkdir "$lock_dir" 2>/dev/null; do
            local owner_pid=""
            if [[ -f "$lock_dir/pid" ]]; then
                owner_pid=$(cat "$lock_dir/pid" 2>/dev/null || true)
            fi
            if [[ -n "$owner_pid" ]] && ! kill -0 "$owner_pid" 2>/dev/null; then
                rm -rf "$lock_dir" 2>/dev/null || true
                continue
            fi
            if (( waited >= 20 )); then
                err "Another ./start.sh operation holds lock ($lock_dir). Wait and retry."
                exit 1
            fi
            sleep 0.25
            waited=$((waited + 1))
        done
        echo "$$" > "$lock_dir/pid"
        LOCK_HELD=1
        LOCK_MODE="mkdir"
    fi
}

release_lock() {
    if [[ "$LOCK_HELD" -eq 0 ]]; then
        return 0
    fi
    if [[ "$LOCK_MODE" == "flock" ]]; then
        flock -u 9 2>/dev/null || true
        exec 9>&- 2>/dev/null || true
    elif [[ "$LOCK_MODE" == "mkdir" ]]; then
        rm -rf "${LOCK_FILE}.d" 2>/dev/null || true
    fi
    LOCK_HELD=0
}

trap release_lock EXIT

# ── Process, Socket & Systemd Inspection ─────────────────────────────────────

is_pid_alive() {
    local pid="${1:-}"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    kill -0 "$pid" 2>/dev/null
}

get_proc_cmdline() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    if [[ -r "/proc/$pid/cmdline" ]]; then
        tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true
    else
        ps -p "$pid" -o args= 2>/dev/null || true
    fi
}

get_proc_exe() {
    local pid="$1"
    if [[ -L "/proc/$pid/exe" ]]; then
        readlink "/proc/$pid/exe" 2>/dev/null || true
    fi
}

get_proc_ppid() {
    local pid="$1"
    if [[ -r "/proc/$pid/stat" ]]; then
        awk '{print $4}' "/proc/$pid/stat" 2>/dev/null || true
    else
        ps -p "$pid" -o ppid= 2>/dev/null | tr -d ' ' || true
    fi
}

get_proc_rss_mb() {
    local pid="$1"
    local rss_kb=""
    if command -v ps >/dev/null 2>&1; then
        rss_kb=$(ps -p "$pid" -o rss= 2>/dev/null | tr -d ' ' || true)
    fi
    if [[ -z "$rss_kb" && -r "/proc/$pid/status" ]]; then
        rss_kb=$(awk '/^VmRSS:/ {print $2}' "/proc/$pid/status" 2>/dev/null || true)
    fi
    if [[ "$rss_kb" =~ ^[0-9]+$ ]]; then
        awk -v kb="$rss_kb" 'BEGIN { printf "%.1f MB", kb / 1024.0 }'
    else
        echo "n/a"
    fi
}

get_proc_etime() {
    local pid="$1"
    local etime=""
    if command -v ps >/dev/null 2>&1; then
        etime=$(ps -p "$pid" -o etime= 2>/dev/null | sed 's/^[[:space:]]*//;s/[[:space:]]*$//' || true)
    fi
    echo "${etime:-n/a}"
}

get_listening_pids_on_port() {
    local port="$1"
    local pids=""
    if command -v ss >/dev/null 2>&1; then
        pids=$(ss -tlpn "sport = :$port" 2>/dev/null | grep -oE 'pid=[0-9]+' | cut -d= -f2 || true)
    fi
    if [[ -z "$pids" ]] && command -v lsof >/dev/null 2>&1; then
        pids=$(lsof -ti "tcp:$port" -sTCP:LISTEN 2>/dev/null || true)
    fi
    if [[ -z "$pids" ]] && command -v fuser >/dev/null 2>&1; then
        pids=$(fuser -n tcp "$port" 2>/dev/null | tr ' ' '\n' | grep -E '^[0-9]+$' || true)
    fi
    if [[ -n "$pids" ]]; then
        printf "%s\n" "$pids" | awk '!seen[$0]++'
    fi
}

is_port_bound() {
    local port="$1"
    if command -v ss >/dev/null 2>&1; then
        if ss -tln "sport = :$port" 2>/dev/null | grep -qE 'LISTEN'; then
            return 0
        fi
    fi
    if command -v lsof >/dev/null 2>&1; then
        if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
            return 0
        fi
    fi
    # Fallback active TCP connect probe on loopback
    if timeout 0.4 bash -c "exec 3<>/dev/tcp/127.0.0.1/$port" 2>/dev/null; then
        exec 3>&- 2>/dev/null || true
        return 0
    fi
    return 1
}

classify_pid_raw() {
    local pid="$1"
    [[ "$pid" == "$$" || "$pid" == "${BASHPID:-$$}" ]] && { echo "self"; return 0; }
    is_pid_alive "$pid" || { echo "dead"; return 0; }

    local cmd exe
    cmd=$(get_proc_cmdline "$pid")
    exe=$(get_proc_exe "$pid")

    # Never classify wrapper shells, cargo builds, or editors
    if [[ "$cmd" =~ (^|/)start\.sh([[:space:]]|$) ]] || \
       [[ "$cmd" =~ (^|/)dashboard\.sh([[:space:]]|$) ]] || \
       [[ "$cmd" =~ (^|/)cargo([[:space:]]|$) ]] || \
       [[ "$cmd" =~ (^|/)rustc([[:space:]]|$) ]]; then
        echo "ignored"
        return 0
    fi

    if [[ "$exe" =~ (^|/|\\)llm-proxy(\.exe)?$ ]] || \
       [[ "$cmd" =~ (^|/|\\|[[:space:]])llm-proxy(\.exe)?([[:space:]]|$) ]]; then
        echo "rust_proxy"
        return 0
    fi

    if [[ "$cmd" =~ (^|/|\\|[[:space:]])llm_telemetry_proxy(\.py|\.bin)?([[:space:]]|$) ]] || \
       [[ "$cmd" =~ (^|/|\\|[[:space:]])llm_proxy(\.bin|\.exe)?([[:space:]]|$) ]]; then
        echo "python_proxy"
        return 0
    fi

    if [[ "$cmd" =~ (^|/|\\|[[:space:]])(dashboard/)?server\.py([[:space:]]|$) ]] || \
       [[ "$cmd" =~ (^|/|\\|[[:space:]])dashboard_server(\.bin|\.exe)?([[:space:]]|$) ]]; then
        echo "python_dash"
        return 0
    fi

    echo "foreign"
}

# Runtime snapshot globals populated by refresh_runtime_state()
RUST_PIDS=()
RUST_HAS_DASH_GATE=true
PY_PROXY_PIDS=()
PY_DASH_STANDALONE_PIDS=()
PY_DASH_LAZY_PIDS=()
FOREIGN_PROXY_PID=""
FOREIGN_PROXY_CMD=""
FOREIGN_DASH_PID=""
FOREIGN_DASH_CMD=""
PORT_UNKNOWN_PROXY=false
PORT_UNKNOWN_DASH=false
SYSTEMD_ACTIVE=false
SYSTEMD_SCOPE=""
SYSTEMD_MAIN_PID=""

_append_unique() {
    local arr_name="$1"
    local val="$2"
    [[ -z "$val" ]] && return 0
    eval "local existing=(\"\${${arr_name}[@]:-}\")"
    local item
    for item in "${existing[@]:-}"; do
        [[ "$item" == "$val" ]] && return 0
    done
    eval "${arr_name}+=(\"\$val\")"
}

check_systemd_service() {
    SYSTEMD_ACTIVE=false
    SYSTEMD_SCOPE=""
    SYSTEMD_MAIN_PID=""
    command -v systemctl >/dev/null 2>&1 || return 0

    if systemctl is-active --quiet llm-proxy-rust 2>/dev/null; then
        SYSTEMD_ACTIVE=true
        SYSTEMD_SCOPE="system"
        SYSTEMD_MAIN_PID=$(systemctl show -p MainPID --value llm-proxy-rust 2>/dev/null || true)
    elif systemctl --user is-active --quiet llm-proxy-rust 2>/dev/null; then
        SYSTEMD_ACTIVE=true
        SYSTEMD_SCOPE="user"
        SYSTEMD_MAIN_PID=$(systemctl --user show -p MainPID --value llm-proxy-rust 2>/dev/null || true)
    fi
}

refresh_runtime_state() {
    RUST_PIDS=()
    RUST_HAS_DASH_GATE=true
    PY_PROXY_PIDS=()
    PY_DASH_STANDALONE_PIDS=()
    PY_DASH_LAZY_PIDS=()
    FOREIGN_PROXY_PID=""
    FOREIGN_PROXY_CMD=""
    FOREIGN_DASH_PID=""
    FOREIGN_DASH_CMD=""
    PORT_UNKNOWN_PROXY=false
    PORT_UNKNOWN_DASH=false

    check_systemd_service

    local raw_dash_candidates=()
    local candidate_pids=()

    # 1. PID files (clean stale entries automatically)
    if [[ -f "$PROXY_PID_FILE" ]]; then
        local fpid
        fpid=$(tr -d '[:space:]' < "$PROXY_PID_FILE" 2>/dev/null || true)
        if [[ "$fpid" =~ ^[0-9]+$ ]] && is_pid_alive "$fpid"; then
            local cls
            cls=$(classify_pid_raw "$fpid")
            if [[ "$cls" == "rust_proxy" || "$cls" == "python_proxy" ]]; then
                candidate_pids+=("$fpid")
            else
                rm -f "$PROXY_PID_FILE"
            fi
        else
            rm -f "$PROXY_PID_FILE"
        fi
    fi

    if [[ -f "$DASHBOARD_PID_FILE" ]]; then
        local dpid
        dpid=$(tr -d '[:space:]' < "$DASHBOARD_PID_FILE" 2>/dev/null || true)
        if [[ "$dpid" =~ ^[0-9]+$ ]] && is_pid_alive "$dpid"; then
            local cls
            cls=$(classify_pid_raw "$dpid")
            if [[ "$cls" == "python_dash" ]]; then
                candidate_pids+=("$dpid")
            else
                rm -f "$DASHBOARD_PID_FILE" "$DASHBOARD_PORT_FILE"
            fi
        else
            rm -f "$DASHBOARD_PID_FILE" "$DASHBOARD_PORT_FILE"
        fi
    fi

    # 2. Listening sockets on PROXY_PORT & DASH_PORT
    local p
    while IFS= read -r p; do
        [[ -z "$p" ]] && continue
        local cls
        cls=$(classify_pid_raw "$p")
        case "$cls" in
            rust_proxy|python_proxy|python_dash)
                candidate_pids+=("$p")
                ;;
            foreign)
                FOREIGN_PROXY_PID="$p"
                FOREIGN_PROXY_CMD=$(get_proc_cmdline "$p")
                ;;
        esac
    done < <(get_listening_pids_on_port "$PROXY_PORT")

    if [[ -z "$FOREIGN_PROXY_PID" ]] && is_port_bound "$PROXY_PORT"; then
        local lp
        lp=$(get_listening_pids_on_port "$PROXY_PORT" | head -n1 || true)
        if [[ -z "$lp" ]]; then
            PORT_UNKNOWN_PROXY=true
        fi
    fi

    while IFS= read -r p; do
        [[ -z "$p" ]] && continue
        local cls
        cls=$(classify_pid_raw "$p")
        case "$cls" in
            rust_proxy|python_proxy|python_dash)
                candidate_pids+=("$p")
                ;;
            foreign)
                FOREIGN_DASH_PID="$p"
                FOREIGN_DASH_CMD=$(get_proc_cmdline "$p")
                ;;
        esac
    done < <(get_listening_pids_on_port "$DASH_PORT")

    if [[ -z "$FOREIGN_DASH_PID" ]] && is_port_bound "$DASH_PORT"; then
        local ld
        ld=$(get_listening_pids_on_port "$DASH_PORT" | head -n1 || true)
        if [[ -z "$ld" ]]; then
            PORT_UNKNOWN_DASH=true
        fi
    fi

    # 3. Full process-table sweep to catch processes on non-default ports or orphans
    if command -v ps >/dev/null 2>&1; then
        while IFS= read -r line; do
            local spid scmd
            spid=$(printf "%s" "$line" | awk '{print $1}')
            scmd=$(printf "%s" "$line" | cut -d' ' -f2-)
            [[ "$spid" =~ ^[0-9]+$ ]] || continue
            if [[ "$scmd" == *llm-proxy* || "$scmd" == *llm_telemetry_proxy* || "$scmd" == *server.py* || "$scmd" == *dashboard_server* ]]; then
                candidate_pids+=("$spid")
            fi
        done < <(ps -eo pid=,args= 2>/dev/null || true)
    fi

    # Deduplicate and classify
    local uniq_pids
    uniq_pids=$(printf "%s\n" "${candidate_pids[@]:-}" | awk 'NF && !seen[$0]++')
    while IFS= read -r pid; do
        [[ -z "$pid" ]] && continue
        local cls
        cls=$(classify_pid_raw "$pid")
        case "$cls" in
            rust_proxy)
                _append_unique RUST_PIDS "$pid"
                local cmd
                cmd=$(get_proc_cmdline "$pid")
                if [[ "$cmd" == *"--no-dash-gate"* ]]; then
                    RUST_HAS_DASH_GATE=false
                fi
                ;;
            python_proxy)
                _append_unique PY_PROXY_PIDS "$pid"
                ;;
            python_dash)
                raw_dash_candidates+=("$pid")
                ;;
        esac
    done <<< "$uniq_pids"

    # Distinguish lazy child server.py (parent is active rust_proxy) from standalone server.py
    local dpid
    for dpid in "${raw_dash_candidates[@]:-}"; do
        [[ -z "$dpid" ]] && continue
        local ppid is_lazy=false rpid
        ppid=$(get_proc_ppid "$dpid")
        for rpid in "${RUST_PIDS[@]:-}"; do
            if [[ -n "$ppid" && "$ppid" == "$rpid" ]]; then
                is_lazy=true
                break
            fi
        done
        if [[ "$is_lazy" == true ]]; then
            _append_unique PY_DASH_LAZY_PIDS "$dpid"
        else
            _append_unique PY_DASH_STANDALONE_PIDS "$dpid"
        fi
    done

    # Clear port_unknown flags if a known project process actually owns the port
    if [[ "$PORT_UNKNOWN_PROXY" == true ]] && (( ${#RUST_PIDS[@]} > 0 || ${#PY_PROXY_PIDS[@]} > 0 )); then
        PORT_UNKNOWN_PROXY=false
    fi
    if [[ "$PORT_UNKNOWN_DASH" == true ]] && (( ${#RUST_PIDS[@]} > 0 || ${#PY_DASH_STANDALONE_PIDS[@]} > 0 )); then
        PORT_UNKNOWN_DASH=false
    fi
}

count_project_pids() {
    echo $(( ${#RUST_PIDS[@]} + ${#PY_PROXY_PIDS[@]} + ${#PY_DASH_STANDALONE_PIDS[@]} + ${#PY_DASH_LAZY_PIDS[@]} ))
}

detect_current_mode() {
    local nr=${#RUST_PIDS[@]}
    local np=${#PY_PROXY_PIDS[@]}
    local nd=${#PY_DASH_STANDALONE_PIDS[@]}

    if (( nr == 1 && np == 0 && nd == 0 )); then
        if [[ "$RUST_HAS_DASH_GATE" == true ]]; then
            echo "rust-full"
        else
            echo "rust-proxy-only"
        fi
    elif (( nr == 0 && np == 0 && nd == 1 )); then
        echo "python-dash-only"
    elif (( nr == 0 && np == 0 && nd == 0 && ${#PY_DASH_LAZY_PIDS[@]} == 0 )); then
        echo "stopped"
    else
        echo "conflict"
    fi
}

mode_label() {
    case "$1" in
        rust-full)         echo "Rust Proxy (:$PROXY_PORT) + Lazy Dashboard Gatekeeper (:$DASH_PORT)" ;;
        rust-proxy-only)   echo "Rust Proxy ONLY (:$PROXY_PORT, no dashboard)" ;;
        python-dash-only)  echo "Standalone Dashboard ONLY (:$DASH_PORT)" ;;
        stopped)           echo "Stopped" ;;
        *)                 echo "Mixed / Conflicting Processes" ;;
    esac
}

# ── Rust Toolchain & Incremental Build ───────────────────────────────────────

rust_needs_build() {
    local force="${1:-false}"
    local mem_prof="${2:-preserve}"
    if [[ "$force" == true ]]; then
        echo "forced rebuild requested"
        return 0
    fi
    if [[ ! -x "$RUST_BIN" ]]; then
        echo "release binary not built yet"
        return 0
    fi
    if [[ "$mem_prof" == "true" || "$mem_prof" == "false" ]]; then
        local cur_feats="" want_feats=""
        [[ -f "$BUILD_FEATURES_FILE" ]] && cur_feats=$(tr -d '[:space:]' < "$BUILD_FEATURES_FILE" 2>/dev/null || true)
        [[ "$mem_prof" == "true" ]] && want_feats="mem-prof"
        if [[ "$cur_feats" != "$want_feats" ]]; then
            echo "Cargo features changed (${want_feats:-default})"
            return 0
        fi
    fi
    if [[ -f "$RUST_DIR/Cargo.lock" && "$RUST_DIR/Cargo.lock" -nt "$RUST_BIN" ]]; then
        echo "Cargo.lock updated since last build"
        return 0
    fi
    local newer=""
    newer=$(find "$RUST_DIR/Cargo.toml" "$RUST_DIR/crates" \( -name '*.rs' -o -name 'Cargo.toml' \) -newer "$RUST_BIN" -print -quit 2>/dev/null || true)
    if [[ -n "$newer" ]]; then
        echo "Rust sources changed ($(basename "$newer"))"
        return 0
    fi
    return 1
}

ensure_rust_toolchain() {
    local interactive="${1:-false}"
    local need_cc=false
    local need_cargo=false

    if ! command -v cc >/dev/null 2>&1 && ! command -v gcc >/dev/null 2>&1 && ! command -v clang >/dev/null 2>&1; then
        need_cc=true
    fi
    if ! command -v cargo >/dev/null 2>&1; then
        need_cargo=true
    fi

    if [[ "$need_cc" == false && "$need_cargo" == false ]]; then
        return 0
    fi

    warn "Missing Rust build prerequisites (C compiler missing: $need_cc, cargo missing: $need_cargo)."
    if [[ "$interactive" == true ]] && is_interactive_tty; then
        local ans=""
        read -r -p "Install missing Rust/C build prerequisites now? [y/N]: " ans || return 1
        if [[ ! "$ans" =~ ^[Yy]$ ]]; then
            err "Cannot build Rust binary without cargo and a C compiler."
            return 1
        fi
        if [[ "$need_cc" == true ]]; then
            info "Installing build-essential + curl via apt..."
            sudo apt-get update && sudo apt-get install -y build-essential curl
        fi
        if [[ "$need_cargo" == true ]]; then
            info "Installing rustup + stable Rust toolchain..."
            curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
            # shellcheck disable=SC1091
            source "$HOME/.cargo/env"
        fi
    else
        err "Missing build tools. On Ubuntu run:"
        err "  sudo apt-get update && sudo apt-get install -y build-essential curl"
        err "  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y && source \"\$HOME/.cargo/env\""
        return 1
    fi
}

build_rust_binary() {
    local force="${1:-false}"
    local include_bench="${2:-false}"
    local interactive="${3:-false}"
    local mem_prof="${4:-preserve}"

    local target_mem_prof=false
    if [[ "$mem_prof" == "true" ]]; then
        target_mem_prof=true
    elif [[ "$mem_prof" == "preserve" ]] && [[ -f "$BUILD_FEATURES_FILE" ]]; then
        if grep -q "mem-prof" "$BUILD_FEATURES_FILE" 2>/dev/null; then
            target_mem_prof=true
        fi
    fi

    local reason=""
    if ! reason=$(rust_needs_build "$force" "$( [[ "$target_mem_prof" == true ]] && echo true || echo false )"); then
        if [[ "$include_bench" == false ]]; then
            return 0
        fi
        reason="workspace binaries requested"
    fi

    ensure_rust_toolchain "$interactive" || return 1
    local feat_label=""
    [[ "$target_mem_prof" == true ]] && feat_label=" [mem-prof]"
    info "Building Rust release binary${feat_label} ($reason) for $(uname -m)..."
    (
        cd "$RUST_DIR"
        export RUSTFLAGS="${RUSTFLAGS:--C target-cpu=native}"
        if [[ "$target_mem_prof" == true ]]; then
            if [[ "$include_bench" == true ]]; then
                cargo build --release --workspace --bins
            fi
            cargo build --release -p llm-proxy --features mem-prof
        elif [[ "$include_bench" == true ]]; then
            cargo build --release --workspace --bins
        else
            cargo build --release -p llm-proxy
        fi
    )
    if [[ ! -x "$RUST_BIN" && -x "${RUST_BIN}.exe" ]]; then
        RUST_BIN="${RUST_BIN}.exe"
    fi
    if [[ ! -x "$RUST_BIN" ]]; then
        err "Build finished but binary not found at $RUST_BIN"
        return 1
    fi
    mkdir -p "$DATA_DIR"
    if [[ "$target_mem_prof" == true ]]; then
        printf "mem-prof\n" > "$BUILD_FEATURES_FILE"
    else
        printf "\n" > "$BUILD_FEATURES_FILE"
    fi
    local sz
    sz=$(du -h "$RUST_BIN" 2>/dev/null | awk '{print $1}' || echo "?")
    ok "Built $RUST_BIN ($sz${feat_label})"
}

# ── Health & Secrets Probe ───────────────────────────────────────────────────

read_proxy_access_key() {
    local env_file="$REPO_ROOT/.env"
    [[ -f "$env_file" ]] || return 0
    local raw=""
    raw=$(grep -E '^(LLM_PROXY_ACCESS_KEYS|LLM_PROXY_API_KEY|LLM_PROXY_UNIV_KEY)=' "$env_file" 2>/dev/null | head -n1 | cut -d= -f2- || true)
    raw="${raw%\"}"
    raw="${raw#\"}"
    raw="${raw%\'}"
    raw="${raw#\'}"
    raw="${raw%%,*}"
    printf "%s" "$raw" | tr -d '[:space:]'
}

probe_proxy_health_code() {
    local url="http://127.0.0.1:${PROXY_PORT}/health"
    local key
    key=$(read_proxy_access_key)
    if command -v curl >/dev/null 2>&1; then
        if [[ -n "$key" ]]; then
            printf 'header = "Authorization: Bearer %s"\n' "$key" | curl -sS -m 1.5 -o /dev/null -w "%{http_code}" -K - "$url" 2>/dev/null || echo "000"
        else
            curl -sS -m 1.5 -o /dev/null -w "%{http_code}" "$url" 2>/dev/null || echo "000"
        fi
    else
        echo "000"
    fi
}

fetch_proxy_health_json() {
    local url="http://127.0.0.1:${PROXY_PORT}/health"
    local key
    key=$(read_proxy_access_key)
    if command -v curl >/dev/null 2>&1; then
        if [[ -n "$key" ]]; then
            printf 'header = "Authorization: Bearer %s"\n' "$key" | curl -sS -m 2.0 -K - "$url" 2>/dev/null || true
        else
            curl -sS -m 2.0 "$url" 2>/dev/null || true
        fi
    fi
}

# ── Conflict Guard & Clean Stop ──────────────────────────────────────────────

print_active_processes() {
    local pid
    for pid in "${RUST_PIDS[@]:-}"; do
        [[ -z "$pid" ]] && continue
        echo "  - [Rust Proxy]              PID $pid | RSS $(get_proc_rss_mb "$pid") | Up $(get_proc_etime "$pid") | dash_gate=$RUST_HAS_DASH_GATE"
    done
    for pid in "${PY_PROXY_PIDS[@]:-}"; do
        [[ -z "$pid" ]] && continue
        echo "  - [Python Proxy]            PID $pid | RSS $(get_proc_rss_mb "$pid") | Up $(get_proc_etime "$pid")"
    done
    for pid in "${PY_DASH_STANDALONE_PIDS[@]:-}"; do
        [[ -z "$pid" ]] && continue
        echo "  - [Python Dashboard]        PID $pid | RSS $(get_proc_rss_mb "$pid") | Up $(get_proc_etime "$pid")"
    done
    for pid in "${PY_DASH_LAZY_PIDS[@]:-}"; do
        [[ -z "$pid" ]] && continue
        echo "  - [Lazy Dashboard Child]    PID $pid | RSS $(get_proc_rss_mb "$pid") | Up $(get_proc_etime "$pid")"
    done
}

stop_pid_gracefully() {
    local pid="$1"
    local label="$2"
    is_pid_alive "$pid" || return 0
    info "Stopping $label (PID $pid)..."
    kill -TERM "$pid" 2>/dev/null || true
    local i=0
    while (( i < 20 )); do
        is_pid_alive "$pid" || return 0
        sleep 0.25
        i=$((i + 1))
    done
    if is_pid_alive "$pid"; then
        warn "Force killing $label (PID $pid)..."
        kill -KILL "$pid" 2>/dev/null || true
        sleep 0.2
    fi
}

restart_systemd_service() {
    local interactive="${1:-false}"
    local mem_prof="${2:-preserve}"

    build_rust_binary false false "$interactive" "$mem_prof" || return 1

    info "Restarting systemd service llm-proxy-rust ($SYSTEMD_SCOPE)..."
    if [[ "$SYSTEMD_SCOPE" == "user" ]]; then
        systemctl --user restart llm-proxy-rust || return 1
    else
        sudo systemctl restart llm-proxy-rust || return 1
    fi

    local i=0 ready=false
    while (( i < 20 )); do
        check_systemd_service
        local code
        code=$(probe_proxy_health_code)
        if [[ "$SYSTEMD_ACTIVE" == true ]] && is_pid_alive "${SYSTEMD_MAIN_PID:-}" && [[ "$code" == "200" || "$code" == "401" ]]; then
            ready=true
            break
        fi
        sleep 0.25
        i=$((i + 1))
    done

    if [[ "$ready" != true ]]; then
        err "Systemd service 'llm-proxy-rust' failed to become ready. Recent logs:"
        if [[ "$SYSTEMD_SCOPE" == "user" ]]; then
            journalctl --user -u llm-proxy-rust -n 25 --no-pager 2>/dev/null || tail -n 25 "$PROXY_LOG_FILE" 2>/dev/null || true
        else
            journalctl -u llm-proxy-rust -n 25 --no-pager 2>/dev/null || tail -n 25 "$PROXY_LOG_FILE" 2>/dev/null || true
        fi
        return 1
    fi

    ok "Systemd service 'llm-proxy-rust' active (PID $SYSTEMD_MAIN_PID, RSS $(get_proc_rss_mb "$SYSTEMD_MAIN_PID")) on http://localhost:$PROXY_PORT"
}

stop_all_services() {
    local stop_systemd="${1:-false}"
    refresh_runtime_state

    if [[ "$SYSTEMD_ACTIVE" == true ]]; then
        if [[ "$stop_systemd" == true ]]; then
            info "Stopping systemd service llm-proxy-rust ($SYSTEMD_SCOPE)..."
            if [[ "$SYSTEMD_SCOPE" == "user" ]]; then
                systemctl --user stop llm-proxy-rust
            else
                sudo systemctl stop llm-proxy-rust
            fi
            refresh_runtime_state
        else
            err "systemd service 'llm-proxy-rust' is active ($SYSTEMD_SCOPE, PID ${SYSTEMD_MAIN_PID:-?}) with Restart=always."
            err "Run: sudo systemctl stop llm-proxy-rust   (or: ./start.sh stop --systemd)"
            return 1
        fi
    fi

    local total
    total=$(count_project_pids)
    if (( total == 0 )); then
        rm -f "$PROXY_PID_FILE" "$DASHBOARD_PID_FILE" "$DASHBOARD_PORT_FILE" "$ACTIVE_ENGINE_FILE"
        ok "All services are already stopped."
        return 0
    fi

    local pid
    for pid in "${RUST_PIDS[@]:-}"; do
        stop_pid_gracefully "$pid" "Rust proxy"
    done
    for pid in "${PY_PROXY_PIDS[@]:-}"; do
        stop_pid_gracefully "$pid" "Python proxy"
    done
    for pid in "${PY_DASH_STANDALONE_PIDS[@]:-}"; do
        stop_pid_gracefully "$pid" "Python dashboard"
    done
    for pid in "${PY_DASH_LAZY_PIDS[@]:-}"; do
        stop_pid_gracefully "$pid" "Lazy dashboard child"
    done

    # Second sweep for any straggler or orphan child
    refresh_runtime_state
    for pid in "${PY_DASH_STANDALONE_PIDS[@]:-}" "${PY_DASH_LAZY_PIDS[@]:-}" "${PY_PROXY_PIDS[@]:-}" "${RUST_PIDS[@]:-}"; do
        [[ -z "$pid" ]] && continue
        stop_pid_gracefully "$pid" "straggler"
    done

    rm -f "$PROXY_PID_FILE" "$DASHBOARD_PID_FILE" "$DASHBOARD_PORT_FILE" "$ACTIVE_ENGINE_FILE"

    # Wait up to 2s for ports to clear
    local w=0
    while (( w < 8 )); do
        if ! is_port_bound "$PROXY_PORT" && ! is_port_bound "$DASH_PORT"; then
            break
        fi
        sleep 0.25
        w=$((w + 1))
    done

    ok "All project services stopped and PID files cleaned."
}

ensure_clean_for_target() {
    local target_mode="$1"
    local allow_replace="${2:-false}"
    local interactive="${3:-false}"
    local need_dash=true
    if [[ "$target_mode" == "rust-proxy-only" ]]; then
        need_dash=false
    fi

    refresh_runtime_state

    # 1. Hard-abort on foreign / unknown processes holding target ports
    if [[ -n "$FOREIGN_PROXY_PID" ]]; then
        err "Port $PROXY_PORT is held by a FOREIGN process (PID $FOREIGN_PROXY_PID): $FOREIGN_PROXY_CMD"
        err "Refusing to start or kill non-project processes."
        return 1
    fi
    if [[ "$PORT_UNKNOWN_PROXY" == true ]]; then
        err "Port $PROXY_PORT is already bound by an inaccessible/root process."
        err "Free port $PROXY_PORT or override PROXY_PORT before starting."
        return 1
    fi
    if [[ "$need_dash" == true ]]; then
        if [[ -n "$FOREIGN_DASH_PID" ]]; then
            err "Port $DASH_PORT is held by a FOREIGN process (PID $FOREIGN_DASH_PID): $FOREIGN_DASH_CMD"
            err "Refusing to start or kill non-project processes."
            return 1
        fi
        if [[ "$PORT_UNKNOWN_DASH" == true ]]; then
            err "Port $DASH_PORT is already bound by an inaccessible/root process."
            err "Free port $DASH_PORT or override DASH_PORT before starting."
            return 1
        fi
    fi

    # 2. Check systemd service
    if [[ "$SYSTEMD_ACTIVE" == true ]]; then
        warn "systemd service 'llm-proxy-rust' is currently ACTIVE ($SYSTEMD_SCOPE, PID ${SYSTEMD_MAIN_PID:-?})."
        if [[ "$interactive" == true ]] && is_interactive_tty; then
            local ans=""
            read -r -p "Stop systemd 'llm-proxy-rust' before continuing? [y/N]: " ans || return 1
            if [[ "$ans" =~ ^[Yy]$ ]]; then
                stop_all_services true || return 1
                refresh_runtime_state
            else
                err "Aborted to avoid colliding with systemd Restart=always."
                return 1
            fi
        else
            err "Stop it first with 'sudo systemctl stop llm-proxy-rust' or './start.sh stop --systemd'."
            return 1
        fi
    fi

    # 3. Check current project processes
    local current_mode
    current_mode=$(detect_current_mode)

    if [[ "$current_mode" == "stopped" ]]; then
        return 0
    fi

    if [[ "$current_mode" == "$target_mode" ]]; then
        if [[ "$allow_replace" == true ]]; then
            info "Restarting $(mode_label "$target_mode")..."
            stop_all_services false || return 1
            return 0
        fi
        if [[ "$interactive" == true ]] && is_interactive_tty; then
            warn "$(mode_label "$target_mode") is ALREADY running:"
            print_active_processes
            local ans=""
            read -r -p "Restart it? [y/N] (N keeps current process untouched): " ans || return 2
            if [[ "$ans" =~ ^[Yy]$ ]]; then
                stop_all_services false || return 1
                return 0
            fi
            ok "Keeping existing $(mode_label "$target_mode") running."
            return 2
        else
            ok "[ALREADY RUNNING] $(mode_label "$target_mode") is active:"
            print_active_processes
            info "Refusing to spawn a duplicate instance. Use 'restart' or '--replace' to restart."
            return 2
        fi
    fi

    # Conflict: a different mode or mixed processes are running
    warn "CONFLICT DETECTED: Active services conflict with target '$(mode_label "$target_mode")':"
    print_active_processes

    if [[ "$allow_replace" == true ]]; then
        info "Stopping conflicting services (--replace / switch)..."
        stop_all_services false || return 1
        return 0
    fi

    if [[ "$interactive" == true ]] && is_interactive_tty; then
        local ans=""
        read -r -p "Safely stop ALL conflicting services above and switch to $(mode_label "$target_mode")? [y/N]: " ans || return 1
        if [[ "$ans" =~ ^[Yy]$ ]]; then
            stop_all_services false || return 1
            return 0
        fi
        info "Aborted. Existing services left untouched."
        return 1
    fi

    err "Refusing to start while conflicting services are running."
    err "Stop first ('./start.sh stop') or switch atomically ('./start.sh switch ...' or pass '--replace')."
    return 1
}

# ── Engine Starters ──────────────────────────────────────────────────────────

start_rust_engine() {
    local with_dash="${1:-true}"
    local allow_replace="${2:-false}"
    local interactive="${3:-false}"
    local mem_prof="${4:-preserve}"
    local target_mode="rust-full"
    [[ "$with_dash" == false ]] && target_mode="rust-proxy-only"

    local guard_rc=0
    ensure_clean_for_target "$target_mode" "$allow_replace" "$interactive" || guard_rc=$?
    if (( guard_rc == 2 )); then
        return 0
    elif (( guard_rc != 0 )); then
        return 1
    fi

    build_rust_binary false false "$interactive" "$mem_prof" || return 1

    mkdir -p "$DATA_DIR"
    local args=(
        --host "$PROXY_HOST"
        --port "$PROXY_PORT"
        --pid-file "$PROXY_PID_FILE"
        --db "$DATA_DIR/llm_telemetry.db"
        --routes-file "$DATA_DIR/model_routes.json"
        --log-file "$PROXY_LOG_FILE"
    )
    if [[ -f "$REPO_ROOT/.env" ]]; then
        args+=(--env-file "$REPO_ROOT/.env")
    fi
    if [[ "$with_dash" == true ]]; then
        args+=(--dash-host "$DASH_HOST" --dash-port "$DASH_PORT" --dash-idle-secs "$DASH_IDLE_SECS")
    else
        args+=(--no-dash-gate)
    fi

    info "Starting Rust proxy ($target_mode)..."
    (
        cd "$REPO_ROOT"
        export MALLOC_ARENA_MAX="${MALLOC_ARENA_MAX:-4}"
        export MALLOC_MMAP_THRESHOLD_="${MALLOC_MMAP_THRESHOLD_:-524288}"
        export MALLOC_TRIM_THRESHOLD_="${MALLOC_TRIM_THRESHOLD_:-1048576}"
        export MALLOC_TOP_PAD_="${MALLOC_TOP_PAD_:-262144}"
        nohup "$RUST_BIN" "${args[@]}" >> "$PROXY_LOG_FILE" 2>&1 &
        echo "$!" > "$PROXY_PID_FILE"
    )
    local new_pid
    new_pid=$(tr -d '[:space:]' < "$PROXY_PID_FILE" 2>/dev/null || true)

    local i=0 ready=false
    while (( i < 20 )); do
        if ! is_pid_alive "$new_pid"; then
            break
        fi
        local code
        code=$(probe_proxy_health_code)
        if [[ "$code" == "200" || "$code" == "401" ]]; then
            if [[ "$with_dash" == false ]] || is_port_bound "$DASH_PORT"; then
                ready=true
                break
            fi
        fi
        sleep 0.25
        i=$((i + 1))
    done

    if [[ "$ready" != true ]] || ! is_pid_alive "$new_pid"; then
        err "Rust proxy failed to become ready. Recent log ($PROXY_LOG_FILE):"
        tail -n 25 "$PROXY_LOG_FILE" 2>/dev/null || true
        rm -f "$PROXY_PID_FILE"
        return 1
    fi

    echo "$target_mode" > "$ACTIVE_ENGINE_FILE"
    ok "Rust Proxy running (PID $new_pid, RSS $(get_proc_rss_mb "$new_pid")) on http://localhost:$PROXY_PORT"
    if [[ "$with_dash" == true ]]; then
        ok "Lazy Dashboard Gatekeeper on http://localhost:$DASH_PORT (0.0 MB idle; auto-kills after ${DASH_IDLE_SECS}s inactivity)"
    fi
    info "Log: $PROXY_LOG_FILE"
}

start_dashboard_standalone() {
    local allow_replace="${1:-false}"
    local interactive="${2:-false}"
    local target_mode="python-dash-only"

    local guard_rc=0
    ensure_clean_for_target "$target_mode" "$allow_replace" "$interactive" || guard_rc=$?
    if (( guard_rc == 2 )); then
        return 0
    elif (( guard_rc != 0 )); then
        return 1
    fi

    mkdir -p "$DATA_DIR"
    info "Starting standalone dashboard (:$DASH_PORT)..."
    (
        cd "$REPO_ROOT/dashboard"
        nohup "$PYTHON_BIN" "$REPO_ROOT/dashboard/server.py" --port "$DASH_PORT" >> "$DASHBOARD_LOG_FILE" 2>&1 &
        echo "$!" > "$DASHBOARD_PID_FILE"
        echo "$DASH_PORT" > "$DASHBOARD_PORT_FILE"
    )
    local new_pid
    new_pid=$(tr -d '[:space:]' < "$DASHBOARD_PID_FILE" 2>/dev/null || true)

    local i=0 ready=false
    while (( i < 20 )); do
        if ! is_pid_alive "$new_pid"; then
            break
        fi
        if is_port_bound "$DASH_PORT"; then
            ready=true
            break
        fi
        sleep 0.25
        i=$((i + 1))
    done

    if [[ "$ready" != true ]] || ! is_pid_alive "$new_pid"; then
        err "Standalone dashboard failed to become ready. Recent log ($DASHBOARD_LOG_FILE):"
        tail -n 20 "$DASHBOARD_LOG_FILE" 2>/dev/null || true
        rm -f "$DASHBOARD_PID_FILE" "$DASHBOARD_PORT_FILE"
        return 1
    fi

    echo "$target_mode" > "$ACTIVE_ENGINE_FILE"
    ok "Standalone Dashboard running (PID $new_pid, RSS $(get_proc_rss_mb "$new_pid")) on http://localhost:$DASH_PORT"
    info "Log: $DASHBOARD_LOG_FILE"
}

# ── Status, Audit & Logs ─────────────────────────────────────────────────────

print_status() {
    local detailed="${1:-false}"
    refresh_runtime_state
    local mode
    mode=$(detect_current_mode)

    printf "\n%s=== LLM Telemetry Proxy & Dashboard Control Center ===%s\n" "$C_BOLD" "$C_RESET"
    printf "Host: %-12s | Ports: proxy=:%s  dash=:%s  idle=%ss\n" "$(uname -m)" "$PROXY_PORT" "$DASH_PORT" "$DASH_IDLE_SECS"

    if [[ "$SYSTEMD_ACTIVE" == true ]]; then
        printf "Systemd: %sACTIVE (%s, MainPID=%s)%s\n" "$C_YELLOW" "$SYSTEMD_SCOPE" "${SYSTEMD_MAIN_PID:-?}" "$C_RESET"
    fi

    if (( ${#RUST_PIDS[@]} > 0 )); then
        local rpid="${RUST_PIDS[0]}"
        printf "Proxy (:%s):     %sRUNNING [Rust]%s (PID %s, RSS %s, Up %s)\n" \
            "$PROXY_PORT" "$C_GREEN" "$C_RESET" "$rpid" "$(get_proc_rss_mb "$rpid")" "$(get_proc_etime "$rpid")"
    elif (( ${#PY_PROXY_PIDS[@]} > 0 )); then
        local ppid="${PY_PROXY_PIDS[0]}"
        printf "Proxy (:%s):     %sRUNNING [Python]%s (PID %s, RSS %s, Up %s)\n" \
            "$PROXY_PORT" "$C_YELLOW" "$C_RESET" "$ppid" "$(get_proc_rss_mb "$ppid")" "$(get_proc_etime "$ppid")"
    elif [[ -n "$FOREIGN_PROXY_PID" ]]; then
        printf "Proxy (:%s):     %sFOREIGN PID %s%s (%s)\n" "$PROXY_PORT" "$C_RED" "$FOREIGN_PROXY_PID" "$C_RESET" "$FOREIGN_PROXY_CMD"
    else
        printf "Proxy (:%s):     %sSTOPPED%s\n" "$PROXY_PORT" "$C_DIM" "$C_RESET"
    fi

    if (( ${#RUST_PIDS[@]} > 0 )) && [[ "$RUST_HAS_DASH_GATE" == true ]]; then
        if (( ${#PY_DASH_LAZY_PIDS[@]} > 0 )); then
            local lpid="${PY_DASH_LAZY_PIDS[0]}"
            printf "Dashboard (:%s): %sAWAKE [Rust Lazy Gate]%s (child PID %s, RSS %s)\n" \
                "$DASH_PORT" "$C_GREEN" "$C_RESET" "$lpid" "$(get_proc_rss_mb "$lpid")"
        else
            printf "Dashboard (:%s): %sSLEEPING 0.0 MB [Rust Lazy Gate]%s (wakes on HTTP request)\n" \
                "$DASH_PORT" "$C_CYAN" "$C_RESET"
        fi
    elif (( ${#PY_DASH_STANDALONE_PIDS[@]} > 0 )); then
        local dpid="${PY_DASH_STANDALONE_PIDS[0]}"
        printf "Dashboard (:%s): %sRUNNING [Python Standalone]%s (PID %s, RSS %s, Up %s)\n" \
            "$DASH_PORT" "$C_YELLOW" "$C_RESET" "$dpid" "$(get_proc_rss_mb "$dpid")" "$(get_proc_etime "$dpid")"
    elif [[ -n "$FOREIGN_DASH_PID" ]]; then
        printf "Dashboard (:%s): %sFOREIGN PID %s%s (%s)\n" "$DASH_PORT" "$C_RED" "$FOREIGN_DASH_PID" "$C_RESET" "$FOREIGN_DASH_CMD"
    else
        printf "Dashboard (:%s): %sSTOPPED%s\n" "$DASH_PORT" "$C_DIM" "$C_RESET"
    fi

    if [[ ! -x "$RUST_BIN" ]]; then
        printf "Rust Binary:      %sNot built yet%s (will auto-build on Rust start)\n" "$C_YELLOW" "$C_RESET"
    else
        local reason=""
        if reason=$(rust_needs_build false); then
            printf "Rust Binary:      %sNeeds rebuild%s (%s)\n" "$C_YELLOW" "$C_RESET" "$reason"
        else
            local feat_note=""
            if [[ -f "$BUILD_FEATURES_FILE" ]] && grep -q "mem-prof" "$BUILD_FEATURES_FILE" 2>/dev/null; then
                feat_note=", +mem-prof"
            fi
            printf "Rust Binary:      %sUp-to-date%s (%s%s)\n" "$C_GREEN" "$C_RESET" "$(du -h "$RUST_BIN" 2>/dev/null | awk '{print $1}' || echo '?')" "$feat_note"
        fi
    fi

    if [[ "$mode" == "conflict" ]]; then
        warn "Conflict/Multiple instances detected:"
        print_active_processes
    fi

    if [[ -f "/etc/systemd/system/llm-proxy-rust.service" ]] && grep -q "/RUST/target/release/llm-proxy" "/etc/systemd/system/llm-proxy-rust.service" 2>/dev/null; then
        warn "Systemd unit /etc/systemd/system/llm-proxy-rust.service still references old RUST/target path."
        warn "Update it with: sudo cp deploy/llm-proxy-rust.service /etc/systemd/system/ && sudo systemctl daemon-reload && sudo systemctl restart llm-proxy-rust"
    fi

    if [[ -d "$REPO_ROOT/RUST" ]]; then
        warn "Legacy directory '$REPO_ROOT/RUST' still exists on disk (e.g. untracked build artifacts)."
        warn "Reclaim disk space with: rm -rf \"$REPO_ROOT/RUST\""
    fi

    if [[ "$detailed" == true ]]; then
        printf "\n%s--- /health Probe ---%s\n" "$C_BOLD" "$C_RESET"
        local hj
        hj=$(fetch_proxy_health_json)
        if [[ -n "$hj" ]]; then
            "$PYTHON_BIN" - <<'PY' "$hj" 2>/dev/null || echo "$hj"
import json, sys
try:
    d = json.loads(sys.argv[1])
    tb = d.get("token_budget") or {}
    print(f"  Status:   {d.get('status')} | Upstream: {d.get('upstream')}")
    print(f"  Requests: {d.get('total_requests', d.get('requests_total', 'n/a'))} | Active: {d.get('active_requests', 'n/a')}")
    if tb:
        print(f"  Tokens:   {tb.get('total_used', 0):,} / {tb.get('daily_limit', 0):,} ({tb.get('percentage_used', 0)}%)")
except Exception:
    print(sys.argv[1][:600])
PY
        else
            echo "  (No HTTP /health response on 127.0.0.1:$PROXY_PORT)"
        fi
        printf "\n%s--- Recent proxy.log (last 10 lines) ---%s\n" "$C_BOLD" "$C_RESET"
        tail -n 10 "$PROXY_LOG_FILE" 2>/dev/null || echo "  (no proxy.log yet)"
    fi
    echo ""
}

view_logs() {
    local which="${1:-proxy}"
    local arg2="${2:-60}"
    local file="$PROXY_LOG_FILE"
    [[ "$which" == "dashboard" || "$which" == "dash" ]] && file="$DASHBOARD_LOG_FILE"
    if [[ ! -f "$file" ]]; then
        warn "Log file not found: $file"
        return 0
    fi
    if [[ "$arg2" == "-f" ]]; then
        tail -n 60 -f "$file"
    else
        tail -n "$arg2" "$file"
    fi
}

run_test_suite() {
    local target="${1:-all}"
    case "$target" in
        rust)
            ensure_rust_toolchain false || return 1
            info "Running Rust workspace test suite (release)..."
            (cd "$REPO_ROOT" && cargo test --workspace --release)
            ok "Rust workspace test suite passed."
            ;;
        python|dashboard)
            info "Running Dashboard & DB compaction test suite..."
            (cd "$REPO_ROOT" && "$PYTHON_BIN" -m unittest discover -s tests -p "test_*.py")
            ok "Dashboard & DB compaction test suite passed."
            ;;
        all)
            run_test_suite rust || return 1
            run_test_suite python || return 1
            ;;
        *)
            err "Usage: ./start.sh test [rust|python|all]"
            return 1
            ;;
    esac
}

# ── Interactive CLI Menu ─────────────────────────────────────────────────────

run_interactive_menu() {
    while true; do
        print_status false
        printf "%sChoose an action:%s\n" "$C_BOLD" "$C_RESET"
        echo "  [1] Start Rust Proxy (:$PROXY_PORT) + Lazy On-Demand Dashboard (:$DASH_PORT)  [Recommended]"
        echo "  [2] Start Rust Proxy ONLY (:$PROXY_PORT, no dashboard)"
        echo "  [3] Force Rebuild Rust Binary (-C target-cpu=native)"
        echo "  [4] Start Standalone Dashboard ONLY (:$DASH_PORT)"
        echo "  [5] Stop ALL Running Services"
        echo "  [6] Full Health, Port & Memory Audit"
        echo "  [7] View Recent Logs (proxy / dashboard)"
        echo "  [8] Run Verification Test Suite (Rust + Dashboard)"
        echo "  [9] Build Rust Binary with 10m Memory Profiler (--mem-prof)"
        echo "  [0] Exit"
        echo ""
        local choice=""
        if ! read -r -p "Selection [1]: " choice; then
            echo ""
            return 0
        fi
        choice="${choice:-1}"

        case "$choice" in
            1)
                acquire_lock
                start_rust_engine true false true
                return $?
                ;;
            2)
                acquire_lock
                start_rust_engine false false true
                return $?
                ;;
            3)
                acquire_lock
                build_rust_binary true false true
                refresh_runtime_state
                if (( ${#RUST_PIDS[@]} > 0 )) || [[ "$SYSTEMD_ACTIVE" == true ]]; then
                    local ans=""
                    if [[ "$SYSTEMD_ACTIVE" == true ]]; then
                        read -r -p "systemd service 'llm-proxy-rust' is active. Restart it with newly built binary? [Y/n]: " ans || return 0
                        if [[ ! "$ans" =~ ^[Nn]$ ]]; then
                            restart_systemd_service true preserve
                        fi
                    else
                        read -r -p "Rust proxy is running. Restart with newly built binary? [Y/n]: " ans || return 0
                        if [[ ! "$ans" =~ ^[Nn]$ ]]; then
                            local keep_dash="$RUST_HAS_DASH_GATE"
                            stop_all_services false
                            start_rust_engine "$keep_dash" false true
                        fi
                    fi
                fi
                return 0
                ;;
            4)
                acquire_lock
                start_dashboard_standalone false true
                return $?
                ;;
            5)
                acquire_lock
                refresh_runtime_state
                if [[ "$SYSTEMD_ACTIVE" == true ]]; then
                    stop_all_services true
                else
                    stop_all_services false
                fi
                return $?
                ;;
            6)
                print_status true
                ;;
            7)
                local log_pick=""
                read -r -p "Which log? [1] proxy.log (default)  [2] dashboard.log: " log_pick || true
                if [[ "$log_pick" == "2" ]]; then
                    view_logs dashboard 60
                else
                    view_logs proxy 60
                fi
                ;;
            8)
                run_test_suite all
                ;;
            9)
                acquire_lock
                build_rust_binary true false true true
                refresh_runtime_state
                if (( ${#RUST_PIDS[@]} > 0 )) || [[ "$SYSTEMD_ACTIVE" == true ]]; then
                    local ans=""
                    if [[ "$SYSTEMD_ACTIVE" == true ]]; then
                        read -r -p "systemd service 'llm-proxy-rust' is active. Restart it with memory-profiler binary? [Y/n]: " ans || return 0
                        if [[ ! "$ans" =~ ^[Nn]$ ]]; then
                            restart_systemd_service true true
                        fi
                    else
                        read -r -p "Rust proxy is running. Restart with memory-profiler binary? [Y/n]: " ans || return 0
                        if [[ ! "$ans" =~ ^[Nn]$ ]]; then
                            local keep_dash="$RUST_HAS_DASH_GATE"
                            stop_all_services false
                            start_rust_engine "$keep_dash" false true true
                        fi
                    fi
                fi
                return 0
                ;;
            0|q|Q|exit)
                return 0
                ;;
            *)
                warn "Invalid selection: '$choice'"
                ;;
        esac
    done
}

# ── CLI Command Dispatcher ───────────────────────────────────────────────────

usage() {
    cat <<EOF
Usage: ./start.sh [command] [options]

Interactive:
  ./start.sh                    Open interactive Control Center (in TTY) or show status
  ./start.sh menu               Force interactive Control Center

Primary Control:
  ./start.sh start [--replace] [--no-dash] [--idle-secs N]
                                Build (if needed) & start Rust Proxy (:$PROXY_PORT) + Lazy Dashboard (:$DASH_PORT)
  ./start.sh stop [--systemd]   Stop ALL active project services
  ./start.sh restart            Restart currently active engine (auto-rebuilds Rust if needed)
  ./start.sh status             Show unified Process/Port/Memory status
  ./start.sh health             Detailed status + live /health probe + recent logs
  ./start.sh build [rust] [--force] [--bench] [--mem-prof]
                                Build Rust release binary (-C target-cpu=native; --mem-prof logs RAM every 10m)
  ./start.sh switch <target>    Atomically switch to: rust | rust-no-dash | dashboard
  ./start.sh url                Print active dashboard URL & mode
  ./start.sh logs [proxy|dashboard] [lines|-f]
  ./start.sh test [rust|python|all]
                                Run Rust workspace & Dashboard verification tests

Subcommands:
  ./start.sh rust      {status|start|stop|restart|build} [--replace] [--no-dash] [--idle-secs N] [--bench]
  ./start.sh dashboard {status|start|stop|restart} [--replace]
EOF
}

handle_rust_cmd() {
    local sub="status"
    if [[ $# -gt 0 && "${1:-}" != -* ]]; then
        sub="$1"
        shift
    fi
    local replace=false no_dash=false force=false bench=false mem_prof="preserve"
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --replace) replace=true ;;
            --no-dash|--no-dash-gate) no_dash=true ;;
            --with-proxy) ;;
            --force) force=true ;;
            --bench) bench=true ;;
            --mem-prof) mem_prof=true ;;
            --idle-secs)
                shift
                DASH_IDLE_SECS="${1:-$DASH_IDLE_SECS}"
                ;;
            *)
                err "Unknown rust option: $1"
                exit 1
                ;;
        esac
        shift
    done

    case "$sub" in
        status)
            print_status false
            ;;
        build)
            acquire_lock
            build_rust_binary "$force" "$bench" false "$mem_prof"
            ;;
        start)
            acquire_lock
            local with_dash=true
            [[ "$no_dash" == true ]] && with_dash=false
            start_rust_engine "$with_dash" "$replace" false "$mem_prof"
            ;;
        stop)
            acquire_lock
            stop_all_services false
            ;;
        restart)
            acquire_lock
            refresh_runtime_state
            if [[ "$SYSTEMD_ACTIVE" == true ]]; then
                restart_systemd_service false "$mem_prof"
                return $?
            fi
            local with_dash=true
            [[ "$no_dash" == true ]] && with_dash=false
            start_rust_engine "$with_dash" true false "$mem_prof"
            ;;
        *)
            err "Unknown rust subcommand: $sub"
            exit 1
            ;;
    esac
}

handle_dashboard_cmd() {
    local sub="status"
    if [[ $# -gt 0 && "${1:-}" != -* ]]; then
        sub="$1"
        shift
    fi
    local replace=false
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --replace) replace=true ;;
            *)
                err "Unknown dashboard option: $1"
                exit 1
                ;;
        esac
        shift
    done

    case "$sub" in
        status)
            print_status false
            ;;
        start)
            acquire_lock
            start_dashboard_standalone "$replace" false
            ;;
        stop)
            acquire_lock
            stop_all_services false
            ;;
        restart)
            acquire_lock
            start_dashboard_standalone true false
            ;;
        *)
            err "Unknown dashboard subcommand: $sub"
            exit 1
            ;;
    esac
}

main() {
    if [[ $# -eq 0 ]]; then
        if is_interactive_tty; then
            run_interactive_menu
        else
            print_status false
        fi
        return $?
    fi

    local cmd="$1"
    shift

    case "$cmd" in
        menu)
            run_interactive_menu
            ;;
        status)
            print_status false
            ;;
        health)
            print_status true
            ;;
        help|-h|--help)
            usage
            ;;
        url)
            refresh_runtime_state
            if (( ${#RUST_PIDS[@]} > 0 )) && [[ "$RUST_HAS_DASH_GATE" == true ]]; then
                echo "http://localhost:$DASH_PORT (Rust Lazy On-Demand Gatekeeper)"
            elif (( ${#PY_DASH_STANDALONE_PIDS[@]} > 0 )); then
                echo "http://localhost:$DASH_PORT (Standalone Dashboard)"
            else
                echo "Dashboard not active. Start with: ./start.sh start"
                return 1
            fi
            ;;
        logs)
            view_logs "${1:-proxy}" "${2:-60}"
            ;;
        test)
            run_test_suite "${1:-all}"
            ;;
        start)
            handle_rust_cmd start "$@"
            ;;
        rust)
            handle_rust_cmd "$@"
            ;;
        dashboard)
            handle_dashboard_cmd "$@"
            ;;
        switch)
            local target="${1:-}"
            [[ -z "$target" ]] && { err "Usage: ./start.sh switch <rust|rust-no-dash|dashboard>"; exit 1; }
            acquire_lock
            case "$target" in
                rust)         start_rust_engine true true false ;;
                rust-no-dash) start_rust_engine false true false ;;
                dashboard)    start_dashboard_standalone true false ;;
                *) err "Unknown switch target: $target"; exit 1 ;;
            esac
            ;;
        stop)
            local stop_systemd=false
            for a in "$@"; do
                [[ "$a" == "--systemd" ]] && stop_systemd=true
            done
            acquire_lock
            stop_all_services "$stop_systemd"
            ;;
        restart)
            acquire_lock
            refresh_runtime_state
            if [[ "$SYSTEMD_ACTIVE" == true ]]; then
                restart_systemd_service false preserve
                return $?
            fi
            local cur
            cur=$(detect_current_mode)
            case "$cur" in
                rust-full)         start_rust_engine true true false ;;
                rust-proxy-only)   start_rust_engine false true false ;;
                python-dash-only)  start_dashboard_standalone true false ;;
                stopped)
                    warn "Nothing is currently running. Starting default Rust Proxy + Lazy Dashboard..."
                    start_rust_engine true false false
                    ;;
                *)
                    err "Conflicting processes active; run './start.sh stop' or './start.sh switch rust'."
                    exit 1
                    ;;
            esac
            ;;
        build)
            acquire_lock
            local force=false bench=false mem_prof=false
            if [[ $# -gt 0 && "${1:-}" == "rust" ]]; then
                shift
            fi
            for a in "$@"; do
                case "$a" in
                    --force) force=true ;;
                    --bench) bench=true ;;
                    --mem-prof) mem_prof=true ;;
                    *) err "Unknown build option: $a"; exit 1 ;;
                esac
            done
            build_rust_binary "$force" "$bench" false "$mem_prof"
            ;;
        proxy)
            local psub="${1:-status}"
            shift || true
            case "$psub" in
                start)   handle_rust_cmd start --no-dash "$@" ;;
                stop)    handle_rust_cmd stop "$@" ;;
                restart) handle_rust_cmd restart --no-dash "$@" ;;
                status)  print_status false ;;
                logs)    view_logs proxy "${1:-60}" ;;
                *)
                    err "Unknown proxy subcommand: $psub"
                    exit 1
                    ;;
            esac
            ;;
        *)
            err "Unknown command: $cmd"
            usage
            exit 1
            ;;
    esac
}

main "$@"
