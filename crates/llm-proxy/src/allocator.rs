use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

static CONFIGURED: AtomicBool = AtomicBool::new(false);
static TRIM_CALLS: AtomicU64 = AtomicU64::new(0);
static TRIM_RECLAIMED_CALLS: AtomicU64 = AtomicU64::new(0);

#[cfg(all(target_os = "linux", target_env = "gnu"))]
unsafe fn env_is_unset(name_nul: &[u8]) -> bool {
    libc::getenv(name_nul.as_ptr() as *const libc::c_char).is_null()
}

/// Apply low-RSS allocator defaults before `main` runs on Linux.
#[cfg(target_os = "linux")]
#[used]
#[link_section = ".init_array.00099"]
static EARLY_ALLOC_INIT: extern "C" fn() = early_linux_allocator_init;

#[cfg(target_os = "linux")]
extern "C" fn early_linux_allocator_init() {
    unsafe {
        let _ = libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
        apply_low_rss_defaults();
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
unsafe fn apply_low_rss_defaults() {
    // Respect explicit glibc env overrides (safe pre-main because we only call libc::getenv).
    // Strategy: lavish warm memory under active load for maximum speed, then deterministic
    // two-stage idle cleanup (PRAGMA shrink_memory + cache prune + malloc_trim(0)) when idle.
    if env_is_unset(b"MALLOC_ARENA_MAX\0") {
        // 1 arena per core on 4-core aarch64 -> zero cross-core lock contention under burst load.
        libc::mallopt(libc::M_ARENA_MAX, 4);
    }
    if env_is_unset(b"MALLOC_MMAP_THRESHOLD_\0") {
        // Keep <= 512 KiB buffers warm in user-space arenas during load (zero mmap/munmap/TLB
        // shootdown churn); >= 512 KiB payloads still direct-mmap/munmap straight to 0 RSS on drop.
        // Setting this also permanently disables glibc's dynamic 32 MiB threshold heuristic.
        libc::mallopt(libc::M_MMAP_THRESHOLD, 512 * 1024);
    }
    if env_is_unset(b"MALLOC_TRIM_THRESHOLD_\0") {
        // Avoid automatic brk/systrim syscalls during active bursts; idle cleanup runs malloc_trim(0).
        libc::mallopt(libc::M_TRIM_THRESHOLD, 1024 * 1024);
    }
    if env_is_unset(b"MALLOC_TOP_PAD_\0") {
        libc::mallopt(libc::M_TOP_PAD, 256 * 1024);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
unsafe fn apply_low_rss_defaults() {}

/// Configure the system allocator and Linux THP settings for minimal physical RSS.
pub fn configure_low_rss_allocator() {
    if CONFIGURED.swap(true, Ordering::AcqRel) {
        return;
    }
    #[cfg(target_os = "linux")]
    unsafe {
        let _ = libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }
    unsafe {
        apply_low_rss_defaults();
    }
}

/// Process-wide heap trim returning freed pages back to the OS kernel.
pub fn trim_unused_memory() -> bool {
    TRIM_CALLS.fetch_add(1, Ordering::Relaxed);
    let reclaimed = trim_unused_memory_impl();
    if reclaimed {
        TRIM_RECLAIMED_CALLS.fetch_add(1, Ordering::Relaxed);
    }
    reclaimed
}

pub fn trim_counters() -> (u64, u64) {
    (
        TRIM_CALLS.load(Ordering::Relaxed),
        TRIM_RECLAIMED_CALLS.load(Ordering::Relaxed),
    )
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn trim_unused_memory_impl() -> bool {
    unsafe { libc::malloc_trim(0) != 0 }
}

#[cfg(windows)]
fn trim_unused_memory_impl() -> bool {
    extern "system" {
        fn GetProcessHeap() -> *mut core::ffi::c_void;
        fn HeapCompact(h_heap: *mut core::ffi::c_void, dw_flags: u32) -> usize;
    }
    unsafe {
        let heap = GetProcessHeap();
        if heap.is_null() {
            return false;
        }
        HeapCompact(heap, 0) != 0
    }
}

#[cfg(all(not(all(target_os = "linux", target_env = "gnu")), not(windows)))]
fn trim_unused_memory_impl() -> bool {
    false
}

/// Spawn a lightweight two-stage post-burst idle memory cleaner.
///
/// While steady-idle (`cleanup_stage == 0`), this performs zero syscalls and zero allocations.
/// During active traffic (`active_reqs > 0 || queued_reqs > 0`), it never interferes with the
/// allocator or SQLite cache so the gateway runs at maximum speed.
/// After traffic returns to idle:
///   - Stage 1 (~30s idle): `PRAGMA shrink_memory`, prune expired auth failures / circuit
///     caches / closed waiters, then off-thread `malloc_trim(0)`.
///   - Stage 2 (~100s idle, after `reqwest`'s 90s `pool_idle_timeout`): second off-thread
///     `malloc_trim(0)` to return freed TLS/HTTP2 socket buffers to the OS kernel.
pub fn spawn_idle_memory_trimmer(
    state: Arc<crate::state::AppState>,
    shutdown_rx: oneshot::Receiver<()>,
) {
    spawn_idle_memory_trimmer_with_intervals(
        state,
        Duration::from_secs(15),
        Duration::from_secs(30),
        Duration::from_secs(100),
        shutdown_rx,
    );
}

fn spawn_idle_memory_trimmer_with_intervals(
    state: Arc<crate::state::AppState>,
    poll_interval: Duration,
    stage1_idle_delay: Duration,
    stage2_idle_delay: Duration,
    mut shutdown_rx: oneshot::Receiver<()>,
) {
    tokio::spawn(async move {
        let mut last_admitted: u64 = 0;
        let mut idle_since: Option<tokio::time::Instant> = None;
        let mut cleanup_stage: u8 = 0;

        loop {
            tokio::select! {
                _ = tokio::time::sleep(poll_interval) => {
                    if cleanup_stage != 0 {
                        state.router.sweep_closed_waiters();
                    }
                    let (active_reqs, queued_reqs, admitted_total) =
                        state.router.aggregate_limiter_counts();

                    if admitted_total != last_admitted {
                        last_admitted = admitted_total;
                        cleanup_stage = 2;
                        if active_reqs == 0 && queued_reqs == 0 {
                            idle_since = Some(tokio::time::Instant::now());
                        } else {
                            idle_since = None;
                        }
                        continue;
                    }

                    if active_reqs > 0 || queued_reqs > 0 {
                        idle_since = None;
                        if cleanup_stage == 0 {
                            cleanup_stage = 2;
                        }
                        continue;
                    }

                    if cleanup_stage == 0 {
                        idle_since = None;
                        continue;
                    }

                    let started_idle = *idle_since.get_or_insert_with(tokio::time::Instant::now);
                    let idle_elapsed = started_idle.elapsed();

                    if cleanup_stage == 2 && idle_elapsed >= stage1_idle_delay {
                        state.db_writer.shrink_memory().await;
                        state.authenticator.prune_expired_failures();
                        state.router.prune_expired_caches();
                        let (a2, q2, adm2) = state.router.aggregate_limiter_counts();
                        if a2 == 0 && q2 == 0 && adm2 == last_admitted {
                            let _ = tokio::task::spawn_blocking(trim_unused_memory).await;
                            cleanup_stage = 1;
                        } else {
                            if adm2 != last_admitted {
                                last_admitted = adm2;
                            }
                            idle_since = None;
                        }
                    } else if cleanup_stage == 1 && idle_elapsed >= stage2_idle_delay {
                        let (a2, q2, adm2) = state.router.aggregate_limiter_counts();
                        if a2 == 0 && q2 == 0 && adm2 == last_admitted {
                            let _ = tokio::task::spawn_blocking(trim_unused_memory).await;
                            cleanup_stage = 0;
                            idle_since = None;
                        } else if adm2 != last_admitted {
                            last_admitted = adm2;
                            cleanup_stage = 2;
                            idle_since = if a2 == 0 && q2 == 0 {
                                Some(tokio::time::Instant::now())
                            } else {
                                None
                            };
                        } else {
                            idle_since = None;
                        }
                    }
                }
                _ = &mut shutdown_rx => {
                    break;
                }
            }
        }
    });
}

#[derive(Debug, Clone, Default)]
pub struct AllocatorStatsSnapshot {
    pub arena_span_bytes: u64,
    pub used_arena_bytes: u64,
    pub free_arena_bytes: u64,
    pub free_chunks: u64,
    pub direct_mmap_bytes: u64,
    pub direct_mmap_blocks: u64,
    pub trim_calls: u64,
    pub trim_reclaimed_calls: u64,
}

impl AllocatorStatsSnapshot {
    pub fn total_live_bytes(&self) -> u64 {
        self.used_arena_bytes.saturating_add(self.direct_mmap_bytes)
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn collect_allocator_stats_impl(snap: &mut AllocatorStatsSnapshot) {
    use std::sync::OnceLock;
    type Mallinfo2Fn = unsafe extern "C" fn() -> libc::mallinfo2;
    static MALLINFO2: OnceLock<Option<Mallinfo2Fn>> = OnceLock::new();

    let mi2_fn = *MALLINFO2.get_or_init(|| unsafe {
        let sym = libc::dlsym(
            libc::RTLD_DEFAULT,
            b"mallinfo2\0".as_ptr() as *const libc::c_char,
        );
        if sym.is_null() {
            None
        } else {
            Some(std::mem::transmute::<*mut libc::c_void, Mallinfo2Fn>(sym))
        }
    });

    if let Some(f) = mi2_fn {
        let info = unsafe { f() };
        snap.arena_span_bytes = info.arena as u64;
        snap.used_arena_bytes = info.uordblks as u64;
        snap.free_arena_bytes = info.fordblks as u64;
        snap.free_chunks = info.ordblks as u64;
        snap.direct_mmap_bytes = info.hblkhd as u64;
        snap.direct_mmap_blocks = info.hblks as u64;
    } else {
        let info = unsafe { libc::mallinfo() };
        snap.arena_span_bytes = (info.arena as u32) as u64;
        snap.used_arena_bytes = (info.uordblks as u32) as u64;
        snap.free_arena_bytes = (info.fordblks as u32) as u64;
        snap.free_chunks = (info.ordblks as u32) as u64;
        snap.direct_mmap_bytes = (info.hblkhd as u32) as u64;
        snap.direct_mmap_blocks = (info.hblks as u32) as u64;
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn collect_allocator_stats_impl(_snap: &mut AllocatorStatsSnapshot) {}

pub fn collect_allocator_stats() -> AllocatorStatsSnapshot {
    let (trim_calls, trim_reclaimed_calls) = trim_counters();
    let mut snap = AllocatorStatsSnapshot {
        trim_calls,
        trim_reclaimed_calls,
        ..Default::default()
    };
    collect_allocator_stats_impl(&mut snap);
    snap
}

#[cfg(any(feature = "mem-prof", test))]
#[derive(Debug, Clone, Default)]
struct OsMemSummary {
    rss_kb: u64,
    hwm_kb: u64,
    dirty_kb: u64,
    thp_kb: u64,
    glibc_brk_kb: u64,
    anon_mmap_kb: u64,
    anon_virt_kb: u64,
    bin_libs_kb: u64,
    other_kb: u64,
    threads: u64,
    fds: u64,
}

#[cfg(all(any(feature = "mem-prof", test), target_os = "linux"))]
fn parse_kb_line(line: &str) -> u64 {
    line.split_whitespace()
        .nth(1)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

#[cfg(all(any(feature = "mem-prof", test), target_os = "linux"))]
fn collect_os_mem_summary(_alloc: &AllocatorStatsSnapshot) -> OsMemSummary {
    use std::fs;
    let mut os = OsMemSummary::default();

    if let Ok(status) = fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if line.starts_with("VmRSS:") {
                os.rss_kb = parse_kb_line(line);
            } else if line.starts_with("VmHWM:") {
                os.hwm_kb = parse_kb_line(line);
            } else if line.starts_with("Threads:") {
                os.threads = parse_kb_line(line);
            }
        }
    }

    if let Ok(rollup) = fs::read_to_string("/proc/self/smaps_rollup") {
        for line in rollup.lines() {
            if line.starts_with("Rss:") && os.rss_kb == 0 {
                os.rss_kb = parse_kb_line(line);
            } else if line.starts_with("Private_Dirty:") {
                os.dirty_kb = parse_kb_line(line);
            } else if line.starts_with("AnonHugePages:") {
                os.thp_kb = parse_kb_line(line);
            }
        }
    }

    if let Ok(smaps) = fs::read_to_string("/proc/self/smaps") {
        let mut cur_name = String::new();
        let mut cur_perms = String::new();
        let mut cur_size_kb = 0u64;
        let mut cur_rss_kb = 0u64;

        let flush = |name: &str, perms: &str, sz: u64, rss: u64, out: &mut OsMemSummary| {
            if name == "[heap]" {
                out.glibc_brk_kb += rss;
            } else if name.is_empty() || name == "[anon]" || name.starts_with("[anon:") {
                if perms != "---p" {
                    out.anon_mmap_kb += rss;
                    out.anon_virt_kb += sz;
                }
            } else if name.contains("llm-proxy") || name.contains(".so") {
                out.bin_libs_kb += rss;
            } else {
                out.other_kb += rss;
            }
        };

        for line in smaps.lines() {
            if let Some(first_dash) = line.find('-') {
                let prefix = &line[..first_dash];
                if !prefix.is_empty()
                    && prefix.bytes().all(|b| b.is_ascii_hexdigit())
                    && line.contains(':')
                    && line.split_whitespace().count() >= 5
                {
                    if !cur_perms.is_empty() {
                        flush(&cur_name, &cur_perms, cur_size_kb, cur_rss_kb, &mut os);
                    }
                    let mut parts = line.split_whitespace();
                    let _addr = parts.next();
                    cur_perms = parts.next().unwrap_or("").to_string();
                    let _off = parts.next();
                    let _dev = parts.next();
                    let _inode = parts.next();
                    cur_name = parts.collect::<Vec<_>>().join(" ");
                    cur_size_kb = 0;
                    cur_rss_kb = 0;
                    continue;
                }
            }
            if line.starts_with("Size:") {
                cur_size_kb = parse_kb_line(line);
            } else if line.starts_with("Rss:") {
                cur_rss_kb = parse_kb_line(line);
            }
        }
        if !cur_perms.is_empty() {
            flush(&cur_name, &cur_perms, cur_size_kb, cur_rss_kb, &mut os);
        }
    }

    if let Ok(entries) = fs::read_dir("/proc/self/fd") {
        os.fds = entries.count() as u64;
    }
    os
}

#[cfg(all(any(feature = "mem-prof", test), not(target_os = "linux")))]
fn collect_os_mem_summary(alloc: &AllocatorStatsSnapshot) -> OsMemSummary {
    OsMemSummary {
        glibc_brk_kb: alloc.arena_span_bytes / 1024,
        anon_mmap_kb: alloc.direct_mmap_bytes / 1024,
        anon_virt_kb: alloc.direct_mmap_bytes / 1024,
        ..Default::default()
    }
}

#[cfg(any(feature = "mem-prof", test))]
fn mb_from_kb(kb: u64) -> f64 {
    kb as f64 / 1024.0
}

#[cfg(any(feature = "mem-prof", test))]
fn mb_from_bytes(b: u64) -> f64 {
    b as f64 / (1024.0 * 1024.0)
}

#[cfg(any(feature = "mem-prof", test))]
pub fn format_memory_report(state: &crate::state::AppState, reason: &str) -> [String; 3] {
    let alloc = collect_allocator_stats();
    let os = collect_os_mem_summary(&alloc);
    let uptime_s = state.started_at.elapsed().as_secs();
    let (active_reqs, queued_reqs, admitted_total) = state.router.aggregate_limiter_counts();
    let (routes_cnt, rr_keys, unsupported_cache) = state.router.memory_counts();
    let budget_buckets = state.budget.bucket_count();
    let auth_fail_entries = state.authenticator.failure_entries_count();
    let load_cache_models = state.load_monitor.cached_models_count();
    let raw_enabled = state.raw_inspector.is_enabled();
    let raw_subs = state.raw_inspector.subscriber_count();

    let l1 = format!(
        "[mem-prof] [1/3 OS] reason={reason} uptime={uptime_s}s rss={:.2}MB hwm={:.2}MB dirty={:.2}MB thp={:.2}MB | vma_rss: glibc_brk={:.2}MB anon_mmap={:.2}MB(virt={:.2}MB) bin_libs={:.2}MB other={:.2}MB | threads={} fds={}",
        mb_from_kb(os.rss_kb),
        mb_from_kb(os.hwm_kb),
        mb_from_kb(os.dirty_kb),
        mb_from_kb(os.thp_kb),
        mb_from_kb(os.glibc_brk_kb),
        mb_from_kb(os.anon_mmap_kb),
        mb_from_kb(os.anon_virt_kb),
        mb_from_kb(os.bin_libs_kb),
        mb_from_kb(os.other_kb),
        os.threads,
        os.fds,
    );

    let l2 = format!(
        "[mem-prof] [2/3 ALLOC] allocator=system-glibc total_live={:.2}MB used_arena={:.2}MB free_arena={:.2}MB arena_span={:.2}MB direct_mmap={:.2}MB(blocks={}) free_chunks={} trims={}(reclaimed={})",
        mb_from_bytes(alloc.total_live_bytes()),
        mb_from_bytes(alloc.used_arena_bytes),
        mb_from_bytes(alloc.free_arena_bytes),
        mb_from_bytes(alloc.arena_span_bytes),
        mb_from_bytes(alloc.direct_mmap_bytes),
        alloc.direct_mmap_blocks,
        alloc.free_chunks,
        alloc.trim_calls,
        alloc.trim_reclaimed_calls,
    );

    let l3 = format!(
        "[mem-prof] [3/3 APP] active_reqs={active_reqs} queued_reqs={queued_reqs} admitted_total={admitted_total} routes={routes_cnt}(rr_keys={rr_keys},unsupported_cache={unsupported_cache}) budget_buckets={budget_buckets} auth_fail_entries={auth_fail_entries} load_cache_models={load_cache_models} raw_log_enabled={raw_enabled}(subs={raw_subs})",
    );

    [l1, l2, l3]
}

#[cfg(feature = "mem-prof")]
pub fn log_memory_snapshot(state: &crate::state::AppState, reason: &str) {
    for line in format_memory_report(state, reason) {
        state.tlog(&line);
    }
}

#[cfg(feature = "mem-prof")]
pub fn spawn_memory_profiler(
    state: Arc<crate::state::AppState>,
    interval_secs: u64,
    mut shutdown_rx: oneshot::Receiver<()>,
) {
    if interval_secs == 0 {
        return;
    }
    let period = Duration::from_secs(interval_secs);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(period) => {
                    log_memory_snapshot(&state, "periodic");
                }
                _ = &mut shutdown_rx => {
                    log_memory_snapshot(&state, "shutdown");
                    break;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::ProxyAuthenticator;
    use crate::budget::RollingTokenBudget;
    use crate::db_writer::TelemetryDbWriter;
    use crate::inspector::RawInspector;
    use crate::load_monitor::ServerLoadMonitor;
    use crate::router::ModelRouter;
    use crate::secrets::global_scrubber;
    use crate::state::{AppState, ProxyLogger};
    use parking_lot::RwLock;
    use proxy_types::ModelMapping;
    use reqwest::Client;
    use std::fs;

    fn build_test_state(tag: &str) -> (Arc<AppState>, std::path::PathBuf) {
        let tmp_dir = std::env::temp_dir().join(format!(
            "llm_proxy_alloc_test_{tag}_{}",
            std::process::id()
        ));
        let _ = fs::create_dir_all(&tmp_dir);
        let db_path = tmp_dir.join("telemetry.db");
        let _ = fs::remove_file(&db_path);

        let router = Arc::new(ModelRouter::new(None, None));
        let auth = Arc::new(ProxyAuthenticator::new(None));
        let budget = RollingTokenBudget::new(1000, None, None);
        let db_writer = Arc::new(TelemetryDbWriter::start(&db_path).unwrap());
        let client = Client::new();
        let load_monitor =
            ServerLoadMonitor::with_client(None, ModelMapping::default(), client.clone());
        let raw_inspector = RawInspector::new(
            tmp_dir.join("payloads.jsonl"),
            tmp_dir.clone(),
            Arc::clone(global_scrubber()),
        );
        let logger = ProxyLogger::new(None, Arc::clone(global_scrubber()));

        let state = AppState::new(
            router,
            auth,
            budget,
            db_writer,
            db_path,
            load_monitor,
            Arc::new(RwLock::new(ModelMapping::default())),
            client,
            raw_inspector,
            logger,
            "https://example.com/v1".to_string(),
            tmp_dir.clone(),
        );
        (state, tmp_dir)
    }

    #[test]
    fn test_configure_trim_and_collect_allocator_stats() {
        configure_low_rss_allocator();
        configure_low_rss_allocator(); // idempotent

        let before = collect_allocator_stats().trim_calls;
        let _ = trim_unused_memory();
        let after = collect_allocator_stats();
        assert!(after.trim_calls > before);
        assert!(after.total_live_bytes() >= after.used_arena_bytes);
    }

    #[test]
    fn test_format_memory_report_three_lines() {
        let (state, tmp_dir) = build_test_state("report");
        let lines = format_memory_report(&state, "unit_test");
        assert!(lines[0].starts_with("[mem-prof] [1/3 OS] reason=unit_test"));
        assert!(lines[1].starts_with("[mem-prof] [2/3 ALLOC] allocator=system-glibc"));
        assert!(lines[2].starts_with("[mem-prof] [3/3 APP]"));
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn test_idle_memory_trimmer_triggers_twice_after_admission() {
        let (state, tmp_dir) = build_test_state("trimmer");
        let before = trim_counters().0;

        // Simulate admitting a request and completing it
        let chain = state.router.resolve_chain(Some("test-model"));
        let admitted = state.router.select_admission_route(chain);
        assert!(admitted.is_some());
        drop(admitted);

        let (tx, rx) = oneshot::channel();
        spawn_idle_memory_trimmer_with_intervals(
            Arc::clone(&state),
            Duration::from_millis(20),
            Duration::from_millis(25),
            Duration::from_millis(60),
            rx,
        );

        // Wait enough time for both post-burst trims to fire
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while trim_counters().0 < before + 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let after = trim_counters().0;
        let _ = tx.send(());
        let _ = fs::remove_dir_all(&tmp_dir);

        assert!(
            after >= before + 2,
            "expected at least 2 post-burst trims, before={before}, after={after}"
        );
    }
}
