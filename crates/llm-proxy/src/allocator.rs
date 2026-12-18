use core::ffi::{c_char, c_int, c_long, c_void};
use serde_json::Value;
use std::ffi::CStr;
use std::sync::atomic::{AtomicBool, Ordering};

static CONFIGURED: AtomicBool = AtomicBool::new(false);

// Exact mimalloc v3 option indices from libmimalloc-sys 0.1.49 (v3/include/mimalloc.h:437-487)
const MI_OPTION_ARENA_EAGER_COMMIT: c_int = 4;
const MI_OPTION_PURGE_DECOMMITS: c_int = 5;
const MI_OPTION_PURGE_DELAY: c_int = 15;
#[cfg(test)]
const MI_OPTION_OS_TAG: c_int = 18;
const MI_OPTION_ARENA_RESERVE: c_int = 23;
const MI_OPTION_PAGE_RECLAIM_ON_FREE: c_int = 35;
const MI_OPTION_PAGE_FULL_RETAIN: c_int = 36;
#[cfg(test)]
const MI_OPTION_PAGE_MAX_CANDIDATES: c_int = 37;
const MI_OPTION_ALLOW_THP: c_int = 43;
const MI_OPTION_MINIMAL_PURGE_SIZE: c_int = 44;

extern "C" {
    #[cfg(test)]
    fn mi_option_get(option: c_int) -> c_long;
    fn mi_option_set_default(option: c_int, value: c_long);
    #[cfg(test)]
    fn mi_option_set(option: c_int, value: c_long);
    #[allow(dead_code)]
    fn mi_collect(force: bool);
    fn mi_process_info(
        elapsed_msecs: *mut usize,
        user_msecs: *mut usize,
        system_msecs: *mut usize,
        current_rss: *mut usize,
        peak_rss: *mut usize,
        current_commit: *mut usize,
        peak_commit: *mut usize,
        page_faults: *mut usize,
    );
    fn mi_stats_get_json(buf_size: usize, buf: *mut c_char) -> *mut c_char;
}

/// Apply low-RSS mimalloc defaults before _mi_auto_process_init runs on Linux.
#[cfg(target_os = "linux")]
#[used]
#[link_section = ".init_array.00099"]
static EARLY_ALLOC_INIT: extern "C" fn() = early_linux_allocator_init;

#[cfg(target_os = "linux")]
extern "C" fn early_linux_allocator_init() {
    unsafe {
        let _ = libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
        apply_mimalloc_defaults();
    }
}

unsafe fn apply_mimalloc_defaults() {
    // Respect explicit MIMALLOC_* env vars by using mi_option_set_default
    mi_option_set_default(MI_OPTION_ALLOW_THP, 0);
    mi_option_set_default(MI_OPTION_ARENA_EAGER_COMMIT, 0);
    mi_option_set_default(MI_OPTION_PURGE_DECOMMITS, 1);
    mi_option_set_default(MI_OPTION_ARENA_RESERVE, 64 * 1024); // 64 MiB in KiB (down from 1 GiB)
    mi_option_set_default(MI_OPTION_MINIMAL_PURGE_SIZE, 64); // 64 KiB single-slice purge (down from 2048 KiB)
    mi_option_set_default(MI_OPTION_PURGE_DELAY, 10); // 10 ms (down from 1000 ms)
    mi_option_set_default(MI_OPTION_PAGE_FULL_RETAIN, 0); // 0 retained empty pages per size class
    mi_option_set_default(MI_OPTION_PAGE_RECLAIM_ON_FREE, 1); // reclaim abandoned pages across threads on free
}

/// Configure mimalloc and Linux THP settings for minimal physical RSS.
pub fn configure_low_rss_allocator() {
    if CONFIGURED.swap(true, Ordering::AcqRel) {
        return;
    }
    #[cfg(target_os = "linux")]
    unsafe {
        let _ = libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }
    unsafe {
        apply_mimalloc_defaults();
    }
}

#[derive(Debug, Clone, Default)]
pub struct MimallocStatsSnapshot {
    pub committed_current: u64,
    pub committed_peak: u64,
    pub reserved_current: u64,
    pub page_committed_current: u64,
    pub pages_current: u64,
    pub pages_abandoned_current: u64,
    pub theaps_current: u64,
    pub arenas_total: u64,
    pub purged_total: u64,
    pub purge_calls: u64,
    pub rss_current: u64,
    pub rss_peak: u64,
}

fn json_u64_current(v: &Value, key: &str) -> u64 {
    v.get(key)
        .and_then(|obj| obj.get("current"))
        .and_then(|x| x.as_u64().or_else(|| x.as_i64().map(|n| n.max(0) as u64)))
        .unwrap_or(0)
}

fn json_u64_peak(v: &Value, key: &str) -> u64 {
    v.get(key)
        .and_then(|obj| obj.get("peak"))
        .and_then(|x| x.as_u64().or_else(|| x.as_i64().map(|n| n.max(0) as u64)))
        .unwrap_or(0)
}

fn json_u64_scalar(v: &Value, key: &str) -> u64 {
    v.get(key)
        .and_then(|x| x.as_u64().or_else(|| x.as_i64().map(|n| n.max(0) as u64)))
        .unwrap_or(0)
}

pub fn collect_mimalloc_stats() -> MimallocStatsSnapshot {
    let mut snap = MimallocStatsSnapshot::default();
    let mut current_rss: usize = 0;
    let mut peak_rss: usize = 0;
    let mut current_commit: usize = 0;
    let mut peak_commit: usize = 0;
    unsafe {
        mi_process_info(
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut current_rss,
            &mut peak_rss,
            &mut current_commit,
            &mut peak_commit,
            std::ptr::null_mut(),
        );
    }
    snap.rss_current = current_rss as u64;
    snap.rss_peak = peak_rss as u64;
    snap.committed_current = current_commit as u64;
    snap.committed_peak = peak_commit as u64;

    unsafe {
        let json_ptr = mi_stats_get_json(0, std::ptr::null_mut());
        if !json_ptr.is_null() {
            if let Ok(text) = CStr::from_ptr(json_ptr).to_str() {
                if let Ok(val) = serde_json::from_str::<Value>(text) {
                    if let Some(proc_obj) = val.get("process") {
                        let rc = json_u64_scalar(proc_obj, "rss_current");
                        let rp = json_u64_scalar(proc_obj, "rss_peak");
                        if rc > 0 {
                            snap.rss_current = rc;
                        }
                        if rp > 0 {
                            snap.rss_peak = rp;
                        }
                    }
                    let cc = json_u64_current(&val, "committed");
                    let cp = json_u64_peak(&val, "committed");
                    if cc > 0 {
                        snap.committed_current = cc;
                    }
                    if cp > 0 {
                        snap.committed_peak = cp;
                    }
                    snap.reserved_current = json_u64_current(&val, "reserved");
                    snap.page_committed_current = json_u64_current(&val, "page_committed");
                    snap.pages_current = json_u64_current(&val, "pages");
                    snap.pages_abandoned_current = json_u64_current(&val, "pages_abandoned");
                    snap.theaps_current = json_u64_current(&val, "theaps");
                    snap.arenas_total = json_u64_scalar(&val, "arena_count");
                    snap.purged_total = json_u64_scalar(&val, "purged");
                    snap.purge_calls = json_u64_scalar(&val, "purge_calls");
                }
            }
            libmimalloc_sys::mi_free(json_ptr as *mut c_void);
        }
    }
    snap
}

#[cfg(any(feature = "mem-prof", test))]
#[derive(Debug, Clone, Default)]
struct OsMemSummary {
    rss_kb: u64,
    hwm_kb: u64,
    dirty_kb: u64,
    thp_kb: u64,
    mimalloc_rss_kb: u64,
    mimalloc_virt_kb: u64,
    glibc_heap_kb: u64,
    stacks_anon_kb: u64,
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
fn collect_os_mem_summary(_mi: &MimallocStatsSnapshot) -> OsMemSummary {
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
        let mut prev_guard = false;

        let flush = |name: &str,
                     perms: &str,
                     sz: u64,
                     rss: u64,
                     was_guard: bool,
                     out: &mut OsMemSummary| {
            if name == "[anon:mimalloc]" {
                out.mimalloc_rss_kb += rss;
                out.mimalloc_virt_kb += sz;
            } else if name == "[heap]" {
                out.glibc_heap_kb += rss;
            } else if name.is_empty() || name == "[anon]" {
                if perms != "---p" {
                    let _ = was_guard;
                    out.stacks_anon_kb += rss;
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
                        flush(
                            &cur_name,
                            &cur_perms,
                            cur_size_kb,
                            cur_rss_kb,
                            prev_guard,
                            &mut os,
                        );
                        prev_guard = cur_perms == "---p";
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
            flush(
                &cur_name,
                &cur_perms,
                cur_size_kb,
                cur_rss_kb,
                prev_guard,
                &mut os,
            );
        }
    }

    if let Ok(entries) = fs::read_dir("/proc/self/fd") {
        os.fds = entries.count() as u64;
    }
    os
}

#[cfg(all(any(feature = "mem-prof", test), not(target_os = "linux")))]
fn collect_os_mem_summary(mi: &MimallocStatsSnapshot) -> OsMemSummary {
    OsMemSummary {
        rss_kb: mi.rss_current / 1024,
        hwm_kb: mi.rss_peak / 1024,
        dirty_kb: mi.committed_current / 1024,
        mimalloc_rss_kb: mi.committed_current / 1024,
        mimalloc_virt_kb: mi.reserved_current / 1024,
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
    let mi = collect_mimalloc_stats();
    let os = collect_os_mem_summary(&mi);
    let uptime_s = state.started_at.elapsed().as_secs();
    let (active_reqs, queued_reqs, admitted_total) = state.router.aggregate_limiter_counts();
    let (routes_cnt, rr_keys, unsupported_cache) = state.router.memory_counts();
    let budget_buckets = state.budget.bucket_count();
    let auth_fail_entries = state.authenticator.failure_entries_count();
    let load_cache_models = state.load_monitor.cached_models_count();
    let raw_enabled = state.raw_inspector.is_enabled();
    let raw_subs = state.raw_inspector.subscriber_count();

    let l1 = format!(
        "[mem-prof] [1/3 OS] reason={reason} uptime={uptime_s}s rss={:.2}MB hwm={:.2}MB dirty={:.2}MB thp={:.2}MB | vma_rss: mimalloc={:.2}MB(virt={:.2}MB) glibc_heap={:.2}MB stacks_anon={:.2}MB bin_libs={:.2}MB other={:.2}MB | threads={} fds={}",
        mb_from_kb(os.rss_kb),
        mb_from_kb(os.hwm_kb),
        mb_from_kb(os.dirty_kb),
        mb_from_kb(os.thp_kb),
        mb_from_kb(os.mimalloc_rss_kb),
        mb_from_kb(os.mimalloc_virt_kb),
        mb_from_kb(os.glibc_heap_kb),
        mb_from_kb(os.stacks_anon_kb),
        mb_from_kb(os.bin_libs_kb),
        mb_from_kb(os.other_kb),
        os.threads,
        os.fds,
    );

    let l2 = format!(
        "[mem-prof] [2/3 MIMALLOC] committed={:.2}MB(peak={:.2}MB) reserved={:.2}MB page_committed={:.2}MB pages={}(abandoned={}) theaps={} arenas={} purged_total={:.2}MB(calls={})",
        mb_from_bytes(mi.committed_current),
        mb_from_bytes(mi.committed_peak),
        mb_from_bytes(mi.reserved_current),
        mb_from_bytes(mi.page_committed_current),
        mi.pages_current,
        mi.pages_abandoned_current,
        mi.theaps_current,
        mi.arenas_total,
        mb_from_bytes(mi.purged_total),
        mi.purge_calls,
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
    state: std::sync::Arc<crate::state::AppState>,
    interval_secs: u64,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) {
    if interval_secs == 0 {
        return;
    }
    let period = std::time::Duration::from_secs(interval_secs);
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
    use std::sync::Arc;

    #[test]
    fn test_mimalloc_option_sentinels_and_low_rss_defaults() {
        unsafe {
            assert_eq!(mi_option_get(MI_OPTION_OS_TAG), 100);
            assert_eq!(mi_option_get(MI_OPTION_PAGE_MAX_CANDIDATES), 4);
        }

        configure_low_rss_allocator();
        unsafe {
            // Re-assert via mi_option_set_default semantics on uninitialized/defaulted options
            let _ = mi_option_set as unsafe extern "C" fn(c_int, c_long);
            assert_eq!(mi_option_get(MI_OPTION_ALLOW_THP), 0);
            assert_eq!(mi_option_get(MI_OPTION_ARENA_EAGER_COMMIT), 0);
            assert_eq!(mi_option_get(MI_OPTION_PURGE_DECOMMITS), 1);
            assert_eq!(mi_option_get(MI_OPTION_ARENA_RESERVE), 64 * 1024);
            assert_eq!(mi_option_get(MI_OPTION_MINIMAL_PURGE_SIZE), 64);
            assert_eq!(mi_option_get(MI_OPTION_PURGE_DELAY), 10);
            assert_eq!(mi_option_get(MI_OPTION_PAGE_FULL_RETAIN), 0);
            assert_eq!(mi_option_get(MI_OPTION_PAGE_RECLAIM_ON_FREE), 1);
        }
    }

    #[test]
    fn test_collect_mimalloc_stats_returns_live_snapshot() {
        let _alloc_box = Box::new([42u8; 4096]);
        let snap = collect_mimalloc_stats();
        assert!(snap.rss_current > 0 || snap.committed_current > 0 || snap.pages_current > 0);
    }

    #[test]
    fn test_format_memory_report_three_lines() {
        let tmp_dir = std::env::temp_dir().join(format!("llm_proxy_memprof_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp_dir);
        let db_path = tmp_dir.join("telemetry.db");
        let _ = fs::remove_file(&db_path);

        let router = Arc::new(ModelRouter::new(None, None));
        let auth = Arc::new(ProxyAuthenticator::new(None));
        let budget = RollingTokenBudget::new(1000, None, None);
        let db_writer = Arc::new(TelemetryDbWriter::start(&db_path).unwrap());
        let client = Client::new();
        let load_monitor = ServerLoadMonitor::with_client(None, ModelMapping::default(), client.clone());
        let raw_inspector = RawInspector::new(tmp_dir.join("payloads.jsonl"), tmp_dir.clone(), Arc::clone(global_scrubber()));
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

        let lines = format_memory_report(&state, "unit_test");
        assert!(lines[0].starts_with("[mem-prof] [1/3 OS] reason=unit_test"));
        assert!(lines[1].starts_with("[mem-prof] [2/3 MIMALLOC]"));
        assert!(lines[2].starts_with("[mem-prof] [3/3 APP]"));

        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
