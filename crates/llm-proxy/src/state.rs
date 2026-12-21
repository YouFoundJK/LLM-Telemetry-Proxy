use crate::auth::ProxyAuthenticator;
use crate::budget::RollingTokenBudget;
use crate::db_writer::TelemetryDbWriter;
use crate::inspector::RawInspector;
use crate::load_monitor::ServerLoadMonitor;
use crate::router::ModelRouter;
use crate::secrets::{global_scrubber, SecretScrubber};
use chrono::Local;
use parking_lot::{Mutex, RwLock};
use proxy_types::ModelMapping;
use reqwest::Client;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

pub struct ProxyLogger {
    log_path: Option<PathBuf>,
    file: Mutex<Option<File>>,
    scrubber: Arc<SecretScrubber>,
    echo_stderr: bool,
}

#[cfg(unix)]
fn stderr_matches_file(opened: &Option<File>) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Some(f) = opened else {
        return false;
    };
    let Ok(file_meta) = f.metadata() else {
        return false;
    };
    let stderr_meta = fs::metadata("/dev/stderr").or_else(|_| fs::metadata("/proc/self/fd/2"));
    match stderr_meta {
        Ok(sm) => sm.dev() == file_meta.dev() && sm.ino() == file_meta.ino(),
        Err(_) => false,
    }
}

#[cfg(windows)]
fn stderr_matches_file(opened: &Option<File>) -> bool {
    use std::os::windows::io::AsRawHandle;
    #[repr(C)]
    struct ByHandleFileInfo {
        file_attributes: u32,
        creation_time: [u32; 2],
        last_access_time: [u32; 2],
        last_write_time: [u32; 2],
        volume_serial_number: u32,
        file_size_high: u32,
        file_size_low: u32,
        number_of_links: u32,
        file_index_high: u32,
        file_index_low: u32,
    }
    extern "system" {
        fn GetStdHandle(std_handle: u32) -> isize;
        fn GetFileInformationByHandle(
            file: isize,
            file_information: *mut ByHandleFileInfo,
        ) -> i32;
    }
    const STD_ERROR_HANDLE: u32 = (-12i32) as u32;
    let Some(f) = opened else {
        return false;
    };
    let mut std_info = std::mem::MaybeUninit::<ByHandleFileInfo>::zeroed();
    let mut file_info = std::mem::MaybeUninit::<ByHandleFileInfo>::zeroed();
    unsafe {
        let std_h = GetStdHandle(STD_ERROR_HANDLE);
        if std_h == 0 || std_h == -1 {
            return false;
        }
        if GetFileInformationByHandle(std_h, std_info.as_mut_ptr()) == 0 {
            return false;
        }
        if GetFileInformationByHandle(f.as_raw_handle() as isize, file_info.as_mut_ptr()) == 0 {
            return false;
        }
        let s = std_info.assume_init();
        let fi = file_info.assume_init();
        s.volume_serial_number == fi.volume_serial_number
            && s.file_index_high == fi.file_index_high
            && s.file_index_low == fi.file_index_low
    }
}

#[cfg(all(not(unix), not(windows)))]
fn stderr_matches_file(_opened: &Option<File>) -> bool {
    false
}

impl ProxyLogger {
    pub fn new(log_path: Option<PathBuf>, scrubber: Arc<SecretScrubber>) -> Arc<Self> {
        let opened = log_path.as_ref().and_then(|p| {
            if let Some(parent) = p.parent() {
                let _ = fs::create_dir_all(parent);
            }
            OpenOptions::new().create(true).append(true).open(p).ok()
        });
        let echo_stderr = !stderr_matches_file(&opened);
        Arc::new(Self {
            log_path,
            file: Mutex::new(opened),
            scrubber,
            echo_stderr,
        })
    }

    pub fn tlog(&self, msg: &str) {
        let scrubbed = self.scrubber.redact_secrets(msg);
        let ts = Local::now().format("%Y-%m-%d %H:%M:%S");
        let line = format!("[{ts}] {scrubbed}");
        let mut guard = self.file.lock();
        if self.echo_stderr || guard.is_none() {
            eprintln!("{line}");
        }
        if let Some(ref mut f) = *guard {
            let _ = writeln!(f, "{line}");
        }
    }

    pub fn log_path(&self) -> Option<&PathBuf> {
        self.log_path.as_ref()
    }

    pub fn clear_log_file(&self) -> Result<(), String> {
        let ts = Local::now().format("%Y-%m-%d %H:%M:%S");
        let banner = format!("=== Log cleared at {ts} ===\n");
        let mut guard = self.file.lock();
        if let Some(ref mut f) = *guard {
            if f.set_len(0).is_ok()
                && f.seek(SeekFrom::Start(0)).is_ok()
                && f.write_all(banner.as_bytes()).is_ok()
            {
                let _ = f.flush();
                return Ok(());
            }
        }
        // Fallback (e.g. Windows handle opened with FILE_APPEND_DATA via .append(true)):
        // drop the append-only handle, truncate cleanly, and reopen for append.
        *guard = None;
        if let Some(ref p) = self.log_path {
            {
                let mut trunc_f = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(p)
                    .map_err(|e| format!("Failed truncating log file: {e}"))?;
                trunc_f
                    .write_all(banner.as_bytes())
                    .map_err(|e| format!("Failed writing log header: {e}"))?;
                let _ = trunc_f.flush();
            }
            *guard = OpenOptions::new().create(true).append(true).open(p).ok();
        }
        Ok(())
    }
}

pub struct AppState {
    pub router: Arc<ModelRouter>,
    pub authenticator: Arc<ProxyAuthenticator>,
    pub scrubber: Arc<SecretScrubber>,
    pub budget: Arc<RollingTokenBudget>,
    pub db_writer: Arc<TelemetryDbWriter>,
    pub db_path: PathBuf,
    pub load_monitor: Arc<ServerLoadMonitor>,
    pub mapping: Arc<RwLock<ModelMapping>>,
    mapping_last_check_ms: AtomicU64,
    pub http_client: Client,
    pub raw_inspector: Arc<RawInspector>,
    pub logger: Arc<ProxyLogger>,
    pub default_upstream: String,
    pub repo_root: PathBuf,
    pub started_at: Instant,
}

impl AppState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        router: Arc<ModelRouter>,
        authenticator: Arc<ProxyAuthenticator>,
        budget: Arc<RollingTokenBudget>,
        db_writer: Arc<TelemetryDbWriter>,
        db_path: PathBuf,
        load_monitor: Arc<ServerLoadMonitor>,
        mapping: Arc<RwLock<ModelMapping>>,
        http_client: Client,
        raw_inspector: Arc<RawInspector>,
        logger: Arc<ProxyLogger>,
        default_upstream: String,
        repo_root: PathBuf,
    ) -> Arc<Self> {
        Arc::new(Self {
            router,
            authenticator,
            scrubber: Arc::clone(global_scrubber()),
            budget,
            db_writer,
            db_path,
            load_monitor,
            mapping,
            mapping_last_check_ms: AtomicU64::new(0),
            http_client,
            raw_inspector,
            logger,
            default_upstream,
            repo_root,
            started_at: Instant::now(),
        })
    }

    pub fn tlog(&self, msg: &str) {
        self.logger.tlog(msg);
    }

    pub fn canonical_model(&self, raw: Option<&str>) -> String {
        let now_ms = (self.started_at.elapsed().as_millis() as u64).saturating_add(1);
        let last_ms = self.mapping_last_check_ms.load(Ordering::Relaxed);
        if last_ms == 0 || now_ms.saturating_sub(last_ms) >= 5_000 {
            let has_path = self.mapping.read().has_path();
            if has_path {
                if let Some(mut mw) = self.mapping.try_write() {
                    self.mapping_last_check_ms.store(now_ms, Ordering::Release);
                    mw.reload_if_changed();
                }
            } else {
                self.mapping_last_check_ms.store(now_ms, Ordering::Release);
            }
        }
        self.mapping.read().resolve(raw, None, "Unknown")
    }

    #[allow(clippy::too_many_arguments)]
    pub fn emit_telemetry_records(
        &self,
        write_api_call: bool,
        req_id: &str,
        path: &str,
        method: &str,
        call_type: proxy_types::CallType,
        model: Option<&str>,
        client_ip: &str,
        req_headers: &http::HeaderMap,
        payload_obj: Option<&serde_json::Value>,
        status_code: Option<u16>,
        resp_headers: &http::HeaderMap,
        is_stream: bool,
        ttfb_ms: Option<f64>,
        total_ms: f64,
        tokens_per_s: Option<f64>,
        input_tokens: Option<i64>,
        output_tokens: Option<i64>,
        reasoning_tokens: Option<i64>,
        content_text: Option<&str>,
        reasoning_text: Option<&str>,
        tool_calls: Option<&serde_json::Value>,
        raw_resp_json: Option<&serde_json::Value>,
        error: Option<&str>,
        route_name: Option<&str>,
        upstream_url: &str,
        server_running: Option<f64>,
        server_tok_s: Option<f64>,
        server_model: Option<&str>,
        retries_attempted: u32,
        absorbed_429: i64,
        logged_flag: i64,
        req_seq: u64,
    ) {
        let clean_err = error.map(|s| self.scrubber.redact_secrets(s).into_owned());
        let clean_ep = self.scrubber.redact_secrets(path).into_owned();
        let clean_up = self.scrubber.redact_secrets(upstream_url).into_owned();
        let canon_model = self.canonical_model(model);
        let ts = proxy_types::utc_iso_now();

        if write_api_call {
            self.db_writer.send_api_call(proxy_types::ApiCallRecord {
                timestamp: ts.clone(),
                model: canon_model.clone(),
                endpoint: clean_ep.clone(),
                input_tokens,
                output_tokens,
                ttfb_ms,
                total_ms: Some(total_ms),
                tokens_per_s,
                server_running,
                server_tok_s,
                server_model: server_model.map(ToString::to_string),
                status_code: status_code.map(|s| s as i64),
                error: clean_err.clone(),
                call_type: call_type.as_str().to_string(),
                calls_count: 1,
                route_name: route_name.map(ToString::to_string),
                upstream_url: Some(clean_up.clone()),
                retries_attempted: retries_attempted as i64,
                absorbed_429,
            });
        }

        self.db_writer.send_proxy_call(proxy_types::ProxyCallRecord {
            timestamp: ts,
            endpoint: clean_ep,
            method: method.to_string(),
            call_type: call_type.as_str().to_string(),
            model: canon_model,
            status_code: status_code.map(|s| s as i64),
            error: clean_err.clone(),
            logged: logged_flag,
            ttfb_ms,
            total_ms: Some(total_ms),
            calls_count: 1,
            route_name: route_name.map(ToString::to_string),
            upstream_url: Some(clean_up),
            retries_attempted: retries_attempted as i64,
            absorbed_429,
        });

        if write_api_call && self.raw_inspector.is_enabled() {
            let rec = self.raw_inspector.make_completed_record(
                req_id,
                path,
                method,
                call_type.as_str(),
                model,
                client_ip,
                req_headers,
                payload_obj,
                status_code,
                resp_headers,
                is_stream,
                ttfb_ms,
                Some(total_ms),
                tokens_per_s,
                input_tokens,
                output_tokens,
                reasoning_tokens,
                content_text,
                reasoning_text,
                tool_calls,
                raw_resp_json,
                clean_err.as_deref(),
                req_seq,
            );
            self.raw_inspector.emit_completed(rec);
        }
    }
}
