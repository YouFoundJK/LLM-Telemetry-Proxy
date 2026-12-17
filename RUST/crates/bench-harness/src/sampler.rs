use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessSample {
    pub elapsed_s: f64,
    pub rss_mb: f64,
    pub private_mb: f64,
    pub cpu_ms_total: f64,
    pub cpu_percent: f64,
    pub threads: u32,
    pub handles: u32,
}

#[cfg(windows)]
mod imp {
    use super::ProcessSample;
    use std::mem::{size_of, zeroed};
    use std::time::Instant;
    use windows_sys::Win32::Foundation::{CloseHandle, FILETIME, HANDLE};
    use windows_sys::Win32::System::ProcessStatus::{
        K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS_EX,
    };
    use windows_sys::Win32::System::Threading::{
        GetProcessHandleCount, GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        PROCESS_VM_READ,
    };

    pub struct ProcessSampler {
        pid: u32,
        handle: HANDLE,
        start: Instant,
        prev_wall: Option<Instant>,
        prev_cpu_ms: Option<f64>,
    }

    unsafe impl Send for ProcessSampler {}
    unsafe impl Sync for ProcessSampler {}

    impl ProcessSampler {
        pub fn new(pid: u32) -> Result<Self, String> {
            let handle = unsafe {
                OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ, 0, pid)
            };
            if handle.is_null() {
                return Err(format!("OpenProcess failed for pid {pid}"));
            }
            let now = Instant::now();
            Ok(Self {
                pid,
                handle,
                start: now,
                prev_wall: None,
                prev_cpu_ms: None,
            })
        }

        pub fn sample(&mut self) -> Result<ProcessSample, String> {
            let now = Instant::now();
            let elapsed_s = now.duration_since(self.start).as_secs_f64();

            let mut mem: PROCESS_MEMORY_COUNTERS_EX = unsafe { zeroed() };
            mem.cb = size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32;
            let ok_mem = unsafe {
                K32GetProcessMemoryInfo(
                    self.handle,
                    &mut mem as *mut PROCESS_MEMORY_COUNTERS_EX as *mut _,
                    mem.cb,
                )
            };
            if ok_mem == 0 {
                return Err(format!(
                    "K32GetProcessMemoryInfo failed for pid {}",
                    self.pid
                ));
            }
            let rss_mb = (mem.WorkingSetSize as f64) / (1024.0 * 1024.0);
            let private_mb = (mem.PrivateUsage as f64) / (1024.0 * 1024.0);

            let mut creation: FILETIME = unsafe { zeroed() };
            let mut exit: FILETIME = unsafe { zeroed() };
            let mut kernel: FILETIME = unsafe { zeroed() };
            let mut user: FILETIME = unsafe { zeroed() };
            let ok_times = unsafe {
                GetProcessTimes(
                    self.handle,
                    &mut creation,
                    &mut exit,
                    &mut kernel,
                    &mut user,
                )
            };
            if ok_times == 0 {
                return Err(format!("GetProcessTimes failed for pid {}", self.pid));
            }
            let cpu_100ns = filetime_to_u64(kernel).saturating_add(filetime_to_u64(user));
            let cpu_ms_total = (cpu_100ns as f64) / 10_000.0;

            let cpu_percent = match (self.prev_wall, self.prev_cpu_ms) {
                (Some(pw), Some(pc)) => {
                    let dt_ms = now.duration_since(pw).as_secs_f64() * 1000.0;
                    if dt_ms > 0.0 {
                        ((cpu_ms_total - pc).max(0.0) / dt_ms) * 100.0
                    } else {
                        0.0
                    }
                }
                _ => 0.0,
            };

            let mut handles: u32 = 0;
            let _ = unsafe { GetProcessHandleCount(self.handle, &mut handles) };

            self.prev_wall = Some(now);
            self.prev_cpu_ms = Some(cpu_ms_total);

            Ok(ProcessSample {
                elapsed_s,
                rss_mb,
                private_mb,
                cpu_ms_total,
                cpu_percent,
                threads: 0,
                handles,
            })
        }
    }

    impl Drop for ProcessSampler {
        fn drop(&mut self) {
            if !self.handle.is_null() {
                unsafe {
                    CloseHandle(self.handle);
                }
            }
        }
    }

    fn filetime_to_u64(ft: FILETIME) -> u64 {
        ((ft.dwHighDateTime as u64) << 32) | (ft.dwLowDateTime as u64)
    }
}

#[cfg(unix)]
mod imp {
    use super::ProcessSample;
    use std::fs;
    use std::time::Instant;

    pub struct ProcessSampler {
        pid: u32,
        start: Instant,
        prev_wall: Option<Instant>,
        prev_cpu_ms: Option<f64>,
        page_size_bytes: f64,
        clk_tck: f64,
    }

    impl ProcessSampler {
        pub fn new(pid: u32) -> Result<Self, String> {
            let stat_path = format!("/proc/{pid}/stat");
            if !std::path::Path::new(&stat_path).exists() {
                return Err(format!("Process {pid} not found in /proc"));
            }
            Ok(Self {
                pid,
                start: Instant::now(),
                prev_wall: None,
                prev_cpu_ms: None,
                page_size_bytes: 4096.0,
                clk_tck: 100.0,
            })
        }

        pub fn sample(&mut self) -> Result<ProcessSample, String> {
            let now = Instant::now();
            let elapsed_s = now.duration_since(self.start).as_secs_f64();

            let statm = fs::read_to_string(format!("/proc/{}/statm", self.pid))
                .map_err(|e| format!("Failed reading statm: {e}"))?;
            let parts: Vec<&str> = statm.split_whitespace().collect();
            let resident_pages: f64 = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let shared_pages: f64 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let rss_mb = (resident_pages * self.page_size_bytes) / (1024.0 * 1024.0);
            let mut private_mb =
                ((resident_pages - shared_pages).max(0.0) * self.page_size_bytes)
                    / (1024.0 * 1024.0);

            let mut threads: u32 = 0;
            if let Ok(status) = fs::read_to_string(format!("/proc/{}/status", self.pid)) {
                for line in status.lines() {
                    if let Some(rest) = line.strip_prefix("Threads:") {
                        threads = rest.trim().parse().unwrap_or(0);
                    } else if let Some(rest) = line.strip_prefix("RssAnon:") {
                        if let Some(kb_str) = rest.split_whitespace().next() {
                            if let Ok(kb) = kb_str.parse::<f64>() {
                                private_mb = kb / 1024.0;
                            }
                        }
                    }
                }
            }

            let stat = fs::read_to_string(format!("/proc/{}/stat", self.pid))
                .map_err(|e| format!("Failed reading stat: {e}"))?;
            let rparen = stat.rfind(')').unwrap_or(0);
            let after: Vec<&str> = stat[rparen + 1..].split_whitespace().collect();
            let utime: f64 = after.get(11).and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let stime: f64 = after.get(12).and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let cpu_ms_total = ((utime + stime) / self.clk_tck) * 1000.0;

            let cpu_percent = match (self.prev_wall, self.prev_cpu_ms) {
                (Some(pw), Some(pc)) => {
                    let dt_ms = now.duration_since(pw).as_secs_f64() * 1000.0;
                    if dt_ms > 0.0 {
                        ((cpu_ms_total - pc).max(0.0) / dt_ms) * 100.0
                    } else {
                        0.0
                    }
                }
                _ => 0.0,
            };

            let handles = fs::read_dir(format!("/proc/{}/fd", self.pid))
                .map(|rd| rd.count() as u32)
                .unwrap_or(0);

            self.prev_wall = Some(now);
            self.prev_cpu_ms = Some(cpu_ms_total);

            Ok(ProcessSample {
                elapsed_s,
                rss_mb,
                private_mb,
                cpu_ms_total,
                cpu_percent,
                threads,
                handles,
            })
        }
    }
}

pub use imp::ProcessSampler;
