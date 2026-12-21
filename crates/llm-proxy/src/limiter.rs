use parking_lot::Mutex;
use proxy_types::LimiterStatsDto;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const RPM_WINDOW: Duration = Duration::from_secs(60);

struct LimiterInner {
    max_concurrent: usize,
    slot_cooldown_ms: u64,
    max_rpm: i64,
    active_count: usize,
    waiters: VecDeque<oneshot::Sender<()>>,
    rpm_history: VecDeque<Instant>,
    last_release_time: Option<Instant>,
    rpm_timer_scheduled: bool,
}

impl LimiterInner {
    fn prune_rpm(&mut self, now: Instant) {
        while let Some(&front) = self.rpm_history.front() {
            if now.duration_since(front) >= RPM_WINDOW {
                self.rpm_history.pop_front();
            } else {
                break;
            }
        }
        if self.rpm_history.is_empty() && self.rpm_history.capacity() > 128 {
            self.rpm_history.shrink_to(16);
        }
    }

    fn rpm_allows(&self) -> bool {
        self.max_rpm <= 0 || (self.rpm_history.len() as i64) < self.max_rpm
    }

    fn rpm_wait_duration(&self, now: Instant) -> Duration {
        if let Some(&oldest) = self.rpm_history.front() {
            let elapsed = now.duration_since(oldest);
            if elapsed < RPM_WINDOW {
                return (RPM_WINDOW - elapsed).max(Duration::from_millis(10));
            }
        }
        Duration::from_millis(10)
    }
}

pub struct UpstreamConcurrencyLimiter {
    inner: Mutex<LimiterInner>,
    total_admitted: AtomicU64,
    total_queued: AtomicU64,
    total_retries_429: AtomicU64,
    total_retries_attempted: AtomicU64,
    total_retries_absorbed: AtomicU64,
    total_retries_failed: AtomicU64,
    peak_active: AtomicUsize,
}

impl UpstreamConcurrencyLimiter {
    pub fn new(max_concurrent: usize, slot_cooldown_ms: u64, max_rpm: i64) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(LimiterInner {
                max_concurrent: max_concurrent.max(1),
                slot_cooldown_ms,
                max_rpm,
                active_count: 0,
                waiters: VecDeque::new(),
                rpm_history: VecDeque::new(),
                last_release_time: None,
                rpm_timer_scheduled: false,
            }),
            total_admitted: AtomicU64::new(0),
            total_queued: AtomicU64::new(0),
            total_retries_429: AtomicU64::new(0),
            total_retries_attempted: AtomicU64::new(0),
            total_retries_absorbed: AtomicU64::new(0),
            total_retries_failed: AtomicU64::new(0),
            peak_active: AtomicUsize::new(0),
        })
    }

    pub fn update_limits(&self, max_concurrent: usize, slot_cooldown_ms: u64, max_rpm: i64) {
        let mut guard = self.inner.lock();
        guard.max_concurrent = max_concurrent.max(1);
        guard.slot_cooldown_ms = slot_cooldown_ms;
        guard.max_rpm = max_rpm;
    }

    pub fn active(&self) -> usize {
        self.inner.lock().active_count
    }

    pub fn queued(&self) -> usize {
        self.inner.lock().waiters.len()
    }

    pub fn sweep_closed_waiters(&self) {
        let now = Instant::now();
        let mut guard = self.inner.lock();
        guard.waiters.retain(|tx| !tx.is_closed());
        if guard.waiters.is_empty() && guard.waiters.capacity() > 64 {
            guard.waiters.shrink_to(16);
        }
        guard.prune_rpm(now);
    }

    pub fn max_concurrent(&self) -> usize {
        self.inner.lock().max_concurrent
    }

    pub fn has_immediate_capacity(&self) -> bool {
        let now = Instant::now();
        let mut guard = self.inner.lock();
        guard.prune_rpm(now);
        guard.waiters.is_empty() && guard.active_count < guard.max_concurrent && guard.rpm_allows()
    }

    pub fn try_acquire(self: &Arc<Self>) -> Option<AcquiredSlot> {
        let now = Instant::now();
        let mut guard = self.inner.lock();
        guard.prune_rpm(now);
        if guard.waiters.is_empty() && guard.active_count < guard.max_concurrent && guard.rpm_allows() {
            guard.active_count += 1;
            let active = guard.active_count;
            if guard.max_rpm > 0 {
                guard.rpm_history.push_back(now);
            }
            drop(guard);
            self.record_admitted(active);
            return Some(AcquiredSlot {
                limiter: Arc::clone(self),
                active: true,
            });
        }
        None
    }

    pub async fn acquire(self: &Arc<Self>) -> AcquiredSlot {
        loop {
            let rx = {
                let now = Instant::now();
                let mut guard = self.inner.lock();
                guard.prune_rpm(now);
                let can_conc = guard.active_count < guard.max_concurrent;
                let can_rpm = guard.rpm_allows();

                if guard.waiters.is_empty() && can_conc && can_rpm {
                    guard.active_count += 1;
                    let active = guard.active_count;
                    if guard.max_rpm > 0 {
                        guard.rpm_history.push_back(now);
                    }
                    drop(guard);
                    self.record_admitted(active);
                    return AcquiredSlot {
                        limiter: Arc::clone(self),
                        active: true,
                    };
                }

                let (tx, rx) = oneshot::channel();
                guard.waiters.push_back(tx);
                self.total_queued.fetch_add(1, Ordering::Relaxed);

                if can_conc && !can_rpm && !guard.rpm_history.is_empty() && !guard.rpm_timer_scheduled {
                    guard.rpm_timer_scheduled = true;
                    let wait = guard.rpm_wait_duration(now);
                    drop(guard);
                    self.schedule_rpm_check(wait);
                }
                rx
            };

            let mut pending = PendingAcquireGuard {
                limiter: Arc::clone(self),
                rx: Some(rx),
            };
            let res = pending.rx.as_mut().expect("rx present").await;
            pending.rx = None;
            if res.is_ok() {
                return AcquiredSlot {
                    limiter: Arc::clone(self),
                    active: true,
                };
            }
            // Sender dropped unexpectedly; loop to re-acquire cleanly
        }
    }

    fn record_admitted(&self, active: usize) {
        self.total_admitted.fetch_add(1, Ordering::Relaxed);
        self.peak_active.fetch_max(active, Ordering::Relaxed);
    }

    fn schedule_rpm_check(self: &Arc<Self>, delay: Duration) {
        let limiter = Arc::clone(self);
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            limiter.inner.lock().rpm_timer_scheduled = false;
            limiter.dispatch_next();
        });
    }

    fn dispatch_next(self: &Arc<Self>) {
        let now = Instant::now();
        let mut guard = self.inner.lock();
        guard.prune_rpm(now);

        while !guard.waiters.is_empty() {
            if guard.active_count >= guard.max_concurrent {
                return;
            }
            if !guard.rpm_allows() {
                if !guard.rpm_timer_scheduled {
                    guard.rpm_timer_scheduled = true;
                    let wait = guard.rpm_wait_duration(now);
                    drop(guard);
                    self.schedule_rpm_check(wait);
                }
                return;
            }
            if let Some(tx) = guard.waiters.pop_front() {
                if tx.send(()).is_ok() {
                    guard.active_count += 1;
                    let active = guard.active_count;
                    if guard.max_rpm > 0 {
                        guard.rpm_history.push_back(now);
                    }
                    drop(guard);
                    self.record_admitted(active);
                    return;
                }
                // Waiter was cancelled/dropped before receiving; continue loop
            }
        }
    }

    fn release_slot(self: &Arc<Self>) {
        let cooldown_ms = {
            let mut guard = self.inner.lock();
            guard.last_release_time = Some(Instant::now());
            if guard.waiters.is_empty() {
                guard.active_count = guard.active_count.saturating_sub(1);
                return;
            }
            guard.slot_cooldown_ms
        };

        if cooldown_ms == 0 {
            self.cooldown_and_dispatch();
        } else {
            let limiter = Arc::clone(self);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(cooldown_ms)).await;
                limiter.cooldown_and_dispatch();
            });
        }
    }

    fn cooldown_and_dispatch(self: &Arc<Self>) {
        let now = Instant::now();
        let mut guard = self.inner.lock();
        guard.prune_rpm(now);

        while let Some(tx) = guard.waiters.pop_front() {
            if tx.is_closed() {
                continue;
            }
            if !guard.rpm_allows() {
                guard.active_count = guard.active_count.saturating_sub(1);
                guard.waiters.push_front(tx);
                let wait = guard.rpm_wait_duration(now);
                drop(guard);
                self.schedule_rpm_check(wait);
                return;
            }
            if tx.send(()).is_ok() {
                // active_count is transferred directly to the woken waiter
                if guard.max_rpm > 0 {
                    guard.rpm_history.push_back(now);
                }
                drop(guard);
                self.total_admitted.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        if guard.waiters.is_empty() && guard.waiters.capacity() > 64 {
            guard.waiters.shrink_to(16);
        }
        guard.active_count = guard.active_count.saturating_sub(1);
    }

    pub fn record_429_retry(&self) {
        self.total_retries_429.fetch_add(1, Ordering::Relaxed);
        self.total_retries_attempted.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_retry_attempt(&self) {
        self.total_retries_429.fetch_add(1, Ordering::Relaxed);
        self.total_retries_attempted.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_retry_absorbed(&self) {
        self.total_retries_absorbed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_retry_failed(&self) {
        self.total_retries_failed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn get_stats(&self) -> LimiterStatsDto {
        let now = Instant::now();
        let guard = self.inner.lock();
        let current_rpm = guard
            .rpm_history
            .iter()
            .filter(|&&t| now.duration_since(t) < RPM_WINDOW)
            .count();
        LimiterStatsDto {
            max_concurrent: guard.max_concurrent,
            active: guard.active_count,
            queued: guard.waiters.len(),
            slot_cooldown_ms: guard.slot_cooldown_ms,
            max_rpm: guard.max_rpm,
            current_rpm,
            total_admitted: self.total_admitted.load(Ordering::Relaxed),
            total_queued: self.total_queued.load(Ordering::Relaxed),
            total_retries_429: self.total_retries_429.load(Ordering::Relaxed),
            total_retries_attempted: self.total_retries_attempted.load(Ordering::Relaxed),
            total_retries_absorbed: self.total_retries_absorbed.load(Ordering::Relaxed),
            total_retries_failed: self.total_retries_failed.load(Ordering::Relaxed),
            peak_active: self.peak_active.load(Ordering::Relaxed),
        }
    }
}

pub struct AcquiredSlot {
    limiter: Arc<UpstreamConcurrencyLimiter>,
    active: bool,
}

impl AcquiredSlot {
    pub fn release(mut self) {
        if self.active {
            self.active = false;
            self.limiter.release_slot();
        }
    }
}

impl Drop for AcquiredSlot {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.limiter.release_slot();
        }
    }
}

struct PendingAcquireGuard {
    limiter: Arc<UpstreamConcurrencyLimiter>,
    rx: Option<oneshot::Receiver<()>>,
}

impl Drop for PendingAcquireGuard {
    fn drop(&mut self) {
        if let Some(mut rx) = self.rx.take() {
            if rx.try_recv().is_ok() {
                self.limiter.release_slot();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_try_acquire_and_drop_release() {
        let lim = UpstreamConcurrencyLimiter::new(2, 0, -1);
        let s1 = lim.try_acquire().expect("slot 1");
        let s2 = lim.try_acquire().expect("slot 2");
        assert!(lim.try_acquire().is_none());
        assert_eq!(lim.active(), 2);

        drop(s1);
        assert_eq!(lim.active(), 1);
        let s3 = lim.try_acquire().expect("slot 3");
        assert_eq!(lim.active(), 2);
        drop(s2);
        drop(s3);
        assert_eq!(lim.active(), 0);
        assert_eq!(lim.get_stats().peak_active, 2);
    }

    #[tokio::test]
    async fn test_fifo_waiters_and_cancellation() {
        let lim = UpstreamConcurrencyLimiter::new(1, 5, -1);
        let s1 = lim.acquire().await;
        assert_eq!(lim.active(), 1);

        let lim2 = Arc::clone(&lim);
        let h_cancel = tokio::spawn(async move {
            let _s = lim2.acquire().await;
        });

        let lim3 = Arc::clone(&lim);
        let h_ok = tokio::spawn(async move {
            let _s = lim3.acquire().await;
            42
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        h_cancel.abort();
        let _ = h_cancel.await;

        drop(s1);
        assert_eq!(h_ok.await.unwrap(), 42);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(lim.active(), 0);
    }
}
