// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-statement execution timing details (`client-go` `util.ExecDetails`,
//! `util/execdetails.go:365-368`, `util/pd_interceptor.go:54-139`,
//! `internal/client/client.go:598-610`, `config/retry/backoff.go:213-218`).

use std::future::Future;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

/// Atomic counters matching `client-go` `util.ExecDetails` (`util/execdetails.go:365-368`).
///
/// Durations are accumulated in nanoseconds (`i64`, matching Go `time.Duration`).
/// Read values through [`ExecDetails::snapshot`].
// go: client-go util.ExecDetails L1
#[derive(Debug, Default)]
pub struct ExecDetails {
    pub(crate) backoff_count: AtomicI64,
    pub(crate) backoff_duration: AtomicI64,
    pub(crate) wait_kv_resp_duration: AtomicI64,
    pub(crate) wait_pd_resp_duration: AtomicI64,
}

/// Plain snapshot of [`ExecDetails`] counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecDetailsSnapshot {
    pub backoff_count: i64,
    pub backoff_duration: i64,
    pub wait_kv_resp_duration: i64,
    pub wait_pd_resp_duration: i64,
}

impl ExecDetails {
    /// Returns a point-in-time snapshot of all four counters.
    pub fn snapshot(&self) -> ExecDetailsSnapshot {
        ExecDetailsSnapshot {
            backoff_count: self.backoff_count.load(Ordering::Relaxed),
            backoff_duration: self.backoff_duration.load(Ordering::Relaxed),
            wait_kv_resp_duration: self.wait_kv_resp_duration.load(Ordering::Relaxed),
            wait_pd_resp_duration: self.wait_pd_resp_duration.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn add_wait_kv_resp(&self, elapsed: Duration) {
        self.wait_kv_resp_duration
            .fetch_add(duration_to_nanos_i64(elapsed), Ordering::Relaxed);
    }

    pub(crate) fn add_wait_pd_resp(&self, elapsed: Duration) {
        self.wait_pd_resp_duration
            .fetch_add(duration_to_nanos_i64(elapsed), Ordering::Relaxed);
    }

    pub(crate) fn add_backoff(&self, delay: Duration) {
        self.backoff_duration
            .fetch_add(duration_to_nanos_i64(delay), Ordering::Relaxed);
        self.backoff_count.fetch_add(1, Ordering::Relaxed);
    }
}

fn duration_to_nanos_i64(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

tokio::task_local! {
    static EXEC_DETAILS: Arc<ExecDetails>;
}

/// Runs `fut` with `details` bound as the task-local [`ExecDetails`] (analogous to Go
/// `context.WithValue(ctx, util.ExecDetailsKey, details)`).
// go: client-go util.ExecDetailsKey L2
pub async fn with_exec_details<F: Future>(details: Arc<ExecDetails>, fut: F) -> F::Output {
    EXEC_DETAILS.scope(details, fut).await
}

/// Runs `fut` under `details` if `Some`, or directly if `None`.
pub(crate) async fn scope_optional<F: Future>(
    details: Option<Arc<ExecDetails>>,
    fut: F,
) -> F::Output {
    match details {
        Some(d) => EXEC_DETAILS.scope(d, fut).await,
        None => fut.await,
    }
}

/// Returns the current task-local [`ExecDetails`], if any.
pub fn current_exec_details() -> Option<Arc<ExecDetails>> {
    EXEC_DETAILS.try_with(Arc::clone).ok()
}

/// RAII drop guard recording backoff sleep duration and count even when the sleep future is
/// cancelled mid-sleep (`config/retry/backoff.go:213-218`).
///
/// Call [`BackoffGuard::complete`] once the sleep finishes normally to record the planned
/// sleep duration; if dropped earlier (e.g., on query kill or timeout), `Drop` records the
/// actual elapsed wait clamped to `planned_delay`.
// go: client-go retry.Backoffer.BackoffWithCfgAndMaxSleep L2
pub(crate) struct BackoffGuard {
    inner: Option<(Arc<ExecDetails>, Instant, Duration)>,
}

impl BackoffGuard {
    pub(crate) fn new(planned_delay: Duration) -> Self {
        Self {
            inner: current_exec_details().map(|d| (d, Instant::now(), planned_delay)),
        }
    }

    pub(crate) fn complete(mut self) {
        if let Some((d, _, planned_delay)) = self.inner.take() {
            d.add_backoff(planned_delay);
        }
    }
}

impl Drop for BackoffGuard {
    fn drop(&mut self) {
        if let Some((d, start, planned_delay)) = self.inner.take() {
            d.add_backoff(start.elapsed().min(planned_delay));
        }
    }
}

/// RAII drop guard recording TiKV RPC wait time even on error or future cancellation
/// (`internal/client/client.go:598-610`).
// go: client-go client.RPCClient.sendRequest L2
pub(crate) struct KvWaitGuard {
    inner: Option<(Arc<ExecDetails>, Instant)>,
}

impl KvWaitGuard {
    pub(crate) fn new() -> Self {
        Self {
            inner: current_exec_details().map(|d| (d, Instant::now())),
        }
    }
}

impl Drop for KvWaitGuard {
    fn drop(&mut self) {
        if let Some((d, start)) = &self.inner {
            d.add_wait_kv_resp(start.elapsed());
        }
    }
}

/// RAII drop guard recording PD RPC wait time even on error or future cancellation
/// (`util/pd_interceptor.go:54-139`).
// go: client-go util.recordPDWaitTime L1
pub(crate) struct PdWaitGuard {
    inner: Option<(Arc<ExecDetails>, Instant)>,
}

impl PdWaitGuard {
    pub(crate) fn new() -> Self {
        Self {
            inner: current_exec_details().map(|d| (d, Instant::now())),
        }
    }
}

impl Drop for PdWaitGuard {
    fn drop(&mut self) {
        if let Some((d, start)) = &self.inner {
            d.add_wait_pd_resp(start.elapsed());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_exec_details_scoping_and_isolation() {
        assert!(current_exec_details().is_none());

        let d1 = Arc::new(ExecDetails::default());
        let d2 = Arc::new(ExecDetails::default());

        let h1 = tokio::spawn(with_exec_details(Arc::clone(&d1), async {
            {
                let _g = KvWaitGuard::new();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            BackoffGuard::new(Duration::from_millis(12)).complete();
        }));
        let h2 = tokio::spawn(with_exec_details(Arc::clone(&d2), async {
            {
                let _g = PdWaitGuard::new();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            BackoffGuard::new(Duration::from_millis(7)).complete();
            BackoffGuard::new(Duration::from_millis(3)).complete();
        }));
        h1.await.unwrap();
        h2.await.unwrap();

        let s1 = d1.snapshot();
        assert!(s1.wait_kv_resp_duration >= 4_000_000, "got {s1:?}");
        assert_eq!(s1.wait_pd_resp_duration, 0);
        assert_eq!(s1.backoff_count, 1);
        assert_eq!(s1.backoff_duration, 12_000_000);

        let s2 = d2.snapshot();
        assert_eq!(s2.wait_kv_resp_duration, 0);
        assert!(s2.wait_pd_resp_duration >= 4_000_000, "got {s2:?}");
        assert_eq!(s2.backoff_count, 2);
        assert_eq!(s2.backoff_duration, 10_000_000);
    }

    #[tokio::test]
    async fn test_wait_guards_record_on_drop_cancel() {
        let d = Arc::new(ExecDetails::default());
        let fut = with_exec_details(Arc::clone(&d), async {
            let _kv = KvWaitGuard::new();
            let _pd = PdWaitGuard::new();
            let _bo = BackoffGuard::new(Duration::from_secs(60));
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
        let _ = tokio::time::timeout(Duration::from_millis(10), fut).await;
        let snap = d.snapshot();
        assert!(snap.wait_kv_resp_duration >= 5_000_000, "got {snap:?}");
        assert!(snap.wait_pd_resp_duration >= 5_000_000, "got {snap:?}");
        assert_eq!(snap.backoff_count, 1, "got {snap:?}");
        assert!(
            snap.backoff_duration >= 5_000_000 && snap.backoff_duration < 5_000_000_000,
            "got {snap:?}"
        );
    }
}
