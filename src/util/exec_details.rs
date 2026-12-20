// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-statement execution timing details (`client-go` `util.ExecDetails`,
//! `util/execdetails.go:365-368`, `util/pd_interceptor.go:54-139`,
//! `internal/client/client.go:598-610`, `config/retry/backoff.go:213-218`) and per-snapshot
//! opt-in runtime stats (`client-go` `txnsnapshot.SnapshotRuntimeStats` / `util.TimeDetail`,
//! `util/execdetails.go:640-729`, `txnkv/txnsnapshot/snapshot.go:404-450, 858-885, 938-946,
//! 1274-1382`).

use std::any::Any;
use std::future::Future;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use crate::proto::kvrpcpb;

/// Opt-in callback invoked with the target TiKV store address (`host:port`) immediately before
/// each KV or coprocessor RPC attempt (`client-go` `interceptor.RPCInterceptor`, used by TiDB
/// Top SQL `KvExecCounter`, `pkg/util/topsql/stmtstats/kv_exec_count.go:51-60`).
// go: client-go interceptor.RPCInterceptor L3
#[derive(Clone)]
pub struct RpcTargetObserver(Arc<dyn Fn(&str) + Send + Sync>);

impl RpcTargetObserver {
    /// Creates a new [`RpcTargetObserver`] wrapping `f`.
    pub fn new<F>(f: F) -> Self
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        Self(Arc::new(f))
    }

    /// Invokes the underlying callback with `store_addr`.
    #[inline]
    pub fn observe(&self, store_addr: &str) {
        (self.0)(store_addr);
    }
}

impl std::fmt::Debug for RpcTargetObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RpcTargetObserver(..)")
    }
}

impl PartialEq for RpcTargetObserver {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for RpcTargetObserver {}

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

/// Plain snapshot of TiKV server-side `TimeDetail` counters accumulated from snapshot
/// `GetResponse` and `BatchGetResponse` `ExecDetailsV2` payloads
/// (`client-go` `util.TimeDetail`, `util/execdetails.go:640-729`).
///
/// All durations are in nanoseconds (`i64`, matching Go `time.Duration`).
// go: client-go util.TimeDetail L1
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeDetailSnapshot {
    pub process_time: i64,
    pub suspend_time: i64,
    pub wait_time: i64,
    pub kv_read_wall_time: i64,
    pub total_rpc_wall_time: i64,
}

/// Per-snapshot opt-in runtime stats accumulator (`client-go` `txnsnapshot.SnapshotRuntimeStats`,
/// `txnkv/txnsnapshot/snapshot.go:1274-1382`).
///
/// Attached to a [`Snapshot`](crate::Snapshot) or [`Transaction`](crate::Transaction) via
/// `set_runtime_stats(Some(Arc::clone(&stats)))` (mirroring `KVSnapshot.SetRuntimeStats`).
/// When unset (`None`), snapshot reads record nothing.
// go: client-go txnsnapshot.SnapshotRuntimeStats L2
#[derive(Debug, Default)]
pub struct SnapshotRuntimeStats {
    process_time: AtomicI64,
    suspend_time: AtomicI64,
    wait_time: AtomicI64,
    kv_read_wall_time: AtomicI64,
    total_rpc_wall_time: AtomicI64,
}

impl SnapshotRuntimeStats {
    /// Creates an empty [`SnapshotRuntimeStats`] accumulator.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a point-in-time snapshot of the accumulated TiKV `TimeDetail` counters
    /// (`client-go` `SnapshotRuntimeStats.GetTimeDetail`, `txnkv/txnsnapshot/snapshot.go:1371`).
    // go: client-go txnsnapshot.SnapshotRuntimeStats.GetTimeDetail L2
    pub fn time_detail(&self) -> TimeDetailSnapshot {
        TimeDetailSnapshot {
            process_time: self.process_time.load(Ordering::Relaxed),
            suspend_time: self.suspend_time.load(Ordering::Relaxed),
            wait_time: self.wait_time.load(Ordering::Relaxed),
            kv_read_wall_time: self.kv_read_wall_time.load(Ordering::Relaxed),
            total_rpc_wall_time: self.total_rpc_wall_time.load(Ordering::Relaxed),
        }
    }

    /// Merges TiKV's `TimeDetailV2` (preferred) or `TimeDetail` (fallback) into the atomic
    /// `TimeDetail` counters (`client-go` `util.TimeDetail.MergeFromTimeDetail`,
    /// `util/execdetails.go:716-729`).
    // go: client-go util.TimeDetail.MergeFromTimeDetail L1
    pub(crate) fn add_time_detail_from_pb(
        &self,
        time_detail_v2: Option<&kvrpcpb::TimeDetailV2>,
        time_detail: Option<&kvrpcpb::TimeDetail>,
    ) {
        if let Some(v2) = time_detail_v2 {
            self.wait_time
                .fetch_add(u64_to_i64(v2.wait_wall_time_ns), Ordering::Relaxed);
            self.process_time
                .fetch_add(u64_to_i64(v2.process_wall_time_ns), Ordering::Relaxed);
            self.suspend_time.fetch_add(
                u64_to_i64(v2.process_suspend_wall_time_ns),
                Ordering::Relaxed,
            );
            self.kv_read_wall_time
                .fetch_add(u64_to_i64(v2.kv_read_wall_time_ns), Ordering::Relaxed);
            self.total_rpc_wall_time
                .fetch_add(u64_to_i64(v2.total_rpc_wall_time_ns), Ordering::Relaxed);
        } else if let Some(v1) = time_detail {
            self.wait_time.fetch_add(
                u64_to_i64(v1.wait_wall_time_ms.saturating_mul(1_000_000)),
                Ordering::Relaxed,
            );
            self.process_time.fetch_add(
                u64_to_i64(v1.process_wall_time_ms.saturating_mul(1_000_000)),
                Ordering::Relaxed,
            );
            self.kv_read_wall_time.fetch_add(
                u64_to_i64(v1.kv_read_wall_time_ms.saturating_mul(1_000_000)),
                Ordering::Relaxed,
            );
            self.total_rpc_wall_time
                .fetch_add(u64_to_i64(v1.total_rpc_wall_time_ns), Ordering::Relaxed);
        }
    }

    /// Records TiKV `ExecDetailsV2` `TimeDetail` into `self` for snapshot `GetResponse` and
    /// `BatchGetResponse` payloads, matching `client-go` `KVSnapshot.get`
    /// (`txnkv/txnsnapshot/snapshot.go:858-885`), `collectBatchGetResponseData`
    /// (`txnkv/txnsnapshot/snapshot.go:404-450, 656-667`), and `KVSnapshot.mergeExecDetail`
    /// (`txnkv/txnsnapshot/snapshot.go:938-946`).
    ///
    /// - `GetResponse`: recorded whenever `region_error` is absent (including `not_found` and
    ///   lock/key error responses, because `client-go` merges before inspecting `GetError()`).
    /// - `BatchGetResponse`: recorded whenever `region_error` is absent and no non-lock `KeyError`
    ///   is present on the response or any returned pair.
    /// - Other KV responses are ignored.
    // go: client-go txnsnapshot.KVSnapshot.mergeExecDetail L2
    pub(crate) fn record_response(&self, resp: &dyn Any) {
        if let Some((details, _)) = snapshot_read_details(resp) {
            self.add_time_detail_from_pb(
                details.time_detail_v2.as_ref(),
                details.time_detail.as_ref(),
            );
        }
    }
}

/// The `ExecDetailsV2` client-go reads from a snapshot `GetResponse` or `BatchGetResponse`, with
/// the key count its read SLI uses (a `Get`'s value length, a `BatchGet`'s pair count; see
/// [`crate::metrics::snapshot_read_sli`]). `None` for other responses, for responses with a
/// region error, for a `BatchGet` with a non-lock `KeyError` (client-go returns the error
/// first), and for responses without `ExecDetailsV2`.
pub(crate) fn snapshot_read_details(resp: &dyn Any) -> Option<(&kvrpcpb::ExecDetailsV2, u64)> {
    if let Some(get) = resp.downcast_ref::<kvrpcpb::GetResponse>() {
        if get.region_error.is_some() {
            return None;
        }
        return get
            .exec_details_v2
            .as_ref()
            .map(|d| (d, get.value.len() as u64));
    }
    let batch = resp.downcast_ref::<kvrpcpb::BatchGetResponse>()?;
    if batch.region_error.is_some() {
        return None;
    }
    if let Some(err) = batch.error.as_ref() {
        // Only a lock error lets client-go go on to read the details.
        err.locked.as_ref()?;
    } else if batch
        .pairs
        .iter()
        .any(|p| p.error.as_ref().is_some_and(|e| e.locked.is_none()))
    {
        return None;
    }
    batch
        .exec_details_v2
        .as_ref()
        .map(|d| (d, batch.pairs.len() as u64))
}

fn duration_to_nanos_i64(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

fn u64_to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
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

    #[test]
    fn test_add_time_detail_from_pb_v2_and_v1_fallback() {
        let stats = SnapshotRuntimeStats::new();
        let v2 = kvrpcpb::TimeDetailV2 {
            wait_wall_time_ns: 11,
            process_wall_time_ns: 22,
            process_suspend_wall_time_ns: 33,
            kv_read_wall_time_ns: 44,
            total_rpc_wall_time_ns: 55,
            ..Default::default()
        };
        let v1 = kvrpcpb::TimeDetail {
            wait_wall_time_ms: 2,
            process_wall_time_ms: 3,
            kv_read_wall_time_ms: 4,
            total_rpc_wall_time_ns: 5_000_000,
        };

        // When both v2 and v1 are present, v2 wins (client-go MergeFromTimeDetail).
        stats.add_time_detail_from_pb(Some(&v2), Some(&v1));
        assert_eq!(
            stats.time_detail(),
            TimeDetailSnapshot {
                process_time: 22,
                suspend_time: 33,
                wait_time: 11,
                kv_read_wall_time: 44,
                total_rpc_wall_time: 55,
            }
        );

        // When v2 is absent, v1 ms fields are converted to ns and suspend_time stays unchanged.
        stats.add_time_detail_from_pb(None, Some(&v1));
        assert_eq!(
            stats.time_detail(),
            TimeDetailSnapshot {
                process_time: 3_000_022,
                suspend_time: 33,
                wait_time: 2_000_011,
                kv_read_wall_time: 4_000_044,
                total_rpc_wall_time: 5_000_055,
            }
        );

        // Neither present is a no-op.
        stats.add_time_detail_from_pb(None, None);
        assert_eq!(stats.time_detail().process_time, 3_000_022);
    }

    #[test]
    fn test_record_snapshot_time_detail_filtering_rules() {
        use crate::proto::errorpb;

        let make_details = |process_ns: u64| {
            Some(kvrpcpb::ExecDetailsV2 {
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    process_wall_time_ns: process_ns,
                    wait_wall_time_ns: process_ns * 2,
                    ..Default::default()
                }),
                ..Default::default()
            })
        };

        let stats = SnapshotRuntimeStats::new();

        // 1. GetResponse normal -> recorded.
        let get_ok = kvrpcpb::GetResponse {
            value: b"v".to_vec(),
            exec_details_v2: make_details(100),
            ..Default::default()
        };
        stats.record_response(&get_ok);

        // 2. GetResponse not_found -> recorded.
        let get_not_found = kvrpcpb::GetResponse {
            not_found: true,
            exec_details_v2: make_details(200),
            ..Default::default()
        };
        stats.record_response(&get_not_found);

        // 3. GetResponse with lock KeyError -> recorded (Go merges before GetError check).
        let get_locked = kvrpcpb::GetResponse {
            error: Some(kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo::default()),
                ..Default::default()
            }),
            exec_details_v2: make_details(300),
            ..Default::default()
        };
        stats.record_response(&get_locked);

        // 4. GetResponse with region_error -> SKIPPED.
        let get_region_err = kvrpcpb::GetResponse {
            region_error: Some(errorpb::Error::default()),
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&get_region_err);

        // 5. BatchGetResponse normal -> recorded.
        let bg_ok = kvrpcpb::BatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                ..Default::default()
            }],
            exec_details_v2: make_details(400),
            ..Default::default()
        };
        stats.record_response(&bg_ok);

        // 6. BatchGetResponse with response-level lock -> recorded.
        let bg_resp_locked = kvrpcpb::BatchGetResponse {
            error: Some(kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo::default()),
                ..Default::default()
            }),
            exec_details_v2: make_details(500),
            ..Default::default()
        };
        stats.record_response(&bg_resp_locked);

        // 7. BatchGetResponse with per-pair lock -> recorded.
        let bg_pair_locked = kvrpcpb::BatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                error: Some(kvrpcpb::KeyError {
                    locked: Some(kvrpcpb::LockInfo::default()),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            exec_details_v2: make_details(600),
            ..Default::default()
        };
        stats.record_response(&bg_pair_locked);

        // 8. BatchGetResponse with region_error -> SKIPPED.
        let bg_region_err = kvrpcpb::BatchGetResponse {
            region_error: Some(errorpb::Error::default()),
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&bg_region_err);

        // 9. BatchGetResponse with response-level non-lock KeyError -> SKIPPED.
        let bg_resp_non_lock_err = kvrpcpb::BatchGetResponse {
            error: Some(kvrpcpb::KeyError {
                abort: "boom".to_owned(),
                ..Default::default()
            }),
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&bg_resp_non_lock_err);

        // 10. BatchGetResponse with per-pair non-lock KeyError -> SKIPPED.
        let bg_pair_non_lock_err = kvrpcpb::BatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                error: Some(kvrpcpb::KeyError {
                    retryable: "retry".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&bg_pair_non_lock_err);

        // 11. Other responses (ScanResponse, PrewriteResponse, CommitResponse) -> SKIPPED.
        let scan_resp = kvrpcpb::ScanResponse::default();
        stats.record_response(&scan_resp);
        let prewrite_resp = kvrpcpb::PrewriteResponse {
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&prewrite_resp);
        let commit_resp = kvrpcpb::CommitResponse {
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&commit_resp);

        let td = stats.time_detail();
        assert_eq!(td.process_time, 100 + 200 + 300 + 400 + 500 + 600);
        assert_eq!(td.wait_time, td.process_time * 2);
    }
}
