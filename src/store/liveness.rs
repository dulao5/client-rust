// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store liveness: client-go's per-store `livenessState` (internal/locate/store_cache.go).
//!
//! When a request to a store fails at the connection level, client-go asks the store whether
//! it is alive (`requestLivenessAndStartHealthCheckLoopIfNeeded`, store_cache.go:631) with the
//! gRPC health service and a 1 s timeout (`storeLivenessTimeout`, :589; `invokeKVStatusAPI`).
//! A store that does not answer is marked unreachable once, and one background loop per
//! store (`startHealthCheckLoop`) probes it every second until it answers again. Meanwhile
//! the replica selector does not pick an unreachable leader (`isLeaderCandidate`,
//! replica_selector.go:233-248) and tries the other peers instead, so requests stop
//! rediscovering the dead store one connection failure (and one backoff) at a time.
//!
//! [`StoreLiveness`] holds that state for one cluster client, keyed by store id. The probe
//! itself is supplied by the owner (the PD client resolves the store's address and sends
//! `grpc.health.v1.Health/Check`, see `TikvConnect::check_liveness`); concurrent checks of
//! one store share a single probe (client-go's `livenessSf` singleflight).

use std::collections::HashMap;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::Weak;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::future::FutureExt;
use futures::future::Shared;
use log::info;

use crate::region::StoreId;

/// client-go `storeLivenessTimeout` (internal/locate/store_cache.go:589).
pub const STORE_LIVENESS_TIMEOUT: Duration = Duration::from_secs(1);

/// The period of the health-check loop of an unreachable store (client-go schedules
/// `startHealthCheckLoop`'s check every second, store_cache.go:685).
pub const HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// client-go `livenessState`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Liveness {
    Reachable,
    Unreachable,
    /// The store answered but could not say (health status `UNKNOWN` / `SERVICE_UNKNOWN`),
    /// or its address could not be resolved.
    Unknown,
}

/// Result of probing one store for liveness.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    Liveness(Liveness),
    Invalid { addr: String, state: &'static str },
}

/// Probes one store, without a timeout of its own ([`StoreLiveness`] applies
/// [`STORE_LIVENESS_TIMEOUT`]). `None`: the store no longer exists (tombstone), stop
/// tracking it.
pub type LivenessProbe =
    Arc<dyn Fn(StoreId) -> BoxFuture<'static, Option<Liveness>> + Send + Sync + 'static>;

pub(crate) type StoreProbe =
    Arc<dyn Fn(StoreId) -> BoxFuture<'static, ProbeOutcome> + Send + Sync + 'static>;

type SharedProbe = Shared<BoxFuture<'static, ProbeOutcome>>;

/// See the module documentation.
pub struct StoreLiveness {
    inner: Arc<Inner>,
}

/// Weak read-only handle into [`StoreLiveness`] for [`RegionCache`](crate::region_cache::RegionCache)
/// without creating a reference cycle back to `PdRpcClient`.
#[derive(Clone)]
pub(crate) struct LivenessChecker(Weak<Inner>);

impl LivenessChecker {
    // go: client-go locate.Store.getLivenessState L2
    pub(crate) fn get(&self, store_id: StoreId) -> Liveness {
        let Some(inner) = self.0.upgrade() else {
            return Liveness::Reachable;
        };
        inner.state(store_id)
    }
}

struct Inner {
    probe: StoreProbe,
    timeout: Duration,
    interval: Duration,
    runtime: Option<tokio::runtime::Handle>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    next_generation: AtomicU64,
    /// Only stores that are not reachable or have a probe in flight have an entry.
    stores: Mutex<HashMap<StoreId, Entry>>,
    /// Whether `stores` had an entry when its lock was last released. Every request asks for the
    /// state of a store, and nearly always there is no entry at all.
    has_stores: AtomicBool,
}

/// The lock of [`Inner::stores`]; keeps [`Inner::has_stores`] up to date.
struct StoresGuard<'a> {
    stores: MutexGuard<'a, HashMap<StoreId, Entry>>,
    has_stores: &'a AtomicBool,
}

impl Deref for StoresGuard<'_> {
    type Target = HashMap<StoreId, Entry>;

    fn deref(&self) -> &Self::Target {
        &self.stores
    }
}

impl DerefMut for StoresGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stores
    }
}

impl Drop for StoresGuard<'_> {
    fn drop(&mut self) {
        // Still under the lock, so in the order of the changes.
        self.has_stores
            .store(!self.stores.is_empty(), Ordering::Release);
    }
}

struct Entry {
    state: Liveness,
    /// The probe in flight (singleflight), with the generation that identifies it.
    probe: Option<(u64, SharedProbe)>,
}

impl Drop for StoreLiveness {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl StoreLiveness {
    pub fn new(probe: LivenessProbe) -> StoreLiveness {
        StoreLiveness::with_timing(probe, STORE_LIVENESS_TIMEOUT, HEALTH_CHECK_INTERVAL)
    }

    pub(crate) fn with_store_probe(probe: StoreProbe) -> StoreLiveness {
        StoreLiveness::from_parts(probe, STORE_LIVENESS_TIMEOUT, HEALTH_CHECK_INTERVAL, None)
    }

    pub fn with_timing(probe: LivenessProbe, timeout: Duration, interval: Duration) -> Self {
        StoreLiveness::with_timing_and_runtime(probe, timeout, interval, None)
    }

    pub fn with_timing_and_runtime(
        probe: LivenessProbe,
        timeout: Duration,
        interval: Duration,
        runtime: Option<tokio::runtime::Handle>,
    ) -> Self {
        let wrapped: StoreProbe = Arc::new(move |store_id| {
            let fut = probe(store_id);
            async move {
                match fut.await {
                    Some(l) => ProbeOutcome::Liveness(l),
                    None => ProbeOutcome::Invalid {
                        addr: String::new(),
                        state: "tombstone",
                    },
                }
            }
            .boxed()
        });
        StoreLiveness::from_parts(wrapped, timeout, interval, runtime)
    }

    fn from_parts(
        probe: StoreProbe,
        timeout: Duration,
        interval: Duration,
        runtime: Option<tokio::runtime::Handle>,
    ) -> Self {
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        StoreLiveness {
            inner: Arc::new(Inner {
                probe,
                timeout,
                interval,
                runtime,
                shutdown_tx,
                next_generation: AtomicU64::new(0),
                stores: Mutex::new(HashMap::new()),
                has_stores: AtomicBool::new(false),
            }),
        }
    }

    /// Spawn recurring health-check loops on `handle` instead of the caller's Tokio runtime.
    #[must_use]
    pub fn with_runtime(mut self, handle: tokio::runtime::Handle) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.runtime = Some(handle);
            return self;
        }
        let inner = self.inner.clone();
        self.shutdown();
        StoreLiveness::from_parts(
            inner.probe.clone(),
            inner.timeout,
            inner.interval,
            Some(handle),
        )
    }

    /// Return a weak read-only liveness handle for cache TTL expiry checks.
    pub(crate) fn checker(&self) -> LivenessChecker {
        LivenessChecker(Arc::downgrade(&self.inner))
    }

    /// Stop all running health-check loops promptly and prevent new loops from spawning.
    pub fn shutdown(&self) {
        self.inner.shutdown_tx.send_replace(true);
    }

    /// The cached state of a store (client-go `getLivenessState`): reachable unless a check
    /// found otherwise and the health-check loop has not seen it come back yet.
    pub fn get(&self, store_id: StoreId) -> Liveness {
        self.inner.state(store_id)
    }

    // go: client-go locate.Store.requestLivenessAndStartHealthCheckLoopIfNeeded L2
    /// Check a store after a connection-level failure (client-go
    /// `requestLivenessAndStartHealthCheckLoopIfNeeded`): probe it, and if it is not
    /// reachable, mark it so and start its health-check loop. Concurrent checks share one
    /// probe; a store already marked is not probed again (its loop is running).
    pub async fn check(&self, store_id: StoreId) -> Liveness {
        if *self.inner.shutdown_tx.borrow() {
            return self.get(store_id);
        }

        let (generation, probe) = {
            let mut stores = self.inner.lock();
            let entry = stores.entry(store_id).or_insert(Entry {
                state: Liveness::Reachable,
                probe: None,
            });
            if entry.state != Liveness::Reachable {
                return entry.state;
            }
            match &entry.probe {
                Some((generation, probe)) => (*generation, probe.clone()),
                None => {
                    let generation = self.inner.next_generation.fetch_add(1, Ordering::Relaxed);
                    let probe = self.inner.probe_once(store_id).boxed().shared();
                    entry.probe = Some((generation, probe.clone()));
                    (generation, probe)
                }
            }
        };

        let result = probe.await;

        let mut stores = self.inner.lock();
        if let Some(entry) = stores.get_mut(&store_id) {
            // The first waiter to finish applies the probe's result.
            if matches!(&entry.probe, Some((g, _)) if *g == generation) {
                entry.probe = None;
                if let ProbeOutcome::Liveness(liveness) = &result {
                    if *liveness != Liveness::Reachable
                        && entry.state == Liveness::Reachable
                        && !*self.inner.shutdown_tx.borrow()
                    {
                        info!(
                            storeID = store_id,
                            liveness:? = liveness;
                            "[health check] store is not reachable, start its health check loop"
                        );
                        entry.state = *liveness;
                        self.inner.spawn_health_check_loop(store_id);
                    }
                }
            }
            if entry.state == Liveness::Reachable && entry.probe.is_none() {
                stores.remove(&store_id);
            }
        }
        match result {
            ProbeOutcome::Liveness(liveness) => liveness,
            ProbeOutcome::Invalid { .. } => Liveness::Unknown,
        }
    }
}

impl Inner {
    fn lock(&self) -> StoresGuard<'_> {
        StoresGuard {
            stores: self.stores.lock().unwrap_or_else(|e| e.into_inner()),
            has_stores: &self.has_stores,
        }
    }

    fn state(&self, store_id: StoreId) -> Liveness {
        if !self.has_stores.load(Ordering::Acquire) {
            return Liveness::Reachable;
        }
        self.lock()
            .get(&store_id)
            .map_or(Liveness::Reachable, |entry| entry.state)
    }

    // go: client-go locate.requestLiveness L2
    /// One probe, bounded by the liveness timeout: a store that does not answer in time is
    /// unreachable (client-go's health check fails with its context's deadline).
    fn probe_once(&self, store_id: StoreId) -> impl std::future::Future<Output = ProbeOutcome> {
        let probe = (self.probe)(store_id);
        let timeout = self.timeout;
        async move {
            tokio::time::timeout(timeout, probe)
                .await
                .unwrap_or(ProbeOutcome::Liveness(Liveness::Unreachable))
        }
    }

    // go: client-go locate.startHealthCheckLoop L2
    /// client-go `startHealthCheckLoop`: probe the store every `interval` until it is
    /// reachable again (or gone), then forget it. The loop holds the state weakly and
    /// observes `shutdown_tx` so it exits promptly on `shutdown()` or `Drop`.
    ///
    /// The probes start on a ticker, as Go's `bgRunner.schedule` does: the time a probe takes
    /// is part of the interval. A store that is cut off makes every probe run into its timeout,
    /// which is as long as the interval, so the probes follow each other without a pause.
    fn spawn_health_check_loop(self: &Arc<Self>, store_id: StoreId) {
        if *self.shutdown_tx.borrow() {
            return;
        }
        let weak = Arc::downgrade(self);
        let interval = self.interval;
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let fut = async move {
            let mut ticker =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                if *shutdown_rx.borrow() {
                    return;
                }
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => return,
                    _ = ticker.tick() => {}
                }
                if *shutdown_rx.borrow() {
                    return;
                }
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let result = tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => return,
                    result = inner.probe_once(store_id) => result,
                };
                let mut stores = inner.lock();
                let Some(entry) = stores.get_mut(&store_id) else {
                    return;
                };
                match result {
                    ProbeOutcome::Liveness(Liveness::Reachable) => {
                        info!(storeID = store_id; "[health check] store became reachable");
                        entry.state = Liveness::Reachable;
                        if entry.probe.is_none() {
                            stores.remove(&store_id);
                        }
                        return;
                    }
                    ProbeOutcome::Invalid { addr, state } => {
                        info!(
                            storeID = store_id,
                            addr = addr.as_str(),
                            state = state;
                            "[health check] store is invalid(tombstone or removed), stop checking"
                        );
                        entry.state = Liveness::Reachable;
                        if entry.probe.is_none() {
                            stores.remove(&store_id);
                        }
                        return;
                    }
                    ProbeOutcome::Liveness(liveness) => entry.state = liveness,
                }
            }
        };
        match &self.runtime {
            Some(handle) => {
                handle.spawn(fut);
            }
            None => {
                tokio::spawn(fut);
            }
        }
    }
}

/// `grpc.health.v1.HealthCheckRequest` (grpc/health/v1/health.proto).
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct HealthCheckRequest {
    #[prost(string, tag = "1")]
    pub service: String,
}

/// `grpc.health.v1.HealthCheckResponse`; `status` is its `ServingStatus` enum.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct HealthCheckResponse {
    #[prost(int32, tag = "1")]
    pub status: i32,
}

pub(crate) const HEALTH_CHECK_PATH: &str = "/grpc.health.v1.Health/Check";
pub(crate) const SERVING_STATUS_UNKNOWN: i32 = 0;
pub(crate) const SERVING_STATUS_SERVING: i32 = 1;
pub(crate) const SERVING_STATUS_SERVICE_UNKNOWN: i32 = 3;

/// Zero-allocation formatter for `grpc.health.v1.HealthCheckResponse.ServingStatus` matching
/// Go's `zap.Stringer("status", status)` (`internal/locate/store_cache.go:785`).
pub(crate) struct ServingStatusDisplay(pub(crate) i32);

impl std::fmt::Display for ServingStatusDisplay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            SERVING_STATUS_UNKNOWN => f.write_str("UNKNOWN"),
            SERVING_STATUS_SERVING => f.write_str("SERVING"),
            2 => f.write_str("NOT_SERVING"),
            SERVING_STATUS_SERVICE_UNKNOWN => f.write_str("SERVICE_UNKNOWN"),
            other => write!(f, "{other}"),
        }
    }
}

/// client-go `invokeKVStatusAPI`'s reading of a health response.
pub(crate) fn liveness_of_status(status: i32) -> Liveness {
    match status {
        SERVING_STATUS_SERVING => Liveness::Reachable,
        SERVING_STATUS_UNKNOWN | SERVING_STATUS_SERVICE_UNKNOWN => Liveness::Unknown,
        _ => Liveness::Unreachable,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    /// A probe answering from a shared state, counting its calls.
    fn probe(state: Arc<Mutex<Liveness>>, calls: Arc<AtomicUsize>) -> LivenessProbe {
        Arc::new(move |_| {
            let state = state.clone();
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                // A probe that takes some time, so that concurrent checks overlap.
                tokio::time::sleep(Duration::from_millis(100)).await;
                Some(*state.lock().unwrap())
            }
            .boxed()
        })
    }

    #[tokio::test(start_paused = true)]
    async fn unreachable_store_is_marked_once_and_the_loop_flips_it_back() {
        let state = Arc::new(Mutex::new(Liveness::Unreachable));
        let calls = Arc::new(AtomicUsize::new(0));
        let liveness = StoreLiveness::new(probe(state.clone(), calls.clone()));
        assert_eq!(liveness.get(1), Liveness::Reachable);

        // Concurrent checks share one probe.
        let checks = futures::future::join_all((0..8).map(|_| liveness.check(1))).await;
        assert!(checks.iter().all(|l| *l == Liveness::Unreachable));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(liveness.get(1), Liveness::Unreachable);
        assert_eq!(liveness.get(2), Liveness::Reachable);

        // A store already marked is not probed again by requests: its loop is running.
        assert_eq!(liveness.check(1).await, Liveness::Unreachable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // The loop probes every second while the store stays down.
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(liveness.get(1), Liveness::Unreachable);

        // The store comes back: the next tick marks it reachable and the loop stops.
        *state.lock().unwrap() = Liveness::Reachable;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(liveness.get(1), Liveness::Reachable);
        let after = calls.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(calls.load(Ordering::SeqCst), after, "the loop has stopped");
        assert!(liveness.inner.lock().is_empty());
    }

    /// Requests ask without taking the lock while no store has an entry. One that asks after a
    /// change must see it, whatever the other cores do.
    #[test]
    fn a_change_is_seen_by_every_thread_once_it_is_made() {
        const ROUNDS: u64 = 20_000;
        let liveness = StoreLiveness::new(Arc::new(|_| async { None }.boxed()));
        // `phase % 4`: 0, the store is reachable; 2, it is not; 1 and 3, it is being changed.
        let phase = AtomicU64::new(0);
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    start.wait();
                    let mut last = 0;
                    while last < ROUNDS * 4 {
                        last = phase.load(Ordering::SeqCst);
                        let state = liveness.get(1);
                        if phase.load(Ordering::SeqCst) == last {
                            match last % 4 {
                                0 => assert_eq!(state, Liveness::Reachable),
                                2 => assert_eq!(state, Liveness::Unreachable),
                                _ => {}
                            }
                        }
                    }
                });
            }
            start.wait();
            for _ in 0..ROUNDS {
                phase.fetch_add(1, Ordering::SeqCst);
                let down = Entry {
                    state: Liveness::Unreachable,
                    probe: None,
                };
                liveness.inner.lock().insert(1, down);
                phase.fetch_add(1, Ordering::SeqCst);
                std::thread::yield_now();
                phase.fetch_add(1, Ordering::SeqCst);
                liveness.inner.lock().remove(&1);
                phase.fetch_add(1, Ordering::SeqCst);
                std::thread::yield_now();
            }
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_reachable_probe_changes_nothing() {
        let state = Arc::new(Mutex::new(Liveness::Reachable));
        let calls = Arc::new(AtomicUsize::new(0));
        let liveness = StoreLiveness::new(probe(state, calls.clone()));
        assert_eq!(liveness.check(1).await, Liveness::Reachable);
        assert_eq!(liveness.get(1), Liveness::Reachable);
        assert!(liveness.inner.lock().is_empty());
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "no loop for a reachable store"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_probe_that_hangs_times_out_as_unreachable() {
        let hanging: LivenessProbe = Arc::new(|_| futures::future::pending().boxed());
        let liveness = StoreLiveness::new(hanging);
        let start = tokio::time::Instant::now();
        assert_eq!(liveness.check(7).await, Liveness::Unreachable);
        assert_eq!(start.elapsed(), STORE_LIVENESS_TIMEOUT);
        assert_eq!(liveness.get(7), Liveness::Unreachable);
    }

    /// client-go probes on a ticker of 1 s, so a store that comes back is seen by the next
    /// probe, not up to a second later.
    #[tokio::test(start_paused = true)]
    async fn probes_that_time_out_follow_each_other() {
        let calls = Arc::new(AtomicUsize::new(0));
        let probe_calls = calls.clone();
        let probe: LivenessProbe = Arc::new(move |_| {
            probe_calls.fetch_add(1, Ordering::SeqCst);
            futures::future::pending().boxed()
        });
        let liveness = StoreLiveness::new(probe);
        assert_eq!(liveness.check(7).await, Liveness::Unreachable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // The loop's probes start 1, 2, .., 10 s after the check.
        tokio::time::sleep(Duration::from_millis(10_500)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 11);
    }

    #[tokio::test(start_paused = true)]
    async fn a_tombstone_store_stops_the_loop() {
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe_gone = gone.clone();
        let probe: LivenessProbe = Arc::new(move |_| {
            let gone = probe_gone.load(Ordering::SeqCst);
            async move { (!gone).then_some(Liveness::Unreachable) }.boxed()
        });
        let liveness = StoreLiveness::new(probe);
        assert_eq!(liveness.check(3).await, Liveness::Unreachable);
        gone.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(liveness.get(3), Liveness::Reachable);
        assert!(liveness.inner.lock().is_empty());
    }

    #[test]
    fn health_statuses() {
        assert_eq!(liveness_of_status(1), Liveness::Reachable);
        assert_eq!(liveness_of_status(0), Liveness::Unknown);
        assert_eq!(liveness_of_status(3), Liveness::Unknown);
        assert_eq!(liveness_of_status(2), Liveness::Unreachable);
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_store_logs_store_id_addr_and_state() {
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe_gone = gone.clone();
        let liveness = StoreLiveness::with_store_probe(Arc::new(move |_| {
            let is_gone = probe_gone.load(Ordering::SeqCst);
            async move {
                if is_gone {
                    ProbeOutcome::Invalid {
                        addr: "127.0.0.1:20160".to_owned(),
                        state: "removed",
                    }
                } else {
                    ProbeOutcome::Liveness(Liveness::Unreachable)
                }
            }
            .boxed()
        }));
        let start = crate::util::log::test_logger::checkpoint();
        assert_eq!(liveness.check(99).await, Liveness::Unreachable);
        gone.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Info
                && r.message
                    == "[health check] store is invalid(tombstone or removed), stop checking"
                && r.kv("storeID") == Some("99")
                && r.kv("addr") == Some("127.0.0.1:20160")
                && r.kv("state") == Some("removed")
        }));
    }

    #[test]
    fn health_check_loop_runs_on_injected_runtime() {
        let caller_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("test-liveness-caller")
            .enable_all()
            .build()
            .unwrap();
        let ctrl_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("test-liveness-ctrl")
            .enable_all()
            .build()
            .unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let probe_calls = calls.clone();
        let probe: LivenessProbe = Arc::new(move |_| {
            let tx = tx.clone();
            let call_idx = probe_calls.fetch_add(1, Ordering::SeqCst);
            async move {
                let thread_name = std::thread::current().name().map(str::to_owned);
                let _ = tx.send((call_idx, thread_name));
                if call_idx == 0 {
                    Some(Liveness::Unreachable)
                } else {
                    Some(Liveness::Reachable)
                }
            }
            .boxed()
        });

        let liveness = Arc::new(
            StoreLiveness::with_timing(probe, Duration::from_secs(1), Duration::from_millis(10))
                .with_runtime(ctrl_rt.handle().clone()),
        );

        let liveness_for_caller = liveness.clone();
        caller_rt.block_on(async move {
            let check_res = tokio::spawn(async move { liveness_for_caller.check(1).await })
                .await
                .unwrap();
            assert_eq!(check_res, Liveness::Unreachable);

            let (first_idx, first_thread) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("timed out waiting for initial probe")
                .expect("probe channel closed");
            assert_eq!(first_idx, 0);
            assert_eq!(first_thread.as_deref(), Some("test-liveness-caller"));

            let (loop_idx, loop_thread) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("timed out waiting for background health-check probe")
                .expect("probe channel closed");
            assert_eq!(loop_idx, 1);
            assert_eq!(loop_thread.as_deref(), Some("test-liveness-ctrl"));
            assert_ne!(loop_thread, first_thread);

            // Wait briefly for the loop to record Reachable and exit cleanly.
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while liveness.get(1) != Liveness::Reachable {
                assert!(
                    std::time::Instant::now() < deadline,
                    "store did not transition back to Reachable"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            liveness.shutdown();
        });

        ctrl_rt.shutdown_timeout(Duration::from_secs(5));
        caller_rt.shutdown_timeout(Duration::from_secs(5));
    }

    #[tokio::test]
    async fn shutdown_terminates_sleeping_loop_promptly_and_prevents_subsequent_probes() {
        let calls = Arc::new(AtomicUsize::new(0));
        let probe_calls = calls.clone();
        let probe: LivenessProbe = Arc::new(move |_| {
            probe_calls.fetch_add(1, Ordering::SeqCst);
            async { Some(Liveness::Unreachable) }.boxed()
        });

        let liveness =
            StoreLiveness::with_timing(probe, Duration::from_secs(1), Duration::from_secs(60));
        assert_eq!(liveness.check(1).await, Liveness::Unreachable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(Arc::weak_count(&liveness.inner), 1);

        let start = std::time::Instant::now();
        liveness.shutdown();
        while Arc::weak_count(&liveness.inner) > 0 {
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "health-check loop did not exit promptly after shutdown()"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Subsequent checks after shutdown do not invoke the probe or spawn new loops.
        assert_eq!(liveness.check(1).await, Liveness::Unreachable);
        assert_eq!(liveness.check(2).await, Liveness::Reachable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(Arc::weak_count(&liveness.inner), 0);
    }

    #[tokio::test]
    async fn drop_terminates_sleeping_loop_promptly() {
        let calls = Arc::new(AtomicUsize::new(0));
        let probe_calls = calls.clone();
        let probe: LivenessProbe = Arc::new(move |_| {
            probe_calls.fetch_add(1, Ordering::SeqCst);
            async { Some(Liveness::Unreachable) }.boxed()
        });

        let liveness =
            StoreLiveness::with_timing(probe, Duration::from_secs(1), Duration::from_secs(60));
        // Hold a strong reference to `inner` so `shutdown_tx` remains alive; only `Drop`
        // signaling `shutdown()` can wake the 60s sleeping loop.
        let inner_handle = liveness.inner.clone();
        assert_eq!(liveness.check(1).await, Liveness::Unreachable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(Arc::weak_count(&inner_handle), 1);

        let start = std::time::Instant::now();
        drop(liveness);
        while Arc::weak_count(&inner_handle) > 0 {
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "health-check loop did not exit promptly on Drop"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
