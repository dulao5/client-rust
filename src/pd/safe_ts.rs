// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-store SafeTS cache and background updater (client-go `KVStore.updateSafeTS` /
//! `GetMinSafeTS`, `tikv/kv.go:621-819`).
//!
//! Queries `StoreSafeTS` across active TiKV stores, tracks the monotonically non-decreasing per-store
//! `safe_ts`, and derives the minimum `safe_ts` per `txn_scope` (`"global"` / `""` across all
//! active stores, or per `zone` label).
//!
//! Background periodic refresh is **disabled by default** so clients that do not opt in issue
//! zero background KV/PD RPCs.

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use fail::fail_point;
use futures::future::join_all;
use futures::future::BoxFuture;
use log::debug;
use log::warn;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::store::Store;
use crate::Error;
use crate::Result;

/// Default transaction scope covering all active stores (`client-go` `oracle.GlobalTxnScope`).
pub const GLOBAL_TXN_SCOPE: &str = "global";

/// Store label key used for placement/DC transaction scope matching (`client-go` `DCLabelKey`).
pub const DC_LABEL_KEY: &str = "zone";

/// Asynchronously lists active stores with their PD metadata (`metapb::Store`) and connected
/// KV clients.
pub type SafeTsStoreFetcher = Arc<
    dyn Fn() -> BoxFuture<'static, Result<Vec<(metapb::Store, Store)>>> + Send + Sync + 'static,
>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RefreshConfig {
    enabled: bool,
    interval: Duration,
    generation: u64,
}

impl Default for RefreshConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval: SafeTsCache::DEFAULT_UPDATE_INTERVAL,
            generation: 0,
        }
    }
}

struct Inner {
    safe_ts: Mutex<HashMap<u64, u64>>,
    min_safe_ts: Mutex<HashMap<String, u64>>,
    store_fetcher: Mutex<Option<SafeTsStoreFetcher>>,
    runtime: Mutex<Option<tokio::runtime::Handle>>,
    config_tx: watch::Sender<RefreshConfig>,
    refresh_control: Mutex<()>,
    update_lock: tokio::sync::Mutex<()>,
}

/// Cache of per-store `safe_ts` values and scope-level minimums (`min_safe_ts`).
#[derive(Clone)]
pub struct SafeTsCache {
    inner: Arc<Inner>,
}

impl fmt::Debug for SafeTsCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cfg = *self.inner.config_tx.borrow();
        let min_safe_ts = self
            .inner
            .min_safe_ts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        f.debug_struct("SafeTsCache")
            .field("min_safe_ts", &min_safe_ts)
            .field("refresh_enabled", &cfg.enabled)
            .field("update_interval", &cfg.interval)
            .finish()
    }
}

impl Default for SafeTsCache {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SafeTsCache {
    fn drop(&mut self) {
        if Arc::strong_count(&self.inner) == 1 {
            self.set_refresh_enabled(false);
        }
    }
}

impl SafeTsCache {
    /// Default background `safe_ts` refresh interval (client-go `safeTSUpdateInterval = 2s`).
    pub const DEFAULT_UPDATE_INTERVAL: Duration = Duration::from_secs(2);

    /// Construct an empty [`SafeTsCache`] with background refresh disabled.
    pub fn new() -> Self {
        let (config_tx, _) = watch::channel(RefreshConfig::default());
        Self {
            inner: Arc::new(Inner {
                safe_ts: Mutex::new(HashMap::new()),
                min_safe_ts: Mutex::new(HashMap::new()),
                store_fetcher: Mutex::new(None),
                runtime: Mutex::new(None),
                config_tx,
                refresh_control: Mutex::new(()),
                update_lock: tokio::sync::Mutex::new(()),
            }),
        }
    }

    /// Construct a [`SafeTsCache`] wired with `fetcher` (background refresh starts disabled).
    pub fn with_fetcher(fetcher: SafeTsStoreFetcher) -> Self {
        let this = Self::new();
        this.set_fetcher(fetcher);
        this
    }

    /// Install or replace the store metadata fetcher used by [`Self::update_safe_ts`] and opt-in
    /// periodic background refresh.
    pub fn set_fetcher(&self, fetcher: SafeTsStoreFetcher) {
        *self
            .inner
            .store_fetcher
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(fetcher);
    }

    /// Configure the Tokio runtime handle used when spawning background refresh loops.
    pub fn set_runtime(&self, handle: tokio::runtime::Handle) {
        *self.inner.runtime.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    /// Return the cached minimum `safe_ts` for `txn_scope` (`""` normalizes to `"global"`), or `0`
    /// when no active stores match or the cache is uninitialized.
    pub fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        let scope = if txn_scope.is_empty() {
            GLOBAL_TXN_SCOPE
        } else {
            txn_scope
        };
        *self
            .inner
            .min_safe_ts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(scope)
            .unwrap_or(&0)
    }

    // go: client-go tikv.KVStore.getSafeTS L2
    /// Return the latest recorded `safe_ts` for `store_id`, if any.
    pub fn safe_ts_for_store(&self, store_id: u64) -> Option<u64> {
        self.inner
            .safe_ts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&store_id)
            .copied()
    }

    /// Return the current periodic refresh interval.
    pub fn update_interval(&self) -> Duration {
        self.inner.config_tx.borrow().interval
    }

    /// Update the periodic refresh interval (must be > 0).
    pub fn set_update_interval(&self, interval: Duration) -> Result<()> {
        if interval.is_zero() {
            return Err(Error::StringError("updateInterval must be > 0".to_owned()));
        }
        let _guard = self
            .inner
            .refresh_control
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut cfg = *self.inner.config_tx.borrow();
        cfg.interval = interval;
        self.inner.config_tx.send_replace(cfg);
        Ok(())
    }

    /// Return whether opt-in periodic background `safe_ts` refreshing is currently active.
    pub fn is_refresh_enabled(&self) -> bool {
        self.inner.config_tx.borrow().enabled
    }

    // go: client-go tikv.KVStore.safeTSUpdater L3
    /// Enable or disable periodic background `safe_ts` refreshing across stores.
    ///
    /// Periodic refreshing is **disabled by default** (zero background RPCs). Disabling promptly
    /// cancels any active background task.
    pub fn set_refresh_enabled(&self, enabled: bool) {
        let _guard = self
            .inner
            .refresh_control
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut cfg = *self.inner.config_tx.borrow();
        if cfg.enabled == enabled {
            return;
        }
        cfg.enabled = enabled;
        cfg.generation = cfg.generation.wrapping_add(1);
        self.inner.config_tx.send_replace(cfg);

        if !enabled {
            return;
        }

        let Some(handle) = self.inner.runtime_handle() else {
            warn!("safe_ts periodic refresh enabled outside a Tokio runtime");
            return;
        };

        let weak = Arc::downgrade(&self.inner);
        let config_rx = self.inner.config_tx.subscribe();
        let initial_tick = Instant::now();
        let generation = cfg.generation;
        handle.spawn(run_refresh_loop(weak, config_rx, generation, initial_tick));
    }

    /// Fetch `GetStoreSafeTS` from every active store once and recompute per-scope `min_safe_ts`.
    pub async fn update_safe_ts(&self) -> Result<()> {
        self.inner.update_safe_ts().await
    }
}

impl Inner {
    fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        self.runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
    }

    async fn update_safe_ts(&self) -> Result<()> {
        let _serialize = self.update_lock.lock().await;
        let fetcher = self
            .store_fetcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::InternalError {
                message: "safe_ts store fetcher is not configured".to_owned(),
            })?;

        let raw_stores = fetcher().await?;
        let stores: Vec<(metapb::Store, Store)> = raw_stores
            .into_iter()
            .filter(|(meta, _)| {
                metapb::StoreState::try_from(meta.state)
                    .is_ok_and(|s| s != metapb::StoreState::Tombstone)
                    && meta.node_state != metapb::NodeState::Removed as i32
            })
            .collect();

        let req = crate::transaction::new_store_safe_ts_request(Vec::new(), Vec::new());

        let results = join_all(stores.iter().map(|(meta, store)| {
            let store_id = meta.id;
            let client = store.client.clone();
            let req = req.clone();
            async move {
                // go: client-go tikv.KVStore.updateSafeTS L2
                let injected_err = || -> Option<Error> {
                    fail_point!("safe-ts-store-error", |val| {
                        let matched = match val.as_deref() {
                            None | Some("") => true,
                            Some(id_str) => id_str.parse::<u64>().ok() == Some(store_id),
                        };
                        if matched {
                            Some(Error::InternalError {
                                message: format!(
                                    "failpoint: safe-ts-store-error on store {store_id}"
                                ),
                            })
                        } else {
                            None
                        }
                    });
                    None
                };
                if let Some(err) = injected_err() {
                    return (store_id, Err(err));
                }
                let res = client.dispatch(&req).await.and_then(|any| {
                    any.downcast::<kvrpcpb::StoreSafeTsResponse>()
                        .map(|r| r.safe_ts)
                        .map_err(|_| Error::InternalError {
                            message: "unexpected response type for StoreSafeTsRequest".to_owned(),
                        })
                });
                let res = res.map(|safe_ts| {
                    let fp = || -> Option<u64> {
                        fail_point!("safe-ts-override", |val| {
                            // Supports `"max"`, `"<ts>"`, or `"<store_id>:<max|ts>"` so unit
                            // tests can scope overrides to their own store IDs.
                            let raw = val.as_deref().unwrap_or("");
                            let spec = if let Some((id_str, rhs)) = raw.split_once(':') {
                                if id_str.parse::<u64>().ok() != Some(store_id) {
                                    return None;
                                }
                                rhs
                            } else {
                                raw
                            };
                            if spec.eq_ignore_ascii_case("max") {
                                Some(u64::MAX)
                            } else {
                                spec.parse::<u64>().ok()
                            }
                        });
                        None
                    };
                    fp().unwrap_or(safe_ts)
                });
                (store_id, res)
            }
        }))
        .await;

        let active_ids: HashSet<u64> = stores.iter().map(|(m, _)| m.id).collect();
        let mut new_min_map = HashMap::new();
        {
            let mut safe_ts_map = self.safe_ts.lock().unwrap_or_else(|e| e.into_inner());
            safe_ts_map.retain(|store_id, _| active_ids.contains(store_id));

            for (store_id, res) in results {
                match res {
                    Ok(safe_ts) => {
                        let pre_safe_ts = safe_ts_map.get(&store_id).copied().unwrap_or(0);
                        if pre_safe_ts > safe_ts {
                            crate::metrics::safe_ts_update("skip", store_id);
                            crate::metrics::min_safe_ts_gap_seconds(store_id, pre_safe_ts);
                            continue;
                        }
                        // go: client-go tikv.KVStore.setSafeTS L2
                        if safe_ts == u64::MAX {
                            warn!(store_id = store_id; "skip setting safe-ts to max uint64");
                            continue;
                        }
                        safe_ts_map.insert(store_id, safe_ts);
                        crate::metrics::safe_ts_update("success", store_id);
                        crate::metrics::min_safe_ts_gap_seconds(store_id, safe_ts);
                    }
                    Err(err) => {
                        crate::metrics::safe_ts_update("fail", store_id);
                        debug!(store_id = store_id, error:% = err; "update safeTS failed");
                    }
                }
            }

            let mut txn_scope_map: HashMap<String, Vec<u64>> = HashMap::new();
            for (meta, _) in &stores {
                txn_scope_map
                    .entry(GLOBAL_TXN_SCOPE.to_owned())
                    .or_default()
                    .push(meta.id);
                if let Some(zone) = store_zone_label(meta) {
                    if zone != GLOBAL_TXN_SCOPE {
                        txn_scope_map
                            .entry(zone.to_owned())
                            .or_default()
                            .push(meta.id);
                    }
                }
            }

            if txn_scope_map.is_empty() {
                new_min_map.insert(GLOBAL_TXN_SCOPE.to_owned(), 0);
            } else {
                for (scope, store_ids) in txn_scope_map {
                    let min_safe_ts = compute_min_safe_ts(&safe_ts_map, &store_ids);
                    // go: client-go tikv.KVStore.setMinSafeTS L2
                    if min_safe_ts == u64::MAX {
                        warn!(txn_scope = scope.as_str(); "skip setting min-safe-ts to max uint64");
                        continue;
                    }
                    new_min_map.insert(scope, min_safe_ts);
                }
            }
        }

        *self.min_safe_ts.lock().unwrap_or_else(|e| e.into_inner()) = new_min_map;
        Ok(())
    }
}

// go: client-go locate.Store.GetLabelValue L2
fn store_zone_label(store: &metapb::Store) -> Option<&str> {
    store
        .labels
        .iter()
        .find(|label| label.key == DC_LABEL_KEY && !label.value.is_empty())
        .map(|label| label.value.as_str())
}

// go: client-go tikv.KVStore.updateMinSafeTS L2
/// Mirror client-go `updateMinSafeTS` (`tikv/kv.go:681-706`):
/// - Empty store list -> `0`.
/// - Missing store (`!ok`) -> forces `0` (store not initialized yet).
/// - `safe_ts == 0` is skipped unless all stores in the scope are `0` (in which case returns `0`).
fn compute_min_safe_ts(safe_ts_map: &HashMap<u64, u64>, store_ids: &[u64]) -> u64 {
    if store_ids.is_empty() {
        return 0;
    }
    let mut min_safe_ts = u64::MAX;
    for store_id in store_ids {
        match safe_ts_map.get(store_id).copied() {
            Some(safe_ts) => {
                if safe_ts != 0 && safe_ts < min_safe_ts {
                    min_safe_ts = safe_ts;
                }
            }
            None => {
                min_safe_ts = 0;
            }
        }
    }
    if min_safe_ts == u64::MAX {
        0
    } else {
        min_safe_ts
    }
}

async fn wait_until_stopped(rx: &mut watch::Receiver<RefreshConfig>, generation: u64) {
    loop {
        {
            let cfg = *rx.borrow_and_update();
            if !cfg.enabled || cfg.generation != generation {
                return;
            }
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn run_refresh_loop(
    weak: Weak<Inner>,
    mut config_rx: watch::Receiver<RefreshConfig>,
    generation: u64,
    initial_tick: Instant,
) {
    let mut last_tick = initial_tick;
    let mut next_tick = initial_tick + config_rx.borrow().interval;

    loop {
        {
            let cfg = *config_rx.borrow_and_update();
            if !cfg.enabled || cfg.generation != generation {
                return;
            }
        }

        let sleep = tokio::time::sleep_until(next_tick);
        tokio::pin!(sleep);
        tokio::select! {
            biased;
            changed = config_rx.changed() => {
                if changed.is_err() {
                    return;
                }
                let cfg = *config_rx.borrow_and_update();
                if !cfg.enabled || cfg.generation != generation {
                    return;
                }
                next_tick = (last_tick + cfg.interval).max(Instant::now());
            }
            _ = &mut sleep => {
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                {
                    let cfg = *config_rx.borrow();
                    if !cfg.enabled || cfg.generation != generation {
                        return;
                    }
                }
                tokio::select! {
                    biased;
                    _ = wait_until_stopped(&mut config_rx, generation) => {
                        return;
                    }
                    res = inner.update_safe_ts() => {
                        if let Err(e) = res {
                            warn!(error:% = e; "safe_ts background update failed");
                        }
                    }
                }
                last_tick = Instant::now();
                let interval = config_rx.borrow().interval;
                next_tick = last_tick + interval;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use futures::FutureExt;

    use super::*;
    use crate::mock::MockKvClient;

    fn make_store(
        id: u64,
        zone: Option<&str>,
        safe_ts: Arc<AtomicU64>,
        calls: Arc<AtomicUsize>,
        fail: Arc<std::sync::atomic::AtomicBool>,
    ) -> (metapb::Store, Store) {
        let mut meta = metapb::Store {
            id,
            address: format!("store-{id}"),
            ..Default::default()
        };
        if let Some(zone) = zone {
            meta.labels.push(metapb::StoreLabel {
                key: DC_LABEL_KEY.to_owned(),
                value: zone.to_owned(),
            });
        }
        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let safe_req = req
                .downcast_ref::<kvrpcpb::StoreSafeTsRequest>()
                .expect("expected StoreSafeTsRequest");
            let kr = safe_req.key_range.as_ref().expect("empty KeyRange");
            assert!(kr.start_key.is_empty());
            assert!(kr.end_key.is_empty());
            calls.fetch_add(1, Ordering::SeqCst);
            if fail.load(Ordering::SeqCst) {
                return Err(Error::GrpcAPI(tonic::Status::unavailable("store down")));
            }
            Ok(Box::new(kvrpcpb::StoreSafeTsResponse {
                safe_ts: safe_ts.load(Ordering::SeqCst),
            }) as Box<dyn Any>)
        });
        (meta, Store::new(Arc::new(client)))
    }

    #[tokio::test]
    async fn min_safe_ts_across_stores_zeros_and_scopes() {
        let calls = Arc::new(AtomicUsize::new(0));
        let ts1 = Arc::new(AtomicU64::new(100));
        let ts2 = Arc::new(AtomicU64::new(80));
        let ts3 = Arc::new(AtomicU64::new(120));
        let fail2 = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let s1 = make_store(
            1,
            Some("z1"),
            ts1.clone(),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let s2 = make_store(2, Some("z2"), ts2.clone(), calls.clone(), fail2.clone());
        let s3 = make_store(
            3,
            Some("z1"),
            ts3.clone(),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );

        let stores = Arc::new(Mutex::new(vec![s1, s2, s3]));
        let stores_c = stores.clone();
        let cache = SafeTsCache::with_fetcher(Arc::new(move || {
            let list = stores_c.lock().unwrap().clone();
            async move { Ok(list) }.boxed()
        }));

        // Uninitialized returns 0.
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 0);
        assert_eq!(cache.get_min_safe_ts(""), 0);
        assert_eq!(cache.get_min_safe_ts("z1"), 0);

        cache.update_safe_ts().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 80);
        assert_eq!(cache.get_min_safe_ts(""), 80);
        assert_eq!(cache.get_min_safe_ts("z1"), 100);
        assert_eq!(cache.get_min_safe_ts("z2"), 80);
        assert_eq!(cache.get_min_safe_ts("unknown_zone"), 0);

        // SafeTS cannot decrease monotonically.
        ts2.store(50, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(2), Some(80));
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 80);

        // u64::MAX is skipped without corrupting state.
        ts1.store(u64::MAX, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(1), Some(100));

        // 0-safe-ts store is skipped when other stores in scope have non-zero safe-ts.
        ts1.store(140, Ordering::SeqCst);
        let ts4 = Arc::new(AtomicU64::new(0));
        let s4 = make_store(
            4,
            Some("z1"),
            ts4.clone(),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        stores.lock().unwrap().push(s4);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(4), Some(0));
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 80);
        assert_eq!(cache.get_min_safe_ts("z1"), 120);

        // When ALL stores in a scope report 0, min_safe_ts for that scope is 0.
        let s_zero = make_store(
            5,
            Some("z_zero"),
            Arc::new(AtomicU64::new(0)),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        stores.lock().unwrap().push(s_zero);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.get_min_safe_ts("z_zero"), 0);

        // An uninitialized store whose RPC fails forces min_safe_ts to 0 for its scopes.
        let s_down = make_store(
            6,
            Some("z_down"),
            Arc::new(AtomicU64::new(200)),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        );
        stores.lock().unwrap().push(s_down);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 0);
        assert_eq!(cache.get_min_safe_ts("z_down"), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn safe_ts_background_refresh_zero_rpcs_until_started_and_stops_cleanly() {
        let calls = Arc::new(AtomicUsize::new(0));
        let safe_ts = Arc::new(AtomicU64::new(500));
        let s1 = make_store(
            1,
            None,
            safe_ts.clone(),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let cache = SafeTsCache::with_fetcher(Arc::new(move || {
            let s = s1.clone();
            async move { Ok(vec![s]) }.boxed()
        }));

        assert!(!cache.is_refresh_enabled());
        // Advancing 60s while disabled must issue 0 RPCs.
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 0);

        // Opt-in enables periodic updates at configured interval.
        cache
            .set_update_interval(Duration::from_millis(500))
            .unwrap();
        cache.set_refresh_enabled(true);
        assert!(cache.is_refresh_enabled());
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 500);

        // Disabling stops further RPCs cleanly across >= 60s.
        cache.set_refresh_enabled(false);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // Dropping while enabled cancels the background loop cleanly.
        safe_ts.store(700, Ordering::SeqCst);
        cache.set_refresh_enabled(true);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        drop(cache);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn safe_ts_failpoints_exercise_store_error_max_and_regression_guards() {
        let scenario = fail::FailScenario::setup();
        struct FailReset;
        impl Drop for FailReset {
            fn drop(&mut self) {
                let _ = fail::cfg("safe-ts-store-error", "off");
                let _ = fail::cfg("safe-ts-override", "off");
            }
        }
        let _reset = FailReset;

        let calls = Arc::new(AtomicUsize::new(0));
        let ts1 = Arc::new(AtomicU64::new(500));
        let ts2 = Arc::new(AtomicU64::new(400));
        // Unique store IDs so scoped failpoint payloads never collide with parallel unit tests.
        let s1 = make_store(
            9001,
            Some("fp-z1"),
            ts1.clone(),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let s2 = make_store(
            9002,
            Some("fp-z2"),
            ts2.clone(),
            calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let cache = SafeTsCache::with_fetcher(Arc::new(move || {
            let s1 = s1.clone();
            let s2 = s2.clone();
            async move { Ok(vec![s1, s2]) }.boxed()
        }));

        // Initial healthy refresh establishes baseline per-store and min safe_ts.
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(9001), Some(500));
        assert_eq!(cache.safe_ts_for_store(9002), Some(400));
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 400);

        // 1. Injected regression (< previous) is skipped without moving safe_ts backward.
        fail::cfg("safe-ts-override", "return(9002:100)").unwrap();
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(9002), Some(400));
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 400);

        // 2. Injected u64::MAX is rejected (matching client-go skip setting safe-ts to max uint64).
        fail::cfg("safe-ts-override", "return(9001:max)").unwrap();
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(9001), Some(500));
        assert_eq!(cache.get_min_safe_ts("fp-z1"), 500);
        fail::cfg("safe-ts-override", "off").unwrap();

        // 3. Injected store RPC error on an already-initialized store preserves cached safe_ts.
        ts1.store(900, Ordering::SeqCst);
        fail::cfg("safe-ts-store-error", "return(9001)").unwrap();
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(9001), Some(500));
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 400);

        // Clearing failpoint allows store 9001 to advance cleanly.
        fail::cfg("safe-ts-store-error", "off").unwrap();
        ts2.store(800, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.safe_ts_for_store(9001), Some(900));
        assert_eq!(cache.safe_ts_for_store(9002), Some(800));
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 800);

        drop(_reset);
        scenario.teardown();
    }
}
