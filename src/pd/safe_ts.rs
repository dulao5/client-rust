// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-store and PD cluster-level SafeTS cache and background updater (client-go
//! `KVStore.updateSafeTS` / `updateGlobalTxnScopeTSFromPD` / `GetMinSafeTS`,
//! `tikv/kv.go:621-888`).
//!
//! When configured with a PD min-resolved-ts HTTP fetcher and `"global"` transaction scope
//! (default), tries PD's cluster-level `GET /pd/api/v1/min-resolved-ts` first and returns early
//! when valid, avoiding per-store `StoreSafeTS` gRPCs. Otherwise falls back to querying PD's
//! per-store `GET /pd/api/v1/min-resolved-ts?scope=...` and then per-store TiKV `StoreSafeTS`
//! gRPCs for any store missing or returning `0`/`u64::MAX`, tracking the monotonically
//! non-decreasing per-store `safe_ts` and deriving the minimum `safe_ts` per `txn_scope`.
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

/// Asynchronously fetches cluster-level (`store_ids.is_empty()`) or per-store
/// (`!store_ids.is_empty()`) minimum resolved timestamps from PD's HTTP API
/// (`/pd/api/v1/min-resolved-ts`).
pub type PdMinResolvedTsFetcher = Arc<
    dyn Fn(Vec<u64>) -> BoxFuture<'static, Result<(u64, HashMap<u64, u64>)>>
        + Send
        + Sync
        + 'static,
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
    pd_min_resolved_ts_fetcher: Mutex<Option<PdMinResolvedTsFetcher>>,
    txn_scope: Mutex<String>,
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
                pd_min_resolved_ts_fetcher: Mutex::new(None),
                txn_scope: Mutex::new(GLOBAL_TXN_SCOPE.to_owned()),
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

    /// Install or replace the PD HTTP min-resolved-ts fetcher used by
    /// [`Self::update_safe_ts`] before falling back to per-store `StoreSafeTS` gRPCs.
    pub fn set_pd_min_resolved_ts_fetcher(&self, fetcher: PdMinResolvedTsFetcher) {
        *self
            .inner
            .pd_min_resolved_ts_fetcher
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(fetcher);
    }

    /// Configure the client's transaction scope (`""` normalizes to `"global"`).
    ///
    /// When set to `"global"`, [`Self::update_safe_ts`] attempts PD's cluster-level
    /// `GET /pd/api/v1/min-resolved-ts` shortcut first; any other scope skips the cluster
    /// shortcut and populates per-zone scopes (matching `client-go`
    /// `KVStore.updateGlobalTxnScopeTSFromPD`).
    pub fn set_txn_scope(&self, txn_scope: impl Into<String>) {
        let scope = txn_scope.into();
        let normalized = if scope.is_empty() {
            GLOBAL_TXN_SCOPE.to_owned()
        } else {
            scope
        };
        *self
            .inner
            .txn_scope
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = normalized;
    }

    /// Return the configured transaction scope used by [`Self::update_safe_ts`].
    pub fn txn_scope(&self) -> String {
        self.inner
            .txn_scope
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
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

    // go: client-go tikv.KVStore.updateGlobalTxnScopeTSFromPD L2
    async fn update_global_txn_scope_ts_from_pd(&self) -> bool {
        let is_global = self
            .txn_scope
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_str()
            == GLOBAL_TXN_SCOPE;
        if !is_global {
            return false;
        }
        let pd_fetcher = self
            .pd_min_resolved_ts_fetcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let Some(pd_fetcher) = pd_fetcher else {
            return false;
        };

        match pd_fetcher(Vec::new()).await {
            Err(err) => {
                debug!(error:% = err; "get resolved TS from PD failed");
                false
            }
            Ok((cluster_min_safe_ts, _)) => {
                if !is_valid_safe_ts(cluster_min_safe_ts) {
                    return false;
                }
                // Metrics parity with Go TiDB v8.5.8 (`tikv/kv.go:850-852`,
                // `dulao5/tidb-rs#1098`): client-go binds `skipSafeTSUpdateCounter`,
                // `successSafeTSUpdateCounter`, and `clusterMinSafeTSGap` (`store="cluster"`) at
                // package init time before TiDB calls `InitMetrics("tidb", "tikvclient")`, so Go
                // TiDB v8.5.8 never exposes `store="cluster"` in
                // `tidb_tikvclient_safets_update_counter` or
                // `tidb_tikvclient_min_safets_gap_seconds`. We therefore update `min_safe_ts`
                // monotonically and return early here without emitting `SAFE_TS_UPDATE` or
                // `MIN_SAFE_TS_GAP`; those families are recorded only on the per-store fallback
                // path below.
                let mut min_map = self.min_safe_ts.lock().unwrap_or_else(|e| e.into_inner());
                let pre_cluster_min_safe_ts = min_map.get(GLOBAL_TXN_SCOPE).copied().unwrap_or(0);
                if pre_cluster_min_safe_ts <= cluster_min_safe_ts {
                    min_map.insert(GLOBAL_TXN_SCOPE.to_owned(), cluster_min_safe_ts);
                }
                true
            }
        }
    }

    // go: client-go tikv.KVStore.updateSafeTS L2
    async fn update_safe_ts(&self) -> Result<()> {
        let _serialize = self.update_lock.lock().await;
        // Try to get the cluster-level minimum resolved timestamp from PD first.
        if self.update_global_txn_scope_ts_from_pd().await {
            return Ok(());
        }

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

        // Try to get per-store minimum resolved timestamps from PD before calling TiKV StoreSafeTS.
        let pd_fetcher = self
            .pd_min_resolved_ts_fetcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let store_min_resolved_ts = if let Some(pd_fetcher) = pd_fetcher {
            if stores.is_empty() {
                None
            } else {
                let store_ids: Vec<u64> = stores.iter().map(|(m, _)| m.id).collect();
                match pd_fetcher(store_ids.clone()).await {
                    Ok((_, store_map)) => Some(store_map),
                    Err(err) => {
                        debug!(
                            error:% = err,
                            stores:? = store_ids;
                            "get resolved TS from PD failed"
                        );
                        None
                    }
                }
            }
        } else {
            None
        };

        let req = crate::transaction::new_store_safe_ts_request(Vec::new(), Vec::new());

        let results = join_all(stores.iter().map(|(meta, store)| {
            let store_id = meta.id;
            let pd_safe_ts = store_min_resolved_ts
                .as_ref()
                .and_then(|m| m.get(&store_id).copied())
                .filter(|&ts| is_valid_safe_ts(ts));
            let client = store.client.clone();
            let req = req.clone();
            async move {
                // If getting the minimum resolved timestamp from PD succeeded with a valid TS,
                // use it without sending a TiKV StoreSafeTS gRPC (`tikv/kv.go:770-791`).
                if let Some(safe_ts) = pd_safe_ts {
                    return (store_id, Ok(safe_ts));
                }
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

// go: client-go tikv.isValidSafeTS L1
fn is_valid_safe_ts(ts: u64) -> bool {
    ts != 0 && ts != u64::MAX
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

    #[tokio::test]
    async fn pd_cluster_min_resolved_ts_early_returns_and_is_monotonic() {
        let store_fetcher_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let s1 = make_store(
            51_001,
            Some("z1"),
            Arc::new(AtomicU64::new(500)),
            kv_calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let stores = Arc::new(Mutex::new(vec![s1]));
        let stores_c = stores.clone();
        let store_fetcher_calls_c = store_fetcher_calls.clone();
        let cache = SafeTsCache::with_fetcher(Arc::new(move || {
            store_fetcher_calls_c.fetch_add(1, Ordering::SeqCst);
            let list = stores_c.lock().unwrap().clone();
            async move { Ok(list) }.boxed()
        }));

        let pd_ts = Arc::new(AtomicU64::new(900));
        let pd_calls = Arc::new(AtomicUsize::new(0));
        let pd_ts_c = pd_ts.clone();
        let pd_calls_c = pd_calls.clone();
        cache.set_pd_min_resolved_ts_fetcher(Arc::new(move |ids| {
            assert!(ids.is_empty(), "expected cluster-level PD query");
            pd_calls_c.fetch_add(1, Ordering::SeqCst);
            let ts = pd_ts_c.load(Ordering::SeqCst);
            async move { Ok((ts, HashMap::new())) }.boxed()
        }));

        // Valid cluster TS updates global scope without calling store_fetcher or TiKV StoreSafeTS.
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 900);
        assert_eq!(cache.get_min_safe_ts(""), 900);
        assert_eq!(pd_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store_fetcher_calls.load(Ordering::SeqCst), 0);
        assert_eq!(kv_calls.load(Ordering::SeqCst), 0);

        // Regression (< previous) is skipped monotonically and still returns early.
        pd_ts.store(750, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 900);
        assert_eq!(pd_calls.load(Ordering::SeqCst), 2);
        assert_eq!(store_fetcher_calls.load(Ordering::SeqCst), 0);
        assert_eq!(kv_calls.load(Ordering::SeqCst), 0);

        // Higher cluster TS advances global min_safe_ts.
        pd_ts.store(1200, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 1200);
        assert_eq!(kv_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn pd_cluster_fallback_on_error_zero_and_max_u64() {
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_ts = Arc::new(AtomicU64::new(300));
        let s1 = make_store(
            51_011,
            Some("z1"),
            kv_ts.clone(),
            kv_calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let stores = Arc::new(Mutex::new(vec![s1]));
        let stores_c = stores.clone();
        let cache = SafeTsCache::with_fetcher(Arc::new(move || {
            let list = stores_c.lock().unwrap().clone();
            async move { Ok(list) }.boxed()
        }));

        // Mode: 0 = error, 1 = cluster 0, 2 = cluster u64::MAX (per-store map empty).
        let mode = Arc::new(AtomicU64::new(0));
        let mode_c = mode.clone();
        cache.set_pd_min_resolved_ts_fetcher(Arc::new(move |_ids| {
            let m = mode_c.load(Ordering::SeqCst);
            async move {
                match m {
                    0 => Err(Error::PdClientError("pd http unavailable".to_owned())),
                    1 => Ok((0, HashMap::new())),
                    2 => Ok((u64::MAX, HashMap::new())),
                    _ => unreachable!(),
                }
            }
            .boxed()
        }));

        // 1. PD error -> falls back to StoreSafeTS gRPC.
        cache.update_safe_ts().await.unwrap();
        assert_eq!(kv_calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 300);

        // 2. PD returns 0 -> falls back to StoreSafeTS gRPC.
        kv_ts.store(400, Ordering::SeqCst);
        mode.store(1, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(kv_calls.load(Ordering::SeqCst), 2);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 400);

        // 3. PD returns u64::MAX -> falls back to StoreSafeTS gRPC.
        kv_ts.store(500, Ordering::SeqCst);
        mode.store(2, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(kv_calls.load(Ordering::SeqCst), 3);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 500);
    }

    #[tokio::test]
    async fn pd_per_store_min_resolved_ts_and_mixed_fallback() {
        let kv1_calls = Arc::new(AtomicUsize::new(0));
        let kv2_calls = Arc::new(AtomicUsize::new(0));
        let s1 = make_store(
            51_021,
            Some("z1"),
            Arc::new(AtomicU64::new(600)),
            kv1_calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let s2 = make_store(
            51_022,
            Some("z2"),
            Arc::new(AtomicU64::new(700)),
            kv2_calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let stores = Arc::new(Mutex::new(vec![s1, s2]));
        let stores_c = stores.clone();
        let cache = SafeTsCache::with_fetcher(Arc::new(move || {
            let list = stores_c.lock().unwrap().clone();
            async move { Ok(list) }.boxed()
        }));

        // Mode: 0 = both valid from PD (0 StoreSafeTS calls),
        //       1 = store 2 returns 0 (falls back only for store 2),
        //       2 = store 1 returns u64::MAX (falls back only for store 1).
        let mode = Arc::new(AtomicU64::new(0));
        let mode_c = mode.clone();
        cache.set_pd_min_resolved_ts_fetcher(Arc::new(move |ids| {
            let m = mode_c.load(Ordering::SeqCst);
            async move {
                if ids.is_empty() {
                    // Force per-store fallback by returning u64::MAX for cluster-level query.
                    return Ok((u64::MAX, HashMap::new()));
                }
                let mut map = HashMap::new();
                match m {
                    0 => {
                        map.insert(51_021, 150);
                        map.insert(51_022, 120);
                    }
                    1 => {
                        map.insert(51_021, 200);
                        map.insert(51_022, 0);
                    }
                    2 => {
                        map.insert(51_021, u64::MAX);
                        map.insert(51_022, 750);
                    }
                    _ => unreachable!(),
                }
                Ok((u64::MAX, map))
            }
            .boxed()
        }));

        // 1. Both stores answered by PD per-store query -> 0 TiKV StoreSafeTS RPCs.
        cache.update_safe_ts().await.unwrap();
        assert_eq!(kv1_calls.load(Ordering::SeqCst), 0);
        assert_eq!(kv2_calls.load(Ordering::SeqCst), 0);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 120);
        assert_eq!(cache.get_min_safe_ts("z1"), 150);
        assert_eq!(cache.get_min_safe_ts("z2"), 120);

        // 2. Store 2 returns 0 from PD -> falls back to TiKV only for store 2.
        mode.store(1, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(kv1_calls.load(Ordering::SeqCst), 0);
        assert_eq!(kv2_calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 200);
        assert_eq!(cache.get_min_safe_ts("z1"), 200);
        assert_eq!(cache.get_min_safe_ts("z2"), 700);

        // 3. Store 1 returns u64::MAX from PD -> falls back to TiKV only for store 1.
        mode.store(2, Ordering::SeqCst);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(kv1_calls.load(Ordering::SeqCst), 1);
        assert_eq!(kv2_calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 600);
        assert_eq!(cache.get_min_safe_ts("z1"), 600);
        assert_eq!(cache.get_min_safe_ts("z2"), 750);
    }

    #[tokio::test]
    async fn non_global_txn_scope_skips_cluster_shortcut() {
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let s1 = make_store(
            51_031,
            Some("z1"),
            Arc::new(AtomicU64::new(450)),
            kv_calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let s2 = make_store(
            51_032,
            Some("z2"),
            Arc::new(AtomicU64::new(350)),
            kv_calls.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let stores = Arc::new(Mutex::new(vec![s1, s2]));
        let stores_c = stores.clone();
        let cache = SafeTsCache::with_fetcher(Arc::new(move || {
            let list = stores_c.lock().unwrap().clone();
            async move { Ok(list) }.boxed()
        }));

        let cluster_queries = Arc::new(AtomicUsize::new(0));
        let store_queries = Arc::new(AtomicUsize::new(0));
        let cq = cluster_queries.clone();
        let sq = store_queries.clone();
        cache.set_pd_min_resolved_ts_fetcher(Arc::new(move |ids| {
            let cq = cq.clone();
            let sq = sq.clone();
            async move {
                if ids.is_empty() {
                    cq.fetch_add(1, Ordering::SeqCst);
                    Ok((9999, HashMap::new()))
                } else {
                    sq.fetch_add(1, Ordering::SeqCst);
                    let mut map = HashMap::new();
                    map.insert(51_031, 410);
                    map.insert(51_032, 310);
                    Ok((310, map))
                }
            }
            .boxed()
        }));

        assert_eq!(cache.txn_scope(), GLOBAL_TXN_SCOPE);
        cache.set_txn_scope("z1");
        assert_eq!(cache.txn_scope(), "z1");

        cache.update_safe_ts().await.unwrap();
        assert_eq!(cluster_queries.load(Ordering::SeqCst), 0);
        assert_eq!(store_queries.load(Ordering::SeqCst), 1);
        assert_eq!(kv_calls.load(Ordering::SeqCst), 0);
        assert_eq!(cache.get_min_safe_ts("z1"), 410);
        assert_eq!(cache.get_min_safe_ts("z2"), 310);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 310);

        // Resetting to "" normalizes back to "global" and re-enables the cluster shortcut.
        cache.set_txn_scope("");
        assert_eq!(cache.txn_scope(), GLOBAL_TXN_SCOPE);
        cache.update_safe_ts().await.unwrap();
        assert_eq!(cluster_queries.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get_min_safe_ts(GLOBAL_TXN_SCOPE), 9999);
    }
}
