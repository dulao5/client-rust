// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use log::debug;
use log::info;
use rand::Rng;
use tokio::sync::watch;
use tokio::sync::Notify;
use tokio::sync::RwLock;
use tokio::time::Instant;

use crate::common::Error;
use crate::metrics;
use crate::metrics::RegionCacheOp;
use crate::pd::Cluster;
use crate::pd::RetryClient;
use crate::pd::RetryClientTrait;
use crate::proto::metapb::Store;
use crate::proto::metapb::{self};
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::Key;
use crate::Result;

const MAX_RETRY_WAITING_CONCURRENT_REQUEST: usize = 4;

/// Default idle TTL for cached regions (`client-go` `regionCacheTTLSec = 600`,
/// `internal/locate/region_cache.go:142`).
pub(crate) const DEFAULT_REGION_CACHE_TTL: Duration = Duration::from_secs(600);
/// Default maximum random jitter added on top of [`DEFAULT_REGION_CACHE_TTL`] (`client-go`
/// `regionCacheTTLJitterSec = 60`, `internal/locate/region_cache.go:150`).
pub(crate) const DEFAULT_REGION_CACHE_JITTER: Duration = Duration::from_secs(60);
/// Default background GC interval (`client-go` `cleanCacheInterval = time.Second`,
/// `internal/locate/region_cache.go:2801`).
pub(crate) const DEFAULT_GC_INTERVAL: Duration = Duration::from_secs(1);
/// Maximum cached regions checked per background GC tick (`client-go`
/// `cleanRegionNumPerRound = 50`, `internal/locate/region_cache.go:2802`).
pub(crate) const DEFAULT_GC_REGION_NUM_PER_ROUND: usize = 50;

/// Configuration for [`RegionCache`] idle TTL, jitter, and background eviction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RegionCacheConfig {
    pub(crate) ttl: Duration,
    pub(crate) jitter: Duration,
    pub(crate) gc_interval: Duration,
    pub(crate) gc_limit: usize,
}

impl Default for RegionCacheConfig {
    fn default() -> Self {
        Self {
            ttl: DEFAULT_REGION_CACHE_TTL,
            jitter: DEFAULT_REGION_CACHE_JITTER,
            gc_interval: DEFAULT_GC_INTERVAL,
            gc_limit: DEFAULT_GC_REGION_NUM_PER_ROUND,
        }
    }
}

/// Outcome of handling an `EpochNotMatch` error's `current_regions` against the local cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EpochNotMatchOutcome {
    /// Cache was updated (or already held the current epoch) from `current_regions`; retry
    /// immediately without backoff or PD lookups.
    Updated,
    /// TiKV reported an older epoch for `ver_id.id` than our cached `ver_id`; preserve the cache
    /// and back off `BoRegionMiss`.
    TikvBehind,
    /// `current_regions` was empty, lacked an epoch or electable voter, had an invalid key range,
    /// failed to advance the epoch, or (with codec enabled) failed memcomparable decoding; `ver_id`
    /// was invalidated and the caller should back off `BoRegionMiss` before reloading from PD.
    ///
    /// Intentional conservative go-gap: when `current_regions` is empty, both `client-go`
    /// (`IsFakeRegionError` in `txnkv/*` and `coprocessor.go`) and `client-rust` back off
    /// `BoRegionMiss`; when `current_regions` is non-empty but unusable, `client-go`'s
    /// `IsFakeRegionError` is `false` so KV callers reload without sleeping (risking a tight loop
    /// on malformed metadata), whereas `client-rust` pays one `BoRegionMiss` (2 ms initial step)
    /// before reloading from PD.
    Invalidated,
}

/// Returns `true` when `current_regions` contains a region with `id == ver_id.id` whose epoch is
/// older than `ver_id` (`conf_ver < ver_id.conf_ver || version < ver_id.ver`), meaning TiKV has
/// not yet applied a conf change/split/merge that our cache already knows.
// go: client-go locate.RegionCache.OnRegionEpochNotMatch L2
pub(crate) fn is_tikv_behind(ver_id: &RegionVerId, current_regions: &[metapb::Region]) -> bool {
    current_regions.iter().any(|meta| {
        if meta.id != ver_id.id {
            return false;
        }
        let (conf_ver, version) = meta
            .region_epoch
            .as_ref()
            .map_or((0, 0), |epoch| (epoch.conf_ver, epoch.version));
        conf_ver < ver_id.conf_ver || version < ver_id.ver
    })
}

// go: client-go locate.Region.switchWorkLeaderToPeer L2
fn select_initial_leader_peer(
    peers: &[metapb::Peer],
    leader_hint_store_id: Option<StoreId>,
) -> Option<metapb::Peer> {
    let is_electable =
        |peer: &&metapb::Peer| !peer.is_witness && peer.role != metapb::PeerRole::Learner as i32;
    if let Some(store_id) = leader_hint_store_id {
        if let Some(peer) = peers
            .iter()
            .filter(is_electable)
            .find(|peer| peer.store_id == store_id)
        {
            return Some(peer.clone());
        }
    }
    peers.iter().find(is_electable).cloned()
}

struct CachedRegion {
    region: RegionWithLeader,
    /// Monotonic expiry timestamp in milliseconds relative to `RegionCacheCore::start`.
    ttl_ms: AtomicI64,
}

impl CachedRegion {
    fn new(region: RegionWithLeader, ttl_ms: i64) -> Self {
        Self {
            region,
            ttl_ms: AtomicI64::new(ttl_ms),
        }
    }

    // go: client-go locate.Region.isCacheTTLExpired L1
    fn is_ttl_expired(&self, now_ms: i64) -> bool {
        now_ms > self.ttl_ms.load(Ordering::Acquire)
    }

    fn refresh_ttl(&self, new_ttl_ms: i64) {
        self.ttl_ms.store(new_ttl_ms, Ordering::Release);
    }
}

struct RegionCacheMap {
    /// RegionVerID -> CachedRegion. It stores the concrete region caches.
    /// RegionVerID is the unique identifer of a region *across time*.
    ver_id_to_region: HashMap<RegionVerId, CachedRegion>,
    /// Start_key -> RegionVerID
    ///
    /// Invariant: there are no intersecting regions in the map at any time.
    key_to_ver_id: BTreeMap<Key, RegionVerId>,
    /// RegionID -> RegionVerID. Note: regions with identical ID doesn't necessarily
    /// mean they are the same, they can be different regions across time.
    id_to_ver_id: HashMap<RegionId, RegionVerId>,
    /// We don't want to spawn multiple queries querying a same region id. If a
    /// request is on its way, others will wait for its completion.
    on_my_way_id: HashMap<RegionId, Arc<Notify>>,
}

impl RegionCacheMap {
    fn new() -> RegionCacheMap {
        RegionCacheMap {
            ver_id_to_region: HashMap::new(),
            key_to_ver_id: BTreeMap::new(),
            id_to_ver_id: HashMap::new(),
            on_my_way_id: HashMap::new(),
        }
    }

    // go: client-go locate.regionIndexMu.removeVersionFromCache L2
    fn remove_region_entry(&mut self, ver_id: &RegionVerId) -> Option<CachedRegion> {
        let entry = self.ver_id_to_region.remove(ver_id)?;
        let region_id = entry.region.id();
        let start_key = entry.region.start_key();
        if self.id_to_ver_id.get(&region_id) == Some(ver_id) {
            self.id_to_ver_id.remove(&region_id);
        }
        if self.key_to_ver_id.get(&start_key) == Some(ver_id) {
            self.key_to_ver_id.remove(&start_key);
        }
        Some(entry)
    }

    // go: client-go locate.RegionCache.InvalidateCachedRegion L2
    fn invalidate_region(&mut self, ver_id: &RegionVerId) {
        if self.remove_region_entry(ver_id).is_some() {
            metrics::region_cache(RegionCacheOp::InvalidateRegionFromCache, true);
            debug!(region:? = ver_id; "invalidated region cache entry");
        }
    }

    // go: client-go locate.RegionCache.gcRoundFunc L2
    fn evict_expired_region(&mut self, ver_id: &RegionVerId) -> bool {
        // Like client-go `gcRoundFunc`, TTL eviction deletes the map/BTree entries directly without
        // bumping `InvalidateRegionFromCache`.
        let evicted = self.remove_region_entry(ver_id).is_some();
        if evicted {
            debug!(region:? = ver_id; "evicted expired region cache entry");
        }
        evicted
    }

    // go: client-go locate.regionIndexMu.insertRegionToCache L2
    fn insert_region(
        &mut self,
        region: RegionWithLeader,
        preserve_existing_leader: bool,
        ttl_ms: i64,
    ) {
        let new_ver = region.ver_id();
        if let Some(old_ver) = self.id_to_ver_id.get(&region.id()) {
            if old_ver.ver > new_ver.ver || old_ver.conf_ver > new_ver.conf_ver {
                debug!(
                    region_id = region.id(),
                    cached_ver:? = old_ver,
                    incoming_ver:? = new_ver;
                    "skipping stale region insert for region id"
                );
                return;
            }
            if preserve_existing_leader && old_ver == &new_ver {
                if let Some(existing) = self.ver_id_to_region.get(old_ver) {
                    if existing.region.leader.is_some() {
                        existing.refresh_ttl(ttl_ms);
                        return;
                    }
                }
            }
        }

        let end_key = region.end_key();
        let mut to_be_removed: HashSet<RegionVerId> = HashSet::new();

        if let Some(ver_id) = self.id_to_ver_id.get(&region.id()) {
            to_be_removed.insert(ver_id.clone());
        }

        let mut search_range = if end_key.is_empty() {
            self.key_to_ver_id.range::<Key, _>(..)
        } else {
            self.key_to_ver_id.range::<Key, _>(..end_key)
        };
        while let Some((_, ver_id_in_cache)) = search_range.next_back() {
            let region_in_cache = &self.ver_id_to_region.get(ver_id_in_cache).unwrap().region;
            let cache_ver = region_in_cache.ver_id();
            // Empty `end_key` represents +infinity in TiKV region ranges.
            if region_in_cache.region.end_key.is_empty()
                || region_in_cache.region.end_key > region.region.start_key
            {
                if cache_ver.ver > new_ver.ver {
                    debug!(
                        region_id = region.id(),
                        cached_ver:? = cache_ver,
                        incoming_ver:? = new_ver;
                        "skipping stale region insert overlapping newer cached region"
                    );
                    return;
                }
                to_be_removed.insert(ver_id_in_cache.clone());
            } else {
                break;
            }
        }

        if let Some(ver_at_start) = self.key_to_ver_id.get(&region.start_key()) {
            if ver_at_start.ver > new_ver.ver {
                debug!(
                    region_id = region.id(),
                    cached_ver:? = ver_at_start,
                    incoming_ver:? = new_ver;
                    "skipping stale region insert at matching start key"
                );
                return;
            }
            to_be_removed.insert(ver_at_start.clone());
        }

        for ver_id in to_be_removed {
            self.remove_region_entry(&ver_id);
        }
        self.key_to_ver_id
            .insert(region.start_key(), new_ver.clone());
        self.id_to_ver_id.insert(region.id(), new_ver.clone());
        self.ver_id_to_region
            .insert(new_ver, CachedRegion::new(region, ttl_ms));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GcControl {
    stopped: bool,
    generation: u64,
}

struct RegionCacheCore {
    region_cache: RwLock<RegionCacheMap>,
    start: Instant,
    base_ttl_ms: i64,
    jitter_ttl_ms: i64,
    gc_interval: Duration,
    gc_limit: usize,
    gc_control_lock: Mutex<()>,
    gc_control_tx: watch::Sender<GcControl>,
}

impl RegionCacheCore {
    fn now_ms(&self) -> i64 {
        let ms = Instant::now()
            .saturating_duration_since(self.start)
            .as_millis();
        i64::try_from(ms).unwrap_or(i64::MAX)
    }

    // go: client-go locate.nextTTL L1
    fn next_ttl_ms(&self, now_ms: i64) -> i64 {
        let jitter = if self.jitter_ttl_ms > 0 {
            rand::thread_rng().gen_range(0..self.jitter_ttl_ms)
        } else {
            0
        };
        now_ms
            .saturating_add(self.base_ttl_ms)
            .saturating_add(jitter)
    }

    // go: client-go locate.Region.checkRegionCacheTTL L2
    fn check_entry_ttl(&self, entry: &CachedRegion) -> bool {
        let now_ms = self.now_ms();
        let mut new_ttl: Option<i64> = None;
        loop {
            let ttl = entry.ttl_ms.load(Ordering::Acquire);
            if now_ms > ttl {
                return false;
            }
            // Skip CAS write when the remaining TTL still has jitter headroom beyond
            // `now_ms + base_ttl_ms`, matching client-go `ttl > ts + regionCacheTTLSec`.
            if ttl > now_ms.saturating_add(self.base_ttl_ms) {
                return true;
            }
            let next = *new_ttl.get_or_insert_with(|| self.next_ttl_ms(now_ms));
            if entry
                .ttl_ms
                .compare_exchange(ttl, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    // go: client-go locate.RegionCache.gcRoundFunc L2
    async fn gc_round(&self, cursor: &mut Key, limit: usize) -> usize {
        let limit = limit.max(1);
        let now_ms = self.now_ms();
        let (expired_ver_ids, next_cursor) = {
            let guard = self.region_cache.read().await;
            let mut scanned = 0usize;
            let mut expired = Vec::new();
            let mut next_cursor = None;
            for (start_key, ver_id) in guard.key_to_ver_id.range::<Key, _>(cursor.clone()..) {
                scanned += 1;
                if scanned > limit {
                    next_cursor = Some(start_key.clone());
                    break;
                }
                if let Some(entry) = guard.ver_id_to_region.get(ver_id) {
                    if entry.is_ttl_expired(now_ms) {
                        expired.push(ver_id.clone());
                    }
                }
            }
            (expired, next_cursor)
        };

        *cursor = next_cursor.unwrap_or(Key::EMPTY);
        if expired_ver_ids.is_empty() {
            return 0;
        }

        let mut evicted = 0usize;
        let mut guard = self.region_cache.write().await;
        let now_ms = self.now_ms();
        for ver_id in expired_ver_ids {
            // Re-verify under write lock so a concurrent PD reload that replaced this entry with
            // a fresh TTL (even with the same RegionVerId) is never mistakenly evicted.
            let still_expired = guard
                .ver_id_to_region
                .get(&ver_id)
                .is_some_and(|entry| entry.is_ttl_expired(now_ms));
            if still_expired && guard.evict_expired_region(&ver_id) {
                evicted += 1;
            }
        }
        evicted
    }
}

pub struct RegionCache<Client = RetryClient<Cluster>> {
    core: Arc<RegionCacheCore>,
    store_cache: RwLock<HashMap<StoreId, Store>>,
    inner_client: Arc<Client>,
}

impl<Client> Drop for RegionCache<Client> {
    // go: client-go locate.RegionCache.Close L2
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl<Client> RegionCache<Client> {
    pub fn new(inner_client: Arc<Client>) -> RegionCache<Client> {
        Self::with_config(inner_client, RegionCacheConfig::default())
    }

    // go: client-go locate.NewRegionCache L2
    pub(crate) fn with_config(
        inner_client: Arc<Client>,
        config: RegionCacheConfig,
    ) -> RegionCache<Client> {
        let base_ttl_ms = i64::try_from(config.ttl.as_millis()).unwrap_or(i64::MAX);
        let jitter_ttl_ms = i64::try_from(config.jitter.as_millis()).unwrap_or(i64::MAX);
        let (gc_control_tx, _) = watch::channel(GcControl {
            stopped: false,
            generation: 0,
        });
        let cache = RegionCache {
            core: Arc::new(RegionCacheCore {
                region_cache: RwLock::new(RegionCacheMap::new()),
                start: Instant::now(),
                base_ttl_ms,
                jitter_ttl_ms,
                gc_interval: config.gc_interval,
                gc_limit: config.gc_limit,
                gc_control_lock: Mutex::new(()),
                gc_control_tx,
            }),
            store_cache: RwLock::new(HashMap::new()),
            inner_client,
        };
        cache.start_gc_if_in_runtime();
        cache
    }

    /// Stop the background expired-region GC loop promptly.
    // go: client-go locate.RegionCache.Close L2
    pub(crate) fn shutdown(&self) {
        let _guard = self
            .core
            .gc_control_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut ctrl = *self.core.gc_control_tx.borrow();
        if ctrl.stopped {
            return;
        }
        ctrl.stopped = true;
        ctrl.generation = ctrl.generation.wrapping_add(1);
        self.core.gc_control_tx.send_replace(ctrl);
    }

    fn start_gc_if_in_runtime(&self) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.spawn_gc_on_handle(&handle);
        }
    }

    /// Start (or restart) the background expired-region GC loop on `handle`.
    pub(crate) fn set_runtime(&self, handle: tokio::runtime::Handle) {
        self.spawn_gc_on_handle(&handle);
    }

    fn spawn_gc_on_handle(&self, handle: &tokio::runtime::Handle) {
        if self.core.gc_interval.is_zero() || self.core.gc_limit == 0 {
            return;
        }
        let _guard = self
            .core
            .gc_control_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut ctrl = *self.core.gc_control_tx.borrow();
        if ctrl.stopped {
            return;
        }
        ctrl.generation = ctrl.generation.wrapping_add(1);
        let generation = ctrl.generation;
        self.core.gc_control_tx.send_replace(ctrl);

        let weak = Arc::downgrade(&self.core);
        let control_rx = self.core.gc_control_tx.subscribe();
        let interval = self.core.gc_interval;
        let limit = self.core.gc_limit;
        handle.spawn(run_gc_loop(weak, control_rx, generation, interval, limit));
    }

    #[cfg(test)]
    async fn run_gc_round_for_test(&self, cursor: &mut Key, limit: usize) -> usize {
        self.core.gc_round(cursor, limit).await
    }
}

// go: client-go locate.RegionCache.gcRoundFunc L2
async fn run_gc_loop(
    weak: Weak<RegionCacheCore>,
    mut control_rx: watch::Receiver<GcControl>,
    generation: u64,
    interval: Duration,
    limit: usize,
) {
    let mut cursor = Key::EMPTY;
    loop {
        {
            let ctrl = *control_rx.borrow_and_update();
            if ctrl.stopped || ctrl.generation != generation {
                return;
            }
        }
        tokio::select! {
            biased;
            changed = control_rx.changed() => {
                if changed.is_err() {
                    return;
                }
                let ctrl = *control_rx.borrow_and_update();
                if ctrl.stopped || ctrl.generation != generation {
                    return;
                }
            }
            _ = tokio::time::sleep(interval) => {}
        }
        {
            let ctrl = *control_rx.borrow();
            if ctrl.stopped || ctrl.generation != generation {
                return;
            }
        }
        let Some(core) = weak.upgrade() else {
            return;
        };
        core.gc_round(&mut cursor, limit).await;
    }
}

impl<C: RetryClientTrait> RegionCache<C> {
    // Retrieve cache entry by key. If there's no entry or its idle TTL expired, query PD and
    // update cache.
    // go: client-go locate.RegionCache.searchCachedRegionByKey L2
    pub async fn get_region_by_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let hit = {
            let region_cache_guard = self.core.region_cache.read().await;
            let res = region_cache_guard
                .key_to_ver_id
                .range::<Key, _>(..=key)
                .next_back()
                .map(|(_, ver_id)| ver_id.clone());

            res.and_then(|candidate_ver_id| {
                let entry = region_cache_guard.ver_id_to_region.get(&candidate_ver_id)?;
                if entry.region.contains(key) && self.core.check_entry_ttl(entry) {
                    Some(entry.region.clone())
                } else {
                    None
                }
            })
        };
        if let Some(region) = hit {
            return Ok(region);
        }
        self.read_through_region_by_key(key.clone()).await
    }

    /// Retrieve cache entry covering `key` as an exclusive/inclusive end key `(start_key, end_key]`.
    ///
    /// On a cache miss or expired TTL, queries PD via `get_region` and falls back to
    /// `get_prev_region` when `key` matches a region boundary
    /// (`reg.start_key == key && !key.is_empty()`), matching client-go `RegionCache.LocateEndKey`.
    // go: client-go locate.RegionCache.LocateEndKey L2
    pub async fn get_region_by_end_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let hit = {
            let region_cache_guard = self.core.region_cache.read().await;
            let candidate = if key.is_empty() {
                region_cache_guard
                    .key_to_ver_id
                    .iter()
                    .next_back()
                    .map(|(_, ver_id)| ver_id.clone())
            } else {
                region_cache_guard
                    .key_to_ver_id
                    .range::<Key, _>(..key)
                    .next_back()
                    .map(|(_, ver_id)| ver_id.clone())
            };

            candidate.and_then(|candidate_ver_id| {
                let entry = region_cache_guard.ver_id_to_region.get(&candidate_ver_id)?;
                if entry.region.contains_by_end(key) && self.core.check_entry_ttl(entry) {
                    Some(entry.region.clone())
                } else {
                    None
                }
            })
        };
        if let Some(region) = hit {
            return Ok(region);
        }
        self.read_through_region_by_end_key(key.clone()).await
    }

    /// Look up a cached region by its exact [`RegionVerId`] without querying PD.
    ///
    /// Mirrors client-go `RegionCache.GetCachedRegionWithRLock` + `isValid`
    /// (`internal/locate/region_cache.go:916-918,2549-2554`): returns `None` when the cache does
    /// not hold this exact epoch or its idle TTL has expired.
    // go: client-go locate.RegionCache.GetCachedRegionWithRLock L2
    pub async fn get_cached_region_by_ver_id(
        &self,
        ver_id: &RegionVerId,
    ) -> Option<RegionWithLeader> {
        let guard = self.core.region_cache.read().await;
        let entry = guard.ver_id_to_region.get(ver_id)?;
        if self.core.check_entry_ttl(entry) {
            Some(entry.region.clone())
        } else {
            None
        }
    }

    // Retrieve cache entry by RegionId. If there's no entry or its idle TTL expired, query PD and
    // update cache.
    // go: client-go locate.RegionCache.LocateRegionByID L2
    pub async fn get_region_by_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        for _ in 0..=MAX_RETRY_WAITING_CONCURRENT_REQUEST {
            let region_cache_guard = self.core.region_cache.read().await;

            // check cache
            if let Some(ver_id) = region_cache_guard.id_to_ver_id.get(&id) {
                if let Some(entry) = region_cache_guard.ver_id_to_region.get(ver_id) {
                    if self.core.check_entry_ttl(entry) {
                        return Ok(entry.region.clone());
                    }
                }
            }

            // check concurrent requests
            let notify = region_cache_guard.on_my_way_id.get(&id).cloned();
            let notified = notify.as_ref().map(|notify| notify.notified());
            drop(region_cache_guard);

            if let Some(n) = notified {
                n.await;
                continue;
            } else {
                return self.read_through_region_by_id(id).await;
            }
        }
        Err(Error::StringError(format!(
            "Concurrent PD requests failed for {MAX_RETRY_WAITING_CONCURRENT_REQUEST} times"
        )))
    }

    pub async fn get_store_by_id(&self, id: StoreId) -> Result<Store> {
        let store = self.store_cache.read().await.get(&id).cloned();
        match store {
            Some(store) => Ok(store),
            None => self.read_through_store_by_id(id).await,
        }
    }

    /// Return cached labels for `id`, loading store metadata from PD on cache miss.
    pub async fn get_store_labels(&self, id: StoreId) -> Result<Vec<metapb::StoreLabel>> {
        if let Some(labels) = self
            .store_cache
            .read()
            .await
            .get(&id)
            .map(|store| store.labels.clone())
        {
            return Ok(labels);
        }
        Ok(self.read_through_store_by_id(id).await?.labels)
    }

    /// Force read through (query from PD) and update cache
    // go: client-go locate.RegionCache.findRegionByKey L2
    pub async fn read_through_region_by_key(&self, key: Key) -> Result<RegionWithLeader> {
        let region = timed_load(
            RegionCacheOp::GetRegionWhenMiss,
            self.inner_client.clone().get_region(key.into()),
        )
        .await?;
        debug!(
            region_id = region.id(),
            leader_store_id:? = region.leader.as_ref().map(|l| l.store_id);
            "region cache: loaded region by key from PD"
        );
        self.add_region(region.clone()).await;
        Ok(region)
    }

    /// Force read through by end key from PD and update the cache.
    // go: client-go locate.RegionCache.LocateEndKey L2
    pub async fn read_through_region_by_end_key(&self, key: Key) -> Result<RegionWithLeader> {
        // go-exception: client-go `LocateEndKey(nil)` makes a single `GetRegion(nil)` PD call and
        // returns the first region (a latent quirk TiDB never hits because it supplies a non-empty
        // upper bound). `client-rust` exposes unbounded end keys in reverse scans (`Key::EMPTY`),
        // so walk forward monotonically (`next_end > cursor`) to locate the actual tail region
        // (`end_key.is_empty()`).
        if key.is_empty() {
            let mut cursor: Vec<u8> = {
                let guard = self.core.region_cache.read().await;
                let now_ms = self.core.now_ms();
                guard
                    .key_to_ver_id
                    .iter()
                    .next_back()
                    .and_then(|(_, ver_id)| guard.ver_id_to_region.get(ver_id))
                    .filter(|entry| !entry.is_ttl_expired(now_ms))
                    .map(|entry| entry.region.region.end_key.clone())
                    .unwrap_or_default()
            };
            loop {
                let region = timed_load(
                    RegionCacheOp::GetRegionWhenMiss,
                    self.inner_client.clone().get_region(cursor.clone()),
                )
                .await?;
                self.add_region(region.clone()).await;
                let next_end = region.region.end_key.clone();
                if next_end.is_empty() {
                    debug!(
                        region_id = region.id(),
                        leader_store_id:? = region.leader.as_ref().map(|l| l.store_id);
                        "region cache: loaded tail region by empty end key from PD"
                    );
                    return Ok(region);
                }
                if !cursor.is_empty() && next_end <= cursor {
                    return Err(Error::RegionForKeyNotFound { key: cursor });
                }
                cursor = next_end;
            }
        }

        let region = timed_load(
            RegionCacheOp::GetRegionWhenMiss,
            self.inner_client.clone().get_region(key.clone().into()),
        )
        .await?;
        let key_bytes: &[u8] = (&key).into();
        let region = if !region.region.start_key.is_empty()
            && region.region.start_key.as_slice() == key_bytes
        {
            timed_load(
                RegionCacheOp::GetRegionWhenMiss,
                self.inner_client.clone().get_prev_region(key.into()),
            )
            .await?
        } else {
            region
        };
        debug!(
            region_id = region.id(),
            leader_store_id:? = region.leader.as_ref().map(|l| l.store_id);
            "region cache: loaded region by end key from PD"
        );
        self.add_region(region.clone()).await;
        Ok(region)
    }

    /// Force read through (query from PD) and update cache
    // go: client-go locate.RegionCache.loadRegionByID L2
    async fn read_through_region_by_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        // put a notify to let others know the region id is being queried
        let notify = Arc::new(Notify::new());
        {
            let mut region_cache_guard = self.core.region_cache.write().await;
            region_cache_guard.on_my_way_id.insert(id, notify.clone());
        }

        let result = timed_load(
            RegionCacheOp::GetRegionById,
            self.inner_client.clone().get_region_by_id(id),
        )
        .await;
        if let Ok(region) = &result {
            debug!(
                region_id = region.id(),
                leader_store_id:? = region.leader.as_ref().map(|l| l.store_id);
                "region cache: loaded region by id from PD"
            );
            self.add_region(region.clone()).await;
        }

        // Notify others, on failure too: an entry left behind would make every later
        // `get_region_by_id(id)` wait for a notification that never comes (tidb-rs
        // `client-go-parity.md` §2). Waiters then retry and query PD themselves.
        {
            let mut region_cache_guard = self.core.region_cache.write().await;
            notify.notify_waiters();
            region_cache_guard.on_my_way_id.remove(&id);
        }

        result
    }

    async fn read_through_store_by_id(&self, id: StoreId) -> Result<Store> {
        let store = timed_load(
            RegionCacheOp::GetStore,
            self.inner_client.clone().get_store(id),
        )
        .await?;
        self.store_cache.write().await.insert(id, store.clone());
        Ok(store)
    }

    // go: client-go locate.RegionCache.insertRegionToCache L2
    pub async fn add_region(&self, region: RegionWithLeader) {
        let ttl_ms = self.core.next_ttl_ms(self.core.now_ms());
        let mut cache = self.core.region_cache.write().await;
        cache.insert_region(region, false, ttl_ms);
    }

    // go: client-go locate.RegionCache.UpdateLeader L2
    pub async fn update_leader(
        &self,
        ver_id: crate::region::RegionVerId,
        leader: metapb::Peer,
    ) -> Result<()> {
        let mut cache = self.core.region_cache.write().await;
        let region_entry = cache.ver_id_to_region.get_mut(&ver_id);
        if let Some(entry) = region_entry {
            entry.region.leader = Some(leader);
            debug!(region:? = ver_id; "updated cached region leader");
        }

        Ok(())
    }

    // go: client-go locate.RegionCache.InvalidateCachedRegion L2
    pub async fn invalidate_region_cache(&self, ver_id: crate::region::RegionVerId) {
        let mut cache = self.core.region_cache.write().await;
        cache.invalidate_region(&ver_id);
    }

    /// Update the cache directly from TiKV's `EpochNotMatch.current_regions` payload without a PD
    /// round-trip, mirroring client-go `RegionCache.OnRegionEpochNotMatch`.
    ///
    /// Callers pass `leader_hint_store_id` from the cached leader (`region_with_leader.leader`),
    /// rather than the responding peer's store as `client-go` passes `ctx.Store.storeID`. Those
    /// agree for leader reads and avoid installing a follower store as the initial leader of
    /// newly inserted regions after follower/mixed replica reads.
    // go: client-go locate.RegionCache.OnRegionEpochNotMatch L2
    pub(crate) async fn on_region_epoch_not_match(
        &self,
        ver_id: RegionVerId,
        leader_hint_store_id: Option<StoreId>,
        current_regions: Vec<metapb::Region>,
    ) -> EpochNotMatchOutcome {
        if current_regions.is_empty() {
            self.invalidate_region_cache(ver_id).await;
            return EpochNotMatchOutcome::Invalidated;
        }

        if is_tikv_behind(&ver_id, &current_regions) {
            info!(
                region:? = ver_id,
                leader_hint_store_id:? = leader_hint_store_id,
                current_regions_len = current_regions.len();
                "region epoch is ahead of tikv"
            );
            return EpochNotMatchOutcome::TikvBehind;
        }

        let mut new_regions = Vec::with_capacity(current_regions.len());
        for meta in current_regions {
            if meta.region_epoch.is_none() {
                self.invalidate_region_cache(ver_id).await;
                return EpochNotMatchOutcome::Invalidated;
            }
            if !meta.end_key.is_empty() && meta.start_key >= meta.end_key {
                self.invalidate_region_cache(ver_id).await;
                return EpochNotMatchOutcome::Invalidated;
            }
            let Some(leader) = select_initial_leader_peer(&meta.peers, leader_hint_store_id) else {
                self.invalidate_region_cache(ver_id).await;
                return EpochNotMatchOutcome::Invalidated;
            };
            new_regions.push(RegionWithLeader::new(meta, Some(leader)));
        }

        let contains_unchanged_ver_id = new_regions.iter().any(|region| region.ver_id() == ver_id);
        let advances_epoch = !contains_unchanged_ver_id
            && new_regions.iter().any(|region| {
                let r_ver = region.ver_id();
                r_ver.id != ver_id.id || r_ver.conf_ver > ver_id.conf_ver || r_ver.ver > ver_id.ver
            });
        if !advances_epoch {
            self.invalidate_region_cache(ver_id).await;
            return EpochNotMatchOutcome::Invalidated;
        }

        let now_ms = self.core.now_ms();
        let mut cache = self.core.region_cache.write().await;
        cache.invalidate_region(&ver_id);
        for region in new_regions {
            let ttl_ms = self.core.next_ttl_ms(now_ms);
            cache.insert_region(region, true, ttl_ms);
        }
        EpochNotMatchOutcome::Updated
    }

    pub async fn invalidate_store_cache(&self, store_id: StoreId) -> Option<Store> {
        let mut cache = self.store_cache.write().await;
        let removed = cache.remove(&store_id);
        if removed.is_some() {
            debug!(store_id = store_id; "invalidated store cache entry");
        }
        removed
    }

    pub async fn read_through_all_stores(&self) -> Result<Vec<Store>> {
        let stores = self
            .inner_client
            .clone()
            .get_all_stores()
            .await?
            .into_iter()
            .filter(is_valid_tikv_store)
            .collect::<Vec<_>>();
        for store in &stores {
            self.store_cache
                .write()
                .await
                .insert(store.id, store.clone());
        }
        Ok(stores)
    }
}

/// Load from PD and record client-go's region cache metrics: the operation's result, and its
/// duration when it succeeded.
async fn timed_load<T>(
    op: RegionCacheOp,
    load: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let start = std::time::Instant::now();
    let result = load.await;
    metrics::region_cache(op, result.is_ok());
    if result.is_ok() {
        metrics::load_region(op, start.elapsed());
    }
    result
}

const ENGINE_LABEL_KEY: &str = "engine";
const ENGINE_LABEL_TIFLASH: &str = "tiflash";
const ENGINE_LABEL_TIFLASH_COMPUTE: &str = "tiflash_compute";

fn is_valid_tikv_store(store: &metapb::Store) -> bool {
    if metapb::StoreState::try_from(store.state).unwrap() == metapb::StoreState::Tombstone {
        return false;
    }
    let is_tiflash = store.labels.iter().any(|label| {
        label.key == ENGINE_LABEL_KEY
            && (label.value == ENGINE_LABEL_TIFLASH || label.value == ENGINE_LABEL_TIFLASH_COMPUTE)
    });
    !is_tiflash
}

#[cfg(test)]
mod test {
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::Arc;

    use async_trait::async_trait;
    use tokio::sync::Mutex;

    use super::EpochNotMatchOutcome;
    use super::RegionCache;
    use crate::common::Error;
    use crate::pd::RetryClientTrait;
    use crate::proto::keyspacepb;
    use crate::proto::metapb::RegionEpoch;
    use crate::proto::metapb::{self};
    use crate::region::RegionId;
    use crate::region::RegionWithLeader;
    use crate::region::StoreId;
    use crate::region_cache::is_valid_tikv_store;
    use crate::Key;
    use crate::Result;

    #[derive(Default)]
    struct MockRetryClient {
        pub regions: Mutex<HashMap<RegionId, RegionWithLeader>>,
        pub stores: Mutex<HashMap<StoreId, metapb::Store>>,
        pub get_region_count: AtomicU64,
        pub get_prev_region_count: AtomicU64,
        pub get_store_count: AtomicU64,
    }

    #[async_trait]
    impl RetryClientTrait for MockRetryClient {
        async fn get_region(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_count.fetch_add(1, SeqCst);
            self.regions
                .lock()
                .await
                .iter()
                .filter(|(_, r)| r.contains(&key.clone().into()))
                .map(|(_, r)| r.clone())
                .next()
                .ok_or_else(|| Error::StringError("MockRetryClient: region not found".to_owned()))
        }

        async fn get_prev_region(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_prev_region_count.fetch_add(1, SeqCst);
            let k: Key = key.clone().into();
            let guard = self.regions.lock().await;
            let current = guard
                .values()
                .find(|r| r.contains(&k))
                .cloned()
                .ok_or_else(|| {
                    Error::StringError("MockRetryClient: region not found".to_owned())
                })?;
            if current.region.start_key.is_empty() {
                return Err(Error::RegionForKeyNotFound { key });
            }
            guard
                .values()
                .find(|r| r.region.end_key == current.region.start_key)
                .cloned()
                .ok_or_else(|| Error::RegionForKeyNotFound { key })
        }

        async fn get_region_by_id(
            self: Arc<Self>,
            region_id: crate::region::RegionId,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_count.fetch_add(1, SeqCst);
            self.regions
                .lock()
                .await
                .iter()
                .filter(|(id, _)| id == &&region_id)
                .map(|(_, r)| r.clone())
                .next()
                .ok_or_else(|| Error::StringError("MockRetryClient: region not found".to_owned()))
        }

        async fn get_store(
            self: Arc<Self>,
            id: crate::region::StoreId,
        ) -> Result<crate::proto::metapb::Store> {
            self.get_store_count.fetch_add(1, SeqCst);
            self.stores
                .lock()
                .await
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::StringError("MockRetryClient: store not found".to_owned()))
        }

        async fn get_all_stores(self: Arc<Self>) -> Result<Vec<crate::proto::metapb::Store>> {
            todo!()
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<crate::proto::pdpb::Timestamp> {
            todo!()
        }

        async fn get_timestamp_silent(self: Arc<Self>) -> Result<crate::proto::pdpb::Timestamp> {
            todo!()
        }

        async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<bool> {
            todo!()
        }

        async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
            unimplemented!()
        }
    }

    /// A failed PD lookup must not leave its `on_my_way_id` entry behind: every later lookup
    /// of that region would wait for a notification that never comes (tidb-rs
    /// `client-go-parity.md` §2, fixed with P0-1).
    #[tokio::test]
    async fn failed_lookup_by_id_does_not_block_later_ones() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        // PD does not know region 1 yet: the lookup fails.
        assert!(cache.get_region_by_id(1).await.is_err());

        retry_client.regions.lock().await.insert(
            1,
            RegionWithLeader {
                region: metapb::Region {
                    id: 1,
                    end_key: vec![100],
                    region_epoch: Some(RegionEpoch::default()),
                    ..Default::default()
                },
                leader: Some(metapb::Peer {
                    store_id: 1,
                    ..Default::default()
                }),
            },
        );
        let region =
            tokio::time::timeout(std::time::Duration::from_secs(5), cache.get_region_by_id(1))
                .await
                .expect("the second lookup waited for the failed one forever")?;
        assert_eq!(region.end_key(), vec![100].into());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    async fn cache_is_used() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());
        retry_client.regions.lock().await.insert(
            1,
            RegionWithLeader {
                region: metapb::Region {
                    id: 1,
                    start_key: vec![],
                    end_key: vec![100],
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 0,
                        version: 0,
                    }),
                    ..Default::default()
                },
                leader: Some(metapb::Peer {
                    store_id: 1,
                    ..Default::default()
                }),
            },
        );
        retry_client.regions.lock().await.insert(
            2,
            RegionWithLeader {
                region: metapb::Region {
                    id: 2,
                    start_key: vec![101],
                    end_key: vec![],
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 0,
                        version: 0,
                    }),
                    ..Default::default()
                },
                leader: Some(metapb::Peer {
                    store_id: 2,
                    ..Default::default()
                }),
            },
        );

        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // first query, read through
        assert_eq!(cache.get_region_by_id(1).await?.end_key(), vec![100].into());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);

        // should read from cache
        assert_eq!(cache.get_region_by_id(1).await?.end_key(), vec![100].into());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);

        // invalidate, should read through
        cache
            .invalidate_region_cache(cache.get_region_by_id(1).await?.ver_id())
            .await;
        assert_eq!(cache.get_region_by_id(1).await?.end_key(), vec![100].into());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 2);

        // update leader should work
        cache
            .update_leader(
                cache.get_region_by_id(2).await?.ver_id(),
                metapb::Peer {
                    store_id: 102,
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(
            cache.get_region_by_id(2).await?.leader.unwrap().store_id,
            102
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_add_disjoint_regions() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());
        let region1 = region(1, vec![], vec![10]);
        let region2 = region(2, vec![10], vec![20]);
        let region3 = region(3, vec![30], vec![]);
        cache.add_region(region1.clone()).await;
        cache.add_region(region2.clone()).await;
        cache.add_region(region3.clone()).await;

        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region1);
        expected_cache.insert(vec![10].into(), region2);
        expected_cache.insert(vec![30].into(), region3);

        assert(&cache, &expected_cache).await
    }

    #[tokio::test]
    async fn test_add_intersecting_regions() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        cache.add_region(region(1, vec![], vec![10])).await;
        cache.add_region(region(2, vec![10], vec![20])).await;
        cache.add_region(region(3, vec![30], vec![40])).await;
        cache.add_region(region(4, vec![50], vec![60])).await;
        cache.add_region(region(5, vec![20], vec![35])).await;

        let mut expected_cache: BTreeMap<Key, _> = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(1, vec![], vec![10]));
        expected_cache.insert(vec![10].into(), region(2, vec![10], vec![20]));
        expected_cache.insert(vec![20].into(), region(5, vec![20], vec![35]));
        expected_cache.insert(vec![50].into(), region(4, vec![50], vec![60]));
        assert(&cache, &expected_cache).await;

        cache.add_region(region(6, vec![15], vec![25])).await;
        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(1, vec![], vec![10]));
        expected_cache.insert(vec![15].into(), region(6, vec![15], vec![25]));
        expected_cache.insert(vec![50].into(), region(4, vec![50], vec![60]));
        assert(&cache, &expected_cache).await;

        cache.add_region(region(7, vec![20], vec![])).await;
        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(1, vec![], vec![10]));
        expected_cache.insert(vec![20].into(), region(7, vec![20], vec![]));
        assert(&cache, &expected_cache).await;

        cache.add_region(region(8, vec![], vec![15])).await;
        let mut expected_cache = BTreeMap::new();
        expected_cache.insert(vec![].into(), region(8, vec![], vec![15]));
        expected_cache.insert(vec![20].into(), region(7, vec![20], vec![]));
        assert(&cache, &expected_cache).await;
    }

    #[tokio::test]
    async fn test_get_region_by_key() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        let region1 = region(1, vec![], vec![10]);
        let region2 = region(2, vec![10], vec![20]);
        let region3 = region(3, vec![30], vec![40]);
        let region4 = region(4, vec![50], vec![]);
        cache.add_region(region1.clone()).await;
        cache.add_region(region2.clone()).await;
        cache.add_region(region3.clone()).await;
        cache.add_region(region4.clone()).await;

        assert_eq!(
            cache.get_region_by_key(&vec![].into()).await?,
            region1.clone()
        );
        assert_eq!(
            cache.get_region_by_key(&vec![5].into()).await?,
            region1.clone()
        );
        assert_eq!(
            cache.get_region_by_key(&vec![10].into()).await?,
            region2.clone()
        );
        assert!(cache.get_region_by_key(&vec![20].into()).await.is_err());
        assert!(cache.get_region_by_key(&vec![25].into()).await.is_err());
        assert_eq!(cache.get_region_by_key(&vec![60].into()).await?, region4);
        Ok(())
    }

    #[tokio::test]
    async fn test_get_region_by_end_key() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let r1 = region(1, vec![], vec![10]);
        let r2 = region(2, vec![10], vec![20]);
        let r3 = region(3, vec![20], vec![]);
        {
            let mut guard = retry_client.regions.lock().await;
            guard.insert(1, r1.clone());
            guard.insert(2, r2.clone());
            guard.insert(3, r3.clone());
        }
        let cache = RegionCache::new(retry_client.clone());

        // Cache miss on empty end_key walks forward from start until reaching the tail region.
        assert_eq!(cache.get_region_by_end_key(&Key::EMPTY).await?, r3);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 3);
        assert_eq!(retry_client.get_prev_region_count.load(SeqCst), 0);

        // Repeat lookup hits the cache with zero PD calls, including region boundaries.
        assert_eq!(cache.get_region_by_end_key(&Key::EMPTY).await?, r3);
        assert_eq!(cache.get_region_by_end_key(&vec![20].into()).await?, r2);
        assert_eq!(cache.get_region_by_end_key(&vec![15].into()).await?, r2);
        assert_eq!(cache.get_region_by_end_key(&vec![10].into()).await?, r1);
        assert_eq!(cache.get_region_by_end_key(&vec![5].into()).await?, r1);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 3);
        assert_eq!(retry_client.get_prev_region_count.load(SeqCst), 0);

        // Invalidate r1 so looking up [10] misses cache: get_region([10]) returns r2
        // whose start_key == [10], so get_prev_region([10]) is called to load r1.
        cache.invalidate_region_cache(r1.ver_id()).await;
        assert_eq!(cache.get_region_by_end_key(&vec![10].into()).await?, r1);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 4);
        assert_eq!(retry_client.get_prev_region_count.load(SeqCst), 1);

        // Invalidate r2 and look up interior key [15]: get_region([15]) returns r2
        // with start_key != [15], so get_prev_region is not called.
        cache.invalidate_region_cache(r2.ver_id()).await;
        assert_eq!(cache.get_region_by_end_key(&vec![15].into()).await?, r2);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 5);
        assert_eq!(retry_client.get_prev_region_count.load(SeqCst), 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_region_by_end_key_bounds_empty_walk() {
        #[derive(Default)]
        struct ChainRetryClient {
            get_region_calls: AtomicU64,
            tail_after: Option<u64>,
            stuck_after_first: bool,
        }

        #[async_trait]
        impl RetryClientTrait for ChainRetryClient {
            async fn get_region(
                self: Arc<Self>,
                key: Vec<u8>,
            ) -> Result<crate::region::RegionWithLeader> {
                let step = self.get_region_calls.fetch_add(1, SeqCst);
                if self.stuck_after_first {
                    let next_end = vec![1];
                    let start = if step == 0 { key } else { vec![] };
                    return Ok(region(step + 1, start, next_end));
                }
                if self.tail_after == Some(step) {
                    return Ok(region(step + 1, key, vec![]));
                }
                let next_end = (step + 1).to_be_bytes().to_vec();
                Ok(region(step + 1, key, next_end))
            }

            async fn get_prev_region(
                self: Arc<Self>,
                _key: Vec<u8>,
            ) -> Result<crate::region::RegionWithLeader> {
                unreachable!()
            }

            async fn get_region_by_id(
                self: Arc<Self>,
                _region_id: RegionId,
            ) -> Result<crate::region::RegionWithLeader> {
                unreachable!()
            }

            async fn get_store(
                self: Arc<Self>,
                _id: crate::region::StoreId,
            ) -> Result<metapb::Store> {
                unreachable!()
            }

            async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
                unreachable!()
            }

            async fn get_timestamp(self: Arc<Self>) -> Result<crate::proto::pdpb::Timestamp> {
                unreachable!()
            }

            async fn get_timestamp_silent(
                self: Arc<Self>,
            ) -> Result<crate::proto::pdpb::Timestamp> {
                unreachable!()
            }

            async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<bool> {
                unreachable!()
            }

            async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
                unreachable!()
            }
        }

        // Walking past 1024 monotonically advancing regions succeeds when reaching the empty tail.
        let advancing_client = Arc::new(ChainRetryClient {
            tail_after: Some(1100),
            ..Default::default()
        });
        let advancing_cache = RegionCache::new(advancing_client.clone());
        let tail = advancing_cache
            .get_region_by_end_key(&Key::EMPTY)
            .await
            .expect("monotonic walk past 1024 regions must reach tail");
        assert_eq!(tail.id(), 1101);
        assert!(tail.end_key().is_empty());
        assert_eq!(advancing_client.get_region_calls.load(SeqCst), 1101);

        // Non-advancing / stuck region end_key terminates cleanly with an error.
        let stuck_client = Arc::new(ChainRetryClient {
            stuck_after_first: true,
            ..Default::default()
        });
        let stuck_cache = RegionCache::new(stuck_client.clone());
        let err = stuck_cache
            .get_region_by_end_key(&Key::EMPTY)
            .await
            .expect_err("non-advancing region walk must error");
        assert!(
            matches!(err, Error::RegionForKeyNotFound { ref key } if key == &vec![1]),
            "unexpected error: {err:?}"
        );
        assert_eq!(stuck_client.get_region_calls.load(SeqCst), 2);
    }

    #[tokio::test]
    async fn test_get_store_labels_caches_store_metadata() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        {
            let mut stores = retry_client.stores.lock().await;
            stores.insert(
                41,
                metapb::Store {
                    id: 41,
                    address: "store-41".to_owned(),
                    labels: vec![metapb::StoreLabel {
                        key: "zone".to_owned(),
                        value: "us-east-1a".to_owned(),
                    }],
                    ..Default::default()
                },
            );
        }
        let cache = RegionCache::new(retry_client.clone());
        let labels = cache.get_store_labels(41).await?;
        assert_eq!(
            labels,
            vec![metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "us-east-1a".to_owned(),
            }]
        );
        assert_eq!(retry_client.get_store_count.load(SeqCst), 1);

        // Repeat lookup reads from RegionCache.store_cache with zero extra PD calls.
        let cached = cache.get_store_labels(41).await?;
        assert_eq!(cached, labels);
        assert_eq!(retry_client.get_store_count.load(SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_get_cached_region_by_ver_id() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        let r1 = region(470, vec![], vec![10]);
        let r2 = region(471, vec![10], vec![20]);
        let ver1 = r1.ver_id();

        // Missing from cache: returns None without touching PD.
        assert!(cache.get_cached_region_by_ver_id(&ver1).await.is_none());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        cache.add_region(r1.clone()).await;
        cache.add_region(r2.clone()).await;

        // Exact ver_id hit: returns the cached region without touching PD.
        assert_eq!(cache.get_cached_region_by_ver_id(&ver1).await, Some(r1));
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // Stale epoch miss: returns None without touching PD.
        let mut stale = ver1.clone();
        stale.ver += 1;
        assert!(cache.get_cached_region_by_ver_id(&stale).await.is_none());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // Invalidated region miss: returns None without touching PD.
        cache.invalidate_region_cache(ver1.clone()).await;
        assert!(cache.get_cached_region_by_ver_id(&ver1).await.is_none());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // Region evicted by a merged overlapping region: returns None without touching PD.
        let merged = RegionWithLeader {
            region: metapb::Region {
                id: 471,
                start_key: vec![],
                end_key: vec![20],
                region_epoch: Some(RegionEpoch {
                    conf_ver: 0,
                    version: 1,
                }),
                ..Default::default()
            },
            leader: None,
        };
        cache.add_region(region(470, vec![], vec![10])).await;
        cache.add_region(merged.clone()).await;
        assert!(cache.get_cached_region_by_ver_id(&ver1).await.is_none());
        assert_eq!(
            cache.get_cached_region_by_ver_id(&merged.ver_id()).await,
            Some(merged)
        );
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
    }

    // a helper function to assert the cache is in expected state
    async fn assert(
        cache: &RegionCache<MockRetryClient>,
        expected_cache: &BTreeMap<Key, RegionWithLeader>,
    ) {
        let guard = cache.core.region_cache.read().await;
        let mut actual_keys = guard
            .ver_id_to_region
            .values()
            .map(|entry| &entry.region)
            .collect::<Vec<_>>();
        let mut expected_keys = expected_cache.values().collect::<Vec<_>>();
        actual_keys.sort_by_cached_key(|r| r.id());
        expected_keys.sort_by_cached_key(|r| r.id());

        assert_eq!(actual_keys, expected_keys);
        assert_eq!(
            guard.key_to_ver_id.keys().collect::<HashSet<_>>(),
            expected_cache.keys().collect::<HashSet<_>>()
        )
    }

    fn region(id: RegionId, start_key: Vec<u8>, end_key: Vec<u8>) -> RegionWithLeader {
        let mut region = RegionWithLeader::default();
        region.region.id = id;
        region.region.start_key = start_key;
        region.region.end_key = end_key;
        region.region.region_epoch = Some(RegionEpoch {
            conf_ver: 0,
            version: 0,
        });
        // We don't care about other fields here

        region
    }

    #[test]
    fn test_is_valid_tikv_store() {
        let mut store = metapb::Store::default();
        assert!(is_valid_tikv_store(&store));

        store.state = metapb::StoreState::Tombstone.into();
        assert!(!is_valid_tikv_store(&store));

        store.state = metapb::StoreState::Up.into();
        assert!(is_valid_tikv_store(&store));

        store.labels.push(metapb::StoreLabel {
            key: "some_key".to_owned(),
            value: "some_value".to_owned(),
        });
        assert!(is_valid_tikv_store(&store));

        store.labels.push(metapb::StoreLabel {
            key: "engine".to_owned(),
            value: "tiflash".to_owned(),
        });
        assert!(!is_valid_tikv_store(&store));

        store.labels[1].value = "tiflash_compute".to_string();
        assert!(!is_valid_tikv_store(&store));

        store.labels[1].value = "other".to_string();
        assert!(is_valid_tikv_store(&store));
    }

    #[cfg(feature = "client-go-metrics")]
    #[tokio::test]
    async fn test_get_region_by_end_key_records_cache_miss_metrics() -> Result<()> {
        crate::metrics::register();
        let before_ok = {
            prometheus::gather()
                .into_iter()
                .find(|f| f.get_name() == "tidb_tikvclient_region_cache_operations_total")
                .and_then(|f| {
                    f.get_metric()
                        .iter()
                        .find(|m| {
                            m.get_label().iter().any(|l| {
                                l.get_name() == "type" && l.get_value() == "get_region_when_miss"
                            }) && m
                                .get_label()
                                .iter()
                                .any(|l| l.get_name() == "result" && l.get_value() == "ok")
                        })
                        .map(|m| m.get_counter().get_value() as u64)
                })
                .unwrap_or(0)
        };

        let retry_client = Arc::new(MockRetryClient::default());
        {
            let mut guard = retry_client.regions.lock().await;
            guard.insert(1, region(1, vec![], vec![10]));
            guard.insert(2, region(2, vec![10], vec![]));
        }
        let cache = RegionCache::new(retry_client);
        assert_eq!(cache.get_region_by_end_key(&vec![10].into()).await?.id(), 1);

        let after_ok = prometheus::gather()
            .into_iter()
            .find(|f| f.get_name() == "tidb_tikvclient_region_cache_operations_total")
            .unwrap()
            .get_metric()
            .iter()
            .find(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "type" && l.get_value() == "get_region_when_miss")
                    && m.get_label()
                        .iter()
                        .any(|l| l.get_name() == "result" && l.get_value() == "ok")
            })
            .unwrap()
            .get_counter()
            .get_value() as u64;
        // Miss triggered both get_region([10]) and get_prev_region([10]).
        assert!(
            after_ok >= before_ok + 2,
            "before={before_ok}, after={after_ok}"
        );
        Ok(())
    }

    fn peer_with_role(
        id: u64,
        store_id: StoreId,
        role: metapb::PeerRole,
        is_witness: bool,
    ) -> metapb::Peer {
        metapb::Peer {
            id,
            store_id,
            role: role.into(),
            is_witness,
        }
    }

    fn meta_region(
        id: RegionId,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        conf_ver: u64,
        version: u64,
        peers: Vec<metapb::Peer>,
    ) -> metapb::Region {
        metapb::Region {
            id,
            start_key,
            end_key,
            region_epoch: Some(RegionEpoch { conf_ver, version }),
            peers,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_on_region_epoch_not_match_split_updates_cache_and_leader_hint() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        let old_leader = peer_with_role(11, 41, metapb::PeerRole::Voter, false);
        let old_meta = meta_region(
            1,
            vec![],
            vec![100],
            1,
            1,
            vec![
                old_leader.clone(),
                peer_with_role(12, 42, metapb::PeerRole::Voter, false),
            ],
        );
        let old_region = RegionWithLeader::new(old_meta, Some(old_leader));
        let old_ver = old_region.ver_id();
        cache.add_region(old_region).await;

        let child_left = meta_region(
            1,
            vec![],
            vec![50],
            1,
            2,
            vec![
                peer_with_role(101, 41, metapb::PeerRole::Voter, false),
                peer_with_role(102, 42, metapb::PeerRole::Voter, false),
                peer_with_role(103, 43, metapb::PeerRole::Voter, false),
            ],
        );
        let child_right = meta_region(
            2,
            vec![50],
            vec![100],
            1,
            2,
            vec![
                peer_with_role(201, 42, metapb::PeerRole::Voter, true),
                peer_with_role(202, 44, metapb::PeerRole::Learner, false),
                peer_with_role(203, 43, metapb::PeerRole::Voter, false),
                peer_with_role(204, 41, metapb::PeerRole::Voter, false),
            ],
        );

        let outcome = cache
            .on_region_epoch_not_match(old_ver.clone(), Some(42), vec![child_left, child_right])
            .await;
        assert_eq!(outcome, EpochNotMatchOutcome::Updated);
        assert!(cache.get_cached_region_by_ver_id(&old_ver).await.is_none());

        let left = cache.get_region_by_key(&vec![10].into()).await?;
        assert_eq!(left.id(), 1);
        assert_eq!(left.ver_id().ver, 2);
        assert_eq!(left.leader.as_ref().map(|p| p.store_id), Some(42));

        // Store 42 is a witness on child_right, so fallback picks first electable voter (store 43).
        let right = cache.get_region_by_key(&vec![60].into()).await?;
        assert_eq!(right.id(), 2);
        assert_eq!(right.ver_id().ver, 2);
        assert_eq!(right.leader.as_ref().map(|p| p.store_id), Some(43));

        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_on_region_epoch_not_match_merge_evicts_both_including_tail() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        let p1 = peer_with_role(11, 41, metapb::PeerRole::Voter, false);
        let p2 = peer_with_role(21, 42, metapb::PeerRole::Voter, false);
        let p3 = peer_with_role(31, 43, metapb::PeerRole::Voter, false);
        let r1 = RegionWithLeader::new(
            meta_region(1, vec![], vec![10], 1, 1, vec![p1.clone()]),
            Some(p1),
        );
        let r2 = RegionWithLeader::new(
            meta_region(2, vec![10], vec![20], 1, 1, vec![p2.clone()]),
            Some(p2),
        );
        let r3 = RegionWithLeader::new(
            meta_region(3, vec![20], vec![], 1, 1, vec![p3.clone()]),
            Some(p3),
        );
        let r1_ver = r1.ver_id();
        let r2_ver = r2.ver_id();
        let r3_ver = r3.ver_id();
        cache.add_region(r1).await;
        cache.add_region(r2).await;
        cache.add_region(r3).await;

        // First merge: R1 + R2 -> R1([0, 20), ver=2); R3 remains untouched.
        let merged_12 = meta_region(
            1,
            vec![],
            vec![20],
            1,
            2,
            vec![
                peer_with_role(101, 41, metapb::PeerRole::Voter, false),
                peer_with_role(102, 42, metapb::PeerRole::Voter, false),
            ],
        );
        let outcome = cache
            .on_region_epoch_not_match(r1_ver.clone(), Some(42), vec![merged_12])
            .await;
        assert_eq!(outcome, EpochNotMatchOutcome::Updated);
        assert!(cache.get_cached_region_by_ver_id(&r1_ver).await.is_none());
        assert!(cache.get_cached_region_by_ver_id(&r2_ver).await.is_none());
        assert!(cache.get_cached_region_by_ver_id(&r3_ver).await.is_some());

        let m12_ver = {
            let left = cache.get_region_by_key(&vec![5].into()).await?;
            let right = cache.get_region_by_key(&vec![15].into()).await?;
            assert_eq!(left.id(), 1);
            assert_eq!(left, right);
            assert_eq!(left.leader.as_ref().map(|p| p.store_id), Some(42));
            left.ver_id()
        };

        // Second merge into unbounded tail: R1(v2) + R3(v1) -> R3([0, []), ver=3).
        let merged_all = meta_region(
            3,
            vec![],
            vec![],
            1,
            3,
            vec![peer_with_role(301, 43, metapb::PeerRole::Voter, false)],
        );
        let outcome = cache
            .on_region_epoch_not_match(m12_ver.clone(), Some(42), vec![merged_all])
            .await;
        assert_eq!(outcome, EpochNotMatchOutcome::Updated);
        assert!(cache.get_cached_region_by_ver_id(&m12_ver).await.is_none());
        assert!(cache.get_cached_region_by_ver_id(&r3_ver).await.is_none());
        {
            let guard = cache.core.region_cache.read().await;
            assert_eq!(guard.ver_id_to_region.len(), 1);
            assert_eq!(guard.key_to_ver_id.len(), 1);
            assert_eq!(guard.id_to_ver_id.len(), 1);
        }

        let low = cache.get_region_by_key(&vec![5].into()).await?;
        let high = cache.get_region_by_key(&vec![25].into()).await?;
        assert_eq!(low.id(), 3);
        assert_eq!(low.ver_id().ver, 3);
        assert_eq!(low, high);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_on_region_epoch_not_match_tikv_behind_preserves_cache() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        let leader = peer_with_role(11, 41, metapb::PeerRole::Voter, false);
        let cached = RegionWithLeader::new(
            meta_region(1, vec![], vec![100], 10, 10, vec![leader.clone()]),
            Some(leader.clone()),
        );
        let cached_ver = cached.ver_id();
        cache.add_region(cached.clone()).await;

        let stale_ver = meta_region(1, vec![], vec![100], 10, 9, vec![leader.clone()]);
        assert_eq!(
            cache
                .on_region_epoch_not_match(cached_ver.clone(), Some(41), vec![stale_ver])
                .await,
            EpochNotMatchOutcome::TikvBehind
        );

        let stale_conf = meta_region(1, vec![], vec![100], 9, 10, vec![leader]);
        assert_eq!(
            cache
                .on_region_epoch_not_match(cached_ver.clone(), Some(41), vec![stale_conf])
                .await,
            EpochNotMatchOutcome::TikvBehind
        );

        let missing_epoch = metapb::Region {
            id: 1,
            start_key: vec![],
            end_key: vec![100],
            region_epoch: None,
            peers: vec![peer_with_role(11, 41, metapb::PeerRole::Voter, false)],
            ..Default::default()
        };
        assert_eq!(
            cache
                .on_region_epoch_not_match(cached_ver.clone(), Some(41), vec![missing_epoch])
                .await,
            EpochNotMatchOutcome::TikvBehind
        );

        assert_eq!(
            cache.get_cached_region_by_ver_id(&cached_ver).await,
            Some(cached)
        );
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_on_region_epoch_not_match_does_not_regress_concurrent_newer_epoch() -> Result<()>
    {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client.clone());

        let leader = peer_with_role(11, 41, metapb::PeerRole::Voter, false);
        let old_ver = meta_region(1, vec![], vec![100], 1, 1, vec![leader.clone()]);
        let old_ver_id = RegionWithLeader::new(old_ver, Some(leader.clone())).ver_id();

        // Concurrent updater already installed v5 split regions into the cache.
        let r1_v5 = RegionWithLeader::new(
            meta_region(1, vec![], vec![50], 1, 5, vec![leader.clone()]),
            Some(leader.clone()),
        );
        let r2_v5 = RegionWithLeader::new(
            meta_region(2, vec![50], vec![100], 1, 5, vec![leader.clone()]),
            Some(leader.clone()),
        );
        cache.add_region(r1_v5.clone()).await;
        cache.add_region(r2_v5.clone()).await;

        let delayed_left = meta_region(1, vec![], vec![50], 1, 2, vec![leader.clone()]);
        let delayed_right = meta_region(2, vec![50], vec![100], 1, 2, vec![leader.clone()]);
        let outcome = cache
            .on_region_epoch_not_match(
                old_ver_id.clone(),
                Some(41),
                vec![delayed_left, delayed_right],
            )
            .await;
        assert_eq!(outcome, EpochNotMatchOutcome::Updated);

        assert_eq!(cache.get_region_by_key(&vec![10].into()).await?, r1_v5);
        assert_eq!(cache.get_region_by_key(&vec![60].into()).await?, r2_v5);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // Concurrent updater already installed a merged v6 region covering [0, 100).
        let merged_v6 = RegionWithLeader::new(
            meta_region(9, vec![], vec![100], 1, 6, vec![leader.clone()]),
            Some(leader.clone()),
        );
        cache.add_region(merged_v6.clone()).await;
        let outcome = cache
            .on_region_epoch_not_match(
                old_ver_id,
                Some(41),
                vec![
                    meta_region(1, vec![], vec![50], 1, 2, vec![leader.clone()]),
                    meta_region(2, vec![50], vec![100], 1, 2, vec![leader]),
                ],
            )
            .await;
        assert_eq!(outcome, EpochNotMatchOutcome::Updated);
        assert_eq!(cache.get_region_by_key(&vec![10].into()).await?, merged_v6);
        assert_eq!(cache.get_region_by_key(&vec![60].into()).await?, merged_v6);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_on_region_epoch_not_match_empty_or_invalid_invalidates_cache() {
        let cases = [
            // Empty current_regions
            vec![],
            // Empty peers
            vec![meta_region(2, vec![], vec![100], 1, 2, vec![])],
            // Only witness and learner peers (no electable voter)
            vec![meta_region(
                2,
                vec![],
                vec![100],
                1,
                2,
                vec![
                    peer_with_role(21, 41, metapb::PeerRole::Voter, true),
                    peer_with_role(22, 42, metapb::PeerRole::Learner, false),
                ],
            )],
            // Invalid range (start_key >= end_key)
            vec![meta_region(
                2,
                vec![50],
                vec![50],
                1,
                2,
                vec![peer_with_role(21, 41, metapb::PeerRole::Voter, false)],
            )],
            // Missing region_epoch for another region id
            vec![metapb::Region {
                id: 2,
                start_key: vec![],
                end_key: vec![100],
                region_epoch: None,
                peers: vec![peer_with_role(21, 41, metapb::PeerRole::Voter, false)],
                ..Default::default()
            }],
            // Unchanged epoch for the same ver_id (non-advancing)
            vec![meta_region(
                1,
                vec![],
                vec![100],
                1,
                1,
                vec![peer_with_role(11, 41, metapb::PeerRole::Voter, false)],
            )],
        ];

        for current_regions in cases {
            let retry_client = Arc::new(MockRetryClient::default());
            let cache = RegionCache::new(retry_client);
            let leader = peer_with_role(11, 41, metapb::PeerRole::Voter, false);
            let cached = RegionWithLeader::new(
                meta_region(1, vec![], vec![100], 1, 1, vec![leader.clone()]),
                Some(leader),
            );
            let ver_id = cached.ver_id();
            cache.add_region(cached).await;

            let outcome = cache
                .on_region_epoch_not_match(ver_id.clone(), Some(41), current_regions)
                .await;
            assert_eq!(outcome, EpochNotMatchOutcome::Invalidated);
            assert!(cache.get_cached_region_by_ver_id(&ver_id).await.is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_region_cache_ttl_jitter_sliding_and_miss_reloads_all_lookup_paths() -> Result<()>
    {
        let default_cfg = super::RegionCacheConfig::default();
        assert_eq!(default_cfg.ttl, std::time::Duration::from_secs(600));
        assert_eq!(default_cfg.jitter, std::time::Duration::from_secs(60));
        assert_eq!(default_cfg.gc_interval, std::time::Duration::from_secs(1));
        assert_eq!(default_cfg.gc_limit, 50);

        // 1. Default config assigns TTL in [600s, 660s) with random jitter spread.
        let retry_client = Arc::new(MockRetryClient::default());
        let default_cache = RegionCache::with_config(
            retry_client.clone(),
            super::RegionCacheConfig {
                gc_interval: std::time::Duration::ZERO,
                ..Default::default()
            },
        );
        let mut observed_ttls = Vec::new();
        for i in 0..32u64 {
            let start = vec![(i * 2) as u8];
            let end = vec![(i * 2 + 1) as u8];
            default_cache.add_region(region(i + 1, start, end)).await;
        }
        {
            let guard = default_cache.core.region_cache.read().await;
            for entry in guard.ver_id_to_region.values() {
                let ttl = entry.ttl_ms.load(std::sync::atomic::Ordering::Acquire);
                assert!(
                    (600_000..660_000).contains(&ttl),
                    "ttl {ttl} outside [600_000, 660_000)"
                );
                observed_ttls.push(ttl);
            }
        }
        let distinct_ttls: HashSet<i64> = observed_ttls.into_iter().collect();
        assert!(
            distinct_ttls.len() > 1,
            "expected random jitter to produce varying TTLs"
        );

        // 2. Verify sliding TTL skip inside jitter window, CAS refresh after jitter window,
        // and expiry miss + clean PD reload across all 4 lookup methods.
        let r1 = region(1, vec![], vec![10]);
        let r2 = region(2, vec![10], vec![20]);
        let r3 = region(3, vec![20], vec![]);
        {
            let mut regions = retry_client.regions.lock().await;
            regions.insert(1, r1.clone());
            regions.insert(2, r2.clone());
            regions.insert(3, r3.clone());
        }
        let cache = RegionCache::with_config(
            retry_client.clone(),
            super::RegionCacheConfig {
                ttl: std::time::Duration::from_secs(600),
                jitter: std::time::Duration::from_secs(60),
                // Disable background GC in this test so expiry on lookup itself is isolated.
                gc_interval: std::time::Duration::ZERO,
                gc_limit: 50,
            },
        );

        cache.add_region(r1.clone()).await;
        cache.add_region(r2.clone()).await;
        cache.add_region(r3.clone()).await;
        let initial_r1_ttl = {
            let guard = cache.core.region_cache.read().await;
            guard
                .ver_id_to_region
                .get(&r1.ver_id())
                .unwrap()
                .ttl_ms
                .load(std::sync::atomic::Ordering::Acquire)
        };
        assert!((600_000..660_000).contains(&initial_r1_ttl));

        // Hit within jitter headroom (`ttl > now + base`): TTL is NOT overwritten if headroom > 0.
        if initial_r1_ttl > 600_000 {
            assert_eq!(cache.get_region_by_key(&vec![5].into()).await?, r1);
            let after_early_hit = {
                let guard = cache.core.region_cache.read().await;
                guard
                    .ver_id_to_region
                    .get(&r1.ver_id())
                    .unwrap()
                    .ttl_ms
                    .load(std::sync::atomic::Ordering::Acquire)
            };
            assert_eq!(after_early_hit, initial_r1_ttl);
        }

        // Advance past jitter window (500s < 600s, so still live, but 500 + 600 > initial_r1_ttl).
        // Lookup slides r1's TTL forward past [1100s, 1160s), while r2 and r3 remain unaccessed.
        tokio::time::advance(std::time::Duration::from_secs(500)).await;
        assert_eq!(cache.get_region_by_key(&vec![5].into()).await?, r1);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        let slid_r1_ttl = {
            let guard = cache.core.region_cache.read().await;
            guard
                .ver_id_to_region
                .get(&r1.ver_id())
                .unwrap()
                .ttl_ms
                .load(std::sync::atomic::Ordering::Acquire)
        };
        assert!(
            (1_100_000..1_160_000).contains(&slid_r1_ttl),
            "slid ttl {slid_r1_ttl} must be in [1_100_000, 1_160_000)"
        );

        // Advance another 200s (t = 700s): r1 is STILL valid (sliding TTL!), while r2 & r3 expired.
        tokio::time::advance(std::time::Duration::from_secs(200)).await;
        assert_eq!(cache.get_region_by_key(&vec![5].into()).await?, r1);
        assert_eq!(
            cache.get_cached_region_by_ver_id(&r1.ver_id()).await,
            Some(r1.clone())
        );
        assert!(cache
            .get_cached_region_by_ver_id(&r2.ver_id())
            .await
            .is_none());
        assert!(cache
            .get_cached_region_by_ver_id(&r3.ver_id())
            .await
            .is_none());
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // Expired entries miss cache and reload cleanly via get_region_by_key, get_region_by_id,
        // and get_region_by_end_key (including empty tail end key).
        assert_eq!(cache.get_region_by_key(&vec![15].into()).await?, r2);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);
        assert_eq!(cache.get_region_by_key(&vec![15].into()).await?, r2);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);

        // Now r3 is still expired; get_region_by_id(3) must reload from PD and refresh TTL.
        assert_eq!(cache.get_region_by_id(3).await?, r3);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 2);
        assert_eq!(cache.get_region_by_id(3).await?, r3);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 2);

        // Advance another 800s (t = 1500s): r2 and r3 expire again (sliding r1 expired too now);
        // get_region_by_end_key(&Key::EMPTY) must not trust expired tail cursor and reloads tail.
        tokio::time::advance(std::time::Duration::from_secs(800)).await;
        assert!(cache
            .get_cached_region_by_ver_id(&r1.ver_id())
            .await
            .is_none());
        assert_eq!(cache.get_region_by_end_key(&Key::EMPTY).await?, r3);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 5);

        // Make [20] boundary lookup hit expired r1/r2 by expiry time: test get_region_by_end_key
        // for a non-empty expired boundary key.
        tokio::time::advance(std::time::Duration::from_secs(800)).await;
        assert_eq!(cache.get_region_by_end_key(&vec![10].into()).await?, r1);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 6);
        assert_eq!(retry_client.get_prev_region_count.load(SeqCst), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_region_cache_bg_gc_evicts_expired_with_rotating_cursor_at_50_per_tick() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::with_config(
            retry_client,
            super::RegionCacheConfig {
                ttl: std::time::Duration::from_secs(10),
                jitter: std::time::Duration::ZERO,
                gc_interval: std::time::Duration::from_secs(1),
                gc_limit: 50,
            },
        );
        // Let the background GC loop start and arm its first 1s timer at t = 0.
        tokio::task::yield_now().await;

        let mut regions = Vec::with_capacity(120);
        for i in 0..120u64 {
            let start = i.to_be_bytes().to_vec();
            let end = (i + 1).to_be_bytes().to_vec();
            let reg = region(i + 1, start, end);
            cache.add_region(reg.clone()).await;
            regions.push(reg);
        }
        assert_eq!(
            cache.core.region_cache.read().await.ver_id_to_region.len(),
            120
        );

        // Before TTL expires (t = 5s): background GC ticks scan 50/sec without evicting anything.
        for _ in 0..5 {
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(
            cache.core.region_cache.read().await.ver_id_to_region.len(),
            120
        );

        // Keep region #25 (idx 24) and region #115 (idx 114) warm at t = 6s so they outlive 10s.
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        let keep_25 = regions[24].clone();
        let keep_115 = regions[114].clone();
        assert_eq!(
            cache.get_region_by_key(&keep_25.start_key()).await.unwrap(),
            keep_25
        );
        assert_eq!(
            cache
                .get_region_by_key(&keep_115.start_key())
                .await
                .unwrap(),
            keep_115
        );

        // Advance to t = 10s (`now_ms == ttl_ms` is not yet expired because check is `now > ttl`).
        for _ in 0..4 {
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(
            cache.core.region_cache.read().await.ver_id_to_region.len(),
            120
        );

        // One 1s tick past expiry (t = 11s) evicts at most 50 regions (`>= 70` remain, `< 120`).
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        let len_after_one_expired_tick =
            cache.core.region_cache.read().await.ver_id_to_region.len();
        assert!(
            (70..120).contains(&len_after_one_expired_tick),
            "expected <= 50 evictions in one 1s tick, remaining={len_after_one_expired_tick}"
        );

        // Three more 1s ticks complete the 120-region cursor rotation (4 * 50 = 200 > 120), leaving
        // only the 2 kept regions.
        for _ in 0..3 {
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }

        let guard = cache.core.region_cache.read().await;
        assert_eq!(guard.ver_id_to_region.len(), 2);
        assert_eq!(guard.key_to_ver_id.len(), 2);
        assert_eq!(guard.id_to_ver_id.len(), 2);
        assert!(guard.ver_id_to_region.contains_key(&keep_25.ver_id()));
        assert!(guard.ver_id_to_region.contains_key(&keep_115.ver_id()));
    }

    #[tokio::test(start_paused = true)]
    async fn test_region_cache_gc_round_bounds_per_round_and_rechecks_concurrent_refresh() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::with_config(
            retry_client,
            super::RegionCacheConfig {
                ttl: std::time::Duration::from_secs(10),
                jitter: std::time::Duration::ZERO,
                // Drive rounds deterministically in this unit test.
                gc_interval: std::time::Duration::ZERO,
                gc_limit: 50,
            },
        );

        let mut regions = Vec::with_capacity(120);
        for i in 0..120u64 {
            let start = i.to_be_bytes().to_vec();
            let end = (i + 1).to_be_bytes().to_vec();
            let reg = region(i + 1, start, end);
            cache.add_region(reg.clone()).await;
            regions.push(reg);
        }

        // Advance past TTL, then immediately refresh region 0 BEFORE gc_round runs.
        tokio::time::advance(std::time::Duration::from_secs(11)).await;
        cache.add_region(regions[0].clone()).await;

        let mut cursor = Key::EMPTY;
        // Round 1 scans [0..50): idx 0 is fresh (not evicted), idx 1..50 are evicted -> 49.
        let evicted_1 = cache.run_gc_round_for_test(&mut cursor, 50).await;
        assert_eq!(evicted_1, 49);
        assert_eq!(cursor, regions[50].start_key());
        assert_eq!(
            cache.core.region_cache.read().await.ver_id_to_region.len(),
            71
        );

        // Refresh idx 70 before round 2 scans it, and remove idx 50 (the cursor key!) to ensure
        // cursor advance cleanly tolerates missing keys.
        cache.invalidate_region_cache(regions[50].ver_id()).await;
        cache.add_region(regions[70].clone()).await;

        // Round 2 starts at regions[50].start_key() (now absent), scans 51..100 (50 items),
        // evicts 49 (idx 70 preserved), advances cursor to idx 101.
        let evicted_2 = cache.run_gc_round_for_test(&mut cursor, 50).await;
        assert_eq!(evicted_2, 49);
        assert_eq!(cursor, regions[101].start_key());

        // Round 3 scans remaining idx 101..120 (19 items), evicts 19, wraps cursor to EMPTY.
        let evicted_3 = cache.run_gc_round_for_test(&mut cursor, 50).await;
        assert_eq!(evicted_3, 19);
        assert_eq!(cursor, Key::EMPTY);

        let guard = cache.core.region_cache.read().await;
        assert_eq!(guard.ver_id_to_region.len(), 2);
        assert_eq!(guard.key_to_ver_id.len(), 2);
        assert_eq!(guard.id_to_ver_id.len(), 2);
        assert!(guard.ver_id_to_region.contains_key(&regions[0].ver_id()));
        assert!(guard.ver_id_to_region.contains_key(&regions[70].ver_id()));
    }

    #[test]
    fn test_region_cache_sync_construction_outside_tokio_runtime_does_not_panic() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_client);
        drop(cache);
    }

    #[tokio::test(start_paused = true)]
    async fn test_region_cache_drop_and_set_runtime_stop_background_gc_without_leaks() {
        let retry_client = Arc::new(MockRetryClient::default());
        let cfg = super::RegionCacheConfig {
            ttl: std::time::Duration::from_millis(50),
            jitter: std::time::Duration::ZERO,
            gc_interval: std::time::Duration::from_millis(20),
            gc_limit: 50,
        };
        let cache = RegionCache::with_config(retry_client, cfg);
        let weak_core = Arc::downgrade(&cache.core);

        // Move GC loop onto current runtime handle cleanly (cancels prior generation),
        // confirm GC evicts expired entry, then drop `cache` and confirm zero strong refs remain.
        cache.set_runtime(tokio::runtime::Handle::current());
        tokio::task::yield_now().await;
        cache.add_region(region(1, vec![], vec![10])).await;
        for _ in 0..4 {
            tokio::time::advance(std::time::Duration::from_millis(25)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(
            cache.core.region_cache.read().await.ver_id_to_region.len(),
            0
        );

        drop(cache);
        tokio::task::yield_now().await;
        assert!(
            weak_core.upgrade().is_none(),
            "background GC task must not hold strong refs or outlive RegionCache"
        );
    }
}
