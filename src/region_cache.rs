// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use arc_swap::ArcSwap;
use arc_swap::ArcSwapOption;
use futures::future::BoxFuture;
use futures::FutureExt;
use log::debug;
use log::error;
use log::info;
use log::warn;
use rand::Rng;
use tokio::sync::watch;
use tokio::sync::Notify;
use tokio::sync::RwLock;
use tokio::time::Instant;

use crate::backoff::Backoff;
use crate::common::Error;
use crate::internal_err;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::metrics::RegionCacheOp;
use crate::pd::is_store_not_found_error;
use crate::pd::is_unimplemented_error;
use crate::pd::Cluster;
use crate::pd::RetryClient;
use crate::pd::RetryClientTrait;
use crate::proto::metapb::Store;
use crate::proto::metapb::{self};
use crate::proto::pdpb;
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::store::liveness::LivenessChecker;
use crate::store::Liveness;
use crate::Key;
use crate::Result;

const MAX_RETRY_WAITING_CONCURRENT_REQUEST: usize = 4;

/// Default batch size for `ScanRegions` / `BatchScanRegions` (`client-go`
/// `defaultRegionsPerBatch = 128`, `internal/locate/region_cache.go:81`).
// go: client-go locate.defaultRegionsPerBatch L1
pub(crate) const DEFAULT_REGIONS_PER_BATCH: i32 = 128;
const MAX_RANGES_PER_BATCH: usize = 16 * DEFAULT_REGIONS_PER_BATCH as usize;
const NEED_EXPIRE_AFTER_TTL: u32 = 1 << 0;

/// Options controlling batch region loading (`BatchLoadRegionsWithKeyRanges` / `batchScanRegions`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BatchLoadOptions {
    // go: client-go locate.WithNeedRegionHasLeaderPeer L2
    /// Whether regions without an active leader must be filtered out (`WithNeedRegionHasLeaderPeer`).
    pub(crate) need_leader: bool,
    // go: pd/client opt.WithBuckets L3
    // go: client-go locate.WithNeedBuckets L3
    /// Whether to ask PD to attach region bucket metadata (`WithNeedBuckets`).
    pub(crate) need_buckets: bool,
    /// Whether PD must reject responses that cannot cover every requested range (`ContainAllKeyRange`).
    pub(crate) contain_all_key_range: bool,
}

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
/// Default background store metadata refresh interval (`client-go` `refreshStoreListInterval = 10s`,
/// `internal/locate/region_cache.go:2803`).
// go: client-go locate.refreshStoreListInterval L1
pub(crate) const DEFAULT_STORE_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Default `BoPDRPC` sleep budget for foreground `RegionCache` PD metadata lookups
/// (`client-go` `locateRegionMaxBackoff = 20_000 ms`, `internal/locate/region_cache.go` /
/// `store_cache.go:472`).
// go: client-go locate.RegionCache.loadRegion L2
pub(crate) const DEFAULT_PD_RPC_BACKOFF_MS: u64 = 20_000;

/// Configuration for [`RegionCache`] idle TTL, jitter, background eviction, and store refresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RegionCacheConfig {
    pub(crate) ttl: Duration,
    pub(crate) jitter: Duration,
    pub(crate) gc_interval: Duration,
    pub(crate) gc_limit: usize,
    pub(crate) store_refresh_interval: Duration,
}

impl Default for RegionCacheConfig {
    fn default() -> Self {
        Self {
            ttl: DEFAULT_REGION_CACHE_TTL,
            jitter: DEFAULT_REGION_CACHE_JITTER,
            gc_interval: DEFAULT_GC_INTERVAL,
            gc_limit: DEFAULT_GC_REGION_NUM_PER_ROUND,
            store_refresh_interval: DEFAULT_STORE_REFRESH_INTERVAL,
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

// go: client-go locate.Region.getPeerOnStore L2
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

#[derive(Default)]
struct StoreTrack {
    epoch: AtomicU32,
    // go: client-go locate.Store.getResolveState L3
    tombstone: AtomicBool,
}

impl StoreTrack {
    // go: client-go locate.Store.changeResolveStateTo L3
    // go: client-go locate.Store.setResolveState L3
    fn set_tombstone(&self) -> bool {
        let was_tombstone = self.tombstone.swap(true, Ordering::AcqRel);
        if !was_tombstone {
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
        !was_tombstone
    }

    fn clear_tombstone_and_bump(&self, bump_epoch: bool) -> bool {
        let was_tombstone = self.tombstone.swap(false, Ordering::AcqRel);
        if bump_epoch || was_tombstone {
            self.epoch.fetch_add(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }
}

type StoreTracksMap = Mutex<HashMap<StoreId, Arc<StoreTrack>>>;

// go: client-go locate.storeCacheImpl.getOrInsertDefault L3
fn get_or_insert_store_track(store_tracks: &StoreTracksMap, store_id: StoreId) -> Arc<StoreTrack> {
    let mut guard = store_tracks.lock().unwrap_or_else(|e| e.into_inner());
    guard.entry(store_id).or_default().clone()
}

struct CachedRegion {
    region: RegionWithLeader,
    /// Monotonic expiry timestamp in milliseconds relative to `RegionCacheCore::start`.
    ttl_ms: AtomicI64,
    /// Synchronization flags matching `client-go` `Region.syncFlags` (`needExpireAfterTTL`).
    sync_flags: AtomicU32,
    /// Set to `true` when this entry is removed or superseded in `RegionCacheMap`, so any
    /// in-flight lock-free read snapshot observer immediately falls back to the authoritative map.
    invalidated: AtomicBool,
    /// Snapshots of `(store_id, track, store_epoch)` captured when inserted into cache.
    store_tracks: Vec<(StoreId, Arc<StoreTrack>, u32)>,
}

impl CachedRegion {
    fn new(region: RegionWithLeader, ttl_ms: i64, store_tracks_map: &StoreTracksMap) -> Self {
        let mut store_ids = Vec::with_capacity(region.region.peers.len() + 1);
        for peer in &region.region.peers {
            if peer.store_id != 0 && !store_ids.contains(&peer.store_id) {
                store_ids.push(peer.store_id);
            }
        }
        if let Some(leader) = &region.leader {
            if leader.store_id != 0 && !store_ids.contains(&leader.store_id) {
                store_ids.push(leader.store_id);
            }
        }
        let store_tracks = if store_ids.is_empty() {
            Vec::new()
        } else {
            let mut guard = store_tracks_map.lock().unwrap_or_else(|e| e.into_inner());
            store_ids
                .into_iter()
                .map(|store_id| {
                    let track = guard.entry(store_id).or_default().clone();
                    let epoch = track.epoch.load(Ordering::Acquire);
                    (store_id, track, epoch)
                })
                .collect()
        };
        // go: client-go locate.newRegion L2
        // Mirror `internal/locate/region_cache.go:426-428`: a region with PD-reported
        // `down_peers` must expire after its remaining TTL instead of sliding forward forever.
        let initial_flags = if region.has_down_peers() {
            NEED_EXPIRE_AFTER_TTL
        } else {
            0
        };
        Self {
            region,
            ttl_ms: AtomicI64::new(ttl_ms),
            sync_flags: AtomicU32::new(initial_flags),
            invalidated: AtomicBool::new(false),
            store_tracks,
        }
    }

    fn mark_invalidated(&self) {
        self.invalidated.store(true, Ordering::Release);
    }

    fn is_invalidated(&self) -> bool {
        self.invalidated.load(Ordering::Acquire)
    }

    fn clone_with_updated_region(
        &self,
        region: RegionWithLeader,
        extra_store: Option<(StoreId, &StoreTracksMap)>,
    ) -> Self {
        let mut updated = Self {
            region,
            ttl_ms: AtomicI64::new(self.ttl_ms.load(Ordering::Acquire)),
            sync_flags: AtomicU32::new(self.sync_flags.load(Ordering::Acquire)),
            invalidated: AtomicBool::new(false),
            store_tracks: self.store_tracks.clone(),
        };
        if let Some((store_id, store_tracks_map)) = extra_store {
            updated.track_store(store_id, store_tracks_map);
        }
        updated
    }

    // go: client-go locate.Region.isCacheTTLExpired L1
    fn is_ttl_expired(&self, now_ms: i64) -> bool {
        now_ms > self.ttl_ms.load(Ordering::Acquire)
    }

    fn refresh_ttl(&self, new_ttl_ms: i64) {
        self.ttl_ms.store(new_ttl_ms, Ordering::Release);
    }

    // go: client-go locate.Region.checkSyncFlags L1
    fn need_expire_after_ttl(&self) -> bool {
        (self.sync_flags.load(Ordering::Acquire) & NEED_EXPIRE_AFTER_TTL) != 0
    }

    // go: client-go locate.Region.setSyncFlags L1
    fn set_need_expire_after_ttl(&self) {
        if !self.need_expire_after_ttl() {
            self.sync_flags
                .fetch_or(NEED_EXPIRE_AFTER_TTL, Ordering::AcqRel);
        }
    }

    fn references_any_store(&self, store_ids: &HashSet<StoreId>) -> bool {
        self.store_tracks
            .iter()
            .any(|(store_id, _, _)| store_ids.contains(store_id))
    }

    fn track_store(&mut self, store_id: StoreId, store_tracks_map: &StoreTracksMap) {
        if store_id == 0 || self.store_tracks.iter().any(|(id, _, _)| *id == store_id) {
            return;
        }
        let track = get_or_insert_store_track(store_tracks_map, store_id);
        let epoch = track.epoch.load(Ordering::Acquire);
        self.store_tracks.push((store_id, track, epoch));
    }
}

/// The first bytes of a key, padded with zeros. Two different heads order like their keys.
///
/// The start key of a region that begins at an integer handle has 27 bytes (table prefix, table
/// ID, record prefix and handle, encoded in groups of 8 with a marker each).
type KeyHead = [u64; 4];

fn key_head(key: &[u8]) -> KeyHead {
    let mut head = [0; 32];
    let len = key.len().min(head.len());
    head[..len].copy_from_slice(&key[..len]);
    let word = |i: usize| u64::from_be_bytes(head[i * 8..][..8].try_into().expect("8 bytes"));
    [word(0), word(1), word(2), word(3)]
}

/// Disjoint regions in the order of their start keys.
///
/// The heads of the start keys lie next to each other, so that a search does not follow the
/// pointers to the entry, to its region and to the key at every step.
#[derive(Clone)]
struct SortedRegions {
    heads: Box<[KeyHead]>,
    regions: Box<[Arc<CachedRegion>]>,
}

impl SortedRegions {
    fn new(regions: Vec<Arc<CachedRegion>>) -> Self {
        Self {
            heads: regions
                .iter()
                .map(|e| key_head(e.region.start_key_bytes()))
                .collect(),
            regions: regions.into_boxed_slice(),
        }
    }

    /// The number of regions that start before `key` (or at it, if `or_at` is set).
    fn count_starting_before(&self, key: &[u8], or_at: bool) -> usize {
        let head = key_head(key);
        let (mut low, mut high) = (0, self.heads.len());
        while low < high {
            let mid = low + (high - low) / 2;
            let before = match self.heads[mid].cmp(&head) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => {
                    let start = self.regions[mid].region.start_key_bytes();
                    start < key || (or_at && start == key)
                }
            };
            if before {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        low
    }
}

/// Immutable wait-free read snapshot of [`RegionCacheMap`].
///
/// Kept alive across writes so unchanged regions continue serving wait-free hits while removed or
/// superseded entries (marked `CachedRegion::invalidated`) and gap misses under a dirty generation
/// (`snap.gen != region_write_gen`) fall back to the authoritative `region_cache`. Published
/// asynchronously off the read path by a coalesced background task that drains `pending_deltas` in
/// O(1) under `region_cache.write()` and applies them off-lock on `spawn_blocking` (discarding the
/// snapshot to force a full rebuild if a background build ever fails). All entries share the exact
/// same `Arc<CachedRegion>` instances stored in `RegionCacheMap` so TTL slides,
/// `need_expire_after_ttl`, and `invalidated` flags are observed consistently.
struct RegionReadSnap {
    /// `region_write_gen` captured when this snapshot's entries/deltas were extracted.
    gen: u64,
    /// Disjoint regions sorted ascending by `start_key_bytes()`.
    sorted_regions: SortedRegions,
    /// `RegionVerId -> Arc<CachedRegion>`.
    ver_id_to_region: HashMap<RegionVerId, Arc<CachedRegion>>,
    /// `RegionId -> Arc<CachedRegion>` (single hash lookup for `get_region_by_id`).
    id_to_region: HashMap<RegionId, Arc<CachedRegion>>,
}

const REGION_SNAP_COALESCE_INTERVAL: Duration = Duration::from_millis(100);
const REGION_SNAP_INITIAL_COALESCE: Duration = Duration::from_millis(5);
const REGION_SNAP_INIT_CHUNK_SIZE: usize = 512;

enum SnapDelta {
    Remove(RegionVerId),
    Upsert(Arc<CachedRegion>),
}

impl RegionReadSnap {
    fn from_sorted_regions(sorted_regions: Vec<Arc<CachedRegion>>, gen: u64) -> Self {
        let len = sorted_regions.len();
        let mut ver_id_to_region = HashMap::with_capacity(len);
        let mut id_to_region = HashMap::with_capacity(len);
        let mut deduped = Vec::with_capacity(len);
        for entry in sorted_regions {
            let ver_id = entry.region.ver_id();
            if ver_id_to_region
                .insert(ver_id, Arc::clone(&entry))
                .is_none()
            {
                id_to_region.insert(entry.region.id(), Arc::clone(&entry));
                deduped.push(entry);
            }
        }
        Self {
            gen,
            sorted_regions: SortedRegions::new(deduped),
            ver_id_to_region,
            id_to_region,
        }
    }

    /// Applies an ordered delta log onto `base` completely outside any lock.
    fn apply_deltas(base: &Self, deltas: Vec<SnapDelta>, gen: u64) -> Self {
        if deltas.is_empty() {
            return Self {
                gen,
                sorted_regions: base.sorted_regions.clone(),
                ver_id_to_region: base.ver_id_to_region.clone(),
                id_to_region: base.id_to_region.clone(),
            };
        }
        let mut ver_id_to_region = base.ver_id_to_region.clone();
        let mut id_to_region = base.id_to_region.clone();
        let mut touched_ver_ids: HashSet<RegionVerId> = HashSet::with_capacity(deltas.len());
        let mut upserted_ver_ids: HashSet<RegionVerId> = HashSet::with_capacity(deltas.len());

        for delta in deltas {
            match delta {
                SnapDelta::Remove(ver_id) => {
                    touched_ver_ids.insert(ver_id.clone());
                    upserted_ver_ids.remove(&ver_id);
                    if let Some(old) = ver_id_to_region.remove(&ver_id) {
                        let rid = old.region.id();
                        if id_to_region
                            .get(&rid)
                            .is_some_and(|e| e.region.ver_id() == ver_id)
                        {
                            id_to_region.remove(&rid);
                        }
                    }
                }
                SnapDelta::Upsert(entry) => {
                    let ver_id = entry.region.ver_id();
                    touched_ver_ids.insert(ver_id.clone());
                    upserted_ver_ids.insert(ver_id.clone());
                    id_to_region.insert(entry.region.id(), Arc::clone(&entry));
                    ver_id_to_region.insert(ver_id, entry);
                }
            }
        }

        let mut new_entries: Vec<Arc<CachedRegion>> = upserted_ver_ids
            .iter()
            .filter_map(|v| ver_id_to_region.get(v).cloned())
            .collect();
        new_entries
            .sort_unstable_by(|a, b| a.region.start_key_bytes().cmp(b.region.start_key_bytes()));

        // Two-pointer merge of surviving base entries with newly upserted entries.
        let mut merged = Vec::with_capacity(ver_id_to_region.len());
        let mut base_iter = base
            .sorted_regions
            .regions
            .iter()
            .filter(|e| !touched_ver_ids.contains(&e.region.ver_id()))
            .peekable();
        let mut new_iter = new_entries.into_iter().peekable();
        loop {
            match (base_iter.peek(), new_iter.peek()) {
                (Some(b), Some(n)) => {
                    if b.region.start_key_bytes() <= n.region.start_key_bytes() {
                        merged.push(Arc::clone(base_iter.next().unwrap()));
                    } else {
                        merged.push(new_iter.next().unwrap());
                    }
                }
                (Some(_), None) => {
                    merged.extend(base_iter.map(Arc::clone));
                    break;
                }
                (None, Some(_)) => {
                    merged.extend(new_iter);
                    break;
                }
                (None, None) => break,
            }
        }

        Self {
            gen,
            sorted_regions: SortedRegions::new(merged),
            ver_id_to_region,
            id_to_region,
        }
    }

    fn find_by_key(&self, key: &[u8]) -> Option<&Arc<CachedRegion>> {
        let idx = self.sorted_regions.count_starting_before(key, true);
        let entry = &self.sorted_regions.regions[idx.checked_sub(1)?];
        entry.region.contains_bytes(key).then_some(entry)
    }

    fn find_by_end_key(&self, key: &[u8]) -> Option<&Arc<CachedRegion>> {
        let entry = if key.is_empty() {
            self.sorted_regions.regions.last()?
        } else {
            let idx = self.sorted_regions.count_starting_before(key, false);
            &self.sorted_regions.regions[idx.checked_sub(1)?]
        };
        entry.region.contains_by_end_bytes(key).then_some(entry)
    }

    fn slice_from(&self, start_key: &[u8]) -> &[Arc<CachedRegion>] {
        let idx = self.sorted_regions.count_starting_before(start_key, false);
        &self.sorted_regions.regions[idx..]
    }
}

struct RegionCacheMap {
    /// RegionVerID -> Arc<CachedRegion>. It stores the concrete region caches.
    /// RegionVerID is the unique identifer of a region *across time*.
    ver_id_to_region: HashMap<RegionVerId, Arc<CachedRegion>>,
    /// Start_key -> RegionVerID
    ///
    /// Invariant: there are no intersecting regions in the map at any time.
    key_to_ver_id: BTreeMap<Key, RegionVerId>,
    /// RegionID -> RegionVerID. Note: regions with identical ID doesn't necessarily
    /// mean they are the same, they can be different regions across time.
    id_to_ver_id: HashMap<RegionId, RegionVerId>,
    /// Delta log drained in O(1) (`std::mem::take`) by the coalesced background snapshot publisher
    /// so `region_cache` lock hold time is O(1) independent of cache size `N`.
    pending_deltas: Vec<SnapDelta>,
    /// Enabled once the first snapshot build starts so cold bulk loading records zero delta overhead.
    track_deltas: bool,
}

impl RegionCacheMap {
    // go: client-go locate.NewSortedRegions L2
    // go: client-go locate.newRegionIndexMu L2
    fn new() -> RegionCacheMap {
        RegionCacheMap {
            ver_id_to_region: HashMap::new(),
            key_to_ver_id: BTreeMap::new(),
            id_to_ver_id: HashMap::new(),
            pending_deltas: Vec::new(),
            track_deltas: false,
        }
    }

    fn record_delta(&mut self, delta: SnapDelta) {
        if self.track_deltas {
            self.pending_deltas.push(delta);
        }
    }

    /// Copies up to `limit` entries with `start_key > cursor` (or from the beginning when `cursor`
    /// is `None`), returning `(entries, next_cursor)`. Used for chunked initial cold snapshot build
    /// so no single `read()` lock hold scales with `N`.
    fn copy_sorted_chunk(
        &self,
        cursor: Option<&Key>,
        limit: usize,
    ) -> (Vec<Arc<CachedRegion>>, Option<Key>) {
        let mut out = Vec::with_capacity(limit);
        let range = match cursor {
            Some(c) => self
                .key_to_ver_id
                .range::<Key, _>((std::ops::Bound::Excluded(c), std::ops::Bound::Unbounded)),
            None => self.key_to_ver_id.range::<Key, _>(..),
        };
        let mut last_key = None;
        for (k, ver_id) in range.take(limit) {
            if let Some(entry) = self.ver_id_to_region.get(ver_id) {
                out.push(Arc::clone(entry));
            }
            last_key = Some(k.clone());
        }
        let next = if out.len() == limit { last_key } else { None };
        (out, next)
    }

    // go: client-go locate.regionIndexMu.removeVersionFromCache L2
    fn remove_region_entry(&mut self, ver_id: &RegionVerId) -> Option<Arc<CachedRegion>> {
        let entry = self.ver_id_to_region.remove(ver_id)?;
        entry.mark_invalidated();
        self.record_delta(SnapDelta::Remove(ver_id.clone()));
        let region_id = entry.region.id();
        let start_key = entry.region.start_key_bytes();
        if self.id_to_ver_id.get(&region_id) == Some(ver_id) {
            self.id_to_ver_id.remove(&region_id);
        }
        if self.key_to_ver_id.get(start_key) == Some(ver_id) {
            self.key_to_ver_id.remove(start_key);
        }
        Some(entry)
    }

    // go: client-go locate.Region.invalidate L2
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
        mut region: RegionWithLeader,
        preserve_existing_leader: bool,
        ttl_ms: i64,
        store_tracks: &StoreTracksMap,
    ) -> Option<Option<Arc<metapb::Buckets>>> {
        region.region.region_epoch.as_ref()?;
        let new_ver = region.ver_id();
        let mut preserved_leader: Option<metapb::Peer> = None;
        if let Some(old_ver) = self.id_to_ver_id.get(&region.id()) {
            if old_ver.ver > new_ver.ver || old_ver.conf_ver > new_ver.conf_ver {
                debug!(
                    region_id = region.id(),
                    cached_ver:? = old_ver,
                    incoming_ver:? = new_ver;
                    "skipping stale region insert for region id"
                );
                return None;
            }
            if old_ver == &new_ver && (preserve_existing_leader || region.leader.is_none()) {
                if let Some(existing) = self.ver_id_to_region.get(old_ver) {
                    if let Some(existing_leader) = existing.region.leader.as_ref() {
                        let peer_set_changed = existing.region.has_down_peers()
                            != region.has_down_peers()
                            || existing.region.region.peers != region.region.peers;
                        let existing_leader_in_incoming = region.region.peers.is_empty()
                            || region.region.peers.iter().any(|p| {
                                p.id == existing_leader.id && p.store_id == existing_leader.store_id
                            });
                        if !existing.need_expire_after_ttl()
                            && !region.has_down_peers()
                            && !peer_set_changed
                            && !replaces_buckets(&existing.region.buckets, &region.buckets)
                        {
                            existing.refresh_ttl(ttl_ms);
                            return Some(existing.region.buckets.clone());
                        }
                        if region.leader.is_none() && existing_leader_in_incoming {
                            preserved_leader = Some(existing_leader.clone());
                        }
                    }
                }
            }
        }
        if region.leader.is_none() {
            region.leader = preserved_leader;
        }

        // go: client-go locate.SortedRegions.removeIntersecting L2
        let end_key = region.end_key_bytes();
        let mut to_be_removed: HashSet<RegionVerId> = HashSet::new();

        if let Some(ver_id) = self.id_to_ver_id.get(&region.id()) {
            to_be_removed.insert(ver_id.clone());
        }

        let mut search_range = if end_key.is_empty() {
            self.key_to_ver_id.range::<[u8], _>(..)
        } else {
            self.key_to_ver_id.range::<[u8], _>((
                std::ops::Bound::Unbounded,
                std::ops::Bound::Excluded(end_key),
            ))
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
                    return None;
                }
                to_be_removed.insert(ver_id_in_cache.clone());
            } else {
                break;
            }
        }

        if let Some(ver_at_start) = self.key_to_ver_id.get(region.start_key_bytes()) {
            if ver_at_start.ver > new_ver.ver {
                debug!(
                    region_id = region.id(),
                    cached_ver:? = ver_at_start,
                    incoming_ver:? = new_ver;
                    "skipping stale region insert at matching start key"
                );
                return None;
            }
            to_be_removed.insert(ver_at_start.clone());
        }

        // Inherit the buckets from the first intersected region (client-go walks the
        // intersecting regions from the new start key in key order,
        // `SortedRegions.removeIntersecting`, internal/locate/sorted_btree.go:108-133).
        let first_intersected = to_be_removed
            .iter()
            .filter_map(|ver_id| self.ver_id_to_region.get(ver_id))
            .filter(|entry| entry.region.start_key_bytes() >= region.start_key_bytes())
            .min_by(|a, b| a.region.start_key_bytes().cmp(b.region.start_key_bytes()));
        if let Some(old) = first_intersected {
            // Keep the buckets information if needed.
            if region.buckets.is_none()
                || (old.region.buckets.is_some()
                    && region.bucket_version() < old.region.bucket_version())
            {
                region.buckets = old.region.buckets.clone();
            }
        }
        let buckets = region.buckets.clone();

        for ver_id in to_be_removed {
            self.remove_region_entry(&ver_id);
        }
        // go: client-go locate.SortedRegions.ReplaceOrInsert L2
        let entry = Arc::new(CachedRegion::new(region, ttl_ms, store_tracks));
        self.key_to_ver_id
            .insert(entry.region.start_key(), new_ver.clone());
        self.id_to_ver_id.insert(entry.region.id(), new_ver.clone());
        self.ver_id_to_region.insert(new_ver, Arc::clone(&entry));
        self.record_delta(SnapDelta::Upsert(entry));
        Some(buckets)
    }
}

// The error log of client-go `UpdateBucketsIfNeeded`'s background reload
// (internal/locate/region_cache.go:2789-2791).
fn log_update_buckets_failed(ver_id: &RegionVerId, buckets_ver: u64, latest_ver: u64, err: &Error) {
    error!(
        region:? = ver_id,
        bucketsVer = buckets_ver,
        latestBucketsVer = latest_ver,
        error:? = err;
        "failed to update buckets"
    );
}

/// Whether inserting `incoming` over a cached region of the same epoch must replace its
/// buckets: client-go replaces the region (`insertRegionToCache`) and keeps the old buckets
/// only when the new ones are nil or older (internal/locate/region_cache.go:2011-2014).
fn replaces_buckets(
    existing: &Option<Arc<metapb::Buckets>>,
    incoming: &Option<Arc<metapb::Buckets>>,
) -> bool {
    match (existing, incoming) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(old), Some(new)) => new.version > old.version,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BgControl {
    stopped: bool,
    generation: u64,
}

type StaleAddrInvalidator = Arc<dyn Fn(Vec<String>) -> BoxFuture<'static, ()> + Send + Sync>;

trait StoreFetcher: Send + Sync {
    // go: client-go locate.storeCacheImpl.fetchAllStores L2
    fn fetch_all_stores(&self) -> BoxFuture<'static, Option<Result<Vec<Store>>>>;
    // go: client-go locate.storeCacheImpl.fetchStore L2
    fn fetch_store(&self, id: StoreId) -> BoxFuture<'static, Option<Result<Option<Store>>>>;
}

struct WeakStoreFetcher<C>(Weak<C>);

impl<C: RetryClientTrait + 'static> StoreFetcher for WeakStoreFetcher<C> {
    fn fetch_all_stores(&self) -> BoxFuture<'static, Option<Result<Vec<Store>>>> {
        let client = self.0.upgrade();
        async move {
            let client = client?;
            Some(client.get_all_stores().await)
        }
        .boxed()
    }

    fn fetch_store(&self, id: StoreId) -> BoxFuture<'static, Option<Result<Option<Store>>>> {
        let client = self.0.upgrade();
        async move {
            let client = client?;
            Some(client.get_store(id).await)
        }
        .boxed()
    }
}

fn store_is_tombstone(store: &Store) -> bool {
    store.state == metapb::StoreState::Tombstone as i32
        || store.node_state == metapb::NodeState::Removed as i32
}

fn removed_store_stub(id: StoreId) -> Store {
    Store {
        id,
        state: metapb::StoreState::Tombstone as i32,
        node_state: metapb::NodeState::Removed as i32,
        ..Default::default()
    }
}

// go: client-go locate.Store.IsSameLabels L2
fn store_metadata_significantly_changed(prev: &Store, next: &Store) -> bool {
    prev.address != next.address
        || prev.state != next.state
        || prev.node_state != next.node_state
        || prev.labels != next.labels
        || prev.peer_address != next.peer_address
        || prev.status_address != next.status_address
}

struct StoreApplyOutcome {
    changed_store_id: Option<StoreId>,
    stale_addr: Option<String>,
}

struct RegionCacheCore {
    region_cache: RwLock<RegionCacheMap>,
    /// Wait-free immutable read snapshot of `region_cache`. Kept alive across writes so unchanged
    /// regions remain wait-free while removed/superseded entries (marked `CachedRegion::invalidated`)
    /// and new gap entries (detected via `snap.gen != region_write_gen`) fall back to
    /// `region_cache.read()`. Refreshed asynchronously off the read path via an O(1) delta-log
    /// drain so neither readers nor writers ever wait on an O(N) lock hold.
    region_read_snap: ArcSwapOption<RegionReadSnap>,
    region_write_gen: AtomicU64,
    region_snap_rebuilding: AtomicBool,
    #[cfg(test)]
    fail_next_snap_build: AtomicBool,
    /// Singleflight map for concurrent `get_region_by_id` cache misses (kept outside the read
    /// snapshot so miss deduplication never invalidates hot-path readers).
    on_my_way_id: Mutex<HashMap<RegionId, Arc<Notify>>>,
    // go: client-go locate.newStoreCache L2
    store_cache: RwLock<HashMap<StoreId, Arc<Store>>>,
    /// Wait-free read snapshot of `store_cache`, published eagerly under `store_cache.write()`.
    store_read_snap: ArcSwap<HashMap<StoreId, Arc<Store>>>,
    store_tracks: StoreTracksMap,
    store_liveness: Mutex<Option<LivenessChecker>>,
    stale_addr_invalidator: Mutex<Option<StaleAddrInvalidator>>,
    store_fetcher: Arc<dyn StoreFetcher>,
    start: Instant,
    base_ttl_ms: i64,
    jitter_ttl_ms: i64,
    gc_interval: Duration,
    gc_limit: usize,
    store_refresh_interval: Duration,
    bg_control_lock: Mutex<()>,
    bg_control_tx: watch::Sender<BgControl>,
}

impl RegionCacheCore {
    /// Marks `region_read_snap` dirty while the caller holds `self.region_cache.write()`.
    ///
    /// Keeps the existing `region_read_snap` alive so unchanged regions continue serving wait-free
    /// hits. Removed/superseded entries are marked `CachedRegion::invalidated`, and new gap entries
    /// are detected via `is_region_snap_dirty()`, falling back to the authoritative `region_cache`.
    fn invalidate_region_read_snap_locked(&self) {
        self.region_write_gen.fetch_add(1, Ordering::Release);
    }

    #[inline]
    fn is_snap_dirty(&self, snap: &RegionReadSnap) -> bool {
        snap.gen != self.region_write_gen.load(Ordering::Acquire)
    }

    #[inline]
    fn is_region_snap_dirty(&self) -> bool {
        let write_gen = self.region_write_gen.load(Ordering::Acquire);
        match self.region_read_snap.load().as_deref() {
            Some(snap) => snap.gen != write_gen,
            None => write_gen != 0,
        }
    }

    /// Schedules a coalesced background snapshot publisher off the read hot path.
    ///
    /// - When called outside a Tokio runtime, this is a no-op: readers continue serving directly
    ///   from `region_cache.read().await` with no panic or leaked OS thread.
    /// - On steady-state refreshes (snapshot already exists), the publisher holds
    ///   `region_cache.write()` for **O(1)** (`std::mem::take(&mut cache.pending_deltas)`), then
    ///   applies the delta log onto the previous snapshot on `spawn_blocking` completely outside
    ///   any lock.
    /// - On the initial cold build (`region_read_snap` is `None`), it copies `region_cache` in
    ///   bounded chunks (`REGION_SNAP_INIT_CHUNK_SIZE`) yielding between chunks, drains any
    ///   concurrent tail deltas in O(1), and builds the snapshot on `spawn_blocking`.
    /// - Listens to `bg_control_tx` and holds only `Weak<RegionCacheCore>` so `shutdown()` and
    ///   `Drop` stop the task promptly with zero leaks.
    fn schedule_region_snap_rebuild(core: &Arc<Self>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        Self::schedule_region_snap_rebuild_on(core, &handle);
    }

    fn schedule_region_snap_rebuild_on(core: &Arc<Self>, handle: &tokio::runtime::Handle) {
        if core.bg_control_tx.borrow().stopped {
            return;
        }
        if core.region_write_gen.load(Ordering::Acquire) == 0 {
            return;
        }
        if !core.is_region_snap_dirty() && core.region_read_snap.load().is_some() {
            return;
        }
        if core
            .region_snap_rebuilding
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let weak = Arc::downgrade(core);
        let mut control_rx = core.bg_control_tx.subscribe();
        handle.spawn(async move {
            let mut last_build_failed = false;
            loop {
                // Determine sleep duration without retaining a strong `Arc<RegionCacheCore>` across
                // `.await`, so `drop(RegionCache)` releases `RegionCacheCore` immediately.
                let delay = {
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    if control_rx.borrow_and_update().stopped {
                        core.region_snap_rebuilding.store(false, Ordering::Release);
                        return;
                    }
                    if last_build_failed || core.region_read_snap.load().is_some() {
                        REGION_SNAP_COALESCE_INTERVAL
                    } else {
                        REGION_SNAP_INITIAL_COALESCE
                    }
                };
                last_build_failed = false;
                tokio::select! {
                    biased;
                    changed = control_rx.changed() => {
                        if changed.is_err() || control_rx.borrow_and_update().stopped {
                            if let Some(core) = weak.upgrade() {
                                core.region_snap_rebuilding.store(false, Ordering::Release);
                            }
                            return;
                        }
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
                if control_rx.borrow().stopped {
                    if let Some(core) = weak.upgrade() {
                        core.region_snap_rebuilding.store(false, Ordering::Release);
                    }
                    return;
                }

                // Extract either O(1) steady-state deltas or chunked initial entries, then drop
                // `core` BEFORE awaiting `spawn_blocking` so `drop(RegionCache)` never blocks on it.
                enum BuildWork {
                    Nothing,
                    Delta {
                        base_snap: Arc<RegionReadSnap>,
                        deltas: Vec<SnapDelta>,
                        captured_gen: u64,
                    },
                    Initial {
                        collected: Vec<Arc<CachedRegion>>,
                        tail_deltas: Vec<SnapDelta>,
                        captured_gen: u64,
                    },
                }

                let work = {
                    let Some(core) = weak.upgrade() else {
                        return;
                    };
                    if !core.is_region_snap_dirty() && core.region_read_snap.load().is_some() {
                        BuildWork::Nothing
                    } else if let Some(base_snap) = core.region_read_snap.load_full() {
                        // Steady-state O(1) lock hold: swap out pending_deltas and immediately release.
                        let (captured_gen, deltas) = {
                            let mut guard = core.region_cache.write().await;
                            let gen = core.region_write_gen.load(Ordering::Acquire);
                            let deltas = std::mem::take(&mut guard.pending_deltas);
                            (gen, deltas)
                        };
                        BuildWork::Delta {
                            base_snap,
                            deltas,
                            captured_gen,
                        }
                    } else {
                        // Initial cold build: enable delta tracking in O(1), copy entries in bounded
                        // chunks (yielding between chunks so writer latency stays bounded), then drain
                        // any concurrent tail deltas in O(1).
                        {
                            let mut guard = core.region_cache.write().await;
                            guard.pending_deltas.clear();
                            guard.track_deltas = true;
                        }
                        let mut collected = Vec::new();
                        let mut cursor: Option<Key> = None;
                        loop {
                            if control_rx.borrow().stopped {
                                core.region_snap_rebuilding.store(false, Ordering::Release);
                                return;
                            }
                            let (chunk, next_cursor) = {
                                let guard = core.region_cache.read().await;
                                guard
                                    .copy_sorted_chunk(cursor.as_ref(), REGION_SNAP_INIT_CHUNK_SIZE)
                            };
                            collected.extend(chunk);
                            match next_cursor {
                                Some(next) => {
                                    cursor = Some(next);
                                    tokio::task::yield_now().await;
                                }
                                None => break,
                            }
                        }
                        let (captured_gen, tail_deltas) = {
                            let mut guard = core.region_cache.write().await;
                            let gen = core.region_write_gen.load(Ordering::Acquire);
                            let deltas = std::mem::take(&mut guard.pending_deltas);
                            (gen, deltas)
                        };
                        BuildWork::Initial {
                            collected,
                            tail_deltas,
                            captured_gen,
                        }
                    }
                };

                #[cfg(test)]
                let inject_panic = weak
                    .upgrade()
                    .is_some_and(|core| core.fail_next_snap_build.swap(false, Ordering::AcqRel));

                let build_res = match work {
                    BuildWork::Nothing => break,
                    BuildWork::Delta {
                        base_snap,
                        deltas,
                        captured_gen,
                    } => {
                        tokio::task::spawn_blocking(move || {
                            #[cfg(test)]
                            if inject_panic {
                                panic!("injected region snapshot build failure");
                            }
                            Arc::new(RegionReadSnap::apply_deltas(
                                &base_snap,
                                deltas,
                                captured_gen,
                            ))
                        })
                        .await
                    }
                    BuildWork::Initial {
                        collected,
                        tail_deltas,
                        captured_gen,
                    } => {
                        tokio::task::spawn_blocking(move || {
                            #[cfg(test)]
                            if inject_panic {
                                panic!("injected region snapshot build failure");
                            }
                            let base = RegionReadSnap::from_sorted_regions(collected, captured_gen);
                            if tail_deltas.is_empty() {
                                Arc::new(base)
                            } else {
                                Arc::new(RegionReadSnap::apply_deltas(
                                    &base,
                                    tail_deltas,
                                    captured_gen,
                                ))
                            }
                        })
                        .await
                    }
                };

                let Some(core) = weak.upgrade() else {
                    return;
                };
                match build_res {
                    Ok(snap) => {
                        core.region_read_snap.store(Some(snap));
                        if !core.is_region_snap_dirty() {
                            break;
                        }
                    }
                    Err(err) => {
                        // Drop the snapshot so future delta passes can never apply onto a base
                        // missing the already-drained delta log; the next pass performs a full
                        // `BuildWork::Initial` rebuild from `region_cache`.
                        core.region_read_snap.store(None);
                        {
                            let mut guard = core.region_cache.write().await;
                            guard.track_deltas = false;
                            guard.pending_deltas.clear();
                        }
                        if err.is_cancelled() || control_rx.borrow().stopped {
                            core.region_snap_rebuilding.store(false, Ordering::Release);
                            return;
                        }
                        last_build_failed = true;
                    }
                }
            }
            if let Some(core) = weak.upgrade() {
                core.region_snap_rebuilding.store(false, Ordering::Release);
                if core.is_region_snap_dirty() && !core.bg_control_tx.borrow().stopped {
                    Self::schedule_region_snap_rebuild(&core);
                }
            }
        });
    }

    /// Publishes an updated immutable snapshot of `store_cache` while the caller holds
    /// `self.store_cache.write()`.
    fn publish_store_read_snap_locked(&self, cache: &HashMap<StoreId, Arc<Store>>) {
        self.store_read_snap.store(Arc::new(cache.clone()));
    }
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

    fn should_freeze_entry_ttl(&self, entry: &CachedRegion) -> bool {
        let liveness = self
            .store_liveness
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for (store_id, track, recorded_epoch) in &entry.store_tracks {
            if track.tombstone.load(Ordering::Acquire)
                || track.epoch.load(Ordering::Acquire) != *recorded_epoch
            {
                return true;
            }
            if let Some(ref liveness) = liveness {
                if liveness.get(*store_id) != Liveness::Reachable {
                    return true;
                }
            }
        }
        false
    }

    // go: client-go locate.Region.isValid L2
    // go: client-go locate.Region.checkRegionCacheTTL L1
    fn check_entry_ttl(&self, entry: &CachedRegion) -> bool {
        let now_ms = self.now_ms();
        let mut new_ttl: Option<i64> = None;
        loop {
            let ttl = entry.ttl_ms.load(Ordering::Acquire);
            if now_ms > ttl {
                return false;
            }
            // Skip CAS write when `needExpireAfterTTL` is set or the remaining TTL still has
            // jitter headroom beyond `now_ms + base_ttl_ms`, matching client-go
            // `r.checkSyncFlags(needExpireAfterTTL) || ttl > ts + regionCacheTTLSec`.
            if entry.need_expire_after_ttl() || ttl > now_ms.saturating_add(self.base_ttl_ms) {
                return true;
            }
            if self.should_freeze_entry_ttl(entry) {
                entry.set_need_expire_after_ttl();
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
                    } else if !entry.need_expire_after_ttl() && self.should_freeze_entry_ttl(entry)
                    {
                        entry.set_need_expire_after_ttl();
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
        if evicted > 0 {
            self.invalidate_region_read_snap_locked();
        }
        evicted
    }

    // go: client-go locate.Store.initByStoreMeta L2
    // go: client-go locate.Store.updateMetadataFrom L2
    fn apply_store_entry_locked(
        &self,
        cache: &mut HashMap<StoreId, Arc<Store>>,
        incoming: Arc<Store>,
        cache_new_tombstone: bool,
    ) -> StoreApplyOutcome {
        let store_id = incoming.id;
        if store_id == 0 {
            return StoreApplyOutcome {
                changed_store_id: None,
                stale_addr: None,
            };
        }
        if store_is_tombstone(&incoming) {
            if let Some(prev) = cache.get(&store_id) {
                let was_tombstone = store_is_tombstone(prev);
                let old_addr = (!prev.address.is_empty()).then(|| prev.address.clone());
                if !was_tombstone {
                    info!(
                        store = store_id,
                        addr = prev.address.as_str();
                        "store transitioned to tombstone; updating store cache and bumping store epoch"
                    );
                    cache.insert(store_id, incoming);
                    get_or_insert_store_track(&self.store_tracks, store_id).set_tombstone();
                    return StoreApplyOutcome {
                        changed_store_id: Some(store_id),
                        stale_addr: old_addr,
                    };
                }
                if prev.as_ref() != incoming.as_ref() {
                    cache.insert(store_id, incoming);
                }
                return StoreApplyOutcome {
                    changed_store_id: None,
                    stale_addr: None,
                };
            }

            let tracked = self
                .store_tracks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&store_id)
                .cloned();
            if let Some(track) = tracked {
                if track.set_tombstone() {
                    let stale_addr =
                        (!incoming.address.is_empty()).then(|| incoming.address.clone());
                    info!(
                        store = store_id,
                        addr = incoming.address.as_str();
                        "tracked store transitioned to tombstone; bumping store epoch"
                    );
                    cache.insert(store_id, incoming);
                    return StoreApplyOutcome {
                        changed_store_id: Some(store_id),
                        stale_addr,
                    };
                }
                if cache_new_tombstone {
                    cache.insert(store_id, incoming);
                }
                return StoreApplyOutcome {
                    changed_store_id: None,
                    stale_addr: None,
                };
            }

            if cache_new_tombstone {
                get_or_insert_store_track(&self.store_tracks, store_id).set_tombstone();
                cache.insert(store_id, incoming);
            }
            return StoreApplyOutcome {
                changed_store_id: None,
                stale_addr: None,
            };
        }

        if incoming.address.is_empty() {
            if cache.contains_key(&store_id) {
                warn!(
                    store = store_id;
                    "ignoring store metadata update with empty address"
                );
            }
            return StoreApplyOutcome {
                changed_store_id: None,
                stale_addr: None,
            };
        }

        if let Some(prev) = cache.get(&store_id) {
            let addr_changed = !prev.address.is_empty() && prev.address != incoming.address;
            let state_changed = prev.state != incoming.state;
            let stale_addr = addr_changed.then(|| prev.address.clone());
            if store_metadata_significantly_changed(prev, &incoming) {
                info!(
                    store = store_id,
                    old_addr = prev.address.as_str(),
                    new_addr = incoming.address.as_str(),
                    old_state = prev.state,
                    new_state = incoming.state;
                    "store metadata updated in cache"
                );
            }
            if prev.as_ref() != incoming.as_ref() {
                cache.insert(store_id, incoming);
            }
            let epoch_bumped = if addr_changed || state_changed {
                get_or_insert_store_track(&self.store_tracks, store_id)
                    .clear_tombstone_and_bump(true)
            } else {
                let tracked = self
                    .store_tracks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&store_id)
                    .cloned();
                tracked.is_some_and(|t| t.clear_tombstone_and_bump(false))
            };
            return StoreApplyOutcome {
                changed_store_id: epoch_bumped.then_some(store_id),
                stale_addr,
            };
        }

        cache.insert(store_id, incoming);
        let tracked = self
            .store_tracks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&store_id)
            .cloned();
        let recovered = tracked.is_some_and(|t| t.clear_tombstone_and_bump(false));
        StoreApplyOutcome {
            changed_store_id: recovered.then_some(store_id),
            stale_addr: None,
        }
    }

    // go: client-go locate.Store.initResolveLite L2
    fn apply_store_and_record(
        &self,
        cache: &mut HashMap<StoreId, Arc<Store>>,
        store: Arc<Store>,
        cache_new_tombstone: bool,
        changed: &mut HashSet<StoreId>,
        stale_addrs: &mut Vec<String>,
    ) {
        let outcome = self.apply_store_entry_locked(cache, store, cache_new_tombstone);
        if let Some(store_id) = outcome.changed_store_id {
            changed.insert(store_id);
        }
        if let Some(addr) = outcome.stale_addr {
            stale_addrs.push(addr);
        }
    }

    async fn apply_store_updates(&self, stores: Vec<Arc<Store>>, cache_new_tombstone: bool) {
        if stores.is_empty() {
            return;
        }
        let (changed, stale_addrs) = {
            let mut cache = self.store_cache.write().await;
            let mut changed = HashSet::new();
            let mut stale_addrs = Vec::new();
            for store in stores {
                self.apply_store_and_record(
                    &mut cache,
                    store,
                    cache_new_tombstone,
                    &mut changed,
                    &mut stale_addrs,
                );
            }
            self.publish_store_read_snap_locked(&cache);
            (changed, stale_addrs)
        };
        if !changed.is_empty() {
            self.mark_regions_expire_after_ttl(&changed).await;
        }
        self.notify_stale_addresses(stale_addrs).await;
    }

    async fn mark_regions_expire_after_ttl(&self, changed_stores: &HashSet<StoreId>) {
        let guard = self.region_cache.read().await;
        for entry in guard.ver_id_to_region.values() {
            if !entry.need_expire_after_ttl() && entry.references_any_store(changed_stores) {
                entry.set_need_expire_after_ttl();
            }
        }
    }

    async fn notify_stale_addresses(&self, stale_addrs: Vec<String>) {
        if stale_addrs.is_empty() {
            return;
        }
        let invalidator = self
            .stale_addr_invalidator
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(invalidator) = invalidator {
            invalidator(stale_addrs).await;
        }
    }

    // go: client-go locate.Store.reResolve L2
    // go: client-go locate.storeCacheUpdater.tick L2
    // go: client-go locate.RegionCache.checkAndResolve L2
    async fn store_refresh_round(&self) {
        let pd_stores = match self.store_fetcher.fetch_all_stores().await {
            Some(Ok(stores)) => stores,
            Some(Err(err)) => {
                warn!(error:% = err; "refresh store cache from PD failed");
                return;
            }
            None => return,
        };

        let seen_ids: HashSet<StoreId> = pd_stores
            .iter()
            .map(|s| s.id)
            .filter(|&id| id != 0)
            .collect();
        let (mut all_changed, mut all_stale_addrs, missing_ids) = {
            let mut cache = self.store_cache.write().await;
            let mut changed = HashSet::new();
            let mut stale_addrs = Vec::new();
            // go: client-go locate.storeCacheUpdater.insertMissingStores L2
            for store in pd_stores {
                self.apply_store_and_record(
                    &mut cache,
                    Arc::new(store),
                    false,
                    &mut changed,
                    &mut stale_addrs,
                );
            }
            let missing: Vec<StoreId> = cache
                .iter()
                .filter(|(id, store)| !store_is_tombstone(store) && !seen_ids.contains(id))
                .map(|(id, _)| *id)
                .collect();
            self.publish_store_read_snap_locked(&cache);
            (changed, stale_addrs, missing)
        };

        for missing_id in missing_ids {
            let start = std::time::Instant::now();
            let Some(store_res) = self.store_fetcher.fetch_store(missing_id).await else {
                break;
            };
            metrics::region_cache(RegionCacheOp::GetStore, store_res.is_ok());
            if store_res.is_ok() {
                metrics::load_region(RegionCacheOp::GetStore, start.elapsed());
            }
            match store_res {
                Ok(Some(store)) => {
                    let mut cache = self.store_cache.write().await;
                    self.apply_store_and_record(
                        &mut cache,
                        Arc::new(store),
                        false,
                        &mut all_changed,
                        &mut all_stale_addrs,
                    );
                    self.publish_store_read_snap_locked(&cache);
                }
                Ok(None) => {
                    let mut cache = self.store_cache.write().await;
                    if let Some(prev) = cache.get_mut(&missing_id) {
                        if !store_is_tombstone(prev) {
                            if !prev.address.is_empty() {
                                all_stale_addrs.push(prev.address.clone());
                            }
                            let store_mut = Arc::make_mut(prev);
                            store_mut.state = metapb::StoreState::Tombstone as i32;
                            store_mut.node_state = metapb::NodeState::Removed as i32;
                            get_or_insert_store_track(&self.store_tracks, missing_id)
                                .set_tombstone();
                            all_changed.insert(missing_id);
                            info!(
                                store = missing_id,
                                addr = prev.address.as_str();
                                "store reported removed in PD during refresh; marked tombstone"
                            );
                            self.publish_store_read_snap_locked(&cache);
                        }
                    }
                }
                Err(ref err) if is_store_not_found_error(err) => {
                    let mut cache = self.store_cache.write().await;
                    if let Some(prev) = cache.get_mut(&missing_id) {
                        if !store_is_tombstone(prev) {
                            if !prev.address.is_empty() {
                                all_stale_addrs.push(prev.address.clone());
                            }
                            Arc::make_mut(prev).state = metapb::StoreState::Tombstone as i32;
                            get_or_insert_store_track(&self.store_tracks, missing_id)
                                .set_tombstone();
                            all_changed.insert(missing_id);
                            info!(
                                store = missing_id,
                                addr = prev.address.as_str();
                                "store not found in PD during refresh; marked tombstone"
                            );
                            self.publish_store_read_snap_locked(&cache);
                        }
                    }
                }
                Err(err) => {
                    warn!(
                        store = missing_id,
                        error:% = err;
                        "confirm missing store metadata from PD failed"
                    );
                }
            }
        }

        if !all_changed.is_empty() {
            self.mark_regions_expire_after_ttl(&all_changed).await;
        }
        self.notify_stale_addresses(all_stale_addrs).await;
    }
}

pub struct RegionCache<Client = RetryClient<Cluster>> {
    core: Arc<RegionCacheCore>,
    inner_client: Arc<Client>,
}

impl<Client> Drop for RegionCache<Client> {
    // go: client-go locate.RegionCache.Close L2
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl<C: RetryClientTrait + 'static> RegionCache<C> {
    // go: client-go tikv.NewRegionCache L2
    pub fn new(inner_client: Arc<C>) -> RegionCache<C> {
        Self::with_config(inner_client, RegionCacheConfig::default())
    }

    // go: client-go locate.newBackgroundRunner L2
    // go: client-go locate.NewRegionCache L2
    pub(crate) fn with_config(inner_client: Arc<C>, config: RegionCacheConfig) -> RegionCache<C> {
        let base_ttl_ms = i64::try_from(config.ttl.as_millis()).unwrap_or(i64::MAX);
        let jitter_ttl_ms = i64::try_from(config.jitter.as_millis()).unwrap_or(i64::MAX);
        let (bg_control_tx, _) = watch::channel(BgControl {
            stopped: false,
            generation: 0,
        });
        let store_fetcher: Arc<dyn StoreFetcher> =
            Arc::new(WeakStoreFetcher(Arc::downgrade(&inner_client)));
        let cache = RegionCache {
            core: Arc::new(RegionCacheCore {
                region_cache: RwLock::new(RegionCacheMap::new()),
                region_read_snap: ArcSwapOption::from(None),
                region_write_gen: AtomicU64::new(0),
                region_snap_rebuilding: AtomicBool::new(false),
                #[cfg(test)]
                fail_next_snap_build: AtomicBool::new(false),
                on_my_way_id: Mutex::new(HashMap::new()),
                store_cache: RwLock::new(HashMap::new()),
                store_read_snap: ArcSwap::from_pointee(HashMap::new()),
                store_tracks: Mutex::new(HashMap::new()),
                store_liveness: Mutex::new(None),
                stale_addr_invalidator: Mutex::new(None),
                store_fetcher,
                start: Instant::now(),
                base_ttl_ms,
                jitter_ttl_ms,
                gc_interval: config.gc_interval,
                gc_limit: config.gc_limit,
                store_refresh_interval: config.store_refresh_interval,
                bg_control_lock: Mutex::new(()),
                bg_control_tx,
            }),
            inner_client,
        };
        cache.start_background_if_in_runtime();
        cache
    }
}

impl<Client> RegionCache<Client> {
    /// Wire a read-only [`StoreLiveness`](crate::store::StoreLiveness) handle so
    /// [`RegionCacheCore::check_entry_ttl`] and [`RegionCacheCore::gc_round`] mark cached regions
    /// referencing unreachable stores with `needExpireAfterTTL`.
    pub(crate) fn set_store_liveness(&self, liveness: LivenessChecker) {
        *self
            .core
            .store_liveness
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(liveness);
    }

    /// Register a callback invoked with superseded or tombstoned store addresses so callers (such
    /// as `PdRpcClient`) can drop stale KV connection entries cleanly.
    pub(crate) fn set_stale_addr_invalidator(&self, invalidator: StaleAddrInvalidator) {
        *self
            .core
            .stale_addr_invalidator
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(invalidator);
    }

    // go: client-go locate.bgRunner.shutdown L2
    /// Stop background expired-region GC and store refresh loops promptly.
    // go: client-go locate.RegionCache.Close L2
    pub(crate) fn shutdown(&self) {
        let _guard = self
            .core
            .bg_control_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut ctrl = *self.core.bg_control_tx.borrow();
        if ctrl.stopped {
            return;
        }
        ctrl.stopped = true;
        ctrl.generation = ctrl.generation.wrapping_add(1);
        self.core.bg_control_tx.send_replace(ctrl);
    }

    fn start_background_if_in_runtime(&self) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.spawn_background_on_handle(&handle);
        }
    }

    /// Start (or restart) background expired-region GC and store refresh loops on `handle`.
    pub(crate) fn set_runtime(&self, handle: tokio::runtime::Handle) {
        self.spawn_background_on_handle(&handle);
    }

    // go: client-go locate.bgRunner.schedule L2
    // go: client-go locate.bgRunner.scheduleWithTrigger L3
    fn spawn_background_on_handle(&self, handle: &tokio::runtime::Handle) {
        let gc_enabled = !self.core.gc_interval.is_zero() && self.core.gc_limit > 0;
        let store_refresh_enabled = !self.core.store_refresh_interval.is_zero();
        if !gc_enabled && !store_refresh_enabled {
            return;
        }
        let _guard = self
            .core
            .bg_control_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut ctrl = *self.core.bg_control_tx.borrow();
        if ctrl.stopped {
            return;
        }
        ctrl.generation = ctrl.generation.wrapping_add(1);
        let generation = ctrl.generation;
        self.core.bg_control_tx.send_replace(ctrl);

        if gc_enabled {
            let weak = Arc::downgrade(&self.core);
            let control_rx = self.core.bg_control_tx.subscribe();
            let interval = self.core.gc_interval;
            let limit = self.core.gc_limit;
            handle.spawn(run_gc_loop(weak, control_rx, generation, interval, limit));
        }
        if store_refresh_enabled {
            let weak = Arc::downgrade(&self.core);
            let control_rx = self.core.bg_control_tx.subscribe();
            let interval = self.core.store_refresh_interval;
            handle.spawn(run_store_refresh_loop(
                weak, control_rx, generation, interval,
            ));
        }
        RegionCacheCore::schedule_region_snap_rebuild_on(&self.core, handle);
    }

    /// Return all non-tombstone TiKV stores currently cached in `RegionCache`'s in-memory
    /// `store_cache` (0 PD RPCs), sorted by `store.id`.
    ///
    /// ### Exact membership and comparison with `client-go` `RegionCache.GetStoresByType(TiKV)`
    ///
    /// In `client-go` (`internal/locate/region_cache.go:2061-2065`), `GetStoresByType(TiKV)`
    /// filters cached stores by `s.getResolveState() == resolved && s.StoreType() == TiKV`.
    /// Unlike `client-go`, `client-rust`'s `RegionCache` does not store a 4-state `resolveState`
    /// (`unresolved` / `resolved` / `needCheck` / `tombstone`) on each store entry; instead:
    /// - **`unresolved`** entries never enter `store_cache` (`apply_store_entry_locked` rejects
    ///   non-tombstone metadata with an empty address), and empty-address entries are filtered out
    ///   here as well;
    /// - **`needCheck`** corresponds in `client-rust` to [`RegionCache::invalidate_store_cache`],
    ///   which removes the store from `store_cache` until it is re-fetched from PD, so invalidated
    ///   stores are likewise excluded;
    /// - **`tombstone`** entries (`StoreState::Tombstone` or `NodeState::Removed`) are retained in
    ///   `store_cache` for epoch tracking and excluded here via `is_valid_tikv_store`;
    /// - **Engine filter**: stores labeled `engine=tiflash` or `engine=tiflash_compute` are
    ///   excluded via `is_valid_tikv_store`;
    /// - **`StoreState::Up` and `StoreState::Offline`** TiKV stores with non-empty addresses are
    ///   both included (matching `client-go`, where `initByStoreMeta` marks both `Up` and
    ///   `Offline` stores `resolved`).
    ///
    /// Before any region/store lookup or background `store_refresh_round` populates `store_cache`,
    /// this returns an empty `Vec` without issuing any PD RPC.
    // go: client-go locate.RegionCache.GetStoresByType L2
    pub(crate) async fn get_cached_tikv_stores(&self) -> Vec<metapb::Store> {
        let snap = self.core.store_read_snap.load();
        let mut stores: Vec<metapb::Store> = snap
            .values()
            .filter(|store| is_valid_tikv_store(store) && !store.address.is_empty())
            .map(|store| (**store).clone())
            .collect();
        stores.sort_by_key(|s| s.id);
        stores
    }

    #[cfg(test)]
    async fn run_gc_round_for_test(&self, cursor: &mut Key, limit: usize) -> usize {
        let evicted = self.core.gc_round(cursor, limit).await;
        if evicted > 0 {
            RegionCacheCore::schedule_region_snap_rebuild(&self.core);
        }
        evicted
    }

    #[cfg(test)]
    fn store_epoch_for_test(&self, store_id: StoreId) -> u32 {
        self.core
            .store_tracks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&store_id)
            .map_or(0, |t| t.epoch.load(Ordering::Acquire))
    }

    #[cfg(test)]
    async fn region_need_expire_after_ttl_for_test(&self, ver_id: &RegionVerId) -> Option<bool> {
        self.core
            .region_cache
            .read()
            .await
            .ver_id_to_region
            .get(ver_id)
            .map(|entry| entry.need_expire_after_ttl())
    }
}

// go: client-go locate.bgRunner.closed L2
async fn wait_next_bg_tick(
    control_rx: &mut watch::Receiver<BgControl>,
    generation: u64,
    interval: Duration,
) -> bool {
    {
        let ctrl = *control_rx.borrow_and_update();
        if ctrl.stopped || ctrl.generation != generation {
            return false;
        }
    }
    tokio::select! {
        biased;
        changed = control_rx.changed() => {
            if changed.is_err() {
                return false;
            }
            let ctrl = *control_rx.borrow_and_update();
            !ctrl.stopped && ctrl.generation == generation
        }
        _ = tokio::time::sleep(interval) => {
            let ctrl = *control_rx.borrow();
            !ctrl.stopped && ctrl.generation == generation
        }
    }
}

// go: client-go locate.RegionCache.gcRoundFunc L2
async fn run_gc_loop(
    weak: Weak<RegionCacheCore>,
    mut control_rx: watch::Receiver<BgControl>,
    generation: u64,
    interval: Duration,
    limit: usize,
) {
    let mut cursor = Key::EMPTY;
    while wait_next_bg_tick(&mut control_rx, generation, interval).await {
        let Some(core) = weak.upgrade() else {
            return;
        };
        if core.gc_round(&mut cursor, limit).await > 0 {
            RegionCacheCore::schedule_region_snap_rebuild(&core);
        }
    }
}

// go: client-go locate.storeCacheUpdater.tick L2
async fn run_store_refresh_loop(
    weak: Weak<RegionCacheCore>,
    mut control_rx: watch::Receiver<BgControl>,
    generation: u64,
    interval: Duration,
) {
    while wait_next_bg_tick(&mut control_rx, generation, interval).await {
        let Some(core) = weak.upgrade() else {
            return;
        };
        tokio::select! {
            biased;
            _ = control_rx.changed() => {
                let ctrl = *control_rx.borrow_and_update();
                if ctrl.stopped || ctrl.generation != generation {
                    return;
                }
            }
            () = core.store_refresh_round() => {}
        }
    }
}

impl<C: RetryClientTrait> RegionCache<C> {
    // Retrieve cache entry by key. If there's no entry or its idle TTL expired, query PD and
    // update cache.
    // go: client-go locate.RegionCache.LocateKey L2
    // go: client-go locate.SortedRegions.SearchByKey L2
    // go: client-go locate.RegionCache.searchCachedRegionByKey L2
    pub async fn get_region_by_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let mut bo = Backoff::time_budget(DEFAULT_PD_RPC_BACKOFF_MS).start();
        self.locate_key(key, &mut bo).await
    }

    /// [`get_region_by_key`](Self::get_region_by_key), waiting for an unavailable PD on `bo`.
    pub async fn locate_key(&self, key: &Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
        if let Some(region) = self.cached_region_by_key(key).await {
            return Ok(region);
        }
        self.load_region_by_key(key.clone(), bo).await
    }

    async fn cached_region_by_key(&self, key: &Key) -> Option<RegionWithLeader> {
        let key_bytes: &[u8] = key.into();
        let mut need_slow_path = true;
        {
            let snap_guard = self.core.region_read_snap.load();
            if let Some(snap) = snap_guard.as_ref() {
                match snap.find_by_key(key_bytes) {
                    Some(entry) if !entry.is_invalidated() => {
                        if self.core.check_entry_ttl(entry) {
                            return Some(entry.region.clone());
                        }
                        need_slow_path = false;
                    }
                    Some(_) => {
                        // Entry was invalidated/replaced concurrently; re-check authoritative map.
                    }
                    None => {
                        need_slow_path = self.core.is_snap_dirty(snap);
                    }
                }
            }
        }
        if need_slow_path {
            let hit = {
                let region_cache_guard = self.core.region_cache.read().await;
                region_cache_guard
                    .key_to_ver_id
                    .range::<Key, _>(..=key)
                    .next_back()
                    .and_then(|(_, candidate_ver_id)| {
                        let entry = region_cache_guard.ver_id_to_region.get(candidate_ver_id)?;
                        if entry.region.contains(key) && self.core.check_entry_ttl(entry) {
                            Some(entry.region.clone())
                        } else {
                            None
                        }
                    })
            };
            RegionCacheCore::schedule_region_snap_rebuild(&self.core);
            if let Some(region) = hit {
                return Some(region);
            }
        }
        None
    }

    /// Retrieve cache entry covering `key` as an exclusive/inclusive end key `(start_key, end_key]`.
    ///
    /// On a cache miss or expired TTL, queries PD via `get_region` and falls back to
    /// `get_prev_region` when `key` matches a region boundary
    /// (`reg.start_key == key && !key.is_empty()`), matching client-go `RegionCache.LocateEndKey`.
    // go: client-go locate.RegionCache.LocateEndKey L2
    pub async fn get_region_by_end_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let mut bo = Backoff::time_budget(DEFAULT_PD_RPC_BACKOFF_MS).start();
        self.locate_end_key(key, &mut bo).await
    }

    /// [`get_region_by_end_key`](Self::get_region_by_end_key), waiting for an unavailable PD on
    /// `bo`.
    pub async fn locate_end_key(&self, key: &Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
        let key_bytes: &[u8] = key.into();
        let mut need_slow_path = true;
        {
            let snap_guard = self.core.region_read_snap.load();
            if let Some(snap) = snap_guard.as_ref() {
                match snap.find_by_end_key(key_bytes) {
                    Some(entry) if !entry.is_invalidated() => {
                        if self.core.check_entry_ttl(entry) {
                            return Ok(entry.region.clone());
                        }
                        need_slow_path = false;
                    }
                    Some(_) => {}
                    None => {
                        need_slow_path = self.core.is_snap_dirty(snap);
                    }
                }
            }
        }
        if need_slow_path {
            let hit = {
                let region_cache_guard = self.core.region_cache.read().await;
                let candidate = if key.is_empty() {
                    region_cache_guard.key_to_ver_id.iter().next_back()
                } else {
                    region_cache_guard
                        .key_to_ver_id
                        .range::<Key, _>(..key)
                        .next_back()
                };

                candidate.and_then(|(_, candidate_ver_id)| {
                    let entry = region_cache_guard.ver_id_to_region.get(candidate_ver_id)?;
                    if entry.region.contains_by_end(key) && self.core.check_entry_ttl(entry) {
                        Some(entry.region.clone())
                    } else {
                        None
                    }
                })
            };
            RegionCacheCore::schedule_region_snap_rebuild(&self.core);
            if let Some(region) = hit {
                return Ok(region);
            }
        }
        self.load_region_by_end_key(key.clone(), bo).await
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
        {
            let snap_guard = self.core.region_read_snap.load();
            if let Some(snap) = snap_guard.as_ref() {
                match snap.ver_id_to_region.get(ver_id) {
                    Some(entry) if !entry.is_invalidated() => {
                        return self
                            .core
                            .check_entry_ttl(entry)
                            .then(|| entry.region.clone());
                    }
                    Some(_) => {}
                    None if !self.core.is_snap_dirty(snap) => return None,
                    None => {}
                }
            }
        }
        let guard = self.core.region_cache.read().await;
        guard
            .ver_id_to_region
            .get(ver_id)
            .filter(|entry| self.core.check_entry_ttl(entry))
            .map(|entry| entry.region.clone())
    }

    // Retrieve cache entry by RegionId. If there's no entry or its idle TTL expired, query PD and
    // update cache.
    // go: client-go locate.RegionCache.searchCachedRegionByID L2
    // go: client-go locate.RegionCache.LocateRegionByID L2
    pub async fn get_region_by_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        for _ in 0..=MAX_RETRY_WAITING_CONCURRENT_REQUEST {
            let mut need_slow_path = true;
            {
                let snap_guard = self.core.region_read_snap.load();
                if let Some(snap) = snap_guard.as_ref() {
                    match snap.id_to_region.get(&id) {
                        Some(entry) if !entry.is_invalidated() => {
                            if self.core.check_entry_ttl(entry) {
                                return Ok(entry.region.clone());
                            }
                            need_slow_path = false;
                        }
                        Some(_) => {}
                        None => {
                            need_slow_path = self.core.is_snap_dirty(snap);
                        }
                    }
                }
            }

            if need_slow_path {
                let hit = {
                    let guard = self.core.region_cache.read().await;
                    guard
                        .id_to_ver_id
                        .get(&id)
                        .and_then(|ver_id| guard.ver_id_to_region.get(ver_id))
                        .filter(|entry| self.core.check_entry_ttl(entry))
                        .map(|entry| entry.region.clone())
                };
                RegionCacheCore::schedule_region_snap_rebuild(&self.core);
                if let Some(region) = hit {
                    return Ok(region);
                }
            }

            // Check concurrent singleflight requests on miss.
            let notify = {
                let map = self
                    .core
                    .on_my_way_id
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.get(&id).cloned()
            };
            if let Some(notify) = notify {
                let mut notified = Box::pin(notify.notified());
                notified.as_mut().enable();
                // Re-check whether the in-flight request already completed and removed itself
                // before `enable()` registered us; if so, loop and observe the updated cache.
                let still_in_flight = {
                    let map = self
                        .core
                        .on_my_way_id
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    map.get(&id).is_some_and(|n| Arc::ptr_eq(n, &notify))
                };
                if still_in_flight {
                    notified.await;
                }
                continue;
            } else {
                return self.read_through_region_by_id(id).await;
            }
        }
        Err(Error::StringError(format!(
            "Concurrent PD requests failed for {MAX_RETRY_WAITING_CONCURRENT_REQUEST} times"
        )))
    }

    // go: client-go locate.RegionCache.getStoreAddr L2
    // go: client-go locate.storeCacheImpl.get L2
    pub async fn get_store_by_id(&self, id: StoreId) -> Result<Arc<Store>> {
        let store = self.core.store_read_snap.load().get(&id).cloned();
        match store {
            Some(store) => Ok(store),
            None => self.read_through_store_by_id(id).await,
        }
    }

    // go: client-go locate.Store.GetLabels L2
    /// Return cached labels for `id`, loading store metadata from PD on cache miss.
    pub async fn get_store_labels(&self, id: StoreId) -> Result<Vec<metapb::StoreLabel>> {
        if let Some(labels) = self
            .core
            .store_read_snap
            .load()
            .get(&id)
            .map(|store| store.labels.clone())
        {
            return Ok(labels);
        }
        Ok(self.read_through_store_by_id(id).await?.labels.clone())
    }

    /// Retries a foreground PD metadata RPC under `BackoffType::PdRpc` (`BoPDRPC`,
    /// `DEFAULT_PD_RPC_BACKOFF_MS`) so transient PD leader elections recover cleanly across all
    /// callers (lock resolution, `CopSender`, raw client, etc.) and persistent PD outages exhaust
    /// as `Error::BackoffExhausted { kind: BackoffType::PdRpc, .. }`.
    // go: client-go locate.RegionCache.loadRegion L2
    async fn retry_pd_rpc<T, F, Fut>(&self, op: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mut bo = Backoff::time_budget(DEFAULT_PD_RPC_BACKOFF_MS).start();
        self.retry_pd_rpc_on(&mut bo, op).await
    }

    async fn retry_pd_rpc_on<T, F, Fut>(&self, bo: &mut Backoff, mut op: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        loop {
            match op().await {
                Ok(v) => return Ok(v),
                Err(err) if err.is_pd_rpc_error() => {
                    bo.backoff(BackoffType::PdRpc, err).await?;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Force read through (query from PD) and update cache
    // go: client-go locate.RegionCache.findRegionByKey L2
    async fn load_region_by_key(&self, key: Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
        let key_bytes: Vec<u8> = key.into();
        let region = self
            .retry_pd_rpc_on(bo, || {
                timed_load(
                    RegionCacheOp::GetRegionWhenMiss,
                    self.inner_client.clone().get_region(key_bytes.clone()),
                )
            })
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
    async fn load_region_by_end_key(&self, key: Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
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
                let region = self
                    .retry_pd_rpc_on(bo, || {
                        timed_load(
                            RegionCacheOp::GetRegionWhenMiss,
                            self.inner_client.clone().get_region(cursor.clone()),
                        )
                    })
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

        let key_bytes: Vec<u8> = key.into();
        let region = self
            .retry_pd_rpc_on(bo, || {
                timed_load(
                    RegionCacheOp::GetRegionWhenMiss,
                    self.inner_client.clone().get_region(key_bytes.clone()),
                )
            })
            .await?;
        let region = if !region.region.start_key.is_empty()
            && region.region.start_key.as_slice() == key_bytes.as_slice()
        {
            self.retry_pd_rpc_on(bo, || {
                timed_load(
                    RegionCacheOp::GetRegionWhenMiss,
                    self.inner_client.clone().get_prev_region(key_bytes.clone()),
                )
            })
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
            let mut map = self
                .core
                .on_my_way_id
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(id, notify.clone());
        }

        let result = self
            .retry_pd_rpc(|| {
                timed_load(
                    RegionCacheOp::GetRegionById,
                    self.inner_client.clone().get_region_by_id(id),
                )
            })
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
            let mut map = self
                .core
                .on_my_way_id
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            notify.notify_waiters();
            map.remove(&id);
        }

        result
    }

    // go: client-go locate.Store.initResolve L2
    async fn read_through_store_by_id(&self, id: StoreId) -> Result<Arc<Store>> {
        let mut bo = Backoff::time_budget(DEFAULT_PD_RPC_BACKOFF_MS).start();
        let store = loop {
            match timed_load(
                RegionCacheOp::GetStore,
                self.inner_client.clone().get_store(id),
            )
            .await
            {
                Ok(Some(store)) => break Arc::new(store),
                Ok(None) => break Arc::new(removed_store_stub(id)),
                Err(err) if err.is_pd_rpc_error() && !is_store_not_found_error(&err) => {
                    bo.backoff(BackoffType::PdRpc, err).await?;
                }
                Err(err) => return Err(err),
            }
        };
        self.core
            .apply_store_updates(vec![store.clone()], true)
            .await;
        Ok(store)
    }

    // go: client-go locate.RegionCache.insertRegionToCache L2
    pub async fn add_region(&self, region: RegionWithLeader) {
        let ttl_ms = self.core.next_ttl_ms(self.core.now_ms());
        {
            let mut cache = self.core.region_cache.write().await;
            cache.insert_region(region, false, ttl_ms, &self.core.store_tracks);
            self.core.invalidate_region_read_snap_locked();
        }
        RegionCacheCore::schedule_region_snap_rebuild(&self.core);
    }

    // go: client-go locate.RegionCache.UpdateLeader L2
    pub async fn update_leader(
        &self,
        ver_id: crate::region::RegionVerId,
        leader: metapb::Peer,
    ) -> Result<()> {
        let updated = {
            let mut cache = self.core.region_cache.write().await;
            if let Some(old_entry) = cache.ver_id_to_region.get(&ver_id).cloned() {
                let store_id = leader.store_id;
                let mut updated_region = old_entry.region.clone();
                updated_region.switch_peer(Some(leader));
                let new_entry = Arc::new(old_entry.clone_with_updated_region(
                    updated_region,
                    Some((store_id, &self.core.store_tracks)),
                ));
                old_entry.mark_invalidated();
                cache
                    .ver_id_to_region
                    .insert(ver_id.clone(), Arc::clone(&new_entry));
                cache.record_delta(SnapDelta::Upsert(new_entry));
                self.core.invalidate_region_read_snap_locked();
                debug!(region:? = ver_id; "updated cached region leader");
                true
            } else {
                false
            }
        };
        if updated {
            RegionCacheCore::schedule_region_snap_rebuild(&self.core);
        }

        Ok(())
    }

    // go: client-go locate.RegionCache.InvalidateCachedRegionWithReason L3
    // go: client-go locate.RegionCache.InvalidateCachedRegion L2
    pub async fn invalidate_region_cache(&self, ver_id: crate::region::RegionVerId) {
        {
            let mut cache = self.core.region_cache.write().await;
            cache.invalidate_region(&ver_id);
            self.core.invalidate_region_read_snap_locked();
        }
        RegionCacheCore::schedule_region_snap_rebuild(&self.core);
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
        // go: client-go locate.IsFakeRegionError L2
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
        {
            let mut cache = self.core.region_cache.write().await;
            // TODO(youjiali1995): new regions inherit old region's buckets now. Maybe we should make
            // EpochNotMatch error carry buckets information. Can it bring much overhead?
            let buckets = cache
                .ver_id_to_region
                .get(&ver_id)
                .and_then(|entry| entry.region.buckets.clone());
            cache.invalidate_region(&ver_id);
            for mut region in new_regions {
                region.buckets = buckets.clone();
                let ttl_ms = self.core.next_ttl_ms(now_ms);
                cache.insert_region(region, true, ttl_ms, &self.core.store_tracks);
            }
            self.core.invalidate_region_read_snap_locked();
        }
        RegionCacheCore::schedule_region_snap_rebuild(&self.core);
        EpochNotMatchOutcome::Updated
    }

    /// OnBucketVersionNotMatch removes the old buckets meta if the version is stale.
    ///
    /// `keys` are stored as TiKV sent them: client-go's codecs do not decode
    /// `BucketVersionNotMatch.keys` (`codecV1.decodeRegionError`,
    /// internal/apicodec/codec_v1.go:181-201).
    // go: client-go locate.RegionCache.OnBucketVersionNotMatch L2
    pub(crate) async fn on_bucket_version_not_match(
        &self,
        ver_id: &RegionVerId,
        version: u64,
        keys: Vec<Vec<u8>>,
    ) {
        let updated = {
            let mut cache = self.core.region_cache.write().await;
            let Some(old_entry) = cache.ver_id_to_region.get(ver_id).cloned() else {
                return;
            };
            if old_entry
                .region
                .buckets
                .as_ref()
                .is_none_or(|b| b.version < version)
            {
                let mut updated_region = old_entry.region.clone();
                updated_region.buckets = Some(Arc::new(metapb::Buckets {
                    version,
                    keys,
                    region_id: ver_id.id,
                    ..Default::default()
                }));
                let new_entry = Arc::new(old_entry.clone_with_updated_region(updated_region, None));
                old_entry.mark_invalidated();
                cache
                    .ver_id_to_region
                    .insert(ver_id.clone(), Arc::clone(&new_entry));
                cache.record_delta(SnapDelta::Upsert(new_entry));
                self.core.invalidate_region_read_snap_locked();
                true
            } else {
                false
            }
        };
        if updated {
            RegionCacheCore::schedule_region_snap_rebuild(&self.core);
        }
    }

    /// UpdateBucketsIfNeeded queries PD to update the buckets of the region in the cache if
    /// the latestBucketsVer is newer than the cached one.
    ///
    /// As in client-go the reload runs in the background (a task on the current Tokio runtime
    /// in place of a goroutine) with its own 20 s backoff budget, and is not deduplicated.
    // go: client-go locate.RegionCache.UpdateBucketsIfNeeded L2
    pub(crate) async fn update_buckets_if_needed(&self, ver_id: &RegionVerId, latest_ver: u64)
    where
        C: 'static,
    {
        let buckets_ver = {
            let mut slow = true;
            let mut found = None;
            {
                let snap_guard = self.core.region_read_snap.load();
                if let Some(snap) = snap_guard.as_ref() {
                    match snap.ver_id_to_region.get(ver_id) {
                        Some(entry) if !entry.is_invalidated() => {
                            found = Some(entry.region.bucket_version());
                            slow = false;
                        }
                        Some(_) => {}
                        None if !self.core.is_snap_dirty(snap) => return,
                        None => {}
                    }
                }
            }
            if slow {
                let cache = self.core.region_cache.read().await;
                found = cache
                    .ver_id_to_region
                    .get(ver_id)
                    .map(|entry| entry.region.bucket_version());
            }
            let Some(v) = found else {
                return;
            };
            v
        };
        if buckets_ver >= latest_ver {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        // TODO(youjiali1995): use singleflight.
        let core = Arc::clone(&self.core);
        let client = Arc::clone(&self.inner_client);
        let ver_id = ver_id.clone();
        handle.spawn(async move {
            let mut bo = Backoff::time_budget(DEFAULT_PD_RPC_BACKOFF_MS).start();
            let region = loop {
                match timed_load(
                    RegionCacheOp::GetRegionById,
                    client.clone().get_region_by_id(ver_id.id),
                )
                .await
                {
                    Ok(region) => break region,
                    Err(err) if err.is_pd_rpc_error() => {
                        if let Err(err) = bo.backoff(BackoffType::PdRpc, err).await {
                            log_update_buckets_failed(&ver_id, buckets_ver, latest_ver, &err);
                            return;
                        }
                    }
                    Err(err) => {
                        log_update_buckets_failed(&ver_id, buckets_ver, latest_ver, &err);
                        return;
                    }
                }
            };
            let ttl_ms = core.next_ttl_ms(core.now_ms());
            {
                let mut cache = core.region_cache.write().await;
                cache.insert_region(region, false, ttl_ms, &core.store_tracks);
                core.invalidate_region_read_snap_locked();
            }
            RegionCacheCore::schedule_region_snap_rebuild(&core);
        });
    }

    // go: client-go locate.storeCacheImpl.markStoreNeedCheck L3
    pub async fn invalidate_store_cache(&self, store_id: StoreId) -> Option<Arc<Store>> {
        let mut cache = self.core.store_cache.write().await;
        let removed = cache.remove(&store_id);
        if removed.is_some() {
            self.core.publish_store_read_snap_locked(&cache);
            debug!(store_id = store_id; "invalidated store cache entry");
        }
        removed
    }

    // go: client-go locate.RegionCache.GetAllStores L3
    // go: client-go locate.RegionCache.GetStoresByType L3
    pub async fn read_through_all_stores(&self) -> Result<Vec<Store>> {
        let all_stores = self
            .retry_pd_rpc(|| self.inner_client.clone().get_all_stores())
            .await?;
        self.core
            .apply_store_updates(all_stores.iter().cloned().map(Arc::new).collect(), false)
            .await;
        Ok(all_stores
            .into_iter()
            .filter(is_valid_tikv_store)
            .collect::<Vec<_>>())
    }

    // go: client-go locate.RegionCache.tryFindRegionByKey L2
    async fn try_find_cached_region_by_key(
        &self,
        key: &[u8],
        need_leader: bool,
    ) -> Option<RegionWithLeader> {
        {
            let snap_guard = self.core.region_read_snap.load();
            if let Some(snap) = snap_guard.as_ref() {
                match snap.find_by_key(key) {
                    Some(entry) if !entry.is_invalidated() => {
                        return ((!need_leader || has_leader(&entry.region))
                            && self.core.check_entry_ttl(entry))
                        .then(|| entry.region.clone());
                    }
                    Some(_) => {}
                    None if !self.core.is_snap_dirty(snap) => return None,
                    None => {}
                }
            }
        }
        let guard = self.core.region_cache.read().await;
        guard
            .key_to_ver_id
            .range::<[u8], _>((std::ops::Bound::Unbounded, std::ops::Bound::Included(key)))
            .next_back()
            .and_then(|(_, candidate_ver_id)| {
                let entry = guard.ver_id_to_region.get(candidate_ver_id)?;
                if entry.region.contains_bytes(key)
                    && (!need_leader || has_leader(&entry.region))
                    && self.core.check_entry_ttl(entry)
                {
                    Some(entry.region.clone())
                } else {
                    None
                }
            })
    }

    /// Scan contiguous cached regions starting from `start_key` (which must match a cached region
    /// start key) up to `end_key` (empty = `+inf`), stopping on TTL expiry, missing leader when
    /// `need_leader` is set, or any uncached hole.
    // go: client-go locate.RegionCache.scanRegionsFromCache L2
    // go: client-go locate.SortedRegions.AscendGreaterOrEqual L2
    pub(crate) async fn scan_regions_from_cache(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
        need_leader: bool,
    ) -> Vec<RegionWithLeader> {
        if limit == 0 {
            return Vec::new();
        }
        {
            let snap_guard = self.core.region_read_snap.load();
            if let Some(snap) = snap_guard.as_ref() {
                let mut regions = Vec::new();
                let mut last_start_key = start_key;
                let mut saw_stale = false;
                for entry in snap.slice_from(start_key) {
                    let region_start = entry.region.start_key_bytes();
                    if !end_key.is_empty() && region_start >= end_key {
                        break;
                    }
                    if entry.is_invalidated() {
                        saw_stale = true;
                        break;
                    }
                    if !self.core.check_entry_ttl(entry) {
                        break;
                    }
                    if need_leader && !has_leader(&entry.region) {
                        break;
                    }
                    if !entry.region.contains_bytes(last_start_key) {
                        if self.core.is_snap_dirty(snap) {
                            saw_stale = true;
                        }
                        break;
                    }
                    last_start_key = entry.region.end_key_bytes();
                    regions.push(entry.region.clone());
                    if regions.len() >= limit || last_start_key.is_empty() {
                        break;
                    }
                }
                if !saw_stale
                    && (!self.core.is_snap_dirty(snap)
                        || regions.len() >= limit
                        || last_start_key.is_empty()
                        || (!end_key.is_empty() && last_start_key >= end_key))
                {
                    return regions;
                }
            }
        }
        let guard = self.core.region_cache.read().await;
        let mut regions = Vec::new();
        let mut last_start_key = start_key;
        for (region_start, ver_id) in guard.key_to_ver_id.range::<[u8], _>((
            std::ops::Bound::Included(start_key),
            std::ops::Bound::Unbounded,
        )) {
            if !end_key.is_empty() && &region_start[..] >= end_key {
                break;
            }
            let Some(entry) = guard.ver_id_to_region.get(ver_id) else {
                break;
            };
            if !self.core.check_entry_ttl(entry) {
                break;
            }
            if need_leader && !has_leader(&entry.region) {
                break;
            }
            if !entry.region.contains_bytes(last_start_key) {
                break;
            }
            last_start_key = entry.region.end_key_bytes();
            regions.push(entry.region.clone());
            if regions.len() >= limit || last_start_key.is_empty() {
                break;
            }
        }
        regions
    }

    /// Scan up to `limit` regions from PD starting at `start_key` within `[start_key, end_key)`.
    // go: client-go locate.RegionCache.scanRegions L2
    pub(crate) async fn scan_regions(
        &self,
        mut bo: Option<&mut Backoff>,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: i32,
        need_leader: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let expected_range = [pdpb::KeyRange {
            start_key: start_key.clone(),
            end_key: end_key.clone(),
        }];
        loop {
            let rpc_res = timed_load(
                RegionCacheOp::ScanRegions,
                self.inner_client
                    .clone()
                    .scan_regions(start_key.clone(), end_key.clone(), limit),
            )
            .await;
            let regions = match rpc_res {
                Ok(regions) => regions,
                Err(err) if is_unimplemented_error(&err) => return Err(err),
                Err(err) => {
                    backoff_pd_rpc(&mut bo, err).await?;
                    continue;
                }
            };

            match validate_scan_batch("ScanRegions", &expected_range, regions, limit, need_leader)?
            {
                ScanValidation::Ok(valid_regions) => return Ok(valid_regions),
                ScanValidation::Retry(err) => {
                    backoff_pd_rpc(&mut bo, err).await?;
                }
            }
        }
    }

    /// Batch scan up to `limit` regions from PD covering `key_ranges`, automatically falling back
    /// to [`Self::scan_regions`] when PD returns `Unimplemented`.
    // go: client-go locate.RegionCache.batchScanRegions L2
    pub(crate) async fn batch_scan_regions(
        &self,
        mut bo: Option<&mut Backoff>,
        key_ranges: Vec<pdpb::KeyRange>,
        limit: i32,
        opts: BatchLoadOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        if limit == 0 || key_ranges.is_empty() {
            return Ok(Vec::new());
        }
        loop {
            let start = std::time::Instant::now();
            let rpc_res = self
                .inner_client
                .clone()
                .batch_scan_regions(
                    key_ranges.clone(),
                    limit,
                    opts.contain_all_key_range,
                    opts.need_buckets,
                )
                .await;
            let regions = match rpc_res {
                Ok(regions) => {
                    metrics::region_cache(RegionCacheOp::BatchScanRegions, true);
                    metrics::load_region(RegionCacheOp::BatchScanRegions, start.elapsed());
                    regions
                }
                Err(err) if is_unimplemented_error(&err) => {
                    return self
                        .batch_scan_regions_fallback(bo, key_ranges, limit, opts)
                        .await;
                }
                Err(err) => {
                    metrics::region_cache(RegionCacheOp::BatchScanRegions, false);
                    backoff_pd_rpc(&mut bo, err).await?;
                    continue;
                }
            };

            match validate_scan_batch(
                "BatchScanRegions",
                &key_ranges,
                regions,
                limit,
                opts.need_leader,
            )? {
                ScanValidation::Ok(valid_regions) => return Ok(valid_regions),
                ScanValidation::Retry(err) => {
                    backoff_pd_rpc(&mut bo, err).await?;
                }
            }
        }
    }

    // go: client-go locate.RegionCache.batchScanRegionsFallback L2
    async fn batch_scan_regions_fallback(
        &self,
        mut bo: Option<&mut Backoff>,
        key_ranges: Vec<pdpb::KeyRange>,
        mut limit: i32,
        opts: BatchLoadOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        warn!(
            range_num = key_ranges.len(),
            limit = limit;
            "batch scan regions fallback to scan regions"
        );
        let mut res = Vec::with_capacity(key_ranges.len());
        let mut last_region: Option<RegionWithLeader> = None;
        for mut key_range in key_ranges {
            if let Some(ref last) = last_region {
                let end_key = &last.region.end_key;
                if end_key.is_empty() {
                    break;
                }
                if !key_range.end_key.is_empty()
                    && end_key.as_slice() >= key_range.end_key.as_slice()
                {
                    continue;
                }
                if end_key.as_slice() > key_range.start_key.as_slice() {
                    key_range.start_key = end_key.clone();
                }
            }
            let regions = self
                .scan_regions(
                    bo.as_deref_mut(),
                    key_range.start_key,
                    key_range.end_key,
                    limit,
                    opts.need_leader,
                )
                .await?;
            if let Some(last) = regions.last() {
                last_region = Some(last.clone());
            }
            let count = regions.len() as i32;
            res.extend(regions);
            if limit > 0 {
                if count >= limit {
                    return Ok(res);
                }
                limit -= count;
            }
        }
        Ok(res)
    }

    /// Batch load up to `count` regions covering `[start_key, end_key)` via `ScanRegions` and
    /// insert them into the cache under a single write-lock acquisition.
    // go: client-go locate.RegionCache.BatchLoadRegionsWithKeyRange L2
    pub(crate) async fn batch_load_regions_with_key_range(
        &self,
        bo: Option<&mut Backoff>,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        count: i32,
        need_leader: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        let mut regions = self
            .scan_regions(bo, start_key, end_key, count, need_leader)
            .await?;
        self.insert_regions_batch(&mut regions).await;
        Ok(regions)
    }

    /// Batch load up to `count` regions covering `key_ranges` via `BatchScanRegions` (falling
    /// back to `ScanRegions` on `Unimplemented`) and insert them under a single write lock.
    // go: client-go locate.RegionCache.BatchLoadRegionsWithKeyRanges L2
    pub(crate) async fn batch_load_regions_with_key_ranges(
        &self,
        bo: Option<&mut Backoff>,
        key_ranges: Vec<pdpb::KeyRange>,
        count: i32,
        opts: BatchLoadOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        if key_ranges.is_empty() || count == 0 {
            return Ok(Vec::new());
        }
        let mut regions = self.batch_scan_regions(bo, key_ranges, count, opts).await?;
        self.insert_regions_batch(&mut regions).await;
        Ok(regions)
    }

    /// List and cache all regions overlapping `[start_key, end_key)` (empty `end_key` = `+inf`),
    /// paginating in batches of [`DEFAULT_REGIONS_PER_BATCH`].
    // go: client-go locate.RegionCache.LoadRegionsInKeyRange L2
    pub(crate) async fn load_regions_in_key_range(
        &self,
        mut bo: Option<&mut Backoff>,
        mut start_key: Vec<u8>,
        end_key: Vec<u8>,
        need_leader: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        let end_k = Key::from(end_key.clone());
        let mut regions = Vec::new();
        loop {
            let batch = self
                .batch_load_regions_with_key_range(
                    bo.as_deref_mut(),
                    start_key.clone(),
                    end_key.clone(),
                    DEFAULT_REGIONS_PER_BATCH,
                    need_leader,
                )
                .await?;
            let Some(last) = batch.last().cloned() else {
                break;
            };
            let covered_end = last.contains_by_end(&end_k) || last.region.end_key.is_empty();
            let next_start = last.region.end_key.clone();
            regions.extend(batch);
            if covered_end {
                break;
            }
            if next_start <= start_key {
                return Err(internal_err!(
                    "PD returned non-advancing end_key in load_regions_in_key_range"
                ));
            }
            start_key = next_start;
        }
        Ok(regions)
    }

    /// Load up to `count` regions starting at `start_key` and return the last region's `end_key`.
    // go: client-go locate.RegionCache.BatchLoadRegionsFromKey L1
    #[cfg(test)]
    pub(crate) async fn batch_load_regions_from_key(
        &self,
        start_key: Vec<u8>,
        count: i32,
    ) -> Result<Vec<u8>> {
        let regions = self
            .batch_load_regions_with_key_range(None, start_key, Vec::new(), count, false)
            .await?;
        Ok(regions
            .last()
            .map(|r| r.region.end_key.clone())
            .unwrap_or_default())
    }

    /// Locate a single batch (up to `limit`) of regions starting at `start_key` up to `end_key`
    /// (`empty` = `+inf`), serving contiguous valid cache hits with 0 PD RPCs and falling back to
    /// `batch_load_regions_with_key_ranges` on a cache miss.
    // go: client-go locate.RegionCache.LocateKeyRange L2
    pub(crate) async fn locate_key_range_batch(
        &self,
        bo: Option<&mut Backoff>,
        start_key: &[u8],
        end_key: &[u8],
        limit: i32,
    ) -> Result<Vec<RegionWithLeader>> {
        let limit = limit.max(1);
        if let Some(first) = self.try_find_cached_region_by_key(start_key, false).await {
            if (!end_key.is_empty() && start_key >= end_key)
                || first.contains_by_end_bytes(end_key)
                || first.region.end_key.is_empty()
                || limit == 1
            {
                return Ok(vec![first]);
            }
            let more = self
                .scan_regions_from_cache(
                    first.end_key_bytes(),
                    end_key,
                    (limit as usize) - 1,
                    false,
                )
                .await;
            let mut cached = Vec::with_capacity(1 + more.len());
            cached.push(first);
            cached.extend(more);
            return Ok(cached);
        }

        let batch = self
            .batch_load_regions_with_key_ranges(
                bo,
                vec![pdpb::KeyRange {
                    start_key: start_key.to_vec(),
                    end_key: end_key.to_vec(),
                }],
                limit,
                BatchLoadOptions::default(),
            )
            .await?;
        if !end_key.is_empty() && start_key >= end_key {
            return Ok(batch.into_iter().take(1).collect());
        }
        Ok(batch)
    }

    /// Locate all regions covering `ranges` in key order, using cached TTL-valid entries when
    /// available and batch-loading only missing sub-ranges from PD.
    // go: client-go locate.RegionCache.BatchLocateKeyRanges L2
    pub(crate) async fn batch_locate_key_ranges<K: AsRef<[u8]> + Sync>(
        &self,
        mut bo: Option<&mut Backoff>,
        ranges: &[(K, K)],
        opts: BatchLoadOptions,
    ) -> Result<Vec<RegionWithLeader>> {
        enum RangeCursor<'a> {
            Borrowed(&'a [u8]),
            RegionEnd(Arc<metapb::Region>),
        }

        impl RangeCursor<'_> {
            fn as_bytes(&self) -> &[u8] {
                match self {
                    Self::Borrowed(bytes) => bytes,
                    Self::RegionEnd(region) => &region.end_key,
                }
            }
        }

        if ranges.is_empty() {
            return Ok(Vec::new());
        }

        let mut uncached_ranges: Vec<pdpb::KeyRange> = Vec::new();
        let mut cached_regions: Vec<RegionWithLeader> = Vec::with_capacity(ranges.len());
        let mut last_region: Option<RegionWithLeader> = None;

        for (start, end) in ranges {
            let (start, end) = (start.as_ref(), end.as_ref());
            if !end.is_empty() && start >= end {
                continue;
            }
            let mut cur_start = RangeCursor::Borrowed(start);

            if let Some(ref last) = last_region {
                if last.contains_by_end_bytes(end) {
                    continue;
                }
                if last.contains_bytes(cur_start.as_bytes()) {
                    if last.region.end_key.is_empty() {
                        continue;
                    }
                    cur_start = RangeCursor::RegionEnd(Arc::clone(&last.region));
                }
            }

            let Some(first) = self
                .try_find_cached_region_by_key(cur_start.as_bytes(), opts.need_leader)
                .await
            else {
                last_region = None;
                uncached_ranges.push(pdpb::KeyRange {
                    start_key: cur_start.as_bytes().to_vec(),
                    end_key: end.to_vec(),
                });
                continue;
            };

            let done = first.contains_by_end_bytes(end) || first.region.end_key.is_empty();
            cur_start = RangeCursor::RegionEnd(Arc::clone(&first.region));
            cached_regions.push(first.clone());
            last_region = Some(first);
            if done {
                continue;
            }

            let mut contains_all = false;
            'cache_scan: loop {
                let batch_in_cache = self
                    .scan_regions_from_cache(
                        cur_start.as_bytes(),
                        end,
                        DEFAULT_REGIONS_PER_BATCH as usize,
                        opts.need_leader,
                    )
                    .await;
                let batch_len = batch_in_cache.len();
                for r in batch_in_cache {
                    if !r.contains_bytes(cur_start.as_bytes()) {
                        break 'cache_scan;
                    }
                    let finished = r.contains_by_end_bytes(end) || r.region.end_key.is_empty();
                    cur_start = RangeCursor::RegionEnd(Arc::clone(&r.region));
                    cached_regions.push(r.clone());
                    last_region = Some(r);
                    if finished {
                        contains_all = true;
                        break 'cache_scan;
                    }
                }
                if batch_len < DEFAULT_REGIONS_PER_BATCH as usize {
                    break;
                }
            }
            if !contains_all {
                uncached_ranges.push(pdpb::KeyRange {
                    start_key: cur_start.as_bytes().to_vec(),
                    end_key: end.to_vec(),
                });
            }
        }

        if uncached_ranges.is_empty() {
            return Ok(cached_regions);
        }

        let size_hint = cached_regions.len() + uncached_ranges.len();
        let mut merger = BatchLocateRangesMerger::new(cached_regions, size_hint);

        while !uncached_ranges.is_empty() {
            let prev_len = uncached_ranges.len();
            let prev_first_start = uncached_ranges[0].start_key.clone();
            let to_be_sent: Vec<pdpb::KeyRange> = uncached_ranges
                .iter()
                .take(MAX_RANGES_PER_BATCH)
                .cloned()
                .collect();

            let loaded = self
                .batch_load_regions_with_key_ranges(
                    bo.as_deref_mut(),
                    to_be_sent,
                    DEFAULT_REGIONS_PER_BATCH,
                    opts,
                )
                .await?;
            let Some(last_loaded_end) = loaded.last().map(|r| r.region.end_key.clone()) else {
                return Err(internal_err!(
                    "batch_load_regions_with_key_ranges returned empty without error"
                ));
            };
            if !last_loaded_end.is_empty() && last_loaded_end <= prev_first_start {
                return Err(internal_err!(
                    "PD returned non-advancing region in batch_locate_key_ranges"
                ));
            }
            for r in loaded {
                merger.append_region(r);
            }
            uncached_ranges = ranges_after_key(uncached_ranges, &last_loaded_end);
            if uncached_ranges.len() == prev_len
                && !uncached_ranges.is_empty()
                && uncached_ranges[0].start_key <= prev_first_start
            {
                return Err(internal_err!(
                    "batch_locate_key_ranges made no forward progress across uncached ranges"
                ));
            }
        }

        Ok(merger.build())
    }

    /// Inserts `regions` under one write lock. Each inserted region takes the buckets it was
    /// cached with (possibly inherited from the region it replaced), as client-go's loaded
    /// `*Region` does: its `KeyLocation.Buckets` is read after `insertRegionToCache`.
    // go: client-go locate.regionIndexMu.insertRegionToCache L2
    async fn insert_regions_batch(&self, regions: &mut [RegionWithLeader]) {
        if regions.is_empty() {
            return;
        }
        let now_ms = self.core.now_ms();
        {
            let mut cache = self.core.region_cache.write().await;
            for region in regions {
                let ttl_ms = self.core.next_ttl_ms(now_ms);
                if let Some(buckets) =
                    cache.insert_region(region.clone(), false, ttl_ms, &self.core.store_tracks)
                {
                    region.buckets = buckets;
                }
            }
            self.core.invalidate_region_read_snap_locked();
        }
        RegionCacheCore::schedule_region_snap_rebuild(&self.core);
    }
}

enum ScanValidation {
    Ok(Vec<RegionWithLeader>),
    Retry(Error),
}

fn validate_scan_batch(
    op_name: &str,
    expected_ranges: &[pdpb::KeyRange],
    regions: Vec<RegionWithLeader>,
    limit: i32,
    need_leader: bool,
) -> Result<ScanValidation> {
    if regions.is_empty() {
        return Ok(ScanValidation::Retry(internal_err!(
            "PD returned no region from {}, range_num: {}, limit: {}",
            op_name,
            expected_ranges.len(),
            limit
        )));
    }
    validate_monotonic_region_bounds(&regions)?;
    if regions_have_gap_in_ranges(expected_ranges, &regions, limit) {
        return Ok(ScanValidation::Retry(internal_err!(
            "PD returned regions with gaps from {}, range_num: {}, limit: {}",
            op_name,
            expected_ranges.len(),
            limit
        )));
    }
    let valid_regions = handle_region_infos(regions, need_leader);
    if valid_regions.is_empty() {
        return Ok(ScanValidation::Retry(internal_err!(
            "all returned regions from {} have no leaders, limit: {}",
            op_name,
            limit
        )));
    }
    Ok(ScanValidation::Ok(valid_regions))
}

async fn backoff_pd_rpc(bo: &mut Option<&mut Backoff>, err: Error) -> Result<()> {
    match bo.as_deref_mut() {
        Some(backoff) => backoff.backoff(BackoffType::PdRpc, err).await,
        None => Err(err),
    }
}

fn has_leader(region: &RegionWithLeader) -> bool {
    region
        .leader
        .as_ref()
        .is_some_and(|p| p.id != 0 || p.store_id != 0)
}

// go: client-go locate.RegionCache.handleRegionInfos L2
fn handle_region_infos(regions: Vec<RegionWithLeader>, need_leader: bool) -> Vec<RegionWithLeader> {
    if !need_leader {
        return regions;
    }
    regions.into_iter().filter(has_leader).collect()
}

fn validate_monotonic_region_bounds(regions: &[RegionWithLeader]) -> Result<()> {
    for (idx, r) in regions.iter().enumerate() {
        if r.region.region_epoch.is_none() {
            return Err(internal_err!(
                "PD returned region {} without region_epoch",
                r.id()
            ));
        }
        if !r.region.end_key.is_empty() && r.region.start_key >= r.region.end_key {
            return Err(internal_err!(
                "PD returned region {} with non-advancing key bounds",
                r.id()
            ));
        }
        if idx > 0 {
            let prev = &regions[idx - 1].region;
            if prev.end_key.is_empty() {
                return Err(internal_err!(
                    "PD returned region {} after unbounded tail region {}",
                    r.id(),
                    prev.id
                ));
            }
            if r.region.start_key < prev.end_key {
                return Err(internal_err!(
                    "PD returned out-of-order regions ({} after {})",
                    r.id(),
                    prev.id
                ));
            }
        }
    }
    Ok(())
}

// go: client-go locate.regionsHaveGapInRanges L1
pub(crate) fn regions_have_gap_in_ranges(
    ranges: &[pdpb::KeyRange],
    regions: &[RegionWithLeader],
    limit: i32,
) -> bool {
    if ranges.is_empty() {
        return false;
    }
    if regions.is_empty() {
        return true;
    }
    // Ensure the first returned region actually reaches the first requested start key.
    if !regions[0].region.end_key.is_empty()
        && regions[0].region.end_key.as_slice() <= ranges[0].start_key.as_slice()
    {
        return true;
    }
    let mut check_idx = 0usize;
    let mut check_key: &[u8] = ranges[0].start_key.as_slice();
    for r in regions {
        if r.region.region_epoch.is_none() {
            return true;
        }
        if r.region.start_key.as_slice() > check_key {
            return true;
        }
        if r.region.end_key.is_empty() {
            return false;
        }
        check_key = r.region.end_key.as_slice();
        while !ranges[check_idx].end_key.is_empty()
            && check_key >= ranges[check_idx].end_key.as_slice()
        {
            check_idx += 1;
            if check_idx == ranges.len() {
                return false;
            }
        }
        if check_key < ranges[check_idx].start_key.as_slice() {
            check_key = ranges[check_idx].start_key.as_slice();
        }
    }
    if limit > 0 && regions.len() == limit as usize {
        return false;
    }
    if check_idx < ranges.len() - 1 {
        return true;
    }
    if check_key.is_empty() {
        return false;
    } else if ranges[check_idx].end_key.is_empty() {
        return true;
    }
    check_key < ranges[check_idx].end_key.as_slice()
}

// go: client-go locate.rangesAfterKey L1
pub(crate) fn ranges_after_key(
    mut key_ranges: Vec<pdpb::KeyRange>,
    split_key: &[u8],
) -> Vec<pdpb::KeyRange> {
    if key_ranges.is_empty() {
        return Vec::new();
    }
    let last_end = &key_ranges[key_ranges.len() - 1].end_key;
    if split_key.is_empty() || (!last_end.is_empty() && split_key >= last_end.as_slice()) {
        return Vec::new();
    }
    let n =
        key_ranges.partition_point(|r| !r.end_key.is_empty() && r.end_key.as_slice() <= split_key);
    key_ranges.drain(..n);
    if !key_ranges.is_empty() && split_key > key_ranges[0].start_key.as_slice() {
        key_ranges[0].start_key = split_key.to_vec();
    }
    key_ranges
}

// go: client-go locate.batchLocateRangesMerger L2
struct BatchLocateRangesMerger {
    last_end_key: Option<Vec<u8>>,
    cached_idx: usize,
    cached_regions: Vec<RegionWithLeader>,
    merged_regions: Vec<RegionWithLeader>,
}

impl BatchLocateRangesMerger {
    // go: client-go locate.newBatchLocateRegionMerger L2
    fn new(cached_regions: Vec<RegionWithLeader>, size_hint: usize) -> Self {
        Self {
            last_end_key: None,
            cached_idx: 0,
            cached_regions,
            merged_regions: Vec::with_capacity(size_hint),
        }
    }

    // go: client-go locate.batchLocateRangesMerger.appendRegion L2
    fn append_region(&mut self, uncached_region: RegionWithLeader) {
        let start_key = &uncached_region.region.start_key;
        let end_key = uncached_region.region.end_key.clone();

        if start_key.is_empty()
            || self
                .last_end_key
                .as_ref()
                .is_some_and(|last| last.as_slice() >= start_key.as_slice())
        {
            self.merged_regions.push(uncached_region);
        } else {
            while self.cached_idx < self.cached_regions.len() {
                let cached = &self.cached_regions[self.cached_idx];
                let cached_end = &cached.region.end_key;
                if self.last_end_key.as_ref().is_some_and(|last| {
                    !cached_end.is_empty() && last.as_slice() >= cached_end.as_slice()
                }) {
                    self.cached_idx += 1;
                    continue;
                }
                if cached.region.start_key.as_slice() >= start_key.as_slice() {
                    break;
                }
                self.merged_regions.push(cached.clone());
                self.cached_idx += 1;
            }
            self.merged_regions.push(uncached_region);
        }

        if end_key.is_empty() {
            self.cached_idx = self.cached_regions.len();
        } else {
            self.last_end_key = Some(end_key);
        }
    }

    // go: client-go locate.batchLocateRangesMerger.build L2
    fn build(mut self) -> Vec<RegionWithLeader> {
        while self.cached_idx < self.cached_regions.len() {
            let cached = &self.cached_regions[self.cached_idx];
            let cached_end = &cached.region.end_key;
            if self.last_end_key.as_ref().is_some_and(|last| {
                !cached_end.is_empty() && last.as_slice() >= cached_end.as_slice()
            }) {
                self.cached_idx += 1;
                continue;
            }
            self.merged_regions.push(cached.clone());
            self.cached_idx += 1;
        }
        self.merged_regions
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
    if store_is_tombstone(store) {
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
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::Arc;

    use async_trait::async_trait;
    use tokio::sync::Mutex;

    use super::ranges_after_key;
    use super::regions_have_gap_in_ranges;
    use super::BatchLoadOptions;
    use super::BatchLocateRangesMerger;
    use super::CachedRegion;
    use super::EpochNotMatchOutcome;
    use super::RegionCache;
    use super::SortedRegions;
    use super::StoreTracksMap;
    use super::DEFAULT_REGIONS_PER_BATCH;
    use super::MAX_RANGES_PER_BATCH;
    use crate::backoff::Backoff;
    use crate::common::Error;
    use crate::metrics::BackoffType;
    use crate::pd::RetryClientTrait;
    use crate::proto::keyspacepb;
    use crate::proto::metapb::RegionEpoch;
    use crate::proto::metapb::{self};
    use crate::proto::pdpb;
    use crate::region::RegionId;
    use crate::region::RegionWithLeader;
    use crate::region::StoreId;
    use crate::region_cache::is_valid_tikv_store;
    use crate::store::Liveness;
    use crate::store::StoreLiveness;
    use crate::Key;
    use crate::Result;

    type ScanCallRecord = (Vec<u8>, Vec<u8>, i32);
    type ScanHook =
        Box<dyn Fn(usize, &[u8], &[u8], i32) -> Result<Vec<RegionWithLeader>> + Send + Sync>;
    type BatchScanHook = Box<
        dyn Fn(usize, &[pdpb::KeyRange], i32, bool, bool) -> Result<Vec<RegionWithLeader>>
            + Send
            + Sync,
    >;
    type AllStoresHook = Box<dyn Fn(usize) -> Result<Vec<metapb::Store>> + Send + Sync>;
    type GetStoreHook = Box<dyn Fn(usize, StoreId) -> Result<Option<metapb::Store>> + Send + Sync>;

    #[derive(Default)]
    struct MockRetryClient {
        pub regions: Mutex<HashMap<RegionId, RegionWithLeader>>,
        pub stores: Mutex<HashMap<StoreId, metapb::Store>>,
        pub get_region_count: AtomicU64,
        pub get_prev_region_count: AtomicU64,
        pub get_store_count: AtomicU64,
        pub get_all_stores_count: AtomicU64,
        pub scan_regions_count: AtomicU64,
        pub batch_scan_regions_count: AtomicU64,
        pub unimplemented_batch_scan: AtomicBool,
        pub use_grpc_unimplemented: AtomicBool,
        pub last_batch_ranges: std::sync::Mutex<Vec<Vec<pdpb::KeyRange>>>,
        pub last_scan_calls: std::sync::Mutex<Vec<ScanCallRecord>>,
        pub scan_hook: Mutex<Option<ScanHook>>,
        pub batch_scan_hook: Mutex<Option<BatchScanHook>>,
        pub all_stores_hook: Mutex<Option<AllStoresHook>>,
        pub get_store_hook: Mutex<Option<GetStoreHook>>,
    }

    fn scan_mock_regions_map(
        map: &HashMap<RegionId, RegionWithLeader>,
        start_key: &[u8],
        end_key: &[u8],
        limit: i32,
    ) -> Vec<RegionWithLeader> {
        let mut sorted: Vec<RegionWithLeader> = map.values().cloned().collect();
        sorted.sort_by(|a, b| a.region.start_key.cmp(&b.region.start_key));
        let mut out = Vec::new();
        for r in sorted {
            let r_end = &r.region.end_key;
            if !r_end.is_empty() && r_end.as_slice() <= start_key {
                continue;
            }
            if !end_key.is_empty() && r.region.start_key.as_slice() >= end_key {
                break;
            }
            out.push(r);
            if limit > 0 && out.len() >= limit as usize {
                break;
            }
        }
        out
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

        async fn scan_regions(
            self: Arc<Self>,
            start_key: Vec<u8>,
            end_key: Vec<u8>,
            limit: i32,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            let call_idx = self.scan_regions_count.fetch_add(1, SeqCst) as usize;
            self.last_scan_calls
                .lock()
                .unwrap()
                .push((start_key.clone(), end_key.clone(), limit));
            if let Some(hook) = self.scan_hook.lock().await.as_ref() {
                return hook(call_idx, &start_key, &end_key, limit);
            }
            let guard = self.regions.lock().await;
            Ok(scan_mock_regions_map(&guard, &start_key, &end_key, limit))
        }

        async fn batch_scan_regions(
            self: Arc<Self>,
            ranges: Vec<pdpb::KeyRange>,
            limit: i32,
            contain_all_key_range: bool,
            need_buckets: bool,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            let call_idx = self.batch_scan_regions_count.fetch_add(1, SeqCst) as usize;
            self.last_batch_ranges.lock().unwrap().push(ranges.clone());
            if self.unimplemented_batch_scan.load(SeqCst) {
                return Err(if self.use_grpc_unimplemented.load(SeqCst) {
                    Error::GrpcAPI(tonic::Status::unimplemented(
                        "BatchScanRegions unimplemented",
                    ))
                } else {
                    Error::Unimplemented
                });
            }
            if let Some(hook) = self.batch_scan_hook.lock().await.as_ref() {
                return hook(
                    call_idx,
                    &ranges,
                    limit,
                    contain_all_key_range,
                    need_buckets,
                );
            }
            let guard = self.regions.lock().await;
            let mut out: Vec<RegionWithLeader> = Vec::new();
            for r in &ranges {
                let rem = if limit > 0 {
                    let left = limit - out.len() as i32;
                    if left <= 0 {
                        break;
                    }
                    left
                } else {
                    limit
                };
                for reg in scan_mock_regions_map(&guard, &r.start_key, &r.end_key, rem) {
                    if out.last().is_none_or(|prev| prev.ver_id() != reg.ver_id()) {
                        out.push(reg);
                    }
                }
            }
            Ok(out)
        }

        async fn get_store(
            self: Arc<Self>,
            id: crate::region::StoreId,
        ) -> Result<Option<crate::proto::metapb::Store>> {
            let call_idx = self.get_store_count.fetch_add(1, SeqCst) as usize;
            if let Some(hook) = self.get_store_hook.lock().await.as_ref() {
                return hook(call_idx, id);
            }
            self.stores
                .lock()
                .await
                .get(&id)
                .cloned()
                .map(Some)
                .ok_or_else(|| Error::StringError("MockRetryClient: store not found".to_owned()))
        }

        async fn get_all_stores(self: Arc<Self>) -> Result<Vec<crate::proto::metapb::Store>> {
            let call_idx = self.get_all_stores_count.fetch_add(1, SeqCst) as usize;
            if let Some(hook) = self.all_stores_hook.lock().await.as_ref() {
                return hook(call_idx);
            }
            Ok(self.stores.lock().await.values().cloned().collect())
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<crate::proto::pdpb::Timestamp> {
            todo!()
        }

        async fn get_timestamp_silent(self: Arc<Self>) -> Result<crate::proto::pdpb::Timestamp> {
            todo!()
        }

        async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
            todo!()
        }

        async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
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
            RegionWithLeader::new(
                metapb::Region {
                    id: 1,
                    end_key: vec![100],
                    region_epoch: Some(RegionEpoch::default()),
                    ..Default::default()
                },
                Some(metapb::Peer {
                    store_id: 1,
                    ..Default::default()
                }),
            ),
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
            RegionWithLeader::new(
                metapb::Region {
                    id: 1,
                    start_key: vec![],
                    end_key: vec![100],
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 0,
                        version: 0,
                    }),
                    ..Default::default()
                },
                Some(metapb::Peer {
                    store_id: 1,
                    ..Default::default()
                }),
            ),
        );
        retry_client.regions.lock().await.insert(
            2,
            RegionWithLeader::new(
                metapb::Region {
                    id: 2,
                    start_key: vec![101],
                    end_key: vec![],
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 0,
                        version: 0,
                    }),
                    ..Default::default()
                },
                Some(metapb::Peer {
                    store_id: 2,
                    ..Default::default()
                }),
            ),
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
            ) -> Result<Option<metapb::Store>> {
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

            async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
                unreachable!()
            }

            async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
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
        let merged = RegionWithLeader::new(
            metapb::Region {
                id: 471,
                start_key: vec![],
                end_key: vec![20],
                region_epoch: Some(RegionEpoch {
                    conf_ver: 0,
                    version: 1,
                }),
                ..Default::default()
            },
            None,
        );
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
        RegionWithLeader::new(
            metapb::Region {
                id,
                start_key,
                end_key,
                region_epoch: Some(RegionEpoch {
                    conf_ver: 0,
                    version: 0,
                }),
                ..Default::default()
            },
            None,
        )
    }

    fn sorted_regions(start_keys: &[Vec<u8>]) -> SortedRegions {
        let tracks = StoreTracksMap::default();
        SortedRegions::new(
            start_keys
                .iter()
                .enumerate()
                .map(|(i, start)| {
                    let end = start_keys.get(i + 1).cloned().unwrap_or_default();
                    let region = region(i as RegionId + 1, start.clone(), end);
                    Arc::new(CachedRegion::new(region, i64::MAX, &tracks))
                })
                .collect(),
        )
    }

    #[test]
    fn sorted_regions_compare_whole_keys_when_heads_are_equal() {
        let long = |tail: &[u8]| [&[7; 32], tail].concat();
        let starts = [
            vec![],
            // The head cannot tell these from each other: it is padded with zeros.
            vec![1],
            vec![1, 0],
            vec![1, 0, 0],
            long(&[]),
            long(&[0]),
            long(&[5]),
            long(&[5, 1]),
        ];
        let sorted = sorted_regions(&starts);
        for (i, start) in starts.iter().enumerate() {
            assert_eq!(sorted.count_starting_before(start, false), i);
            assert_eq!(sorted.count_starting_before(start, true), i + 1);
        }
        assert_eq!(sorted.count_starting_before(&long(&[4, 9]), true), 6);
        assert_eq!(sorted.count_starting_before(&[8], true), 8);
        assert_eq!(sorted_regions(&[]).count_starting_before(&[8], true), 0);
    }

    proptest::proptest! {
        /// Few byte values and lengths around the size of the head make equal heads frequent.
        #[test]
        fn sorted_regions_find_what_a_search_over_the_keys_finds(
            starts in proptest::collection::btree_set(key_with_common_prefix(), 0..40),
            keys in proptest::collection::vec(key_with_common_prefix(), 1..40),
        ) {
            let starts = starts.into_iter().collect::<Vec<_>>();
            let sorted = sorted_regions(&starts);
            for key in starts.iter().chain(&keys) {
                proptest::prop_assert_eq!(
                    sorted.count_starting_before(key, false),
                    starts.partition_point(|start| start < key)
                );
                proptest::prop_assert_eq!(
                    sorted.count_starting_before(key, true),
                    starts.partition_point(|start| start <= key)
                );
            }
        }
    }

    fn key_with_common_prefix() -> impl proptest::strategy::Strategy<Value = Vec<u8>> {
        use proptest::strategy::Strategy;

        let tail = proptest::collection::vec(proptest::sample::select(vec![0, 1, 255]), 0..5);
        (0..34_usize, tail).prop_map(|(prefix, tail)| [vec![1; prefix], tail].concat())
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
        assert_eq!(
            default_cfg.store_refresh_interval,
            std::time::Duration::from_secs(10)
        );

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
                store_refresh_interval: std::time::Duration::ZERO,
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
                ..Default::default()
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
                store_refresh_interval: std::time::Duration::ZERO,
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
            store_refresh_interval: std::time::Duration::from_millis(20),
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

    fn key_u64(v: u64) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }

    fn region_with_ver(
        id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        ver: u64,
        leader_store: Option<u64>,
    ) -> RegionWithLeader {
        let leader = leader_store.map(|store_id| metapb::Peer {
            id: id * 10 + store_id,
            store_id,
            ..Default::default()
        });
        let peers = leader.iter().cloned().collect();
        RegionWithLeader::new(
            metapb::Region {
                id,
                start_key,
                end_key,
                region_epoch: Some(RegionEpoch {
                    conf_ver: 1,
                    version: ver,
                }),
                peers,
                ..Default::default()
            },
            leader,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn test_batch_locate_key_ranges_cold_warm_partial_and_ttl_expiry() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let cache = RegionCache::with_config(
            retry_client.clone(),
            super::RegionCacheConfig {
                ttl: std::time::Duration::from_secs(10),
                jitter: std::time::Duration::ZERO,
                gc_interval: std::time::Duration::ZERO,
                gc_limit: 50,
                store_refresh_interval: std::time::Duration::ZERO,
            },
        );
        // Regions: [0,10), [10,20), ..., [60,70), [70, +inf)
        {
            let mut map = retry_client.regions.lock().await;
            for i in 0..8u64 {
                let start = if i == 0 { vec![] } else { vec![(i * 10) as u8] };
                let end = if i == 7 {
                    vec![]
                } else {
                    vec![((i + 1) * 10) as u8]
                };
                map.insert(i + 1, region(i + 1, start, end));
            }
        }

        // 1. Cold cache multi-range -> 1 BatchScanRegions RPC, 0 get_region RPCs.
        let query = vec![(vec![5], vec![25]), (vec![45], vec![75])];
        let locs = cache
            .batch_locate_key_ranges(None, &query, BatchLoadOptions::default())
            .await?;
        assert_eq!(
            locs.iter().map(|r| r.id()).collect::<Vec<_>>(),
            vec![1, 2, 3, 5, 6, 7, 8]
        );
        assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 1);
        assert_eq!(retry_client.scan_regions_count.load(SeqCst), 0);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        assert_eq!(
            retry_client.last_batch_ranges.lock().unwrap()[0],
            vec![
                pdpb::KeyRange {
                    start_key: vec![5],
                    end_key: vec![25],
                },
                pdpb::KeyRange {
                    start_key: vec![45],
                    end_key: vec![75],
                },
            ]
        );

        // 2. Warm repeat & point lookup hit cache with 0 PD RPCs.
        let locs_warm = cache
            .batch_locate_key_ranges(None, &query, BatchLoadOptions::default())
            .await?;
        assert_eq!(
            locs_warm.iter().map(|r| r.id()).collect::<Vec<_>>(),
            vec![1, 2, 3, 5, 6, 7, 8]
        );
        assert_eq!(cache.get_region_by_key(&vec![15].into()).await?.id(), 2);
        assert_eq!(cache.get_region_by_key(&vec![65].into()).await?.id(), 7);
        assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 1);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);

        // 3. Partial cache miss via invalidation of middle region 6 ([50, 60)):
        // only [50, 75) is uncached ([45, 50) hits region 5, then hole at 50 triggers scan of [50, 75)).
        cache
            .invalidate_region_cache(locs[4].ver_id()) // region 6
            .await;
        retry_client.last_batch_ranges.lock().unwrap().clear();
        let locs_partial = cache
            .batch_locate_key_ranges(None, &query, BatchLoadOptions::default())
            .await?;
        assert_eq!(
            locs_partial.iter().map(|r| r.id()).collect::<Vec<_>>(),
            vec![1, 2, 3, 5, 6, 7, 8]
        );
        assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 2);
        assert_eq!(
            retry_client.last_batch_ranges.lock().unwrap()[0],
            vec![pdpb::KeyRange {
                start_key: vec![50],
                end_key: vec![75],
            }]
        );

        // 4. Partial cache miss via TTL expiry: advance 6s and refresh regions 1 and 8 (`[70, +inf)`),
        // then advance 5s more so middle regions 2..7 expire while tail region 8 stays valid.
        tokio::time::advance(std::time::Duration::from_secs(6)).await;
        assert_eq!(cache.get_region_by_key(&vec![1].into()).await?.id(), 1);
        assert_eq!(cache.get_region_by_key(&vec![71].into()).await?.id(), 8);
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        retry_client.last_batch_ranges.lock().unwrap().clear();
        let locs_after_ttl = cache
            .batch_locate_key_ranges(
                None,
                &[(vec![1], vec![25]), (vec![71], vec![])],
                BatchLoadOptions::default(),
            )
            .await?;
        assert_eq!(
            locs_after_ttl.iter().map(|r| r.id()).collect::<Vec<_>>(),
            vec![1, 2, 3, 8]
        );
        assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 3);
        assert_eq!(
            retry_client.last_batch_ranges.lock().unwrap()[0],
            vec![pdpb::KeyRange {
                start_key: vec![10],
                end_key: vec![25],
            }]
        );
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_batch_load_pagination_across_limit_and_tail_region() -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        // 300 regions: [0..1), [1..2), ..., [299, +inf) -> spans ceil(300/128) = 3 batches.
        {
            let mut map = retry_client.regions.lock().await;
            for i in 0..300u64 {
                let start = if i == 0 { vec![] } else { key_u64(i) };
                let end = if i == 299 { vec![] } else { key_u64(i + 1) };
                map.insert(i + 1, region(i + 1, start, end));
            }
        }
        let cache = RegionCache::new(retry_client.clone());

        // 1. `load_regions_in_key_range` paginates via `batch_load_regions_with_key_range`.
        let loaded = cache
            .load_regions_in_key_range(None, key_u64(0), vec![], false)
            .await?;
        assert_eq!(loaded.len(), 300);
        assert_eq!(retry_client.scan_regions_count.load(SeqCst), 3);
        assert_eq!(loaded[0].id(), 1);
        assert_eq!(loaded[299].id(), 300);
        assert!(loaded[299].region.end_key.is_empty());

        // All 300 regions are now cached -> subsequent batch_locate_key_ranges uses 0 PD RPCs.
        let cached = cache
            .batch_locate_key_ranges(None, &[(key_u64(0), vec![])], BatchLoadOptions::default())
            .await?;
        assert_eq!(cached.len(), 300);
        assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 0);
        assert_eq!(retry_client.scan_regions_count.load(SeqCst), 3);

        // 2. Cold `batch_locate_key_ranges` paginates 300 regions in 3 `BatchScanRegions` RPCs.
        let cache2 = RegionCache::new(retry_client.clone());
        retry_client.scan_regions_count.store(0, SeqCst);
        let located = cache2
            .batch_locate_key_ranges(None, &[(key_u64(0), vec![])], BatchLoadOptions::default())
            .await?;
        assert_eq!(located.len(), 300);
        assert_eq!(
            retry_client.batch_scan_regions_count.load(SeqCst),
            300_u64.div_ceil(DEFAULT_REGIONS_PER_BATCH as u64)
        );

        // 3. `batch_load_regions_from_key` returns exact `count`-th region end_key.
        let end_128 = cache2.batch_load_regions_from_key(key_u64(0), 128).await?;
        assert_eq!(end_128, key_u64(128));
        let end_tail = cache2
            .batch_load_regions_from_key(key_u64(250), 128)
            .await?;
        assert!(end_tail.is_empty());

        // 4. `MAX_RANGES_PER_BATCH` chunking: sending more than 16 * 128 single-byte disjoint
        // ranges in one `batch_locate_key_ranges` call caps each RPC to `<= MAX_RANGES_PER_BATCH`.
        let retry3 = Arc::new(MockRetryClient::default());
        let total_small = MAX_RANGES_PER_BATCH as u64 + 50;
        {
            let mut map = retry3.regions.lock().await;
            for i in 0..total_small {
                let start = if i == 0 { vec![] } else { key_u64(i * 2) };
                let end = if i + 1 == total_small {
                    vec![]
                } else {
                    key_u64((i + 1) * 2)
                };
                map.insert(i + 1, region(i + 1, start, end));
            }
        }
        let cache3 = RegionCache::new(retry3.clone());
        let many_ranges: Vec<(Vec<u8>, Vec<u8>)> = (0..total_small)
            .map(|i| (key_u64(i * 2), key_u64(i * 2 + 1)))
            .collect();
        let res3 = cache3
            .batch_locate_key_ranges(None, &many_ranges, BatchLoadOptions::default())
            .await?;
        assert_eq!(res3.len(), total_small as usize);
        assert!(retry3
            .last_batch_ranges
            .lock()
            .unwrap()
            .iter()
            .all(|batch| batch.len() <= MAX_RANGES_PER_BATCH));
        Ok(())
    }

    #[tokio::test]
    async fn test_batch_scan_regions_unimplemented_falls_back_to_scan_regions() -> Result<()> {
        for use_grpc in [false, true] {
            let retry_client = Arc::new(MockRetryClient::default());
            retry_client.unimplemented_batch_scan.store(true, SeqCst);
            retry_client.use_grpc_unimplemented.store(use_grpc, SeqCst);
            {
                let mut map = retry_client.regions.lock().await;
                // Wide region 1 spans [0, 30), covering multiple input sub-ranges; followed by [30, 50), [50, +inf)
                map.insert(1, region(1, vec![], vec![30]));
                map.insert(2, region(2, vec![30], vec![50]));
                map.insert(3, region(3, vec![50], vec![]));
            }
            let cache = RegionCache::new(retry_client.clone());
            // Range 1 [1, 10) returns region 1 [0, 30); Range 2 [15, 25) is already covered and
            // skipped; Range 3 [25, 60) trims start_key to [30] so no duplicate region 1 scan!
            let locs = cache
                .batch_locate_key_ranges(
                    None,
                    &[
                        (vec![1], vec![10]),
                        (vec![15], vec![25]),
                        (vec![25], vec![60]),
                    ],
                    BatchLoadOptions::default(),
                )
                .await?;
            assert_eq!(
                locs.iter().map(|r| r.id()).collect::<Vec<_>>(),
                vec![1, 2, 3]
            );
            assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 1);
            assert_eq!(retry_client.scan_regions_count.load(SeqCst), 2);
            assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
            let scan_calls = retry_client.last_scan_calls.lock().unwrap().clone();
            assert_eq!(
                scan_calls[0],
                (vec![1], vec![10], DEFAULT_REGIONS_PER_BATCH)
            );
            assert_eq!(
                scan_calls[1],
                (vec![30], vec![60], DEFAULT_REGIONS_PER_BATCH - 1)
            );

            // Repeat lookup hits cache with 0 PD RPCs.
            let locs2 = cache
                .batch_locate_key_ranges(None, &[(vec![1], vec![60])], BatchLoadOptions::default())
                .await?;
            assert_eq!(
                locs2.iter().map(|r| r.id()).collect::<Vec<_>>(),
                vec![1, 2, 3]
            );
            assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 1);
            assert_eq!(retry_client.scan_regions_count.load(SeqCst), 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_batch_load_overlap_eviction_stale_epoch_and_leader_preservation() -> Result<()> {
        // 1. Split: stale whole region 1 [0, 20) v1 evicted by batch-loaded [0, 10) v2 + [10, 20) v2.
        let retry_split = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(retry_split.clone());
        let whole_v1 = region_with_ver(1, vec![], vec![20], 1, Some(41));
        cache.add_region(whole_v1.clone()).await;

        let child_left_v2 = region_with_ver(1, vec![], vec![10], 2, Some(42));
        let child_right_v2 = region_with_ver(2, vec![10], vec![20], 2, Some(43));
        {
            let mut map = retry_split.regions.lock().await;
            map.insert(1, child_left_v2.clone());
            map.insert(2, child_right_v2.clone());
        }
        cache
            .batch_load_regions_with_key_ranges(
                None,
                vec![pdpb::KeyRange {
                    start_key: vec![],
                    end_key: vec![20],
                }],
                DEFAULT_REGIONS_PER_BATCH,
                BatchLoadOptions::default(),
            )
            .await?;
        assert!(cache
            .get_cached_region_by_ver_id(&whole_v1.ver_id())
            .await
            .is_none());
        assert_eq!(
            cache.get_region_by_key(&vec![5].into()).await?,
            child_left_v2
        );
        assert_eq!(
            cache.get_region_by_key(&vec![15].into()).await?,
            child_right_v2
        );

        // 2. Stale-epoch protection: PD batch response carrying older version 1 is rejected against
        // cached version 2, keeping both children intact.
        {
            let mut map = retry_split.regions.lock().await;
            map.clear();
            map.insert(1, whole_v1.clone());
        }
        cache
            .batch_load_regions_with_key_ranges(
                None,
                vec![pdpb::KeyRange {
                    start_key: vec![],
                    end_key: vec![20],
                }],
                DEFAULT_REGIONS_PER_BATCH,
                BatchLoadOptions::default(),
            )
            .await?;
        assert!(cache
            .get_cached_region_by_ver_id(&whole_v1.ver_id())
            .await
            .is_none());
        assert!(cache
            .get_cached_region_by_ver_id(&child_left_v2.ver_id())
            .await
            .is_some());
        assert!(cache
            .get_cached_region_by_ver_id(&child_right_v2.ver_id())
            .await
            .is_some());

        // 3. Leader preservation at identical RegionVerId when incoming batch entry has no leader.
        let no_leader_left = region_with_ver(1, vec![], vec![10], 2, None);
        {
            let mut map = retry_split.regions.lock().await;
            map.clear();
            map.insert(1, no_leader_left);
        }
        cache
            .batch_load_regions_with_key_ranges(
                None,
                vec![pdpb::KeyRange {
                    start_key: vec![],
                    end_key: vec![5],
                }],
                DEFAULT_REGIONS_PER_BATCH,
                BatchLoadOptions::default(),
            )
            .await?;
        assert_eq!(
            cache
                .get_cached_region_by_ver_id(&child_left_v2.ver_id())
                .await
                .unwrap()
                .leader,
            child_left_v2.leader
        );

        // 4. Merge: stale [0, 10) v2 + [10, +inf) v2 both evicted by merged [0, +inf) v3.
        let retry_merge = Arc::new(MockRetryClient::default());
        let cache_m = RegionCache::new(retry_merge.clone());
        let left_m = region_with_ver(10, vec![], vec![10], 2, Some(41));
        let right_m = region_with_ver(11, vec![10], vec![], 2, Some(42));
        cache_m.add_region(left_m.clone()).await;
        cache_m.add_region(right_m.clone()).await;

        let merged = region_with_ver(11, vec![], vec![], 3, Some(43));
        retry_merge.regions.lock().await.insert(11, merged.clone());
        cache_m
            .batch_load_regions_with_key_ranges(
                None,
                vec![pdpb::KeyRange {
                    start_key: vec![],
                    end_key: vec![],
                }],
                DEFAULT_REGIONS_PER_BATCH,
                BatchLoadOptions::default(),
            )
            .await?;
        assert!(cache_m
            .get_cached_region_by_ver_id(&left_m.ver_id())
            .await
            .is_none());
        assert!(cache_m
            .get_cached_region_by_ver_id(&right_m.ver_id())
            .await
            .is_none());
        assert_eq!(cache_m.get_region_by_key(&vec![5].into()).await?, merged);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_scan_guards_empty_non_advancing_gaps_and_leaders() {
        // 1. Empty, missing epoch, inverted bounds, region after unbounded tail, backwards order,
        // and non-advancing cursor all fail cleanly without looping.
        let bad_cases: Vec<Vec<RegionWithLeader>> = vec![
            vec![],
            vec![RegionWithLeader::new(
                metapb::Region {
                    id: 1,
                    start_key: vec![],
                    end_key: vec![],
                    region_epoch: None,
                    ..Default::default()
                },
                None,
            )],
            vec![region(1, vec![20], vec![10])],
            vec![region(1, vec![], vec![]), region(2, vec![10], vec![20])],
            vec![region(1, vec![], vec![20]), region(2, vec![10], vec![30])],
            // First region ends at [5] <= requested start [10].
            vec![region(1, vec![], vec![5])],
        ];
        for (idx, bad) in bad_cases.into_iter().enumerate() {
            let retry = Arc::new(MockRetryClient::default());
            *retry.batch_scan_hook.lock().await =
                Some(Box::new(move |_, _, _, _, _| Ok(bad.clone())));
            let cache = RegionCache::new(retry.clone());
            let err = cache
                .batch_locate_key_ranges(None, &[(vec![10], vec![30])], BatchLoadOptions::default())
                .await
                .unwrap_err();
            assert_eq!(
                retry.batch_scan_regions_count.load(SeqCst),
                1,
                "case {idx} must stop cleanly after 1 RPC, got err={err}"
            );
        }

        // 2. Uncovered prefix/hole retries with bo driven solely by backoff budget (no 3-retry cap).
        let retry_gap = Arc::new(MockRetryClient::default());
        *retry_gap.batch_scan_hook.lock().await = Some(Box::new(|call_idx, _, _, _, _| {
            if call_idx < 5 {
                // Gap: missing [10, 20) across 5 attempts (> old MAX_SCAN_GAP_RETRIES=3).
                Ok(vec![
                    region(1, vec![], vec![10]),
                    region(3, vec![20], vec![30]),
                ])
            } else {
                Ok(vec![
                    region(1, vec![], vec![10]),
                    region(2, vec![10], vec![20]),
                    region(3, vec![20], vec![30]),
                ])
            }
        }));
        let cache_gap = RegionCache::new(retry_gap.clone());
        let mut bo = Backoff::no_jitter_backoff(1, 10, 10);
        let recovered = cache_gap
            .batch_locate_key_ranges(
                Some(&mut bo),
                &[(vec![5], vec![25])],
                BatchLoadOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            recovered.iter().map(|r| r.id()).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(retry_gap.batch_scan_regions_count.load(SeqCst), 6);

        // Exhausting bo budget fails cleanly without infinite loop.
        let retry_stuck_gap = Arc::new(MockRetryClient::default());
        *retry_stuck_gap.batch_scan_hook.lock().await = Some(Box::new(|_, _, _, _, _| {
            Ok(vec![
                region(1, vec![], vec![10]),
                region(3, vec![20], vec![30]),
            ])
        }));
        let cache_stuck_gap = RegionCache::new(retry_stuck_gap.clone());
        let mut bo2 = Backoff::no_jitter_backoff(1, 10, 10);
        assert!(cache_stuck_gap
            .batch_locate_key_ranges(
                Some(&mut bo2),
                &[(vec![5], vec![25])],
                BatchLoadOptions::default(),
            )
            .await
            .is_err());
        assert_eq!(retry_stuck_gap.batch_scan_regions_count.load(SeqCst), 11);

        // 3. Leaderless region handling: allowed when `need_leader = false`, filtered / errored when `true`.
        let retry_leaderless = Arc::new(MockRetryClient::default());
        {
            let mut map = retry_leaderless.regions.lock().await;
            map.insert(1, region_with_ver(1, vec![], vec![10], 1, None));
            map.insert(2, region_with_ver(2, vec![10], vec![20], 1, Some(41)));
        }
        let cache_nl = RegionCache::new(retry_leaderless.clone());
        let res_no_need = cache_nl
            .batch_locate_key_ranges(None, &[(vec![1], vec![15])], BatchLoadOptions::default())
            .await
            .unwrap();
        assert_eq!(res_no_need.len(), 2);
        assert!(res_no_need[0].leader.is_none());

        // Calling with `need_leader = true` skips leaderless region 1 on cache lookup and rejects
        // all-leaderless PD responses cleanly.
        let retry_all_nl = Arc::new(MockRetryClient::default());
        retry_all_nl
            .regions
            .lock()
            .await
            .insert(1, region_with_ver(1, vec![], vec![10], 1, None));
        let cache_all_nl = RegionCache::new(retry_all_nl.clone());
        assert!(cache_all_nl
            .batch_locate_key_ranges(
                None,
                &[(vec![1], vec![5])],
                BatchLoadOptions {
                    need_leader: true,
                    ..Default::default()
                },
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn test_load_regions_in_key_range_drops_leaderless_regions() -> Result<()> {
        // need_leader = true (what PdRpcClient::load_regions_in_key_range passes, like client-go
        // scanRegions -> handleRegionInfos(..., true)): the leaderless region 2 is neither returned
        // nor cached.
        let retry = Arc::new(MockRetryClient::default());
        {
            let mut map = retry.regions.lock().await;
            map.insert(1, region_with_ver(1, vec![], vec![10], 1, Some(41)));
            map.insert(2, region_with_ver(2, vec![10], vec![20], 1, None));
            map.insert(3, region_with_ver(3, vec![20], vec![], 1, Some(41)));
        }
        let cache = RegionCache::new(retry.clone());
        let loaded = cache
            .load_regions_in_key_range(None, vec![], vec![], true)
            .await?;
        let ids: Vec<u64> = loaded.iter().map(|r| r.id()).collect();
        assert_eq!(ids, vec![1, 3]);
        assert!(cache
            .try_find_cached_region_by_key(&[15], false)
            .await
            .is_none());

        // need_leader = false keeps the leaderless region.
        let cache_any = RegionCache::new(retry.clone());
        let any = cache_any
            .load_regions_in_key_range(None, vec![], vec![], false)
            .await?;
        assert_eq!(any.len(), 3);

        // Every returned region leaderless: an error (retried under a backoff), never a result.
        let retry_all_nl = Arc::new(MockRetryClient::default());
        retry_all_nl
            .regions
            .lock()
            .await
            .insert(1, region_with_ver(1, vec![], vec![], 1, None));
        let cache_all_nl = RegionCache::new(retry_all_nl.clone());
        assert!(cache_all_nl
            .load_regions_in_key_range(None, vec![], vec![], true)
            .await
            .is_err());
        Ok(())
    }

    #[test]
    fn test_batch_locate_merger_ranges_after_key_and_gap_helpers() {
        let to_regions = |keys: &[&str]| -> Vec<RegionWithLeader> {
            keys.chunks_exact(2)
                .enumerate()
                .map(|(i, c)| {
                    region_with_ver(
                        i as u64 + 1,
                        c[0].as_bytes().to_vec(),
                        c[1].as_bytes().to_vec(),
                        1,
                        Some(41),
                    )
                })
                .collect()
        };
        let check_merge = |uncached: &[&str], cached: &[&str], expect: &[&str]| {
            let mut merger = BatchLocateRangesMerger::new(to_regions(cached), 0);
            for r in to_regions(uncached) {
                merger.append_region(r);
            }
            let got_regs = merger.build();
            let got: Vec<String> = got_regs
                .into_iter()
                .flat_map(|r| {
                    [
                        String::from_utf8(r.region.start_key.clone()).unwrap(),
                        String::from_utf8(r.region.end_key.clone()).unwrap(),
                    ]
                })
                .collect();
            let exp: Vec<String> = expect.iter().map(|s| (*s).to_owned()).collect();
            assert_eq!(got, exp, "uncached={uncached:?} cached={cached:?}");
        };

        check_merge(
            &["b", "c", "c", "d"],
            &["a", "b"],
            &["a", "b", "b", "c", "c", "d"],
        );
        check_merge(
            &["a", "b", "c", "d"],
            &["b", "c"],
            &["a", "b", "b", "c", "c", "d"],
        );
        check_merge(&["", ""], &["a", "b", "b", "c"], &["", ""]);
        check_merge(&["", "b"], &["a", "b", "b", "c"], &["", "b", "b", "c"]);
        check_merge(&["b", ""], &["a", "b", "b", "c"], &["a", "b", "b", ""]);
        check_merge(&["b", "e"], &["a", "b", "c", "d"], &["a", "b", "b", "e"]);
        check_merge(
            &["b", "d", "d", "f"],
            &["a", "b", "c", "e"],
            &["a", "b", "b", "d", "d", "f"],
        );
        // Preserves cached unbounded `+inf` tail region `[c, "")` after finite uncached `[a, b)`.
        check_merge(&["a", "b"], &["c", ""], &["a", "b", "c", ""]);

        // `ranges_after_key` cases.
        let split = |krs: &[&str], split_key: &str| -> Vec<String> {
            let ranges: Vec<pdpb::KeyRange> = krs
                .chunks_exact(2)
                .map(|c| pdpb::KeyRange {
                    start_key: c[0].as_bytes().to_vec(),
                    end_key: c[1].as_bytes().to_vec(),
                })
                .collect();
            ranges_after_key(ranges, split_key.as_bytes())
                .into_iter()
                .flat_map(|r| {
                    [
                        String::from_utf8(r.start_key).unwrap(),
                        String::from_utf8(r.end_key).unwrap(),
                    ]
                })
                .collect()
        };
        assert_eq!(split(&["a", "c"], "a"), vec!["a", "c"]);
        assert_eq!(split(&["a", "c"], "b"), vec!["b", "c"]);
        assert!(split(&["a", "c"], "c").is_empty());
        assert!(split(&["a", "c"], "").is_empty());
        assert_eq!(split(&["a", ""], "b"), vec!["b", ""]);
        assert!(split(&["a", ""], "").is_empty());
        assert_eq!(split(&["a", "b", "c", "f"], "b1"), vec!["c", "f"]);

        // `regions_have_gap_in_ranges` cases.
        let check_gap = |krs: &[&str], regs: &[&str], limit: i32, expect: bool| {
            let rs: Vec<pdpb::KeyRange> = krs
                .chunks_exact(2)
                .map(|c| pdpb::KeyRange {
                    start_key: c[0].as_bytes().to_vec(),
                    end_key: c[1].as_bytes().to_vec(),
                })
                .collect();
            let rgs = to_regions(regs);
            assert_eq!(regions_have_gap_in_ranges(&rs, &rgs, limit), expect);
        };
        check_gap(&["a", "c"], &["a", "c"], -1, false);
        check_gap(&["a", "c"], &["a", "b"], -1, true);
        check_gap(&["a", "b", "c", "d"], &["a", "d"], -1, false);
        check_gap(&["", "b"], &["", "a"], 1, false);
        check_gap(&["", "b"], &["", "a"], 2, true);
        check_gap(&["a", ""], &["b", ""], 1, true);
        check_gap(&["a", "c"], &["", "a"], 1, true);
    }

    fn test_store(
        id: StoreId,
        address: &str,
        state: metapb::StoreState,
        labels: Vec<(&str, &str)>,
    ) -> metapb::Store {
        metapb::Store {
            id,
            address: address.to_owned(),
            state: state as i32,
            labels: labels
                .into_iter()
                .map(|(k, v)| metapb::StoreLabel {
                    key: k.to_owned(),
                    value: v.to_owned(),
                })
                .collect(),
            ..Default::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_store_refresh_updates_labels_address_state_and_handles_transient_pd_errors(
    ) -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        retry_client.stores.lock().await.insert(
            41,
            test_store(
                41,
                "10.0.0.41:20160",
                metapb::StoreState::Up,
                vec![("zone", "z1")],
            ),
        );
        retry_client.stores.lock().await.insert(
            42,
            test_store(42, "10.0.0.42:20160", metapb::StoreState::Up, vec![]),
        );

        let stale_addrs_seen = Arc::new(std::sync::Mutex::new(Vec::<Vec<String>>::new()));
        let stale_hook = stale_addrs_seen.clone();

        let cache = RegionCache::with_config(
            retry_client.clone(),
            super::RegionCacheConfig {
                ttl: std::time::Duration::from_secs(600),
                jitter: std::time::Duration::ZERO,
                gc_interval: std::time::Duration::ZERO,
                gc_limit: 50,
                store_refresh_interval: std::time::Duration::from_secs(10),
            },
        );
        cache.set_stale_addr_invalidator(Arc::new(move |addrs| {
            stale_hook.lock().unwrap().push(addrs);
            Box::pin(async {})
        }));
        tokio::task::yield_now().await;

        let r1 = region_with_ver(1, vec![], vec![10], 1, Some(41));
        let r2 = region_with_ver(2, vec![10], vec![20], 1, Some(42));
        cache.add_region(r1.clone()).await;
        cache.add_region(r2.clone()).await;

        assert_eq!(cache.get_store_by_id(41).await?.address, "10.0.0.41:20160");
        assert_eq!(
            cache.get_store_labels(41).await?,
            vec![metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "z1".to_owned()
            }]
        );
        assert_eq!(cache.get_store_by_id(42).await?.address, "10.0.0.42:20160");
        assert_eq!(cache.store_epoch_for_test(41), 0);
        assert_eq!(cache.store_epoch_for_test(42), 0);

        // 1. Label update on PD (zone added/changed) is picked up by the 10s tick without
        // bumping store epoch or freezing needExpireAfterTTL.
        retry_client.stores.lock().await.insert(
            41,
            test_store(
                41,
                "10.0.0.41:20160",
                metapb::StoreState::Up,
                vec![("zone", "z2"), ("rack", "r1")],
            ),
        );
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(retry_client.get_all_stores_count.load(SeqCst), 1);
        assert_eq!(cache.get_store_labels(41).await?.len(), 2);
        assert_eq!(cache.get_store_labels(41).await?[0].value, "z2");
        assert_eq!(cache.store_epoch_for_test(41), 0);
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r1.ver_id())
                .await,
            Some(false)
        );

        // 2. Transient PD errors do not crash the loop; next successful tick recovers and picks
        // up new store metadata.
        let fail_ticks = Arc::new(AtomicU64::new(2));
        let fail_ticks_hook = fail_ticks.clone();
        *retry_client.all_stores_hook.lock().await = Some(Box::new(move |_| {
            if fail_ticks_hook.load(SeqCst) > 0 {
                fail_ticks_hook.fetch_sub(1, SeqCst);
                Err(Error::GrpcAPI(tonic::Status::unavailable("pd restarting")))
            } else {
                Ok(vec![
                    test_store(
                        41,
                        "10.0.0.41:20160",
                        metapb::StoreState::Up,
                        vec![("zone", "z3")],
                    ),
                    test_store(42, "10.0.0.42:20160", metapb::StoreState::Up, vec![]),
                ])
            }
        }));
        for _ in 0..2 {
            tokio::time::advance(std::time::Duration::from_secs(10)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(retry_client.get_all_stores_count.load(SeqCst), 3);
        // Prior cached labels remain intact during transient PD error.
        assert_eq!(cache.get_store_labels(41).await?[0].value, "z2");

        // 3rd tick recovers cleanly.
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(retry_client.get_all_stores_count.load(SeqCst), 4);
        assert_eq!(cache.get_store_labels(41).await?[0].value, "z3");
        *retry_client.all_stores_hook.lock().await = None;

        // 3. Invalid empty address on a non-tombstone update is ignored cleanly.
        retry_client.stores.lock().await.insert(
            41,
            test_store(41, "", metapb::StoreState::Up, vec![("zone", "z-bad")]),
        );
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(cache.get_store_by_id(41).await?.address, "10.0.0.41:20160");

        // 4. Address change (replaced store) updates store_cache, bumps store epoch, notifies stale
        // addr invalidator with old addr, and sets needExpireAfterTTL on region r1.
        retry_client.stores.lock().await.insert(
            41,
            test_store(
                41,
                "10.0.0.141:20160",
                metapb::StoreState::Up,
                vec![("zone", "z3")],
            ),
        );
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(cache.get_store_by_id(41).await?.address, "10.0.0.141:20160");
        assert_eq!(cache.store_epoch_for_test(41), 1);
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r1.ver_id())
                .await,
            Some(true)
        );
        assert_eq!(
            stale_addrs_seen.lock().unwrap().last().cloned(),
            Some(vec!["10.0.0.41:20160".to_owned()])
        );

        // 5. Store state transition Up -> Offline updates state, bumps epoch, and sets
        // needExpireAfterTTL on region r2, then Offline -> Tombstone marks tombstone & drops addr.
        retry_client.stores.lock().await.insert(
            42,
            test_store(42, "10.0.0.42:20160", metapb::StoreState::Offline, vec![]),
        );
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        let s42_offline = cache.get_store_by_id(42).await?;
        assert_eq!(s42_offline.state, metapb::StoreState::Offline as i32);
        assert_eq!(cache.store_epoch_for_test(42), 1);
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r2.ver_id())
                .await,
            Some(true)
        );

        retry_client.stores.lock().await.insert(
            42,
            test_store(42, "10.0.0.42:20160", metapb::StoreState::Tombstone, vec![]),
        );
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        let s42_tomb = cache.get_store_by_id(42).await?;
        assert_eq!(s42_tomb.state, metapb::StoreState::Tombstone as i32);
        assert_eq!(cache.store_epoch_for_test(42), 2);
        assert_eq!(
            stale_addrs_seen.lock().unwrap().last().cloned(),
            Some(vec!["10.0.0.42:20160".to_owned()])
        );

        // 6. Store purged completely from get_all_stores & get_store ("not found") is confirmed
        // via get_store and marked Tombstone with epoch bump & needExpireAfterTTL.
        retry_client.stores.lock().await.remove(&41);
        let r1_reloaded = region_with_ver(1, vec![], vec![10], 2, Some(41));
        cache.add_region(r1_reloaded.clone()).await;
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r1_reloaded.ver_id())
                .await,
            Some(false)
        );
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        let s41_purged = cache.get_store_by_id(41).await?;
        assert_eq!(s41_purged.state, metapb::StoreState::Tombstone as i32);
        assert_eq!(cache.store_epoch_for_test(41), 2);
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r1_reloaded.ver_id())
                .await,
            Some(true)
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_need_expire_after_ttl_freezes_active_ttl_on_liveness_and_store_epoch_until_evicted(
    ) -> Result<()> {
        let retry_client = Arc::new(MockRetryClient::default());
        let r1_v1 = region_with_ver(1, vec![], vec![10], 1, Some(41));
        let r2_v1 = region_with_ver(2, vec![10], vec![20], 1, Some(42));
        retry_client.regions.lock().await.insert(1, r1_v1.clone());
        retry_client.regions.lock().await.insert(2, r2_v1.clone());
        retry_client.stores.lock().await.insert(
            41,
            test_store(41, "10.0.0.41:20160", metapb::StoreState::Up, vec![]),
        );
        retry_client.stores.lock().await.insert(
            42,
            test_store(42, "10.0.0.42:20160", metapb::StoreState::Up, vec![]),
        );

        let store_41_unreach = Arc::new(AtomicBool::new(false));
        let probe_41_flag = store_41_unreach.clone();
        let liveness = StoreLiveness::new(Arc::new(move |store_id| {
            let is_down = store_id == 41 && probe_41_flag.load(SeqCst);
            Box::pin(async move {
                Some(if is_down {
                    Liveness::Unreachable
                } else {
                    Liveness::Reachable
                })
            })
        }));

        // Configure deterministic TTL = 100ms, jitter = 0ms, GC = 20ms, store refresh = 20ms.
        let cache = RegionCache::with_config(
            retry_client.clone(),
            super::RegionCacheConfig {
                ttl: std::time::Duration::from_millis(100),
                jitter: std::time::Duration::ZERO,
                gc_interval: std::time::Duration::from_millis(20),
                gc_limit: 50,
                store_refresh_interval: std::time::Duration::from_millis(20),
            },
        );
        cache.set_store_liveness(liveness.checker());
        tokio::task::yield_now().await;

        assert_eq!(cache.get_store_by_id(41).await?.id, 41);
        assert_eq!(cache.get_store_by_id(42).await?.id, 42);
        cache.add_region(r1_v1.clone()).await;
        cache.add_region(r2_v1.clone()).await;

        // While store 41 and 42 are healthy, continuous access slides TTL forward well past 100ms.
        for _ in 0..3 {
            tokio::time::advance(std::time::Duration::from_millis(60)).await;
            tokio::task::yield_now().await;
            assert_eq!(cache.get_region_by_key(&vec![5].into()).await?, r1_v1);
            assert_eq!(cache.get_region_by_key(&vec![15].into()).await?, r2_v1);
        }
        assert_eq!(retry_client.get_region_count.load(SeqCst), 0);
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r1_v1.ver_id())
                .await,
            Some(false)
        );

        // Mark store 41 Unreachable via StoreLiveness and store 42 Tombstone via PD refresh.
        // Neither r1 nor r2 may slide TTL further even under continuous reads!
        store_41_unreach.store(true, SeqCst);
        assert_eq!(liveness.check(41).await, Liveness::Unreachable);
        retry_client.stores.lock().await.insert(
            42,
            test_store(42, "10.0.0.42:20160", metapb::StoreState::Tombstone, vec![]),
        );

        // One background tick sets needExpireAfterTTL on both regions before expiry.
        tokio::time::advance(std::time::Duration::from_millis(20)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r1_v1.ver_id())
                .await,
            Some(true)
        );
        assert_eq!(
            cache
                .region_need_expire_after_ttl_for_test(&r2_v1.ver_id())
                .await,
            Some(true)
        );

        // Repeated lookups while still within remaining TTL do NOT slide TTL forward!
        for _ in 0..3 {
            tokio::time::advance(std::time::Duration::from_millis(20)).await;
            tokio::task::yield_now().await;
            assert!(cache
                .get_cached_region_by_ver_id(&r1_v1.ver_id())
                .await
                .is_some());
            assert!(cache
                .get_cached_region_by_ver_id(&r2_v1.ver_id())
                .await
                .is_some());
        }

        // Advance past remaining 100ms TTL window: both expire and are evicted by background GC,
        // even though we accessed them continuously before expiry!
        tokio::time::advance(std::time::Duration::from_millis(40)).await;
        tokio::task::yield_now().await;
        assert!(cache
            .get_cached_region_by_ver_id(&r1_v1.ver_id())
            .await
            .is_none());
        assert!(cache
            .get_cached_region_by_ver_id(&r2_v1.ver_id())
            .await
            .is_none());
        assert_eq!(
            cache.core.region_cache.read().await.ver_id_to_region.len(),
            0
        );

        // Subsequent lookup reloads updated region from PD cleanly.
        let r1_v2 = region_with_ver(1, vec![], vec![10], 2, Some(43));
        retry_client.regions.lock().await.insert(1, r1_v2.clone());
        assert_eq!(cache.get_region_by_key(&vec![5].into()).await?, r1_v2);
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);

        // Also verify lookup-path freeze works even when background GC is disabled.
        store_41_unreach.store(false, SeqCst);
        liveness.shutdown();
        let liveness2 = StoreLiveness::new(Arc::new(move |_| {
            Box::pin(async { Some(Liveness::Unreachable) })
        }));
        let isolated_cache = RegionCache::with_config(
            retry_client.clone(),
            super::RegionCacheConfig {
                ttl: std::time::Duration::from_millis(100),
                jitter: std::time::Duration::ZERO,
                gc_interval: std::time::Duration::ZERO,
                gc_limit: 0,
                store_refresh_interval: std::time::Duration::ZERO,
            },
        );
        isolated_cache.set_store_liveness(liveness2.checker());
        isolated_cache.add_region(r1_v1.clone()).await;
        assert_eq!(liveness2.check(41).await, Liveness::Unreachable);
        tokio::time::advance(std::time::Duration::from_millis(60)).await;
        // Lookup freezes needExpireAfterTTL instead of sliding TTL.
        assert_eq!(
            isolated_cache.get_region_by_key(&vec![5].into()).await?,
            r1_v1
        );
        assert_eq!(
            isolated_cache
                .region_need_expire_after_ttl_for_test(&r1_v1.ver_id())
                .await,
            Some(true)
        );
        tokio::time::advance(std::time::Duration::from_millis(45)).await;
        assert!(isolated_cache
            .get_cached_region_by_ver_id(&r1_v1.ver_id())
            .await
            .is_none());
        Ok(())
    }

    #[test]
    fn test_store_refresh_lifecycle_shutdown_drop_and_set_runtime_without_leaks() {
        let caller_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("rc-caller")
            .enable_all()
            .build()
            .unwrap();
        let bg_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("rc-store-bg")
            .enable_all()
            .build()
            .unwrap();

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let retry = Arc::new(MockRetryClient::default());
        caller_rt.block_on(async {
            *retry.all_stores_hook.lock().await = Some(Box::new(move |_| {
                let _ = tx.send(std::thread::current().name().map(str::to_owned));
                Ok(Vec::new())
            }));
        });

        let cache = caller_rt.block_on(async {
            let cache = RegionCache::with_config(
                retry.clone(),
                super::RegionCacheConfig {
                    ttl: std::time::Duration::from_secs(60),
                    jitter: std::time::Duration::ZERO,
                    gc_interval: std::time::Duration::from_millis(15),
                    gc_limit: 50,
                    store_refresh_interval: std::time::Duration::from_millis(15),
                },
            );
            // Relocate both loops onto `bg_rt`.
            cache.set_runtime(bg_rt.handle().clone());

            let mut on_bg_rt = false;
            for _ in 0..20 {
                let thread = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
                    .await
                    .expect("store refresh loop did not fire on bg_rt")
                    .expect("channel closed");
                if thread.as_deref() == Some("rc-store-bg") {
                    on_bg_rt = true;
                    break;
                }
            }
            assert!(
                on_bg_rt,
                "expected store refresh loop to relocate onto rc-store-bg"
            );

            // shutdown() stops store refresh polling promptly.
            cache.shutdown();
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            let count_after_shutdown = retry.get_all_stores_count.load(SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            assert_eq!(
                retry.get_all_stores_count.load(SeqCst),
                count_after_shutdown,
                "store refresh must stop polling after shutdown()"
            );

            let weak_core = Arc::downgrade(&cache.core);
            drop(cache);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while weak_core.upgrade().is_some() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "RegionCacheCore leaked after Drop"
                );
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            weak_core
        });
        assert!(cache.upgrade().is_none());

        // Drop without calling explicit shutdown() also halts polling and releases core promptly.
        let retry2 = Arc::new(MockRetryClient::default());
        caller_rt.block_on(async {
            let cache2 = RegionCache::with_config(
                retry2.clone(),
                super::RegionCacheConfig {
                    ttl: std::time::Duration::from_secs(60),
                    jitter: std::time::Duration::ZERO,
                    gc_interval: std::time::Duration::from_millis(15),
                    gc_limit: 50,
                    store_refresh_interval: std::time::Duration::from_millis(15),
                },
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(retry2.get_all_stores_count.load(SeqCst) >= 1);
            let weak_core2 = Arc::downgrade(&cache2.core);
            drop(cache2);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while weak_core2.upgrade().is_some() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "RegionCacheCore leaked after implicit Drop"
                );
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            let at_drop = retry2.get_all_stores_count.load(SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            assert_eq!(retry2.get_all_stores_count.load(SeqCst), at_drop);
        });

        bg_rt.shutdown_timeout(std::time::Duration::from_secs(5));
        caller_rt.shutdown_timeout(std::time::Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn test_batch_scan_and_scan_regions_pdrpc_retry_parity_and_warn_fallback() {
        // 1. All 4 transient conditions (gap, empty result, all-no-leader, non-Unimplemented PD
        // RPC error) retry >3 times (5 failures -> 6th succeeds) under BackoffType::PdRpc.
        enum TransientMode {
            Gap,
            Empty,
            NoLeader,
            RpcError,
        }
        for mode in [
            TransientMode::Gap,
            TransientMode::Empty,
            TransientMode::NoLeader,
            TransientMode::RpcError,
        ] {
            let retry = Arc::new(MockRetryClient::default());
            *retry.batch_scan_hook.lock().await = Some(Box::new(move |call_idx, _, _, _, _| {
                if call_idx < 5 {
                    match mode {
                        TransientMode::Gap => Ok(vec![
                            region(1, vec![], vec![10]),
                            region(3, vec![20], vec![30]),
                        ]),
                        TransientMode::Empty => Ok(vec![]),
                        TransientMode::NoLeader => Ok(vec![
                            region_with_ver(1, vec![], vec![10], 1, None),
                            region_with_ver(2, vec![10], vec![20], 1, None),
                            region_with_ver(3, vec![20], vec![30], 1, None),
                        ]),
                        TransientMode::RpcError => {
                            Err(Error::GrpcAPI(tonic::Status::unavailable("pd transient")))
                        }
                    }
                } else {
                    Ok(vec![
                        region_with_ver(1, vec![], vec![10], 1, Some(1)),
                        region_with_ver(2, vec![10], vec![20], 1, Some(2)),
                        region_with_ver(3, vec![20], vec![30], 1, Some(3)),
                    ])
                }
            }));
            let cache = RegionCache::new(retry.clone());
            let mut bo = Backoff::time_budget(30_000).start();
            let log_start = crate::util::log::test_logger::checkpoint();
            let got = cache
                .batch_locate_key_ranges(
                    Some(&mut bo),
                    &[(vec![5], vec![25])],
                    BatchLoadOptions {
                        need_leader: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                got.iter().map(|r| r.id()).collect::<Vec<_>>(),
                vec![1, 2, 3]
            );
            assert_eq!(retry.batch_scan_regions_count.load(SeqCst), 6);
            assert_eq!(retry.scan_regions_count.load(SeqCst), 0);
            // 5 EqualJitter PdRpc backoffs (500, 1000, 2000, 3000, 3000ms) -> >= 4750ms.
            assert!(
                bo.total_sleep_ms() >= 4750,
                "expected 5 PdRpc sleeps, got {}ms",
                bo.total_sleep_ms()
            );
            let logs = crate::util::log::test_logger::since(log_start);
            assert!(
                logs.iter().any(|r| r.level == log::Level::Debug
                    && r.message == "retry later"
                    && r.kv("type") == Some("pdRPC")),
                "expected pdRPC retry later log"
            );
        }

        // 2. scan_regions also retries >3 transient PD RPC errors, empty results, gaps, and
        // no-leader responses via BackoffType::PdRpc, and fails with BackoffExhausted when spent.
        let retry_scan = Arc::new(MockRetryClient::default());
        *retry_scan.scan_hook.lock().await = Some(Box::new(|call_idx, _, _, _| match call_idx {
            0..=1 => Err(Error::GrpcAPI(tonic::Status::unavailable("pd timeout"))),
            2 => Ok(vec![]),
            3 => Ok(vec![region_with_ver(1, vec![], vec![10], 1, Some(1))]),
            4 => Ok(vec![region_with_ver(1, vec![], vec![20], 1, None)]),
            _ => Ok(vec![region_with_ver(1, vec![], vec![20], 1, Some(1))]),
        }));
        let cache_scan = RegionCache::new(retry_scan.clone());
        let mut bo_scan = Backoff::time_budget(30_000).start();
        let scanned = cache_scan
            .scan_regions(Some(&mut bo_scan), vec![], vec![20], 128, true)
            .await
            .unwrap();
        assert_eq!(scanned.len(), 1);
        assert_eq!(retry_scan.scan_regions_count.load(SeqCst), 6);

        // Exhausting budget terminates with Error::BackoffExhausted { kind: BackoffType::PdRpc }.
        let retry_exhaust = Arc::new(MockRetryClient::default());
        *retry_exhaust.batch_scan_hook.lock().await =
            Some(Box::new(|_, _, _, _, _| Ok(Vec::new())));
        let cache_exhaust = RegionCache::new(retry_exhaust.clone());
        let mut bo_exhaust = Backoff::time_budget(1_000).start();
        let err = cache_exhaust
            .batch_locate_key_ranges(
                Some(&mut bo_exhaust),
                &[(vec![5], vec![25])],
                BatchLoadOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::BackoffExhausted {
                    kind: BackoffType::PdRpc,
                    ..
                }
            ),
            "expected PdRpc BackoffExhausted, got {err:?}"
        );
        let exhaust_calls = retry_exhaust.batch_scan_regions_count.load(SeqCst);
        assert!(
            (3..=4).contains(&exhaust_calls),
            "expected 3 or 4 calls before 1000ms PdRpc budget exhaustion, got {exhaust_calls}"
        );

        // no_backoff stops immediately after 1 RPC with 0 sleeps.
        let retry_no_bo = Arc::new(MockRetryClient::default());
        *retry_no_bo.batch_scan_hook.lock().await = Some(Box::new(|_, _, _, _, _| {
            Err(Error::GrpcAPI(tonic::Status::unavailable("down")))
        }));
        let cache_no_bo = RegionCache::new(retry_no_bo.clone());
        let mut no_bo = Backoff::no_backoff();
        assert!(cache_no_bo
            .batch_locate_key_ranges(
                Some(&mut no_bo),
                &[(vec![5], vec![25])],
                BatchLoadOptions::default(),
            )
            .await
            .is_err());
        assert_eq!(retry_no_bo.batch_scan_regions_count.load(SeqCst), 1);

        // 3. Unimplemented BatchScanRegions logs WARN on fallback (no PdRpc sleep before fallback)
        // and recovers transient ScanRegions gaps inside fallback via BackoffType::PdRpc.
        let retry_fb = Arc::new(MockRetryClient::default());
        retry_fb.unimplemented_batch_scan.store(true, SeqCst);
        *retry_fb.scan_hook.lock().await = Some(Box::new(|call_idx, _, _, _| {
            if call_idx < 4 {
                Ok(vec![])
            } else {
                Ok(vec![region(1, vec![], vec![20])])
            }
        }));
        let cache_fb = RegionCache::new(retry_fb.clone());
        let mut bo_fb = Backoff::time_budget(30_000).start();
        let log_start_fb = crate::util::log::test_logger::checkpoint();
        let fb_res = cache_fb
            .batch_locate_key_ranges(
                Some(&mut bo_fb),
                &[(vec![1], vec![10])],
                BatchLoadOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(fb_res.len(), 1);
        assert_eq!(retry_fb.batch_scan_regions_count.load(SeqCst), 1);
        assert_eq!(retry_fb.scan_regions_count.load(SeqCst), 5);
        let fb_logs = crate::util::log::test_logger::since(log_start_fb);
        assert!(
            fb_logs.iter().any(|r| r.level == log::Level::Warn
                && r.message == "batch scan regions fallback to scan regions"),
            "expected WARN log on BatchScanRegions fallback, got {fb_logs:?}"
        );
    }

    #[tokio::test]
    async fn region_cache_shares_arc_across_lookups_leader_updates_and_stores() {
        let retry_client = Arc::new(MockRetryClient::default());
        let peer1 = metapb::Peer {
            id: 101,
            store_id: 41,
            ..Default::default()
        };
        let peer2 = metapb::Peer {
            id: 102,
            store_id: 42,
            ..Default::default()
        };
        let r1 = RegionWithLeader::new(
            metapb::Region {
                id: 1,
                start_key: b"a".to_vec(),
                end_key: b"z".to_vec(),
                region_epoch: Some(RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![peer1.clone(), peer2.clone()],
                ..Default::default()
            },
            Some(peer1.clone()),
        );
        retry_client.regions.lock().await.insert(1, r1.clone());
        retry_client.stores.lock().await.insert(
            41,
            metapb::Store {
                id: 41,
                address: "127.0.0.1:20160".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: "zone".to_owned(),
                    value: "z1".to_owned(),
                }],
                version: "8.5.0".to_owned(),
                ..Default::default()
            },
        );

        let cache = RegionCache::new(retry_client.clone());

        // Cold load from mock PD -> cache entry created once.
        let hit_key_1 = cache
            .get_region_by_key(&Key::from(b"b".to_vec()))
            .await
            .unwrap();
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);

        // Warm hits across every RegionCache lookup share the exact same Arc<metapb::Region>.
        let hit_key_2 = cache
            .get_region_by_key(&Key::from(b"m".to_vec()))
            .await
            .unwrap();
        let hit_end = cache
            .get_region_by_end_key(&Key::from(b"z".to_vec()))
            .await
            .unwrap();
        let hit_ver = cache
            .get_cached_region_by_ver_id(&hit_key_1.ver_id())
            .await
            .unwrap();
        let hit_id = cache.get_region_by_id(1).await.unwrap();
        let hit_batch = cache
            .batch_locate_key_ranges(
                None,
                &[(b"b".to_vec(), b"y".to_vec())],
                BatchLoadOptions::default(),
            )
            .await
            .unwrap();

        assert!(Arc::ptr_eq(&hit_key_1.region, &hit_key_2.region));
        assert!(Arc::ptr_eq(&hit_key_1.region, &hit_end.region));
        assert!(Arc::ptr_eq(&hit_key_1.region, &hit_ver.region));
        assert!(Arc::ptr_eq(&hit_key_1.region, &hit_id.region));
        assert_eq!(hit_batch.len(), 1);
        assert!(Arc::ptr_eq(&hit_key_1.region, &hit_batch[0].region));
        assert_eq!(retry_client.get_region_count.load(SeqCst), 1);
        assert_eq!(retry_client.batch_scan_regions_count.load(SeqCst), 0);

        // `update_leader` updates the cached leader without reallocating `metapb::Region`.
        cache
            .update_leader(hit_key_1.ver_id(), peer2.clone())
            .await
            .unwrap();
        let after_leader_update = cache
            .get_region_by_key(&Key::from(b"b".to_vec()))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&hit_key_1.region, &after_leader_update.region));
        assert_eq!(after_leader_update.leader, Some(peer2));

        // Repeated `get_store_by_id` cache hits share the exact same `Arc<metapb::Store>`.
        let s1 = cache.get_store_by_id(41).await.unwrap();
        let s2 = cache.get_store_by_id(41).await.unwrap();
        assert!(Arc::ptr_eq(&s1, &s2));
        assert_eq!(retry_client.get_store_count.load(SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn read_through_methods_retry_pd_rpc_during_election_and_exhaust_cleanly() {
        struct FlakyPdRetryClient {
            fail_until: u64,
            region_calls: AtomicU64,
            prev_region_calls: AtomicU64,
            region_by_id_calls: AtomicU64,
            store_calls: AtomicU64,
            all_stores_calls: AtomicU64,
            region: RegionWithLeader,
            store: metapb::Store,
        }

        #[async_trait]
        impl RetryClientTrait for FlakyPdRetryClient {
            async fn get_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
                let call = self.region_calls.fetch_add(1, SeqCst);
                if call < self.fail_until {
                    // PD can have no region for a key while regions split or merge.
                    if call == 0 {
                        return Err(Error::RegionForKeyNotFound { key });
                    }
                    return Err(Error::PdClientError(
                        "failed to connect to PD endpoints [http://127.0.0.1:2379]".to_owned(),
                    ));
                }
                Ok(self.region.clone())
            }

            async fn get_prev_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
                let call = self.prev_region_calls.fetch_add(1, SeqCst);
                if call < self.fail_until {
                    if call == 0 {
                        return Err(Error::RegionForKeyNotFound { key });
                    }
                    return Err(Error::GrpcAPI(tonic::Status::unavailable(
                        "PD leader election in progress",
                    )));
                }
                Ok(self.region.clone())
            }

            async fn get_region_by_id(self: Arc<Self>, _id: RegionId) -> Result<RegionWithLeader> {
                if self.region_by_id_calls.fetch_add(1, SeqCst) < self.fail_until {
                    return Err(Error::PdClientError("PD cluster has no leader".to_owned()));
                }
                Ok(self.region.clone())
            }

            async fn get_store(self: Arc<Self>, _id: StoreId) -> Result<Option<metapb::Store>> {
                if self.store_calls.fetch_add(1, SeqCst) < self.fail_until {
                    return Err(Error::GrpcAPI(tonic::Status::unavailable("no PD leader")));
                }
                Ok(Some(self.store.clone()))
            }

            async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
                if self.all_stores_calls.fetch_add(1, SeqCst) < self.fail_until {
                    return Err(Error::PdClientError("no PD leader".to_owned()));
                }
                Ok(vec![self.store.clone()])
            }

            async fn get_timestamp(self: Arc<Self>) -> Result<pdpb::Timestamp> {
                unreachable!()
            }

            async fn get_timestamp_silent(self: Arc<Self>) -> Result<pdpb::Timestamp> {
                unreachable!()
            }

            async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
                unreachable!()
            }

            async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
                unreachable!()
            }

            async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
                unreachable!()
            }
        }

        let peer = metapb::Peer {
            id: 101,
            store_id: 41,
            ..Default::default()
        };
        let region = RegionWithLeader::new(
            metapb::Region {
                id: 7,
                start_key: b"a".to_vec(),
                end_key: vec![],
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![peer.clone()],
                ..Default::default()
            },
            Some(peer),
        );
        let store = test_store(41, "10.0.0.41:20160", metapb::StoreState::Up, vec![]);

        // 1. Transient PD election (2 failures then OK) recovers cleanly on every foreground path.
        let client = Arc::new(FlakyPdRetryClient {
            fail_until: 2,
            region_calls: AtomicU64::new(0),
            prev_region_calls: AtomicU64::new(0),
            region_by_id_calls: AtomicU64::new(0),
            store_calls: AtomicU64::new(0),
            all_stores_calls: AtomicU64::new(0),
            region: region.clone(),
            store: store.clone(),
        });
        let cache = RegionCache::new(client.clone());
        cache.shutdown();

        let r_key = cache
            .get_region_by_key(&Key::from(b"b".to_vec()))
            .await
            .unwrap();
        assert_eq!(r_key.id(), 7);
        assert_eq!(client.region_calls.load(SeqCst), 3);

        // `load_region_by_end_key` on `start_key == b"a"` exercises `get_prev_region`.
        let r_end = cache
            .load_region_by_end_key(
                Key::from(b"a".to_vec()),
                &mut Backoff::time_budget(20_000).start(),
            )
            .await
            .unwrap();
        assert_eq!(r_end.id(), 7);
        assert_eq!(client.prev_region_calls.load(SeqCst), 3);

        let r_id = cache.read_through_region_by_id(7).await.unwrap();
        assert_eq!(r_id.id(), 7);
        assert_eq!(client.region_by_id_calls.load(SeqCst), 3);

        let s = cache.read_through_store_by_id(41).await.unwrap();
        assert_eq!(s.id, 41);
        assert_eq!(client.store_calls.load(SeqCst), 3);

        let stores = cache.read_through_all_stores().await.unwrap();
        assert_eq!(stores.len(), 1);
        assert_eq!(client.all_stores_calls.load(SeqCst), 3);

        // 2. Persistent PD outage exhausts DEFAULT_PD_RPC_BACKOFF_MS as BackoffType::PdRpc and
        // still cleans up `on_my_way_id` so waiters are never stranded.
        let down = Arc::new(FlakyPdRetryClient {
            fail_until: u64::MAX,
            region_calls: AtomicU64::new(0),
            prev_region_calls: AtomicU64::new(0),
            region_by_id_calls: AtomicU64::new(0),
            store_calls: AtomicU64::new(0),
            all_stores_calls: AtomicU64::new(0),
            region,
            store,
        });
        let cache_down = RegionCache::new(down.clone());
        cache_down.shutdown();
        let start = tokio::time::Instant::now();
        let err = cache_down.read_through_region_by_id(99).await.unwrap_err();
        assert!(
            start.elapsed() >= std::time::Duration::from_millis(super::DEFAULT_PD_RPC_BACKOFF_MS),
            "expected at least DEFAULT_PD_RPC_BACKOFF_MS sleep, got {:?}",
            start.elapsed()
        );
        assert!(
            matches!(
                err,
                Error::BackoffExhausted {
                    kind: BackoffType::PdRpc,
                    ..
                }
            ),
            "expected BackoffExhausted(PdRpc), got {err:?}"
        );
        assert!(
            down.region_by_id_calls.load(SeqCst) >= 8,
            "expected multiple BoPDRPC retries, got {}",
            down.region_by_id_calls.load(SeqCst)
        );
        assert!(
            !cache_down
                .core
                .on_my_way_id
                .lock()
                .unwrap()
                .contains_key(&99),
            "on_my_way_id must be cleaned up after PdRpc backoff exhaustion"
        );

        // A caller with a budget of its own waits no longer than that.
        let start = tokio::time::Instant::now();
        let mut budget = Backoff::time_budget(1_000).start();
        let key = Key::from(b"b".to_vec());
        let err = cache_down.locate_key(&key, &mut budget).await.unwrap_err();
        assert!(matches!(err, Error::BackoffExhausted { .. }), "{err:?}");
        assert!(budget.total_sleep_ms() >= 1_000);
        assert!(start.elapsed() < std::time::Duration::from_secs(5));

        let err_store = cache_down.read_through_store_by_id(41).await.unwrap_err();
        assert!(matches!(
            err_store,
            Error::BackoffExhausted {
                kind: BackoffType::PdRpc,
                ..
            }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn cached_region_with_down_peers_freezes_ttl_and_expires() {
        use super::RegionCacheConfig;
        use std::time::Duration;

        let pd = Arc::new(MockRetryClient::default());
        let config = RegionCacheConfig {
            ttl: Duration::from_secs(600),
            jitter: Duration::ZERO,
            gc_interval: Duration::from_secs(3600),
            gc_limit: 50,
            store_refresh_interval: Duration::from_secs(3600),
        };
        let cache = RegionCache::with_config(pd, config);
        cache.shutdown();

        let healthy = region(1, vec![], vec![b'm']);
        let with_down = region(2, vec![b'm'], vec![]).with_down_peers(true);
        cache.add_region(healthy.clone()).await;
        cache.add_region(with_down.clone()).await;

        // At t = 400s, active lookups slide the healthy region's TTL forward to 1000s,
        // while the down-peers region has NEED_EXPIRE_AFTER_TTL set so its TTL stays at 600s.
        tokio::time::advance(Duration::from_secs(400)).await;
        assert!(cache
            .get_cached_region_by_ver_id(&healthy.ver_id())
            .await
            .is_some());
        assert!(cache
            .get_cached_region_by_ver_id(&with_down.ver_id())
            .await
            .is_some());

        // At t = 650s (> 600s initial TTL, < 1000s slid TTL): healthy is still valid,
        // down-peers region has expired.
        tokio::time::advance(Duration::from_secs(250)).await;
        assert!(cache
            .get_cached_region_by_ver_id(&healthy.ver_id())
            .await
            .is_some());
        assert!(cache
            .get_cached_region_by_ver_id(&with_down.ver_id())
            .await
            .is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn same_ver_id_reload_with_down_peers_updates_peers_freezes_ttl_and_does_not_resurrect_down_leader(
    ) {
        use super::RegionCacheConfig;
        use std::time::Duration;

        let pd = Arc::new(MockRetryClient::default());
        let config = RegionCacheConfig {
            ttl: Duration::from_secs(600),
            jitter: Duration::ZERO,
            gc_interval: Duration::from_secs(3600),
            gc_limit: 50,
            store_refresh_interval: Duration::from_secs(3600),
        };
        let cache = RegionCache::with_config(pd, config);
        cache.shutdown();

        let p1 = metapb::Peer {
            id: 101,
            store_id: 41,
            ..Default::default()
        };
        let p2 = metapb::Peer {
            id: 102,
            store_id: 42,
            ..Default::default()
        };
        let p3 = metapb::Peer {
            id: 103,
            store_id: 43,
            ..Default::default()
        };
        let make_region = |peers: Vec<metapb::Peer>, leader: Option<metapb::Peer>, down: bool| {
            RegionWithLeader::new(
                metapb::Region {
                    id: 1,
                    start_key: vec![],
                    end_key: vec![],
                    region_epoch: Some(RegionEpoch {
                        conf_ver: 1,
                        version: 1,
                    }),
                    peers,
                    ..Default::default()
                },
                leader,
            )
            .with_down_peers(down)
        };

        // 1. Healthy cached region [p1(leader), p2, p3] at t = 0s.
        let healthy = make_region(
            vec![p1.clone(), p2.clone(), p3.clone()],
            Some(p1.clone()),
            false,
        );
        let ver_id = healthy.ver_id();
        cache.add_region(healthy.clone()).await;

        // 2. Same ver_id batch reload where follower p3 is down (preserve_existing_leader = true):
        //    must replace cached peers & freeze TTL instead of taking the refresh_ttl fast path.
        tokio::time::advance(Duration::from_secs(100)).await;
        let follower_down = make_region(vec![p1.clone(), p2.clone()], Some(p1.clone()), true);
        cache.insert_regions_batch(&mut [follower_down]).await;
        let cached = cache.get_cached_region_by_ver_id(&ver_id).await.unwrap();
        assert!(cached.has_down_peers());
        assert_eq!(cached.leader, Some(p1.clone()));
        assert_eq!(cached.region.peers, vec![p1.clone(), p2.clone()]);

        // 3. Same ver_id reload where leader p1 itself was filtered out as a down peer
        //    (existing already has NEED_EXPIRE_AFTER_TTL set): must NOT resurrect p1 into leader.
        let leader_down = make_region(vec![p2.clone(), p3.clone()], None, true);
        cache.add_region(leader_down.clone()).await;
        let cached = cache.get_cached_region_by_ver_id(&ver_id).await.unwrap();
        assert!(cached.has_down_peers());
        assert_eq!(cached.leader, None);
        assert_eq!(cached.region.peers, vec![p2.clone(), p3.clone()]);

        // 4. Same check starting from a healthy (unfrozen) cached region: must neither take the
        //    refresh_ttl early exit nor resurrect p1.
        cache.add_region(healthy.clone()).await;
        let restored = cache.get_cached_region_by_ver_id(&ver_id).await.unwrap();
        assert!(!restored.has_down_peers());
        assert_eq!(
            restored.region.peers,
            vec![p1.clone(), p2.clone(), p3.clone()]
        );

        cache.add_region(leader_down).await;
        let cached = cache.get_cached_region_by_ver_id(&ver_id).await.unwrap();
        assert!(cached.has_down_peers());
        assert_eq!(cached.leader, None);
        assert_eq!(cached.region.peers, vec![p2, p3]);

        // Confirm TTL stays frozen at 600s from insertion (does not slide forward on lookup).
        tokio::time::advance(Duration::from_secs(400)).await;
        assert!(cache.get_cached_region_by_ver_id(&ver_id).await.is_some());
        tokio::time::advance(Duration::from_secs(250)).await;
        assert!(cache.get_cached_region_by_ver_id(&ver_id).await.is_none());
    }

    #[tokio::test]
    async fn test_store_node_state_removed_and_store_not_found_fast_fail() {
        use futures::FutureExt;

        use crate::pd::is_store_not_found_error;
        use crate::region_cache::store_is_tombstone;

        let client = Arc::new(MockRetryClient::default());
        {
            let mut stores = client.stores.lock().await;
            stores.insert(
                41,
                test_store(41, "10.0.0.41:20160", metapb::StoreState::Up, vec![]),
            );
        }
        let cache = RegionCache::new(client.clone());

        // Seed store 41 in cache.
        assert_eq!(
            cache.get_store_by_id(41).await.unwrap().address,
            "10.0.0.41:20160"
        );

        // 1. read_through_store_by_id on store 42 returning Ok(None) (NodeState::Removed)
        //    caches a tombstone/removed store record.
        *client.get_store_hook.lock().await = Some(Box::new(|_call_idx, id| match id {
            42 => Ok(None),
            43 => Err(Error::PdClientError(
                "invalid store ID 43, not found".to_owned(),
            )),
            44 => Ok(None),
            _ => Err(Error::StringError("unexpected store".to_owned())),
        }));

        let s42 = cache.get_store_by_id(42).await.unwrap();
        assert!(store_is_tombstone(&s42));
        assert_eq!(s42.node_state, metapb::NodeState::Removed as i32);

        // 2. read_through_store_by_id on store-not-found PD header error fails fast in 1 call
        //    instead of retrying under BoPDRPC for 20s.
        let calls_before = client.get_store_count.load(SeqCst);
        let err = cache.get_store_by_id(43).await.unwrap_err();
        assert!(is_store_not_found_error(&err));
        assert_eq!(
            client.get_store_count.load(SeqCst),
            calls_before + 1,
            "store-not-found must not retry under BoPDRPC"
        );

        // 3. Background store_refresh_round marks a missing store tombstone when get_store
        //    returns Ok(None) (NodeState::Removed) and notifies its stale address.
        let invalidated = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let invalidated_cb = invalidated.clone();
        cache.set_stale_addr_invalidator(Arc::new(move |addrs| {
            let invalidated_cb = invalidated_cb.clone();
            async move {
                invalidated_cb.lock().unwrap().extend(addrs);
            }
            .boxed()
        }));

        *client.all_stores_hook.lock().await = Some(Box::new(|_| Ok(Vec::new())));
        *client.get_store_hook.lock().await = Some(Box::new(|_call_idx, id| {
            assert_eq!(id, 41);
            Ok(None)
        }));
        cache.core.store_refresh_round().await;

        let s41 = cache.get_store_by_id(41).await.unwrap();
        assert!(store_is_tombstone(&s41));
        assert_eq!(s41.node_state, metapb::NodeState::Removed as i32);
        assert_eq!(
            *invalidated.lock().unwrap(),
            vec!["10.0.0.41:20160".to_owned()]
        );
    }

    fn bucketed_region(
        id: RegionId,
        ver: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        buckets: Option<(u64, Vec<Vec<u8>>)>,
    ) -> RegionWithLeader {
        let mut r = region(id, start_key, end_key);
        Arc::make_mut(&mut r.region).region_epoch = Some(RegionEpoch {
            conf_ver: 1,
            version: ver,
        });
        r.with_buckets(buckets.map(|(version, keys)| metapb::Buckets {
            region_id: id,
            version,
            keys,
            ..Default::default()
        }))
    }

    fn bucket_keys(r: &RegionWithLeader) -> Option<(u64, Vec<Vec<u8>>)> {
        r.buckets.as_ref().map(|b| (b.version, b.keys.clone()))
    }

    #[tokio::test]
    async fn batch_locate_asks_pd_for_buckets_and_caches_them() {
        let pd = Arc::new(MockRetryClient::default());
        let loaded = bucketed_region(
            1,
            5,
            vec![],
            vec![],
            Some((3, vec![vec![], vec![5], vec![]])),
        );
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        {
            let loaded = loaded.clone();
            let seen = seen.clone();
            *pd.batch_scan_hook.lock().await = Some(Box::new(move |_, _, _, _, need_buckets| {
                seen.lock().unwrap().push(need_buckets);
                // PD attaches buckets only when asked (`BatchScanRegionsRequest.need_buckets`).
                let mut r = loaded.clone();
                if !need_buckets {
                    r.buckets = None;
                }
                Ok(vec![r])
            }));
        }
        let cache = RegionCache::new(pd.clone());
        let opts = BatchLoadOptions {
            need_buckets: true,
            ..Default::default()
        };
        let locs = cache
            .batch_locate_key_ranges(None, &[(vec![1], vec![9])], opts)
            .await
            .unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![true]);
        assert_eq!(locs.len(), 1);
        assert_eq!(
            bucket_keys(&locs[0]),
            Some((3, vec![vec![], vec![5], vec![]]))
        );
        assert_eq!(locs[0].bucket_version(), 3);

        // A cache hit returns the cached buckets without asking PD again, with or without
        // `need_buckets` (client-go reads `regionStore.buckets` of the cached region).
        let again = cache
            .batch_locate_key_ranges(None, &[(vec![1], vec![9])], BatchLoadOptions::default())
            .await
            .unwrap();
        assert_eq!(seen.lock().unwrap().len(), 1);
        assert_eq!(
            bucket_keys(&again[0]),
            Some((3, vec![vec![], vec![5], vec![]]))
        );
        let cached = cache
            .get_cached_region_by_ver_id(&loaded.ver_id())
            .await
            .unwrap();
        assert_eq!(cached.bucket_version(), 3);
    }

    #[tokio::test]
    async fn inserted_region_keeps_newer_buckets_of_the_region_it_replaces() {
        let pd = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(pd);
        let v1 = bucketed_region(
            1,
            1,
            vec![],
            vec![],
            Some((4, vec![vec![], vec![5], vec![]])),
        );
        cache.add_region(v1.clone()).await;

        // A newer epoch without buckets inherits the old buckets.
        let v2 = bucketed_region(1, 2, vec![], vec![], None);
        cache.add_region(v2.clone()).await;
        let got = cache
            .get_cached_region_by_ver_id(&v2.ver_id())
            .await
            .unwrap();
        assert_eq!(bucket_keys(&got), Some((4, vec![vec![], vec![5], vec![]])));

        // Older buckets do not replace newer ones.
        let v3 = bucketed_region(
            1,
            3,
            vec![],
            vec![],
            Some((2, vec![vec![], vec![7], vec![]])),
        );
        cache.add_region(v3.clone()).await;
        let got = cache
            .get_cached_region_by_ver_id(&v3.ver_id())
            .await
            .unwrap();
        assert_eq!(got.bucket_version(), 4);

        // Newer buckets replace them, also for the same epoch (no TTL-refresh shortcut).
        let v3_newer = bucketed_region(
            1,
            3,
            vec![],
            vec![],
            Some((6, vec![vec![], vec![8], vec![]])),
        );
        cache.add_region(v3_newer.clone()).await;
        let got = cache
            .get_cached_region_by_ver_id(&v3.ver_id())
            .await
            .unwrap();
        assert_eq!(bucket_keys(&got), Some((6, vec![vec![], vec![8], vec![]])));

        // A batch-loaded region is returned with the buckets it was cached with.
        let mut batch = vec![bucketed_region(1, 4, vec![], vec![], None)];
        cache.insert_regions_batch(&mut batch).await;
        assert_eq!(batch[0].bucket_version(), 6);
    }

    #[tokio::test]
    async fn bucket_version_not_match_replaces_only_stale_buckets() {
        let pd = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(pd);
        let r = bucketed_region(
            7,
            1,
            vec![],
            vec![],
            Some((3, vec![vec![], vec![5], vec![]])),
        );
        let ver_id = r.ver_id();
        cache.add_region(r).await;

        // Not newer: kept.
        cache
            .on_bucket_version_not_match(&ver_id, 3, vec![vec![], vec![9], vec![]])
            .await;
        let got = cache.get_cached_region_by_ver_id(&ver_id).await.unwrap();
        assert_eq!(bucket_keys(&got), Some((3, vec![vec![], vec![5], vec![]])));

        // Newer: replaced by TiKV's keys, region ID filled in.
        cache
            .on_bucket_version_not_match(&ver_id, 4, vec![vec![], vec![9], vec![]])
            .await;
        let got = cache.get_cached_region_by_ver_id(&ver_id).await.unwrap();
        assert_eq!(bucket_keys(&got), Some((4, vec![vec![], vec![9], vec![]])));
        assert_eq!(got.buckets.as_ref().unwrap().region_id, 7);

        // A region without buckets takes them; an uncached epoch is ignored.
        let bare = bucketed_region(8, 1, vec![], vec![], None);
        let bare_ver = bare.ver_id();
        let pd = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(pd);
        cache.add_region(bare).await;
        cache
            .on_bucket_version_not_match(&bare_ver, 1, vec![vec![]])
            .await;
        let mut other = bare_ver.clone();
        other.ver += 1;
        cache
            .on_bucket_version_not_match(&other, 9, vec![vec![]])
            .await;
        let got = cache.get_cached_region_by_ver_id(&bare_ver).await.unwrap();
        assert_eq!(got.bucket_version(), 1);
    }

    #[tokio::test]
    async fn epoch_not_match_regions_inherit_the_old_buckets() {
        let pd = Arc::new(MockRetryClient::default());
        let cache = RegionCache::new(pd);
        let old = bucketed_region(
            1,
            1,
            vec![],
            vec![],
            Some((5, vec![vec![], vec![5], vec![]])),
        );
        let leader = metapb::Peer {
            id: 11,
            store_id: 1,
            ..Default::default()
        };
        let mut old = old;
        Arc::make_mut(&mut old.region).peers = vec![leader.clone()];
        old.leader = Some(leader.clone());
        cache.add_region(old.clone()).await;

        let left = metapb::Region {
            id: 1,
            end_key: vec![5],
            region_epoch: Some(RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![leader.clone()],
            ..Default::default()
        };
        let right = metapb::Region {
            id: 2,
            start_key: vec![5],
            region_epoch: Some(RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![metapb::Peer {
                id: 21,
                store_id: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        let outcome = cache
            .on_region_epoch_not_match(old.ver_id(), Some(1), vec![left.clone(), right.clone()])
            .await;
        assert_eq!(outcome, EpochNotMatchOutcome::Updated);
        for id in [1, 2] {
            let r = cache.get_region_by_id(id).await.unwrap();
            assert_eq!(r.bucket_version(), 5, "region {id}");
        }
    }

    #[tokio::test]
    async fn update_buckets_if_needed_reloads_the_region_from_pd_in_the_background() {
        use std::sync::atomic::Ordering::SeqCst;
        use std::time::Duration;

        let pd = Arc::new(MockRetryClient::default());
        let cached = bucketed_region(
            3,
            1,
            vec![],
            vec![],
            Some((1, vec![vec![], vec![5], vec![]])),
        );
        let ver_id = cached.ver_id();
        let mut fresh = bucketed_region(
            3,
            1,
            vec![],
            vec![],
            Some((2, vec![vec![], vec![3], vec![6], vec![]])),
        );
        fresh.leader = Some(metapb::Peer {
            id: 31,
            store_id: 1,
            ..Default::default()
        });
        pd.regions.lock().await.insert(3, fresh);
        let cache = RegionCache::new(pd.clone());
        cache.add_region(cached).await;

        // Not newer than the cached version: no PD call.
        cache.update_buckets_if_needed(&ver_id, 1).await;
        // Uncached epoch: no PD call.
        let mut other = ver_id.clone();
        other.ver = 9;
        cache.update_buckets_if_needed(&other, 5).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(pd.get_region_count.load(SeqCst), 0);

        cache.update_buckets_if_needed(&ver_id, 2).await;
        let mut got = None;
        for _ in 0..200 {
            let r = cache.get_cached_region_by_ver_id(&ver_id).await.unwrap();
            if r.bucket_version() == 2 {
                got = Some(r);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let got = got.expect("buckets reloaded from PD");
        assert_eq!(
            bucket_keys(&got),
            Some((2, vec![vec![], vec![3], vec![6], vec![]]))
        );
        assert_eq!(pd.get_region_count.load(SeqCst), 1);
    }

    // Mirrors client-go `RegionCache.GetStoresByType(tikvrpc.TiKV)`
    // (`internal/locate/region_cache.go:2061-2065`) while explicitly exercising the cases where
    // `client-rust` represents resolve states via cache presence/metadata rather than a 4-state
    // `resolveState` enum:
    // - empty cache -> empty result, 0 PD RPCs;
    // - Up and Offline TiKV stores with non-empty addresses -> included (sorted by store ID);
    // - TiFlash and TiFlashCompute stores -> excluded;
    // - Tombstone and NodeState::Removed stores -> excluded;
    // - empty-address store (analogous to `unresolved`) -> excluded;
    // - invalidated store (analogous to `needCheck`) -> excluded until re-resolved.
    #[tokio::test]
    async fn get_cached_tikv_stores_matches_client_go_get_stores_by_type_tikv() {
        use std::time::Duration;

        use super::RegionCacheConfig;
        use super::ENGINE_LABEL_KEY;
        use super::ENGINE_LABEL_TIFLASH;
        use super::ENGINE_LABEL_TIFLASH_COMPUTE;

        let pd = Arc::new(MockRetryClient::default());
        let cache = RegionCache::with_config(
            pd.clone(),
            RegionCacheConfig {
                gc_interval: Duration::ZERO,
                store_refresh_interval: Duration::ZERO,
                ..Default::default()
            },
        );

        // 1. Cold cache: returns empty with 0 PD RPCs.
        assert!(cache.get_cached_tikv_stores().await.is_empty());
        assert_eq!(pd.get_all_stores_count.load(SeqCst), 0);
        assert_eq!(pd.get_store_count.load(SeqCst), 0);

        // 2. Populate store_cache with a full mix of store states and engines.
        let up_tikv_1 = metapb::Store {
            id: 10,
            address: "10.0.0.10:20160".to_owned(),
            state: metapb::StoreState::Up as i32,
            ..Default::default()
        };
        let offline_tikv_2 = metapb::Store {
            id: 5,
            address: "10.0.0.5:20160".to_owned(),
            state: metapb::StoreState::Offline as i32,
            ..Default::default()
        };
        let tiflash = metapb::Store {
            id: 20,
            address: "10.0.0.20:3930".to_owned(),
            state: metapb::StoreState::Up as i32,
            labels: vec![metapb::StoreLabel {
                key: ENGINE_LABEL_KEY.to_owned(),
                value: ENGINE_LABEL_TIFLASH.to_owned(),
            }],
            ..Default::default()
        };
        let tiflash_compute = metapb::Store {
            id: 21,
            address: "10.0.0.21:3930".to_owned(),
            state: metapb::StoreState::Up as i32,
            labels: vec![metapb::StoreLabel {
                key: ENGINE_LABEL_KEY.to_owned(),
                value: ENGINE_LABEL_TIFLASH_COMPUTE.to_owned(),
            }],
            ..Default::default()
        };
        let tombstone_tikv = metapb::Store {
            id: 30,
            address: "10.0.0.30:20160".to_owned(),
            state: metapb::StoreState::Tombstone as i32,
            ..Default::default()
        };
        let removed_tikv = metapb::Store {
            id: 31,
            address: "10.0.0.31:20160".to_owned(),
            state: metapb::StoreState::Up as i32,
            node_state: metapb::NodeState::Removed as i32,
            ..Default::default()
        };
        let empty_addr_tikv = metapb::Store {
            id: 40,
            address: String::new(),
            state: metapb::StoreState::Up as i32,
            ..Default::default()
        };

        cache
            .core
            .apply_store_updates(
                vec![
                    Arc::new(up_tikv_1.clone()),
                    Arc::new(offline_tikv_2.clone()),
                    Arc::new(tiflash),
                    Arc::new(tiflash_compute),
                    Arc::new(tombstone_tikv),
                    Arc::new(removed_tikv),
                    Arc::new(empty_addr_tikv),
                ],
                true,
            )
            .await;

        let got = cache.get_cached_tikv_stores().await;
        let ids: Vec<u64> = got.iter().map(|s| s.id).collect();
        // Both Up (10) and Offline (5) TiKV stores are returned, sorted by ID.
        assert_eq!(ids, vec![5, 10]);
        assert_eq!(pd.get_all_stores_count.load(SeqCst), 0);
        assert_eq!(pd.get_store_count.load(SeqCst), 0);

        // 3. Invalidating a store (analogous to client-go `needCheck`) excludes it immediately.
        cache.invalidate_store_cache(10).await;
        let got_after_invalidate = cache.get_cached_tikv_stores().await;
        let ids_after_invalidate: Vec<u64> = got_after_invalidate.iter().map(|s| s.id).collect();
        assert_eq!(ids_after_invalidate, vec![5]);

        // 4. Transitioning a cached store to Tombstone excludes it while keeping it in store_cache.
        let mut store5_tombstone = offline_tikv_2;
        store5_tombstone.state = metapb::StoreState::Tombstone as i32;
        cache
            .core
            .apply_store_updates(vec![Arc::new(store5_tombstone)], true)
            .await;
        assert!(cache.get_cached_tikv_stores().await.is_empty());
        assert_eq!(pd.get_all_stores_count.load(SeqCst), 0);
        assert_eq!(pd.get_store_count.load(SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn waitfree_snapshot_invalidation_epoch_not_match_and_leader_update_visibility() {
        use std::sync::atomic::AtomicU64;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use super::EpochNotMatchOutcome;
        use super::RegionCacheConfig;
        use crate::RegionVerId;

        let make_region =
            |id: u64, ver: u64, conf_ver: u64, start: Vec<u8>, end: Vec<u8>, leader_store: u64| {
                let mut r = metapb::Region {
                    id,
                    start_key: start,
                    end_key: end,
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver,
                        version: ver,
                    }),
                    peers: vec![
                        metapb::Peer {
                            id: id * 10 + 1,
                            store_id: 1,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: id * 10 + 2,
                            store_id: 2,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                };
                let leader = r.peers.iter().find(|p| p.store_id == leader_store).cloned();
                let _ = &mut r;
                RegionWithLeader::new(r, leader)
            };

        let pd = Arc::new(MockRetryClient::default());
        let cache = Arc::new(RegionCache::with_config(
            pd,
            RegionCacheConfig {
                gc_interval: Duration::ZERO,
                store_refresh_interval: Duration::ZERO,
                ..Default::default()
            },
        ));

        // 1. Insert region covering [a, z) at ver=1 and wait for the background publisher to
        //    publish the wait-free snapshot.
        let r_old = make_region(100, 1, 1, b"a".to_vec(), b"z".to_vec(), 1);
        let old_ver = r_old.ver_id();
        cache.add_region(r_old.clone()).await;
        let k_left: Key = b"b".to_vec().into();
        let k_right: Key = b"y".to_vec().into();
        for _ in 0..100 {
            if cache.core.region_read_snap.load().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(cache.core.region_read_snap.load().is_some());
        assert_eq!(
            cache.get_region_by_key(&k_left).await.unwrap().ver_id(),
            old_ver
        );

        // 2. Concurrent readers during update_leader, on_region_epoch_not_match (split), and
        //    invalidate_region_cache.
        // phase 0: initial [a, z) leader=1
        // phase 1: after update_leader -> leader=2 (same ver=1)
        // phase 2: after on_region_epoch_not_match -> split [a, m) id=100 ver=2 & [m, z) id=101 ver=2
        // phase 3: after invalidate_region_cache(id=100 ver=2) -> ver=2 id=100 must NEVER be returned
        let phase = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..6 {
            let c = Arc::clone(&cache);
            let p = Arc::clone(&phase);
            let st = Arc::clone(&stop);
            let kl = k_left.clone();
            let kr = k_right.clone();
            let ov = old_ver.clone();
            readers.push(tokio::spawn(async move {
                while !st.load(Ordering::Acquire) {
                    let cur_phase = p.load(Ordering::Acquire);
                    // get_cached_region_by_ver_id never triggers PD read-through.
                    let old_obs = c.get_cached_region_by_ver_id(&ov).await;
                    if cur_phase >= 2 {
                        // Once on_region_epoch_not_match has returned, old_ver must NEVER appear.
                        assert!(
                            old_obs.is_none(),
                            "observed invalidated old_ver {ov:?} in phase {cur_phase}"
                        );
                    }
                    if let Some(r) = old_obs {
                        // Must be a consistent region with valid leader (either 1 or 2).
                        let l_store = r.leader.as_ref().unwrap().store_id;
                        assert!(l_store == 1 || l_store == 2);
                        if cur_phase == 1 {
                            assert_eq!(l_store, 2, "observed stale leader after update_leader");
                        }
                    }

                    // Check key-range lookup consistency before phase 3 (when id=100 is invalidated).
                    if cur_phase < 3 {
                        if let Some(rl) = c.try_find_cached_region_by_key(b"b", true).await {
                            let v = rl.ver_id();
                            assert!(
                                (v.id == 100 && v.ver == 1 && rl.end_key_bytes() == b"z")
                                    || (v.id == 100 && v.ver == 2 && rl.end_key_bytes() == b"m"),
                                "torn region observed for b: {rl:?}"
                            );
                        }
                        if let Some(rr) = c.try_find_cached_region_by_key(b"y", true).await {
                            let v = rr.ver_id();
                            assert!(
                                (v.id == 100 && v.ver == 1 && rr.start_key_bytes() == b"a")
                                    || (v.id == 101 && v.ver == 2 && rr.start_key_bytes() == b"m"),
                                "torn region observed for y: {rr:?}"
                            );
                        }
                    } else {
                        // Phase 3: id=100 ver=2 has been invalidated; must NEVER be returned.
                        let split_left_ver = RegionVerId {
                            id: 100,
                            conf_ver: 1,
                            ver: 2,
                        };
                        assert!(
                            c.get_cached_region_by_ver_id(&split_left_ver)
                                .await
                                .is_none(),
                            "observed invalidated split-left region after invalidate_region_cache"
                        );
                        assert!(
                            c.try_find_cached_region_by_key(b"b", false).await.is_none(),
                            "observed invalidated key b after invalidate_region_cache"
                        );
                        // Right sibling [m, z) must still be served cleanly.
                        let rr = c.get_region_by_key(&kr).await.unwrap();
                        assert_eq!(rr.id(), 101);
                        assert_eq!(rr.ver_id().ver, 2);
                    }
                    // Also exercise get_region_by_end_key on right region in phase 2+.
                    if cur_phase >= 2 {
                        let _ = c
                            .get_cached_region_by_ver_id(&RegionVerId {
                                id: 101,
                                conf_ver: 1,
                                ver: 2,
                            })
                            .await;
                    }
                    let _ = &kl;
                }
            }));
        }

        tokio::time::sleep(Duration::from_millis(15)).await;

        // Transition 0 -> 1: update_leader to store 2.
        let new_leader = metapb::Peer {
            id: 1002,
            store_id: 2,
            ..Default::default()
        };
        cache
            .update_leader(old_ver.clone(), new_leader)
            .await
            .unwrap();
        phase.store(1, Ordering::Release);
        // Re-warm snapshot under phase 1.
        for _ in 0..32 {
            let r = cache.get_region_by_key(&k_left).await.unwrap();
            assert_eq!(r.leader.as_ref().unwrap().store_id, 2);
        }
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Transition 1 -> 2: on_region_epoch_not_match splits [a, z) into [a, m) & [m, z).
        let split_left = make_region(100, 2, 1, b"a".to_vec(), b"m".to_vec(), 2);
        let split_right = make_region(101, 2, 1, b"m".to_vec(), b"z".to_vec(), 2);
        let outcome = cache
            .on_region_epoch_not_match(
                old_ver.clone(),
                Some(2),
                vec![(*split_left.region).clone(), (*split_right.region).clone()],
            )
            .await;
        assert_eq!(outcome, EpochNotMatchOutcome::Updated);
        phase.store(2, Ordering::Release);
        for _ in 0..32 {
            assert_eq!(
                cache.get_region_by_key(&k_left).await.unwrap().ver_id().ver,
                2
            );
            assert_eq!(cache.get_region_by_key(&k_right).await.unwrap().id(), 101);
        }
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Transition 2 -> 3: invalidate split-left [a, m).
        cache.invalidate_region_cache(split_left.ver_id()).await;
        phase.store(3, Ordering::Release);
        tokio::time::sleep(Duration::from_millis(20)).await;

        stop.store(true, Ordering::Release);
        for h in readers {
            h.await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn snapshot_rebuild_never_publishes_stale_entry_after_concurrent_invalidation() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use super::RegionCacheConfig;
        use crate::RegionVerId;

        let pd = Arc::new(MockRetryClient::default());
        let cache = Arc::new(RegionCache::with_config(
            pd,
            RegionCacheConfig {
                gc_interval: Duration::ZERO,
                store_refresh_interval: Duration::ZERO,
                ..Default::default()
            },
        ));

        let make_reg = |i: u64, ver: u64| {
            let start = format!("k{i:06}").into_bytes();
            let end = format!("k{:06}", i + 1).into_bytes();
            let region = metapb::Region {
                id: i + 1,
                start_key: start,
                end_key: end,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: ver,
                }),
                peers: vec![metapb::Peer {
                    id: i * 10 + 1,
                    store_id: 1,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let leader = region.peers[0].clone();
            RegionWithLeader::new(region, Some(leader))
        };

        for i in 0..64u64 {
            cache.add_region(make_reg(i, 1)).await;
        }

        let stop = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for tid in 0..6u64 {
            let c = Arc::clone(&cache);
            let st = Arc::clone(&stop);
            readers.push(tokio::spawn(async move {
                let mut n = 0u64;
                while !st.load(Ordering::Relaxed) {
                    let i = (n + tid * 7) % 64;
                    let key = format!("k{i:06}a").into_bytes();
                    let _ = c.try_find_cached_region_by_key(&key, false).await;
                    let _ = c
                        .get_cached_region_by_ver_id(&RegionVerId {
                            id: i + 1,
                            conf_ver: 1,
                            ver: 1,
                        })
                        .await;
                    n += 1;
                }
            }));
        }

        // Interleave rapid snapshot rebuilds with invalidations and version bumps.
        for round in 0..40u64 {
            let target = round % 32;
            cache
                .invalidate_region_cache(RegionVerId {
                    id: target + 1,
                    conf_ver: 1,
                    ver: 1,
                })
                .await;
            cache.add_region(make_reg(target + 32, round + 2)).await;
            tokio::task::yield_now().await;
        }

        // Final deterministic state: invalidate 0..32 (ver 1), leave 32..64 at latest ver.
        for i in 0..32u64 {
            cache
                .invalidate_region_cache(RegionVerId {
                    id: i + 1,
                    conf_ver: 1,
                    ver: 1,
                })
                .await;
        }

        stop.store(true, Ordering::Relaxed);
        for h in readers {
            h.await.unwrap();
        }

        // Wait for coalesced background publisher to converge after writers quiesce, then assert
        // snapshot == authoritative map.
        for _ in 0..200 {
            if cache.core.region_read_snap.load().is_some() && !cache.core.is_region_snap_dirty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(cache.core.region_read_snap.load().is_some());
        assert!(!cache.core.is_region_snap_dirty());
        for i in 32..64u64 {
            let key = format!("k{i:06}a").into_bytes();
            assert!(cache
                .try_find_cached_region_by_key(&key, false)
                .await
                .is_some());
        }
        for i in 0..32u64 {
            let key = format!("k{i:06}a").into_bytes();
            assert!(
                cache
                    .try_find_cached_region_by_key(&key, false)
                    .await
                    .is_none(),
                "stale region {i} survived in snapshot!"
            );
            assert!(cache
                .get_cached_region_by_ver_id(&RegionVerId {
                    id: i + 1,
                    conf_ver: 1,
                    ver: 1,
                })
                .await
                .is_none());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stale_snapshot_window_never_returns_old_region_for_split_merge_leader_or_delete() {
        use std::time::Duration;

        use super::EpochNotMatchOutcome;
        use super::RegionCacheConfig;
        use crate::RegionVerId;

        let make_region =
            |id: u64, ver: u64, conf_ver: u64, start: Vec<u8>, end: Vec<u8>, leader_store: u64| {
                let r = metapb::Region {
                    id,
                    start_key: start,
                    end_key: end,
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver,
                        version: ver,
                    }),
                    peers: vec![
                        metapb::Peer {
                            id: id * 10 + 1,
                            store_id: 1,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: id * 10 + 2,
                            store_id: 2,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                };
                let leader = r.peers.iter().find(|p| p.store_id == leader_store).cloned();
                RegionWithLeader::new(r, leader)
            };

        let wait_converged = |cache: Arc<RegionCache<MockRetryClient>>| async move {
            for _ in 0..200 {
                if cache.core.region_read_snap.load().is_some()
                    && !cache.core.is_region_snap_dirty()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            panic!("snapshot did not converge within timeout");
        };

        let pd = Arc::new(MockRetryClient::default());
        let cache = Arc::new(RegionCache::with_config(
            pd,
            RegionCacheConfig {
                gc_interval: Duration::ZERO,
                store_refresh_interval: Duration::ZERO,
                ..Default::default()
            },
        ));

        // Seed [a, z) (id=10, ver=1, leader=1) and wait for initial clean snapshot.
        let r0 = make_region(10, 1, 1, b"a".to_vec(), b"z".to_vec(), 1);
        cache.add_region(r0.clone()).await;
        wait_converged(Arc::clone(&cache)).await;

        // 1. Leader change during stale-snapshot window (before 100ms background rebuild):
        cache
            .update_leader(
                r0.ver_id(),
                metapb::Peer {
                    id: 102,
                    store_id: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(cache.core.is_region_snap_dirty());
        let got = cache
            .get_region_by_key(&Key::from(b"b".to_vec()))
            .await
            .unwrap();
        assert_eq!(got.leader.as_ref().unwrap().store_id, 2);
        let got_by_id = cache.get_region_by_id(10).await.unwrap();
        assert_eq!(got_by_id.leader.as_ref().unwrap().store_id, 2);
        let got_by_ver = cache
            .get_cached_region_by_ver_id(&r0.ver_id())
            .await
            .unwrap();
        assert_eq!(got_by_ver.leader.as_ref().unwrap().store_id, 2);
        wait_converged(Arc::clone(&cache)).await;

        // 2. Split [a, z) -> [a, m) (id=10, ver=2) + [m, z) (id=11, ver=2) during stale window:
        let split_l = make_region(10, 2, 1, b"a".to_vec(), b"m".to_vec(), 2);
        let split_r = make_region(11, 2, 1, b"m".to_vec(), b"z".to_vec(), 2);
        assert_eq!(
            cache
                .on_region_epoch_not_match(
                    r0.ver_id(),
                    Some(2),
                    vec![(*split_l.region).clone(), (*split_r.region).clone()],
                )
                .await,
            EpochNotMatchOutcome::Updated
        );
        assert!(cache.core.is_region_snap_dirty());
        assert!(cache
            .get_cached_region_by_ver_id(&r0.ver_id())
            .await
            .is_none());
        assert_eq!(
            cache
                .get_region_by_key(&Key::from(b"b".to_vec()))
                .await
                .unwrap()
                .ver_id(),
            split_l.ver_id()
        );
        assert_eq!(
            cache
                .get_region_by_key(&Key::from(b"y".to_vec()))
                .await
                .unwrap()
                .ver_id(),
            split_r.ver_id()
        );
        assert_eq!(
            cache
                .get_region_by_end_key(&Key::from(b"m".to_vec()))
                .await
                .unwrap()
                .ver_id(),
            split_l.ver_id()
        );
        let scanned = cache.scan_regions_from_cache(b"a", b"z", 10, true).await;
        assert_eq!(scanned.len(), 2);
        assert_eq!(scanned[0].ver_id(), split_l.ver_id());
        assert_eq!(scanned[1].ver_id(), split_r.ver_id());
        wait_converged(Arc::clone(&cache)).await;

        // 3. Merge [a, m) + [m, z) -> [a, z) (id=10, ver=3) during stale window:
        let merged = make_region(10, 3, 1, b"a".to_vec(), b"z".to_vec(), 1);
        assert_eq!(
            cache
                .on_region_epoch_not_match(
                    split_l.ver_id(),
                    Some(1),
                    vec![(*merged.region).clone()],
                )
                .await,
            EpochNotMatchOutcome::Updated
        );
        assert!(cache.core.is_region_snap_dirty());
        assert!(cache
            .get_cached_region_by_ver_id(&split_l.ver_id())
            .await
            .is_none());
        assert!(cache
            .get_cached_region_by_ver_id(&split_r.ver_id())
            .await
            .is_none());
        assert_eq!(
            cache
                .get_region_by_key(&Key::from(b"b".to_vec()))
                .await
                .unwrap()
                .ver_id(),
            merged.ver_id()
        );
        assert_eq!(
            cache
                .get_region_by_key(&Key::from(b"y".to_vec()))
                .await
                .unwrap()
                .ver_id(),
            merged.ver_id()
        );
        let scanned_after_merge = cache.scan_regions_from_cache(b"a", b"z", 10, true).await;
        assert_eq!(scanned_after_merge.len(), 1);
        assert_eq!(scanned_after_merge[0].ver_id(), merged.ver_id());
        wait_converged(Arc::clone(&cache)).await;

        // 4. Deletion (invalidate_region_cache) during stale window:
        cache.invalidate_region_cache(merged.ver_id()).await;
        assert!(cache.core.is_region_snap_dirty());
        assert!(cache
            .get_cached_region_by_ver_id(&merged.ver_id())
            .await
            .is_none());
        assert!(cache
            .try_find_cached_region_by_key(b"b", false)
            .await
            .is_none());
        assert!(cache
            .scan_regions_from_cache(b"a", b"z", 10, false)
            .await
            .is_empty());
        wait_converged(Arc::clone(&cache)).await;
        assert!(cache
            .get_cached_region_by_ver_id(&merged.ver_id())
            .await
            .is_none());
        assert!(cache
            .core
            .region_read_snap
            .load()
            .as_ref()
            .unwrap()
            .sorted_regions
            .regions
            .is_empty());

        // Verify delta-converged snapshot still works for new inserts in a previously empty cache.
        let r_new = make_region(20, 1, 1, b"d".to_vec(), b"f".to_vec(), 1);
        cache.add_region(r_new.clone()).await;
        assert!(cache.core.is_region_snap_dirty());
        assert_eq!(
            cache
                .get_region_by_key(&Key::from(b"e".to_vec()))
                .await
                .unwrap()
                .ver_id(),
            RegionVerId {
                id: 20,
                conf_ver: 1,
                ver: 1,
            }
        );
        wait_converged(Arc::clone(&cache)).await;
        assert_eq!(
            cache
                .get_region_by_key(&Key::from(b"e".to_vec()))
                .await
                .unwrap()
                .ver_id(),
            r_new.ver_id()
        );
    }

    #[tokio::test]
    async fn snapshot_build_failure_discards_snapshot_and_recovers_with_full_rebuild() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let pd = Arc::new(MockRetryClient::default());
        let cache = Arc::new(RegionCache::new(pd));

        let make_region = |id: u64, ver: u64, start: Vec<u8>, end: Vec<u8>, leader_store: u64| {
            let region = metapb::Region {
                id,
                start_key: start,
                end_key: end,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: ver,
                }),
                peers: vec![
                    metapb::Peer {
                        id: 1,
                        store_id: 1,
                        ..Default::default()
                    },
                    metapb::Peer {
                        id: 2,
                        store_id: 2,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            };
            let leader = metapb::Peer {
                id: leader_store,
                store_id: leader_store,
                ..Default::default()
            };
            RegionWithLeader::new(region, Some(leader))
        };

        let wait_converged = |cache: Arc<RegionCache<MockRetryClient>>| async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while tokio::time::Instant::now() < deadline {
                if cache.core.region_read_snap.load().is_some()
                    && !cache.core.is_region_snap_dirty()
                    && !cache.core.fail_next_snap_build.load(Ordering::Acquire)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            panic!("region_read_snap did not converge after injected build failure");
        };

        // 1. Seed initial regions and wait for the initial clean snapshot.
        let r1 = make_region(1, 1, b"a".to_vec(), b"m".to_vec(), 1);
        let r2 = make_region(2, 1, b"m".to_vec(), b"t".to_vec(), 1);
        cache.add_region(r1.clone()).await;
        cache.add_region(r2.clone()).await;
        wait_converged(Arc::clone(&cache)).await;

        // 2. Inject a panic into the next background delta-apply build AFTER deltas are drained.
        cache
            .core
            .fail_next_snap_build
            .store(true, Ordering::Release);
        let r3 = make_region(3, 1, b"t".to_vec(), b"x".to_vec(), 2);
        cache.add_region(r3.clone()).await;
        let new_leader = metapb::Peer {
            id: 2,
            store_id: 2,
            ..Default::default()
        };
        cache
            .update_leader(r1.ver_id(), new_leader.clone())
            .await
            .unwrap();

        // 3. Wait for the failed delta pass to discard the snapshot and recover via a full rebuild.
        wait_converged(Arc::clone(&cache)).await;
        {
            let snap_guard = cache.core.region_read_snap.load();
            let snap = snap_guard.as_ref().expect("recovered snapshot must exist");
            assert_eq!(
                snap.gen,
                cache.core.region_write_gen.load(Ordering::Acquire)
            );

            let snap_r1 = snap
                .find_by_key(b"b")
                .expect("r1 must be in recovered snap");
            assert!(!snap_r1.is_invalidated());
            assert_eq!(
                snap_r1.region.leader.as_ref().unwrap().store_id,
                2,
                "leader update drained by failed delta pass must be restored by full rebuild"
            );

            let snap_r2 = snap
                .find_by_key(b"n")
                .expect("r2 must be in recovered snap");
            assert!(!snap_r2.is_invalidated());

            let snap_r3 = snap
                .find_by_key(b"u")
                .expect("r3 must be in recovered snap");
            assert!(!snap_r3.is_invalidated());
            assert_eq!(snap_r3.region.ver_id(), r3.ver_id());
        }

        // 4. Subsequent steady-state delta builds continue working cleanly on top of the recovered snapshot.
        let r4 = make_region(4, 1, b"x".to_vec(), b"z".to_vec(), 1);
        cache.add_region(r4.clone()).await;
        wait_converged(Arc::clone(&cache)).await;
        {
            let snap_guard = cache.core.region_read_snap.load();
            let snap = snap_guard.as_ref().unwrap();
            assert!(!cache.core.is_snap_dirty(snap));
            assert_eq!(snap.sorted_regions.regions.len(), 4);
            assert!(snap.find_by_key(b"u").is_some_and(|e| !e.is_invalidated()));
            assert!(snap.find_by_key(b"y").is_some_and(|e| !e.is_invalidated()));
        }
    }

    #[test]
    fn snapshot_rebuild_works_without_tokio_runtime_and_stops_on_shutdown_drop() {
        use std::sync::Weak;
        use std::time::Duration;

        use super::RegionCacheConfig;

        // 1. Outside any Tokio runtime: add/read/invalidate work with zero panic (fallback path).
        let pd = Arc::new(MockRetryClient::default());
        let cache = RegionCache::with_config(
            pd,
            RegionCacheConfig {
                gc_interval: Duration::ZERO,
                store_refresh_interval: Duration::ZERO,
                ..Default::default()
            },
        );
        let region = metapb::Region {
            id: 42,
            start_key: b"a".to_vec(),
            end_key: b"z".to_vec(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            peers: vec![metapb::Peer {
                id: 1,
                store_id: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        let leader = region.peers[0].clone();
        let rwl = RegionWithLeader::new(region, Some(leader));
        futures::executor::block_on(cache.add_region(rwl.clone()));
        assert!(cache.core.region_read_snap.load().is_none());
        assert_eq!(
            futures::executor::block_on(cache.get_region_by_key(&Key::from(b"m".to_vec())))
                .unwrap()
                .ver_id(),
            rwl.ver_id()
        );
        futures::executor::block_on(cache.invalidate_region_cache(rwl.ver_id()));
        assert!(
            futures::executor::block_on(cache.get_cached_region_by_ver_id(&rwl.ver_id())).is_none()
        );

        // 2. Inside a Tokio runtime: dropping RegionCache stops any active rebuild task promptly
        //    and releases the core (Weak::upgrade becomes None).
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let weak_core: Weak<super::RegionCacheCore> = rt.block_on(async {
            let pd = Arc::new(MockRetryClient::default());
            let cache = RegionCache::with_config(
                pd,
                RegionCacheConfig {
                    gc_interval: Duration::ZERO,
                    store_refresh_interval: Duration::ZERO,
                    ..Default::default()
                },
            );
            cache.add_region(rwl.clone()).await;
            let weak = Arc::downgrade(&cache.core);
            drop(cache);
            weak
        });
        for _ in 0..100 {
            if weak_core.upgrade().is_none() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            weak_core.upgrade().is_none(),
            "background snapshot rebuild task leaked RegionCacheCore after Drop"
        );
    }

    #[test]
    #[ignore]
    fn bench_658_region_cache_hit_scaling() {
        use std::hint::black_box;
        use std::sync::Barrier;

        use super::RegionCacheConfig;

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _rt_guard = rt.enter();

        const RUNS: usize = 3;
        const SECS: f64 = 1.5;
        const THREADS: [usize; 3] = [1, 4, 8];
        const NUM_REGIONS: usize = 1024;

        fn median(mut xs: Vec<f64>) -> f64 {
            xs.sort_by(|a, b| a.partial_cmp(b).unwrap());
            xs[xs.len() / 2]
        }

        let build_cache = || -> (Arc<RegionCache<MockRetryClient>>, Vec<Key>, Vec<RegionId>) {
            let pd = Arc::new(MockRetryClient::default());
            let cache = Arc::new(RegionCache::with_config(
                pd,
                RegionCacheConfig {
                    gc_interval: std::time::Duration::ZERO,
                    store_refresh_interval: std::time::Duration::ZERO,
                    ..Default::default()
                },
            ));
            let mut keys = Vec::with_capacity(NUM_REGIONS);
            let mut ids = Vec::with_capacity(NUM_REGIONS);
            let mut stores = Vec::new();
            for s in 1..=8u64 {
                stores.push(Arc::new(metapb::Store {
                    id: s,
                    address: format!("127.0.0.1:{}", 20160 + s),
                    state: metapb::StoreState::Up as i32,
                    ..Default::default()
                }));
            }
            rt.block_on(cache.core.apply_store_updates(stores, false));

            let mut regs = Vec::with_capacity(NUM_REGIONS);
            for i in 0..NUM_REGIONS {
                let start = format!("k{i:06}").into_bytes();
                let end = if i + 1 == NUM_REGIONS {
                    Vec::new()
                } else {
                    format!("k{:06}", i + 1).into_bytes()
                };
                let lookup_key = Key::from(format!("k{i:06}a").into_bytes());
                let store_id = (i as u64 % 8) + 1;
                let region = metapb::Region {
                    id: (i + 1) as u64,
                    start_key: start,
                    end_key: end,
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver: 1,
                        version: 1,
                    }),
                    peers: vec![metapb::Peer {
                        id: (i as u64 + 1) * 10,
                        store_id,
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let leader = region.peers[0].clone();
                regs.push(RegionWithLeader::new(region, Some(leader)));
                keys.push(lookup_key);
                ids.push((i + 1) as u64);
            }
            rt.block_on(cache.insert_regions_batch(&mut regs));
            for _ in 0..200 {
                if cache.core.region_read_snap.load().is_some()
                    && !cache.core.is_region_snap_dirty()
                {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            assert!(cache.core.region_read_snap.load().is_some());
            (cache, keys, ids)
        };

        type BenchWorkFn =
            fn(&RegionCache<MockRetryClient>, &[Key], &[RegionId], usize, u64) -> usize;
        let run_mt = |name: &str, f: BenchWorkFn| {
            println!("\n--- {name} ---");
            let mut s_meds = Vec::new();
            let mut p_meds = Vec::new();
            for &t in &THREADS {
                let mut s_runs = Vec::with_capacity(RUNS);
                let mut p_runs = Vec::with_capacity(RUNS);
                for _ in 0..RUNS {
                    let (c, k, i) = build_cache();
                    let k = Arc::new(k);
                    let i = Arc::new(i);
                    s_runs.push(exec_once(
                        t,
                        move |_| (Arc::clone(&c), Arc::clone(&k), Arc::clone(&i)),
                        f,
                    ));
                    let privs: Vec<_> = (0..t)
                        .map(|_| {
                            let (c, k, i) = build_cache();
                            (c, Arc::new(k), Arc::new(i))
                        })
                        .collect();
                    p_runs.push(exec_once(
                        t,
                        move |tid| {
                            (
                                Arc::clone(&privs[tid].0),
                                Arc::clone(&privs[tid].1),
                                Arc::clone(&privs[tid].2),
                            )
                        },
                        f,
                    ));
                }
                let sm = median(s_runs.clone());
                let pm = median(p_runs.clone());
                s_meds.push((t, sm));
                p_meds.push((t, pm));
                println!(
                    "  t={t}: SHARED {:>10.1} kops/s (runs: {:.1}/{:.1}/{:.1}) | PRIVATE {:>10.1} kops/s | SHARED/PRIVATE = {:5.1}%",
                    sm / 1e3,
                    s_runs[0] / 1e3,
                    s_runs[1] / 1e3,
                    s_runs[2] / 1e3,
                    pm / 1e3,
                    (sm / pm) * 100.0
                );
            }
            println!(
                "  summary: t8/t1 SHARED = {:.2}x | t8 SHARED/PRIVATE = {:.1}%",
                s_meds[2].1 / s_meds[0].1,
                (s_meds[2].1 / p_meds[2].1) * 100.0
            );
        };

        fn exec_once<G, F>(threads: usize, get: G, f: F) -> f64
        where
            G: Fn(
                usize,
            ) -> (
                Arc<RegionCache<MockRetryClient>>,
                Arc<Vec<Key>>,
                Arc<Vec<RegionId>>,
            ),
            F: Fn(&RegionCache<MockRetryClient>, &[Key], &[RegionId], usize, u64) -> usize
                + Send
                + Sync
                + Copy
                + 'static,
        {
            let barrier = Arc::new(Barrier::new(threads + 1));
            let stop = Arc::new(AtomicBool::new(false));
            let mut hs = Vec::with_capacity(threads);
            for tid in 0..threads {
                let (c, k, i) = get(tid);
                let b = Arc::clone(&barrier);
                let st = Arc::clone(&stop);
                hs.push(std::thread::spawn(move || {
                    b.wait();
                    let mut ops = 0u64;
                    let mut acc = 0usize;
                    while !st.load(std::sync::atomic::Ordering::Relaxed) {
                        for _ in 0..128 {
                            acc = acc.wrapping_add(f(&c, &k, &i, tid, ops));
                            ops += 1;
                        }
                    }
                    black_box(acc);
                    ops
                }));
            }
            barrier.wait();
            let t0 = std::time::Instant::now();
            std::thread::sleep(std::time::Duration::from_secs_f64(SECS));
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let mut total = 0u64;
            for h in hs {
                total += h.join().unwrap();
            }
            total as f64 / t0.elapsed().as_secs_f64()
        }

        println!(
            "=== #658 P0 AFTER client-rust RegionCache Read-Hit Scaling Bench ({SECS}s/pt, {RUNS} runs median, {NUM_REGIONS} regions) ==="
        );

        run_mt(
            "5a. RegionCache::get_region_by_key (1 hot key)",
            |c, k, _, _, _| {
                let r = futures::executor::block_on(c.get_region_by_key(&k[512])).unwrap();
                r.region.id as usize
            },
        );

        run_mt(
            "5b. RegionCache::get_region_by_key (1024 regions spread)",
            |c, k, _, tid, ops| {
                let idx = ((ops as usize).wrapping_add(tid * 131)) & (NUM_REGIONS - 1);
                let r = futures::executor::block_on(c.get_region_by_key(&k[idx])).unwrap();
                r.region.id as usize
            },
        );

        run_mt(
            "5c. RegionCache::get_region_by_id + get_store_by_id (rpc_context path, 1024 regions spread)",
            |c, _, ids, tid, ops| {
                let idx = ((ops as usize).wrapping_add(tid * 131)) & (NUM_REGIONS - 1);
                let r = futures::executor::block_on(c.get_region_by_id(ids[idx])).unwrap();
                let s = futures::executor::block_on(c.get_store_by_id(r.get_store_id().unwrap()))
                    .unwrap();
                s.address.len()
            },
        );
    }

    #[test]
    #[ignore]
    fn bench_658_s1_100k_churn() {
        use std::hint::black_box;
        use std::sync::atomic::Ordering;
        use std::sync::Barrier;
        use std::time::{Duration, Instant};

        use super::RegionCacheConfig;

        const NUM_REGIONS: usize = 100_000;
        const READERS: usize = 8;
        const SECS: u64 = 5;

        // Build a tokio multi-thread runtime (so background tasks work when enabled).
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _rt_guard = rt.enter();

        let make_region = |i: usize, ver: u64| {
            let start = format!("k{i:07}").into_bytes();
            let end = if i + 1 == NUM_REGIONS {
                Vec::new()
            } else {
                format!("k{:07}", i + 1).into_bytes()
            };
            let store_id = (i as u64 % 8) + 1;
            let region = metapb::Region {
                id: (i + 1) as u64,
                start_key: start,
                end_key: end,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: ver,
                }),
                peers: vec![metapb::Peer {
                    id: (i as u64 + 1) * 10,
                    store_id,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let leader = region.peers[0].clone();
            RegionWithLeader::new(region, Some(leader))
        };

        let build_100k = || {
            let pd = Arc::new(MockRetryClient::default());
            let cache = Arc::new(RegionCache::with_config(
                pd,
                RegionCacheConfig {
                    gc_interval: Duration::ZERO,
                    store_refresh_interval: Duration::ZERO,
                    ..Default::default()
                },
            ));
            let mut regions = Vec::with_capacity(NUM_REGIONS);
            let mut keys = Vec::with_capacity(NUM_REGIONS);
            for i in 0..NUM_REGIONS {
                regions.push(make_region(i, 1));
                keys.push(Key::from(format!("k{i:07}a").into_bytes()));
            }
            rt.block_on(cache.insert_regions_batch(&mut regions));
            // Warm up read snapshot (past threshold + allow any async builder to finish).
            for k in keys.iter().take(64) {
                let _ = rt.block_on(cache.get_region_by_key(k)).unwrap();
            }
            std::thread::sleep(Duration::from_millis(200));
            (cache, Arc::new(keys))
        };

        // Compact log-linear latency histogram in nanoseconds (covers 0ns..1s accurately).
        // Bucket layout:
        // - 0..1000: 100ns steps (0..100 us)
        // - 1000..1900: 1us steps (100us..1000us)
        // - 1900..2900: 100us steps (1ms..101ms)
        // - 2900..3000: 10ms steps (101ms..1.1s+)
        const HIST_LEN: usize = 3000;
        fn hist_idx(ns: u64) -> usize {
            if ns < 100_000 {
                (ns / 100) as usize
            } else if ns < 1_000_000 {
                1000 + ((ns - 100_000) / 1_000) as usize
            } else if ns < 101_000_000 {
                1900 + ((ns - 1_000_000) / 100_000) as usize
            } else {
                (2900 + ((ns - 101_000_000) / 10_000_000) as usize).min(HIST_LEN - 1)
            }
        }
        fn hist_bucket_us(idx: usize) -> f64 {
            if idx < 1000 {
                (idx as f64 + 0.5) * 0.1
            } else if idx < 1900 {
                100.0 + (idx - 1000) as f64 + 0.5
            } else if idx < 2900 {
                1000.0 + ((idx - 1900) as f64 + 0.5) * 100.0
            } else {
                101_000.0 + ((idx - 2900) as f64 + 0.5) * 10_000.0
            }
        }
        fn percentile_us(hist: &[u64], pct: f64) -> f64 {
            let total: u64 = hist.iter().sum();
            if total == 0 {
                return 0.0;
            }
            let target = ((total as f64) * pct).ceil() as u64;
            let mut acc = 0u64;
            for (i, &c) in hist.iter().enumerate() {
                acc += c;
                if acc >= target {
                    return hist_bucket_us(i);
                }
            }
            hist_bucket_us(hist.len() - 1)
        }

        println!("=== #658 S1 100k-Region Churn Bench ({NUM_REGIONS} regions, {READERS} readers + 1 writer, {SECS}s/rate) ===");
        let (cache, keys) = build_100k();

        for &writes_per_sec in &[0u64, 100u64, 1000u64] {
            let barrier = Arc::new(Barrier::new(READERS + 2));
            let stop = Arc::new(AtomicBool::new(false));
            let handle = rt.handle().clone();

            let mut reader_hs = Vec::with_capacity(READERS);
            for tid in 0..READERS {
                let c = Arc::clone(&cache);
                let k = Arc::clone(&keys);
                let b = Arc::clone(&barrier);
                let st = Arc::clone(&stop);
                let h = handle.clone();
                reader_hs.push(std::thread::spawn(move || {
                    let _g = h.enter();
                    let mut hist = vec![0u64; HIST_LEN];
                    let mut ops = 0u64;
                    let mut max_ns = 0u64;
                    let mut acc = 0usize;
                    let mut rng: u64 = (tid as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                    b.wait();
                    while !st.load(Ordering::Relaxed) {
                        for i in 0..64 {
                            // Fast xorshift64 across all 100,000 regions
                            rng ^= rng << 13;
                            rng ^= rng >> 7;
                            rng ^= rng << 17;
                            let idx = (rng as usize) % NUM_REGIONS;
                            if i & 7 == 0 {
                                // Measure latency on 1/8 of ops (captures every slow op accurately with minimal clock overhead)
                                let t0 = Instant::now();
                                let r = futures::executor::block_on(c.get_region_by_key(&k[idx]))
                                    .unwrap();
                                let ns = t0.elapsed().as_nanos() as u64;
                                hist[hist_idx(ns)] += 1;
                                if ns > max_ns {
                                    max_ns = ns;
                                }
                                acc = acc.wrapping_add(r.region.id as usize);
                            } else {
                                let r = futures::executor::block_on(c.get_region_by_key(&k[idx]))
                                    .unwrap();
                                acc = acc.wrapping_add(r.region.id as usize);
                            }
                            ops += 1;
                        }
                    }
                    black_box(acc);
                    (ops, hist, max_ns)
                }));
            }

            // 1 writer thread paced at `writes_per_sec` (updates version of rotating regions via add_region).
            let wc = Arc::clone(&cache);
            let wb = Arc::clone(&barrier);
            let wst = Arc::clone(&stop);
            let wh = handle.clone();
            let writer_h = std::thread::spawn(move || {
                let _g = wh.enter();
                let mut w_ops = 0u64;
                let mut w_hist = vec![0u64; HIST_LEN];
                let mut w_max_ns = 0u64;
                let mut ver_base = 2u64 + writes_per_sec * 100;
                wb.wait();
                if writes_per_sec > 0 {
                    let interval = Duration::from_nanos(1_000_000_000 / writes_per_sec);
                    let start = Instant::now();
                    let mut next_tick = start;
                    while !wst.load(Ordering::Relaxed) {
                        let now = Instant::now();
                        if now < next_tick {
                            let rem = next_tick - now;
                            if rem > Duration::from_micros(200) {
                                std::thread::sleep(rem - Duration::from_micros(100));
                            } else {
                                std::hint::spin_loop();
                            }
                            continue;
                        }
                        let idx = ((w_ops as usize) * 997) % NUM_REGIONS;
                        ver_base += 1;
                        let reg = make_region(idx, ver_base);
                        let t0 = Instant::now();
                        futures::executor::block_on(wc.add_region(reg));
                        let ns = t0.elapsed().as_nanos() as u64;
                        w_hist[hist_idx(ns)] += 1;
                        if ns > w_max_ns {
                            w_max_ns = ns;
                        }
                        w_ops += 1;
                        next_tick += interval;
                    }
                }
                (w_ops, w_hist, w_max_ns)
            });

            barrier.wait();
            let t0 = Instant::now();
            std::thread::sleep(Duration::from_secs(SECS));
            stop.store(true, Ordering::Relaxed);
            let elapsed = t0.elapsed().as_secs_f64();

            let mut total_ops = 0u64;
            let mut merged = vec![0u64; HIST_LEN];
            let mut max_ns = 0u64;
            for h in reader_hs {
                let (ops, hist, m) = h.join().unwrap();
                total_ops += ops;
                if m > max_ns {
                    max_ns = m;
                }
                for (a, b) in merged.iter_mut().zip(hist.iter()) {
                    *a += *b;
                }
            }
            let (w_ops, w_hist, w_max_ns) = writer_h.join().unwrap();
            println!(
                "  writes={:>4}/s (actual {:>6.1}/s): read {:>8.1} kops/s | read p50={:>6.1}us p99={:>8.1}us p99.9={:>8.1}us max={:>8.1}us | write p99={:>8.1}us max={:>8.1}us",
                writes_per_sec,
                w_ops as f64 / elapsed,
                (total_ops as f64 / elapsed) / 1e3,
                percentile_us(&merged, 0.50),
                percentile_us(&merged, 0.99),
                percentile_us(&merged, 0.999),
                max_ns as f64 / 1e3,
                percentile_us(&w_hist, 0.99),
                w_max_ns as f64 / 1e3,
            );
        }
    }
}
