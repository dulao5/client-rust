// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use futures::prelude::*;
use futures::stream::BoxStream;
use log::{info, warn};
use tokio::sync::RwLock;

use crate::backoff::Backoff;
use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::compat::stream_fn;
use crate::internal_err;
use crate::kv::codec::{self, BytesEncoder};
use crate::metrics::BackoffType;
use crate::pd::is_unimplemented_error;
use crate::pd::retry::RetryClientTrait;
use crate::pd::Cluster;
use crate::pd::DiagHttpClient;
use crate::pd::LowResolutionTs;
use crate::pd::RetryClient;
use crate::pd::SafeTsCache;
use crate::proto::keyspacepb;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::pdpb;
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::region_cache::is_tikv_behind;
use crate::region_cache::BatchLoadOptions;
use crate::region_cache::EpochNotMatchOutcome;
use crate::region_cache::RegionCache;
use crate::region_cache::DEFAULT_REGIONS_PER_BATCH;
use crate::store::liveness::ProbeOutcome;
use crate::store::KvConnect;
use crate::store::Liveness;
use crate::store::PeerStore;
use crate::store::RegionStore;
use crate::store::StoreLiveness;
use crate::store::StoreType;
use crate::store::TikvConnect;
use crate::store::{KvClient, Store};
use crate::transaction::LockResolverState;
use crate::BoundRange;
use crate::Config;
use crate::Error;
use crate::Key;
use crate::Result;
use crate::SecurityManager;
use crate::Timestamp;

/// The PdClient handles all the encoding stuff.
///
/// Raw APIs does not require encoding/decoding at all.
/// All keys in all places (client, PD, TiKV) are in the same encoding (here called "raw format").
///
/// Transactional APIs are a bit complicated.
/// We need encode and decode keys when we communicate with PD, but not with TiKV.
/// We encode keys before sending requests to PD, and decode keys in the response from PD.
/// That's all we need to do with encoding.
///
///  client -encoded-> PD, PD -encoded-> client
///  client -raw-> TiKV, TiKV -raw-> client
///
/// The reason for the behavior is that in transaction mode, TiKV encode keys for MVCC.
/// In raw mode, TiKV doesn't encode them.
/// TiKV tells PD using its internal representation, whatever the encoding is.
/// So if we use transactional APIs, keys in PD are encoded and PD does not know about the encoding stuff.
#[async_trait]
pub trait PdClient: Send + Sync + 'static {
    type KvClient: KvClient + Send + Sync + 'static;

    /// In transactional API, `region` is decoded (keys in raw format).
    async fn map_region_to_store(self: Arc<Self>, region: RegionWithLeader) -> Result<RegionStore>;

    /// [`map_region_to_store`](Self::map_region_to_store) for `peer`, which need not be the leader
    /// of `region`, without keeping the region.
    async fn store_of_peer(
        self: &Arc<Self>,
        region: &RegionWithLeader,
        peer: &metapb::Peer,
    ) -> Result<PeerStore> {
        let mut region = region.clone();
        region.leader = Some(peer.clone());
        let store = self.clone().map_region_to_store(region).await?;
        Ok(PeerStore {
            client: store.client,
            store: store.store,
            address: store.store_address,
        })
    }

    /// In transactional API, the key and returned region are both decoded (keys in raw format).
    async fn region_for_key(&self, key: &Key) -> Result<RegionWithLeader>;

    // go: client-go locate.RegionCache.LocateKey L2
    /// [`region_for_key`](Self::region_for_key), waiting for an unavailable PD on the caller's
    /// budget `bo`.
    async fn locate_key(&self, key: &Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
        loop {
            match self.region_for_key(key).await {
                Err(err) if err.is_pd_rpc_error() => bo.backoff(BackoffType::PdRpc, err).await?,
                result => return result,
            }
        }
    }

    /// In transactional API, `end_key` (empty for unbounded right) and returned region are
    /// decoded (keys in raw format), covering `(start_key, end_key]`.
    async fn region_for_end_key(&self, end_key: &Key) -> Result<RegionWithLeader>;

    // go: client-go locate.RegionCache.LocateEndKey L2
    /// [`region_for_end_key`](Self::region_for_end_key), waiting for an unavailable PD on the
    /// caller's budget `bo`.
    async fn locate_end_key(&self, end_key: &Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
        loop {
            match self.region_for_end_key(end_key).await {
                Err(err) if err.is_pd_rpc_error() => bo.backoff(BackoffType::PdRpc, err).await?,
                result => return result,
            }
        }
    }

    /// In transactional API, the returned region is decoded (keys in raw format)
    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader>;

    /// Look up `ver_id` in the local region cache without querying PD.
    ///
    /// Mirrors client-go `RegionCache.GetCachedRegionWithRLock`
    /// (`internal/locate/region_cache.go:2549-2554`): returns `Ok(None)` when the cache does
    /// not hold this exact `(id, conf_ver, ver)` entry (e.g. invalidated or replaced after a
    /// split/merge).
    ///
    /// In transactional API, the returned region is decoded (keys in raw format).
    async fn cached_region_for_ver_id(
        &self,
        ver_id: &RegionVerId,
    ) -> Result<Option<RegionWithLeader>> {
        match self.region_for_id(ver_id.id).await {
            Ok(region) if region.ver_id() == *ver_id => Ok(Some(region)),
            Ok(_) | Err(Error::RegionNotFoundInResponse { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp>;

    async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
        self.get_timestamp().await
    }

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<u64>;

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64>;

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta>;

    /// In transactional API, `key` is in raw format
    async fn store_for_key(self: Arc<Self>, key: &Key) -> Result<RegionStore> {
        let region = self.region_for_key(key).await?;
        self.map_region_to_store(region).await
    }

    async fn store_for_id(self: Arc<Self>, id: RegionId) -> Result<RegionStore> {
        let region = self.region_for_id(id).await?;
        self.map_region_to_store(region).await
    }

    async fn all_stores(&self) -> Result<Vec<Store>>;

    /// Return active stores together with their PD metadata (`metapb::Store`).
    async fn all_stores_with_meta(&self) -> Result<Vec<(metapb::Store, Store)>> {
        let stores = self.all_stores().await?;
        Ok(stores
            .into_iter()
            .enumerate()
            .map(|(idx, store)| {
                (
                    metapb::Store {
                        id: idx as u64 + 1,
                        ..Default::default()
                    },
                    store,
                )
            })
            .collect())
    }

    /// Return the PD cluster ID captured during handshake (0 extra RPCs).
    fn cluster_id(&self) -> u64 {
        0
    }

    /// Return the attached client-side [`ResourceGroupController`](crate::ResourceGroupController),
    /// if configured.
    fn resource_control(&self) -> Option<Arc<crate::ResourceGroupController>> {
        None
    }

    /// Return the per-client [`StoreLimiter`](crate::store_limit::StoreLimiter), if supported.
    fn store_limiter(&self) -> Option<&Arc<crate::store_limit::StoreLimiter>> {
        None
    }

    /// The network address of `store_id` (cached in `RegionCache`; reads through to PD on miss).
    /// Returns an empty string for test doubles that do not track store addresses.
    async fn store_address(&self, _store_id: StoreId) -> Result<String> {
        Ok(String::new())
    }

    /// The labels of `store_id` (cached in `RegionCache`; reads through to PD on miss).
    /// Returns an empty list for test doubles that do not track store labels.
    async fn store_labels(&self, _store_id: StoreId) -> Result<Vec<metapb::StoreLabel>> {
        Ok(Vec::new())
    }

    /// The lock-resolution state of this cluster client: client-go keeps it per `KVStore` in
    /// its `LockResolver` (resolved-status cache, in-flight region resolves). It lives on the
    /// PD client only because that is what the lock-resolution paths (the `ResolveLock` plan,
    /// the coprocessor, snapshot reads) are handed; it has nothing to do with PD. `None`: no
    /// sharing, every resolution starts from scratch (test doubles).
    fn lock_resolver_state(&self) -> Option<&LockResolverState> {
        None
    }

    /// The low-resolution timestamp of this cluster client (client-go `pdOracle`'s last TSO):
    /// implementors that keep one refresh it in [`PdClient::get_timestamp`]. `None`: callers
    /// fetch a TSO instead.
    fn low_resolution_ts(&self) -> Option<&LowResolutionTs> {
        None
    }

    /// Per-store SafeTS cache (`StoreSafeTS` + `min_safe_ts`) for this cluster client.
    fn safe_ts_cache(&self) -> Option<&SafeTsCache> {
        None
    }

    /// The store liveness state of this cluster client (client-go keeps it on each `Store` of
    /// its region cache). `None`: every store is taken as reachable and never probed (test
    /// doubles).
    fn store_liveness(&self) -> Option<&StoreLiveness> {
        None
    }

    // go: client-go locate.RegionCache.GroupKeysByRegion L3
    fn group_keys_by_region<K, K2>(
        self: Arc<Self>,
        keys: impl Iterator<Item = K> + Send + Sync + 'static,
    ) -> BoxStream<'static, Result<(Vec<K2>, RegionWithLeader)>>
    where
        K: AsRef<Key> + Into<K2> + Send + Sync + 'static,
        K2: Send + Sync + 'static,
    {
        let keys = keys.peekable();
        stream_fn(keys, move |mut keys| {
            let this = self.clone();
            async move {
                if let Some(key) = keys.next() {
                    let region = this.region_for_key(key.as_ref()).await?;
                    let mut grouped = vec![key.into()];
                    while let Some(key) = keys.peek() {
                        if !region.contains(key.as_ref()) {
                            break;
                        }
                        grouped.push(keys.next().unwrap().into());
                    }
                    Ok(Some((keys, (grouped, region))))
                } else {
                    Ok(None)
                }
            }
        })
        .boxed()
    }

    /// Scan up to `limit` regions starting from `start_key` within `[start_key, end_key)`
    /// (empty `end_key` means `+inf`; `limit <= 0` means unlimited).
    ///
    /// In transactional API, keys and returned regions are decoded (raw format).
    // go: pd/client pd.client.ScanRegions L2
    async fn scan_regions(
        &self,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: i32,
    ) -> Result<Vec<RegionWithLeader>> {
        let mut regions = Vec::new();
        let mut cur_start = start_key;
        let max_regions = if limit > 0 {
            Some(limit as usize)
        } else {
            None
        };
        loop {
            if max_regions.is_some_and(|m| regions.len() >= m) {
                break;
            }
            let region = self.region_for_key(&Key::from(cur_start.clone())).await?;
            let region_end = region.region.end_key.clone();
            let done = region_end.is_empty()
                || (!end_key.is_empty() && region_end.as_slice() >= end_key.as_slice());
            if !done && region_end <= cur_start {
                return Err(internal_err!(
                    "PD returned non-advancing region during scan_regions"
                ));
            }
            regions.push(region);
            if done {
                break;
            }
            cur_start = region_end;
        }
        Ok(regions)
    }

    /// Batch scan up to `limit` regions covering `key_ranges`, automatically falling back to
    /// [`PdClient::scan_regions`] when PD returns `Unimplemented`.
    ///
    /// In transactional API, keys and returned regions are decoded (raw format).
    // go: pd/client pd.client.BatchScanRegions L2
    async fn batch_scan_regions(
        &self,
        key_ranges: Vec<pdpb::KeyRange>,
        limit: i32,
        _contain_all_key_range: bool,
        _need_buckets: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        if limit == 0 || key_ranges.is_empty() {
            return Ok(Vec::new());
        }
        let mut remaining = limit;
        let mut out = Vec::new();
        let mut last_end: Option<Vec<u8>> = None;
        for mut range in key_ranges {
            if let Some(ref prev_end) = last_end {
                if prev_end.is_empty() {
                    break;
                }
                if !range.end_key.is_empty() && prev_end.as_slice() >= range.end_key.as_slice() {
                    continue;
                }
                if prev_end.as_slice() > range.start_key.as_slice() {
                    range.start_key = prev_end.clone();
                }
            }
            let batch = self
                .scan_regions(range.start_key, range.end_key, remaining)
                .await?;
            if let Some(last) = batch.last() {
                last_end = Some(last.region.end_key.clone());
            }
            let batch_len = batch.len() as i32;
            out.extend(batch);
            if limit > 0 {
                if batch_len >= remaining {
                    break;
                }
                remaining -= batch_len;
            }
        }
        Ok(out)
    }

    /// Locate all regions covering `ranges` in key order (deduplicating regions that span
    /// multiple ranges), checking cached entries first and batch-loading missing sub-ranges.
    // go: client-go locate.RegionCache.BatchLocateKeyRanges L2
    async fn batch_locate_key_ranges(
        &self,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<RegionWithLeader>> {
        let mut out: Vec<RegionWithLeader> = Vec::new();
        for (start, end) in ranges {
            if !end.is_empty() && start >= end {
                continue;
            }
            let mut key = start.clone();
            loop {
                let region = self.region_for_key(&Key::from(key.clone())).await?;
                let ver_id = region.ver_id();
                let region_end = region.region.end_key.clone();
                if out.last().is_none_or(|l| l.ver_id() != ver_id) {
                    out.push(region.clone());
                }
                if region.contains_by_end(&Key::from(end.clone())) || region_end.is_empty() {
                    break;
                }
                if region_end <= key {
                    return Err(internal_err!(
                        "PD returned non-advancing region during batch_locate_key_ranges"
                    ));
                }
                key = region_end;
            }
        }
        Ok(out)
    }

    /// Backoff-aware variant of [`PdClient::batch_locate_key_ranges`].
    async fn batch_locate_key_ranges_with_backoff<K: AsRef<[u8]> + Sync>(
        &self,
        _bo: &mut Backoff,
        ranges: &[(K, K)],
    ) -> Result<Vec<RegionWithLeader>> {
        let ranges: Vec<(Vec<u8>, Vec<u8>)> = ranges
            .iter()
            .map(|(start, end)| (start.as_ref().to_vec(), end.as_ref().to_vec()))
            .collect();
        self.batch_locate_key_ranges(&ranges).await
    }

    /// [`PdClient::batch_locate_key_ranges_with_backoff`] with client-go's
    /// `WithNeedBuckets()` when `need_buckets`: regions loaded from PD carry their buckets.
    /// Clients without a region cache ignore `need_buckets`.
    // go: client-go locate.WithNeedBuckets L2
    async fn batch_locate_key_ranges_with_options<K: AsRef<[u8]> + Sync>(
        &self,
        bo: &mut Backoff,
        ranges: &[(K, K)],
        _need_buckets: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        self.batch_locate_key_ranges_with_backoff(bo, ranges).await
    }

    /// client-go `RegionCache.LoadRegionsInKeyRange(bo, startKey, endKey)`: every region
    /// overlapping `[start_key, end_key)` (empty `end_key` = `+inf`), listed from PD (not from
    /// the cache) and cached. Clients without a region cache locate the range instead.
    // go: client-go locate.RegionCache.LoadRegionsInKeyRange L2 (opt-in; region-cache-less clients locate the range)
    async fn load_regions_in_key_range(
        &self,
        bo: &mut Backoff,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
    ) -> Result<Vec<RegionWithLeader>> {
        self.batch_locate_key_ranges_with_backoff(bo, &[(start_key, end_key)])
            .await
    }

    /// client-go `RegionCache.OnBucketVersionNotMatch`: replace the cached buckets of `ver_id`
    /// when `version` is newer. Clients without a region cache do nothing.
    // go: client-go locate.RegionCache.OnBucketVersionNotMatch L2
    async fn on_bucket_version_not_match(
        &self,
        _ver_id: &RegionVerId,
        _version: u64,
        _keys: Vec<Vec<u8>>,
    ) {
    }

    /// client-go `RegionCache.UpdateBucketsIfNeeded`: reload `ver_id` from PD in the
    /// background when TiKV reports a newer bucket version than the cached one. Clients without
    /// a region cache do nothing.
    // go: client-go locate.RegionCache.UpdateBucketsIfNeeded L2
    async fn update_buckets_if_needed(&self, _ver_id: &RegionVerId, _latest_buckets_ver: u64) {}

    /// Locate a batch of up to `limit` regions starting from `start_key` up to `end_key` (`None`
    /// = `+inf`), used by [`PdClient::regions_for_range`] for lazy batched range pagination.
    async fn locate_regions_in_range_batch(
        &self,
        start_key: &Key,
        _end_key: Option<&Key>,
        _limit: usize,
    ) -> Result<Vec<RegionWithLeader>> {
        Ok(vec![self.region_for_key(start_key).await?])
    }

    /// Pre-warm cached regions for `ranges` before range grouping when backed by a region cache.
    async fn prewarm_key_ranges(&self, _ranges: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        Ok(())
    }

    /// Returns a Stream which iterates over the contexts for each region covered by range.
    // go: client-go locate.RegionCache.LocateKeyRange L2
    fn regions_for_range(
        self: Arc<Self>,
        range: BoundRange,
    ) -> BoxStream<'static, Result<RegionWithLeader>> {
        let (start_key, end_key) = range.into_keys();
        stream_fn(
            (Some(start_key), VecDeque::<RegionWithLeader>::new()),
            move |(mut cursor, mut buf)| {
                let end_key = end_key.clone();
                let this = self.clone();
                async move {
                    loop {
                        if let Some(region) = buf.pop_front() {
                            let region_end = region.end_key();
                            if end_key
                                .as_ref()
                                .is_some_and(|x| x <= &region_end && !x.is_empty())
                                || region_end.is_empty()
                            {
                                return Ok(Some(((None, VecDeque::new()), region)));
                            }
                            return Ok(Some(((cursor, buf), region)));
                        }

                        let Some(cur_start) = cursor.take() else {
                            return Ok(None);
                        };
                        let batch = this
                            .locate_regions_in_range_batch(
                                &cur_start,
                                end_key.as_ref(),
                                DEFAULT_REGIONS_PER_BATCH as usize,
                            )
                            .await?;
                        if batch.is_empty() {
                            return Err(internal_err!(
                                "PD returned empty regions for range starting at {:?}",
                                cur_start
                            ));
                        }
                        let last_end = batch.last().unwrap().end_key();
                        let done = end_key
                            .as_ref()
                            .is_some_and(|x| x <= &last_end && !x.is_empty())
                            || last_end.is_empty();
                        cursor = if done {
                            None
                        } else {
                            if last_end <= cur_start {
                                return Err(internal_err!(
                                    "PD returned non-advancing region end key during regions_for_range"
                                ));
                            }
                            Some(last_end)
                        };
                        buf.extend(batch);
                    }
                }
            },
        )
        .boxed()
    }

    /// Returns a Stream which iterates over the contexts for ranges in the same region.
    fn group_ranges_by_region(
        self: Arc<Self>,
        mut ranges: Vec<kvrpcpb::KeyRange>,
    ) -> BoxStream<'static, Result<(Vec<kvrpcpb::KeyRange>, RegionWithLeader)>> {
        ranges.reverse();
        stream_fn((false, Some(ranges)), move |(prewarmed, ranges)| {
            let this = self.clone();
            async move {
                let mut ranges = match ranges {
                    None => return Ok(None),
                    Some(r) => r,
                };

                if !prewarmed && !ranges.is_empty() {
                    let coalesced = coalesce_key_ranges(&ranges);
                    if !coalesced.is_empty() {
                        this.prewarm_key_ranges(&coalesced).await?;
                    }
                }

                if let Some(range) = ranges.pop() {
                    let start_key: Key = range.start_key.clone().into();
                    let end_key: Key = range.end_key.clone().into();
                    let region = this.region_for_key(&start_key).await?;
                    let region_end = region.end_key();
                    let mut grouped = vec![];
                    if !region_end.is_empty() && (end_key > region_end || end_key.is_empty()) {
                        grouped.push(make_key_range(start_key.into(), region_end.clone().into()));
                        ranges.push(make_key_range(region_end.into(), end_key.into()));
                        return Ok(Some(((true, Some(ranges)), (grouped, region))));
                    }
                    grouped.push(range);

                    while let Some(range) = ranges.pop() {
                        let start_key: Key = range.start_key.clone().into();
                        let end_key: Key = range.end_key.clone().into();
                        if &*start_key < region.start_key_bytes() || start_key > region_end {
                            ranges.push(range);
                            break;
                        }
                        if !region_end.is_empty() && (end_key > region_end || end_key.is_empty()) {
                            grouped
                                .push(make_key_range(start_key.into(), region_end.clone().into()));
                            ranges.push(make_key_range(region_end.into(), end_key.into()));
                            return Ok(Some(((true, Some(ranges)), (grouped, region))));
                        }
                        grouped.push(range);
                    }
                    Ok(Some(((true, Some(ranges)), (grouped, region))))
                } else {
                    Ok(None)
                }
            }
        })
        .boxed()
    }

    fn decode_region(region: RegionWithLeader, enable_codec: bool) -> Result<RegionWithLeader> {
        decode_region_with_codec(region, enable_codec)
    }

    async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<()>;

    async fn invalidate_region_cache(&self, ver_id: RegionVerId);

    async fn invalidate_store_cache(&self, store_id: StoreId);

    // go: client-go client.RPCClient.CloseAddrVer L2
    /// Drops the connection that `store` was sent over, so that the next request opens a new one.
    /// A connection that replaced it in the meantime stays.
    async fn close_connection(&self, store_id: StoreId, _store: &PeerStore) {
        self.invalidate_store_cache(store_id).await;
    }

    /// Handle an `EpochNotMatch` error using TiKV's `current_regions` payload.
    ///
    /// Cache-backed clients update their local [`RegionCache`] directly without a PD round-trip
    /// when `current_regions` advances the epoch, preserve the cache when TiKV is behind
    /// `ver_id`, and invalidate `ver_id` when `current_regions` is empty or unusable. Callers
    /// pass `leader_hint_store_id` from the cached leader (`region_with_leader.leader`) so
    /// follower/mixed reads never crown a responding follower as the initial leader.
    // go: client-go locate.RegionCache.OnRegionEpochNotMatch L2
    async fn on_region_epoch_not_match(
        &self,
        ver_id: RegionVerId,
        _leader_hint_store_id: Option<StoreId>,
        current_regions: Vec<metapb::Region>,
    ) -> EpochNotMatchOutcome {
        if is_tikv_behind(&ver_id, &current_regions) {
            return EpochNotMatchOutcome::TikvBehind;
        }
        self.invalidate_region_cache(ver_id).await;
        EpochNotMatchOutcome::Invalidated
    }
}

/// Codec-translating wrapper around a PD retry client, matching `client-go` `CodecPDClient`:
/// encodes outgoing query keys/ranges and decodes incoming region boundaries before
/// [`RegionCache`] stores and shares [`Arc<metapb::Region>`](metapb::Region).
// go: client-go locate.CodecPDClient L2
struct CodecRetryClient<C> {
    inner: Arc<C>,
    enable_codec: bool,
}

impl<C> CodecRetryClient<C> {
    // go: client-go apicodec.NewCodecV1 L2
    // go: client-go locate.NewCodecPDClient L2
    fn new(inner: Arc<C>, enable_codec: bool) -> Self {
        Self {
            inner,
            enable_codec,
        }
    }
}

#[async_trait]
impl<C: RetryClientTrait + 'static> RetryClientTrait for CodecRetryClient<C> {
    // go: pd/client pd.client.GetRegion L2
    // go: client-go locate.CodecPDClient.GetRegion L2
    async fn get_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
        let query_key = if self.enable_codec {
            encode_region_key(&key, true)
        } else {
            key
        };
        let region = self.inner.clone().get_region(query_key).await?;
        decode_region_with_codec(region, self.enable_codec)
    }

    // go: pd/client pd.client.GetPrevRegion L2
    // go: client-go locate.CodecPDClient.GetPrevRegion L2
    async fn get_prev_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
        let query_key = if self.enable_codec {
            encode_region_key(&key, true)
        } else {
            key
        };
        let region = self.inner.clone().get_prev_region(query_key).await?;
        decode_region_with_codec(region, self.enable_codec)
    }

    // go: pd/client pd.client.GetRegionByID L2
    // go: client-go locate.CodecPDClient.GetRegionByID L2
    async fn get_region_by_id(self: Arc<Self>, region_id: RegionId) -> Result<RegionWithLeader> {
        let region = self.inner.clone().get_region_by_id(region_id).await?;
        decode_region_with_codec(region, self.enable_codec)
    }

    // go: pd/client pd.client.ScanRegions L2
    // go: client-go locate.CodecPDClient.ScanRegions L2
    async fn scan_regions(
        self: Arc<Self>,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: i32,
    ) -> Result<Vec<RegionWithLeader>> {
        let (enc_start, enc_end) = encode_region_range(&start_key, &end_key, self.enable_codec);
        let regions = self
            .inner
            .clone()
            .scan_regions(enc_start, enc_end, limit)
            .await?;
        regions
            .into_iter()
            .map(|r| decode_region_with_codec(r, self.enable_codec))
            .collect()
    }

    // go: pd/client pd.client.BatchScanRegions L2
    // go: client-go locate.CodecPDClient.BatchScanRegions L2
    async fn batch_scan_regions(
        self: Arc<Self>,
        ranges: Vec<pdpb::KeyRange>,
        limit: i32,
        contain_all_key_range: bool,
        need_buckets: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        let enc_ranges = if self.enable_codec {
            ranges
                .iter()
                .map(|r| {
                    let (start_key, end_key) = encode_region_range(&r.start_key, &r.end_key, true);
                    pdpb::KeyRange { start_key, end_key }
                })
                .collect()
        } else {
            ranges
        };
        let regions = self
            .inner
            .clone()
            .batch_scan_regions(enc_ranges, limit, contain_all_key_range, need_buckets)
            .await?;
        regions
            .into_iter()
            .map(|r| decode_region_with_codec(r, self.enable_codec))
            .collect()
    }

    // go: pd/client pd.client.GetStore L2
    async fn get_store(self: Arc<Self>, id: StoreId) -> Result<Option<metapb::Store>> {
        self.inner.clone().get_store(id).await
    }

    // go: pd/client pd.client.GetAllStores L2
    async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
        self.inner.clone().get_all_stores().await
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        self.inner.clone().get_timestamp().await
    }

    async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
        self.inner.clone().get_timestamp_silent().await
    }

    // go: pd/client pd.client.UpdateGCSafePoint L2
    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<u64> {
        self.inner.clone().update_safepoint(safepoint).await
    }

    // go: pd/client pd.client.GetExternalTimestamp L2
    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        self.inner.clone().get_external_timestamp().await
    }

    // go: pd/client pd.client.LoadKeyspace L2
    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.inner.load_keyspace(keyspace).await
    }
}

/// Base TSO retry sleep budget in milliseconds (`client-go` `transaction.TsoMaxBackoff`,
/// `txnkv/transaction/2pc.go:1619`).
pub const TSO_MAX_BACKOFF_MS: u64 = 15_000;

/// Effective default TSO retry sleep budget in milliseconds matching `client-go`
/// `NewBackofferWithVars(context.Background(), transaction.TsoMaxBackoff, nil)` where
/// `kv.DefaultVars.BackOffWeight = 2` multiplies `maxSleep` to `30_000 ms`
/// (`config/retry/backoff.go:87, 108-109`, `tikv/kv.go:404, 474`).
pub const TSO_DEFAULT_BACKOFF_MS: u64 = TSO_MAX_BACKOFF_MS * 2;

// go: client-go tikv.KVStore.GetTimestampWithRetry L2
// go: client-go tikv.KVStore.getTimestampWithRetry L2
async fn get_timestamp_with_retry<F, Fut>(mut fetch: F) -> Result<Timestamp>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Timestamp>>,
{
    let mut bo = Backoff::time_budget(TSO_DEFAULT_BACKOFF_MS).start();
    loop {
        match fetch().await {
            Ok(ts) => return Ok(ts),
            Err(err) => {
                bo.backoff(BackoffType::PdRpc, err).await?;
            }
        }
    }
}

/// This client converts requests for the logical TiKV cluster into requests
/// for a single TiKV store using PD and internal logic.
pub struct PdRpcClient<KvC: KvConnect + Send + Sync + 'static = TikvConnect, Cl = Cluster> {
    pd: Arc<RetryClient<Cl>>,
    codec_pd: Arc<CodecRetryClient<RetryClient<Cl>>>,
    kv_connect: Arc<KvC>,
    kv_client_cache: Arc<RwLock<HashMap<String, Arc<KvC::KvClient>>>>,
    enable_codec: bool,
    region_cache: Arc<RegionCache<CodecRetryClient<RetryClient<Cl>>>>,
    /// Optional Tokio runtime handle for [`StoreLiveness`] background health-check loops.
    liveness_runtime: OnceLock<tokio::runtime::Handle>,
    /// Optional Tokio runtime handle that opens TiKV store connections, so that their
    /// background tasks (see [`PdRpcClient::set_connection_runtime`]) run there.
    connection_runtime: Arc<OnceLock<tokio::runtime::Handle>>,
    /// See [`PdClient::store_liveness`]; built on first use.
    store_liveness: OnceLock<StoreLiveness>,
    /// See [`PdClient::lock_resolver_state`].
    lock_resolver: LockResolverState,
    /// See [`PdClient::low_resolution_ts`]; built on first use.
    low_resolution_ts: OnceLock<LowResolutionTs>,
    /// See [`PdClient::safe_ts_cache`]; built on first use.
    safe_ts_cache: OnceLock<SafeTsCache>,
    /// Independent diagnostic HTTP/1.1 client for [`crate::DiagClient`]; never shared with
    /// [`RetryClient`]'s `SafeTsCache` [`super::http::PdHttpClient`].
    diag_http: OnceLock<Arc<DiagHttpClient>>,
    /// Optional client-side resource group controller (RU calculation, PD coefficient hot-reload,
    /// and per-group `override_priority`).
    resource_control: ArcSwapOption<crate::ResourceGroupController>,
    /// Per-client per-store in-flight request limiter (`tidb_store_limit`, `0` = unlimited).
    store_limiter: Arc<crate::store_limit::StoreLimiter>,
}

#[async_trait]
impl<KvC: KvConnect + Send + Sync + 'static> PdClient for PdRpcClient<KvC> {
    type KvClient = KvC::KvClient;

    // go: client-go locate.Region.WorkStorePeer L2
    // go: client-go locate.RegionCache.GetTiKVRPCContext L2
    async fn map_region_to_store(self: Arc<Self>, region: RegionWithLeader) -> Result<RegionStore> {
        let (store, kv_client) = self
            .connect_to_store_of(&region, region.get_store_id()?)
            .await?;
        Ok(RegionStore::new(region, kv_client).with_store(store))
    }

    async fn store_of_peer(
        self: &Arc<Self>,
        region: &RegionWithLeader,
        peer: &metapb::Peer,
    ) -> Result<PeerStore> {
        let (store, client) = self.connect_to_store_of(region, peer.store_id).await?;
        Ok(PeerStore {
            client,
            store: Some(store),
            address: String::new(),
        })
    }

    async fn store_address(&self, store_id: StoreId) -> Result<String> {
        Ok(self
            .region_cache
            .get_store_by_id(store_id)
            .await?
            .address
            .clone())
    }

    async fn store_labels(&self, store_id: StoreId) -> Result<Vec<metapb::StoreLabel>> {
        self.region_cache.get_store_labels(store_id).await
    }

    async fn region_for_key(&self, key: &Key) -> Result<RegionWithLeader> {
        self.region_cache.get_region_by_key(key).await
    }

    async fn locate_key(&self, key: &Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
        self.region_cache.locate_key(key, bo).await
    }

    async fn region_for_end_key(&self, end_key: &Key) -> Result<RegionWithLeader> {
        self.region_cache.get_region_by_end_key(end_key).await
    }

    async fn locate_end_key(&self, end_key: &Key, bo: &mut Backoff) -> Result<RegionWithLeader> {
        self.region_cache.locate_end_key(end_key, bo).await
    }

    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        self.region_cache.get_region_by_id(id).await
    }

    async fn cached_region_for_ver_id(
        &self,
        ver_id: &RegionVerId,
    ) -> Result<Option<RegionWithLeader>> {
        // Cache-only lookup matching client-go `RegionCache.GetCachedRegionWithRLock`
        // (`internal/locate/region_cache.go:2549-2554`): never query PD by region ID on miss.
        Ok(self.region_cache.get_cached_region_by_ver_id(ver_id).await)
    }

    // go: client-go locate.CodecPDClient.ScanRegions L2
    async fn scan_regions(
        &self,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: i32,
    ) -> Result<Vec<RegionWithLeader>> {
        self.codec_pd
            .clone()
            .scan_regions(start_key, end_key, limit)
            .await
    }

    // go: client-go locate.CodecPDClient.BatchScanRegions L2
    async fn batch_scan_regions(
        &self,
        key_ranges: Vec<pdpb::KeyRange>,
        limit: i32,
        contain_all_key_range: bool,
        need_buckets: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        if limit == 0 || key_ranges.is_empty() {
            return Ok(Vec::new());
        }
        match self
            .codec_pd
            .clone()
            .batch_scan_regions(
                key_ranges.clone(),
                limit,
                contain_all_key_range,
                need_buckets,
            )
            .await
        {
            Ok(regions) => Ok(regions),
            Err(err) if is_unimplemented_error(&err) => {
                // Fallback to ScanRegions on Unimplemented, keeping decoded key_ranges so
                // `self.scan_regions` performs codec translation once.
                let mut remaining = limit;
                let mut out = Vec::with_capacity(key_ranges.len());
                let mut last_end: Option<Vec<u8>> = None;
                for mut range in key_ranges {
                    if let Some(ref prev_end) = last_end {
                        if prev_end.is_empty() {
                            break;
                        }
                        if !range.end_key.is_empty()
                            && prev_end.as_slice() >= range.end_key.as_slice()
                        {
                            continue;
                        }
                        if prev_end.as_slice() > range.start_key.as_slice() {
                            range.start_key = prev_end.clone();
                        }
                    }
                    let batch = self
                        .scan_regions(range.start_key, range.end_key, remaining)
                        .await?;
                    if let Some(last) = batch.last() {
                        last_end = Some(last.region.end_key.clone());
                    }
                    let batch_len = batch.len() as i32;
                    out.extend(batch);
                    if limit > 0 {
                        if batch_len >= remaining {
                            break;
                        }
                        remaining -= batch_len;
                    }
                }
                Ok(out)
            }
            Err(err) => Err(err),
        }
    }

    // go: client-go locate.RegionCache.BatchLocateKeyRanges L2
    async fn batch_locate_key_ranges(
        &self,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<RegionWithLeader>> {
        let mut bo = DEFAULT_REGION_BACKOFF;
        self.region_cache
            .batch_locate_key_ranges(Some(&mut bo), ranges, BatchLoadOptions::default())
            .await
    }

    // go: client-go locate.RegionCache.BatchLocateKeyRanges L2
    async fn batch_locate_key_ranges_with_backoff<K: AsRef<[u8]> + Sync>(
        &self,
        bo: &mut Backoff,
        ranges: &[(K, K)],
    ) -> Result<Vec<RegionWithLeader>> {
        self.region_cache
            .batch_locate_key_ranges(Some(bo), ranges, BatchLoadOptions::default())
            .await
    }

    // go: client-go locate.RegionCache.BatchLocateKeyRanges L2
    async fn batch_locate_key_ranges_with_options<K: AsRef<[u8]> + Sync>(
        &self,
        bo: &mut Backoff,
        ranges: &[(K, K)],
        need_buckets: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        let opts = BatchLoadOptions {
            need_buckets,
            ..Default::default()
        };
        self.region_cache
            .batch_locate_key_ranges(Some(bo), ranges, opts)
            .await
    }

    // go: client-go locate.RegionCache.LoadRegionsInKeyRange L2
    async fn load_regions_in_key_range(
        &self,
        bo: &mut Backoff,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
    ) -> Result<Vec<RegionWithLeader>> {
        // client-go scanRegions calls handleRegionInfos(..., true): leaderless regions are dropped
        // (never returned or cached), and an all-leaderless batch backs off and retries.
        self.region_cache
            .load_regions_in_key_range(Some(bo), start_key, end_key, true)
            .await
    }

    // go: client-go locate.RegionCache.OnBucketVersionNotMatch L2
    async fn on_bucket_version_not_match(
        &self,
        ver_id: &RegionVerId,
        version: u64,
        keys: Vec<Vec<u8>>,
    ) {
        self.region_cache
            .on_bucket_version_not_match(ver_id, version, keys)
            .await
    }

    // go: client-go locate.RegionCache.UpdateBucketsIfNeeded L2
    async fn update_buckets_if_needed(&self, ver_id: &RegionVerId, latest_buckets_ver: u64) {
        self.region_cache
            .update_buckets_if_needed(ver_id, latest_buckets_ver)
            .await
    }

    // go: client-go locate.RegionCache.LocateKeyRange L2
    async fn locate_regions_in_range_batch(
        &self,
        start_key: &Key,
        end_key: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<RegionWithLeader>> {
        let end_bytes: &[u8] = end_key.map_or(&[], Into::into);
        let mut bo = DEFAULT_REGION_BACKOFF;
        self.region_cache
            .locate_key_range_batch(
                Some(&mut bo),
                start_key.as_ref(),
                end_bytes,
                limit.min(i32::MAX as usize) as i32,
            )
            .await
    }

    async fn prewarm_key_ranges(&self, ranges: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        self.batch_locate_key_ranges(ranges).await.map(|_| ())
    }

    // go: client-go tikv.KVStore.GetLockResolver L3
    fn lock_resolver_state(&self) -> Option<&LockResolverState> {
        Some(&self.lock_resolver)
    }

    fn low_resolution_ts(&self) -> Option<&LowResolutionTs> {
        Some(self.get_or_init_low_resolution_ts())
    }

    fn safe_ts_cache(&self) -> Option<&SafeTsCache> {
        Some(self.get_or_init_safe_ts_cache())
    }

    // go: pd/client pd.client.GetClusterID L1
    fn cluster_id(&self) -> u64 {
        self.pd.cluster_id()
    }

    fn resource_control(&self) -> Option<Arc<crate::ResourceGroupController>> {
        self.resource_control.load_full()
    }

    fn store_limiter(&self) -> Option<&Arc<crate::store_limit::StoreLimiter>> {
        Some(&self.store_limiter)
    }

    fn store_liveness(&self) -> Option<&StoreLiveness> {
        Some(self.store_liveness.get_or_init(|| {
            // The probe resolves the store's current address through the store cache
            // (reloading it from PD after an invalidation, client-go's `reResolve`) and asks
            // the store itself.
            let weak_region_cache = Arc::downgrade(&self.region_cache);
            let kv_connect = self.kv_connect.clone();
            let liveness = StoreLiveness::with_store_probe(Arc::new(move |store_id| {
                let weak_region_cache = weak_region_cache.clone();
                let kv_connect = kv_connect.clone();
                async move {
                    let Some(region_cache) = weak_region_cache.upgrade() else {
                        return ProbeOutcome::Liveness(Liveness::Unknown);
                    };
                    let store = match region_cache.get_store_by_id(store_id).await {
                        Ok(store) => store,
                        Err(e) => {
                            let msg = e.to_string();
                            if msg.contains("invalid store ID") && msg.contains("not found") {
                                return ProbeOutcome::Invalid {
                                    addr: String::new(),
                                    state: "removed",
                                };
                            }
                            warn!(error:% = e; "[health check] failed to re-resolve unhealthy store");
                            return ProbeOutcome::Liveness(Liveness::Unknown);
                        }
                    };
                    if store.state == metapb::StoreState::Tombstone as i32
                        || store.node_state == metapb::NodeState::Removed as i32
                    {
                        let state = if store.node_state == metapb::NodeState::Removed as i32
                            && store.address.is_empty()
                        {
                            "removed"
                        } else {
                            "tombstone"
                        };
                        return ProbeOutcome::Invalid {
                            addr: store.address.clone(),
                            state,
                        };
                    }
                    ProbeOutcome::Liveness(kv_connect.check_liveness(&store.address).await)
                }
                .boxed()
            }));
            let liveness = match self.liveness_runtime.get().cloned() {
                Some(handle) => liveness.with_runtime(handle),
                None => liveness,
            };
            self.region_cache.set_store_liveness(liveness.checker());
            liveness
        }))
    }

    // go: client-go tikv.KVStore.listStoresForUnsafeDestroy L2
    async fn all_stores(&self) -> Result<Vec<Store>> {
        let stores = self.all_stores_with_meta().await?;
        Ok(stores.into_iter().map(|(_, store)| store).collect())
    }

    async fn all_stores_with_meta(&self) -> Result<Vec<(metapb::Store, Store)>> {
        let pb_stores = self.region_cache.read_through_all_stores().await?;
        let mut stores = Vec::with_capacity(pb_stores.len());
        for store in pb_stores {
            let client = self.kv_client_for(&store).await?;
            stores.push((store, Store::new(client)));
        }
        Ok(stores)
    }

    // go: pd/client pd.client.GetTS L2
    // go: client-go oracles.pdOracle.GetTimestamp L2
    // go: client-go tikv.KVStore.getTimestampWithRetry L2
    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        let ts = get_timestamp_with_retry(|| self.pd.clone().get_timestamp()).await?;
        // client-go `GetTimestamp` → `setLastTS` (oracle/oracles/pd.go:220).
        self.get_or_init_low_resolution_ts().set_last_ts(&ts);
        Ok(ts)
    }

    // go: pd/client pd.client.GetTSAsync L2
    // go: client-go oracles.tsFuture.Wait L3
    // go: client-go oracles.pdOracle.GetTimestampAsync L3
    async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
        // Matches `client-go` `oracle/oracles/pd.go:236-250`: `GetTimestampAsync().Wait()`
        // issues a single PD TSO attempt without `TsoMaxBackoff` `BoPDRPC` retries so TiDB's
        // `txnFuture.wait` -> `store.Begin` fallback does not run `getTimestampWithRetry` twice.
        let ts = self.pd.clone().get_timestamp_silent().await?;
        // client-go `tsFuture.Wait` → `setLastTS` (oracle/oracles/pd.go:244).
        self.get_or_init_low_resolution_ts().set_last_ts(&ts);
        Ok(ts)
    }

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<u64> {
        self.pd.clone().update_safepoint(safepoint).await
    }

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        self.pd.clone().get_external_timestamp().await
    }

    async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<()> {
        self.region_cache.update_leader(ver_id, leader).await
    }

    // go: client-go locate.baseReplicaSelector.invalidateRegion L2
    async fn invalidate_region_cache(&self, ver_id: RegionVerId) {
        self.region_cache.invalidate_region_cache(ver_id).await
    }

    // go: client-go client.RPCClient.CloseAddr L3
    // go: client-go locate.baseReplicaSelector.invalidateReplicaStore L3
    async fn invalidate_store_cache(&self, store_id: StoreId) {
        let store = self.region_cache.invalidate_store_cache(store_id).await;
        if let Some(store) = store {
            self.invalidate_kv_client_cache(&store.address).await;
        }
    }

    async fn close_connection(&self, _store_id: StoreId, store: &PeerStore) {
        self.close_kv_client(store.address(), &store.client).await;
    }

    // go: client-go locate.RegionCache.OnRegionEpochNotMatch L2
    async fn on_region_epoch_not_match(
        &self,
        ver_id: RegionVerId,
        leader_hint_store_id: Option<StoreId>,
        current_regions: Vec<metapb::Region>,
    ) -> EpochNotMatchOutcome {
        on_region_epoch_not_match_with_codec(
            &self.region_cache,
            self.enable_codec,
            ver_id,
            leader_hint_store_id,
            current_regions,
        )
        .await
    }

    // go: client-go locate.GetKeyspaceMeta L2
    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.pd.load_keyspace(keyspace).await
    }
}

impl PdRpcClient<TikvConnect, Cluster> {
    // go: pd/client pd.NewClient L2
    pub async fn connect(
        pd_endpoints: &[String],
        config: Config,
        enable_codec: bool,
    ) -> Result<PdRpcClient> {
        PdRpcClient::new(
            config.clone(),
            |security_mgr| {
                TikvConnect::new(
                    security_mgr,
                    config.resolved_tikv_dial_timeout(),
                    config.grpc_max_decoding_message_size,
                )
                .with_connection_count(config.grpc_connection_count)
                .with_batch_config(config.batch.clone())
            },
            |security_mgr| {
                RetryClient::connect_with_retry_and_max_decoding_message_size(
                    pd_endpoints,
                    security_mgr,
                    config.timeout,
                    config.pd_init_max_retries,
                    config.pd_init_retry_interval,
                    config.grpc_max_decoding_message_size,
                )
            },
            enable_codec,
        )
        .await
    }
}

impl<KvC: KvConnect + Send + Sync + 'static, Cl> PdRpcClient<KvC, Cl> {
    // go: pd/client pd.NewClientWithContext L3
    pub async fn new<PdFut, MakeKvC, MakePd>(
        config: Config,
        kv_connect: MakeKvC,
        pd: MakePd,
        enable_codec: bool,
    ) -> Result<PdRpcClient<KvC, Cl>>
    where
        RetryClient<Cl>: RetryClientTrait + 'static,
        PdFut: Future<Output = Result<RetryClient<Cl>>>,
        MakeKvC: FnOnce(Arc<SecurityManager>) -> KvC,
        MakePd: FnOnce(Arc<SecurityManager>) -> PdFut,
    {
        let security_mgr = Arc::new(
            SecurityManager::load_optional(
                config.ca_path.as_deref(),
                config.cert_path.as_deref(),
                config.key_path.as_deref(),
            )?
            .with_keepalive(config.grpc_keepalive_time, config.grpc_keepalive_timeout),
        );

        let pd = Arc::new(pd(security_mgr.clone()).await?);
        let codec_pd = Arc::new(CodecRetryClient::new(pd.clone(), enable_codec));
        let kv_client_cache: Arc<RwLock<HashMap<String, Arc<KvC::KvClient>>>> = Default::default();
        let region_cache = Arc::new(RegionCache::new(codec_pd.clone()));
        let weak_kv_cache = Arc::downgrade(&kv_client_cache);
        region_cache.set_stale_addr_invalidator(Arc::new(move |addrs| {
            let weak_kv_cache = weak_kv_cache.clone();
            async move {
                let Some(cache) = weak_kv_cache.upgrade() else {
                    return;
                };
                let mut guard = cache.write().await;
                for addr in addrs {
                    guard.remove(&addr);
                }
            }
            .boxed()
        }));
        Ok(PdRpcClient {
            pd,
            codec_pd,
            kv_client_cache,
            kv_connect: Arc::new(kv_connect(security_mgr)),
            enable_codec,
            region_cache,
            liveness_runtime: OnceLock::new(),
            connection_runtime: Arc::new(OnceLock::new()),
            store_liveness: OnceLock::new(),
            lock_resolver: LockResolverState::default(),
            low_resolution_ts: OnceLock::new(),
            safe_ts_cache: OnceLock::new(),
            diag_http: OnceLock::new(),
            resource_control: ArcSwapOption::empty(),
            store_limiter: Arc::new(crate::store_limit::StoreLimiter::new(config.store_limit)),
        })
    }

    /// Return the PD cluster ID captured during handshake (0 extra RPCs).
    pub fn cluster_id(&self) -> u64 {
        self.pd.cluster_id()
    }

    /// Dynamically update this client's per-store in-flight request limit (`<= 0` = unlimited).
    pub fn set_store_limit(&self, limit: i64) {
        self.store_limiter.set_limit(limit);
    }

    /// Return this client's current per-store in-flight request limit (`<= 0` = unlimited).
    pub fn store_limit(&self) -> i64 {
        self.store_limiter.limit()
    }

    /// Install or replace the client-side [`ResourceGroupController`](crate::ResourceGroupController).
    pub fn set_resource_control(&self, controller: Option<Arc<crate::ResourceGroupController>>) {
        self.resource_control.store(controller);
    }

    /// Return the currently installed [`ResourceGroupController`](crate::ResourceGroupController),
    /// if any.
    pub fn get_resource_control(&self) -> Option<Arc<crate::ResourceGroupController>> {
        self.resource_control.load_full()
    }

    pub(crate) fn pd_retry_client(&self) -> &Arc<RetryClient<Cl>> {
        &self.pd
    }

    pub(crate) async fn get_cached_tikv_stores(&self) -> Vec<metapb::Store> {
        self.region_cache.get_cached_tikv_stores().await
    }

    #[cfg(test)]
    pub(crate) async fn read_through_all_stores_for_test(&self) -> Result<Vec<metapb::Store>>
    where
        RetryClient<Cl>: RetryClientTrait + 'static,
    {
        self.region_cache.read_through_all_stores().await
    }

    pub(crate) fn security_mgr(&self) -> &Arc<SecurityManager> {
        self.pd.security_mgr()
    }

    pub(crate) fn diag_http_client(&self) -> Arc<DiagHttpClient> {
        Arc::clone(
            self.diag_http
                .get_or_init(|| Arc::new(DiagHttpClient::new())),
        )
    }

    /// Configure the Tokio runtime handle used for [`RegionCache`] background GC, [`StoreLiveness`],
    /// [`LowResolutionTs`], and [`SafeTsCache`] background loops.
    ///
    /// Returns `true` if the handle was installed, or `false` if a handle was already set or
    /// `store_liveness` has already been initialized.
    pub fn set_liveness_runtime(&self, handle: tokio::runtime::Handle) -> bool {
        if self.store_liveness.get().is_some() {
            return false;
        }
        if self.liveness_runtime.set(handle.clone()).is_err() {
            return false;
        }
        self.region_cache.set_runtime(handle.clone());
        if let Some(lr) = self.low_resolution_ts.get() {
            lr.set_runtime(handle.clone());
        }
        if let Some(cache) = self.safe_ts_cache.get() {
            cache.set_runtime(handle);
        }
        true
    }

    /// Configure the Tokio runtime handle on which TiKV store connections are opened.
    ///
    /// Opening a connection starts its background tasks on the current runtime: the gRPC
    /// channel's connection driver and request buffer, and the `BatchCommands` send and receive
    /// loops. Without a handle that is the runtime of whichever request first reaches the store
    /// (or first reaches it again after its connection was dropped), so every later request to
    /// that store, from any runtime, needs that runtime's threads to make progress. With a
    /// handle, these tasks always run on it.
    ///
    /// Returns `true` if the handle was installed, or `false` if a handle was already set.
    /// Connections opened before the call keep their tasks where they are: call this right
    /// after constructing the client, before any request.
    pub fn set_connection_runtime(&self, handle: tokio::runtime::Handle) -> bool {
        self.connection_runtime.set(handle).is_ok()
    }

    /// See [`TransactionClient::with_request_runtimes`](crate::TransactionClient::with_request_runtimes).
    pub fn set_request_runtimes(&self, runtimes: Vec<tokio::runtime::Handle>) -> bool {
        self.kv_connect.set_request_runtimes(runtimes)
    }

    // go: pd/client pd.client.Close L3
    /// Stop any running [`StoreLiveness`] background health-check loops.
    pub fn shutdown_liveness(&self) {
        if let Some(liveness) = self.store_liveness.get() {
            liveness.shutdown();
        }
    }

    async fn kv_client_for(&self, store: &metapb::Store) -> Result<Arc<KvC::KvClient>> {
        self.kv_client_of_type(&store.address, StoreType::of_store(store))
            .await
    }

    #[cfg(test)]
    async fn kv_client(&self, address: &str) -> Result<Arc<KvC::KvClient>> {
        self.kv_client_of_type(address, StoreType::TiKV).await
    }

    /// The client of the store at `address`; a store address belongs to one engine, so the
    /// cache is keyed by the address alone.
    pub(crate) async fn kv_client_of_type(
        &self,
        address: &str,
        store_type: StoreType,
    ) -> Result<Arc<KvC::KvClient>> {
        kv_client_of_type_with(
            &self.kv_connect,
            &self.kv_client_cache,
            self.connection_runtime.get(),
            address,
            store_type,
        )
        .await
    }

    async fn invalidate_kv_client_cache(&self, address: &str) {
        self.kv_client_cache.write().await.remove(address);
    }

    /// Drops `client` from the cache, unless another connection to `address` has replaced it.
    async fn close_kv_client(&self, address: &str, client: &Arc<dyn KvClient + Send + Sync>) {
        let mut cache = self.kv_client_cache.write().await;
        let still_cached = cache.get(address).is_some_and(|cached| {
            Arc::as_ptr(cached).cast::<()>() == Arc::as_ptr(client).cast::<()>()
        });
        if still_cached {
            cache.remove(address);
        }
    }
}

impl<KvC: KvConnect + Send + Sync + 'static> PdRpcClient<KvC> {
    /// A connection to the store `store_id`, which has a replica of `region`.
    async fn connect_to_store_of(
        &self,
        region: &RegionWithLeader,
        store_id: StoreId,
    ) -> Result<(Arc<metapb::Store>, Arc<KvC::KvClient>)> {
        let store = self.region_cache.get_store_by_id(store_id).await?;
        if store.state == metapb::StoreState::Tombstone as i32
            || store.node_state == metapb::NodeState::Removed as i32
            || store.address.is_empty()
        {
            let ver_id = if region.region.region_epoch.is_some() {
                let ver_id = region.ver_id();
                self.region_cache
                    .invalidate_region_cache(ver_id.clone())
                    .await;
                ver_id
            } else {
                RegionVerId {
                    id: region.id(),
                    conf_ver: 0,
                    ver: 0,
                }
            };
            return Err(Error::LeaderNotFound { region: ver_id });
        }
        let kv_client = self.kv_client_for(&store).await?;
        Ok((store, kv_client))
    }

    fn get_or_init_low_resolution_ts(&self) -> &LowResolutionTs {
        self.low_resolution_ts.get_or_init(|| {
            let weak_pd = Arc::downgrade(&self.pd);
            let lr = LowResolutionTs::with_fetcher(Arc::new(move || {
                let weak_pd = weak_pd.clone();
                async move {
                    let pd = weak_pd.upgrade().ok_or_else(|| Error::InternalError {
                        message: "PD client dropped".to_owned(),
                    })?;
                    pd.get_timestamp_silent().await
                }
                .boxed()
            }));
            if let Some(handle) = self.liveness_runtime.get().cloned() {
                lr.set_runtime(handle);
            }
            lr
        })
    }

    fn get_or_init_safe_ts_cache(&self) -> &SafeTsCache {
        self.safe_ts_cache.get_or_init(|| {
            let weak_pd = Arc::downgrade(&self.pd);
            let weak_region_cache = Arc::downgrade(&self.region_cache);
            let weak_kv_connect = Arc::downgrade(&self.kv_connect);
            let weak_kv_client_cache = Arc::downgrade(&self.kv_client_cache);
            let connection_runtime = Arc::clone(&self.connection_runtime);
            let cache = SafeTsCache::with_fetcher(Arc::new(move || {
                let weak_region_cache = weak_region_cache.clone();
                let weak_kv_connect = weak_kv_connect.clone();
                let weak_kv_client_cache = weak_kv_client_cache.clone();
                let connection_runtime = Arc::clone(&connection_runtime);
                async move {
                    let (Some(region_cache), Some(kv_connect), Some(kv_client_cache)) = (
                        weak_region_cache.upgrade(),
                        weak_kv_connect.upgrade(),
                        weak_kv_client_cache.upgrade(),
                    ) else {
                        return Err(Error::InternalError {
                            message: "PD client dropped".to_owned(),
                        });
                    };
                    let pb_stores = region_cache.read_through_all_stores().await?;
                    let mut stores = Vec::with_capacity(pb_stores.len());
                    for store in pb_stores {
                        let client = kv_client_of_type_with(
                            &kv_connect,
                            &kv_client_cache,
                            connection_runtime.get(),
                            &store.address,
                            StoreType::of_store(&store),
                        )
                        .await?;
                        stores.push((store, Store::new(client)));
                    }
                    Ok(stores)
                }
                .boxed()
            }));
            cache.set_pd_min_resolved_ts_fetcher(Arc::new(move |store_ids| {
                let weak_pd = weak_pd.clone();
                async move {
                    let pd = weak_pd.upgrade().ok_or_else(|| Error::InternalError {
                        message: "PD client dropped".to_owned(),
                    })?;
                    pd.get_min_resolved_ts_by_stores_ids(&store_ids).await
                }
                .boxed()
            }));
            if let Some(handle) = self.liveness_runtime.get().cloned() {
                cache.set_runtime(handle);
            }
            cache
        })
    }
}

// go: client-go client.RPCClient.SendRequest L3
// go: client-go client.RPCClient.createConnArray L3
// go: client-go client.RPCClient.getConnArray L3
pub(crate) async fn kv_client_of_type_with<KvC: KvConnect + Send + Sync + 'static>(
    kv_connect: &Arc<KvC>,
    kv_client_cache: &RwLock<HashMap<String, Arc<KvC::KvClient>>>,
    connection_runtime: Option<&tokio::runtime::Handle>,
    address: &str,
    store_type: StoreType,
) -> Result<Arc<KvC::KvClient>> {
    if let Some(cached) = kv_client_cache.read().await.get(address) {
        return Ok(cached.clone());
    }
    info!(endpoint = address; "connect to tikv endpoint");
    let connected = match connection_runtime {
        // Connect in a task on `connection_runtime`: the connection's background tasks are
        // spawned on the runtime that opens it (see `PdRpcClient::set_connection_runtime`).
        Some(handle) => {
            let kv_connect = Arc::clone(kv_connect);
            let address = address.to_owned();
            match handle
                .spawn(async move { kv_connect.connect_store(&address, store_type).await })
                .await
            {
                Ok(res) => res,
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(e) => Err(Error::JoinError(e)),
            }
        }
        None => kv_connect.connect_store(address, store_type).await,
    };
    match connected {
        Ok(client) => {
            let client = Arc::new(client);
            kv_client_cache
                .write()
                .await
                .insert(address.to_owned(), client.clone());
            Ok(client)
        }
        Err(e) => Err(e),
    }
}

// go: client-go apicodec.codecV1.DecodeResponse L3
// go: client-go apicodec.codecV1.decodeRegionError L3
// go: client-go apicodec.codecV2.decodeRegionError L3
// go: client-go locate.RegionCache.OnRegionEpochNotMatch L2
async fn on_region_epoch_not_match_with_codec<C: RetryClientTrait>(
    region_cache: &RegionCache<C>,
    enable_codec: bool,
    ver_id: RegionVerId,
    leader_hint_store_id: Option<StoreId>,
    mut current_regions: Vec<metapb::Region>,
) -> EpochNotMatchOutcome {
    if enable_codec && !current_regions.is_empty() && !is_tikv_behind(&ver_id, &current_regions) {
        for region in &mut current_regions {
            if !region.end_key.is_empty() && region.start_key >= region.end_key {
                region_cache.invalidate_region_cache(ver_id).await;
                return EpochNotMatchOutcome::Invalidated;
            }
            if codec::decode_bytes_in_place(&mut region.start_key, false).is_err()
                || codec::decode_bytes_in_place(&mut region.end_key, false).is_err()
            {
                region_cache.invalidate_region_cache(ver_id).await;
                return EpochNotMatchOutcome::Invalidated;
            }
        }
    }
    region_cache
        .on_region_epoch_not_match(ver_id, leader_hint_store_id, current_regions)
        .await
}

fn make_key_range(start_key: Vec<u8>, end_key: Vec<u8>) -> kvrpcpb::KeyRange {
    let mut key_range = kvrpcpb::KeyRange::default();
    key_range.start_key = start_key;
    key_range.end_key = end_key;
    key_range
}

// go: client-go apicodec.codecV2.EncodeRegionKey L2
// go: client-go apicodec.codecV1.EncodeRegionKey L2
fn encode_region_key(key: &[u8], enable_codec: bool) -> Vec<u8> {
    if enable_codec {
        let mut encoded = Vec::with_capacity(codec::max_encoded_bytes_size(key.len()));
        encoded
            .encode_bytes(key, false)
            .expect("Vec<u8> write cannot fail");
        encoded
    } else {
        // go: client-go apicodec.defaultMemCodec.encodeKey L1
        key.to_vec()
    }
}

// go: client-go apicodec.codecV2.EncodeRegionRange L2
// go: client-go apicodec.codecV1.EncodeRegionRange L2
fn encode_region_range(start: &[u8], end: &[u8], enable_codec: bool) -> (Vec<u8>, Vec<u8>) {
    let enc_start = encode_region_key(start, enable_codec);
    let enc_end = if end.is_empty() {
        Vec::new()
    } else {
        encode_region_key(end, enable_codec)
    };
    (enc_start, enc_end)
}

// go: client-go apicodec.codecV1.DecodeRegionKey L2
// go: client-go apicodec.codecV1.DecodeRegionRange L2
// go: client-go apicodec.codecV2.DecodeRegionRange L3
// go: client-go locate.CodecPDClient.processRegionResult L2
// go: client-go locate.CodecPDClient.decodeRegionKeyInPlace L2
fn decode_region_with_codec(
    mut region: RegionWithLeader,
    enable_codec: bool,
) -> Result<RegionWithLeader> {
    // go: client-go apicodec.defaultMemCodec.decodeKey L1
    if enable_codec {
        let meta = Arc::make_mut(&mut region.region);
        codec::decode_bytes_in_place(&mut meta.start_key, false)?;
        codec::decode_bytes_in_place(&mut meta.end_key, false)?;
        if let Some(buckets) = region.buckets.as_mut() {
            decode_bucket_keys_in_place(&mut Arc::make_mut(buckets).keys)?;
        }
    }
    Ok(region)
}

/// client-go `codecV1.DecodeBucketKeys` (`internal/apicodec/codec_v1.go:219-229`): each key
/// through `DecodeRegionKey`, which keeps an empty key empty (`codec_v1.go:155-160`).
// go: client-go apicodec.codecV1.DecodeBucketKeys L2
fn decode_bucket_keys_in_place(keys: &mut [Vec<u8>]) -> Result<()> {
    for key in keys {
        if !key.is_empty() {
            codec::decode_bytes_in_place(key, false)?;
        }
    }
    Ok(())
}

fn end_key_lt(a: &[u8], b: &[u8]) -> bool {
    match (a.is_empty(), b.is_empty()) {
        (_, true) => !a.is_empty(),
        (true, false) => false,
        (false, false) => a < b,
    }
}

fn coalesce_key_ranges(ranges: &[kvrpcpb::KeyRange]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut intervals: Vec<(Vec<u8>, Vec<u8>)> = ranges
        .iter()
        .filter(|r| r.end_key.is_empty() || r.start_key < r.end_key)
        .map(|r| (r.start_key.clone(), r.end_key.clone()))
        .collect();
    if intervals.is_empty() {
        return intervals;
    }
    intervals.sort_by(|a, b| a.0.cmp(&b.0));
    let mut merged: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(intervals.len());
    for (start, end) in intervals {
        if let Some(last) = merged.last_mut() {
            if last.1.is_empty() || start.as_slice() <= last.1.as_slice() {
                if end_key_lt(&last.1, &end) {
                    last.1 = end;
                }
                continue;
            }
        }
        merged.push((start, end));
    }
    merged
}

#[cfg(test)]
pub mod test {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use futures::executor;
    use futures::executor::block_on;

    use super::*;
    use crate::mock::*;
    use crate::pd::RetryClient;
    use crate::store::KvConnect;
    use crate::Config;

    #[tokio::test]
    async fn test_kv_client_caching() {
        let client = block_on(pd_rpc_client());
        assert_eq!(client.cluster_id(), 0);

        let kv1 = client.kv_client("foo").await.unwrap();
        let kv2 = client.kv_client("bar").await.unwrap();
        let kv3 = client.kv_client("bar").await.unwrap();
        assert!(kv1.addr != kv2.addr);
        assert_eq!(kv2.addr, kv3.addr);
    }

    /// The engine label of the store decides how its client is connected: client-go batches
    /// only to TiKV stores.
    #[tokio::test]
    async fn kv_client_for_connects_by_store_engine() {
        #[derive(Clone)]
        struct TypedConnect {
            seen: Arc<std::sync::Mutex<Vec<(String, StoreType)>>>,
        }

        #[async_trait]
        impl KvConnect for TypedConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, _address: &str) -> Result<Self::KvClient> {
                unreachable!("connect_store is used")
            }

            async fn connect_store(
                &self,
                address: &str,
                store_type: StoreType,
            ) -> Result<Self::KvClient> {
                self.seen
                    .lock()
                    .unwrap()
                    .push((address.to_owned(), store_type));
                Ok(MockKvClient::default())
            }
        }

        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = seen.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| TypedConnect {
                seen: seen_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        let label = |value: &str| metapb::StoreLabel {
            key: "engine".to_owned(),
            value: value.to_owned(),
        };
        let tikv = metapb::Store {
            address: "kv".to_owned(),
            ..Default::default()
        };
        let tiflash = metapb::Store {
            address: "flash".to_owned(),
            labels: vec![label("tiflash")],
            ..Default::default()
        };
        let compute = metapb::Store {
            address: "compute".to_owned(),
            labels: vec![label("tiflash_compute")],
            ..Default::default()
        };
        for store in [&tikv, &tiflash, &compute] {
            client.kv_client_for(store).await.unwrap();
        }
        assert_eq!(
            seen.lock().unwrap().clone(),
            [
                ("kv".to_owned(), StoreType::TiKV),
                ("flash".to_owned(), StoreType::TiFlash),
                ("compute".to_owned(), StoreType::TiFlashCompute),
            ]
        );
    }

    #[tokio::test]
    async fn test_kv_client_cache_hits_lazily() {
        #[derive(Clone)]
        struct CountingConnect {
            connects: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for CountingConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                self.connects.fetch_add(1, Ordering::SeqCst);
                let mut client = MockKvClient::default();
                client.addr = address.to_owned();
                Ok(client)
            }
        }

        let connects = Arc::new(AtomicUsize::new(0));
        let connects_clone = connects.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| CountingConnect {
                connects: connects_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        let kv1 = client.kv_client("foo").await.unwrap();
        let kv2 = client.kv_client("foo").await.unwrap();
        assert_eq!(kv1.addr, "foo");
        assert_eq!(kv2.addr, "foo");
        assert_eq!(connects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_kv_client_cache_reconnects_after_invalidation() {
        #[derive(Clone)]
        struct CountingConnect {
            connects: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvConnect for CountingConnect {
            type KvClient = MockKvClient;

            async fn connect(&self, address: &str) -> Result<Self::KvClient> {
                self.connects.fetch_add(1, Ordering::SeqCst);
                let mut client = MockKvClient::default();
                client.addr = address.to_owned();
                Ok(client)
            }
        }

        let connects = Arc::new(AtomicUsize::new(0));
        let connects_clone = connects.clone();
        let client = PdRpcClient::new(
            Config::default(),
            move |_| CountingConnect {
                connects: connects_clone.clone(),
            },
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        let kv1 = client.kv_client("foo").await.unwrap();
        client.invalidate_kv_client_cache("foo").await;
        let kv2 = client.kv_client("foo").await.unwrap();
        assert_eq!(kv1.addr, "foo");
        assert_eq!(kv2.addr, "foo");
        assert_eq!(connects.load(Ordering::SeqCst), 2);

        // `close_kv_client` takes the connection that failed, not the one that replaced it.
        let failed: Arc<dyn KvClient + Send + Sync> = kv1;
        client.close_kv_client("foo", &failed).await;
        let kv3 = client.kv_client("foo").await.unwrap();
        assert!(Arc::ptr_eq(&kv2, &kv3));
        let failed: Arc<dyn KvClient + Send + Sync> = kv2;
        client.close_kv_client("foo", &failed).await;
        client.kv_client("foo").await.unwrap();
        assert_eq!(connects.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn test_group_keys_by_region() {
        let client = MockPdClient::default();

        // FIXME This only works if the keys are in order of regions. Not sure if
        // that is a reasonable constraint.
        let tasks: Vec<Key> = vec![
            vec![1].into(),
            vec![2].into(),
            vec![3].into(),
            vec![5, 2].into(),
            vec![12].into(),
            vec![11, 4].into(),
        ];

        let stream = Arc::new(client).group_keys_by_region(tasks.into_iter());
        let mut stream = executor::block_on_stream(stream);

        let result: Vec<Key> = stream.next().unwrap().unwrap().0;
        assert_eq!(
            result,
            vec![
                vec![1].into(),
                vec![2].into(),
                vec![3].into(),
                vec![5, 2].into()
            ]
        );
        assert_eq!(
            stream.next().unwrap().unwrap().0,
            vec![vec![12].into(), vec![11, 4].into()]
        );
        assert!(stream.next().is_none());
    }

    #[test]
    fn test_regions_for_range() {
        let client = Arc::new(MockPdClient::default());
        let k1: Key = vec![1].into();
        let k2: Key = vec![5, 2].into();
        let k3: Key = vec![11, 4].into();
        let range1 = (k1, k2.clone()).into();
        let mut stream = executor::block_on_stream(client.clone().regions_for_range(range1));
        assert_eq!(stream.next().unwrap().unwrap().id(), 1);
        assert!(stream.next().is_none());

        let range2 = (k2, k3).into();
        let mut stream = executor::block_on_stream(client.regions_for_range(range2));
        assert_eq!(stream.next().unwrap().unwrap().id(), 1);
        assert_eq!(stream.next().unwrap().unwrap().id(), 2);
        assert!(stream.next().is_none());
    }

    #[test]
    fn test_group_ranges_by_region() {
        let client = Arc::new(MockPdClient::default());
        let k1 = vec![1];
        let k2 = vec![5, 2];
        let k3 = vec![11, 4];
        let k4 = vec![16, 4];
        let k5 = vec![250, 251];
        let k6 = vec![255, 251];
        let k_split = vec![10];
        let range1 = make_key_range(k1.clone(), k2.clone());
        let range2 = make_key_range(k1.clone(), k3.clone());
        let range3 = make_key_range(k2.clone(), k4.clone());
        let ranges = vec![range1, range2, range3];

        let mut stream = executor::block_on_stream(client.clone().group_ranges_by_region(ranges));
        let ranges1 = stream.next().unwrap().unwrap();
        let ranges2 = stream.next().unwrap().unwrap();
        let ranges3 = stream.next().unwrap().unwrap();
        let ranges4 = stream.next().unwrap().unwrap();

        assert_eq!(ranges1.1.id(), 1);
        assert_eq!(
            ranges1.0,
            vec![
                make_key_range(k1.clone(), k2.clone()),
                make_key_range(k1.clone(), k_split.clone()),
            ]
        );
        assert_eq!(ranges2.1.id(), 2);
        assert_eq!(ranges2.0, vec![make_key_range(k_split.clone(), k3.clone())]);
        assert_eq!(ranges3.1.id(), 1);
        assert_eq!(ranges3.0, vec![make_key_range(k2.clone(), k_split.clone())]);
        assert_eq!(ranges4.1.id(), 2);
        assert_eq!(ranges4.0, vec![make_key_range(k_split, k4.clone())]);
        assert!(stream.next().is_none());

        let range1 = make_key_range(k1.clone(), k2.clone());
        let range2 = make_key_range(k3.clone(), k4.clone());
        let range3 = make_key_range(k5.clone(), k6.clone());
        let ranges = vec![range1, range2, range3];
        stream = executor::block_on_stream(client.group_ranges_by_region(ranges));
        let ranges1 = stream.next().unwrap().unwrap();
        let ranges2 = stream.next().unwrap().unwrap();
        let ranges3 = stream.next().unwrap().unwrap();
        assert_eq!(ranges1.1.id(), 1);
        assert_eq!(ranges1.0, vec![make_key_range(k1, k2)]);
        assert_eq!(ranges2.1.id(), 2);
        assert_eq!(ranges2.0, vec![make_key_range(k3, k4)]);
        assert_eq!(ranges3.1.id(), 3);
        assert_eq!(ranges3.0, vec![make_key_range(k5, k6)]);
    }

    #[tokio::test]
    async fn test_set_liveness_runtime_and_shutdown() {
        let client = pd_rpc_client().await;
        // Safe to call shutdown before store_liveness is initialized.
        client.shutdown_liveness();

        let handle = tokio::runtime::Handle::current();
        assert!(client.set_liveness_runtime(handle.clone()));
        // Second attempt fails because OnceLock is already set.
        assert!(!client.set_liveness_runtime(handle));
        assert!(client.liveness_runtime.get().is_some());

        // Populate store_liveness and verify shutdown_liveness stops it cleanly.
        let calls = Arc::new(AtomicUsize::new(0));
        let probe_calls = calls.clone();
        let liveness = client.store_liveness.get_or_init(|| {
            StoreLiveness::with_timing_and_runtime(
                Arc::new(move |_| {
                    probe_calls.fetch_add(1, Ordering::SeqCst);
                    async { Some(Liveness::Unreachable) }.boxed()
                }),
                std::time::Duration::from_secs(1),
                std::time::Duration::from_secs(60),
                client.liveness_runtime.get().cloned(),
            )
        });
        assert_eq!(liveness.check(1).await, Liveness::Unreachable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        client.shutdown_liveness();
        // After shutdown, check does not run additional probes.
        assert_eq!(liveness.check(2).await, Liveness::Reachable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Setting runtime after store_liveness is already initialized returns false.
        let client2 = pd_rpc_client().await;
        client2.store_liveness.get_or_init(|| {
            StoreLiveness::new(Arc::new(|_| async { Some(Liveness::Reachable) }.boxed()))
        });
        assert!(!client2.set_liveness_runtime(tokio::runtime::Handle::current()));
    }

    #[test]
    fn decode_region_with_codec_decodes_bucket_keys_like_codec_v1() {
        let enc = |k: &[u8]| encode_region_key(k, true);
        let region = RegionWithLeader::new(
            metapb::Region {
                id: 1,
                start_key: enc(b"a"),
                end_key: vec![],
                region_epoch: Some(metapb::RegionEpoch::default()),
                ..Default::default()
            },
            None,
        )
        .with_buckets(Some(metapb::Buckets {
            region_id: 1,
            version: 2,
            keys: vec![enc(b"a"), enc(b"tabc123456"), vec![]],
            ..Default::default()
        }));
        let decoded = decode_region_with_codec(region.clone(), true).unwrap();
        assert_eq!(decoded.region.start_key, b"a".to_vec());
        assert_eq!(
            decoded.buckets.as_ref().unwrap().keys,
            vec![b"a".to_vec(), b"tabc123456".to_vec(), vec![]]
        );
        // Without the codec the bucket keys are kept as PD sent them.
        let raw = decode_region_with_codec(region.clone(), false).unwrap();
        assert_eq!(raw.buckets, region.buckets);
    }

    #[tokio::test]
    async fn test_on_region_epoch_not_match_with_codec_validation_and_decode() {
        #[derive(Default)]
        struct NoPdRpcRetryClient {
            get_region_calls: AtomicUsize,
        }

        #[async_trait]
        impl RetryClientTrait for NoPdRpcRetryClient {
            async fn get_region(self: Arc<Self>, _key: Vec<u8>) -> Result<RegionWithLeader> {
                self.get_region_calls.fetch_add(1, Ordering::SeqCst);
                unreachable!("unexpected PD get_region call")
            }

            async fn get_prev_region(self: Arc<Self>, _key: Vec<u8>) -> Result<RegionWithLeader> {
                unreachable!("unexpected PD get_prev_region call")
            }

            async fn get_region_by_id(
                self: Arc<Self>,
                _region_id: RegionId,
            ) -> Result<RegionWithLeader> {
                unreachable!("unexpected PD get_region_by_id call")
            }

            async fn get_store(self: Arc<Self>, _id: StoreId) -> Result<Option<metapb::Store>> {
                unreachable!("unexpected PD get_store call")
            }

            async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
                unreachable!("unexpected PD get_all_stores call")
            }

            async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
                unreachable!("unexpected PD get_timestamp call")
            }

            async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
                unreachable!("unexpected PD get_timestamp_silent call")
            }

            async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
                unreachable!("unexpected PD update_safepoint call")
            }

            async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
                unreachable!("unexpected PD get_external_timestamp call")
            }

            async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
                unreachable!("unexpected PD load_keyspace call")
            }
        }

        let retry = Arc::new(NoPdRpcRetryClient::default());
        let region_cache = RegionCache::new(retry.clone());

        let peer_41 = metapb::Peer {
            id: 101,
            store_id: 41,
            ..Default::default()
        };
        let peer_42 = metapb::Peer {
            id: 102,
            store_id: 42,
            ..Default::default()
        };
        let initial = RegionWithLeader::new(
            metapb::Region {
                id: 1,
                start_key: vec![],
                end_key: vec![],
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![peer_41.clone()],
                ..Default::default()
            },
            Some(peer_41.clone()),
        );
        let initial_ver = initial.ver_id();
        region_cache.add_region(initial).await;

        let encoded_split: Vec<u8> = Key::from(b"m".to_vec()).to_encoded().into();
        let split_left = metapb::Region {
            id: 1,
            start_key: vec![],
            end_key: encoded_split.clone(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![peer_41.clone(), peer_42.clone()],
            ..Default::default()
        };
        let split_right = metapb::Region {
            id: 2,
            start_key: encoded_split,
            end_key: vec![],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![peer_42, peer_41.clone()],
            ..Default::default()
        };
        assert_eq!(
            on_region_epoch_not_match_with_codec(
                &region_cache,
                true,
                initial_ver.clone(),
                Some(42),
                vec![split_left, split_right],
            )
            .await,
            EpochNotMatchOutcome::Updated
        );
        assert!(region_cache
            .get_cached_region_by_ver_id(&initial_ver)
            .await
            .is_none());

        let left_decoded = region_cache
            .get_region_by_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap();
        let left_hit2 = region_cache
            .get_region_by_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&left_decoded.region, &left_hit2.region));
        assert_eq!(left_decoded.id(), 1);
        assert_eq!(left_decoded.start_key(), Key::EMPTY);
        assert_eq!(left_decoded.end_key(), Key::from(b"m".to_vec()));
        assert_eq!(left_decoded.leader.unwrap().store_id, 42);

        let right_decoded = region_cache
            .get_region_by_key(&Key::from(b"z".to_vec()))
            .await
            .unwrap();
        assert_eq!(right_decoded.id(), 2);
        assert_eq!(right_decoded.start_key(), Key::from(b"m".to_vec()));
        assert_eq!(right_decoded.end_key(), Key::EMPTY);
        assert_eq!(right_decoded.leader.as_ref().unwrap().store_id, 42);
        assert_eq!(retry.get_region_calls.load(Ordering::SeqCst), 0);

        // TiKV-behind still preserves the newer cached epoch under enable_codec = true.
        let right_ver = right_decoded.ver_id();
        let behind = metapb::Region {
            id: 2,
            start_key: b"raw".to_vec(),
            end_key: vec![],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            peers: vec![peer_41],
            ..Default::default()
        };
        assert_eq!(
            on_region_epoch_not_match_with_codec(
                &region_cache,
                true,
                right_ver.clone(),
                Some(41),
                vec![behind],
            )
            .await,
            EpochNotMatchOutcome::TikvBehind
        );
        assert!(region_cache
            .get_cached_region_by_ver_id(&right_ver)
            .await
            .is_some());

        // Non-encoded boundaries under enable_codec invalidate cleanly without poisoning decode_region.
        let malformed = metapb::Region {
            id: 2,
            start_key: b"raw".to_vec(),
            end_key: vec![],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 3,
            }),
            peers: vec![metapb::Peer {
                id: 201,
                store_id: 41,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            on_region_epoch_not_match_with_codec(
                &region_cache,
                true,
                right_ver.clone(),
                Some(41),
                vec![malformed.clone()],
            )
            .await,
            EpochNotMatchOutcome::Invalidated
        );
        assert!(region_cache
            .get_cached_region_by_ver_id(&right_ver)
            .await
            .is_none());

        // Under enable_codec = false, raw boundaries are stored as-is.
        let raw_v2 = RegionWithLeader::new(
            metapb::Region {
                id: 3,
                start_key: b"raw".to_vec(),
                end_key: vec![],
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![metapb::Peer {
                    id: 301,
                    store_id: 41,
                    ..Default::default()
                }],
                ..Default::default()
            },
            Some(metapb::Peer {
                id: 301,
                store_id: 41,
                ..Default::default()
            }),
        );
        let raw_v2_ver = raw_v2.ver_id();
        region_cache.add_region(raw_v2).await;
        assert_eq!(
            on_region_epoch_not_match_with_codec(
                &region_cache,
                false,
                raw_v2_ver,
                Some(41),
                vec![metapb::Region { id: 3, ..malformed }],
            )
            .await,
            EpochNotMatchOutcome::Updated
        );
    }

    #[tokio::test]
    async fn pd_rpc_client_propagates_ca_only_tls_and_keepalive() {
        let temp = tempfile::tempdir().unwrap();
        let ca_path = temp.path().join("ca.pem");
        let cert_path = temp.path().join("cert.pem");
        let key_path = temp.path().join("key.pem");
        std::fs::write(&ca_path, b"ca").unwrap();
        std::fs::write(&cert_path, b"cert").unwrap();
        std::fs::write(&key_path, b"key").unwrap();

        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kv_cap = captured.clone();
        let pd_cap = captured.clone();
        let cfg = Config::default().with_ca(&ca_path).with_grpc_keepalive(
            std::time::Duration::from_secs(20),
            std::time::Duration::from_secs(5),
        );
        PdRpcClient::new(
            cfg,
            move |sm| {
                kv_cap.lock().unwrap().push(sm);
                MockKvConnect
            },
            move |sm| async move {
                pd_cap.lock().unwrap().push(sm.clone());
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .unwrap();

        {
            let sms = captured.lock().unwrap();
            assert_eq!(sms.len(), 2);
            for sm in sms.iter() {
                assert!(sm.is_tls_enabled());
                assert!(!sm.has_client_identity());
                assert_eq!(sm.keepalive_time(), std::time::Duration::from_secs(20));
                assert_eq!(sm.keepalive_timeout(), std::time::Duration::from_secs(5));
            }
            assert!(Arc::ptr_eq(&sms[0], &sms[1]));
        }

        // Partial TLS credentials fail at client construction time.
        let partial_cfg = Config::default().with_security(&ca_path, &cert_path, "");
        let err = PdRpcClient::new(
            partial_cfg,
            |_| MockKvConnect,
            |sm| async move {
                Ok(RetryClient::new_with_cluster(
                    sm,
                    Config::default().timeout,
                    MockCluster,
                ))
            },
            false,
        )
        .await
        .err()
        .expect("partial TLS paths must fail");
        assert!(
            format!("{err}").contains("both client certificate and private key"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_pd_rpc_client_batch_locate_regions_for_range_group_ranges_and_codec() {
        use std::convert::Infallible;
        use std::task::Context;
        use std::task::Poll;

        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct RangePdServer {
            addr: String,
            encoded: bool,
            unimplemented_batch: Arc<std::sync::atomic::AtomicBool>,
            get_region_calls: Arc<AtomicUsize>,
            scan_calls: Arc<AtomicUsize>,
            batch_scan_calls: Arc<AtomicUsize>,
            seen_batch_reqs: Arc<std::sync::Mutex<Vec<pdpb::BatchScanRegionsRequest>>>,
            seen_get_region_need_buckets: Arc<std::sync::Mutex<Vec<bool>>>,
        }

        impl NamedService for RangePdServer {
            const NAME: &'static str = "pdpb.PD";
        }

        struct FnUnary<Req, Resp, F>(F, std::marker::PhantomData<fn(Req) -> Resp>);
        impl<Req, Resp, F> UnaryService<Req> for FnUnary<Req, Resp, F>
        where
            F: FnMut(
                tonic::Request<Req>,
            ) -> std::result::Result<tonic::Response<Resp>, tonic::Status>,
        {
            type Response = Resp;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, req: tonic::Request<Req>) -> Self::Future {
                futures::future::ready((self.0)(req))
            }
        }

        fn hdr() -> Option<pdpb::ResponseHeader> {
            Some(pdpb::ResponseHeader {
                cluster_id: 77,
                ..Default::default()
            })
        }

        fn make_regions(encoded: bool) -> Vec<pdpb::Region> {
            let enc = |raw: &[u8]| -> Vec<u8> {
                if raw.is_empty() || !encoded {
                    raw.to_vec()
                } else {
                    Key::from(raw.to_vec()).to_encoded().into()
                }
            };
            let specs = [
                (1u64, b"" as &[u8], b"k1" as &[u8]),
                (2u64, b"k1", b"k2"),
                (3u64, b"k2", b"k3"),
                (4u64, b"k3", b""),
            ];
            specs
                .into_iter()
                .map(|(id, s, e)| pdpb::Region {
                    region: Some(metapb::Region {
                        id,
                        start_key: enc(s),
                        end_key: enc(e),
                        region_epoch: Some(metapb::RegionEpoch {
                            conf_ver: 1,
                            version: 1,
                        }),
                        peers: vec![metapb::Peer {
                            id: id * 10,
                            store_id: 41,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    leader: Some(metapb::Peer {
                        id: id * 10,
                        store_id: 41,
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .collect()
        }

        fn filter_regions(
            regions: &[pdpb::Region],
            start_key: &[u8],
            end_key: &[u8],
            limit: i32,
        ) -> Vec<pdpb::Region> {
            let mut out = Vec::new();
            for r in regions {
                let meta = r.region.as_ref().unwrap();
                if !meta.end_key.is_empty() && meta.end_key.as_slice() <= start_key {
                    continue;
                }
                if !end_key.is_empty() && meta.start_key.as_slice() >= end_key {
                    break;
                }
                out.push(r.clone());
                if limit > 0 && out.len() >= limit as usize {
                    break;
                }
            }
            out
        }

        impl<B> Service<http::Request<B>> for RangePdServer
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;

            fn poll_ready(
                &mut self,
                _: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                let path = req.uri().path().to_owned();
                let state = self.clone();
                Box::pin(async move {
                    let all_regions = make_regions(state.encoded);
                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            let svc = FnUnary(
                                move |_: tonic::Request<pdpb::GetMembersRequest>| {
                                    let member = pdpb::Member {
                                        member_id: 1,
                                        client_urls: vec![state.addr.clone()],
                                        ..Default::default()
                                    };
                                    Ok(tonic::Response::new(pdpb::GetMembersResponse {
                                        header: hdr(),
                                        members: vec![member.clone()],
                                        leader: Some(member),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/GetRegion" => {
                            let svc = FnUnary(
                                move |r: tonic::Request<pdpb::GetRegionRequest>| {
                                    state.get_region_calls.fetch_add(1, Ordering::SeqCst);
                                    let inner = r.into_inner();
                                    state
                                        .seen_get_region_need_buckets
                                        .lock()
                                        .unwrap()
                                        .push(inner.need_buckets);
                                    let key = inner.region_key;
                                    let matched = all_regions.iter().find(|reg| {
                                        let m = reg.region.as_ref().unwrap();
                                        key.as_slice() >= m.start_key.as_slice()
                                            && (m.end_key.is_empty()
                                                || key.as_slice() < m.end_key.as_slice())
                                    });
                                    // One bucket per region, keyed by its (encoded) bounds.
                                    let buckets = matched
                                        .filter(|_| inner.need_buckets)
                                        .and_then(|m| m.region.as_ref())
                                        .map(|m| metapb::Buckets {
                                            region_id: m.id,
                                            version: 1,
                                            keys: vec![m.start_key.clone(), m.end_key.clone()],
                                            ..Default::default()
                                        });
                                    Ok(tonic::Response::new(pdpb::GetRegionResponse {
                                        header: hdr(),
                                        region: matched.and_then(|m| m.region.clone()),
                                        leader: matched.and_then(|m| m.leader.clone()),
                                        buckets,
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/ScanRegions" => {
                            let svc = FnUnary(
                                move |r: tonic::Request<pdpb::ScanRegionsRequest>| {
                                    state.scan_calls.fetch_add(1, Ordering::SeqCst);
                                    let inner = r.into_inner();
                                    let matched = filter_regions(
                                        &all_regions,
                                        &inner.start_key,
                                        &inner.end_key,
                                        inner.limit,
                                    );
                                    Ok(tonic::Response::new(pdpb::ScanRegionsResponse {
                                        header: hdr(),
                                        regions: matched,
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/BatchScanRegions" => {
                            let svc = FnUnary(
                                move |r: tonic::Request<pdpb::BatchScanRegionsRequest>| {
                                    state.batch_scan_calls.fetch_add(1, Ordering::SeqCst);
                                    let inner = r.into_inner();
                                    state.seen_batch_reqs.lock().unwrap().push(inner.clone());
                                    if state.unimplemented_batch.load(Ordering::SeqCst) {
                                        return Err(tonic::Status::unimplemented(
                                            "BatchScanRegions not supported",
                                        ));
                                    }
                                    let mut out: Vec<pdpb::Region> = Vec::new();
                                    for kr in &inner.ranges {
                                        let rem = if inner.limit > 0 {
                                            let left = inner.limit - out.len() as i32;
                                            if left <= 0 {
                                                break;
                                            }
                                            left
                                        } else {
                                            inner.limit
                                        };
                                        for m in filter_regions(
                                            &all_regions,
                                            &kr.start_key,
                                            &kr.end_key,
                                            rem,
                                        ) {
                                            if out.last().is_none_or(|p| {
                                                p.region.as_ref().unwrap().id
                                                    != m.region.as_ref().unwrap().id
                                            }) {
                                                out.push(m);
                                            }
                                        }
                                    }
                                    Ok(tonic::Response::new(pdpb::BatchScanRegionsResponse {
                                        header: hdr(),
                                        regions: out,
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        for enable_codec in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("{}", listener.local_addr().unwrap());
            let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
            let state = RangePdServer {
                addr: endpoint.clone(),
                encoded: enable_codec,
                unimplemented_batch: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                get_region_calls: Arc::new(AtomicUsize::new(0)),
                scan_calls: Arc::new(AtomicUsize::new(0)),
                batch_scan_calls: Arc::new(AtomicUsize::new(0)),
                seen_batch_reqs: Arc::new(std::sync::Mutex::new(Vec::new())),
                seen_get_region_need_buckets: Arc::new(std::sync::Mutex::new(Vec::new())),
            };
            let server = tokio::spawn(
                Server::builder()
                    .add_service(state.clone())
                    .serve_with_incoming(incoming),
            );

            let client = Arc::new(
                PdRpcClient::connect(
                    std::slice::from_ref(&endpoint),
                    Config::default(),
                    enable_codec,
                )
                .await
                .unwrap(),
            );

            // 1. Cold `batch_locate_key_ranges` across empty start and empty +inf end loads all 4
            // regions in 1 BatchScanRegions RPC and decodes boundaries cleanly.
            let locs = client
                .batch_locate_key_ranges(&[(vec![], b"k25".to_vec()), (b"k28".to_vec(), vec![])])
                .await
                .unwrap();
            assert_eq!(
                locs.iter().map(|r| r.id()).collect::<Vec<_>>(),
                vec![1, 2, 3, 4]
            );
            assert!(locs[0].region.start_key.is_empty());
            assert_eq!(locs[0].region.end_key, b"k1");
            assert_eq!(locs[3].region.start_key, b"k3");
            assert!(locs[3].region.end_key.is_empty());
            assert_eq!(state.batch_scan_calls.load(Ordering::SeqCst), 1);
            assert_eq!(state.get_region_calls.load(Ordering::SeqCst), 0);

            if enable_codec {
                let sent = &state.seen_batch_reqs.lock().unwrap()[0].ranges;
                assert_eq!(sent[0].start_key, encode_region_key(&[], true));
                assert!(sent[1].end_key.is_empty());
            }

            // 2. Warm `regions_for_range` and `group_ranges_by_region` issue 0 extra PD RPCs.
            let streamed: Vec<_> = client
                .clone()
                .regions_for_range(BoundRange::from((Vec::<u8>::new(), Vec::<u8>::new())))
                .try_collect()
                .await
                .unwrap();
            assert_eq!(streamed.len(), 4);
            let grouped: Vec<_> = client
                .clone()
                .group_ranges_by_region(vec![
                    make_key_range(b"a".to_vec(), b"k25".to_vec()),
                    make_key_range(b"k15".to_vec(), b"z".to_vec()),
                ])
                .try_collect()
                .await
                .unwrap();
            assert!(!grouped.is_empty());
            assert_eq!(state.batch_scan_calls.load(Ordering::SeqCst), 1);
            assert_eq!(state.scan_calls.load(Ordering::SeqCst), 0);
            assert_eq!(state.get_region_calls.load(Ordering::SeqCst), 0);

            // 3. Cold client with `Unimplemented` on `BatchScanRegions` cleanly falls back to
            // `ScanRegions` for `regions_for_range` and `group_ranges_by_region`, and for direct
            // `batch_scan_regions` passthrough.
            state.unimplemented_batch.store(true, Ordering::SeqCst);
            let client2 = Arc::new(
                PdRpcClient::connect(
                    std::slice::from_ref(&endpoint),
                    Config::default(),
                    enable_codec,
                )
                .await
                .unwrap(),
            );
            let batch_before = state.batch_scan_calls.load(Ordering::SeqCst);
            let scans_before = state.scan_calls.load(Ordering::SeqCst);

            let grouped2: Vec<_> = client2
                .clone()
                .group_ranges_by_region(vec![
                    make_key_range(b"a".to_vec(), b"k2".to_vec()),
                    make_key_range(b"k2".to_vec(), b"z".to_vec()),
                ])
                .try_collect()
                .await
                .unwrap();
            assert_eq!(grouped2.len(), 4);
            assert!(state.batch_scan_calls.load(Ordering::SeqCst) > batch_before);
            assert!(state.scan_calls.load(Ordering::SeqCst) > scans_before);
            assert_eq!(state.get_region_calls.load(Ordering::SeqCst), 0);

            let direct = client2
                .batch_scan_regions(
                    vec![pdpb::KeyRange {
                        start_key: b"k1".to_vec(),
                        end_key: b"k3".to_vec(),
                    }],
                    128,
                    false,
                    false,
                )
                .await
                .unwrap();
            assert_eq!(
                direct.iter().map(|r| r.id()).collect::<Vec<_>>(),
                vec![2, 3]
            );

            // 4. A single-key load asks PD for buckets (client-go `loadRegion` always passes
            // `opt.WithBuckets()`) and keeps them, decoded like the region bounds.
            let client3 = Arc::new(
                PdRpcClient::connect(
                    std::slice::from_ref(&endpoint),
                    Config::default(),
                    enable_codec,
                )
                .await
                .unwrap(),
            );
            let get_before = state.get_region_calls.load(Ordering::SeqCst);
            let r2 = client3
                .region_for_key(&b"k15".to_vec().into())
                .await
                .unwrap();
            assert_eq!(
                state.get_region_calls.load(Ordering::SeqCst),
                get_before + 1
            );
            assert_eq!(
                state.seen_get_region_need_buckets.lock().unwrap().last(),
                Some(&true)
            );
            assert_eq!(r2.id(), 2);
            assert_eq!(
                r2.buckets.as_ref().unwrap().keys,
                vec![b"k1".to_vec(), b"k2".to_vec()]
            );

            server.abort();
        }
    }

    #[tokio::test]
    async fn test_pd_rpc_client_range_methods_recover_from_transient_gap_and_reject_tombstone_store(
    ) {
        use std::convert::Infallible;
        use std::task::Context;
        use std::task::Poll;

        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct TransientPdServer {
            addr: String,
            gap_remaining: Arc<AtomicUsize>,
            batch_scan_calls: Arc<AtomicUsize>,
            tombstone_store_41: Arc<std::sync::atomic::AtomicBool>,
        }

        impl NamedService for TransientPdServer {
            const NAME: &'static str = "pdpb.PD";
        }

        struct FnUnary<Req, Resp, F>(F, std::marker::PhantomData<fn(Req) -> Resp>);
        impl<Req, Resp, F> UnaryService<Req> for FnUnary<Req, Resp, F>
        where
            F: FnMut(
                tonic::Request<Req>,
            ) -> std::result::Result<tonic::Response<Resp>, tonic::Status>,
        {
            type Response = Resp;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, req: tonic::Request<Req>) -> Self::Future {
                futures::future::ready((self.0)(req))
            }
        }

        fn hdr() -> Option<pdpb::ResponseHeader> {
            Some(pdpb::ResponseHeader {
                cluster_id: 77,
                ..Default::default()
            })
        }

        fn pb_reg(id: u64, s: &[u8], e: &[u8]) -> pdpb::Region {
            let leader = metapb::Peer {
                id: id * 10,
                store_id: 41,
                ..Default::default()
            };
            pdpb::Region {
                region: Some(metapb::Region {
                    id,
                    start_key: s.to_vec(),
                    end_key: e.to_vec(),
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver: 1,
                        version: 1,
                    }),
                    peers: vec![leader.clone()],
                    ..Default::default()
                }),
                leader: Some(leader),
                ..Default::default()
            }
        }

        impl<B> Service<http::Request<B>> for TransientPdServer
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;

            fn poll_ready(
                &mut self,
                _: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                let path = req.uri().path().to_owned();
                let state = self.clone();
                Box::pin(async move {
                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            let svc = FnUnary(
                                move |_: tonic::Request<pdpb::GetMembersRequest>| {
                                    let member = pdpb::Member {
                                        member_id: 1,
                                        client_urls: vec![state.addr.clone()],
                                        ..Default::default()
                                    };
                                    Ok(tonic::Response::new(pdpb::GetMembersResponse {
                                        header: hdr(),
                                        members: vec![member.clone()],
                                        leader: Some(member),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/BatchScanRegions" => {
                            let svc = FnUnary(
                                move |_: tonic::Request<pdpb::BatchScanRegionsRequest>| {
                                    state.batch_scan_calls.fetch_add(1, Ordering::SeqCst);
                                    let left = state.gap_remaining.load(Ordering::SeqCst);
                                    let regions = if left > 0 {
                                        state.gap_remaining.store(left - 1, Ordering::SeqCst);
                                        vec![pb_reg(1, b"", b"k1"), pb_reg(3, b"k2", b"")]
                                    } else {
                                        vec![
                                            pb_reg(1, b"", b"k1"),
                                            pb_reg(2, b"k1", b"k2"),
                                            pb_reg(3, b"k2", b""),
                                        ]
                                    };
                                    Ok(tonic::Response::new(pdpb::BatchScanRegionsResponse {
                                        header: hdr(),
                                        regions,
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/GetStore" => {
                            let svc = FnUnary(
                                move |r: tonic::Request<pdpb::GetStoreRequest>| {
                                    let id = r.into_inner().store_id;
                                    let st = if id == 41
                                        && state.tombstone_store_41.load(Ordering::SeqCst)
                                    {
                                        metapb::StoreState::Tombstone as i32
                                    } else {
                                        metapb::StoreState::Up as i32
                                    };
                                    Ok(tonic::Response::new(pdpb::GetStoreResponse {
                                        header: hdr(),
                                        store: Some(metapb::Store {
                                            id,
                                            address: state.addr.clone(),
                                            state: st,
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/GetAllStores" => {
                            let svc = FnUnary(
                                move |_: tonic::Request<pdpb::GetAllStoresRequest>| {
                                    let st = if state.tombstone_store_41.load(Ordering::SeqCst) {
                                        metapb::StoreState::Tombstone as i32
                                    } else {
                                        metapb::StoreState::Up as i32
                                    };
                                    Ok(tonic::Response::new(pdpb::GetAllStoresResponse {
                                        header: hdr(),
                                        stores: vec![metapb::Store {
                                            id: 41,
                                            address: state.addr.clone(),
                                            state: st,
                                            ..Default::default()
                                        }],
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("{}", listener.local_addr().unwrap());
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let state = TransientPdServer {
            addr: endpoint.clone(),
            gap_remaining: Arc::new(AtomicUsize::new(2)),
            batch_scan_calls: Arc::new(AtomicUsize::new(0)),
            tombstone_store_41: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let server = tokio::spawn(
            Server::builder()
                .add_service(state.clone())
                .serve_with_incoming(incoming),
        );

        let client = Arc::new(
            PdRpcClient::connect(std::slice::from_ref(&endpoint), Config::default(), false)
                .await
                .unwrap(),
        );

        // 1. `regions_for_range` (`bo = None` caller) recovers cleanly from 2 transient gaps.
        let streamed: Vec<_> = client
            .clone()
            .regions_for_range(BoundRange::from((Vec::<u8>::new(), Vec::<u8>::new())))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(streamed.len(), 3);
        assert_eq!(state.batch_scan_calls.load(Ordering::SeqCst), 3);

        // 2. Cold `group_ranges_by_region` (`prewarm_key_ranges`, `bo = None` caller) also recovers
        // cleanly from transient scan gaps.
        let client2 = Arc::new(
            PdRpcClient::connect(std::slice::from_ref(&endpoint), Config::default(), false)
                .await
                .unwrap(),
        );
        state.gap_remaining.store(2, Ordering::SeqCst);
        let before = state.batch_scan_calls.load(Ordering::SeqCst);
        let grouped: Vec<_> = client2
            .clone()
            .group_ranges_by_region(vec![make_key_range(b"a".to_vec(), b"z".to_vec())])
            .try_collect()
            .await
            .unwrap();
        assert_eq!(grouped.len(), 3);
        assert_eq!(state.batch_scan_calls.load(Ordering::SeqCst) - before, 3);

        // 3. `map_region_to_store` rejects Tombstone stores and invalidates the cached region.
        state.tombstone_store_41.store(true, Ordering::SeqCst);
        let reg1 = streamed[0].clone();
        let ver1 = reg1.ver_id();
        assert!(client
            .cached_region_for_ver_id(&ver1)
            .await
            .unwrap()
            .is_some());
        let err = client
            .clone()
            .map_region_to_store(reg1)
            .await
            .err()
            .unwrap();
        assert!(
            matches!(err, Error::LeaderNotFound { ref region } if region == &ver1),
            "expected LeaderNotFound for tombstone store, got {err:?}"
        );
        assert!(client
            .cached_region_for_ver_id(&ver1)
            .await
            .unwrap()
            .is_none());

        server.abort();
    }

    #[tokio::test]
    async fn test_pd_rpc_client_shares_arc_region_and_store_across_hits() {
        use std::convert::Infallible;
        use std::task::{Context, Poll};

        use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
        use tonic::server::{NamedService, UnaryService};
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct AllocSharePdServer {
            addr: String,
            enable_codec: bool,
            get_region_calls: Arc<AtomicUsize>,
            get_region_by_id_calls: Arc<AtomicUsize>,
            get_store_calls: Arc<AtomicUsize>,
        }

        impl NamedService for AllocSharePdServer {
            const NAME: &'static str = "pdpb.PD";
        }

        impl<B> Service<http::Request<B>> for AllocSharePdServer
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;

            fn poll_ready(
                &mut self,
                _: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                let path = req.uri().path().to_owned();
                let state = self.clone();
                Box::pin(async move {
                    let hdr = || {
                        Some(pdpb::ResponseHeader {
                            cluster_id: 77,
                            ..Default::default()
                        })
                    };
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
                    let (start_key, end_key) = encode_region_range(b"a", b"z", state.enable_codec);
                    let meta = metapb::Region {
                        id: 1,
                        start_key,
                        end_key,
                        region_epoch: Some(metapb::RegionEpoch {
                            conf_ver: 1,
                            version: 1,
                        }),
                        peers: vec![peer1.clone(), peer2],
                        ..Default::default()
                    };

                    struct FnSvc<F, Req, Resp>(F, std::marker::PhantomData<(Req, Resp)>);
                    impl<F, Req, Resp> UnaryService<Req> for FnSvc<F, Req, Resp>
                    where
                        F: FnMut(
                                tonic::Request<Req>,
                            )
                                -> std::result::Result<tonic::Response<Resp>, tonic::Status>
                            + Send,
                    {
                        type Response = Resp;
                        type Future = futures::future::Ready<
                            std::result::Result<tonic::Response<Resp>, tonic::Status>,
                        >;
                        fn call(&mut self, req: tonic::Request<Req>) -> Self::Future {
                            futures::future::ready((self.0)(req))
                        }
                    }

                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            let addr = state.addr.clone();
                            let svc = FnSvc(
                                move |_req: tonic::Request<pdpb::GetMembersRequest>| {
                                    let member = pdpb::Member {
                                        member_id: 1,
                                        client_urls: vec![addr.clone()],
                                        ..Default::default()
                                    };
                                    Ok(tonic::Response::new(pdpb::GetMembersResponse {
                                        header: hdr(),
                                        members: vec![member.clone()],
                                        leader: Some(member),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(svc, req)
                                .await
                        }
                        "/pdpb.PD/GetRegion" => {
                            let svc = FnSvc(
                                move |_req: tonic::Request<pdpb::GetRegionRequest>| {
                                    state.get_region_calls.fetch_add(1, Ordering::SeqCst);
                                    Ok(tonic::Response::new(pdpb::GetRegionResponse {
                                        header: hdr(),
                                        region: Some(meta.clone()),
                                        leader: Some(peer1.clone()),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(svc, req)
                                .await
                        }
                        "/pdpb.PD/GetRegionByID" => {
                            let svc = FnSvc(
                                move |_req: tonic::Request<pdpb::GetRegionByIdRequest>| {
                                    state.get_region_by_id_calls.fetch_add(1, Ordering::SeqCst);
                                    Ok(tonic::Response::new(pdpb::GetRegionResponse {
                                        header: hdr(),
                                        region: Some(meta.clone()),
                                        leader: Some(peer1.clone()),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(svc, req)
                                .await
                        }
                        "/pdpb.PD/GetStore" => {
                            let svc = FnSvc(
                                move |req: tonic::Request<pdpb::GetStoreRequest>| {
                                    state.get_store_calls.fetch_add(1, Ordering::SeqCst);
                                    let store_id = req.get_ref().store_id;
                                    Ok(tonic::Response::new(pdpb::GetStoreResponse {
                                        header: hdr(),
                                        store: Some(metapb::Store {
                                            id: store_id,
                                            address: format!("store-{store_id}"),
                                            labels: vec![metapb::StoreLabel {
                                                key: "zone".to_owned(),
                                                value: "z1".to_owned(),
                                            }],
                                            version: "8.5.0".to_owned(),
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(svc, req)
                                .await
                        }
                        "/pdpb.PD/GetAllStores" => {
                            let svc = FnSvc(
                                move |_req: tonic::Request<pdpb::GetAllStoresRequest>| {
                                    Ok(tonic::Response::new(pdpb::GetAllStoresResponse {
                                        header: hdr(),
                                        stores: vec![
                                            metapb::Store {
                                                id: 41,
                                                address: "store-41".to_owned(),
                                                labels: vec![metapb::StoreLabel {
                                                    key: "zone".to_owned(),
                                                    value: "z1".to_owned(),
                                                }],
                                                version: "8.5.0".to_owned(),
                                                ..Default::default()
                                            },
                                            metapb::Store {
                                                id: 42,
                                                address: "store-42".to_owned(),
                                                labels: vec![metapb::StoreLabel {
                                                    key: "zone".to_owned(),
                                                    value: "z1".to_owned(),
                                                }],
                                                version: "8.5.0".to_owned(),
                                                ..Default::default()
                                            },
                                        ],
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(svc, req)
                                .await
                        }
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        for enable_codec in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("{}", listener.local_addr().unwrap());
            let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
            let state = AllocSharePdServer {
                addr: endpoint.clone(),
                enable_codec,
                get_region_calls: Arc::new(AtomicUsize::new(0)),
                get_region_by_id_calls: Arc::new(AtomicUsize::new(0)),
                get_store_calls: Arc::new(AtomicUsize::new(0)),
            };
            let server = tokio::spawn(
                Server::builder()
                    .add_service(state.clone())
                    .serve_with_incoming(incoming),
            );

            let client = Arc::new(
                PdRpcClient::new(
                    Config::default(),
                    |_| MockKvConnect,
                    |sm| {
                        let endpoints = vec![endpoint.clone()];
                        async move {
                            RetryClient::connect(&endpoints, sm, Config::default().timeout).await
                        }
                    },
                    enable_codec,
                )
                .await
                .unwrap(),
            );

            let r1 = client
                .region_for_key(&Key::from(b"m".to_vec()))
                .await
                .unwrap();
            assert_eq!(r1.start_key_bytes(), b"a");
            assert_eq!(r1.end_key_bytes(), b"z");
            assert_eq!(state.get_region_calls.load(Ordering::SeqCst), 1);

            let r2 = client
                .region_for_key(&Key::from(b"n".to_vec()))
                .await
                .unwrap();
            let r_end = client
                .region_for_end_key(&Key::from(b"z".to_vec()))
                .await
                .unwrap();
            let r_ver = client
                .cached_region_for_ver_id(&r1.ver_id())
                .await
                .unwrap()
                .unwrap();
            let r_id = client.region_for_id(1).await.unwrap();
            assert!(Arc::ptr_eq(&r1.region, &r2.region));
            assert!(Arc::ptr_eq(&r1.region, &r_end.region));
            assert!(Arc::ptr_eq(&r1.region, &r_ver.region));
            assert!(Arc::ptr_eq(&r1.region, &r_id.region));
            assert_eq!(state.get_region_calls.load(Ordering::SeqCst), 1);
            assert_eq!(state.get_region_by_id_calls.load(Ordering::SeqCst), 0);

            // `map_region_to_store` shares `Arc<metapb::Store>` and `Arc<KvClient>` across hits.
            let rs1 = client
                .clone()
                .map_region_to_store(r1.clone())
                .await
                .unwrap();
            let rs2 = client
                .clone()
                .map_region_to_store(r2.clone())
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&rs1.region_with_leader.region, &r1.region));
            assert!(Arc::ptr_eq(
                rs1.store.as_ref().unwrap(),
                rs2.store.as_ref().unwrap()
            ));
            assert!(Arc::ptr_eq(&rs1.client, &rs2.client));
            assert_eq!(rs1.store_address(), "store-41");
            assert_eq!(state.get_store_calls.load(Ordering::SeqCst), 1);

            // `update_leader` preserves `Arc<metapb::Region>` pointer identity.
            let new_leader = metapb::Peer {
                id: 102,
                store_id: 42,
                ..Default::default()
            };
            client
                .update_leader(r1.ver_id(), new_leader.clone())
                .await
                .unwrap();
            let r_after = client
                .region_for_key(&Key::from(b"m".to_vec()))
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&r1.region, &r_after.region));
            assert_eq!(r_after.leader, Some(new_leader));

            // `on_region_epoch_not_match` decodes `current_regions` once (when `enable_codec` is
            // true) and shares the inserted `Arc<metapb::Region>` across subsequent cache hits.
            let (enc_start, enc_mid) = encode_region_range(b"a", b"m", enable_codec);
            let child = metapb::Region {
                id: 1,
                start_key: enc_start,
                end_key: enc_mid,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 2,
                }),
                peers: vec![metapb::Peer {
                    id: 101,
                    store_id: 41,
                    ..Default::default()
                }],
                ..Default::default()
            };
            assert_eq!(
                client
                    .on_region_epoch_not_match(r1.ver_id(), Some(41), vec![child])
                    .await,
                EpochNotMatchOutcome::Updated
            );
            let child_hit_1 = client
                .region_for_key(&Key::from(b"b".to_vec()))
                .await
                .unwrap();
            let child_hit_2 = client
                .region_for_key(&Key::from(b"c".to_vec()))
                .await
                .unwrap();
            assert_eq!(child_hit_1.end_key_bytes(), b"m");
            assert!(Arc::ptr_eq(&child_hit_1.region, &child_hit_2.region));
            assert_eq!(state.get_region_calls.load(Ordering::SeqCst), 1);

            server.abort();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_get_timestamp_with_retry_exhausts_pd_rpc_budget_and_recovers() {
        // 1. Always failing PD -> exhausts TSO_DEFAULT_BACKOFF_MS (30 s) as BackoffType::PdRpc.
        let attempts = Arc::new(AtomicUsize::new(0));
        let start = tokio::time::Instant::now();
        let err = get_timestamp_with_retry(|| {
            let attempts = attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                Err(Error::PdClientError(
                    "failed to connect to PD endpoints [http://127.0.0.1:2379]".to_owned(),
                ))
            }
        })
        .await
        .unwrap_err();
        assert!(
            start.elapsed() >= std::time::Duration::from_millis(TSO_DEFAULT_BACKOFF_MS),
            "expected at least TSO_DEFAULT_BACKOFF_MS sleep, got {:?}",
            start.elapsed()
        );
        assert!(
            attempts.load(Ordering::SeqCst) >= 12,
            "expected multiple PdRpc backoff attempts across 30s budget, got {}",
            attempts.load(Ordering::SeqCst)
        );
        match err {
            Error::BackoffExhausted { kind, last } => {
                assert_eq!(kind, crate::metrics::BackoffType::PdRpc);
                let msg = last.to_string();
                assert!(
                    !msg.contains(".rs:") && !msg.contains("Member {"),
                    "last error must not leak source paths or Member struct: {msg}"
                );
            }
            other => panic!("expected BackoffExhausted(PdRpc), got {other:?}"),
        }

        // 2. Transient failure (2 failures then OK) recovers cleanly.
        let calls = Arc::new(AtomicUsize::new(0));
        let ts = get_timestamp_with_retry(|| {
            let calls = calls.clone();
            async move {
                if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                    Err(Error::PdClientError("transient PD failure".to_owned()))
                } else {
                    Ok(Timestamp {
                        physical: 123,
                        logical: 4,
                        ..Default::default()
                    })
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(ts.physical, 123);
        assert_eq!(ts.logical, 4);
    }

    #[tokio::test]
    async fn test_tikv_dial_timeout_decoupled_from_pd_timeout() {
        use std::convert::Infallible;
        use std::io::Write;
        use std::task::{Context, Poll};
        use std::time::Duration;

        use tonic::body::BoxBody;
        use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
        use tonic::server::{NamedService, UnaryService};
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::{Identity, Server, ServerTlsConfig};

        use crate::common::security::tests::{
            TEST_CA_CERT_PEM, TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM,
        };

        #[derive(Clone)]
        struct DialTestPdServer {
            addr: String,
            get_store_delay: Duration,
        }
        impl NamedService for DialTestPdServer {
            const NAME: &'static str = "pdpb.PD";
        }
        impl<B> Service<http::Request<B>> for DialTestPdServer
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;

            fn poll_ready(
                &mut self,
                _cx: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                let state = self.clone();
                Box::pin(async move {
                    struct FnSvc<F, Req, Resp>(F, std::marker::PhantomData<(Req, Resp)>);
                    impl<F, Req, Resp> UnaryService<Req> for FnSvc<F, Req, Resp>
                    where
                        F: FnMut(
                                tonic::Request<Req>,
                            )
                                -> std::result::Result<tonic::Response<Resp>, tonic::Status>
                            + Send,
                    {
                        type Response = Resp;
                        type Future = futures::future::Ready<
                            std::result::Result<tonic::Response<Resp>, tonic::Status>,
                        >;
                        fn call(&mut self, req: tonic::Request<Req>) -> Self::Future {
                            futures::future::ready((self.0)(req))
                        }
                    }

                    let resp = match req.uri().path() {
                        "/pdpb.PD/GetMembers" => {
                            let addr = state.addr.clone();
                            let svc = FnSvc(
                                move |_req: tonic::Request<pdpb::GetMembersRequest>| {
                                    let member = pdpb::Member {
                                        member_id: 1,
                                        client_urls: vec![addr.clone()],
                                        ..Default::default()
                                    };
                                    Ok(tonic::Response::new(pdpb::GetMembersResponse {
                                        header: Some(pdpb::ResponseHeader {
                                            cluster_id: 1,
                                            ..Default::default()
                                        }),
                                        members: vec![member.clone()],
                                        leader: Some(member),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(svc, req)
                                .await
                        }
                        "/pdpb.PD/GetStore" => {
                            tokio::time::sleep(state.get_store_delay).await;
                            let svc = FnSvc(
                                move |_req: tonic::Request<pdpb::GetStoreRequest>| {
                                    Ok(tonic::Response::new(pdpb::GetStoreResponse {
                                        header: Some(pdpb::ResponseHeader {
                                            cluster_id: 1,
                                            ..Default::default()
                                        }),
                                        store: Some(metapb::Store {
                                            id: 1,
                                            address: "127.0.0.1:20160".to_owned(),
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(svc, req)
                                .await
                        }
                        _ => tonic::Status::unimplemented("unused in dial test").into_http(),
                    };
                    Ok(resp)
                })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        std::fs::File::create(&ca_path)
            .unwrap()
            .write_all(TEST_CA_CERT_PEM.as_bytes())
            .unwrap();
        let server_tls = || {
            ServerTlsConfig::new().identity(Identity::from_pem(
                TEST_SERVER_CERT_PEM,
                TEST_SERVER_KEY_PEM,
            ))
        };

        // 1. TLS mock PD: fast GetMembers, slow GetStore (700ms).
        let pd_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = pd_listener.local_addr().unwrap().to_string();
        let pd_incoming = TcpIncoming::from_listener(pd_listener, true, None).unwrap();
        let pd_srv = tokio::spawn(
            Server::builder()
                .tls_config(server_tls())
                .unwrap()
                .add_service(DialTestPdServer {
                    addr: pd_addr.clone(),
                    get_store_delay: Duration::from_millis(700),
                })
                .serve_with_incoming(pd_incoming),
        );

        // 2. TLS backend + TCP proxy delaying handshake by 400ms (simulates slow-to-accept TiKV).
        let tikv_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tikv_backend = tikv_listener.local_addr().unwrap();
        let tikv_incoming = TcpIncoming::from_listener(tikv_listener, true, None).unwrap();
        let tikv_srv = tokio::spawn(
            Server::builder()
                .tls_config(server_tls())
                .unwrap()
                .add_service(DialTestPdServer {
                    addr: tikv_backend.to_string(),
                    get_store_delay: Duration::ZERO,
                })
                .serve_with_incoming(tikv_incoming),
        );
        let delay_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let delayed_addr = delay_listener.local_addr().unwrap().to_string();
        let delay_srv = tokio::spawn(async move {
            while let Ok((mut client_stream, _)) = delay_listener.accept().await {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    if let Ok(mut backend) = tokio::net::TcpStream::connect(tikv_backend).await {
                        let _ =
                            tokio::io::copy_bidirectional(&mut client_stream, &mut backend).await;
                    }
                });
            }
        });

        // 3. Stalled TCP listener that accepts and never completes the TLS handshake.
        let stalled_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stalled_addr = stalled_listener.local_addr().unwrap().to_string();
        let stalled_srv = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = stalled_listener.accept().await {
                held.push(stream);
            }
        });

        let pd_timeout = Duration::from_millis(200);

        // A. Default (tikv_dial_timeout = None): falls back to Config::timeout (200ms) -> fails on 400ms peer.
        let mut fallback_cfg = Config::default().with_timeout(pd_timeout).with_ca(&ca_path);
        fallback_cfg.batch.max_batch_size = 0;
        let fallback_client =
            PdRpcClient::connect(std::slice::from_ref(&pd_addr), fallback_cfg, false)
                .await
                .unwrap();
        let start = tokio::time::Instant::now();
        let err = fallback_client
            .kv_client(&delayed_addr)
            .await
            .err()
            .expect("200ms fallback timeout must fail against 400ms delayed peer");
        assert!(
            start.elapsed() < Duration::from_millis(380),
            "expected fallback dial to fail near 200ms, took {:?} (err={err:?})",
            start.elapsed()
        );

        // B. Opt-in with_tikv_dial_timeout(1500ms) while pd_timeout remains 200ms -> connects cleanly!
        let mut opt_in_cfg = Config::default()
            .with_timeout(pd_timeout)
            .with_tikv_dial_timeout(Duration::from_millis(1500))
            .with_ca(&ca_path);
        opt_in_cfg.batch.max_batch_size = 0;
        let opt_in_client = PdRpcClient::connect(std::slice::from_ref(&pd_addr), opt_in_cfg, false)
            .await
            .unwrap();
        let start = tokio::time::Instant::now();
        opt_in_client
            .kv_client(&delayed_addr)
            .await
            .expect("1500ms tikv_dial_timeout must connect to 400ms delayed peer");
        assert!(
            start.elapsed() >= Duration::from_millis(350),
            "expected dial to wait for ~400ms handshake, took {:?}",
            start.elapsed()
        );

        // C. Stalled peer uses tikv_dial_timeout (600ms), while PD RPC still uses Config::timeout (200ms).
        let mut split_cfg = Config::default()
            .with_timeout(pd_timeout)
            .with_tikv_dial_timeout(Duration::from_millis(600))
            .with_ca(&ca_path);
        split_cfg.batch.max_batch_size = 0;
        let split_client = PdRpcClient::connect(std::slice::from_ref(&pd_addr), split_cfg, false)
            .await
            .unwrap();

        let dial_start = tokio::time::Instant::now();
        let dial_err = tokio::time::timeout(
            Duration::from_secs(3),
            split_client.kv_client(&stalled_addr),
        )
        .await
        .expect("stalled dial must not hang past 3s")
        .err()
        .expect("stalled peer must time out");
        let dial_elapsed = dial_start.elapsed();
        assert!(
            dial_elapsed >= Duration::from_millis(500) && dial_elapsed < Duration::from_secs(3),
            "expected stalled TiKV dial near 600ms (not 200ms pd_timeout), took {dial_elapsed:?} (err={dial_err:?})"
        );

        let pd_start = tokio::time::Instant::now();
        let pd_err = split_client
            .pd
            .get_store(1)
            .await
            .expect_err("slow PD GetStore (700ms) must hit 200ms Config::timeout");
        let pd_elapsed = pd_start.elapsed();
        assert!(
            pd_elapsed < Duration::from_millis(500),
            "expected PD RPC to time out near 200ms (not 600ms tikv_dial_timeout), took {pd_elapsed:?} (err={pd_err:?})"
        );

        stalled_srv.abort();
        delay_srv.abort();
        tikv_srv.abort();
        pd_srv.abort();
    }
}
