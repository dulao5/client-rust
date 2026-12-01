// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;

use async_trait::async_trait;
use futures::prelude::*;
use futures::stream::BoxStream;
use log::{info, warn};
use tokio::sync::RwLock;

use crate::compat::stream_fn;
use crate::kv::codec;
use crate::pd::retry::RetryClientTrait;
use crate::pd::Cluster;
use crate::pd::LowResolutionTs;
use crate::pd::RetryClient;
use crate::pd::SafeTsCache;
use crate::proto::keyspacepb;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::region_cache::is_tikv_behind;
use crate::region_cache::EpochNotMatchOutcome;
use crate::region_cache::RegionCache;
use crate::store::liveness::ProbeOutcome;
use crate::store::KvConnect;
use crate::store::Liveness;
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

    /// In transactional API, the key and returned region are both decoded (keys in raw format).
    async fn region_for_key(&self, key: &Key) -> Result<RegionWithLeader>;

    /// In transactional API, `end_key` (empty for unbounded right) and returned region are
    /// decoded (keys in raw format), covering `(start_key, end_key]`.
    async fn region_for_end_key(&self, end_key: &Key) -> Result<RegionWithLeader>;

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

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<bool>;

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

    /// Returns a Stream which iterates over the contexts for each region covered by range.
    fn regions_for_range(
        self: Arc<Self>,
        range: BoundRange,
    ) -> BoxStream<'static, Result<RegionWithLeader>> {
        let (start_key, end_key) = range.into_keys();
        stream_fn(Some(start_key), move |start_key| {
            let end_key = end_key.clone();
            let this = self.clone();
            async move {
                let start_key = match start_key {
                    None => return Ok(None),
                    Some(sk) => sk,
                };

                let region = this.region_for_key(&start_key).await?;
                let region_end = region.end_key();
                if end_key
                    .map(|x| x <= region_end && !x.is_empty())
                    .unwrap_or(false)
                    || region_end.is_empty()
                {
                    return Ok(Some((None, region)));
                }
                Ok(Some((Some(region_end), region)))
            }
        })
        .boxed()
    }

    /// Returns a Stream which iterates over the contexts for ranges in the same region.
    fn group_ranges_by_region(
        self: Arc<Self>,
        mut ranges: Vec<kvrpcpb::KeyRange>,
    ) -> BoxStream<'static, Result<(Vec<kvrpcpb::KeyRange>, RegionWithLeader)>> {
        ranges.reverse();
        stream_fn(Some(ranges), move |ranges| {
            let this = self.clone();
            async move {
                let mut ranges = match ranges {
                    None => return Ok(None),
                    Some(r) => r,
                };

                if let Some(range) = ranges.pop() {
                    let start_key: Key = range.start_key.clone().into();
                    let end_key: Key = range.end_key.clone().into();
                    let region = this.region_for_key(&start_key).await?;
                    let region_start = region.start_key();
                    let region_end = region.end_key();
                    let mut grouped = vec![];
                    if !region_end.is_empty() && (end_key > region_end || end_key.is_empty()) {
                        grouped.push(make_key_range(start_key.into(), region_end.clone().into()));
                        ranges.push(make_key_range(region_end.into(), end_key.into()));
                        return Ok(Some((Some(ranges), (grouped, region))));
                    }
                    grouped.push(range);

                    while let Some(range) = ranges.pop() {
                        let start_key: Key = range.start_key.clone().into();
                        let end_key: Key = range.end_key.clone().into();
                        if start_key < region_start || start_key > region_end {
                            ranges.push(range);
                            break;
                        }
                        if !region_end.is_empty() && (end_key > region_end || end_key.is_empty()) {
                            grouped
                                .push(make_key_range(start_key.into(), region_end.clone().into()));
                            ranges.push(make_key_range(region_end.into(), end_key.into()));
                            return Ok(Some((Some(ranges), (grouped, region))));
                        }
                        grouped.push(range);
                    }
                    Ok(Some((Some(ranges), (grouped, region))))
                } else {
                    Ok(None)
                }
            }
        })
        .boxed()
    }

    fn decode_region(mut region: RegionWithLeader, enable_codec: bool) -> Result<RegionWithLeader> {
        if enable_codec {
            codec::decode_bytes_in_place(&mut region.region.start_key, false)?;
            codec::decode_bytes_in_place(&mut region.region.end_key, false)?;
        }
        Ok(region)
    }

    async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<()>;

    async fn invalidate_region_cache(&self, ver_id: RegionVerId);

    async fn invalidate_store_cache(&self, store_id: StoreId);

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

/// This client converts requests for the logical TiKV cluster into requests
/// for a single TiKV store using PD and internal logic.
pub struct PdRpcClient<KvC: KvConnect + Send + Sync + 'static = TikvConnect, Cl = Cluster> {
    pd: Arc<RetryClient<Cl>>,
    kv_connect: Arc<KvC>,
    kv_client_cache: Arc<RwLock<HashMap<String, KvC::KvClient>>>,
    enable_codec: bool,
    region_cache: Arc<RegionCache<RetryClient<Cl>>>,
    /// Optional Tokio runtime handle for [`StoreLiveness`] background health-check loops.
    liveness_runtime: OnceLock<tokio::runtime::Handle>,
    /// See [`PdClient::store_liveness`]; built on first use.
    store_liveness: OnceLock<StoreLiveness>,
    /// See [`PdClient::lock_resolver_state`].
    lock_resolver: LockResolverState,
    /// See [`PdClient::low_resolution_ts`]; built on first use.
    low_resolution_ts: OnceLock<LowResolutionTs>,
    /// See [`PdClient::safe_ts_cache`]; built on first use.
    safe_ts_cache: OnceLock<SafeTsCache>,
}

#[async_trait]
impl<KvC: KvConnect + Send + Sync + 'static> PdClient for PdRpcClient<KvC> {
    type KvClient = KvC::KvClient;

    async fn map_region_to_store(self: Arc<Self>, region: RegionWithLeader) -> Result<RegionStore> {
        let store_id = region.get_store_id()?;
        let store = self.region_cache.get_store_by_id(store_id).await?;
        let kv_client = self.kv_client_for(&store).await?;
        Ok(RegionStore::new(region, Arc::new(kv_client)).with_store_address(store.address))
    }

    async fn store_address(&self, store_id: StoreId) -> Result<String> {
        Ok(self.region_cache.get_store_by_id(store_id).await?.address)
    }

    async fn store_labels(&self, store_id: StoreId) -> Result<Vec<metapb::StoreLabel>> {
        self.region_cache.get_store_labels(store_id).await
    }

    async fn region_for_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let enable_codec = self.enable_codec;
        let key = if enable_codec {
            key.to_encoded()
        } else {
            key.clone()
        };

        let region = self.region_cache.get_region_by_key(&key).await?;
        Self::decode_region(region, enable_codec)
    }

    async fn region_for_end_key(&self, end_key: &Key) -> Result<RegionWithLeader> {
        let enable_codec = self.enable_codec;
        let key = if enable_codec && !end_key.is_empty() {
            end_key.to_encoded()
        } else {
            end_key.clone()
        };

        let region = self.region_cache.get_region_by_end_key(&key).await?;
        Self::decode_region(region, enable_codec)
    }

    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        let region = self.region_cache.get_region_by_id(id).await?;
        Self::decode_region(region, self.enable_codec)
    }

    async fn cached_region_for_ver_id(
        &self,
        ver_id: &RegionVerId,
    ) -> Result<Option<RegionWithLeader>> {
        // Cache-only lookup matching client-go `RegionCache.GetCachedRegionWithRLock`
        // (`internal/locate/region_cache.go:2549-2554`): never query PD by region ID on miss.
        match self.region_cache.get_cached_region_by_ver_id(ver_id).await {
            Some(region) => Self::decode_region(region, self.enable_codec).map(Some),
            None => Ok(None),
        }
    }

    fn lock_resolver_state(&self) -> Option<&LockResolverState> {
        Some(&self.lock_resolver)
    }

    fn low_resolution_ts(&self) -> Option<&LowResolutionTs> {
        Some(self.get_or_init_low_resolution_ts())
    }

    fn safe_ts_cache(&self) -> Option<&SafeTsCache> {
        Some(self.get_or_init_safe_ts_cache())
    }

    fn cluster_id(&self) -> u64 {
        self.pd.cluster_id()
    }

    fn store_liveness(&self) -> Option<&StoreLiveness> {
        Some(self.store_liveness.get_or_init(|| {
            // The probe resolves the store's current address through the store cache
            // (reloading it from PD after an invalidation, client-go's `reResolve`) and asks
            // the store itself.
            let region_cache = self.region_cache.clone();
            let kv_connect = self.kv_connect.clone();
            let liveness = StoreLiveness::with_store_probe(Arc::new(move |store_id| {
                let region_cache = region_cache.clone();
                let kv_connect = kv_connect.clone();
                async move {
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
                    if store.state == metapb::StoreState::Tombstone as i32 {
                        return ProbeOutcome::Invalid {
                            addr: store.address,
                            state: "tombstone",
                        };
                    }
                    ProbeOutcome::Liveness(kv_connect.check_liveness(&store.address).await)
                }
                .boxed()
            }));
            match self.liveness_runtime.get().cloned() {
                Some(handle) => liveness.with_runtime(handle),
                None => liveness,
            }
        }))
    }

    async fn all_stores(&self) -> Result<Vec<Store>> {
        let stores = self.all_stores_with_meta().await?;
        Ok(stores.into_iter().map(|(_, store)| store).collect())
    }

    async fn all_stores_with_meta(&self) -> Result<Vec<(metapb::Store, Store)>> {
        let pb_stores = self.region_cache.read_through_all_stores().await?;
        let mut stores = Vec::with_capacity(pb_stores.len());
        for store in pb_stores {
            let client = self.kv_client_for(&store).await?;
            stores.push((store, Store::new(Arc::new(client))));
        }
        Ok(stores)
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        let ts = self.pd.clone().get_timestamp().await?;
        // client-go `GetTimestamp` → `setLastTS` (oracle/oracles/pd.go:220).
        self.get_or_init_low_resolution_ts().set_last_ts(&ts);
        Ok(ts)
    }

    async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
        let ts = self.pd.clone().get_timestamp_silent().await?;
        // client-go `tsFuture.Wait` → `setLastTS` (oracle/oracles/pd.go:244).
        self.get_or_init_low_resolution_ts().set_last_ts(&ts);
        Ok(ts)
    }

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<bool> {
        self.pd.clone().update_safepoint(safepoint).await
    }

    async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<()> {
        self.region_cache.update_leader(ver_id, leader).await
    }

    async fn invalidate_region_cache(&self, ver_id: RegionVerId) {
        self.region_cache.invalidate_region_cache(ver_id).await
    }

    async fn invalidate_store_cache(&self, store_id: StoreId) {
        let store = self.region_cache.invalidate_store_cache(store_id).await;
        if let Some(store) = store {
            self.invalidate_kv_client_cache(&store.address).await;
        }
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

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.pd.load_keyspace(keyspace).await
    }
}

impl PdRpcClient<TikvConnect, Cluster> {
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
                    config.timeout,
                    config.grpc_max_decoding_message_size,
                )
                .with_connection_count(config.grpc_connection_count)
                .with_batch_config(config.batch.clone())
            },
            |security_mgr| RetryClient::connect(pd_endpoints, security_mgr, config.timeout),
            enable_codec,
        )
        .await
    }
}

impl<KvC: KvConnect + Send + Sync + 'static, Cl> PdRpcClient<KvC, Cl> {
    pub async fn new<PdFut, MakeKvC, MakePd>(
        config: Config,
        kv_connect: MakeKvC,
        pd: MakePd,
        enable_codec: bool,
    ) -> Result<PdRpcClient<KvC, Cl>>
    where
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
        let kv_client_cache = Default::default();
        Ok(PdRpcClient {
            pd: pd.clone(),
            kv_client_cache,
            kv_connect: Arc::new(kv_connect(security_mgr)),
            enable_codec,
            region_cache: Arc::new(RegionCache::new(pd)),
            liveness_runtime: OnceLock::new(),
            store_liveness: OnceLock::new(),
            lock_resolver: LockResolverState::default(),
            low_resolution_ts: OnceLock::new(),
            safe_ts_cache: OnceLock::new(),
        })
    }

    /// Return the PD cluster ID captured during handshake (0 extra RPCs).
    pub fn cluster_id(&self) -> u64 {
        self.pd.cluster_id()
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

    /// Stop any running [`StoreLiveness`] background health-check loops.
    pub fn shutdown_liveness(&self) {
        if let Some(liveness) = self.store_liveness.get() {
            liveness.shutdown();
        }
    }

    async fn kv_client_for(&self, store: &metapb::Store) -> Result<KvC::KvClient> {
        self.kv_client_of_type(&store.address, StoreType::of_store(store))
            .await
    }

    #[cfg(test)]
    async fn kv_client(&self, address: &str) -> Result<KvC::KvClient> {
        self.kv_client_of_type(address, StoreType::TiKV).await
    }

    /// The client of the store at `address`; a store address belongs to one engine, so the
    /// cache is keyed by the address alone.
    async fn kv_client_of_type(
        &self,
        address: &str,
        store_type: StoreType,
    ) -> Result<KvC::KvClient> {
        kv_client_of_type_with(
            self.kv_connect.as_ref(),
            &self.kv_client_cache,
            address,
            store_type,
        )
        .await
    }

    async fn invalidate_kv_client_cache(&self, address: &str) {
        self.kv_client_cache.write().await.remove(address);
    }
}

impl<KvC: KvConnect + Send + Sync + 'static> PdRpcClient<KvC> {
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
            let weak_region_cache = Arc::downgrade(&self.region_cache);
            let weak_kv_connect = Arc::downgrade(&self.kv_connect);
            let weak_kv_client_cache = Arc::downgrade(&self.kv_client_cache);
            let cache = SafeTsCache::with_fetcher(Arc::new(move || {
                let weak_region_cache = weak_region_cache.clone();
                let weak_kv_connect = weak_kv_connect.clone();
                let weak_kv_client_cache = weak_kv_client_cache.clone();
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
                            kv_connect.as_ref(),
                            &kv_client_cache,
                            &store.address,
                            StoreType::of_store(&store),
                        )
                        .await?;
                        stores.push((store, Store::new(Arc::new(client))));
                    }
                    Ok(stores)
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

async fn kv_client_of_type_with<KvC: KvConnect + Send + Sync + 'static>(
    kv_connect: &KvC,
    kv_client_cache: &RwLock<HashMap<String, KvC::KvClient>>,
    address: &str,
    store_type: StoreType,
) -> Result<KvC::KvClient> {
    if let Some(cached) = kv_client_cache.read().await.get(address) {
        return Ok(cached.clone());
    }
    info!(endpoint = address; "connect to tikv endpoint");
    match kv_connect.connect_store(address, store_type).await {
        Ok(client) => {
            kv_client_cache
                .write()
                .await
                .insert(address.to_owned(), client.clone());
            Ok(client)
        }
        Err(e) => Err(e),
    }
}

// go: client-go locate.RegionCache.OnRegionEpochNotMatch L2
async fn on_region_epoch_not_match_with_codec<C: RetryClientTrait>(
    region_cache: &RegionCache<C>,
    enable_codec: bool,
    ver_id: RegionVerId,
    leader_hint_store_id: Option<StoreId>,
    current_regions: Vec<metapb::Region>,
) -> EpochNotMatchOutcome {
    if enable_codec
        && !current_regions.is_empty()
        && !is_tikv_behind(&ver_id, &current_regions)
        && current_regions
            .iter()
            .any(|region| !is_valid_encoded_region_range(&region.start_key, &region.end_key))
    {
        region_cache.invalidate_region_cache(ver_id).await;
        return EpochNotMatchOutcome::Invalidated;
    }
    region_cache
        .on_region_epoch_not_match(ver_id, leader_hint_store_id, current_regions)
        .await
}

fn is_valid_encoded_region_range(start_key: &[u8], end_key: &[u8]) -> bool {
    let valid_key = |key: &[u8]| {
        if key.is_empty() {
            return true;
        }
        let mut buf = key.to_vec();
        codec::decode_bytes_in_place(&mut buf, false).is_ok()
    };
    valid_key(start_key) && valid_key(end_key)
}

fn make_key_range(start_key: Vec<u8>, end_key: Vec<u8>) -> kvrpcpb::KeyRange {
    let mut key_range = kvrpcpb::KeyRange::default();
    key_range.start_key = start_key;
    key_range.end_key = end_key;
    key_range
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

            async fn get_store(self: Arc<Self>, _id: StoreId) -> Result<metapb::Store> {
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

            async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<bool> {
                unreachable!("unexpected PD update_safepoint call")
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

        let left_raw = region_cache
            .get_region_by_key(&Key::from(b"a".to_vec()).to_encoded())
            .await
            .unwrap();
        let left_decoded = PdRpcClient::<MockKvConnect>::decode_region(left_raw, true).unwrap();
        assert_eq!(left_decoded.id(), 1);
        assert_eq!(left_decoded.start_key(), Key::EMPTY);
        assert_eq!(left_decoded.end_key(), Key::from(b"m".to_vec()));
        assert_eq!(left_decoded.leader.unwrap().store_id, 42);

        let right_raw = region_cache
            .get_region_by_key(&Key::from(b"z".to_vec()).to_encoded())
            .await
            .unwrap();
        let right_decoded = PdRpcClient::<MockKvConnect>::decode_region(right_raw, true).unwrap();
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
}
