// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

//! Various mock versions of the various clients and other objects.
//!
//! The goal is to be able to test functionality independently of the rest of
//! the system, in particular without requiring a TiKV or PD server, or RPC layer.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;

use async_trait::async_trait;
use derive_new::new;
use futures::future::BoxFuture;
use futures::FutureExt;

use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::pd::RetryClient;
use crate::pd::RetryClientTrait;
use crate::proto::keyspacepb;
use crate::proto::metapb::RegionEpoch;
use crate::proto::metapb::{self};
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::store::KvConnect;
use crate::store::RegionStore;
use crate::store::Request;
use crate::store::StoreLiveness;
use crate::store::{KvClient, Store};
use crate::Config;
use crate::Error;
use crate::Key;
use crate::Result;
use crate::Timestamp;

/// Create a `PdRpcClient` with it's internals replaced with mocks so that the
/// client can be tested without doing any RPC calls.
pub async fn pd_rpc_client() -> PdRpcClient<MockKvConnect, MockCluster> {
    let config = Config::default();
    PdRpcClient::new(
        config.clone(),
        |_| MockKvConnect,
        |sm| {
            futures::future::ok(RetryClient::new_with_cluster(
                sm,
                config.timeout,
                MockCluster,
            ))
        },
        false,
    )
    .await
    .unwrap()
}

#[allow(clippy::type_complexity)]
#[derive(new, Default, Clone)]
pub struct MockKvClient {
    pub addr: String,
    dispatch: Option<Arc<dyn Fn(&dyn Any) -> Result<Box<dyn Any>> + Send + Sync + 'static>>,
}

impl MockKvClient {
    pub fn with_dispatch_hook<F>(dispatch: F) -> MockKvClient
    where
        F: Fn(&dyn Any) -> Result<Box<dyn Any>> + Send + Sync + 'static,
    {
        MockKvClient {
            addr: String::new(),
            dispatch: Some(Arc::new(dispatch)),
        }
    }
}

pub struct MockKvConnect;

pub struct MockCluster;

#[async_trait]
impl RetryClientTrait for RetryClient<MockCluster> {
    async fn get_region(self: Arc<Self>, _key: Vec<u8>) -> Result<RegionWithLeader> {
        Err(Error::Unimplemented)
    }

    async fn get_prev_region(self: Arc<Self>, _key: Vec<u8>) -> Result<RegionWithLeader> {
        Err(Error::Unimplemented)
    }

    async fn get_region_by_id(self: Arc<Self>, _region_id: RegionId) -> Result<RegionWithLeader> {
        Err(Error::Unimplemented)
    }

    async fn get_store(
        self: Arc<Self>,
        _id: crate::region::StoreId,
    ) -> Result<Option<metapb::Store>> {
        Err(Error::Unimplemented)
    }

    async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
        Err(Error::Unimplemented)
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        Err(Error::Unimplemented)
    }

    async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
        Err(Error::Unimplemented)
    }

    async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
        Err(Error::Unimplemented)
    }

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        Err(Error::Unimplemented)
    }

    async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        Err(Error::Unimplemented)
    }
}

type AsyncTimestampHook =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Timestamp>> + Send + Sync + 'static>;

#[allow(clippy::type_complexity)]
#[derive(new)]
pub struct MockPdClient {
    client: MockKvClient,
    /// Shared lock-resolution state, as the real client has one per cluster client.
    #[new(default)]
    lock_resolver: crate::transaction::LockResolverState,
    /// Cluster ID returned by `PdClient::cluster_id`.
    #[new(default)]
    cluster_id: u64,
    /// Shared timestamp source used by both `get_timestamp` and `low_resolution_ts`.
    #[new(default)]
    timestamp_slot: Arc<std::sync::Mutex<Option<AsyncTimestampHook>>>,
    /// As the real client: refreshed by `get_timestamp` and wired with `timestamp_slot`.
    #[new(default)]
    low_resolution_ts: OnceLock<crate::pd::LowResolutionTs>,
    /// Optional per-store metadata + mock KV clients for `all_stores_with_meta` / `SafeTsCache`.
    #[new(default)]
    stores_slot: Arc<std::sync::Mutex<Option<Vec<(metapb::Store, MockKvClient)>>>>,
    /// Per-store SafeTS cache wired with `stores_slot`.
    #[new(default)]
    safe_ts_cache: OnceLock<crate::pd::SafeTsCache>,
    /// Optional override for `map_region_to_store`.
    #[new(default)]
    map_region_to_store_hook:
        Option<Arc<dyn Fn(RegionWithLeader) -> Result<RegionStore> + Send + Sync + 'static>>,
    /// Optional override for `region_for_key`, e.g. to simulate PD failing to
    /// locate a region for a key.
    #[new(default)]
    region_for_key_hook:
        Option<Arc<dyn Fn(&Key) -> Result<RegionWithLeader> + Send + Sync + 'static>>,
    /// The regions `region_for_key` found, as the region cache keeps them. `None`: invalidated.
    #[new(default)]
    located: std::sync::Mutex<HashMap<RegionVerId, Option<RegionWithLeader>>>,
    /// Optional override for `region_for_end_key`.
    #[new(default)]
    region_for_end_key_hook:
        Option<Arc<dyn Fn(&Key) -> Result<RegionWithLeader> + Send + Sync + 'static>>,
    /// Optional override for `region_for_id`.
    #[new(default)]
    region_for_id_hook:
        Option<Arc<dyn Fn(RegionId) -> Result<RegionWithLeader> + Send + Sync + 'static>>,
    /// Optional override for `store_address`.
    #[new(default)]
    store_address_hook:
        Option<Arc<dyn Fn(crate::region::StoreId) -> Result<String> + Send + Sync + 'static>>,
    /// Optional override for `store_labels`.
    #[new(default)]
    store_labels_hook: Option<
        Arc<
            dyn Fn(crate::region::StoreId) -> Result<Vec<metapb::StoreLabel>>
                + Send
                + Sync
                + 'static,
        >,
    >,
    /// Optional observer/override for leader cache updates.
    #[new(default)]
    update_leader_hook:
        Option<Arc<dyn Fn(RegionVerId, metapb::Peer) -> Result<()> + Send + Sync + 'static>>,
    /// Optional observer for region cache invalidations.
    #[new(default)]
    invalidate_region_hook: Option<Arc<dyn Fn(RegionVerId) + Send + Sync + 'static>>,
    /// Optional observer for `on_bucket_version_not_match` (`(region, version, keys)`).
    #[new(default)]
    bucket_version_not_match_hook:
        Option<Arc<dyn Fn(RegionVerId, u64, Vec<Vec<u8>>) + Send + Sync + 'static>>,
    /// Optional store liveness state (default: every store reachable, never probed).
    #[new(default)]
    store_liveness: Option<StoreLiveness>,
    /// Optional client-side resource group controller attached for tests.
    #[new(default)]
    resource_control: Option<Arc<crate::ResourceGroupController>>,
    /// Optional per-client store limiter attached for tests.
    #[new(default)]
    store_limiter: Option<Arc<crate::store_limit::StoreLimiter>>,
}

#[async_trait]
impl KvClient for MockKvClient {
    async fn dispatch(&self, req: &dyn Request) -> Result<Box<dyn Any>> {
        match &self.dispatch {
            Some(f) => f(req.as_any()),
            None => panic!("no dispatch hook set"),
        }
    }
}

#[async_trait]
impl KvConnect for MockKvConnect {
    type KvClient = MockKvClient;

    async fn connect(&self, address: &str) -> Result<Self::KvClient> {
        Ok(MockKvClient {
            addr: address.to_owned(),
            dispatch: None,
        })
    }
}

impl MockPdClient {
    pub fn default() -> MockPdClient {
        MockPdClient::new(MockKvClient::default())
    }

    /// Override `PdClient::cluster_id`.
    pub fn with_cluster_id(mut self, cluster_id: u64) -> MockPdClient {
        self.cluster_id = cluster_id;
        self
    }

    /// Override `get_timestamp` (a TSO clock the test controls).
    pub fn with_timestamp_hook<F>(self, hook: F) -> MockPdClient
    where
        F: Fn() -> Timestamp + Send + Sync + 'static,
    {
        *self
            .timestamp_slot
            .lock()
            .unwrap_or_else(|e| e.into_inner()) =
            Some(Arc::new(move || futures::future::ready(Ok(hook())).boxed()));
        self
    }

    /// Override `get_timestamp` and `low_resolution_ts` fetcher with an async hook.
    pub fn with_async_timestamp_hook<F>(self, hook: F) -> MockPdClient
    where
        F: Fn() -> BoxFuture<'static, Result<Timestamp>> + Send + Sync + 'static,
    {
        *self
            .timestamp_slot
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(hook));
        self
    }

    /// Override `all_stores_with_meta` / `all_stores` with explicit per-store metadata and clients.
    pub fn with_stores(self, stores: Vec<(metapb::Store, MockKvClient)>) -> MockPdClient {
        *self.stores_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(stores);
        self
    }

    fn get_or_init_low_resolution_ts(&self) -> &crate::pd::LowResolutionTs {
        self.low_resolution_ts.get_or_init(|| {
            let weak_slot = Arc::downgrade(&self.timestamp_slot);
            crate::pd::LowResolutionTs::with_fetcher(Arc::new(move || {
                let weak_slot = weak_slot.clone();
                async move {
                    let Some(slot) = weak_slot.upgrade() else {
                        return Err(Error::InternalError {
                            message: "MockPdClient dropped".to_owned(),
                        });
                    };
                    let hook = slot.lock().unwrap_or_else(|e| e.into_inner()).clone();
                    match hook {
                        Some(f) => f().await,
                        None => Ok(Timestamp::default()),
                    }
                }
                .boxed()
            }))
        })
    }

    fn get_or_init_safe_ts_cache(&self) -> &crate::pd::SafeTsCache {
        self.safe_ts_cache.get_or_init(|| {
            let weak_stores = Arc::downgrade(&self.stores_slot);
            let fallback_client = self.client.clone();
            crate::pd::SafeTsCache::with_fetcher(Arc::new(move || {
                let weak_stores = weak_stores.clone();
                let fallback_client = fallback_client.clone();
                async move {
                    let Some(slot) = weak_stores.upgrade() else {
                        return Err(Error::InternalError {
                            message: "MockPdClient dropped".to_owned(),
                        });
                    };
                    Ok(snapshot_stores(&slot, &fallback_client))
                }
                .boxed()
            }))
        })
    }

    /// Attach a [`ResourceGroupController`](crate::ResourceGroupController) to this mock PD client.
    pub fn with_resource_control(
        mut self,
        controller: Arc<crate::ResourceGroupController>,
    ) -> MockPdClient {
        self.resource_control = Some(controller);
        self
    }

    /// Attach a per-client store limiter initialized to `limit` (`0` = unlimited).
    pub fn with_store_limit(mut self, limit: i64) -> MockPdClient {
        self.store_limiter = Some(Arc::new(crate::store_limit::StoreLimiter::new(limit)));
        self
    }

    /// Dynamically update the attached store limiter's limit.
    pub fn set_store_limit(&self, limit: i64) {
        if let Some(limiter) = &self.store_limiter {
            limiter.set_limit(limit);
        }
    }

    /// Return current in-flight token count for `store_id` on the attached store limiter.
    pub fn store_limit_inflight(&self, store_id: u64) -> i64 {
        self.store_limiter
            .as_ref()
            .map_or(0, |l| l.inflight(store_id))
    }

    pub fn with_map_region_to_store_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(RegionWithLeader) -> Result<RegionStore> + Send + Sync + 'static,
    {
        self.map_region_to_store_hook = Some(Arc::new(hook));
        self
    }

    /// Override `region_for_key` with a custom hook, leaving the rest of the
    /// mock's behavior untouched.
    pub fn with_region_for_key_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(&Key) -> Result<RegionWithLeader> + Send + Sync + 'static,
    {
        self.region_for_key_hook = Some(Arc::new(hook));
        self
    }

    /// Override `region_for_end_key` with a custom hook.
    pub fn with_region_for_end_key_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(&Key) -> Result<RegionWithLeader> + Send + Sync + 'static,
    {
        self.region_for_end_key_hook = Some(Arc::new(hook));
        self
    }

    /// Override `region_for_id` with a custom hook.
    pub fn with_region_for_id_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(RegionId) -> Result<RegionWithLeader> + Send + Sync + 'static,
    {
        self.region_for_id_hook = Some(Arc::new(hook));
        self
    }

    /// Override `store_address` with a custom hook.
    pub fn with_store_address_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(crate::region::StoreId) -> Result<String> + Send + Sync + 'static,
    {
        self.store_address_hook = Some(Arc::new(hook));
        self
    }

    /// Override `store_labels` with a custom hook.
    pub fn with_store_labels_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(crate::region::StoreId) -> Result<Vec<metapb::StoreLabel>> + Send + Sync + 'static,
    {
        self.store_labels_hook = Some(Arc::new(hook));
        self
    }

    pub fn with_update_leader_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(RegionVerId, metapb::Peer) -> Result<()> + Send + Sync + 'static,
    {
        self.update_leader_hook = Some(Arc::new(hook));
        self
    }

    pub fn with_invalidate_region_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(RegionVerId) + Send + Sync + 'static,
    {
        self.invalidate_region_hook = Some(Arc::new(hook));
        self
    }

    pub fn with_bucket_version_not_match_hook<F>(mut self, hook: F) -> MockPdClient
    where
        F: Fn(RegionVerId, u64, Vec<Vec<u8>>) + Send + Sync + 'static,
    {
        self.bucket_version_not_match_hook = Some(Arc::new(hook));
        self
    }

    /// Track store liveness with `store_liveness` (whose probe the test controls).
    pub fn with_store_liveness(mut self, store_liveness: StoreLiveness) -> MockPdClient {
        self.store_liveness = Some(store_liveness);
        self
    }

    pub fn region1() -> RegionWithLeader {
        RegionWithLeader::new(
            metapb::Region {
                id: 1,
                start_key: vec![],
                end_key: vec![10],
                region_epoch: Some(RegionEpoch {
                    conf_ver: 0,
                    version: 0,
                }),
                ..Default::default()
            },
            Some(metapb::Peer {
                store_id: 41,
                ..Default::default()
            }),
        )
    }

    pub fn region2() -> RegionWithLeader {
        RegionWithLeader::new(
            metapb::Region {
                id: 2,
                start_key: vec![10],
                end_key: vec![250, 250],
                region_epoch: Some(RegionEpoch {
                    conf_ver: 0,
                    version: 0,
                }),
                ..Default::default()
            },
            Some(metapb::Peer {
                store_id: 42,
                ..Default::default()
            }),
        )
    }

    pub fn region3() -> RegionWithLeader {
        RegionWithLeader::new(
            metapb::Region {
                id: 3,
                start_key: vec![250, 250],
                end_key: vec![],
                region_epoch: Some(RegionEpoch {
                    conf_ver: 0,
                    version: 0,
                }),
                ..Default::default()
            },
            Some(metapb::Peer {
                store_id: 43,
                ..Default::default()
            }),
        )
    }
}

#[async_trait]
impl PdClient for MockPdClient {
    type KvClient = MockKvClient;

    fn lock_resolver_state(&self) -> Option<&crate::transaction::LockResolverState> {
        Some(&self.lock_resolver)
    }

    fn low_resolution_ts(&self) -> Option<&crate::pd::LowResolutionTs> {
        Some(self.get_or_init_low_resolution_ts())
    }

    fn safe_ts_cache(&self) -> Option<&crate::pd::SafeTsCache> {
        Some(self.get_or_init_safe_ts_cache())
    }

    fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    fn resource_control(&self) -> Option<Arc<crate::ResourceGroupController>> {
        self.resource_control.clone()
    }

    fn store_limiter(&self) -> Option<&Arc<crate::store_limit::StoreLimiter>> {
        self.store_limiter.as_ref()
    }

    fn store_liveness(&self) -> Option<&StoreLiveness> {
        self.store_liveness.as_ref()
    }

    async fn map_region_to_store(self: Arc<Self>, region: RegionWithLeader) -> Result<RegionStore> {
        if let Some(hook) = &self.map_region_to_store_hook {
            return hook(region);
        }
        let addr = match region.get_store_id() {
            Ok(store_id) => self.store_address(store_id).await?,
            Err(_) => self.client.addr.clone(),
        };
        Ok(RegionStore::new(region, Arc::new(self.client.clone())).with_store_address(addr))
    }

    async fn store_address(&self, store_id: crate::region::StoreId) -> Result<String> {
        if let Some(hook) = &self.store_address_hook {
            return hook(store_id);
        }
        if !self.client.addr.is_empty() {
            return Ok(self.client.addr.clone());
        }
        Ok(format!("store-{store_id}"))
    }

    async fn store_labels(
        &self,
        store_id: crate::region::StoreId,
    ) -> Result<Vec<metapb::StoreLabel>> {
        if let Some(hook) = &self.store_labels_hook {
            return hook(store_id);
        }
        let guard = self.stores_slot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(stores) = guard.as_ref() {
            if let Some((meta, _)) = stores.iter().find(|(meta, _)| meta.id == store_id) {
                return Ok(meta.labels.clone());
            }
        }
        Ok(Vec::new())
    }

    async fn region_for_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let bytes: &[_] = key.into();
        let region = if let Some(hook) = &self.region_for_key_hook {
            hook(key)?
        } else if bytes.is_empty() || bytes < &[10][..] {
            Self::region1()
        } else if bytes >= &[10][..] && bytes < &[250, 250][..] {
            Self::region2()
        } else {
            Self::region3()
        };
        let mut located = self.located.lock().unwrap();
        located.insert(region.ver_id(), Some(region.clone()));
        Ok(region)
    }

    async fn cached_region_for_ver_id(
        &self,
        ver_id: &RegionVerId,
    ) -> Result<Option<RegionWithLeader>> {
        if self.region_for_id_hook.is_none() {
            if let Some(region) = self.located.lock().unwrap().get(ver_id) {
                return Ok(region.clone());
            }
        }
        match self.region_for_id(ver_id.id).await {
            Ok(region) if region.ver_id() == *ver_id => Ok(Some(region)),
            Ok(_) | Err(Error::RegionNotFoundInResponse { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn region_for_end_key(&self, end_key: &Key) -> Result<RegionWithLeader> {
        let region = if let Some(hook) = &self.region_for_end_key_hook {
            hook(end_key)?
        } else if Self::region1().contains_by_end(end_key) {
            Self::region1()
        } else if Self::region2().contains_by_end(end_key) {
            Self::region2()
        } else {
            Self::region3()
        };
        let mut located = self.located.lock().unwrap();
        located.insert(region.ver_id(), Some(region.clone()));
        Ok(region)
    }

    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        if let Some(hook) = &self.region_for_id_hook {
            return hook(id);
        }
        match id {
            1 => Ok(Self::region1()),
            2 => Ok(Self::region2()),
            3 => Ok(Self::region3()),
            _ => Err(Error::RegionNotFoundInResponse { region_id: id }),
        }
    }

    async fn all_stores(&self) -> Result<Vec<Store>> {
        let stores = self.all_stores_with_meta().await?;
        Ok(stores.into_iter().map(|(_, s)| s).collect())
    }

    async fn all_stores_with_meta(&self) -> Result<Vec<(metapb::Store, Store)>> {
        Ok(snapshot_stores(&self.stores_slot, &self.client))
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        let hook = self
            .timestamp_slot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let ts = match hook {
            Some(f) => f().await?,
            None => Timestamp::default(),
        };
        self.get_or_init_low_resolution_ts().set_last_ts(&ts);
        Ok(ts)
    }

    async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
        unimplemented!()
    }

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        unimplemented!()
    }

    async fn update_leader(
        &self,
        ver_id: crate::region::RegionVerId,
        leader: metapb::Peer,
    ) -> Result<()> {
        if let Some(Some(region)) = self.located.lock().unwrap().get_mut(&ver_id) {
            region.leader = Some(leader.clone());
        }
        match &self.update_leader_hook {
            Some(hook) => hook(ver_id, leader),
            None => todo!(),
        }
    }

    async fn invalidate_region_cache(&self, ver_id: crate::region::RegionVerId) {
        if let Some(region) = self.located.lock().unwrap().get_mut(&ver_id) {
            *region = None;
        }
        if let Some(hook) = &self.invalidate_region_hook {
            hook(ver_id);
        }
    }

    async fn invalidate_store_cache(&self, _store_id: crate::region::StoreId) {}

    async fn on_bucket_version_not_match(
        &self,
        ver_id: &RegionVerId,
        version: u64,
        keys: Vec<Vec<u8>>,
    ) {
        if let Some(hook) = &self.bucket_version_not_match_hook {
            hook(ver_id.clone(), version, keys);
        }
    }

    async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        unimplemented!()
    }
}

fn snapshot_stores(
    slot: &std::sync::Mutex<Option<Vec<(metapb::Store, MockKvClient)>>>,
    fallback_client: &MockKvClient,
) -> Vec<(metapb::Store, Store)> {
    let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
    match guard.as_ref() {
        Some(stores) => stores
            .iter()
            .map(|(meta, client)| (meta.clone(), Store::new(Arc::new(client.clone()))))
            .collect(),
        None => vec![(
            metapb::Store {
                id: 1,
                ..Default::default()
            },
            Store::new(Arc::new(fallback_client.clone())),
        )],
    }
}

/// A one-region cluster for the store-liveness tests of the single-target read paths
/// (coprocessor tasks, scanner pages): region 1 covers every key, with peers on stores 41
/// (the leader PD reports), 44 and 45. Store 41 is down until `down` is cleared, as the
/// liveness probe sees it. The region cache's leader starts at 41 and follows
/// `update_leader`; [`DeadLeaderFixture::reload_from_pd`] puts it back to 41.
#[cfg(test)]
pub(crate) struct DeadLeaderFixture {
    pub down: Arc<std::sync::atomic::AtomicBool>,
    pub probes: Arc<std::sync::atomic::AtomicUsize>,
    leader: Arc<std::sync::Mutex<crate::region::StoreId>>,
    pub leader_updates: Arc<std::sync::Mutex<Vec<crate::region::StoreId>>>,
}

#[cfg(test)]
impl DeadLeaderFixture {
    pub const DEAD_LEADER: crate::region::StoreId = 41;

    pub fn new() -> DeadLeaderFixture {
        DeadLeaderFixture {
            down: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            probes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            leader: Arc::new(std::sync::Mutex::new(Self::DEAD_LEADER)),
            leader_updates: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    fn region(leader_store_id: crate::region::StoreId) -> RegionWithLeader {
        let peers = [41, 44, 45]
            .iter()
            .enumerate()
            .map(|(index, store_id)| metapb::Peer {
                id: index as u64 + 1,
                store_id: *store_id,
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let leader = peers
            .iter()
            .find(|peer| peer.store_id == leader_store_id)
            .cloned();
        RegionWithLeader::new(
            metapb::Region {
                id: 1,
                region_epoch: Some(RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers,
                ..Default::default()
            },
            leader,
        )
    }

    /// The region cache drops its leader update and reloads the region from PD, which still
    /// reports the dead store as the leader.
    pub fn reload_from_pd(&self) {
        *self.leader.lock().unwrap() = Self::DEAD_LEADER;
    }

    pub fn ver_id() -> RegionVerId {
        Self::region(Self::DEAD_LEADER).ver_id()
    }

    pub fn pd_client(&self, client: MockKvClient) -> MockPdClient {
        use std::sync::atomic::Ordering;

        use futures::FutureExt;

        use crate::store::Liveness;

        let leader_for_key = self.leader.clone();
        let leader_for_end_key = self.leader.clone();
        let leader_for_id = self.leader.clone();
        let update_leader = self.leader.clone();
        let leader_updates = self.leader_updates.clone();
        let probe_down = self.down.clone();
        let probes = self.probes.clone();
        MockPdClient::new(client)
            .with_region_for_key_hook(move |_| Ok(Self::region(*leader_for_key.lock().unwrap())))
            .with_region_for_end_key_hook(move |_| {
                Ok(Self::region(*leader_for_end_key.lock().unwrap()))
            })
            .with_region_for_id_hook(move |id| match id {
                1 => Ok(Self::region(*leader_for_id.lock().unwrap())),
                _ => Err(Error::RegionNotFoundInResponse { region_id: id }),
            })
            .with_update_leader_hook(move |_, peer| {
                *update_leader.lock().unwrap() = peer.store_id;
                leader_updates.lock().unwrap().push(peer.store_id);
                Ok(())
            })
            .with_store_liveness(StoreLiveness::new(Arc::new(move |store_id| {
                probes.fetch_add(1, Ordering::SeqCst);
                let down = store_id == Self::DEAD_LEADER && probe_down.load(Ordering::SeqCst);
                futures::future::ready(Some(if down {
                    Liveness::Unreachable
                } else {
                    Liveness::Reachable
                }))
                .boxed()
            })))
    }
}
