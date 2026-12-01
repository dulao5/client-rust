// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use log::debug;
use tokio::sync::Notify;
use tokio::sync::RwLock;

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

struct RegionCacheMap {
    /// RegionVerID -> Region. It stores the concrete region caches.
    /// RegionVerID is the unique identifer of a region *across time*.
    // TODO: does it need TTL?
    ver_id_to_region: HashMap<RegionVerId, RegionWithLeader>,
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
}

pub struct RegionCache<Client = RetryClient<Cluster>> {
    region_cache: RwLock<RegionCacheMap>,
    store_cache: RwLock<HashMap<StoreId, Store>>,
    inner_client: Arc<Client>,
}

impl<Client> RegionCache<Client> {
    pub fn new(inner_client: Arc<Client>) -> RegionCache<Client> {
        RegionCache {
            region_cache: RwLock::new(RegionCacheMap::new()),
            store_cache: RwLock::new(HashMap::new()),
            inner_client,
        }
    }
}

impl<C: RetryClientTrait> RegionCache<C> {
    // Retrieve cache entry by key. If there's no entry, query PD and update cache.
    pub async fn get_region_by_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let region_cache_guard = self.region_cache.read().await;
        let res = {
            region_cache_guard
                .key_to_ver_id
                .range::<Key, _>(..=key)
                .next_back()
                .map(|(x, y)| (x.clone(), y.clone()))
        };

        if let Some((_, candidate_region_ver_id)) = res {
            let region = region_cache_guard
                .ver_id_to_region
                .get(&candidate_region_ver_id)
                .unwrap();

            if region.contains(key) {
                return Ok(region.clone());
            }
        }
        drop(region_cache_guard);
        self.read_through_region_by_key(key.clone()).await
    }

    /// Retrieve cache entry covering `key` as an exclusive/inclusive end key `(start_key, end_key]`.
    ///
    /// On a cache miss, queries PD via `get_region` and falls back to `get_prev_region` when `key`
    /// matches a region boundary (`reg.start_key == key && !key.is_empty()`), matching client-go
    /// `RegionCache.LocateEndKey`.
    pub async fn get_region_by_end_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let region_cache_guard = self.region_cache.read().await;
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

        if let Some(candidate_ver_id) = candidate {
            let region = region_cache_guard
                .ver_id_to_region
                .get(&candidate_ver_id)
                .unwrap();
            if region.contains_by_end(key) {
                return Ok(region.clone());
            }
        }
        drop(region_cache_guard);
        self.read_through_region_by_end_key(key.clone()).await
    }

    /// Look up a cached region by its exact [`RegionVerId`] without querying PD.
    ///
    /// Mirrors client-go `RegionCache.GetCachedRegionWithRLock`
    /// (`internal/locate/region_cache.go:2549-2554`): returns `None` when the cache does not
    /// hold this exact epoch (for example after an invalidation, split, or merge).
    pub async fn get_cached_region_by_ver_id(
        &self,
        ver_id: &RegionVerId,
    ) -> Option<RegionWithLeader> {
        self.region_cache
            .read()
            .await
            .ver_id_to_region
            .get(ver_id)
            .cloned()
    }

    // Retrieve cache entry by RegionId. If there's no entry, query PD and update cache.
    pub async fn get_region_by_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        for _ in 0..=MAX_RETRY_WAITING_CONCURRENT_REQUEST {
            let region_cache_guard = self.region_cache.read().await;

            // check cache
            let ver_id = region_cache_guard.id_to_ver_id.get(&id);
            if let Some(ver_id) = ver_id {
                let region = region_cache_guard.ver_id_to_region.get(ver_id).unwrap();
                return Ok(region.clone());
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
    pub async fn read_through_region_by_end_key(&self, key: Key) -> Result<RegionWithLeader> {
        // go-exception: client-go `LocateEndKey(nil)` makes a single `GetRegion(nil)` PD call and
        // returns the first region (a latent quirk TiDB never hits because it supplies a non-empty
        // upper bound). `client-rust` exposes unbounded end keys in reverse scans (`Key::EMPTY`),
        // so walk forward monotonically (`next_end > cursor`) to locate the actual tail region
        // (`end_key.is_empty()`).
        if key.is_empty() {
            let mut cursor: Vec<u8> = {
                let guard = self.region_cache.read().await;
                guard
                    .key_to_ver_id
                    .iter()
                    .next_back()
                    .and_then(|(_, ver_id)| guard.ver_id_to_region.get(ver_id))
                    .map(|region| region.region.end_key.clone())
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
    async fn read_through_region_by_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        // put a notify to let others know the region id is being queried
        let notify = Arc::new(Notify::new());
        {
            let mut region_cache_guard = self.region_cache.write().await;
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
            let mut region_cache_guard = self.region_cache.write().await;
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

    pub async fn add_region(&self, region: RegionWithLeader) {
        // FIXME: will it be the performance bottleneck?
        let mut cache = self.region_cache.write().await;

        let end_key = region.end_key();
        let mut to_be_removed: HashSet<RegionVerId> = HashSet::new();

        if let Some(ver_id) = cache.id_to_ver_id.get(&region.id()) {
            if ver_id != &region.ver_id() {
                to_be_removed.insert(ver_id.clone());
            }
        }

        let mut search_range = {
            if end_key.is_empty() {
                cache.key_to_ver_id.range::<Key, _>(..)
            } else {
                cache.key_to_ver_id.range::<Key, _>(..end_key)
            }
        };
        while let Some((_, ver_id_in_cache)) = search_range.next_back() {
            let region_in_cache = cache.ver_id_to_region.get(ver_id_in_cache).unwrap();

            if region_in_cache.region.end_key > region.region.start_key {
                to_be_removed.insert(ver_id_in_cache.clone());
            } else {
                break;
            }
        }

        for ver_id in to_be_removed {
            let region_to_remove = cache.ver_id_to_region.remove(&ver_id).unwrap();
            cache.key_to_ver_id.remove(&region_to_remove.start_key());
            cache.id_to_ver_id.remove(&region_to_remove.id());
        }
        cache
            .key_to_ver_id
            .insert(region.start_key(), region.ver_id());
        cache.id_to_ver_id.insert(region.id(), region.ver_id());
        cache.ver_id_to_region.insert(region.ver_id(), region);
    }

    pub async fn update_leader(
        &self,
        ver_id: crate::region::RegionVerId,
        leader: metapb::Peer,
    ) -> Result<()> {
        let mut cache = self.region_cache.write().await;
        let region_entry = cache.ver_id_to_region.get_mut(&ver_id);
        if let Some(region) = region_entry {
            region.leader = Some(leader);
            debug!(region:? = ver_id; "updated cached region leader");
        }

        Ok(())
    }

    pub async fn invalidate_region_cache(&self, ver_id: crate::region::RegionVerId) {
        let mut cache = self.region_cache.write().await;
        let region_entry = cache.ver_id_to_region.get(&ver_id);
        if let Some(region) = region_entry {
            let id = region.id();
            let start_key = region.start_key();
            cache.ver_id_to_region.remove(&ver_id);
            cache.id_to_ver_id.remove(&id);
            cache.key_to_ver_id.remove(&start_key);
            metrics::region_cache(RegionCacheOp::InvalidateRegionFromCache, true);
            debug!(region:? = ver_id; "invalidated region cache entry");
        }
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
        let guard = cache.region_cache.read().await;
        let mut actual_keys = guard.ver_id_to_region.values().collect::<Vec<_>>();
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
}
