// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use async_trait::async_trait;
use derive_new::new;

pub use self::keyspace::EncodeKeyspace;
pub use self::keyspace::KeyMode;
pub use self::keyspace::Keyspace;
pub use self::keyspace::TruncateKeyspace;
pub use self::plan::Collect;
pub use self::plan::CollectError;
pub use self::plan::CollectSingle;
pub use self::plan::CollectWithShard;
pub use self::plan::DefaultProcessor;
pub use self::plan::Dispatch;
pub use self::plan::ExtractError;
pub use self::plan::Merge;
pub use self::plan::MergeResponse;
pub use self::plan::Plan;
pub use self::plan::Process;
pub use self::plan::ProcessResponse;
pub use self::plan::ResolveLock;
pub use self::plan::ResponseWithShard;
pub use self::plan::RetryableMultiRegion;
pub(crate) use self::plan_builder::FirstSend;
pub(crate) use self::plan_builder::NoTarget;
pub use self::plan_builder::PlanBuilder;
pub(crate) use self::plan_builder::RegionNeedsPlan;
pub use self::plan_builder::SingleKey;
pub(crate) use self::plan_builder::Targetted;
pub use self::region_request::store_shutting_down;
pub use self::replica::ReplicaRead;
pub use self::replica::ReplicaReadType;
pub use self::shard::Batchable;
pub use self::shard::HasNextBatch;
pub use self::shard::NextBatch;
pub use self::shard::RangeRequest;
pub use self::shard::Shardable;
use crate::backoff::Backoff;
use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::backoff::OPTIMISTIC_BACKOFF;
use crate::backoff::PESSIMISTIC_BACKOFF;
use crate::store::Request;
use crate::store::{HasKeyErrors, Store};
use crate::transaction::HasLocks;

pub(crate) mod keyspace;
pub mod plan;
mod plan_builder;
pub(crate) mod region_request;
pub(crate) mod replica;
mod send_selector;
mod shard;

/// Abstracts any request sent to a TiKV server.
#[async_trait]
pub trait KvRequest: Request + Sized + Clone + Sync + Send + 'static {
    /// The expected response to the request.
    type Response: HasKeyErrors + HasLocks + Clone + Send + 'static;
}

/// For requests or plans which are handled at TiKV store (other than region) level.
pub trait StoreRequest {
    /// Apply the request to specified TiKV store.
    fn apply_store(&mut self, store: &Store);
}

#[derive(Clone, Debug, new, Eq, PartialEq)]
pub struct RetryOptions {
    /// How to retry when there is a region error and we need to resolve regions with PD.
    pub region_backoff: Backoff,
    /// How to retry when a key is locked.
    pub lock_backoff: Backoff,
}

impl RetryOptions {
    pub const fn default_optimistic() -> RetryOptions {
        RetryOptions {
            region_backoff: DEFAULT_REGION_BACKOFF,
            lock_backoff: OPTIMISTIC_BACKOFF,
        }
    }

    pub const fn default_pessimistic() -> RetryOptions {
        RetryOptions {
            region_backoff: DEFAULT_REGION_BACKOFF,
            lock_backoff: PESSIMISTIC_BACKOFF,
        }
    }

    /// The options of one read (a point get, a BatchGet, a scan batch, a coprocessor task),
    /// taken from these at its start. A [`Backoff::time_budget`] region backoff is
    /// [started](Backoff::start) here: client-go gives each read a new `Backoffer`
    /// (`NewBackofferWithVars`) that its region retries, its lock resolution and its lock
    /// waits all draw from. A time-budget lock backoff therefore shares the region one (its
    /// own `max_sleep_ms` is not used); any other lock backoff stays separate, as before.
    pub fn for_read(&self) -> RetryOptions {
        let region_backoff = self.region_backoff.start();
        let lock_backoff = if region_backoff.is_time_budget() && self.lock_backoff.is_time_budget()
        {
            region_backoff.clone()
        } else {
            self.lock_backoff.start()
        };
        RetryOptions {
            region_backoff,
            lock_backoff,
        }
    }

    pub const fn none() -> RetryOptions {
        RetryOptions {
            region_backoff: Backoff::no_backoff(),
            lock_backoff: Backoff::no_backoff(),
        }
    }
}

#[cfg(test)]
mod test {
    use std::any::Any;
    use std::iter;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use tonic::transport::Channel;

    use super::*;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::proto::keyspacepb;
    use crate::proto::kvrpcpb;
    use crate::proto::metapb::{self, RegionEpoch};
    use crate::proto::pdpb::Timestamp;
    use crate::proto::tikvpb::tikv_client::TikvClient;
    use crate::region::{RegionId, RegionVerId, RegionWithLeader, StoreId};
    use crate::store::region_stream_for_keys;
    use crate::store::HasRegionError;
    use crate::store::{RegionStore, Store};
    use crate::transaction::lowering::new_commit_request;
    use crate::Error;
    use crate::Key;
    use crate::Result;

    #[tokio::test]
    async fn a_single_shard_runs_on_the_calling_task() {
        #[derive(Debug, Clone)]
        struct MockRpcResponse;

        impl HasKeyErrors for MockRpcResponse {
            fn key_errors(&mut self) -> Option<Vec<Error>> {
                None
            }
        }

        impl HasRegionError for MockRpcResponse {
            fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
                None
            }
        }

        impl HasLocks for MockRpcResponse {}

        #[derive(Clone)]
        struct MockKvRequest;

        #[async_trait]
        impl Request for MockKvRequest {
            async fn dispatch(&self, _: &TikvClient<Channel>, _: Duration) -> Result<Box<dyn Any>> {
                Ok(Box::new(MockRpcResponse {}))
            }

            fn label(&self) -> &'static str {
                "mock"
            }

            fn as_any(&self) -> &dyn Any {
                self
            }

            fn set_target(&mut self, _: &RegionWithLeader, _: &metapb::Peer, _: bool) {}

            fn set_api_version(&mut self, _: kvrpcpb::ApiVersion) {}
        }

        #[async_trait]
        impl KvRequest for MockKvRequest {
            type Response = MockRpcResponse;
        }

        impl Shardable for MockKvRequest {
            type Shard = Vec<Vec<u8>>;

            fn shards(
                &self,
                pd_client: &std::sync::Arc<impl crate::pd::PdClient>,
            ) -> futures::stream::BoxStream<
                'static,
                crate::Result<(Self::Shard, crate::region::RegionWithLeader)>,
            > {
                region_stream_for_keys(
                    Some(Key::from("mock_key".to_owned())).into_iter(),
                    pd_client.clone(),
                )
            }

            fn apply_shard(&mut self, _shard: Self::Shard) {}

            fn apply_store(&mut self, _store: &crate::store::RegionStore) -> crate::Result<()> {
                Ok(())
            }
        }

        // The test body is not a spawned task (`block_on`): a dispatch on a spawned task
        // sees a task id.
        let spawned = Arc::new(AtomicBool::new(true));
        let seen = spawned.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                seen.store(tokio::task::try_id().is_some(), Ordering::SeqCst);
                Ok(Box::new(MockRpcResponse) as Box<dyn Any>)
            },
        )));
        let plan = crate::request::PlanBuilder::new(pd_client, Keyspace::Disable, MockKvRequest)
            .retry_multi_region(Backoff::no_jitter_backoff(1, 1, 3))
            .extract_error()
            .plan();
        assert_eq!(plan.execute().await.unwrap().len(), 1);
        assert!(!spawned.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_retry_after_a_region_error_of_the_inline_attempt_is_spawned() {
        #[derive(Debug, Clone)]
        struct MockRpcResponse {
            region_error: bool,
        }

        impl HasKeyErrors for MockRpcResponse {
            fn key_errors(&mut self) -> Option<Vec<Error>> {
                None
            }
        }

        impl HasRegionError for MockRpcResponse {
            fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
                self.region_error
                    .then(crate::proto::errorpb::Error::default)
            }
        }

        impl HasLocks for MockRpcResponse {}

        #[derive(Clone)]
        struct MockKvRequest;

        #[async_trait]
        impl Request for MockKvRequest {
            async fn dispatch(&self, _: &TikvClient<Channel>, _: Duration) -> Result<Box<dyn Any>> {
                unreachable!("dispatched through the mock client's hook")
            }

            fn label(&self) -> &'static str {
                "mock"
            }

            fn as_any(&self) -> &dyn Any {
                self
            }

            fn set_target(&mut self, _: &RegionWithLeader, _: &metapb::Peer, _: bool) {}

            fn set_api_version(&mut self, _: kvrpcpb::ApiVersion) {}
        }

        #[async_trait]
        impl KvRequest for MockKvRequest {
            type Response = MockRpcResponse;
        }

        impl Shardable for MockKvRequest {
            type Shard = Vec<Vec<u8>>;

            fn shards(
                &self,
                pd_client: &std::sync::Arc<impl crate::pd::PdClient>,
            ) -> futures::stream::BoxStream<
                'static,
                crate::Result<(Self::Shard, crate::region::RegionWithLeader)>,
            > {
                region_stream_for_keys(
                    Some(Key::from("mock_key".to_owned())).into_iter(),
                    pd_client.clone(),
                )
            }

            fn apply_shard(&mut self, _shard: Self::Shard) {}

            fn apply_store(&mut self, _store: &crate::store::RegionStore) -> crate::Result<()> {
                Ok(())
            }
        }

        // Per dispatch: whether it ran on a spawned task. The first answers a region error.
        let on_spawned_task = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = on_spawned_task.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                let mut seen = seen.lock().unwrap();
                seen.push(tokio::task::try_id().is_some());
                Ok(Box::new(MockRpcResponse {
                    region_error: seen.len() == 1,
                }) as Box<dyn Any>)
            },
        )));
        let plan = crate::request::PlanBuilder::new(pd_client, Keyspace::Disable, MockKvRequest)
            .retry_multi_region(Backoff::no_jitter_backoff(1, 1, 3))
            .extract_error()
            .plan();
        assert_eq!(plan.execute().await.unwrap().len(), 1);
        // The first attempt on the calling task, the retry on a spawned one.
        assert_eq!(*on_spawned_task.lock().unwrap(), vec![false, true]);
    }

    #[tokio::test]
    async fn test_region_retry() {
        #[derive(Debug, Clone)]
        struct MockRpcResponse;

        impl HasKeyErrors for MockRpcResponse {
            fn key_errors(&mut self) -> Option<Vec<Error>> {
                None
            }
        }

        impl HasRegionError for MockRpcResponse {
            fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
                Some(crate::proto::errorpb::Error::default())
            }
        }

        impl HasLocks for MockRpcResponse {}

        #[derive(Clone)]
        struct MockKvRequest {
            test_invoking_count: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl Request for MockKvRequest {
            async fn dispatch(&self, _: &TikvClient<Channel>, _: Duration) -> Result<Box<dyn Any>> {
                Ok(Box::new(MockRpcResponse {}))
            }

            fn label(&self) -> &'static str {
                "mock"
            }

            fn as_any(&self) -> &dyn Any {
                self
            }

            fn set_target(&mut self, _: &RegionWithLeader, _: &metapb::Peer, _: bool) {}

            fn set_api_version(&mut self, _: kvrpcpb::ApiVersion) {}
        }

        #[async_trait]
        impl KvRequest for MockKvRequest {
            type Response = MockRpcResponse;
        }

        impl Shardable for MockKvRequest {
            type Shard = Vec<Vec<u8>>;

            fn shards(
                &self,
                pd_client: &std::sync::Arc<impl crate::pd::PdClient>,
            ) -> futures::stream::BoxStream<
                'static,
                crate::Result<(Self::Shard, crate::region::RegionWithLeader)>,
            > {
                // Increases by 1 for each call.
                self.test_invoking_count
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                region_stream_for_keys(
                    Some(Key::from("mock_key".to_owned())).into_iter(),
                    pd_client.clone(),
                )
            }

            fn apply_shard(&mut self, _shard: Self::Shard) {}

            fn apply_store(&mut self, _store: &crate::store::RegionStore) -> crate::Result<()> {
                Ok(())
            }
        }

        let invoking_count = Arc::new(AtomicUsize::new(0));

        let request = MockKvRequest {
            test_invoking_count: invoking_count.clone(),
        };

        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |_: &dyn Any| Ok(Box::new(MockRpcResponse) as Box<dyn Any>),
        )));

        let plan = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, request)
            .retry_multi_region(Backoff::no_jitter_backoff(1, 1, 3))
            .extract_error()
            .plan();
        let _ = plan.execute().await;

        // Original call plus the 3 retries
        assert_eq!(invoking_count.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn test_fallback_mapping_error_tries_remaining_voter() {
        #[derive(Debug, Clone)]
        struct MockOkResponse;

        impl HasKeyErrors for MockOkResponse {
            fn key_errors(&mut self) -> Option<Vec<Error>> {
                None
            }
        }

        impl HasRegionError for MockOkResponse {
            fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
                None
            }
        }

        impl HasLocks for MockOkResponse {}

        struct FlakyStoreMappingPdClient {
            client: MockKvClient,
            mapped_store_ids: std::sync::Mutex<Vec<StoreId>>,
            invalidate_region_count: AtomicUsize,
            invalidated_store_ids: std::sync::Mutex<Vec<StoreId>>,
        }

        impl FlakyStoreMappingPdClient {
            fn region() -> RegionWithLeader {
                let leader = metapb::Peer {
                    id: 1,
                    store_id: 41,
                    ..Default::default()
                };
                let follower = metapb::Peer {
                    id: 2,
                    store_id: 42,
                    ..Default::default()
                };
                let second_follower = metapb::Peer {
                    id: 3,
                    store_id: 43,
                    ..Default::default()
                };
                RegionWithLeader::new(
                    metapb::Region {
                        id: 1,
                        start_key: vec![],
                        end_key: vec![],
                        region_epoch: Some(RegionEpoch {
                            conf_ver: 0,
                            version: 0,
                        }),
                        peers: vec![leader.clone(), follower, second_follower],
                        ..Default::default()
                    },
                    Some(leader),
                )
            }
        }

        #[async_trait]
        impl crate::pd::PdClient for FlakyStoreMappingPdClient {
            type KvClient = MockKvClient;

            async fn map_region_to_store(
                self: Arc<Self>,
                region: RegionWithLeader,
            ) -> Result<RegionStore> {
                let store_id = region.get_store_id()?;
                {
                    let mut mapped_store_ids = self.mapped_store_ids.lock().unwrap();
                    mapped_store_ids.push(store_id);
                }
                if store_id == 42 {
                    Err(Error::GrpcAPI(tonic::Status::unavailable(
                        "follower mapping failure",
                    )))
                } else {
                    Ok(RegionStore::new(region, Arc::new(self.client.clone())))
                }
            }

            async fn region_for_key(&self, _: &Key) -> Result<RegionWithLeader> {
                Ok(Self::region())
            }

            async fn region_for_end_key(&self, _: &Key) -> Result<RegionWithLeader> {
                Ok(Self::region())
            }

            async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
                match id {
                    1 => self.region_for_key(&Key::EMPTY).await,
                    _ => Err(Error::RegionNotFoundInResponse { region_id: id }),
                }
            }

            async fn all_stores(&self) -> Result<Vec<Store>> {
                Ok(vec![Store::new(Arc::new(self.client.clone()))])
            }

            async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
                Ok(Timestamp::default())
            }

            async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
                unimplemented!()
            }

            async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
                unimplemented!()
            }

            async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
                unimplemented!()
            }

            async fn update_leader(
                &self,
                _ver_id: RegionVerId,
                _leader: metapb::Peer,
            ) -> Result<()> {
                Ok(())
            }

            async fn invalidate_region_cache(&self, _ver_id: RegionVerId) {
                self.invalidate_region_count.fetch_add(1, Ordering::SeqCst);
            }

            async fn invalidate_store_cache(&self, store_id: StoreId) {
                self.invalidated_store_ids.lock().unwrap().push(store_id);
            }
        }

        #[derive(Clone)]
        struct MockKvRequest {
            shard_invoking_count: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl Request for MockKvRequest {
            async fn dispatch(&self, _: &TikvClient<Channel>, _: Duration) -> Result<Box<dyn Any>> {
                Ok(Box::new(MockOkResponse))
            }

            fn label(&self) -> &'static str {
                "mock"
            }

            fn as_any(&self) -> &dyn Any {
                self
            }

            fn set_target(&mut self, _: &RegionWithLeader, _: &metapb::Peer, _: bool) {}

            fn set_api_version(&mut self, _: kvrpcpb::ApiVersion) {}
        }

        #[async_trait]
        impl KvRequest for MockKvRequest {
            type Response = MockOkResponse;
        }

        impl Shardable for MockKvRequest {
            type Shard = Vec<Vec<u8>>;

            fn shards(
                &self,
                pd_client: &Arc<impl crate::pd::PdClient>,
            ) -> futures::stream::BoxStream<
                'static,
                crate::Result<(Self::Shard, crate::region::RegionWithLeader)>,
            > {
                self.shard_invoking_count.fetch_add(1, Ordering::SeqCst);
                region_stream_for_keys(
                    Some(Key::from("mock_key".to_owned())).into_iter(),
                    pd_client.clone(),
                )
            }

            fn apply_shard(&mut self, _shard: Self::Shard) {}

            fn apply_store(&mut self, _store: &crate::store::RegionStore) -> crate::Result<()> {
                Ok(())
            }
        }

        let dispatch_count = Arc::new(AtomicUsize::new(0));
        let shard_invoking_count = Arc::new(AtomicUsize::new(0));
        let dispatch_count_clone = dispatch_count.clone();

        let pd_client = Arc::new(FlakyStoreMappingPdClient {
            client: MockKvClient::with_dispatch_hook(move |_: &dyn Any| {
                if dispatch_count_clone.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(Error::GrpcAPI(tonic::Status::unavailable(
                        "leader unavailable",
                    )))
                } else {
                    Ok(Box::new(MockOkResponse) as Box<dyn Any>)
                }
            }),
            mapped_store_ids: std::sync::Mutex::new(Vec::new()),
            invalidate_region_count: AtomicUsize::new(0),
            invalidated_store_ids: std::sync::Mutex::new(Vec::new()),
        });

        let request = MockKvRequest {
            shard_invoking_count: shard_invoking_count.clone(),
        };

        let plan = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, request)
            .retry_multi_region(Backoff::no_jitter_backoff(1, 1, 3))
            .plan();

        let response = plan.execute().await;
        assert!(response.is_ok());
        assert_eq!(dispatch_count.load(Ordering::SeqCst), 2);
        assert_eq!(shard_invoking_count.load(Ordering::SeqCst), 1);
        assert_eq!(
            pd_client.mapped_store_ids.lock().unwrap().as_slice(),
            &[41, 42, 43],
            "a failed follower mapping must not hide the remaining healthy voter"
        );
        assert_eq!(pd_client.invalidate_region_count.load(Ordering::SeqCst), 0);
        assert_eq!(
            pd_client.invalidated_store_ids.lock().unwrap().as_slice(),
            &[41, 42],
            "both the failed leader RPC and failed follower mapping invalidate their Store entries"
        );
    }

    #[tokio::test]
    async fn test_all_mapping_errors_reload_stale_region() {
        let old_region = fallback_region(&[44]);
        let mut new_region = fallback_region(&[]);
        let new_leader = metapb::Peer {
            id: 3,
            store_id: 45,
            ..Default::default()
        };
        Arc::make_mut(&mut new_region.region).peers = vec![new_leader.clone()];
        new_region.leader = Some(new_leader);

        let region_invalidated = Arc::new(AtomicBool::new(false));
        let locate_invalidated = region_invalidated.clone();
        let invalidate_observer = region_invalidated.clone();
        let mapping_attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracked_mapping_attempts = mapping_attempts.clone();
        let client = MockKvClient::with_dispatch_hook(|_: &dyn Any| {
            Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>)
        });
        let mapping_client = client.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| {
                    if locate_invalidated.load(Ordering::SeqCst) {
                        Ok(new_region.clone())
                    } else {
                        Ok(old_region.clone())
                    }
                })
                .with_map_region_to_store_hook(move |region| {
                    let store_id = region.get_store_id()?;
                    tracked_mapping_attempts.lock().unwrap().push(store_id);
                    if store_id == 41 || store_id == 44 {
                        Err(Error::GrpcAPI(tonic::Status::unavailable(
                            "stale peer mapping failed",
                        )))
                    } else {
                        Ok(RegionStore::new(region, Arc::new(mapping_client.clone())))
                    }
                })
                .with_invalidate_region_hook(move |_| {
                    invalidate_observer.store(true, Ordering::SeqCst);
                }),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_jitter_backoff(1, 1, 1)).await;

        assert!(response.is_ok());
        assert!(region_invalidated.load(Ordering::SeqCst));
        assert_eq!(
            mapping_attempts.lock().unwrap().as_slice(),
            &[41, 44, 45],
            "after every stale peer fails to map, retry must load the replacement Region"
        );
    }

    #[tokio::test]
    async fn test_extract_error() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |_: &dyn Any| {
                Ok(Box::new(kvrpcpb::CommitResponse {
                    error: Some(kvrpcpb::KeyError::default()),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));

        let key: Key = "key".to_owned().into();
        let req = new_commit_request(iter::once(key), Timestamp::default(), Timestamp::default());

        // does not extract error
        let plan =
            crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, req.clone())
                .retry_multi_region(OPTIMISTIC_BACKOFF)
                .plan();
        assert!(plan.execute().await.is_ok());

        // extract error
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, req)
            .retry_multi_region(OPTIMISTIC_BACKOFF)
            .extract_error()
            .plan();
        assert!(plan.execute().await.is_err());
    }

    #[tokio::test]
    async fn test_grpc_error_invalidates_store_cache() {
        #[derive(Debug, Clone)]
        struct MockOkResponse;

        impl HasKeyErrors for MockOkResponse {
            fn key_errors(&mut self) -> Option<Vec<Error>> {
                None
            }
        }

        impl HasRegionError for MockOkResponse {
            fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
                None
            }
        }

        impl HasLocks for MockOkResponse {}

        struct InvalidationTrackingPdClient {
            client: MockKvClient,
            invalidate_region_count: AtomicUsize,
            invalidate_store_count: AtomicUsize,
        }

        impl InvalidationTrackingPdClient {
            fn region() -> RegionWithLeader {
                RegionWithLeader::new(
                    metapb::Region {
                        id: 1,
                        start_key: vec![],
                        end_key: vec![],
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
        }

        #[async_trait]
        impl crate::pd::PdClient for InvalidationTrackingPdClient {
            type KvClient = MockKvClient;

            async fn map_region_to_store(
                self: Arc<Self>,
                region: RegionWithLeader,
            ) -> Result<RegionStore> {
                Ok(RegionStore::new(region, Arc::new(self.client.clone())))
            }

            async fn region_for_key(&self, _: &Key) -> Result<RegionWithLeader> {
                Ok(Self::region())
            }

            async fn region_for_end_key(&self, _: &Key) -> Result<RegionWithLeader> {
                Ok(Self::region())
            }

            async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
                match id {
                    1 => Ok(Self::region()),
                    _ => Err(Error::RegionNotFoundInResponse { region_id: id }),
                }
            }

            async fn all_stores(&self) -> Result<Vec<Store>> {
                Ok(vec![Store::new(Arc::new(self.client.clone()))])
            }

            async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
                Ok(Timestamp::default())
            }

            async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
                unimplemented!()
            }

            async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
                unimplemented!()
            }

            async fn load_keyspace(&self, _keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
                unimplemented!()
            }

            async fn update_leader(
                &self,
                _ver_id: RegionVerId,
                _leader: metapb::Peer,
            ) -> Result<()> {
                Ok(())
            }

            async fn invalidate_region_cache(&self, _ver_id: RegionVerId) {
                self.invalidate_region_count.fetch_add(1, Ordering::SeqCst);
            }

            async fn invalidate_store_cache(&self, _store_id: StoreId) {
                self.invalidate_store_count.fetch_add(1, Ordering::SeqCst);
            }
        }

        #[derive(Clone)]
        struct MockKvRequest;

        #[async_trait]
        impl Request for MockKvRequest {
            async fn dispatch(&self, _: &TikvClient<Channel>, _: Duration) -> Result<Box<dyn Any>> {
                Ok(Box::new(MockOkResponse))
            }

            fn label(&self) -> &'static str {
                "mock"
            }

            fn as_any(&self) -> &dyn Any {
                self
            }

            fn set_target(&mut self, _: &RegionWithLeader, _: &metapb::Peer, _: bool) {}

            fn set_api_version(&mut self, _: kvrpcpb::ApiVersion) {}
        }

        #[async_trait]
        impl KvRequest for MockKvRequest {
            type Response = MockOkResponse;
        }

        impl Shardable for MockKvRequest {
            type Shard = Vec<Vec<u8>>;

            fn shards(
                &self,
                pd_client: &Arc<impl crate::pd::PdClient>,
            ) -> futures::stream::BoxStream<
                'static,
                crate::Result<(Self::Shard, crate::region::RegionWithLeader)>,
            > {
                region_stream_for_keys(
                    Some(Key::from("mock_key".to_owned())).into_iter(),
                    pd_client.clone(),
                )
            }

            fn apply_shard(&mut self, _shard: Self::Shard) {}

            fn apply_store(&mut self, _store: &crate::store::RegionStore) -> crate::Result<()> {
                Ok(())
            }
        }

        let fail_first_dispatch = Arc::new(AtomicBool::new(true));
        let pd_client = Arc::new(InvalidationTrackingPdClient {
            client: MockKvClient::with_dispatch_hook(move |_: &dyn Any| {
                if fail_first_dispatch.swap(false, Ordering::SeqCst) {
                    Err(Error::GrpcAPI(tonic::Status::unavailable(
                        "transient failure",
                    )))
                } else {
                    Ok(Box::new(MockOkResponse) as Box<dyn Any>)
                }
            }),
            invalidate_region_count: AtomicUsize::new(0),
            invalidate_store_count: AtomicUsize::new(0),
        });

        let plan =
            crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, MockKvRequest)
                .retry_multi_region(Backoff::no_jitter_backoff(1, 1, 1))
                .plan();
        let response = plan.execute().await;
        assert!(response.is_ok());
        assert_eq!(pd_client.invalidate_region_count.load(Ordering::SeqCst), 1);
        assert_eq!(pd_client.invalidate_store_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_unreachable_leader_falls_back_to_voter_without_replica_read() {
        let leader = metapb::Peer {
            id: 1,
            store_id: 41,
            ..Default::default()
        };
        let learner = metapb::Peer {
            id: 2,
            store_id: 42,
            role: metapb::PeerRole::Learner as i32,
            ..Default::default()
        };
        let witness = metapb::Peer {
            id: 3,
            store_id: 43,
            is_witness: true,
            ..Default::default()
        };
        let follower = metapb::Peer {
            id: 4,
            store_id: 44,
            ..Default::default()
        };
        let region = RegionWithLeader::new(
            metapb::Region {
                id: 1,
                region_epoch: Some(RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![leader.clone(), learner, witness, follower.clone()],
                ..Default::default()
            },
            Some(leader),
        );

        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let context = fallback_get_context(request);
            let store_id = context.peer.as_ref().expect("target peer").store_id;
            dispatch_accesses
                .lock()
                .unwrap()
                .push((store_id, context.replica_read));
            if store_id == 41 {
                Err(Error::GrpcAPI(tonic::Status::unavailable(
                    "leader unavailable",
                )))
            } else {
                Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        not_leader: Some(crate::proto::errorpb::NotLeader {
                            region_id: 1,
                            leader: None,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            }
        });
        let located_region = region.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client).with_region_for_key_hook(move |_| Ok(located_region.clone())),
        );
        let response = execute_fallback_get(pd_client, Backoff::no_backoff()).await;

        assert!(response.is_err());
        assert_eq!(
            accesses.lock().unwrap().as_slice(),
            &[(41, false), (44, false)],
            "leader is tried first; learner and witness are skipped; fallback stays a normal request"
        );
    }

    fn fallback_region(follower_store_ids: &[StoreId]) -> RegionWithLeader {
        let leader = metapb::Peer {
            id: 1,
            store_id: 41,
            ..Default::default()
        };
        let mut peers = Vec::with_capacity(1 + follower_store_ids.len());
        peers.push(leader.clone());
        peers.extend(
            follower_store_ids
                .iter()
                .enumerate()
                .map(|(index, store_id)| metapb::Peer {
                    id: index as u64 + 2,
                    store_id: *store_id,
                    ..Default::default()
                }),
        );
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
            Some(leader),
        )
    }

    fn fallback_get_context(request: &dyn Any) -> &kvrpcpb::Context {
        request
            .downcast_ref::<kvrpcpb::GetRequest>()
            .expect("get request")
            .context
            .as_ref()
            .expect("request context")
    }

    async fn execute_fallback_get<PdC: crate::pd::PdClient>(
        pd_client: Arc<PdC>,
        backoff: Backoff,
    ) -> Result<Vec<Result<kvrpcpb::GetResponse>>> {
        PlanBuilder::new(
            pd_client,
            Keyspace::Disable,
            kvrpcpb::GetRequest {
                key: b"key".to_vec(),
                ..Default::default()
            },
        )
        .retry_multi_region(backoff)
        .plan()
        .execute()
        .await
    }

    #[tokio::test]
    async fn test_not_leader_follower_does_not_hide_remaining_voters() {
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let context = fallback_get_context(request);
            let store_id = context.peer.as_ref().expect("target peer").store_id;
            dispatch_accesses
                .lock()
                .unwrap()
                .push((store_id, context.replica_read));
            match store_id {
                41 => Err(Error::GrpcAPI(tonic::Status::unavailable(
                    "leader unavailable",
                ))),
                44 => Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        not_leader: Some(crate::proto::errorpb::NotLeader {
                            region_id: 1,
                            leader: None,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>),
                45 => Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>),
                _ => unreachable!(),
            }
        });
        let region = fallback_region(&[44, 45]);
        let located_region = region.clone();
        let updated_leader_store_id = Arc::new(AtomicU64::new(0));
        let tracked_leader_store_id = updated_leader_store_id.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| Ok(located_region.clone()))
                .with_update_leader_hook(move |_, leader| {
                    tracked_leader_store_id.store(leader.store_id, Ordering::SeqCst);
                    Ok(())
                }),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_backoff()).await;

        assert!(response.is_ok());
        assert_eq!(
            accesses.lock().unwrap().as_slice(),
            &[(41, false), (44, false), (45, false)]
        );
        assert_eq!(updated_leader_store_id.load(Ordering::SeqCst), 45);
    }

    #[tokio::test]
    async fn test_follower_leader_hint_is_ignored() {
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let store_id = fallback_get_context(request)
                .peer
                .as_ref()
                .expect("target peer")
                .store_id;
            dispatch_accesses.lock().unwrap().push(store_id);
            if store_id == 41 {
                return Err(Error::GrpcAPI(tonic::Status::unavailable(
                    "leader unavailable",
                )));
            }

            let leader = (store_id == 44).then_some(metapb::Peer {
                id: 3,
                store_id: 45,
                ..Default::default()
            });
            Ok(Box::new(kvrpcpb::GetResponse {
                region_error: Some(Box::new(crate::proto::errorpb::Error {
                    not_leader: Some(crate::proto::errorpb::NotLeader {
                        region_id: 1,
                        // Store 44 points at store 45, but fallback deliberately
                        // ignores follower hints. Store 45 is tried naturally
                        // and independently reports that it is not the leader.
                        leader,
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }) as Box<dyn Any>)
        });
        let region = fallback_region(&[44, 45]);
        let located_region = region.clone();
        let update_leader_count = Arc::new(AtomicUsize::new(0));
        let tracked_update_leader_count = update_leader_count.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| Ok(located_region.clone()))
                .with_update_leader_hook(move |_, _| {
                    tracked_update_leader_count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_jitter_backoff(1, 1, 1)).await;

        assert!(matches!(
            response,
            Err(Error::GrpcAPI(status)) if status.code() == tonic::Code::Unavailable
        ));
        assert_eq!(
            accesses.lock().unwrap().as_slice(),
            &[41, 44, 45, 41, 44, 45]
        );
        assert_eq!(
            update_leader_count.load(Ordering::SeqCst),
            0,
            "a fallback follower's leader hint must not update the cache"
        );
    }

    #[tokio::test]
    async fn test_invalidating_routing_error_outweighs_fallback_server_busy() {
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let store_id = fallback_get_context(request)
                .peer
                .as_ref()
                .expect("target peer")
                .store_id;
            dispatch_accesses.lock().unwrap().push(store_id);
            if store_id == 41 {
                Err(Error::GrpcAPI(tonic::Status::unavailable(
                    "cached leader unavailable",
                )))
            } else {
                Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        server_is_busy: Some(crate::proto::errorpb::ServerIsBusy::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            }
        });
        let region = fallback_region(&[44]);
        let located_region = region.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client).with_region_for_key_hook(move |_| Ok(located_region.clone())),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_backoff()).await;

        assert!(matches!(
            response,
            Err(Error::GrpcAPI(status)) if status.code() == tonic::Code::Unavailable
        ));
        assert_eq!(accesses.lock().unwrap().as_slice(), &[41, 44]);
    }

    #[tokio::test]
    async fn test_fallback_not_leader_invalidates_stale_region() {
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let store_id = fallback_get_context(request)
                .peer
                .as_ref()
                .expect("target peer")
                .store_id;
            dispatch_accesses.lock().unwrap().push(store_id);
            if store_id == 41 {
                Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                    "cached leader timed out",
                )))
            } else {
                Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        not_leader: Some(crate::proto::errorpb::NotLeader {
                            region_id: 1,
                            leader: None,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            }
        });
        let region = fallback_region(&[44]);
        let located_region = region.clone();
        let invalidate_count = Arc::new(AtomicUsize::new(0));
        let tracked_invalidate_count = invalidate_count.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| Ok(located_region.clone()))
                .with_invalidate_region_hook(move |_| {
                    tracked_invalidate_count.fetch_add(1, Ordering::SeqCst);
                }),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_backoff()).await;

        assert!(matches!(response, Err(Error::LeaderNotFound { .. })));
        assert_eq!(accesses.lock().unwrap().as_slice(), &[41, 44]);
        assert_eq!(invalidate_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_nonzero_server_busy_reloads_cached_leader() {
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let leader_busy = Arc::new(AtomicBool::new(false));
        let dispatch_leader_busy = leader_busy.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let context = fallback_get_context(request);
            let store_id = context.peer.as_ref().expect("target peer").store_id;
            dispatch_accesses
                .lock()
                .unwrap()
                .push((store_id, context.replica_read));
            if store_id == 41 {
                dispatch_leader_busy.store(true, Ordering::SeqCst);
                Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        server_is_busy: Some(crate::proto::errorpb::ServerIsBusy {
                            estimated_wait_ms: 500,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            } else {
                Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>)
            }
        });
        let initial_region = fallback_region(&[44]);
        let mut updated_region = initial_region.clone();
        updated_region.leader = updated_region
            .region
            .peers
            .iter()
            .find(|peer| peer.store_id == 44)
            .cloned();
        let pd_client = Arc::new(
            MockPdClient::new(client).with_region_for_key_hook(move |_| {
                if leader_busy.load(Ordering::SeqCst) {
                    Ok(updated_region.clone())
                } else {
                    Ok(initial_region.clone())
                }
            }),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_jitter_backoff(1, 1, 1)).await;

        assert!(response.is_ok());
        assert_eq!(
            accesses.lock().unwrap().as_slice(),
            &[(41, false), (44, false)],
            "a nonzero busy response must re-read the shared leader cache"
        );
    }

    #[tokio::test]
    async fn test_second_server_busy_zero_probes_followers_without_replica_read() {
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let context = fallback_get_context(request);
            let store_id = context.peer.as_ref().expect("target peer").store_id;
            dispatch_accesses
                .lock()
                .unwrap()
                .push((store_id, context.replica_read));
            match store_id {
                41 => Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        server_is_busy: Some(crate::proto::errorpb::ServerIsBusy::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>),
                44 => Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        not_leader: Some(crate::proto::errorpb::NotLeader {
                            region_id: 1,
                            leader: None,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>),
                45 => Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>),
                _ => unreachable!(),
            }
        });
        let region = fallback_region(&[44, 45]);
        let located_region = region.clone();
        let updated_leader_store_id = Arc::new(AtomicU64::new(0));
        let tracked_leader_store_id = updated_leader_store_id.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| Ok(located_region.clone()))
                .with_update_leader_hook(move |_, leader| {
                    tracked_leader_store_id.store(leader.store_id, Ordering::SeqCst);
                    Ok(())
                }),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_jitter_backoff(1, 1, 2)).await;

        assert!(response.is_ok());
        assert_eq!(
            accesses.lock().unwrap().as_slice(),
            &[(41, false), (41, false), (44, false), (45, false)],
            "the same leader is retried once, then followers are probed with leader-read semantics"
        );
        assert_eq!(updated_leader_store_id.load(Ordering::SeqCst), 45);
    }

    #[tokio::test]
    async fn test_server_busy_follower_probe_is_one_shot() {
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let leader_attempts = Arc::new(AtomicUsize::new(0));
        let dispatch_leader_attempts = leader_attempts.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let context = fallback_get_context(request);
            let store_id = context.peer.as_ref().expect("target peer").store_id;
            dispatch_accesses
                .lock()
                .unwrap()
                .push((store_id, context.replica_read));
            if store_id == 41 {
                if dispatch_leader_attempts.fetch_add(1, Ordering::SeqCst) < 3 {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        region_error: Some(Box::new(crate::proto::errorpb::Error {
                            server_is_busy: Some(crate::proto::errorpb::ServerIsBusy::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>);
            }

            Ok(Box::new(kvrpcpb::GetResponse {
                region_error: Some(Box::new(crate::proto::errorpb::Error {
                    not_leader: Some(crate::proto::errorpb::NotLeader {
                        region_id: 1,
                        leader: None,
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }) as Box<dyn Any>)
        });
        let region = fallback_region(&[44, 45]);
        let located_region = region.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client).with_region_for_key_hook(move |_| Ok(located_region.clone())),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_jitter_backoff(1, 1, 3)).await;

        assert!(response.is_ok());
        assert_eq!(
            accesses.lock().unwrap().as_slice(),
            &[
                (41, false),
                (41, false),
                (44, false),
                (45, false),
                (41, false),
                (41, false),
            ],
            "a fruitless probe restores the cached leader and is not fired again"
        );
    }

    #[tokio::test]
    async fn test_fallback_key_error_updates_leader_cache() {
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let store_id = fallback_get_context(request)
                .peer
                .as_ref()
                .expect("target peer")
                .store_id;
            if store_id == 41 {
                Err(Error::GrpcAPI(tonic::Status::unavailable(
                    "leader unavailable",
                )))
            } else {
                Ok(Box::new(kvrpcpb::GetResponse {
                    error: Some(Box::new(kvrpcpb::KeyError::default())),
                    ..Default::default()
                }) as Box<dyn Any>)
            }
        });
        let region = fallback_region(&[44]);
        let located_region = region.clone();
        let updated_leader_store_id = Arc::new(AtomicU64::new(0));
        let tracked_leader_store_id = updated_leader_store_id.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| Ok(located_region.clone()))
                .with_update_leader_hook(move |_, leader| {
                    tracked_leader_store_id.store(leader.store_id, Ordering::SeqCst);
                    Ok(())
                }),
        );

        let response = execute_fallback_get(pd_client, Backoff::no_backoff())
            .await
            .expect("key errors stay in the per-region result");

        assert!(matches!(
            response.as_slice(),
            [Err(Error::MultipleKeyErrors(_))]
        ));
        assert_eq!(updated_leader_store_id.load(Ordering::SeqCst), 44);
    }

    /// A cluster where store 41 (the cached leader) is down until `down` is cleared, store 44
    /// is a follower and store 45 the new leader, with a liveness probe that answers from
    /// `down` and counts its calls.
    struct DeadLeaderCluster {
        down: Arc<AtomicBool>,
        accesses: Arc<std::sync::Mutex<Vec<StoreId>>>,
        probes: Arc<AtomicUsize>,
        pd_client: Arc<MockPdClient>,
    }

    fn dead_leader_cluster(probe_delay: Duration) -> DeadLeaderCluster {
        use futures::FutureExt;

        use crate::store::Liveness;
        use crate::store::StoreLiveness;

        let down = Arc::new(AtomicBool::new(true));
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let probes = Arc::new(AtomicUsize::new(0));

        let dispatch_down = down.clone();
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let store_id = fallback_get_context(request)
                .peer
                .as_ref()
                .expect("target peer")
                .store_id;
            dispatch_accesses.lock().unwrap().push(store_id);
            match store_id {
                41 if dispatch_down.load(Ordering::SeqCst) => Err(Error::GrpcAPI(
                    tonic::Status::unavailable("connection refused"),
                )),
                44 => Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        not_leader: Some(crate::proto::errorpb::NotLeader {
                            region_id: 1,
                            leader: None,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>),
                _ => Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>),
            }
        });

        let probe_down = down.clone();
        let probe_count = probes.clone();
        let store_liveness = StoreLiveness::new(Arc::new(move |store_id| {
            probe_count.fetch_add(1, Ordering::SeqCst);
            let down = probe_down.clone();
            async move {
                tokio::time::sleep(probe_delay).await;
                Some(if store_id == 41 && down.load(Ordering::SeqCst) {
                    Liveness::Unreachable
                } else {
                    Liveness::Reachable
                })
            }
            .boxed()
        }));

        // PD keeps reporting the dead store as the leader.
        let region = fallback_region(&[44, 45]);
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| Ok(region.clone()))
                .with_update_leader_hook(|_, _| Ok(()))
                .with_store_liveness(store_liveness),
        );
        DeadLeaderCluster {
            down,
            accesses,
            probes,
            pd_client,
        }
    }

    impl DeadLeaderCluster {
        fn take_accesses(&self) -> Vec<StoreId> {
            std::mem::take(&mut *self.accesses.lock().unwrap())
        }
    }

    /// client-go store liveness: a dead leader store is tried once, found unreachable, and
    /// skipped by later requests (`isLeaderCandidate`) instead of each request rediscovering
    /// it; the health-check loop marks it reachable again and requests go back to it.
    #[tokio::test(start_paused = true)]
    async fn test_dead_leader_is_tried_once_then_skipped_until_reachable() {
        let cluster = dead_leader_cluster(Duration::ZERO);
        let liveness = crate::pd::PdClient::store_liveness(&*cluster.pd_client).unwrap();

        let response = execute_fallback_get(cluster.pd_client.clone(), Backoff::no_backoff()).await;
        assert!(response.is_ok());
        assert_eq!(cluster.take_accesses(), [41, 44, 45]);
        assert_eq!(cluster.probes.load(Ordering::SeqCst), 1);
        assert_eq!(liveness.get(41), crate::store::Liveness::Unreachable);

        // While store 41 is unreachable it is not a leader candidate.
        for _ in 0..3 {
            let response =
                execute_fallback_get(cluster.pd_client.clone(), Backoff::no_backoff()).await;
            assert!(response.is_ok());
            assert_eq!(cluster.take_accesses(), [44, 45]);
        }
        assert_eq!(
            cluster.probes.load(Ordering::SeqCst),
            1,
            "no probe per request"
        );

        // The loop probes once a second while it stays down.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(cluster.probes.load(Ordering::SeqCst), 2);
        assert_eq!(liveness.get(41), crate::store::Liveness::Unreachable);

        // It comes back: the next tick flips it to reachable and requests return to it.
        cluster.down.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(cluster.probes.load(Ordering::SeqCst), 3);
        assert_eq!(liveness.get(41), crate::store::Liveness::Reachable);
        let response = execute_fallback_get(cluster.pd_client.clone(), Backoff::no_backoff()).await;
        assert!(response.is_ok());
        assert_eq!(cluster.take_accesses(), [41]);

        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(
            cluster.probes.load(Ordering::SeqCst),
            3,
            "the loop has stopped"
        );
    }

    /// Requests failing on the dead store at the same time share one liveness probe.
    #[tokio::test(start_paused = true)]
    async fn test_concurrent_failures_share_one_liveness_probe() {
        let cluster = dead_leader_cluster(Duration::from_millis(200));
        let requests = (0..8)
            .map(|_| execute_fallback_get(cluster.pd_client.clone(), Backoff::no_backoff()))
            .collect::<Vec<_>>();
        for response in futures::future::join_all(requests).await {
            assert!(response.is_ok());
        }
        assert_eq!(cluster.probes.load(Ordering::SeqCst), 1);
        let accesses = cluster.take_accesses();
        assert_eq!(accesses.iter().filter(|s| **s == 41).count(), 8);

        let response = execute_fallback_get(cluster.pd_client.clone(), Backoff::no_backoff()).await;
        assert!(response.is_ok());
        assert_eq!(cluster.take_accesses(), [44, 45]);
        assert_eq!(cluster.probes.load(Ordering::SeqCst), 1);
    }

    /// A store that fails a request but answers its health check stays a candidate: the
    /// order of the peers is what it was without liveness.
    #[tokio::test(start_paused = true)]
    async fn test_reachable_store_after_a_failure_is_still_tried_first() {
        use futures::FutureExt;

        let flaky = Arc::new(AtomicBool::new(true));
        let client_flaky = flaky.clone();
        let accesses = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dispatch_accesses = accesses.clone();
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let store_id = fallback_get_context(request)
                .peer
                .as_ref()
                .expect("target peer")
                .store_id;
            dispatch_accesses.lock().unwrap().push(store_id);
            if store_id == 41 && client_flaky.swap(false, Ordering::SeqCst) {
                return Err(Error::GrpcAPI(tonic::Status::unavailable("reset")));
            }
            Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>)
        });
        let region = fallback_region(&[44, 45]);
        let probes = Arc::new(AtomicUsize::new(0));
        let probe_count = probes.clone();
        let pd_client = Arc::new(
            MockPdClient::new(client)
                .with_region_for_key_hook(move |_| Ok(region.clone()))
                .with_update_leader_hook(|_, _| Ok(()))
                .with_store_liveness(crate::store::StoreLiveness::new(Arc::new(move |_| {
                    probe_count.fetch_add(1, Ordering::SeqCst);
                    futures::future::ready(Some(crate::store::Liveness::Reachable)).boxed()
                }))),
        );

        let response = execute_fallback_get(pd_client.clone(), Backoff::no_backoff()).await;
        assert!(response.is_ok());
        assert_eq!(std::mem::take(&mut *accesses.lock().unwrap()), [41, 44]);
        assert_eq!(probes.load(Ordering::SeqCst), 1);
        let response = execute_fallback_get(pd_client, Backoff::no_backoff()).await;
        assert!(response.is_ok());
        assert_eq!(std::mem::take(&mut *accesses.lock().unwrap()), [41]);
    }
}
