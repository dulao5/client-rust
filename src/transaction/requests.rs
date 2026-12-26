// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::cmp;
use std::iter;
use std::sync::Arc;

use either::Either;
use futures::stream::BoxStream;
use futures::stream::{self};
use futures::StreamExt;

use super::transaction::TXN_COMMIT_BATCH_SIZE;
use crate::collect_single;
use crate::common::Error::PessimisticLockError;
use crate::pd::PdClient;
use crate::proto::kvrpcpb::Action;
use crate::proto::kvrpcpb::LockInfo;
use crate::proto::kvrpcpb::TxnHeartBeatResponse;
use crate::proto::kvrpcpb::TxnInfo;
use crate::proto::kvrpcpb::{self};
use crate::proto::pdpb::Timestamp;
use crate::region::RegionWithLeader;
use crate::request::Collect;
use crate::request::CollectSingle;
use crate::request::CollectWithShard;
use crate::request::DefaultProcessor;
use crate::request::HasNextBatch;
use crate::request::KvRequest;
use crate::request::Merge;
use crate::request::NextBatch;
use crate::request::Process;
use crate::request::RangeRequest;
use crate::request::ResponseWithShard;
use crate::request::Shardable;
use crate::request::SingleKey;
use crate::request::{Batchable, StoreRequest};
use crate::reversible_range_request;
use crate::shardable_key;
use crate::shardable_keys;
use crate::shardable_range;
use crate::store::RegionStore;
use crate::store::Request;
use crate::store::Store;
use crate::store::{region_stream_for_keys, region_stream_for_range};
use crate::timestamp::TimestampExt;
use crate::transaction::requests::kvrpcpb::prewrite_request::PessimisticAction;
use crate::transaction::HasLocks;
use crate::transaction::PartialBatchGet;
use crate::util::iter::FlatMapOkIterExt;
use crate::Error;
use crate::KvPair;
use crate::Result;
use crate::Value;

// implement HasLocks for a response type that has a `pairs` field,
// where locks can be extracted from both the `error` and `pairs` fields
macro_rules! pair_locks {
    ($response_type:ty) => {
        // go: client-go txnsnapshot.collectBatchGetResponseData L2
        impl HasLocks for $response_type {
            fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
                // When a response-level error is present, inspect only `self.error` and skip
                // `self.pairs` (`client-go` `snapshot.go:416-423`): a non-lock top-level KeyError
                // must surface immediately instead of being overwritten by a lock-resolution retry.
                if let Some(error) = self.error.as_mut() {
                    return error.locked.take().into_iter().collect();
                }
                if self
                    .pairs
                    .iter()
                    .any(|pair| pair.error.as_ref().is_some_and(|e| e.locked.is_none()))
                {
                    return Vec::new();
                }
                self.pairs
                    .iter_mut()
                    .filter_map(|pair| pair.error.as_mut().and_then(|error| error.locked.take()))
                    .collect()
            }
        }
    };
}

// implement HasLocks for a response type that does not have a `pairs` field,
// where locks are only extracted from the `error` field
macro_rules! error_locks {
    ($response_type:ty) => {
        impl HasLocks for $response_type {
            fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
                self.error
                    .as_mut()
                    .and_then(|error| error.locked.take())
                    .into_iter()
                    .collect()
            }
        }
    };
}

// go: client-go tikvrpc.NewRequest L3
pub fn new_get_request(key: Vec<u8>, timestamp: u64) -> kvrpcpb::GetRequest {
    let mut req = kvrpcpb::GetRequest::default();
    req.key = key;
    req.version = timestamp;
    req
}

impl KvRequest for kvrpcpb::GetRequest {
    type Response = kvrpcpb::GetResponse;
}

shardable_key!(kvrpcpb::GetRequest);
collect_single!(kvrpcpb::GetResponse);
impl SingleKey for kvrpcpb::GetRequest {
    fn key(&self) -> &Vec<u8> {
        &self.key
    }
}

impl Process<kvrpcpb::GetResponse> for DefaultProcessor {
    type Out = Option<Value>;

    fn process(&self, input: Result<kvrpcpb::GetResponse>) -> Result<Self::Out> {
        let input = input?;
        Ok(if input.not_found {
            None
        } else {
            Some(input.value)
        })
    }
}

pub fn new_batch_get_request(keys: Vec<Vec<u8>>, timestamp: u64) -> kvrpcpb::BatchGetRequest {
    let mut req = kvrpcpb::BatchGetRequest::default();
    req.keys = keys;
    req.version = timestamp;
    req
}

impl KvRequest for kvrpcpb::BatchGetRequest {
    type Response = kvrpcpb::BatchGetResponse;
}

// go: client-go txnsnapshot.appendBatchKeysBySize L2
/// Maximum number of keys sent in a single per-region `BatchGet` RPC (`client-go` `batchGetSize`,
/// `txnkv/txnsnapshot/snapshot.go:74, 370-383`).
pub(crate) const BATCH_GET_SIZE: usize = 5120;

impl Shardable for kvrpcpb::BatchGetRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        let mut keys = self.keys.clone();
        keys.sort();
        region_stream_for_keys(keys.into_iter(), pd_client.clone())
            .flat_map(|result| match result {
                Ok((keys, region)) => {
                    let chunks: Vec<Vec<Vec<u8>>> = keys
                        .chunks(BATCH_GET_SIZE)
                        .map(|chunk| chunk.to_vec())
                        .collect();
                    stream::iter(chunks)
                        .map(move |batch| Ok((batch, region.clone())))
                        .boxed()
                }
                Err(e) => stream::once(async { Err(e) }).boxed(),
            })
            .boxed()
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    /// Without a copy of all the keys, which the shard replaces: a read of many keys in many
    /// regions would copy every key once per region. Every field is named, so that a new one is
    /// not forgotten here.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self {
        let kvrpcpb::BatchGetRequest {
            context,
            keys: _,
            version,
            need_commit_ts,
        } = self;
        kvrpcpb::BatchGetRequest {
            context: context.clone(),
            keys: shard,
            version: *version,
            need_commit_ts: *need_commit_ts,
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl Merge<kvrpcpb::BatchGetResponse> for Collect {
    type Out = Vec<KvPair>;

    fn merge(&self, input: Vec<Result<kvrpcpb::BatchGetResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|resp| resp.pairs.into_iter().map(Into::into))
            .collect()
    }
}

pub fn new_scan_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    timestamp: u64,
    limit: u32,
    key_only: bool,
    reverse: bool,
) -> kvrpcpb::ScanRequest {
    let mut req = kvrpcpb::ScanRequest::default();
    if !reverse {
        req.start_key = start_key;
        req.end_key = end_key;
    } else {
        req.start_key = end_key;
        req.end_key = start_key;
    }
    req.limit = limit;
    req.key_only = key_only;
    req.version = timestamp;
    req.reverse = reverse;
    req
}

impl KvRequest for kvrpcpb::ScanRequest {
    type Response = kvrpcpb::ScanResponse;
}

reversible_range_request!(kvrpcpb::ScanRequest);
shardable_range!(kvrpcpb::ScanRequest);

impl Merge<kvrpcpb::ScanResponse> for Collect {
    type Out = Vec<KvPair>;

    fn merge(&self, input: Vec<Result<kvrpcpb::ScanResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|resp| resp.pairs.into_iter().map(Into::into))
            .collect()
    }
}

pub fn new_resolve_lock_request(
    start_version: u64,
    commit_version: u64,
    is_txn_file: bool,
) -> kvrpcpb::ResolveLockRequest {
    let mut req = kvrpcpb::ResolveLockRequest::default();
    req.start_version = start_version;
    req.commit_version = commit_version;
    req.is_txn_file = is_txn_file;
    req
}

pub fn new_batch_resolve_lock_request(txn_infos: Vec<TxnInfo>) -> kvrpcpb::ResolveLockRequest {
    let mut req = kvrpcpb::ResolveLockRequest::default();
    req.txn_infos = txn_infos;
    req
}

// Note: ResolveLockRequest is a special one: it can be sent to a specified
// region without keys. So it's not Shardable. And we don't automatically retry
// on its region errors (in the Plan level). The region error must be manually
// handled (in the upper level).
impl KvRequest for kvrpcpb::ResolveLockRequest {
    type Response = kvrpcpb::ResolveLockResponse;
}

pub fn new_prewrite_request(
    mutations: Vec<kvrpcpb::Mutation>,
    primary_lock: Vec<u8>,
    start_version: u64,
    lock_ttl: u64,
) -> kvrpcpb::PrewriteRequest {
    let mut req = kvrpcpb::PrewriteRequest::default();
    req.mutations = mutations;
    req.primary_lock = primary_lock;
    req.start_version = start_version;
    req.lock_ttl = lock_ttl;
    // FIXME: Lite resolve lock is currently disabled
    req.txn_size = u64::MAX;

    req
}

pub fn new_pessimistic_prewrite_request(
    mutations: Vec<kvrpcpb::Mutation>,
    primary_lock: Vec<u8>,
    start_version: u64,
    lock_ttl: u64,
    for_update_ts: u64,
) -> kvrpcpb::PrewriteRequest {
    let len = mutations.len();
    let mut req = new_prewrite_request(mutations, primary_lock, start_version, lock_ttl);
    req.for_update_ts = for_update_ts;
    req.pessimistic_actions =
        iter::repeat_n(PessimisticAction::DoPessimisticCheck.into(), len).collect();
    req
}

impl KvRequest for kvrpcpb::PrewriteRequest {
    type Response = kvrpcpb::PrewriteResponse;
}

impl Shardable for kvrpcpb::PrewriteRequest {
    type Shard = Vec<kvrpcpb::Mutation>;

    // go: client-go transaction.twoPhaseCommitter.groupMutations L3
    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        let mut mutations = self.mutations.clone();
        mutations.sort_by(|a, b| a.key.cmp(&b.key));

        region_stream_for_keys(mutations.into_iter(), pd_client.clone())
            .flat_map(|result| match result {
                Ok((mutations, region)) => stream::iter(kvrpcpb::PrewriteRequest::batches(
                    mutations,
                    TXN_COMMIT_BATCH_SIZE,
                ))
                .map(move |batch| Ok((batch, region.clone())))
                .boxed(),
                Err(e) => stream::once(async { Err(e) }).boxed(),
            })
            .boxed()
    }

    // go: client-go transaction.twoPhaseCommitter.buildPrewriteRequest L2
    fn apply_shard(&mut self, shard: Self::Shard) {
        let has_primary = shard.iter().any(|m| m.key == self.primary_lock);

        // Only enable 1PC when the entire transaction fits in this single shard (checked BEFORE
        // replacing `self.mutations` with `shard`, since `self.mutations.len()` is the total count).
        // go: client-go transaction.twoPhaseCommitter.checkOnePCFallBack L3
        if self.try_one_pc && (!has_primary || shard.len() != self.mutations.len()) {
            self.try_one_pc = false;
        }

        // Only need to set secondary keys on the shard that contains the primary key when using
        // async commit (`prewrite.go:189-194`).
        if !self.use_async_commit || !has_primary {
            self.secondaries = vec![];
        }

        self.mutations = shard;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl Batchable for kvrpcpb::PrewriteRequest {
    type Item = kvrpcpb::Mutation;

    // go: client-go transaction.twoPhaseCommitter.keyValueSize L1
    fn item_size(item: &Self::Item) -> u64 {
        let mut size = item.key.len() as u64;
        size += item.value.len() as u64;
        size
    }
}

pub fn new_commit_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
    commit_version: u64,
) -> kvrpcpb::CommitRequest {
    let mut req = kvrpcpb::CommitRequest::default();
    req.keys = keys;
    req.start_version = start_version;
    req.commit_version = commit_version;

    req
}

impl KvRequest for kvrpcpb::CommitRequest {
    type Response = kvrpcpb::CommitResponse;
}

impl Shardable for kvrpcpb::CommitRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        let mut keys = self.keys.clone();
        keys.sort();

        region_stream_for_keys(keys.into_iter(), pd_client.clone())
            .flat_map(|result| match result {
                Ok((keys, region)) => {
                    stream::iter(kvrpcpb::CommitRequest::batches(keys, TXN_COMMIT_BATCH_SIZE))
                        .map(move |batch| Ok((batch, region.clone())))
                        .boxed()
                }
                Err(e) => stream::once(async { Err(e) }).boxed(),
            })
            .boxed()
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl Batchable for kvrpcpb::CommitRequest {
    type Item = Vec<u8>;

    // go: client-go transaction.twoPhaseCommitter.keySize L2
    fn item_size(item: &Self::Item) -> u64 {
        item.len() as u64
    }
}

pub fn new_batch_rollback_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
) -> kvrpcpb::BatchRollbackRequest {
    let mut req = kvrpcpb::BatchRollbackRequest::default();
    req.keys = keys;
    req.start_version = start_version;

    req
}

impl KvRequest for kvrpcpb::BatchRollbackRequest {
    type Response = kvrpcpb::BatchRollbackResponse;
}

impl Shardable for kvrpcpb::BatchRollbackRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        let mut keys = self.keys.clone();
        keys.sort();

        region_stream_for_keys(keys.into_iter(), pd_client.clone())
            .flat_map(|result| match result {
                Ok((keys, region)) => stream::iter(kvrpcpb::BatchRollbackRequest::batches(
                    keys,
                    TXN_COMMIT_BATCH_SIZE,
                ))
                .map(move |batch| Ok((batch, region.clone())))
                .boxed(),
                Err(e) => stream::once(async { Err(e) }).boxed(),
            })
            .boxed()
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl Batchable for kvrpcpb::BatchRollbackRequest {
    type Item = Vec<u8>;

    fn item_size(item: &Self::Item) -> u64 {
        item.len() as u64
    }
}

pub fn new_pessimistic_rollback_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
    for_update_ts: u64,
) -> kvrpcpb::PessimisticRollbackRequest {
    let mut req = kvrpcpb::PessimisticRollbackRequest::default();
    req.keys = keys;
    req.start_version = start_version;
    req.for_update_ts = for_update_ts;

    req
}

impl KvRequest for kvrpcpb::PessimisticRollbackRequest {
    type Response = kvrpcpb::PessimisticRollbackResponse;
}

impl Shardable for kvrpcpb::PessimisticRollbackRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        let mut keys = self.keys.clone();
        keys.sort();

        region_stream_for_keys(keys.into_iter(), pd_client.clone())
            .flat_map(|result| match result {
                Ok((keys, region)) => stream::iter(kvrpcpb::PessimisticRollbackRequest::batches(
                    keys,
                    TXN_COMMIT_BATCH_SIZE,
                ))
                .map(move |batch| Ok((batch, region.clone())))
                .boxed(),
                Err(e) => stream::once(async { Err(e) }).boxed(),
            })
            .boxed()
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl Batchable for kvrpcpb::PessimisticRollbackRequest {
    type Item = Vec<u8>;

    fn item_size(item: &Self::Item) -> u64 {
        item.len() as u64
    }
}

pub fn new_pessimistic_lock_request(
    mutations: Vec<kvrpcpb::Mutation>,
    primary_lock: Vec<u8>,
    start_version: u64,
    lock_ttl: u64,
    for_update_ts: u64,
    need_value: bool,
) -> kvrpcpb::PessimisticLockRequest {
    let mut req = kvrpcpb::PessimisticLockRequest::default();
    req.mutations = mutations;
    req.primary_lock = primary_lock;
    req.start_version = start_version;
    req.lock_ttl = lock_ttl;
    req.for_update_ts = for_update_ts;
    // FIXME: make them configurable
    req.is_first_lock = false;
    req.wait_timeout = 0;
    req.return_values = need_value;
    // FIXME: support large transaction
    req.min_commit_ts = 0;

    req
}

impl KvRequest for kvrpcpb::PessimisticLockRequest {
    type Response = kvrpcpb::PessimisticLockResponse;
}

impl Shardable for kvrpcpb::PessimisticLockRequest {
    type Shard = Vec<kvrpcpb::Mutation>;

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        let mut mutations = self.mutations.clone();
        mutations.sort_by(|a, b| a.key.cmp(&b.key));
        region_stream_for_keys(mutations.into_iter(), pd_client.clone())
            .flat_map(|result| match result {
                Ok((mutations, region)) => stream::iter(kvrpcpb::PessimisticLockRequest::batches(
                    mutations,
                    TXN_COMMIT_BATCH_SIZE,
                ))
                .map(move |batch| Ok((batch, region.clone())))
                .boxed(),
                Err(e) => stream::once(async { Err(e) }).boxed(),
            })
            .boxed()
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.mutations = shard;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl Batchable for kvrpcpb::PessimisticLockRequest {
    type Item = kvrpcpb::Mutation;

    fn item_size(item: &Self::Item) -> u64 {
        (item.key.len() + item.value.len()) as u64
    }
}

// PessimisticLockResponse returns values that preserves the order with keys in request, thus the
// kvpair result should be produced by zipping the keys in request and the values in respponse.
impl Merge<ResponseWithShard<kvrpcpb::PessimisticLockResponse, Vec<kvrpcpb::Mutation>>>
    for CollectWithShard
{
    type Out = Vec<KvPair>;

    // go: client-go transaction.actionPessimisticLock.handlePessimisticLockResponseNormalMode L3
    fn merge(
        &self,
        input: Vec<
            Result<ResponseWithShard<kvrpcpb::PessimisticLockResponse, Vec<kvrpcpb::Mutation>>>,
        >,
    ) -> Result<Self::Out> {
        if input.iter().any(Result::is_err) {
            let (success, mut errors): (Vec<_>, Vec<_>) =
                input.into_iter().partition(Result::is_ok);
            let first_err = errors.pop().unwrap();
            let success_keys = success
                .into_iter()
                .map(Result::unwrap)
                .flat_map(|ResponseWithShard(_resp, mutations)| {
                    mutations.into_iter().map(|m| m.key)
                })
                .collect();
            Err(PessimisticLockError {
                inner: Box::new(first_err.unwrap_err()),
                success_keys,
            })
        } else {
            Ok(input
                .into_iter()
                .map(Result::unwrap)
                .flat_map(|ResponseWithShard(resp, mutations)| {
                    let values: Vec<Vec<u8>> = resp.values;
                    let values_len = values.len();
                    let not_founds = resp.not_founds;
                    let kvpairs = mutations
                        .into_iter()
                        .map(|m| m.key)
                        .zip(values)
                        .map(KvPair::from);
                    assert_eq!(kvpairs.len(), values_len);
                    if not_founds.is_empty() {
                        // Legacy TiKV does not distinguish not existing key and existing key
                        // that with empty value. We assume that key does not exist if value
                        // is empty.
                        Either::Left(kvpairs.filter(|kvpair| !kvpair.value().is_empty()))
                    } else {
                        assert_eq!(kvpairs.len(), not_founds.len());
                        Either::Right(kvpairs.zip(not_founds).filter_map(|(kvpair, not_found)| {
                            if not_found {
                                None
                            } else {
                                Some(kvpair)
                            }
                        }))
                    }
                })
                .collect())
        }
    }
}

pub fn new_scan_lock_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    safepoint: u64,
    limit: u32,
) -> kvrpcpb::ScanLockRequest {
    let mut req = kvrpcpb::ScanLockRequest::default();
    req.start_key = start_key;
    req.end_key = end_key;
    req.max_version = safepoint;
    req.limit = limit;
    req
}

impl KvRequest for kvrpcpb::ScanLockRequest {
    type Response = kvrpcpb::ScanLockResponse;
}

impl Shardable for kvrpcpb::ScanLockRequest {
    type Shard = (Vec<u8>, Vec<u8>);

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        region_stream_for_range(
            (self.start_key.clone(), self.end_key.clone()),
            pd_client.clone(),
        )
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.start_key = shard.0;
        self.end_key = shard.1;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl HasNextBatch for kvrpcpb::ScanLockResponse {
    fn has_next_batch(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        self.locks.last().map(|lock| {
            // TODO: if last key is larger or equal than ScanLockRequest.end_key, return None.
            let mut start_key: Vec<u8> = lock.key.clone();
            start_key.push(0);
            (start_key, vec![])
        })
    }
}

impl NextBatch for kvrpcpb::ScanLockRequest {
    fn next_batch(&mut self, range: (Vec<u8>, Vec<u8>)) {
        self.start_key = range.0;
    }
}

impl Merge<kvrpcpb::ScanLockResponse> for Collect {
    type Out = Vec<kvrpcpb::LockInfo>;

    fn merge(&self, input: Vec<Result<kvrpcpb::ScanLockResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|mut resp| resp.take_locks().into_iter())
            .collect()
    }
}

pub fn new_heart_beat_request(
    start_ts: u64,
    primary_lock: Vec<u8>,
    ttl: u64,
) -> kvrpcpb::TxnHeartBeatRequest {
    let mut req = kvrpcpb::TxnHeartBeatRequest::default();
    req.start_version = start_ts;
    req.primary_lock = primary_lock;
    req.advise_lock_ttl = ttl;
    req
}

impl KvRequest for kvrpcpb::TxnHeartBeatRequest {
    type Response = kvrpcpb::TxnHeartBeatResponse;
}

impl Shardable for kvrpcpb::TxnHeartBeatRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        region_stream_for_keys(std::iter::once(self.key().clone()), pd_client.clone())
    }

    fn apply_shard(&mut self, mut shard: Self::Shard) {
        assert!(shard.len() == 1);
        self.primary_lock = shard.pop().unwrap();
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

collect_single!(TxnHeartBeatResponse);

impl SingleKey for kvrpcpb::TxnHeartBeatRequest {
    fn key(&self) -> &Vec<u8> {
        &self.primary_lock
    }
}

impl Process<kvrpcpb::TxnHeartBeatResponse> for DefaultProcessor {
    type Out = u64;

    fn process(&self, input: Result<kvrpcpb::TxnHeartBeatResponse>) -> Result<Self::Out> {
        Ok(input?.lock_ttl)
    }
}

#[allow(clippy::too_many_arguments)]
pub fn new_check_txn_status_request(
    primary_key: Vec<u8>,
    lock_ts: u64,
    caller_start_ts: u64,
    current_ts: u64,
    rollback_if_not_exist: bool,
    force_sync_commit: bool,
    resolving_pessimistic_lock: bool,
    is_txn_file: bool,
) -> kvrpcpb::CheckTxnStatusRequest {
    let mut req = kvrpcpb::CheckTxnStatusRequest::default();
    req.primary_key = primary_key;
    req.lock_ts = lock_ts;
    req.caller_start_ts = caller_start_ts;
    req.current_ts = current_ts;
    req.rollback_if_not_exist = rollback_if_not_exist;
    req.force_sync_commit = force_sync_commit;
    req.resolving_pessimistic_lock = resolving_pessimistic_lock;
    req.verify_is_primary = true;
    req.is_txn_file = is_txn_file;
    req
}

impl KvRequest for kvrpcpb::CheckTxnStatusRequest {
    type Response = kvrpcpb::CheckTxnStatusResponse;
}

impl Shardable for kvrpcpb::CheckTxnStatusRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards(
        &self,
        pd_client: &Arc<impl PdClient>,
    ) -> BoxStream<'static, Result<(Self::Shard, RegionWithLeader)>> {
        region_stream_for_keys(std::iter::once(self.key().clone()), pd_client.clone())
    }

    fn apply_shard(&mut self, mut shard: Self::Shard) {
        assert!(shard.len() == 1);
        self.primary_key = shard.pop().unwrap();
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_leader(&store.region_with_leader)
    }
}

impl SingleKey for kvrpcpb::CheckTxnStatusRequest {
    fn key(&self) -> &Vec<u8> {
        &self.primary_key
    }
}

collect_single!(kvrpcpb::CheckTxnStatusResponse);

impl Process<kvrpcpb::CheckTxnStatusResponse> for DefaultProcessor {
    type Out = TransactionStatus;

    fn process(&self, input: Result<kvrpcpb::CheckTxnStatusResponse>) -> Result<Self::Out> {
        Ok(input?.into())
    }
}

#[derive(Debug, Clone)]
pub struct TransactionStatus {
    pub kind: TransactionStatusKind,
    // go: client-go txnlock.TxnStatus.Action L2
    pub action: kvrpcpb::Action,
    pub is_expired: bool, // Available only when kind is Locked.
    /// Raw protobuf `action` when TiKV returned a newer/unknown enum value not in `kvrpcpb::Action`.
    pub(crate) unknown_action: Option<i32>,
}

impl From<kvrpcpb::CheckTxnStatusResponse> for TransactionStatus {
    fn from(mut resp: kvrpcpb::CheckTxnStatusResponse) -> TransactionStatus {
        let (action, unknown_action) = match Action::try_from(resp.action) {
            Ok(action) => (action, None),
            Err(_) => {
                log::warn!(
                    action = resp.action;
                    "unknown CheckTxnStatus action; treating as undetermined"
                );
                (Action::NoAction, Some(resp.action))
            }
        };
        TransactionStatus {
            action,
            kind: (resp.commit_version, resp.lock_ttl, resp.lock_info.take()).into(),
            is_expired: false,
            unknown_action,
        }
    }
}

#[derive(Debug, Clone)]
pub enum TransactionStatusKind {
    // go: client-go txnlock.TxnStatus.CommitTS L2
    // go: client-go txnlock.TxnStatus.IsCommitted L2
    Committed(Timestamp),
    RolledBack,
    // go: client-go txnlock.TxnStatus.TTL L2
    Locked(u64, kvrpcpb::LockInfo), // None of ttl means expired.
}

impl TransactionStatus {
    /// A final status established outside `CheckTxnStatus`, e.g. by async-commit recovery: a
    /// positive commit version means committed, zero means rolled back.
    pub fn from_commit_version(commit_version: u64) -> Self {
        let kind = if commit_version == 0 {
            TransactionStatusKind::RolledBack
        } else {
            TransactionStatusKind::Committed(Timestamp::from_version(commit_version))
        };
        TransactionStatus {
            kind,
            action: kvrpcpb::Action::NoAction,
            is_expired: false,
            unknown_action: None,
        }
    }

    // go: client-go oracles.pdOracle.IsExpired L2
    pub fn check_ttl(&mut self, current: Timestamp) {
        if let TransactionStatusKind::Locked(ref ttl, ref lock_info) = self.kind {
            if current.physical - Timestamp::from_version(lock_info.lock_version).physical
                >= *ttl as i64
            {
                self.is_expired = true
            }
        }
    }

    // go: client-go txnlock.TxnStatus.IsStatusDetermined L1
    /// Whether the transaction's fate is settled: it is committed, or a rollback record exists
    /// on its primary key. This is client-go's `TxnStatus.IsStatusDetermined`.
    ///
    /// A `RolledBack` kind alone does not settle it. When `CheckTxnStatus` is sent for a
    /// pessimistic lock (`resolving_pessimistic_lock`), TiKV deliberately writes no rollback
    /// record and answers with no lock, no commit version and one of these actions:
    /// - `LockNotExistDoNothing`: the stated primary holds neither a lock nor a record;
    /// - `TtlExpirePessimisticRollback`: TiKV only unlocked the expired pessimistic primary.
    ///
    /// A pessimistic transaction may have moved its primary elsewhere (pingcap/tidb#42937) and
    /// still be alive, so such an answer only says that the encountered lock is stale.
    pub fn is_determined(&self) -> bool {
        match self.kind {
            TransactionStatusKind::Committed(..) => true,
            // go: client-go txnlock.TxnStatus.IsRolledBack L1
            TransactionStatusKind::RolledBack => {
                self.unknown_action.is_none()
                    && matches!(
                        self.action,
                        kvrpcpb::Action::NoAction
                            | kvrpcpb::Action::LockNotExistRollback
                            | kvrpcpb::Action::TtlExpireRollback
                    )
            }
            TransactionStatusKind::Locked(..) => false,
        }
    }

    // Only determined states are cacheable. A Locked result is not final even when its TTL
    // expired: async-commit recovery still has to inspect every secondary, and force-sync
    // fallback must be able to issue a fresh CheckTxnStatus request. An undetermined rollback
    // is not final either: another lock of the same transaction, e.g. a prewrite lock naming
    // the real primary, must be checked afresh rather than rolled back on the strength of a
    // stale pessimistic lock.
    // go: client-go txnlock.TxnStatus.StatusCacheable L1
    pub fn is_cacheable(&self) -> bool {
        self.is_determined()
    }

    // go: client-go txnlock.TxnStatus.HasSameDeterminedStatus L1
    /// client-go `TxnStatus.HasSameDeterminedStatus` (txnlock/lock_resolver.go:178): both
    /// committed at the same timestamp, or both rolled back.
    pub fn has_same_determined_status(&self, other: &TransactionStatus) -> bool {
        match (&self.kind, &other.kind) {
            (TransactionStatusKind::Committed(a), TransactionStatusKind::Committed(b)) => {
                a.version() == b.version()
            }
            (TransactionStatusKind::RolledBack, TransactionStatusKind::RolledBack) => {
                self.is_determined() && other.is_determined()
            }
            _ => false,
        }
    }
}

/// The status told by the `commit_version`, `lock_ttl` and `lock_info` fields of a
/// `CheckTxnStatusResponse`. `RolledBack` only means "no lock and no commit version": whether
/// the transaction is really rolled back also depends on the response's `action`, see
/// [`TransactionStatus::is_determined`].
///
/// Mirrors `client-go` `LockResolver.getTxnStatus` (`txnkv/txnlock/lock_resolver.go:881-894`):
/// non-zero `lock_ttl` always indicates a live lock (even when `lock_info` is absent), otherwise
/// non-zero `commit_version` indicates committed and zero indicates rolled back.
// go: client-go txnlock.LockResolver.getTxnStatus L2
impl From<(u64, u64, Option<kvrpcpb::LockInfo>)> for TransactionStatusKind {
    fn from((ts, ttl, info): (u64, u64, Option<kvrpcpb::LockInfo>)) -> TransactionStatusKind {
        if ttl != 0 {
            TransactionStatusKind::Locked(ttl, info.unwrap_or_default())
        } else if ts != 0 {
            TransactionStatusKind::Committed(Timestamp::from_version(ts))
        } else {
            TransactionStatusKind::RolledBack
        }
    }
}

pub fn new_check_secondary_locks_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
) -> kvrpcpb::CheckSecondaryLocksRequest {
    let mut req = kvrpcpb::CheckSecondaryLocksRequest::default();
    req.keys = keys;
    req.start_version = start_version;
    req
}

impl KvRequest for kvrpcpb::CheckSecondaryLocksRequest {
    type Response = kvrpcpb::CheckSecondaryLocksResponse;
}

shardable_keys!(kvrpcpb::CheckSecondaryLocksRequest);

/// Collects the per-region responses of a sharded `CheckSecondaryLocks` request for the
/// transaction `start_version` — client-go's `asyncResolveData` fed by `addKeys`.
#[derive(Clone, Debug)]
pub struct CollectSecondaryLocks {
    pub start_version: u64,
}

/// Merge the per-region responses of a sharded `CheckSecondaryLocks` request. Each shard
/// (`Vec<Vec<u8>>`) is the list of secondary keys sent to one region; pairing every response
/// with its own key list is what makes missing-lock detection possible — TiKV only returns
/// the locks it found, never the keys that no longer hold one.
impl Merge<ResponseWithShard<kvrpcpb::CheckSecondaryLocksResponse, Vec<Vec<u8>>>>
    for CollectSecondaryLocks
{
    type Out = SecondaryLocksStatus;

    // go: client-go txnlock.asyncResolveData.addKeys L2
    fn merge(
        &self,
        input: Vec<Result<ResponseWithShard<kvrpcpb::CheckSecondaryLocksResponse, Vec<Vec<u8>>>>>,
    ) -> Result<Self::Out> {
        let mut out = SecondaryLocksStatus {
            commit_ts: None,
            min_commit_ts: 0,
            fallback_2pc: false,
        };

        for resp in input {
            let ResponseWithShard(resp, requested_keys) = resp?;
            if resp.locks.len() > requested_keys.len() {
                return Err(Error::ProtocolViolation {
                    message: format!(
                        "CheckSecondaryLocks returned {} locks for {} requested keys",
                        resp.locks.len(),
                        requested_keys.len()
                    ),
                });
            }
            for lock in &resp.locks {
                if lock.lock_version != self.start_version {
                    return Err(Error::ProtocolViolation {
                        message: format!(
                            "CheckSecondaryLocks returned a lock of transaction {} while checking transaction {}",
                            lock.lock_version, self.start_version
                        ),
                    });
                }
                if !lock.use_async_commit {
                    out.fallback_2pc = true;
                }
                out.min_commit_ts = cmp::max(out.min_commit_ts, lock.min_commit_ts);
            }

            // TiKV checks the requested keys one by one and stops at the first key that no
            // longer holds a lock of this transaction, making the transaction's fate durable
            // on the way: unless that key is already committed, a protected rollback is
            // written for it. The decision is reported through `commit_ts` — the commit TS,
            // or zero for a rollback — and the returned locks then no longer cover every
            // requested key. A short lock list therefore means the transaction is decided.
            if resp.locks.len() < requested_keys.len() {
                if out.commit_ts.is_some_and(|ts| ts != resp.commit_ts) {
                    return Err(Error::ProtocolViolation {
                        message: format!(
                            "CheckSecondaryLocks reported conflicting commit TS ({:?} and {}) for one transaction",
                            out.commit_ts,
                            resp.commit_ts
                        ),
                    });
                }
                out.commit_ts = Some(resp.commit_ts);
            }
        }

        Ok(out)
    }
}

/// The aggregated outcome of `CheckSecondaryLocks` over the secondary keys of an
/// async-commit transaction.
pub struct SecondaryLocksStatus {
    /// A missing lock's durable decision: `Some(0)` for rollback, `Some(ts)` for commit.
    /// `None` means every requested lock is still present.
    pub commit_ts: Option<u64>,
    /// The maximum `min_commit_ts` across the locks that are still alive.
    pub min_commit_ts: u64,
    // go: client-go txnlock.nonAsyncCommitLock.Error L3
    /// True when a surviving lock fell back from async commit to 2PC: the transaction's
    /// fate then belongs to its primary lock, not to the secondaries.
    pub fallback_2pc: bool,
}

impl SecondaryLocksStatus {
    /// The version this transaction must be resolved with: a positive commit version to
    /// commit, or zero to roll back — the same encoding `TxnInfo.status` uses on the wire.
    ///
    /// While every lock is still alive the transaction is committable, and the commit
    /// version is the maximum `min_commit_ts` across the primary and all secondary locks —
    /// exactly the value the transaction's own committer would compute. Once a lock is
    /// missing, TiKV has already made the decision durable and `commit_ts` carries it.
    ///
    /// Returns an error when TiKV reports a commit TS below a surviving lock's
    /// `min_commit_ts`: every lock promised its readers no commit below that point.
    pub fn resolved_commit_version(&self, primary_min_commit_ts: u64) -> Result<u64> {
        let min_commit_ts = cmp::max(primary_min_commit_ts, self.min_commit_ts);
        let commit_version = self.commit_ts.unwrap_or(min_commit_ts);
        if commit_version != 0 && commit_version < min_commit_ts {
            return Err(Error::ProtocolViolation {
                message: format!(
                    "CheckSecondaryLocks reported commit TS {} below a surviving lock's min_commit_ts {}",
                    commit_version, min_commit_ts
                ),
            });
        }
        Ok(commit_version)
    }
}

// go: client-go txnsnapshot.collectBatchGetResponseData L2
impl HasLocks for kvrpcpb::BatchGetResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        if let Some(error) = self.error.as_mut() {
            return error.locked.take().into_iter().collect();
        }
        if self
            .pairs
            .iter()
            .any(|pair| pair.error.as_ref().is_some_and(|e| e.locked.is_none()))
        {
            return Vec::new();
        }
        self.pairs
            .iter_mut()
            .filter_map(|pair| pair.error.as_mut().and_then(|error| error.locked.take()))
            .collect()
    }

    fn take_locks_with_batch_get_partial(
        &mut self,
    ) -> (Vec<kvrpcpb::LockInfo>, Option<PartialBatchGet>) {
        // When a response-level error is present, inspect only `self.error` and skip `self.pairs`
        // (`client-go` `snapshot.go:416-423, 687-691`). A non-lock top-level `KeyError` returns
        // empty locks so `ResolveLock` exits immediately and surfaces it.
        if let Some(error) = self.error.as_mut() {
            return (error.locked.take().into_iter().collect(), None);
        }
        // If any pair carries a non-lock `KeyError`, exit immediately without extracting locks or
        // mutating `self.pairs` (`client-go` `snapshot.go:431-434`).
        if self
            .pairs
            .iter()
            .any(|pair| pair.error.as_ref().is_some_and(|e| e.locked.is_none()))
        {
            return (Vec::new(), None);
        }
        let pairs = std::mem::take(&mut self.pairs);
        let mut locks = Vec::new();
        let mut locked_keys = Vec::new();
        let mut kept_pairs = Vec::with_capacity(pairs.len());
        for mut pair in pairs {
            if let Some(lock) = pair.error.as_mut().and_then(|error| error.locked.take()) {
                let retry_key = if !lock.key.is_empty() {
                    lock.key.clone()
                } else {
                    pair.key
                };
                locked_keys.push(retry_key);
                locks.push(lock);
            } else {
                kept_pairs.push(pair);
            }
        }
        if locks.is_empty() {
            self.pairs = kept_pairs;
            (Vec::new(), None)
        } else {
            (
                locks,
                Some(PartialBatchGet {
                    kept_pairs,
                    locked_keys,
                }),
            )
        }
    }

    fn prepend_batch_get_pairs(&mut self, mut pairs: Vec<kvrpcpb::KvPair>) {
        // If the final response carried a region error, leave it alone so `RetryableMultiRegion`
        // can re-shard and re-execute the original batch cleanly without duplicate pairs.
        if self.region_error.is_some() {
            return;
        }
        pairs.append(&mut self.pairs);
        self.pairs = pairs;
    }
}

pair_locks!(kvrpcpb::ScanResponse);
error_locks!(kvrpcpb::GetResponse);
error_locks!(kvrpcpb::ResolveLockResponse);
error_locks!(kvrpcpb::CommitResponse);
error_locks!(kvrpcpb::BatchRollbackResponse);
error_locks!(kvrpcpb::TxnHeartBeatResponse);
error_locks!(kvrpcpb::CheckTxnStatusResponse);
error_locks!(kvrpcpb::CheckSecondaryLocksResponse);

impl HasLocks for kvrpcpb::ScanLockResponse {
    fn take_locks(&mut self) -> Vec<LockInfo> {
        std::mem::take(&mut self.locks)
    }
}

impl HasLocks for kvrpcpb::PessimisticRollbackResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .collect()
    }
}

// go: client-go transaction.actionPessimisticLock.handleKeyErrorForResolve L3
impl HasLocks for kvrpcpb::PessimisticLockResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .collect()
    }
}

impl HasLocks for kvrpcpb::PrewriteResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .collect()
    }
}

pub fn new_unsafe_destroy_range_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
) -> kvrpcpb::UnsafeDestroyRangeRequest {
    let mut req = kvrpcpb::UnsafeDestroyRangeRequest::default();
    req.start_key = start_key;
    req.end_key = end_key;
    req
}

impl KvRequest for kvrpcpb::UnsafeDestroyRangeRequest {
    type Response = kvrpcpb::UnsafeDestroyRangeResponse;
}

impl StoreRequest for kvrpcpb::UnsafeDestroyRangeRequest {
    fn apply_store(&mut self, _store: &Store) {}
}

impl HasLocks for kvrpcpb::UnsafeDestroyRangeResponse {}

impl Merge<kvrpcpb::UnsafeDestroyRangeResponse> for Collect {
    type Out = ();

    fn merge(&self, input: Vec<Result<kvrpcpb::UnsafeDestroyRangeResponse>>) -> Result<Self::Out> {
        let _: Vec<kvrpcpb::UnsafeDestroyRangeResponse> =
            input.into_iter().collect::<Result<Vec<_>>>()?;
        Ok(())
    }
}

pub fn new_mvcc_get_by_key_request(key: Vec<u8>) -> kvrpcpb::MvccGetByKeyRequest {
    let mut req = kvrpcpb::MvccGetByKeyRequest::default();
    req.key = key;
    req
}

impl KvRequest for kvrpcpb::MvccGetByKeyRequest {
    type Response = kvrpcpb::MvccGetByKeyResponse;
}

shardable_key!(kvrpcpb::MvccGetByKeyRequest);
collect_single!(kvrpcpb::MvccGetByKeyResponse);

impl SingleKey for kvrpcpb::MvccGetByKeyRequest {
    fn key(&self) -> &Vec<u8> {
        &self.key
    }
}

impl HasLocks for kvrpcpb::MvccGetByKeyResponse {}

pub fn new_mvcc_get_by_start_ts_request(start_ts: u64) -> kvrpcpb::MvccGetByStartTsRequest {
    let mut req = kvrpcpb::MvccGetByStartTsRequest::default();
    req.start_ts = start_ts;
    req.context
        .get_or_insert_with(kvrpcpb::Context::default)
        .priority = kvrpcpb::CommandPri::Low as i32;
    req
}

impl KvRequest for kvrpcpb::MvccGetByStartTsRequest {
    type Response = kvrpcpb::MvccGetByStartTsResponse;
}

impl HasLocks for kvrpcpb::MvccGetByStartTsResponse {}

pub fn new_store_safe_ts_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
) -> kvrpcpb::StoreSafeTsRequest {
    kvrpcpb::StoreSafeTsRequest {
        key_range: Some(kvrpcpb::KeyRange { start_key, end_key }),
    }
}

impl KvRequest for kvrpcpb::StoreSafeTsRequest {
    type Response = kvrpcpb::StoreSafeTsResponse;
}

impl HasLocks for kvrpcpb::StoreSafeTsResponse {}

#[cfg(test)]
mod tests {
    use crate::common::Error;
    use crate::common::Error::PessimisticLockError;
    use crate::common::Error::ResolveLockError;
    use crate::proto::kvrpcpb;
    use crate::proto::pdpb::Timestamp;
    use crate::request::plan::Merge;
    use crate::request::CollectWithShard;
    use crate::request::ResponseWithShard;
    use crate::timestamp::TimestampExt;
    use crate::KvPair;

    use super::CollectSecondaryLocks;
    use super::TransactionStatus;
    use super::TransactionStatusKind;

    /// The transaction whose secondary locks the merge tests check.
    const TXN_VERSION: u64 = 42;

    /// The merger under test, expecting locks of `TXN_VERSION`.
    fn check_secondaries() -> CollectSecondaryLocks {
        CollectSecondaryLocks {
            start_version: TXN_VERSION,
        }
    }

    /// A still-live async-commit lock, as returned inside `CheckSecondaryLocksResponse`.
    fn async_commit_lock(key: &[u8], min_commit_ts: u64) -> kvrpcpb::LockInfo {
        kvrpcpb::LockInfo {
            key: key.to_vec(),
            lock_version: TXN_VERSION,
            use_async_commit: true,
            min_commit_ts,
            ..Default::default()
        }
    }

    #[rstest::rstest]
    #[case(7, 8)]
    #[case(0, 8)]
    #[case(7, 0)]
    fn check_secondary_conflicting_commit_ts_is_a_protocol_violation(
        #[case] first: u64,
        #[case] second: u64,
    ) {
        let result = check_secondaries().merge(vec![
            Ok(ResponseWithShard(
                kvrpcpb::CheckSecondaryLocksResponse {
                    commit_ts: first,
                    ..Default::default()
                },
                vec![b"a".to_vec()],
            )),
            Ok(ResponseWithShard(
                kvrpcpb::CheckSecondaryLocksResponse {
                    commit_ts: second,
                    ..Default::default()
                },
                vec![b"b".to_vec()],
            )),
        ]);

        assert!(matches!(result, Err(Error::ProtocolViolation { .. })));
    }

    #[test]
    fn check_secondary_rejects_more_locks_than_requested_keys() {
        let result = check_secondaries().merge(vec![Ok(ResponseWithShard(
            kvrpcpb::CheckSecondaryLocksResponse {
                locks: vec![async_commit_lock(b"a", 1), async_commit_lock(b"b", 2)],
                ..Default::default()
            },
            vec![b"a".to_vec()],
        ))]);

        assert!(matches!(result, Err(Error::ProtocolViolation { .. })));
    }

    /// client-go `addKeys`: a returned lock must belong to the transaction being checked —
    /// a foreign transaction's lock means TiKV answered about the wrong transaction.
    #[test]
    fn check_secondary_rejects_lock_of_another_transaction() {
        let result = check_secondaries().merge(vec![Ok(ResponseWithShard(
            kvrpcpb::CheckSecondaryLocksResponse {
                locks: vec![kvrpcpb::LockInfo {
                    lock_version: TXN_VERSION + 1,
                    ..async_commit_lock(b"a", 1)
                }],
                ..Default::default()
            },
            vec![b"a".to_vec()],
        ))]);

        assert!(matches!(result, Err(Error::ProtocolViolation { .. })));
    }

    #[test]
    fn check_secondary_all_locks_present_uses_max_min_commit_ts() {
        let result = check_secondaries()
            .merge(vec![Ok(ResponseWithShard(
                kvrpcpb::CheckSecondaryLocksResponse {
                    locks: vec![async_commit_lock(b"secondary", 70)],
                    ..Default::default()
                },
                vec![b"secondary".to_vec()],
            ))])
            .unwrap();

        assert_eq!(result.commit_ts, None);
        assert_eq!(result.resolved_commit_version(80).unwrap(), 80);
    }

    #[test]
    fn check_secondary_missing_lock_preserves_exact_commit_ts() {
        let result = check_secondaries()
            .merge(vec![Ok(ResponseWithShard(
                kvrpcpb::CheckSecondaryLocksResponse {
                    commit_ts: 77,
                    ..Default::default()
                },
                vec![b"missing".to_vec()],
            ))])
            .unwrap();

        assert_eq!(result.commit_ts, Some(77));
        assert_eq!(result.resolved_commit_version(70).unwrap(), 77);
    }

    #[test]
    fn check_secondary_missing_lock_with_zero_commit_ts_resolves_as_rollback() {
        let result = check_secondaries()
            .merge(vec![Ok(ResponseWithShard(
                // No lock and no commit TS: TiKV wrote a protected rollback for the key.
                kvrpcpb::CheckSecondaryLocksResponse::default(),
                vec![b"missing".to_vec()],
            ))])
            .unwrap();

        assert_eq!(result.commit_ts, Some(0));
        assert_eq!(result.resolved_commit_version(80).unwrap(), 0);
    }

    #[rstest::rstest]
    #[case(0)]
    #[case(77)]
    fn check_secondary_missing_lock_keeps_decision_across_live_shards(#[case] commit_ts: u64) {
        let missing = ResponseWithShard(
            kvrpcpb::CheckSecondaryLocksResponse {
                commit_ts,
                ..Default::default()
            },
            vec![b"missing".to_vec()],
        );
        let live = ResponseWithShard(
            kvrpcpb::CheckSecondaryLocksResponse {
                locks: vec![async_commit_lock(b"live", 70)],
                ..Default::default()
            },
            vec![b"live".to_vec()],
        );
        for responses in [
            vec![Ok(missing.clone()), Ok(live.clone())],
            vec![Ok(live), Ok(missing)],
        ] {
            let result = check_secondaries().merge(responses).unwrap();
            assert_eq!(result.resolved_commit_version(75).unwrap(), commit_ts);
        }
    }

    #[test]
    fn check_secondary_rejects_commit_ts_below_primary_min_commit_ts() {
        let result = check_secondaries()
            .merge(vec![Ok(ResponseWithShard(
                kvrpcpb::CheckSecondaryLocksResponse {
                    commit_ts: 77,
                    ..Default::default()
                },
                vec![b"missing".to_vec()],
            ))])
            .unwrap();

        assert!(matches!(
            result.resolved_commit_version(80),
            Err(Error::ProtocolViolation { .. })
        ));
    }

    #[test]
    fn check_secondary_rejects_commit_ts_below_locked_min_commit_ts() {
        let result = check_secondaries()
            .merge(vec![
                Ok(ResponseWithShard(
                    kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![async_commit_lock(b"locked", 80)],
                        ..Default::default()
                    },
                    vec![b"locked".to_vec()],
                )),
                Ok(ResponseWithShard(
                    kvrpcpb::CheckSecondaryLocksResponse {
                        commit_ts: 77,
                        ..Default::default()
                    },
                    vec![b"missing".to_vec()],
                )),
            ])
            .unwrap();

        // The merge only aggregates; the min_commit_ts gate lives in
        // `resolved_commit_version`, which every commit-path caller goes through.
        assert!(matches!(
            result.resolved_commit_version(0),
            Err(Error::ProtocolViolation { .. })
        ));
    }

    #[test]
    fn only_final_transaction_statuses_are_cacheable() {
        let committed = TransactionStatus {
            kind: TransactionStatusKind::Committed(Timestamp::from_version(5)),
            action: kvrpcpb::Action::NoAction,
            is_expired: false,
            unknown_action: None,
        };
        assert!(committed.is_cacheable());

        for action in [
            kvrpcpb::Action::NoAction,
            kvrpcpb::Action::LockNotExistRollback,
            kvrpcpb::Action::TtlExpireRollback,
        ] {
            let rolled_back = TransactionStatus {
                kind: TransactionStatusKind::RolledBack,
                action,
                is_expired: false,
                unknown_action: None,
            };
            assert!(rolled_back.is_determined(), "{action:?}");
            assert!(rolled_back.is_cacheable(), "{action:?}");
        }

        // Resolving a pessimistic lock may find the stated primary without a lock and without
        // any record, and TiKV then writes no rollback record. The transaction may have moved
        // its primary and still be alive, so this answer must not be cached for the
        // transaction's other locks.
        for action in [
            kvrpcpb::Action::LockNotExistDoNothing,
            kvrpcpb::Action::TtlExpirePessimisticRollback,
        ] {
            let undetermined = TransactionStatus {
                kind: TransactionStatusKind::RolledBack,
                action,
                is_expired: false,
                unknown_action: None,
            };
            assert!(!undetermined.is_determined(), "{action:?}");
            assert!(!undetermined.is_cacheable(), "{action:?}");
        }

        // A `Locked` status is a snapshot, never a fact — not even once the TTL has
        // expired: async-commit recovery must inspect the secondaries afresh, and the
        // force-sync fallback must be able to issue a new CheckTxnStatus request.
        let expired_async_commit_lock = TransactionStatus {
            kind: TransactionStatusKind::Locked(
                1,
                kvrpcpb::LockInfo {
                    use_async_commit: true,
                    ..Default::default()
                },
            ),
            action: kvrpcpb::Action::NoAction,
            is_expired: true,
            unknown_action: None,
        };
        assert!(!expired_async_commit_lock.is_cacheable());
    }

    #[tokio::test]
    async fn test_merge_pessimistic_lock_response() {
        let (key1, key2, key3, key4) = (b"key1", b"key2", b"key3", b"key4");
        let (value1, value4) = (b"value1", b"value4");
        let value_empty = b"";

        let resp1 = ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                values: vec![value1.to_vec()],
                ..Default::default()
            },
            vec![kvrpcpb::Mutation {
                op: kvrpcpb::Op::PessimisticLock.into(),
                key: key1.to_vec(),
                ..Default::default()
            }],
        );

        let resp_empty_value = ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                values: vec![value_empty.to_vec()],
                ..Default::default()
            },
            vec![kvrpcpb::Mutation {
                op: kvrpcpb::Op::PessimisticLock.into(),
                key: key2.to_vec(),
                ..Default::default()
            }],
        );

        let resp_not_found = ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                values: vec![value_empty.to_vec(), value4.to_vec()],
                not_founds: vec![true, false],
                ..Default::default()
            },
            vec![
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::PessimisticLock.into(),
                    key: key3.to_vec(),
                    ..Default::default()
                },
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::PessimisticLock.into(),
                    key: key4.to_vec(),
                    ..Default::default()
                },
            ],
        );

        let merger = CollectWithShard {};
        {
            // empty values & not founds are filtered.
            let input = vec![
                Ok(resp1.clone()),
                Ok(resp_empty_value.clone()),
                Ok(resp_not_found.clone()),
            ];
            let result = merger.merge(input);

            assert_eq!(
                result.unwrap(),
                vec![
                    KvPair::new(key1.to_vec(), value1.to_vec()),
                    KvPair::new(key4.to_vec(), value4.to_vec()),
                ]
            );
        }
        {
            let input = vec![
                Ok(resp1),
                Ok(resp_empty_value),
                Err(ResolveLockError(vec![])),
                Ok(resp_not_found),
            ];
            let result = merger.merge(input);

            if let PessimisticLockError {
                inner,
                success_keys,
            } = result.unwrap_err()
            {
                assert!(matches!(*inner, ResolveLockError(_)));
                assert_eq!(
                    success_keys,
                    vec![key1.to_vec(), key2.to_vec(), key3.to_vec(), key4.to_vec()]
                );
            } else {
                panic!();
            }
        }
    }

    #[tokio::test]
    async fn scan_lock_apply_shard_bounds_end_key_on_retry() {
        use std::sync::Arc;

        use futures::StreamExt;

        use crate::mock::{MockKvClient, MockPdClient};
        use crate::request::Shardable;
        use crate::transaction::requests::new_scan_lock_request;

        // Regression test: `ScanLockRequest::apply_shard` must clip `end_key` to `shard.1`.
        // Previously it left `end_key` unbounded (`vec![]`), so a region error on shard `i`
        // re-sharded `[region_i.start, +inf)` across all remaining regions in the cluster,
        // causing exponential task amplification and OOM during concurrent region splits.
        let mut req = new_scan_lock_request(vec![], vec![], 100, 1024);
        assert!(req.start_key.is_empty());
        assert!(req.end_key.is_empty());

        let shard = (b"a".to_vec(), b"m".to_vec());
        req.apply_shard(shard.clone());
        assert_eq!(req.start_key, shard.0);
        assert_eq!(req.end_key, shard.1);

        // Re-sharding after a split of [0, 10) must ONLY cover [0, 10)
        // and must NOT spill into subsequent regions [10, 250,250) or [250,250, +inf).
        let pd = Arc::new(MockPdClient::new(MockKvClient::default()));
        // MockPdClient::default() has regions: [0, 10), [10, 250,250), [250,250, +inf).
        let mut split_req = new_scan_lock_request(vec![], vec![], 100, 1024);
        split_req.apply_shard((vec![0], vec![10]));
        let shards: Vec<_> = split_req
            .shards(&pd)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<crate::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(shards.len(), 1);
        assert_eq!(shards[0].0, (vec![0], vec![10]));
        assert_eq!(shards[0].1.id(), 1);
    }

    // go: client-go transaction.twoPhaseCommitter.buildPrewriteRequest L2
    #[test]
    fn prewrite_apply_shard_clears_secondaries_and_one_pc_on_split_shards() {
        use crate::request::Shardable;
        use crate::transaction::lowering::new_prewrite_request;

        let make_mut = |k: &[u8]| kvrpcpb::Mutation {
            op: kvrpcpb::Op::Put as i32,
            key: k.to_vec(),
            value: b"v".to_vec(),
            ..Default::default()
        };
        let m_pri = make_mut(b"k1");
        let m_sec = make_mut(b"k2");

        let mut base = new_prewrite_request(
            vec![m_pri.clone(), m_sec.clone()],
            b"k1".to_vec().into(),
            Timestamp::from_version(10),
            3_000,
        );
        base.use_async_commit = true;
        base.try_one_pc = true;
        base.secondaries = vec![b"k2".to_vec()];

        // 1. Single shard containing both primary & secondary keeps `try_one_pc` and `secondaries`.
        let mut single = base.clone();
        single.apply_shard(vec![m_pri.clone(), m_sec.clone()]);
        assert!(single.try_one_pc);
        assert_eq!(single.secondaries, vec![b"k2".to_vec()]);

        // 2. Primary-only shard of a multi-region split disables `try_one_pc` but keeps `secondaries`.
        let mut pri_only = base.clone();
        pri_only.apply_shard(vec![m_pri.clone()]);
        assert!(!pri_only.try_one_pc);
        assert_eq!(pri_only.secondaries, vec![b"k2".to_vec()]);

        // 3. Secondary-only shard clears BOTH `try_one_pc` and `secondaries`.
        //    (Previously `apply_shard` inspected `self.mutations` before updating it, so
        //    `secondaries` was never cleared; and clearing `secondaries` before the 1PC length
        //    check would have erroneously kept `try_one_pc = true` for a 1-key secondary shard.)
        let mut sec_only = base.clone();
        sec_only.apply_shard(vec![m_sec]);
        assert!(!sec_only.try_one_pc);
        assert!(sec_only.secondaries.is_empty());

        // 4. 1PC-only (without `use_async_commit`) keeps `try_one_pc` when single-shard and
        //    clears it when split, while keeping `secondaries` empty.
        let mut one_pc_only = base;
        one_pc_only.use_async_commit = false;
        one_pc_only.secondaries.clear();
        let mut one_pc_single = one_pc_only.clone();
        one_pc_single.apply_shard(vec![m_pri.clone(), make_mut(b"k2")]);
        assert!(one_pc_single.try_one_pc);
        assert!(one_pc_single.secondaries.is_empty());
        let mut one_pc_split = one_pc_only;
        one_pc_split.apply_shard(vec![m_pri]);
        assert!(!one_pc_split.try_one_pc);
        assert!(one_pc_split.secondaries.is_empty());
    }

    #[test]
    fn transaction_status_kind_handles_optional_lock_info_without_panicking() {
        let info = kvrpcpb::LockInfo {
            key: b"k".to_vec(),
            lock_version: 10,
            ..Default::default()
        };
        assert!(matches!(
            TransactionStatusKind::from((0, 3_000, None)),
            TransactionStatusKind::Locked(3_000, ref l) if l.key.is_empty() && !l.use_async_commit
        ));
        assert!(matches!(
            TransactionStatusKind::from((42, 0, Some(info.clone()))),
            TransactionStatusKind::Committed(ts) if ts.version() == 42
        ));
        assert!(matches!(
            TransactionStatusKind::from((0, 0, Some(info.clone()))),
            TransactionStatusKind::RolledBack
        ));
        assert!(matches!(
            TransactionStatusKind::from((42, 3_000, Some(info))),
            TransactionStatusKind::Locked(3_000, ref l) if l.key == b"k"
        ));
    }

    #[test]
    fn check_txn_status_unknown_action_does_not_panic_and_is_undetermined() {
        let status = TransactionStatus::from(kvrpcpb::CheckTxnStatusResponse {
            action: 999,
            commit_version: 0,
            lock_ttl: 0,
            ..Default::default()
        });
        assert_eq!(status.unknown_action, Some(999));
        assert!(!status.is_determined());
        assert!(!status.is_cacheable());
    }

    #[test]
    fn batch_get_response_extracts_top_level_lock_even_when_pairs_non_empty() {
        use crate::transaction::HasLocks;

        let mut resp = kvrpcpb::BatchGetResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: b"k0".to_vec(),
                    lock_version: 10,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            pairs: vec![kvrpcpb::KvPair {
                key: b"k1".to_vec(),
                value: b"v1".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let (locks, partial) = resp.take_locks_with_batch_get_partial();
        assert_eq!(locks.len(), 1);
        assert_eq!(locks[0].key, b"k0");
        assert!(
            partial.is_none(),
            "response-level error must not narrow pending keys or collect partial pairs"
        );
    }

    #[test]
    fn batch_get_and_scan_non_lock_key_error_not_swallowed_by_sibling_lock() {
        use crate::store::HasKeyErrors;
        use crate::transaction::HasLocks;

        // 1. BatchGetResponse with top-level non-lock KeyError + locked pair: must return empty
        //    locks and preserve top-level error for HasKeyErrors (`snapshot.go:416-423`).
        let mut resp = kvrpcpb::BatchGetResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                abort: "quota exceeded".to_owned(),
                ..Default::default()
            })),
            pairs: vec![kvrpcpb::KvPair {
                key: b"k1".to_vec(),
                error: Some(Box::new(kvrpcpb::KeyError {
                    locked: Some(kvrpcpb::LockInfo {
                        key: b"k1".to_vec(),
                        lock_version: 10,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        let (locks, partial) = resp.take_locks_with_batch_get_partial();
        assert!(locks.is_empty());
        assert!(partial.is_none());
        assert!(resp.take_locks().is_empty());
        assert!(resp.key_errors().is_some());

        // 2. BatchGetResponse with error=None, pairs[0] non-lock KeyError, pairs[1] locked:
        //    must return empty locks without mutating self.pairs (`snapshot.go:431-434`).
        let mut resp2 = kvrpcpb::BatchGetResponse {
            error: None,
            pairs: vec![
                kvrpcpb::KvPair {
                    key: b"k0".to_vec(),
                    error: Some(Box::new(kvrpcpb::KeyError {
                        retryable: "storage error".to_owned(),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                kvrpcpb::KvPair {
                    key: b"k1".to_vec(),
                    error: Some(Box::new(kvrpcpb::KeyError {
                        locked: Some(kvrpcpb::LockInfo {
                            key: b"k1".to_vec(),
                            lock_version: 10,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (locks2, partial2) = resp2.take_locks_with_batch_get_partial();
        assert!(locks2.is_empty());
        assert!(partial2.is_none());
        assert_eq!(resp2.pairs.len(), 2);
        assert!(resp2.key_errors().is_some());

        // 3. ScanResponse with top-level non-lock KeyError + locked pair: must return empty locks.
        let mut scan = kvrpcpb::ScanResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                abort: "scan aborted".to_owned(),
                ..Default::default()
            })),
            pairs: vec![kvrpcpb::KvPair {
                key: b"k1".to_vec(),
                error: Some(Box::new(kvrpcpb::KeyError {
                    locked: Some(kvrpcpb::LockInfo {
                        key: b"k1".to_vec(),
                        lock_version: 10,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(scan.take_locks().is_empty());
        assert!(scan.key_errors().is_some());
    }

    #[tokio::test]
    async fn batch_get_shards_chunks_single_region_at_5120_keys() {
        use std::sync::Arc;

        use futures::StreamExt;

        use super::new_batch_get_request;
        use super::BATCH_GET_SIZE;
        use crate::mock::MockPdClient;
        use crate::request::Shardable;

        let pd = Arc::new(MockPdClient::default());
        // Keys starting with 0x00 all fall in region 1 ([0]..[10]).
        let total = BATCH_GET_SIZE * 2 + 1760;
        let keys: Vec<Vec<u8>> = (0..total)
            .map(|i| {
                let mut k = vec![0u8];
                k.extend_from_slice(&(i as u32).to_be_bytes());
                k
            })
            .collect();
        let req = new_batch_get_request(keys, 100);
        let shards: Vec<Vec<Vec<u8>>> = req.shards(&pd).map(|res| res.unwrap().0).collect().await;
        let sizes: Vec<usize> = shards.iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![BATCH_GET_SIZE, BATCH_GET_SIZE, 1760]);
    }

    #[tokio::test]
    async fn rollback_and_pessimistic_lock_requests_chunk_at_16kib() {
        use std::sync::Arc;

        use futures::StreamExt;

        use super::{
            new_batch_rollback_request, new_pessimistic_lock_request,
            new_pessimistic_rollback_request, TXN_COMMIT_BATCH_SIZE,
        };
        use crate::mock::MockPdClient;
        use crate::request::Shardable;

        let pd = Arc::new(MockPdClient::default());
        // Five 6 KiB keys in one region total 30 KiB (> 16 KiB), so each request must split
        // into 3 batches: [k0, k1] (12 KiB), [k2, k3] (12 KiB), [k4] (6 KiB).
        let keys: Vec<Vec<u8>> = (0u8..5)
            .map(|i| {
                let mut k = vec![b'a' + i; 6 * 1024];
                k[0] = b'a' + i;
                k
            })
            .collect();

        let br = new_batch_rollback_request(keys.clone(), 10);
        let br_shards: Vec<Vec<Vec<u8>>> = br.shards(&pd).map(|res| res.unwrap().0).collect().await;
        assert_eq!(br_shards.len(), 3);
        for shard in &br_shards {
            let bytes: u64 = shard.iter().map(|k| k.len() as u64).sum();
            assert!(bytes <= TXN_COMMIT_BATCH_SIZE);
        }
        assert_eq!(br_shards.into_iter().flatten().collect::<Vec<_>>(), keys);

        let pr = new_pessimistic_rollback_request(keys.clone(), 10, 20);
        let pr_shards: Vec<Vec<Vec<u8>>> = pr.shards(&pd).map(|res| res.unwrap().0).collect().await;
        assert_eq!(pr_shards.len(), 3);
        for shard in &pr_shards {
            let bytes: u64 = shard.iter().map(|k| k.len() as u64).sum();
            assert!(bytes <= TXN_COMMIT_BATCH_SIZE);
        }
        assert_eq!(pr_shards.into_iter().flatten().collect::<Vec<_>>(), keys);

        let mutations: Vec<kvrpcpb::Mutation> = keys
            .iter()
            .map(|k| kvrpcpb::Mutation {
                op: kvrpcpb::Op::PessimisticLock as i32,
                key: k.clone(),
                ..Default::default()
            })
            .collect();
        let pl = new_pessimistic_lock_request(mutations, keys[0].clone(), 10, 20_000, 20, false);
        let pl_shards: Vec<Vec<kvrpcpb::Mutation>> =
            pl.shards(&pd).map(|res| res.unwrap().0).collect().await;
        assert_eq!(pl_shards.len(), 3);
        for shard in &pl_shards {
            let bytes: u64 = shard
                .iter()
                .map(|m| (m.key.len() + m.value.len()) as u64)
                .sum();
            assert!(bytes <= TXN_COMMIT_BATCH_SIZE);
        }
        let pl_keys: Vec<Vec<u8>> = pl_shards.into_iter().flatten().map(|m| m.key).collect();
        assert_eq!(pl_keys, keys);
    }

    /// A region that cannot be located is an error of its keys, not a request without them.
    #[tokio::test]
    async fn shards_keep_the_error_of_a_region_lookup() {
        use std::sync::Arc;

        use futures::StreamExt;

        use super::*;
        use crate::mock::MockPdClient;
        use crate::request::Shardable;

        /// The name of the request, if it lost the error.
        async fn check(request: impl Shardable) -> Option<&'static str> {
            let pd = MockPdClient::default().with_region_for_key_hook(|key| {
                if MockPdClient::region1().contains(key) {
                    Ok(MockPdClient::region1())
                } else {
                    Err(crate::Error::GrpcAPI(tonic::Status::unavailable("no PD")))
                }
            });
            let shards: Vec<bool> = request
                .shards(&Arc::new(pd))
                .map(|shard| shard.is_ok())
                .collect()
                .await;
            (shards != [true, false]).then(|| std::any::type_name_of_val(&request))
        }

        let keys = vec![vec![1], vec![20]];
        let mutations: Vec<_> = keys
            .iter()
            .map(|key| kvrpcpb::Mutation {
                key: key.clone(),
                ..Default::default()
            })
            .collect();
        let mut lost = Vec::new();
        lost.extend(check(new_batch_get_request(keys.clone(), 10)).await);
        lost.extend(
            check(kvrpcpb::PrewriteRequest {
                mutations: mutations.clone(),
                ..Default::default()
            })
            .await,
        );
        lost.extend(
            check(kvrpcpb::PessimisticLockRequest {
                mutations,
                ..Default::default()
            })
            .await,
        );
        lost.extend(check(new_commit_request(keys.clone(), 10, 11)).await);
        lost.extend(check(new_batch_rollback_request(keys.clone(), 10)).await);
        lost.extend(check(new_pessimistic_rollback_request(keys, 10, 11)).await);
        assert!(lost.is_empty(), "{lost:?}");
    }
}
