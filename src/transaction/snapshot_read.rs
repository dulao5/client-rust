// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The point get and the batch get of a snapshot: client-go's `KVSnapshot.get` and
//! `KVSnapshot.batchGetKeysByRegions` (`txnkv/txnsnapshot/snapshot.go`), on top of
//! [`RegionRequestSender`]. Scans ([`KVScanner`](super::KVScanner)) send their requests and
//! resolve their locks with it too.
//!
//! The sender deals with one region. The loops here locate the keys, again after a region error,
//! and resolve the locks the read meets.
//!
//! Not ported, because nothing uses them yet: the snapshot cache (the caller's `Buffer` is one),
//! reading with commit timestamps, the buffer tier of pipelined transactions, `busyThreshold` and
//! `ReplicaReadAdjuster`.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use fail::fail_point;
use futures::future::join_all;
use futures::future::BoxFuture;
use futures::FutureExt;

use super::lock::resolve_locks_for_read;
use super::lock::resolve_locks_with_expiry;
use super::lock::HasLocks;
use super::lock::LockBackoff;
use super::lock::ReadLockHints;
use super::lock::ReadLocks;
use super::lock::ResolvingLocksGuard;
use super::requests::new_batch_get_request;
use super::requests::new_get_request;
use super::requests::BATCH_GET_SIZE;
use super::transaction::apply_read_context;
use super::transaction::OwnedReadContext;
use crate::backoff::Backoff;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::pd::PdClient;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::request::region_request::RegionRequestOptions;
use crate::request::region_request::RegionRequestSender;
use crate::request::region_request::RequestState;
use crate::request::Keyspace;
use crate::request::RetryOptions;
use crate::store::HasKeyErrors;
use crate::store::HasRegionError;
use crate::store::Request;
use crate::store::RequestSourceState;
use crate::store::READ_TIMEOUT_MEDIUM;
use crate::store::READ_TIMEOUT_SHORT;
use crate::timestamp::TimestampExt;
use crate::util::exec_details::ResolveLockStatsGuard;
use crate::Error;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Timestamp;
use crate::Value;

/// One read of a snapshot.
pub(super) struct SnapshotRead<PdC: PdClient> {
    pub(super) rpc: Arc<PdC>,
    pub(super) keyspace: Keyspace,
    pub(super) timestamp: Timestamp,
    /// The budget of this read, from [`RetryOptions::for_read`].
    pub(super) retry_options: RetryOptions,
    /// client-go `KVSnapshot.resolvedLocks` and `committedLocks`.
    pub(super) hints: ReadLockHints,
    /// `tikv_client_read_timeout`.
    pub(super) read_timeout: Option<Duration>,
    pub(super) read_ctx: OwnedReadContext,
    pub(super) runtime_stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    pub(super) rpc_target_observer: Option<crate::RpcTargetObserver>,
    pub(super) rpc_trace_observer: Option<crate::RpcTraceObserver>,
    pub(super) source_stmt: Option<crate::SourceStmtInfo>,
}

impl<PdC: PdClient> SnapshotRead<PdC> {
    // go: client-go txnsnapshot.KVSnapshot.get L2
    /// The value of `key`, `None` if there is none.
    pub(super) async fn get(&self, key: Key) -> Result<Option<Value>> {
        self.get_on(&mut self.start_backoff(), key).await
    }

    /// [`Self::get`] on the budget of the caller.
    pub(super) async fn get_on(&self, bo: &mut Backoff, key: Key) -> Result<Option<Value>> {
        let mut request = new_get_request(key.clone().into(), self.timestamp.version());
        apply_read_context(&self.read_ctx, &mut request.context);
        self.prepare(&mut request);
        let at_max_ts = self.timestamp.version() == u64::MAX;
        if at_max_ts && self.read_ctx.priority.is_none() {
            let context = request.context.get_or_insert_with(Default::default);
            context.priority = kvrpcpb::CommandPri::High as i32;
        }
        // The same request is sent again and again, so what a send changed in it stays.
        let mut state = self.request_state(self.read_ctx.stale_read);
        // Used once for the whole get.
        let mut read_timeout = self.read_timeout;
        let mut locks = None;
        let mut first_lock = None;
        loop {
            // go: client-go txnsnapshot.KVSnapshot.get beforeSendPointGet L1
            fail_point!("before-send-point-get");
            let region = self.rpc.locate_key(&key, bo).await?;
            let timeout = read_timeout.take().unwrap_or(READ_TIMEOUT_SHORT);
            let sent = self
                .send::<kvrpcpb::GetResponse>(
                    bo,
                    &mut request,
                    &mut state,
                    &region.ver_id(),
                    Some(region),
                    self.options(timeout),
                )
                .await?;
            let mut response = match sent {
                Ok(response) => response,
                Err(region_error) => {
                    backoff_on_region_error(bo, region_error).boxed().await?;
                    continue;
                }
            };
            let Some(lock) = response.take_locks().pop() else {
                return match response.key_errors() {
                    Some(errors) => Err(Error::MultipleKeyErrors(errors)),
                    None => Ok((!response.not_found).then_some(response.value)),
                };
            };
            match first_lock {
                None => {
                    first_lock = Some(lock.lock_version);
                    if self.read_ctx.stale_read {
                        // Read from the leader after resolving the lock.
                        state.disable_stale_read_meet_lock();
                    }
                }
                // An autocommit point get is only blocked by the first lock it meets.
                Some(first) if at_max_ts && first != lock.lock_version => {
                    self.hints.put_resolved([lock.lock_version]);
                    continue;
                }
                Some(_) => {}
            }
            locks
                .get_or_insert_with(|| Box::new(LockWaiter::new(self, bo, true)))
                .resolve(vec![lock])
                .boxed()
                .await?;
        }
    }

    // go: client-go txnsnapshot.KVSnapshot.BatchGetWithTier L3
    /// The pairs of those `keys` that exist, in no particular order.
    pub(super) async fn batch_get(&self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        let mut bo = self.start_backoff();
        let keys = keys.into_iter().map(Into::into).collect();
        self.batch_get_by_regions(&mut bo, keys).await
    }

    // go: client-go txnsnapshot.KVSnapshot.batchGetKeysByRegions L2
    async fn batch_get_by_regions(
        &self,
        bo: &mut Backoff,
        mut keys: Vec<Vec<u8>>,
    ) -> Result<Vec<KvPair>> {
        // go: client-go locate.RegionCache.GroupKeysByRegion L2
        // go: client-go txnsnapshot.appendBatchKeysBySize L2
        keys.sort_unstable();
        let mut batches: Vec<(RegionWithLeader, usize)> = Vec::new();
        let mut start = 0;
        while let Some(key) = keys.get(start) {
            let region = self.rpc.locate_key(key.into(), bo).await?;
            // The region was found by this key: go on even if it does not contain it.
            let mut end = start + 1;
            while end < keys.len()
                && end - start < BATCH_GET_SIZE
                && region.contains_bytes(&keys[end])
            {
                end += 1;
            }
            batches.push((region, end - start));
            start = end;
        }
        if batches.len() == 1 {
            let (region, _) = batches.remove(0);
            return self.batch_get_single_region(bo, region, keys).await;
        }

        let mut keys = keys.into_iter();
        let reads = batches.into_iter().map(|(region, count)| {
            let keys = keys.by_ref().take(count).collect();
            let mut bo = bo.fork();
            async move { self.batch_get_single_region(&mut bo, region, keys).await }
        });
        // go: client-go txnsnapshot.KVSnapshot.asyncBatchGetByRegions L3
        let mut pairs = Vec::new();
        for found in join_all(reads).await {
            pairs.append(&mut found?);
        }
        Ok(pairs)
    }

    /// [`Self::batch_get_by_regions`], called by what it calls.
    fn batch_get_again<'a>(
        &'a self,
        bo: &'a mut Backoff,
        keys: Vec<Vec<u8>>,
    ) -> BoxFuture<'a, Result<Vec<KvPair>>> {
        self.batch_get_by_regions(bo, keys).boxed()
    }

    // go: client-go txnsnapshot.KVSnapshot.batchGetSingleRegion L2
    async fn batch_get_single_region(
        &self,
        bo: &mut Backoff,
        region: RegionWithLeader,
        keys: Vec<Vec<u8>>,
    ) -> Result<Vec<KvPair>> {
        // Its keys are those not read yet.
        let mut request = new_batch_get_request(keys, self.timestamp.version());
        apply_read_context(&self.read_ctx, &mut request.context);
        self.prepare(&mut request);
        let mut stale_read = self.read_ctx.stale_read;
        let mut source = RequestSourceState::default();
        // Used once for each region.
        let mut read_timeout = self.read_timeout;
        let mut locks = None;
        let mut found = Vec::new();
        // The first and the last key of the batch, once some of its keys are read.
        let mut batch_ends: Option<(Vec<u8>, Vec<u8>)> = None;
        let mut ver_id = region.ver_id();
        let mut located = Some(region);
        loop {
            // client-go sends a new request each time and keeps only the read type.
            let mut state = RequestState {
                is_retry: source.has_read_type(),
                source,
                ..self.request_state(stale_read)
            };
            let timeout = read_timeout.take().unwrap_or(READ_TIMEOUT_MEDIUM);
            let sent = self
                .send::<kvrpcpb::BatchGetResponse>(
                    bo,
                    &mut request,
                    &mut state,
                    &ver_id,
                    located.take(),
                    self.options(timeout),
                )
                .await?;
            source = state.source;
            let mut response = match sent {
                Ok(response) => response,
                Err(region_error) => {
                    // go: client-go txnsnapshot.KVSnapshot.handleBatchGetRegionError L2
                    // go: client-go txnsnapshot.batchKeys.relocate L2
                    backoff_on_region_error(bo, region_error).boxed().await?;
                    // All keys of the batch count, also those already read. They are sorted.
                    let (first, last) = match &batch_ends {
                        Some((first, last)) => (first, last),
                        None => (&request.keys[0], &request.keys[request.keys.len() - 1]),
                    };
                    let now = self.rpc.locate_key(first.into(), bo).boxed().await?;
                    if first == last || now.contains_bytes(last) {
                        ver_id = now.ver_id();
                        located = Some(now);
                        continue;
                    }
                    let keys = std::mem::take(&mut request.keys);
                    found.append(&mut self.batch_get_again(bo, keys).await?);
                    return Ok(found);
                }
            };
            // go: client-go txnsnapshot.collectBatchGetResponseData L2
            let (met, partial) = if has_key_error(&response) {
                response.take_locks_with_batch_get_partial()
            } else {
                (Vec::new(), None)
            };
            if met.is_empty() {
                if let Some(errors) = response.key_errors() {
                    return Err(Error::MultipleKeyErrors(errors));
                }
                found.extend(response.pairs.into_iter().map(KvPair::from));
                return Ok(found);
            }
            // Read from the leader after resolving the lock, if that is how the snapshot reads.
            stale_read = false;
            locks
                .get_or_insert_with(|| Box::new(LockWaiter::new(self, bo, false)))
                .resolve(met)
                .boxed()
                .await?;
            // `None`: the error is that of the whole response, which says nothing about the
            // other keys.
            if let Some(partial) = partial {
                found.extend(partial.kept_pairs.into_iter().map(KvPair::from));
                let mut keys = std::mem::replace(&mut request.keys, partial.locked_keys);
                if batch_ends.is_none() {
                    let last = keys.pop().unwrap_or_default();
                    let first = keys.into_iter().next().unwrap_or_else(|| last.clone());
                    batch_ends = Some((first, last));
                }
            }
        }
    }

    pub(super) fn start_backoff(&self) -> Backoff {
        let mut bo = self
            .retry_options
            .region_backoff
            .clone()
            .with_snapshot_runtime_stats(self.runtime_stats.clone());
        if bo.txn_start_ts().is_none() {
            bo.set_txn_start_ts(self.timestamp.version());
        }
        bo
    }

    pub(super) fn prepare(&self, request: &mut dyn Request) {
        // go: client-go apicodec.setAPICtx L3
        request.set_api_version(self.keyspace.api_version());
        if let Some(info) = &self.source_stmt {
            request.set_source_stmt(info.connection_id, &info.session_alias);
        }
    }

    pub(super) fn request_state(&self, stale_read: bool) -> RequestState {
        RequestState::new(self.read_ctx.replica_read.kind, stale_read)
    }

    pub(super) fn options(&self, timeout: Duration) -> RegionRequestOptions<'_> {
        RegionRequestOptions {
            match_labels: &self.read_ctx.replica_read.match_labels,
            timeout,
            lock_hints: Some(&self.hints),
            rpc_target_observer: self.rpc_target_observer.as_ref(),
            rpc_trace_observer: self.rpc_trace_observer.as_ref(),
            runtime_stats: self.runtime_stats.as_deref(),
        }
    }

    // go: client-go txnsnapshot.ClientHelper.SendReqCtx L2
    /// Sends `request` to a region, see [`RegionRequestSender::send`]. The inner error is a
    /// region error the sender gave back.
    pub(super) async fn send<Resp: HasRegionError + Any + Send>(
        &self,
        bo: &mut Backoff,
        request: &mut dyn Request,
        state: &mut RequestState,
        ver_id: &RegionVerId,
        located: Option<RegionWithLeader>,
        options: RegionRequestOptions<'_>,
    ) -> Result<std::result::Result<Box<Resp>, Box<errorpb::Error>>> {
        request.set_max_execution_duration(options.timeout);
        let runtime_stats = options.runtime_stats;
        let sent = RegionRequestSender::send::<Resp>(
            &self.rpc, bo, request, state, ver_id, located, options,
        )
        .await?;
        let Some(mut response) = sent.response else {
            return Ok(Err(Box::new(errorpb::Error {
                epoch_not_match: Some(Default::default()),
                ..Default::default()
            })));
        };
        if let Some(region_error) = response.region_error() {
            return Ok(Err(Box::new(region_error)));
        }
        metrics::snapshot_read_sli(response.as_ref());
        if let Some(stats) = runtime_stats {
            stats.record_response(response.as_ref());
        }
        Ok(Ok(response))
    }
}

/// The locks one loop met, and its waits for them.
pub(super) struct LockWaiter<'a, PdC: PdClient> {
    read: &'a SnapshotRead<PdC>,
    region_backoff: Backoff,
    lock_backoff: Backoff,
    waits: LockBackoff,
    /// client-go `resolvingRecordToken`.
    resolving: ResolvingLocksGuard<PdC>,
    /// Resolve only the key that was met, not all the locks of its transaction in the region.
    lite: bool,
}

impl<'a, PdC: PdClient> LockWaiter<'a, PdC> {
    /// `bo`: the budget of the loop.
    pub(super) fn new(read: &'a SnapshotRead<PdC>, bo: &Backoff, lite: bool) -> Self {
        let own = &read.retry_options.lock_backoff;
        let lock_backoff = if bo.is_time_budget() && own.is_time_budget() {
            bo.clone()
        } else {
            own.clone()
                .with_snapshot_runtime_stats(read.runtime_stats.clone())
        };
        LockWaiter {
            read,
            region_backoff: bo.clone(),
            waits: LockBackoff::new(lock_backoff.clone()),
            lock_backoff,
            resolving: ResolvingLocksGuard::new(read.rpc.clone()),
            lite,
        }
    }

    // go: client-go txnsnapshot.KVSnapshot.handleBatchGetLocks L2
    // go: client-go txnsnapshot.ClientHelper.ResolveLocksWithOpts L2
    /// Resolves `locks` and waits for those that are still alive.
    async fn resolve(&mut self, locks: Vec<kvrpcpb::LockInfo>) -> Result<()> {
        if self.lock_backoff.is_none() {
            return Err(Error::ResolveLockError(locks));
        }
        let read = self.read;
        let version = read.timestamp.version();
        self.resolving
            .record_or_update(version, &locks, read.keyspace);
        let resolved = {
            let _stats = ResolveLockStatsGuard::start(read.runtime_stats.clone());
            resolve_locks_for_read(
                locks,
                read.timestamp.clone(),
                read.rpc.clone(),
                read.keyspace,
                self.lite,
                self.region_backoff.clone(),
                read.rpc_target_observer.clone(),
                read.rpc_trace_observer.clone(),
                read.source_stmt.clone(),
            )
            .await?
        };
        read.hints.record(version, &resolved);
        self.wait(resolved).await
    }

    // go: client-go txnsnapshot.Scanner.getData L3
    /// As [`resolve`](Self::resolve), for a lock that kept a scan from returning anything: also a
    /// lock the read could have read through is resolved or waited for.
    pub(super) async fn resolve_for_scan(&mut self, lock: Box<kvrpcpb::LockInfo>) -> Result<()> {
        let locks = vec![*lock];
        if self.lock_backoff.is_none() {
            return Err(Error::ResolveLockError(locks));
        }
        let read = self.read;
        self.resolving
            .record_or_update(read.timestamp.version(), &locks, read.keyspace);
        let resolved = resolve_locks_with_expiry(
            locks,
            read.timestamp.clone(),
            read.rpc.clone(),
            read.keyspace,
            self.region_backoff.clone(),
            read.rpc_target_observer.clone(),
            read.rpc_trace_observer.clone(),
            read.source_stmt.clone(),
        )
        .await?;
        self.wait(resolved).await
    }

    async fn wait(&mut self, resolved: ReadLocks) -> Result<()> {
        if resolved.live.is_empty() {
            return Ok(());
        }
        let ms_before_expired = resolved.ms_before_expired;
        self.waits
            .wait_or_exhausted(ms_before_expired, self.read.rpc.clone(), resolved.live)
            .await
    }
}

/// Waits before the keys are located again, unless TiKV said what the regions are now.
pub(super) async fn backoff_on_region_error(
    bo: &mut Backoff,
    error: Box<errorpb::Error>,
) -> Result<()> {
    // go: client-go locate.IsFakeRegionError L1
    let regions_known = error
        .epoch_not_match
        .as_ref()
        .is_some_and(|e| !e.current_regions.is_empty());
    if regions_known {
        return Ok(());
    }
    bo.backoff(BackoffType::RegionMiss, Error::RegionError(error))
        .await
}

fn has_key_error(response: &kvrpcpb::BatchGetResponse) -> bool {
    response.error.is_some() || response.pairs.iter().any(|pair| pair.error.is_some())
}

#[cfg(test)]
mod tests;
