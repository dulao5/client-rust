// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! One coprocessor RPC to one region, with client-go `ClientHelper.SendReqCtx` semantics, for
//! callers that build and schedule coprocessor tasks themselves (tidb-rs ports TiDB's
//! `store/copr` function by function, block D07.2).
//!
//! [`CopSender::send`] and [`CopSender::send_with_options`] mirror client-go
//! `RegionRequestSender.SendReqCtx` (`internal/locate/region_request.go`) as TiDB's
//! `copIteratorWorker.handleTaskOnce` uses it (`store/copr/coprocessor.go`):
//! - the region is addressed by its [`RegionVerId`]; when the cache no longer has that epoch,
//!   the caller gets a response carrying an `EpochNotMatch` region error, as client-go's
//!   `genRegionErrorResp` when `GetTiKVRPCContext` returns nil;
//! - target peer selection uses [`ReplicaSelector`] (supporting `Leader`, `Follower`, `Mixed`,
//!   and `PreferLeader` via [`ReplicaRead`], optional store-label matching, and live
//!   [`StoreLiveness`](crate::store::StoreLiveness) checks), setting `Context.replica_read` and
//!   explicitly clearing `Context.stale_read = false`; follower reads (`replica_read = true`)
//!   never overwrite the cached region leader;
//! - configurable short read timeouts (`< READ_TIMEOUT_SHORT`, i.e. `tikv_client_read_timeout`)
//!   immediately fail over to untried replicas (with `replica_read = true` in `Leader` mode) on
//!   both `ServerIsBusy("deadline is exceeded")` and gRPC `DeadlineExceeded` with zero sleep and
//!   zero cache invalidation; when all replicas time out in the round, a pseudo `EpochNotMatch`
//!   is returned without invalidating the region cache so the outer caller backs off
//!   `BoRegionMiss` once and retries with the default timeout;
//! - gRPC errors and region errors client-go retries in place (`NotLeader`, `ServerIsBusy`,
//!   `ReadIndexNotReady`, `ProposalInMergingMode`, `RegionNotInitialized`, `StaleCommand`,
//!   TiKV-behind `EpochNotMatch`, follower `RegionNotFound`, follower `FlashbackInProgress`) are
//!   retried via [`ReplicaSelector`] (with `StaleCommand` retrying the leader up to 10 attempts or
//!   stepping across candidates in non-Leader mode with zero backoff and zero cache invalidation,
//!   only invalidating + returning fake `EpochNotMatch` if all candidates exhaust); charged waits
//!   draw from the caller's [`Backoff`];
//! - the region errors client-go hands back (TiKV-ahead or empty `EpochNotMatch`, leader
//!   `RegionNotFound`, `KeyNotInRegion`, `StoreNotMatch`, out-of-region `NotLeader` hints, unknown
//!   ones) update the cache (including inserting `EpochNotMatch.current_regions` without a PD
//!   round-trip) and are returned in the response without sleeping here, so the caller backs off
//!   `BoRegionMiss` once and re-splits its ranges; terminal ones (`RaftEntryTooLarge`,
//!   `MaxTimestampNotSynced`, leader `FlashbackInProgress`, `FlashbackNotPrepared`) return `Err`;
//! - the request's lock hints ([`ReadLockHints`]) are attached to every RPC, as
//!   `NewClientHelper(store, &resolvedLocks, &committedLocks, false)` does.
//!
//! Region buckets follow client-go: [`CopSender::locate_key_ranges_with_options`] can ask PD for
//! them (`WithNeedBuckets`), locations carry the cached buckets, a `BucketVersionNotMatch`
//! region error replaces them (`OnBucketVersionNotMatch`) and is handed back, and
//! [`CopSender::update_buckets_if_needed`] reloads them (`UpdateBucketsIfNeeded`). The caller
//! sets `Context.buckets_version`; it is sent as given.
//!
//! Stale reads are opt-in per request ([`CopSender::send_with_stale_read`], [`CopStaleRead`]);
//! [`CopSender::send`] and [`CopSender::send_with_options`] never send one.
//!
//! Differences kept (spec §3.1.4): no learner replica read or TiFlash batch cop, and the
//! store's estimated wait time is always zero (no load-based selection).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use log::debug;

use super::coprocessor::CoprocessorRpc;
use crate::backoff::Backoff;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::coprocessor;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::region::RegionVerId;
use crate::region::StoreId;
use crate::region_cache::EpochNotMatchOutcome;
use crate::request::keyspace::{
    decode_bucket_keys, decode_cop_range, decode_lock_info_checked, decode_range_checked,
    decode_region_error_checked, encode_cop_ranges, encode_range_bytes, encode_store_batch_tasks,
};
use crate::request::plan::check_store_liveness;
use crate::request::plan::grpc_error_action;
use crate::request::plan::handle_region_error;
use crate::request::plan::is_deadline_exceeded_server_is_busy;
use crate::request::plan::is_grpc_deadline_exceeded;
use crate::request::plan::is_grpc_error;
use crate::request::plan::load_selector_store_labels;
use crate::request::plan::on_region_epoch_not_match;
use crate::request::plan::GrpcErrorAction;
use crate::request::replica::ReplicaRead;
use crate::request::replica::ReplicaSelector;
use crate::request::replica::SelectedReplica;
use crate::request::replica::StaleSelect;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::stats::tikv_stats;
use crate::store::is_leader_peer;
use crate::store::Liveness;
use crate::store::RegionStore;
use crate::store::Request;
use crate::store::RequestSourceState;
use crate::transaction::expand_shared_lock;
use crate::transaction::resolve_locks_for_read;
use crate::transaction::LockBackoff;
use crate::transaction::ReadLockHints;
use crate::Error;
use crate::Result;
use crate::Timestamp;
use crate::TimestampExt;

// go: client-go locate.KeyLocation.String L3
/// client-go `tikv.KeyLocation`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RegionLocation {
    pub ver_id: RegionVerId,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
    /// `Buckets`: the region's cached buckets (`None` is Go's nil). Requested from PD only
    /// with `need_buckets`; a region already cached carries whatever buckets it was cached with.
    pub buckets: Option<Arc<metapb::Buckets>>,
}

impl Eq for RegionLocation {}

// go: client-go locate.RPCContext.String L3
/// The part of client-go `tikv.RPCContext` a coprocessor caller reads.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CopRpcContext {
    pub ver_id: RegionVerId,
    pub peer: metapb::Peer,
    pub store_id: u64,
    /// `Store.EstimatedWaitTime()`: always zero (no load-based replica selection here).
    pub store_estimated_wait_time: Duration,
    /// `Addr`: the TiKV store's network address (`metapb::Store::address`).
    pub addr: String,
}

/// What [`CopSender::send`] got: client-go returns `(resp, rpcCtx, storeAddr, err)`.
#[derive(Clone, Debug, Default)]
pub struct CopSendResult {
    /// The response; its `region_error` is set when the caller must re-split.
    pub resp: coprocessor::Response,
    /// The context of the last attempt (`None` when no store was reached or all replicas exhausted).
    pub rpc_ctx: Option<CopRpcContext>,
}

/// Per-request options for [`CopSender::send_with_options`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CopSendOptions {
    /// Optional override for replica-read routing (falls back to [`CopSender::replica_read`] when `None`).
    pub replica_read: Option<ReplicaRead>,
    /// Optional per-request override for [`RpcTargetObserver`](crate::RpcTargetObserver)
    /// (falls back to [`CopSender::rpc_target_observer`] when `None`).
    pub rpc_target_observer: Option<crate::RpcTargetObserver>,
    /// Optional per-request override for [`RpcTraceObserver`](crate::RpcTraceObserver)
    /// (falls back to [`CopSender::rpc_trace_observer`] when `None`).
    pub rpc_trace_observer: Option<crate::RpcTraceObserver>,
    /// Optional per-request override for [`SourceStmtInfo`](crate::SourceStmtInfo)
    /// (falls back to [`CopSender::source_stmt`] when `None`).
    pub source_stmt: Option<crate::SourceStmtInfo>,
}

impl CopSendOptions {
    /// Create a default [`CopSendOptions`] (`replica_read = None`, inheriting the sender's policy).
    pub fn new() -> Self {
        Self::default()
    }

    /// Override the replica-read routing policy for this coprocessor RPC.
    #[must_use]
    pub fn replica_read(mut self, replica_read: ReplicaRead) -> Self {
        self.replica_read = Some(replica_read);
        self
    }

    /// Override the per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver) for this
    /// coprocessor RPC.
    #[must_use]
    pub fn rpc_target_observer(mut self, observer: Option<crate::RpcTargetObserver>) -> Self {
        self.rpc_target_observer = observer;
        self
    }

    /// Override the per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver) for this
    /// coprocessor RPC.
    #[must_use]
    pub fn rpc_trace_observer(mut self, observer: Option<crate::RpcTraceObserver>) -> Self {
        self.rpc_trace_observer = observer;
        self
    }

    /// Override [`SourceStmtInfo`](crate::SourceStmtInfo) for this coprocessor RPC.
    #[must_use]
    pub fn source_stmt(mut self, info: Option<crate::SourceStmtInfo>) -> Self {
        self.source_stmt = info;
        self
    }
}

// go: client-go tikvrpc.Request.EnableStaleWithMixedReplicaRead L2
// go: client-go tikvrpc.Request.DisableStaleReadMeetLock L2
/// The stale-read setting of one coprocessor request, as TiDB's `copIteratorWorker` applies it
/// (`store/copr/coprocessor.go:1375-1379`): `if task.meetLockFallback {
/// req.DisableStaleReadMeetLock() } else if worker.req.IsStaleness {
/// req.EnableStaleWithMixedReplicaRead() }`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CopStaleRead {
    /// Not a stale read: the request goes out as [`CopSender::send_with_options`] sends it.
    #[default]
    Off,
    /// `EnableStaleWithMixedReplicaRead`: replica selection in client-go's stale-read mode
    /// (`Mixed` over all peers, learners included, keeping the `match_labels` of the replica
    /// read policy). The first attempt is sent with `stale_read = true` (or as a replica read to
    /// a follower whose labels do not match); after `DataIsNotReady` the leader is tried with a
    /// plain leader read; later attempts are replica reads.
    StaleWithMixed,
    /// `DisableStaleReadMeetLock`: a stale read that met a lock retries as a leader read
    /// (`ReplicaRead::leader()`, `stale_read = false`).
    MeetLockFallback,
}

/// Sends coprocessor RPCs region by region at a snapshot's timestamp (see the module docs).
pub struct CopSender<PdC: PdClient = PdRpcClient> {
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    timestamp: Timestamp,
    lock_hints: ReadLockHints,
    replica_read: ReplicaRead,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
}

impl<PdC: PdClient> Clone for CopSender<PdC> {
    fn clone(&self) -> Self {
        CopSender {
            pd_client: self.pd_client.clone(),
            keyspace: self.keyspace,
            timestamp: self.timestamp.clone(),
            lock_hints: self.lock_hints.clone(),
            replica_read: self.replica_read.clone(),
            rpc_target_observer: self.rpc_target_observer.clone(),
            rpc_trace_observer: self.rpc_trace_observer.clone(),
            source_stmt: self.source_stmt.clone(),
        }
    }
}

// go: client-go tikvrpc.GenRegionErrorResp L3
/// `genRegionErrorResp`: the response the caller sees when the region is gone from the cache
/// or all replicas in the selector round exhausted without a usable region error.
fn epoch_not_match_resp() -> coprocessor::Response {
    coprocessor::Response {
        region_error: Some(Box::new(errorpb::Error {
            message: "region epoch is ahead of tikv or the region is not in the cache".into(),
            epoch_not_match: Some(errorpb::EpochNotMatch::default()),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// Decode API v2 keyspace-prefixed fields of an incoming `coprocessor::Response`
/// (`client-go` `internal/apicodec/codec_v2.go:572-585`): `region_error`, `locked`, and `range`.
///
/// Called at the return boundary of [`CopSender::send_with_options`] so internal `RegionCache`
/// updates (`on_region_epoch_not_match`) continue operating on raw physical region keys.
fn decode_cop_response(resp: &mut coprocessor::Response, keyspace: Keyspace) -> Result<()> {
    if !matches!(keyspace, Keyspace::Enable { .. }) {
        return Ok(());
    }
    if let Some(region_err) = resp.region_error.as_mut() {
        decode_region_error_checked(region_err, keyspace, KeyMode::Txn)?;
    }
    if let Some(lock) = resp.locked.as_mut() {
        decode_lock_info_checked(lock, keyspace, KeyMode::Txn)?;
    }
    if let Some(range) = resp.range.as_mut() {
        decode_cop_range(range, keyspace, KeyMode::Txn)?;
    }
    Ok(())
}

enum RoundOutcome {
    RetryNextRound,
    Done(Box<CopSendResult>),
}

enum RegionErrOutcome {
    ContinueRound,
    RetryNextRound,
    Done(Box<CopSendResult>),
}

struct ExhaustedRoundState {
    followers_only: bool,
    last_map_error: Option<Error>,
    last_routing_error: Option<Error>,
    invalidate_region: bool,
    saw_fallback_not_leader: bool,
    last_server_busy: Option<(Box<errorpb::Error>, SelectedReplica)>,
}

impl<PdC: PdClient> CopSender<PdC> {
    pub(crate) fn new(
        pd_client: Arc<PdC>,
        keyspace: Keyspace,
        timestamp: Timestamp,
    ) -> Result<Self> {
        let lock_hints = ReadLockHints::new(timestamp.version());
        Ok(CopSender {
            pd_client,
            keyspace,
            timestamp,
            lock_hints,
            replica_read: ReplicaRead::leader(),
            rpc_target_observer: None,
            rpc_trace_observer: None,
            source_stmt: None,
        })
    }

    /// Configure the default replica-read routing policy used by [`CopSender::send`].
    #[must_use]
    pub fn with_replica_read(mut self, replica_read: ReplicaRead) -> Self {
        self.replica_read = replica_read;
        self
    }

    /// Configure the default per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver) invoked
    /// with the target store address immediately before each coprocessor RPC attempt.
    #[must_use]
    pub fn with_rpc_target_observer(mut self, observer: Option<crate::RpcTargetObserver>) -> Self {
        self.rpc_target_observer = observer;
        self
    }

    /// Update the default per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver).
    pub fn set_rpc_target_observer(&mut self, observer: Option<crate::RpcTargetObserver>) {
        self.rpc_target_observer = observer;
    }

    /// Return the default [`RpcTargetObserver`](crate::RpcTargetObserver), if any.
    pub fn rpc_target_observer(&self) -> Option<&crate::RpcTargetObserver> {
        self.rpc_target_observer.as_ref()
    }

    /// Configure the default per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver) invoked
    /// with [`RpcTraceEvent`](crate::RpcTraceEvent) after each coprocessor RPC attempt completes.
    #[must_use]
    pub fn with_rpc_trace_observer(mut self, observer: Option<crate::RpcTraceObserver>) -> Self {
        self.rpc_trace_observer = observer;
        self
    }

    /// Update the default per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver).
    pub fn set_rpc_trace_observer(&mut self, observer: Option<crate::RpcTraceObserver>) {
        self.rpc_trace_observer = observer;
    }

    /// Return the default [`RpcTraceObserver`](crate::RpcTraceObserver), if any.
    pub fn rpc_trace_observer(&self) -> Option<&crate::RpcTraceObserver> {
        self.rpc_trace_observer.as_ref()
    }

    /// Configure the default [`SourceStmtInfo`](crate::SourceStmtInfo) injected into
    /// `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` on coprocessor RPCs.
    #[must_use]
    pub fn with_source_stmt(mut self, info: Option<crate::SourceStmtInfo>) -> Self {
        self.source_stmt = info;
        self
    }

    /// Update the default [`SourceStmtInfo`](crate::SourceStmtInfo).
    pub fn set_source_stmt(&mut self, info: Option<crate::SourceStmtInfo>) {
        self.source_stmt = info;
    }

    /// Return the default [`SourceStmtInfo`](crate::SourceStmtInfo), if any.
    pub fn source_stmt(&self) -> Option<&crate::SourceStmtInfo> {
        self.source_stmt.as_ref()
    }

    /// Update the default replica-read routing policy used by [`CopSender::send`].
    pub fn set_replica_read(&mut self, replica_read: ReplicaRead) {
        self.replica_read = replica_read;
    }

    /// Return the default replica-read routing policy configured on this sender.
    pub fn replica_read(&self) -> &ReplicaRead {
        &self.replica_read
    }

    /// The read timestamp.
    pub fn start_ts(&self) -> u64 {
        self.timestamp.version()
    }

    /// The lock hints shared by all RPCs of this sender (TiDB `copIterator.resolvedLocks` /
    /// `committedLocks`).
    pub fn lock_hints(&self) -> &ReadLockHints {
        &self.lock_hints
    }

    /// client-go `RegionCache.BatchLocateKeyRanges`: the regions `ranges` cover, in key order,
    /// each once. For each range: the region holding its start key, then the following ones
    /// until a region contains the end key by end (an empty end key: to the last region).
    /// `ranges` are borrowed `(start, end)` pairs (e.g. `(&[u8], &[u8])` or `(Vec<u8>, Vec<u8>)`).
    // go: client-go locate.RegionCache.BatchLocateKeyRanges L2
    pub async fn locate_key_ranges<K: AsRef<[u8]> + Sync>(
        &self,
        bo: &mut Backoff,
        ranges: &[(K, K)],
    ) -> Result<Vec<RegionLocation>> {
        self.locate_key_ranges_with_options(bo, ranges, false).await
    }

    /// [`CopSender::locate_key_ranges`] with client-go's `WithNeedBuckets()` when
    /// `need_buckets`: regions loaded from PD carry their buckets.
    // go: client-go locate.WithNeedBuckets L2
    pub async fn locate_key_ranges_with_options<K: AsRef<[u8]> + Sync>(
        &self,
        bo: &mut Backoff,
        ranges: &[(K, K)],
        need_buckets: bool,
    ) -> Result<Vec<RegionLocation>> {
        let regions = if matches!(self.keyspace, Keyspace::Enable { .. }) {
            let encoded_ranges: Vec<(Vec<u8>, Vec<u8>)> = ranges
                .iter()
                .map(|(start, end)| {
                    encode_range_bytes(start.as_ref(), end.as_ref(), self.keyspace, KeyMode::Txn)
                })
                .collect();
            self.pd_client
                .batch_locate_key_ranges_with_options(bo, &encoded_ranges, need_buckets)
                .await?
        } else {
            self.pd_client
                .batch_locate_key_ranges_with_options(bo, ranges, need_buckets)
                .await?
        };
        self.to_locations(regions)
    }

    /// client-go `RegionCache.LoadRegionsInKeyRange(bo, startKey, endKey)`: every region
    /// overlapping `[start_key, end_key)` (an empty `end_key` is `+inf`), in key order, listed
    /// from PD rather than the region cache (the regions are cached too). Opt-in: nothing else
    /// calls it. TiDB's TABLESAMPLE region sampler splits a table range by these boundaries.
    // go: client-go locate.RegionCache.LoadRegionsInKeyRange L2 (keyspace-encoded keys)
    pub async fn load_regions_in_key_range(
        &self,
        bo: &mut Backoff,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Result<Vec<RegionLocation>> {
        let (start, end) = if matches!(self.keyspace, Keyspace::Enable { .. }) {
            encode_range_bytes(start_key, end_key, self.keyspace, KeyMode::Txn)
        } else {
            (start_key.to_vec(), end_key.to_vec())
        };
        let regions = self
            .pd_client
            .load_regions_in_key_range(bo, start, end)
            .await?;
        self.to_locations(regions)
    }

    /// The decoded locations of `regions` (keys without the keyspace prefix).
    fn to_locations(
        &self,
        regions: Vec<crate::region::RegionWithLeader>,
    ) -> Result<Vec<RegionLocation>> {
        regions
            .into_iter()
            .map(|mut region| {
                let ver_id = region.ver_id();
                let (start_key, end_key) = decode_range_checked(
                    &region.region.start_key,
                    &region.region.end_key,
                    self.keyspace,
                    KeyMode::Txn,
                )?;
                let buckets = match region.buckets.take() {
                    Some(buckets) if matches!(self.keyspace, Keyspace::Enable { .. }) => {
                        let mut decoded = (*buckets).clone();
                        decoded.keys =
                            decode_bucket_keys(&decoded.keys, self.keyspace, KeyMode::Txn);
                        Some(Arc::new(decoded))
                    }
                    buckets => buckets,
                };
                Ok(RegionLocation {
                    ver_id,
                    start_key,
                    end_key,
                    buckets,
                })
            })
            .collect()
    }

    /// client-go `RegionCache.UpdateBucketsIfNeeded`: when TiKV's `latest_buckets_version`
    /// is newer than the buckets cached for `ver_id`, reload the region from PD in the
    /// background (TiDB `handleCopResponse`).
    // go: client-go locate.RegionCache.UpdateBucketsIfNeeded L2
    pub async fn update_buckets_if_needed(&self, ver_id: &RegionVerId, latest_buckets_ver: u64) {
        self.pd_client
            .update_buckets_if_needed(ver_id, latest_buckets_ver)
            .await
    }

    /// client-go `RegionCache.GetTiKVRPCContext` (`internal/locate/region_cache.go:915-1001`) for
    /// a leader read: reads only the local region cache (`GetCachedRegionWithRLock`,
    /// `internal/locate/region_cache.go:916,2549-2554`) and returns `Ok(None)` when the cache no
    /// longer has this epoch of the region or it has no leader, without querying PD by region ID.
    pub async fn rpc_context(&self, ver_id: &RegionVerId) -> Result<Option<CopRpcContext>> {
        let Some(region) = self.pd_client.cached_region_for_ver_id(ver_id).await? else {
            return Ok(None);
        };
        let Some(leader) = region.leader.clone() else {
            return Ok(None);
        };
        let addr = self.pd_client.store_address(leader.store_id).await?;
        Ok(Some(CopRpcContext {
            ver_id: ver_id.clone(),
            store_id: leader.store_id,
            peer: leader,
            store_estimated_wait_time: Duration::ZERO,
            addr,
        }))
    }

    /// Backs off `t` on `bo`, or returns `error` wrapped as the budget's exhaustion.
    async fn backoff(bo: &mut Backoff, t: BackoffType, error: Error) -> Result<()> {
        bo.backoff(t, error).await
    }

    fn liveness(&self, store_id: StoreId) -> Liveness {
        self.pd_client
            .store_liveness()
            .map_or(Liveness::Reachable, |l| l.get(store_id))
    }

    /// One coprocessor request to region `ver_id` with `SendReqCtx` semantics (module docs).
    /// `req.context` may carry the caller's fields (isolation level, priority, ...); the
    /// region, epoch, peer, `replica_read`, `stale_read = false`, and lock hints are set per
    /// target attempt. `timeout` is the RPC timeout; a `max_execution_duration_ms` (or `timeout`)
    /// below `READ_TIMEOUT_SHORT` (30 s) enables immediate short-timeout failover across replicas
    /// before returning a pseudo `EpochNotMatch` for an outer default-timeout retry.
    pub fn send<'a>(
        &'a self,
        bo: &'a mut Backoff,
        ver_id: &'a RegionVerId,
        req: coprocessor::Request,
        timeout: Duration,
    ) -> impl Future<Output = Result<CopSendResult>> + 'a {
        self.send_with_stale_read(
            bo,
            ver_id,
            req,
            timeout,
            CopSendOptions::default(),
            CopStaleRead::Off,
        )
    }

    /// Same as [`CopSender::send`], with per-request [`CopSendOptions`] overrides (e.g.
    /// per-query `ReplicaRead` policy).
    ///
    /// Not an `async fn` on purpose: it returns [`CopSender::send_with_stale_read`]'s future
    /// itself. An `async fn` wrapper keeps its own copy of the arguments (the ~750-byte
    /// `coprocessor::Request` among them) next to the inner future for its whole life, which
    /// made this future ~800 bytes larger than the one it wraps.
    pub fn send_with_options<'a>(
        &'a self,
        bo: &'a mut Backoff,
        ver_id: &'a RegionVerId,
        req: coprocessor::Request,
        timeout: Duration,
        options: CopSendOptions,
    ) -> impl Future<Output = Result<CopSendResult>> + 'a {
        self.send_with_stale_read(bo, ver_id, req, timeout, options, CopStaleRead::Off)
    }

    /// Same as [`CopSender::send_with_options`], with the request's stale-read setting
    /// ([`CopStaleRead`]). With [`CopStaleRead::Off`] it is exactly `send_with_options`.
    pub async fn send_with_stale_read(
        &self,
        bo: &mut Backoff,
        ver_id: &RegionVerId,
        mut req: coprocessor::Request,
        timeout: Duration,
        options: CopSendOptions,
        stale_read: CopStaleRead,
    ) -> Result<CopSendResult> {
        if bo.txn_start_ts().is_none() {
            bo.set_txn_start_ts(self.timestamp.version());
        }
        {
            let ctx = req.context.get_or_insert_with(Default::default);
            ctx.api_version = self.keyspace.api_version().into();
            if let Keyspace::Enable { keyspace_id } = self.keyspace {
                ctx.keyspace_id = keyspace_id;
            }
            if let Some(info) = options.source_stmt.as_ref().or(self.source_stmt.as_ref()) {
                let src = ctx.source_stmt.get_or_insert_with(Default::default);
                src.connection_id = info.connection_id;
                src.session_alias = info.session_alias.clone();
            }
        }
        // Encode outgoing coprocessor ranges & store-batch tasks once before retries
        // (`client-go` `internal/apicodec/codec_v2.go:272-281`).
        encode_cop_ranges(&mut req.ranges, self.keyspace, KeyMode::Txn);
        encode_store_batch_tasks(&mut req.tasks, self.keyspace, KeyMode::Txn);

        let mut replica_read = options
            .replica_read
            .unwrap_or_else(|| self.replica_read.clone());
        if stale_read == CopStaleRead::MeetLockFallback {
            replica_read.kind = crate::request::replica::ReplicaReadType::Leader;
        }
        let initial_ctx_deadline_ms = req
            .context
            .as_ref()
            .map_or(0, |ctx| ctx.max_execution_duration_ms);
        let effective_timeout = if initial_ctx_deadline_ms > 0 {
            Duration::from_millis(initial_ctx_deadline_ms)
        } else {
            timeout
        };
        let short_read_timeout =
            !effective_timeout.is_zero() && effective_timeout < crate::store::READ_TIMEOUT_SHORT;

        // Mirrors client-go `newReplicaSelector` -> `GetCachedRegionWithRLock`
        // (`internal/locate/replica_selector.go:44-50`): never query PD by region ID on a
        // cache miss (a merged-away region no longer exists in PD). Return a pseudo
        // `EpochNotMatch` so the caller re-locates by key range and retries.
        let Some(region) = self.pd_client.cached_region_for_ver_id(ver_id).await? else {
            return Ok(CopSendResult {
                resp: epoch_not_match_resp(),
                rpc_ctx: None,
            });
        };
        let mut selector = ReplicaSelector::new_with_stale_read(
            region,
            true,
            replica_read.clone(),
            // TiDB builds a new `req` per cop task attempt (`handleTaskOnce`,
            // pkg/store/copr/coprocessor.go:1375-1379): a re-split task is a stale read again
            // unless it met a lock, so the stale mode comes from the caller, not from an earlier
            // `send_with_stale_read`.
            if stale_read == CopStaleRead::StaleWithMixed {
                StaleSelect::Stale
            } else {
                StaleSelect::Off
            },
        );
        load_selector_store_labels(&*self.pd_client, &mut selector).await;
        let mut send_times = 0usize;
        let mut request_source = RequestSourceState::default();
        // Every attempt starts from the caller's context; the rest of `req` (the ranges, often
        // thousands) moves into each attempt's RPC and back instead of being copied.
        let base_ctx = req.context.clone();

        let rpc_target_observer = options
            .rpc_target_observer
            .as_ref()
            .or(self.rpc_target_observer.as_ref());
        let rpc_trace_observer = options
            .rpc_trace_observer
            .as_ref()
            .or(self.rpc_trace_observer.as_ref());
        let trace_send_seq = if rpc_trace_observer.is_some() {
            crate::util::exec_details::next_rpc_trace_send_seq()
        } else {
            0
        };

        loop {
            match self
                .execute_round(
                    bo,
                    ver_id,
                    &mut req,
                    &base_ctx,
                    timeout,
                    short_read_timeout,
                    &replica_read,
                    &mut selector,
                    &mut send_times,
                    &mut request_source,
                    rpc_target_observer,
                    rpc_trace_observer,
                    trace_send_seq,
                )
                .await?
            {
                RoundOutcome::Done(mut result) => {
                    decode_cop_response(&mut result.resp, self.keyspace)?;
                    return Ok(*result);
                }
                RoundOutcome::RetryNextRound => {}
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_round(
        &self,
        bo: &mut Backoff,
        ver_id: &RegionVerId,
        req: &mut coprocessor::Request,
        base_ctx: &Option<kvrpcpb::Context>,
        timeout: Duration,
        short_read_timeout: bool,
        replica_read: &ReplicaRead,
        selector: &mut ReplicaSelector,
        send_times: &mut usize,
        request_source: &mut RequestSourceState,
        rpc_target_observer: Option<&crate::RpcTargetObserver>,
        rpc_trace_observer: Option<&crate::RpcTraceObserver>,
        trace_send_seq: u64,
    ) -> Result<RoundOutcome> {
        let region = selector.region().clone();
        let followers_only = selector.begin_round();
        let mut last_map_error: Option<Error> = None;
        let mut last_routing_error: Option<Error> = None;
        let mut invalidate_region = false;
        let mut saw_fallback_not_leader = false;
        let mut last_server_busy: Option<(Box<errorpb::Error>, SelectedReplica)> = None;

        while let Some(target) = selector.next(|store_id| self.liveness(store_id)) {
            assert!(
                !target.replica_read || selector.is_read_req(),
                "replica_read must only be enabled for coprocessor reads"
            );
            let mut candidate_region = region.clone();
            candidate_region.leader = Some(target.peer.clone());

            let region_store = match self
                .pd_client
                .clone()
                .map_region_to_store(candidate_region)
                .await
            {
                Ok(rs) => rs,
                Err(e) => {
                    if is_grpc_error(&e) {
                        check_store_liveness(&self.pd_client, target.peer.store_id).await;
                    }
                    self.pd_client
                        .invalidate_store_cache(target.peer.store_id)
                        .await;
                    last_map_error = Some(e);
                    continue;
                }
            };

            let rpc_ctx = Some(CopRpcContext {
                ver_id: ver_id.clone(),
                store_id: target.peer.store_id,
                peer: target.peer.clone(),
                store_estimated_wait_time: Duration::ZERO,
                // go: client-go locate.RegionRequestSender.GetStoreAddr L3
                addr: region_store.store_address().to_owned(),
            });

            // go: client-go locate.RegionRequestSender.trySend L2
            let _store_token = match self.pd_client.store_limiter() {
                Some(limiter) if target.peer.store_id != 0 => limiter
                    .acquire_if_enabled(target.peer.store_id, region_store.store_address())?,
                _ => None,
            };

            // Same request as a fresh copy of the caller's: the context is the only part an
            // attempt changes.
            let mut rpc = CoprocessorRpc {
                inner: std::mem::take(req),
                timeout,
            };
            rpc.inner.context.clone_from(base_ctx);
            rpc.set_target(&region, &target.peer, target.replica_read);
            if target.stale_read {
                rpc.set_stale_read(true);
            }
            selector.record_sent();
            if *send_times > 0 {
                // go: client-go locate.RegionRequestSender.SendReqCtx L2
                // Mirrors `internal/locate/region_request.go:937-939` (`sendTimes > 0`).
                rpc.set_is_retry_request(true);
            }
            *send_times += 1;
            // go: client-go locate.RegionRequestSender.SendReqCtx L2
            // `region_request.go:990-992`.
            rpc.patch_request_source(request_source, is_leader_peer(&region, &target.peer));
            if let Some((resolved, committed)) = self.lock_hints.get_all() {
                rpc.set_lock_hints(resolved, committed);
            }
            let mut rc_active: Option<Arc<crate::ResourceGroupController>> = None;
            let mut ru_details: Option<Arc<crate::RuDetails>> = None;
            if let Some(controller) = self.pd_client.resource_control() {
                let (rg_name, req_source) = {
                    let ctx = rpc.kvrpc_context();
                    (
                        ctx.and_then(|c| c.resource_control_context.as_ref())
                            .map_or("", |rc| rc.resource_group_name.as_str())
                            .to_owned(),
                        ctx.map_or("", |c| c.request_source.as_str()).to_owned(),
                    )
                };
                match controller
                    .on_request(&rg_name, &req_source, false, 0, 1)
                    .await
                {
                    Ok(Some((consumption, priority))) => {
                        rpc.set_override_priority_if_unset(u64::from(priority));
                        let details = crate::resource_control::current_ru_details();
                        if let Some(d) = &details {
                            d.update(&consumption, Duration::ZERO);
                        }
                        ru_details = details;
                        rc_active = Some(controller);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        *req = rpc.inner;
                        return Err(err);
                    }
                }
            }
            if let Some(observer) = rpc_target_observer {
                observer.observe(region_store.store_address());
            }
            let stats = tikv_stats(rpc.label());
            let attempt_start = tokio::time::Instant::now();
            let (dispatched, trace_timing) = if rpc_trace_observer.is_some() {
                let wall_start = std::time::SystemTime::now();
                let (res, batch_receive) = crate::util::exec_details::capture_batch_receive(
                    region_store.client.dispatch(&rpc),
                )
                .await;
                (
                    res,
                    Some((wall_start, attempt_start.elapsed(), batch_receive)),
                )
            } else {
                (region_store.client.dispatch(&rpc).await, None)
            };
            drop(_store_token);
            *req = rpc.inner;
            let result: Result<coprocessor::Response> = stats.done(dispatched).map(|resp| {
                *resp
                    .downcast()
                    .expect("Downcast failed: request and response type mismatch")
            });
            if let (Some(controller), Ok(resp)) = (rc_active, &result) {
                let (read_bytes, kv_cpu) = crate::resource_control::extract_response_info(resp);
                let consumption = controller.on_response(false, read_bytes, kv_cpu);
                if let Some(d) = &ru_details {
                    d.update(&consumption, Duration::ZERO);
                }
            }
            selector.record_attempt_duration(attempt_start.elapsed());
            if let (Some(observer), Some((start, duration, batch_receive))) =
                (rpc_trace_observer, trace_timing)
            {
                let event = crate::RpcTraceEvent {
                    send_seq: trace_send_seq,
                    attempt: send_times.saturating_sub(1) as u32,
                    region_id: ver_id.id,
                    store_addr: region_store.store_address().to_owned(),
                    cmd_type: "Cop",
                    start,
                    duration,
                    exec_details_v2: result
                        .as_ref()
                        .ok()
                        .and_then(|resp| resp.exec_details_v2.as_deref().cloned()),
                    batch_receive,
                };
                observer.observe(&event);
            }

            let mut resp = match result {
                Ok(resp) => resp,
                Err(e) if is_grpc_error(&e) => {
                    debug!(region:? = ver_id, error:? = e; "cop send: grpc error");
                    match grpc_error_action(&e) {
                        GrpcErrorAction::TryNextPeerAndInvalidate => {
                            check_store_liveness(&self.pd_client, target.peer.store_id).await;
                            self.pd_client
                                .invalidate_store_cache(target.peer.store_id)
                                .await;
                            invalidate_region = true;
                            last_routing_error = Some(e);
                        }
                        GrpcErrorAction::TryNextPeer => {
                            if short_read_timeout && is_grpc_deadline_exceeded(&e) {
                                selector.on_read_timeout();
                                continue;
                            }
                            last_routing_error = Some(e);
                        }
                        GrpcErrorAction::Return => return Err(e),
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };

            if let Some(region_error) = resp.region_error.take() {
                debug!(region:? = ver_id, error:? = region_error; "cop send: region error");
                if short_read_timeout && is_deadline_exceeded_server_is_busy(Some(&region_error)) {
                    metrics::region_error(&region_error, target.peer.store_id);
                    selector.on_read_timeout();
                    continue;
                }
                match self
                    .handle_cop_region_error(
                        bo,
                        ver_id,
                        followers_only,
                        replica_read,
                        selector,
                        target,
                        region_store,
                        resp,
                        rpc_ctx,
                        region_error,
                        &mut saw_fallback_not_leader,
                        &mut last_server_busy,
                    )
                    .await?
                {
                    RegionErrOutcome::ContinueRound => continue,
                    RegionErrOutcome::RetryNextRound => return Ok(RoundOutcome::RetryNextRound),
                    RegionErrOutcome::Done(res) => return Ok(RoundOutcome::Done(res)),
                }
            }

            if target.is_fallback && !target.replica_read && !target.stale_read {
                // Only non-replica-read responses prove the peer took a leader request
                // (`onSendSuccess`); follower reads (`replica_read = true`) never overwrite the
                // cached region leader.
                let _ = self
                    .pd_client
                    .update_leader(ver_id.clone(), target.peer.clone())
                    .await;
            }
            return Ok(RoundOutcome::Done(Box::new(CopSendResult {
                resp,
                rpc_ctx,
            })));
        }

        self.finish_exhausted_round(
            bo,
            ver_id,
            selector,
            ExhaustedRoundState {
                followers_only,
                last_map_error,
                last_routing_error,
                invalidate_region,
                saw_fallback_not_leader,
                last_server_busy,
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    // go: client-go locate.RegionRequestSender.onRegionError L2
    async fn handle_cop_region_error(
        &self,
        bo: &mut Backoff,
        ver_id: &RegionVerId,
        followers_only: bool,
        replica_read: &ReplicaRead,
        selector: &mut ReplicaSelector,
        target: SelectedReplica,
        region_store: RegionStore,
        mut resp: coprocessor::Response,
        rpc_ctx: Option<CopRpcContext>,
        region_error: Box<errorpb::Error>,
        saw_fallback_not_leader: &mut bool,
        last_server_busy: &mut Option<(Box<errorpb::Error>, SelectedReplica)>,
    ) -> Result<RegionErrOutcome> {
        if let Some(not_leader) = region_error.not_leader.as_ref() {
            let hint = not_leader.leader.clone();
            selector.on_not_leader();

            if selector.is_non_leader_mode() {
                if let Some(leader_peer) = hint {
                    if !selector.contains_peer(&leader_peer) {
                        metrics::region_error(&region_error, target.peer.store_id);
                        self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                        resp.region_error = Some(region_error);
                        return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                            resp,
                            rpc_ctx,
                        })));
                    }
                    if selector.can_switch_to_leader_hint(&leader_peer, |s| self.liveness(s)) {
                        let _ = self
                            .pd_client
                            .update_leader(ver_id.clone(), leader_peer.clone())
                            .await;
                        selector.switch_to_leader_mode_with_hint(&leader_peer);
                        return Ok(RegionErrOutcome::ContinueRound);
                    }
                }
                metrics::region_error(&region_error, target.peer.store_id);
                if selector.has_untried_candidate(|s| self.liveness(s)) {
                    Self::backoff(
                        bo,
                        BackoffType::RegionScheduling,
                        Error::RegionError(region_error),
                    )
                    .await?;
                    return Ok(RegionErrOutcome::ContinueRound);
                }
                if !selector.has_deadline_error() {
                    self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                }
                return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                    resp: epoch_not_match_resp(),
                    rpc_ctx: None,
                })));
            }

            if target.is_fallback {
                if !followers_only && target.replica_read {
                    if let Some(leader_peer) = hint {
                        if !selector.contains_peer(&leader_peer) {
                            metrics::region_error(&region_error, target.peer.store_id);
                            self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                            resp.region_error = Some(region_error);
                            return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                                resp,
                                rpc_ctx,
                            })));
                        }
                        if selector.can_switch_to_leader_hint(&leader_peer, |s| self.liveness(s)) {
                            let _ = self
                                .pd_client
                                .update_leader(ver_id.clone(), leader_peer.clone())
                                .await;
                            selector.switch_to_leader_mode_with_hint(&leader_peer);
                            return Ok(RegionErrOutcome::ContinueRound);
                        }
                    }
                }
                *saw_fallback_not_leader = true;
                return Ok(RegionErrOutcome::ContinueRound);
            }

            // Leader itself answered NotLeader.
            if let Some(leader_peer) = hint {
                if !selector.contains_peer(&leader_peer) {
                    metrics::region_error(&region_error, target.peer.store_id);
                    self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                    resp.region_error = Some(region_error);
                    return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                        resp,
                        rpc_ctx,
                    })));
                }
                if selector.can_switch_to_leader_hint(&leader_peer, |s| self.liveness(s)) {
                    let _ = self
                        .pd_client
                        .update_leader(ver_id.clone(), leader_peer.clone())
                        .await;
                    selector.switch_to_leader_mode_with_hint(&leader_peer);
                    return Ok(RegionErrOutcome::ContinueRound);
                }
            }
            metrics::region_error(&region_error, target.peer.store_id);
            if selector.has_untried_candidate(|s| self.liveness(s)) {
                Self::backoff(
                    bo,
                    BackoffType::RegionScheduling,
                    Error::RegionError(region_error),
                )
                .await?;
                return Ok(RegionErrOutcome::ContinueRound);
            }
            self.pd_client.invalidate_region_cache(ver_id.clone()).await;
            return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                resp: epoch_not_match_resp(),
                rpc_ctx: None,
            })));
        }

        if selector.is_non_leader_mode()
            && target.is_fallback
            && region_error.region_not_found.is_some()
            && selector.can_retry_leader_on_follower_error(|s| self.liveness(s))
        {
            // Follower has not created the region yet (e.g. after split): hard-invalidate
            // immediately so concurrent and subsequent requests stop targeting it, while retrying
            // the cached leader once on the existing route with `replica_read = false` and 0 sleeps.
            metrics::region_error(&region_error, target.peer.store_id);
            self.pd_client.invalidate_region_cache(ver_id.clone()).await;
            selector.switch_to_leader_mode();
            return Ok(RegionErrOutcome::ContinueRound);
        }

        if target.is_fallback
            && target.replica_read
            && !selector.leader_has_deadline()
            && region_error.flashback_in_progress.is_some()
            && selector.can_retry_leader_on_flashback(|s| self.liveness(s))
        {
            metrics::region_error(&region_error, target.peer.store_id);
            selector.switch_to_leader_mode();
            return Ok(RegionErrOutcome::ContinueRound);
        }

        if let Some(server_is_busy) = region_error.server_is_busy.as_ref() {
            let wait_ms = server_is_busy.estimated_wait_ms;
            selector.on_server_is_busy(wait_ms);
            if target.is_fallback || selector.is_non_leader_mode() {
                *last_server_busy = Some((region_error, target));
                return Ok(RegionErrOutcome::ContinueRound);
            }
            metrics::region_error(&region_error, target.peer.store_id);
            Self::backoff(
                bo,
                BackoffType::ServerBusy,
                Error::RegionError(region_error),
            )
            .await?;
            if wait_ms > 0 {
                let Some(fresh_region) = self.pd_client.cached_region_for_ver_id(ver_id).await?
                else {
                    return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                        resp: epoch_not_match_resp(),
                        rpc_ctx: None,
                    })));
                };
                if fresh_region.leader != selector.region().leader {
                    // Keeps the stale-read progress: client-go keeps one selector per
                    // `SendReqCtx` (internal/locate/region_request.go:833-838), so this is
                    // not a new first (stale) attempt.
                    selector.rebuild_for_region(fresh_region, replica_read.clone());
                    load_selector_store_labels(&*self.pd_client, selector).await;
                }
            }
            return Ok(RegionErrOutcome::RetryNextRound);
        }

        if let Some(epoch_not_match) = region_error.epoch_not_match.as_ref() {
            metrics::region_error(&region_error, target.peer.store_id);
            match on_region_epoch_not_match(
                self.pd_client.clone(),
                region_store,
                epoch_not_match.clone(),
            )
            .await?
            {
                EpochNotMatchOutcome::TikvBehind => {
                    Self::backoff(
                        bo,
                        BackoffType::RegionMiss,
                        Error::RegionError(region_error),
                    )
                    .await?;
                    return Ok(self.next_round_after_in_place_backoff(selector));
                }
                EpochNotMatchOutcome::Updated | EpochNotMatchOutcome::Invalidated => {
                    resp.region_error = Some(region_error);
                    return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                        resp,
                        rpc_ctx,
                    })));
                }
            }
        }

        if region_error.read_index_not_ready.is_some()
            || region_error.proposal_in_merging_mode.is_some()
            || region_error.region_not_initialized.is_some()
            || region_error.max_timestamp_not_synced.is_some()
            || region_error.disk_full.is_some()
        {
            let t = metrics::backoff_type_for_region_error(&region_error);
            let _ =
                handle_region_error(self.pd_client.clone(), &region_error, region_store).await?;
            Self::backoff(bo, t, Error::RegionError(region_error)).await?;
            return Ok(self.next_round_after_in_place_backoff(selector));
        }

        if region_error.stale_command.is_some() {
            // client-go `region_request.go:1969-1981`: with a replica selector active,
            // `StaleCommand` neither sleeps nor invalidates the cached region; retry in place via
            // `ReplicaSelector` (leader up to `MAX_REPLICA_ATTEMPT = 10` then voters in Leader
            // mode, or next untried peer in non-Leader modes), invalidating only if all
            // candidates exhaust in `finish_exhausted_round`.
            metrics::region_error(&region_error, target.peer.store_id);
            debug!(
                region:? = ver_id,
                store_id = target.peer.store_id;
                "tikv reports `StaleCommand`"
            );
            selector.on_stale_command();
            return Ok(RegionErrOutcome::ContinueRound);
        }

        if region_error.data_is_not_ready.is_some() {
            // client-go `region_request.go:2056-2070` & `replica_selector.go:326-335, 507-511`:
            // retry in-round with 0 ms backoff while bounded by `ReplicaSelector`, returning
            // pseudo `EpochNotMatch` via `finish_exhausted_round` if `DataIsNotReady` persists.
            metrics::region_error(&region_error, target.peer.store_id);
            debug!(
                region:? = ver_id,
                store_id = target.peer.store_id;
                "tikv reports `DataIsNotReady`"
            );
            selector.on_data_is_not_ready();
            return Ok(RegionErrOutcome::ContinueRound);
        }

        if region_error.recovery_in_progress.is_some() || region_error.is_witness.is_some() {
            // client-go `region_request.go:1848-1865`: invalidate region cache and back off
            // (`BoRegionRecoveryInProgress` / `BoIsWitness`) before returning `region_error`.
            let t = metrics::backoff_type_for_region_error(&region_error);
            let _ =
                handle_region_error(self.pd_client.clone(), &region_error, region_store).await?;
            Self::backoff(bo, t, Error::RegionError(region_error.clone())).await?;
            resp.region_error = Some(region_error);
            return Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
                resp,
                rpc_ctx,
            })));
        }

        let _ = handle_region_error(self.pd_client.clone(), &region_error, region_store).await?;
        resp.region_error = Some(region_error);
        Ok(RegionErrOutcome::Done(Box::new(CopSendResult {
            resp,
            rpc_ctx,
        })))
    }

    fn next_round_after_in_place_backoff(
        &self,
        selector: &mut ReplicaSelector,
    ) -> RegionErrOutcome {
        if selector.is_non_leader_mode()
            && !selector.has_deadline_error()
            && !selector.has_untried_candidate(|s| self.liveness(s))
        {
            selector.reset_round();
        }
        if selector.has_deadline_error() && !selector.has_untried_candidate(|s| self.liveness(s)) {
            return RegionErrOutcome::Done(Box::new(CopSendResult {
                resp: epoch_not_match_resp(),
                rpc_ctx: None,
            }));
        }
        RegionErrOutcome::RetryNextRound
    }

    async fn finish_exhausted_round(
        &self,
        bo: &mut Backoff,
        ver_id: &RegionVerId,
        selector: &mut ReplicaSelector,
        state: ExhaustedRoundState,
    ) -> Result<RoundOutcome> {
        let ExhaustedRoundState {
            followers_only,
            last_map_error,
            mut last_routing_error,
            invalidate_region,
            saw_fallback_not_leader,
            last_server_busy,
        } = state;

        debug!(
            region:? = ver_id,
            selector:% = selector;
            "cop replica selector exhausted candidates in round"
        );

        if invalidate_region {
            if let Some(error) = last_routing_error.take() {
                if followers_only {
                    Self::backoff(bo, BackoffType::TikvRpc, error).await?;
                    return Ok(RoundOutcome::RetryNextRound);
                }
                self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                Self::backoff(bo, BackoffType::TikvRpc, error).await?;
                return Ok(RoundOutcome::Done(Box::new(CopSendResult {
                    resp: epoch_not_match_resp(),
                    rpc_ctx: None,
                })));
            }
        }

        if saw_fallback_not_leader && !followers_only {
            if !selector.has_deadline_error() {
                self.pd_client.invalidate_region_cache(ver_id.clone()).await;
            }
            return Ok(RoundOutcome::Done(Box::new(CopSendResult {
                resp: epoch_not_match_resp(),
                rpc_ctx: None,
            })));
        }

        if let Some((region_error, target)) = last_server_busy {
            metrics::region_error(&region_error, target.peer.store_id);
            if selector.has_deadline_error() {
                Self::backoff(
                    bo,
                    BackoffType::ServerBusy,
                    Error::RegionError(region_error),
                )
                .await?;
                return Ok(RoundOutcome::Done(Box::new(CopSendResult {
                    resp: epoch_not_match_resp(),
                    rpc_ctx: None,
                })));
            }
            if selector.is_non_leader_mode() {
                selector.reset_round();
            }
            Self::backoff(
                bo,
                BackoffType::ServerBusy,
                Error::RegionError(region_error),
            )
            .await?;
            return Ok(RoundOutcome::RetryNextRound);
        }

        if let Some(error) = last_routing_error {
            Self::backoff(bo, BackoffType::TikvRpc, error).await?;
            if followers_only {
                return Ok(RoundOutcome::RetryNextRound);
            }
            return Ok(RoundOutcome::Done(Box::new(CopSendResult {
                resp: epoch_not_match_resp(),
                rpc_ctx: None,
            })));
        }

        if let Some(error) = last_map_error {
            if followers_only {
                Self::backoff(bo, BackoffType::TikvRpc, error).await?;
                return Ok(RoundOutcome::RetryNextRound);
            }
            if !selector.has_deadline_error() {
                self.pd_client.invalidate_region_cache(ver_id.clone()).await;
            }
            let t = if is_grpc_error(&error) {
                BackoffType::TikvRpc
            } else {
                BackoffType::RegionMiss
            };
            Self::backoff(bo, t, error).await?;
            return Ok(RoundOutcome::Done(Box::new(CopSendResult {
                resp: epoch_not_match_resp(),
                rpc_ctx: None,
            })));
        }

        if selector.has_deadline_error() {
            // Preserve the region cache and return a pseudo EpochNotMatch without sleeping here
            // (`hasDeadlineExceededError` / `IsFakeRegionError`), so the outer caller backs off
            // `BoRegionMiss` once and retries on the default timeout.
            return Ok(RoundOutcome::Done(Box::new(CopSendResult {
                resp: epoch_not_match_resp(),
                rpc_ctx: None,
            })));
        }

        if followers_only {
            return Ok(RoundOutcome::RetryNextRound);
        }

        self.pd_client.invalidate_region_cache(ver_id.clone()).await;
        Ok(RoundOutcome::Done(Box::new(CopSendResult {
            resp: epoch_not_match_resp(),
            rpc_ctx: None,
        })))
    }

    /// TiDB `copIteratorWorker.handleLockErr` minus the event callback: resolves `lock` for
    /// the read (a shared-lock wrapper through its members), records the lock hints, and
    /// waits for a live lock (`BackoffWithMaxSleepTxnLockFast(msBeforeExpired)`), all charged
    /// to `bo`.
    pub async fn resolve_lock(&self, bo: &mut Backoff, lock: kvrpcpb::LockInfo) -> Result<()> {
        if bo.txn_start_ts().is_none() {
            bo.set_txn_start_ts(self.timestamp.version());
        }
        let read = resolve_locks_for_read(
            expand_shared_lock(lock).encode_keyspace(self.keyspace, KeyMode::Txn),
            self.timestamp.clone(),
            self.pd_client.clone(),
            self.keyspace,
            false,
            bo.clone(),
            self.rpc_target_observer.clone(),
            self.rpc_trace_observer.clone(),
            self.source_stmt.clone(),
        )
        .await?;
        self.lock_hints.record(self.timestamp.version(), &read);
        if !read.live.is_empty() {
            let mut lock_backoff = LockBackoff::new(bo.clone());
            lock_backoff
                .wait_or_exhausted(read.ms_before_expired, self.pd_client.clone(), read.live)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    mod send_sequence;

    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use super::*;
    use crate::internal_err;
    use crate::mock::DeadLeaderFixture;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::Key;

    fn sender(pd: MockPdClient) -> CopSender<MockPdClient> {
        CopSender::new(Arc::new(pd), Keyspace::Disable, Timestamp::default()).unwrap()
    }

    fn pd(
        f: impl Fn(&coprocessor::Request) -> Result<Box<dyn Any>> + Send + Sync + 'static,
    ) -> MockPdClient {
        MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            f(req
                .downcast_ref::<coprocessor::Request>()
                .expect("cop request"))
        }))
    }

    fn ok(data: &str) -> Result<Box<dyn Any>> {
        Ok(Box::new(coprocessor::Response {
            data: data.as_bytes().to_vec(),
            ..Default::default()
        }))
    }

    fn region_err(e: errorpb::Error) -> Result<Box<dyn Any>> {
        Ok(Box::new(coprocessor::Response {
            region_error: Some(Box::new(e)),
            ..Default::default()
        }))
    }

    fn bo() -> Backoff {
        Backoff::time_budget(2000).start()
    }

    #[tokio::test]
    async fn test_send_success_sets_region_and_lock_hints() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen2 = seen.clone();
        let s = sender(pd(move |r| {
            let c = r.context.clone().unwrap();
            seen2
                .lock()
                .unwrap()
                .push((c.region_id, c.resolved_locks.clone()));
            ok("x")
        }));
        let region = MockPdClient::region1().ver_id();
        let res = s
            .send(
                &mut bo(),
                &region,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"x");
        assert!(res.resp.region_error.is_none());
        let ctx = res.rpc_ctx.unwrap();
        assert_eq!(ctx.ver_id, region);
        assert_eq!(ctx.store_id, 41);
        assert_eq!(ctx.addr, "store-41");
        assert_eq!(seen.lock().unwrap()[0], (region.id, vec![]));
    }

    #[tokio::test]
    async fn test_stale_epoch_returns_epoch_not_match() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let s = sender(pd(move |_| {
            c.fetch_add(1, Ordering::SeqCst);
            ok("x")
        }));
        let mut region = MockPdClient::region1().ver_id();
        region.ver += 1;
        let res = s
            .send(
                &mut bo(),
                &region,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(res.resp.region_error.unwrap().epoch_not_match.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 0, "no RPC for a stale epoch");
    }

    #[tokio::test]
    async fn test_epoch_not_match_is_returned_to_the_caller() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let s = sender(pd(move |_| {
            c.fetch_add(1, Ordering::SeqCst);
            region_err(errorpb::Error {
                epoch_not_match: Some(Default::default()),
                ..Default::default()
            })
        }));
        let region = MockPdClient::region1().ver_id();
        let res = s
            .send(
                &mut bo(),
                &region,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(res.resp.region_error.unwrap().epoch_not_match.is_some());
        assert_eq!(res.rpc_ctx.unwrap().addr, "store-41");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_bucket_version_not_match_updates_buckets_and_is_returned() {
        // TiDB sets `Context.buckets_version`; it is sent as given. TiKV answers with a newer
        // version: client-go `OnBucketVersionNotMatch` replaces the cached buckets, keeps the
        // region cached and hands the error back so the caller re-splits.
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let updates = Arc::new(Mutex::new(Vec::new()));
        let invalidated = Arc::new(Mutex::new(Vec::new()));
        let (c, sent2, updates2, invalidated2) = (
            calls.clone(),
            sent.clone(),
            updates.clone(),
            invalidated.clone(),
        );
        let pd = pd(move |r| {
            c.fetch_add(1, Ordering::SeqCst);
            sent2
                .lock()
                .unwrap()
                .push(r.context.as_ref().unwrap().buckets_version);
            region_err(errorpb::Error {
                bucket_version_not_match: Some(errorpb::BucketVersionNotMatch {
                    version: 9,
                    keys: vec![vec![], vec![5], vec![]],
                }),
                ..Default::default()
            })
        })
        .with_bucket_version_not_match_hook(move |ver, version, keys| {
            updates2.lock().unwrap().push((ver, version, keys));
        })
        .with_invalidate_region_hook(move |ver| invalidated2.lock().unwrap().push(ver));
        let s = sender(pd);
        let region = MockPdClient::region1().ver_id();
        let req = coprocessor::Request {
            context: Some(kvrpcpb::Context {
                buckets_version: 7,
                ..Default::default()
            }),
            ..Default::default()
        };
        let res = s
            .send(&mut bo(), &region, req, Duration::from_secs(1))
            .await
            .unwrap();
        let err = res.resp.region_error.unwrap();
        assert_eq!(err.bucket_version_not_match.unwrap().version, 9);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "no in-place retry");
        assert_eq!(*sent.lock().unwrap(), vec![7]);
        assert_eq!(
            *updates.lock().unwrap(),
            vec![(region, 9, vec![vec![], vec![5], vec![]])]
        );
        assert!(invalidated.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_server_busy_is_retried_in_place() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let s = sender(pd(move |_| {
            if c.fetch_add(1, Ordering::SeqCst) == 0 {
                region_err(errorpb::Error {
                    server_is_busy: Some(Default::default()),
                    ..Default::default()
                })
            } else {
                ok("y")
            }
        }));
        let region = MockPdClient::region1().ver_id();
        let res = s
            .send(
                &mut Backoff::time_budget(20_000).start(),
                &region,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"y");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn test_read_timeout_deadline_retries_without_deadline() {
        let deadlines = Arc::new(Mutex::new(Vec::new()));
        let d = deadlines.clone();
        let s = sender(pd(move |r| {
            let ms = r.context.as_ref().unwrap().max_execution_duration_ms;
            d.lock().unwrap().push(ms);
            if ms == 100 {
                region_err(errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy {
                        reason: "deadline is exceeded".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            } else {
                ok("z")
            }
        }));
        let mut req = coprocessor::Request::default();
        req.context
            .get_or_insert_with(Default::default)
            .max_execution_duration_ms = 100;
        let region = MockPdClient::region1().ver_id();
        let mut backoff = bo();
        // Single-replica region: short read-timeout exhaustion returns pseudo EpochNotMatch
        // without sleeping or invalidating region cache, so the outer caller backs off once and
        // retries with the default timeout (`max_execution_duration_ms = 0`).
        let first = s
            .send(&mut backoff, &region, req, Duration::from_millis(100))
            .await
            .unwrap();
        assert!(first
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.epoch_not_match.as_ref())
            .is_some());
        assert!(first.rpc_ctx.is_none());
        assert_eq!(backoff.total_sleep_ms(), 0);

        let res = s
            .send(
                &mut backoff,
                &region,
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"z");
        assert_eq!(*deadlines.lock().unwrap(), vec![100, 0]);
    }

    #[tokio::test]
    async fn test_locate_key_ranges_each_region_once_in_order() {
        let s = sender(pd(|_| ok("")));
        let locs = s
            .locate_key_ranges(
                &mut bo(),
                &[(vec![1], vec![2]), (vec![3], vec![12]), (vec![20], vec![])],
            )
            .await
            .unwrap();
        let ids: Vec<u64> = locs.iter().map(|l| l.ver_id.id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_load_regions_in_key_range_lists_overlapping_regions() {
        let s = sender(pd(|_| ok("")));
        // The mock layout: region 1 [.., 10), region 2 [10, 250,250), region 3 [250,250, ..).
        let locs = s
            .load_regions_in_key_range(&mut bo(), &[3], &[12])
            .await
            .unwrap();
        let ids: Vec<u64> = locs.iter().map(|l| l.ver_id.id).collect();
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(locs[0].end_key, locs[1].start_key);
        let all = s
            .load_regions_in_key_range(&mut bo(), &[], &[])
            .await
            .unwrap();
        let ids: Vec<u64> = all.iter().map(|l| l.ver_id.id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
        assert!(all[2].end_key.is_empty());
    }

    #[tokio::test]
    async fn test_rpc_context_of_cached_and_stale_epochs() {
        let s = sender(pd(|_| ok("")));
        let region = MockPdClient::region1();
        let ctx = s.rpc_context(&region.ver_id()).await.unwrap().unwrap();
        assert_eq!(ctx.store_id, region.leader.unwrap().store_id);
        assert_eq!(ctx.addr, "store-41");
        let mut stale = (*region.region).clone();
        stale.region_epoch.as_mut().unwrap().version += 1;
        let stale_id = RegionVerId {
            id: stale.id,
            conf_ver: stale.region_epoch.as_ref().unwrap().conf_ver,
            ver: stale.region_epoch.as_ref().unwrap().version,
        };
        assert!(s.rpc_context(&stale_id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_rpc_context_uses_store_address_and_propagates_error() {
        let s = sender(
            pd(|_| ok("")).with_store_address_hook(|store_id| match store_id {
                41 => Ok("10.0.0.1:20160".to_owned()),
                42 => Err(internal_err!("store {} not found", store_id)),
                _ => Ok(format!("10.0.0.{store_id}:20160")),
            }),
        );

        let ctx1 = s
            .rpc_context(&MockPdClient::region1().ver_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ctx1.store_id, 41);
        assert_eq!(ctx1.addr, "10.0.0.1:20160");

        let err = s
            .rpc_context(&MockPdClient::region2().ver_id())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("store 42 not found"));
    }

    #[tokio::test]
    async fn test_send_populates_store_addr_for_fallback_peer() {
        let fixture = DeadLeaderFixture::new();
        let seen_stores = Arc::new(Mutex::new(Vec::new()));
        let seen_stores_hook = seen_stores.clone();
        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let cop = req
                .downcast_ref::<coprocessor::Request>()
                .expect("cop request");
            let store_id = cop
                .context
                .as_ref()
                .unwrap()
                .peer
                .as_ref()
                .unwrap()
                .store_id;
            seen_stores_hook.lock().unwrap().push(store_id);
            if store_id == DeadLeaderFixture::DEAD_LEADER {
                Err(Error::GrpcAPI(tonic::Status::unavailable("leader down")))
            } else {
                ok("fallback")
            }
        });
        let pd_client =
            fixture
                .pd_client(client)
                .with_store_address_hook(|store_id| match store_id {
                    41 => Ok("10.0.0.41:20160".to_owned()),
                    44 => Ok("10.0.0.44:20160".to_owned()),
                    45 => Ok("10.0.0.45:20160".to_owned()),
                    _ => Err(internal_err!("unexpected store {}", store_id)),
                });
        let s = sender(pd_client);
        let ver_id = DeadLeaderFixture::ver_id();

        let res = s
            .send(
                &mut Backoff::time_budget(20_000).start(),
                &ver_id,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();

        assert_eq!(res.resp.data, b"fallback");
        assert_eq!(*seen_stores.lock().unwrap(), vec![41, 44]);
        let ctx = res.rpc_ctx.unwrap();
        assert_eq!(ctx.ver_id, ver_id);
        assert_eq!(ctx.store_id, 44);
        assert_eq!(ctx.peer.store_id, 44);
        assert_eq!(ctx.addr, "10.0.0.44:20160");
    }

    /// Real `RegionCache`-backed `PdClient` for testing merged-region cache misses without
    /// querying PD by region ID (dulao5/tidb-rs#511) and RR-5 `ReplicaSelector` integration.
    struct CachedMockPd {
        regions_by_key: Mutex<Vec<crate::region::RegionWithLeader>>,
        store_labels: Mutex<std::collections::HashMap<StoreId, Vec<metapb::StoreLabel>>>,
        get_region_by_key_calls: AtomicUsize,
        get_region_by_id_calls: AtomicUsize,
        scan_regions_calls: AtomicUsize,
        batch_scan_regions_calls: AtomicUsize,
        unimplemented_batch_scan: std::sync::atomic::AtomicBool,
        last_batch_ranges: Mutex<Vec<Vec<crate::proto::pdpb::KeyRange>>>,
        get_store_calls: AtomicUsize,
    }

    impl CachedMockPd {
        fn new(regions: Vec<crate::region::RegionWithLeader>) -> Self {
            Self {
                regions_by_key: Mutex::new(regions),
                store_labels: Mutex::new(std::collections::HashMap::new()),
                get_region_by_key_calls: AtomicUsize::new(0),
                get_region_by_id_calls: AtomicUsize::new(0),
                scan_regions_calls: AtomicUsize::new(0),
                batch_scan_regions_calls: AtomicUsize::new(0),
                unimplemented_batch_scan: std::sync::atomic::AtomicBool::new(false),
                last_batch_ranges: Mutex::new(Vec::new()),
                get_store_calls: AtomicUsize::new(0),
            }
        }

        fn with_store_labels(
            self,
            labels: std::collections::HashMap<StoreId, Vec<metapb::StoreLabel>>,
        ) -> Self {
            *self.store_labels.lock().unwrap() = labels;
            self
        }
    }

    fn scan_mock_regions_in_range(
        regions: &[crate::region::RegionWithLeader],
        start_key: &[u8],
        end_key: &[u8],
        limit: i32,
    ) -> Vec<crate::region::RegionWithLeader> {
        let mut sorted = regions.to_vec();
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

    #[async_trait::async_trait]
    impl crate::pd::RetryClientTrait for CachedMockPd {
        async fn get_region(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_by_key_calls.fetch_add(1, Ordering::SeqCst);
            let k: Key = key.into();
            self.regions_by_key
                .lock()
                .unwrap()
                .iter()
                .find(|r| r.contains(&k))
                .cloned()
                .ok_or_else(|| Error::RegionForKeyNotFound { key: k.into() })
        }

        async fn get_prev_region(
            self: Arc<Self>,
            key: Vec<u8>,
        ) -> Result<crate::region::RegionWithLeader> {
            let k: Key = key.into();
            let guard = self.regions_by_key.lock().unwrap();
            let current = guard
                .iter()
                .find(|r| r.contains(&k))
                .cloned()
                .ok_or_else(|| Error::RegionForKeyNotFound {
                    key: k.clone().into(),
                })?;
            guard
                .iter()
                .find(|r| {
                    !current.region.start_key.is_empty()
                        && r.region.end_key == current.region.start_key
                })
                .cloned()
                .ok_or_else(|| Error::RegionForKeyNotFound { key: k.into() })
        }

        async fn get_region_by_id(
            self: Arc<Self>,
            region_id: crate::region::RegionId,
        ) -> Result<crate::region::RegionWithLeader> {
            self.get_region_by_id_calls.fetch_add(1, Ordering::SeqCst);
            Err(Error::RegionNotFoundInResponse { region_id })
        }

        async fn scan_regions(
            self: Arc<Self>,
            start_key: Vec<u8>,
            end_key: Vec<u8>,
            limit: i32,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            self.scan_regions_calls.fetch_add(1, Ordering::SeqCst);
            let guard = self.regions_by_key.lock().unwrap();
            Ok(scan_mock_regions_in_range(
                &guard, &start_key, &end_key, limit,
            ))
        }

        async fn batch_scan_regions(
            self: Arc<Self>,
            ranges: Vec<crate::proto::pdpb::KeyRange>,
            limit: i32,
            _contain_all_key_range: bool,
            need_buckets: bool,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            self.batch_scan_regions_calls.fetch_add(1, Ordering::SeqCst);
            self.last_batch_ranges.lock().unwrap().push(ranges.clone());
            if self.unimplemented_batch_scan.load(Ordering::SeqCst) {
                return Err(Error::GrpcAPI(tonic::Status::unimplemented(
                    "BatchScanRegions unimplemented",
                )));
            }
            let guard = self.regions_by_key.lock().unwrap();
            let mut out: Vec<crate::region::RegionWithLeader> = Vec::new();
            for range in ranges {
                let rem = if limit > 0 {
                    let left = limit - out.len() as i32;
                    if left <= 0 {
                        break;
                    }
                    left
                } else {
                    limit
                };
                for mut r in
                    scan_mock_regions_in_range(&guard, &range.start_key, &range.end_key, rem)
                {
                    // PD attaches buckets only when asked.
                    if !need_buckets {
                        r.buckets = None;
                    }
                    if out.last().is_none_or(|prev| prev.ver_id() != r.ver_id()) {
                        out.push(r);
                    }
                }
            }
            Ok(out)
        }

        async fn get_store(
            self: Arc<Self>,
            id: crate::region::StoreId,
        ) -> Result<Option<metapb::Store>> {
            self.get_store_calls.fetch_add(1, Ordering::SeqCst);
            let labels = self
                .store_labels
                .lock()
                .unwrap()
                .get(&id)
                .cloned()
                .unwrap_or_default();
            Ok(Some(metapb::Store {
                id,
                address: format!("10.0.0.{id}:20160"),
                labels,
                ..Default::default()
            }))
        }

        async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
            Ok(Vec::new())
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
            unimplemented!()
        }

        async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
            unimplemented!()
        }

        async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<u64> {
            unimplemented!()
        }

        async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
            unimplemented!()
        }

        async fn load_keyspace(
            &self,
            _keyspace: &str,
        ) -> Result<crate::proto::keyspacepb::KeyspaceMeta> {
            unimplemented!()
        }
    }

    struct RegionCachePdClient {
        cache: crate::region_cache::RegionCache<CachedMockPd>,
        kv: MockKvClient,
        store_liveness: Option<crate::store::StoreLiveness>,
        store_labels_calls: AtomicUsize,
    }

    impl RegionCachePdClient {
        fn new(cache: crate::region_cache::RegionCache<CachedMockPd>, kv: MockKvClient) -> Self {
            Self {
                cache,
                kv,
                store_liveness: None,
                store_labels_calls: AtomicUsize::new(0),
            }
        }

        fn with_store_liveness(mut self, store_liveness: crate::store::StoreLiveness) -> Self {
            self.cache.set_store_liveness(store_liveness.checker());
            self.store_liveness = Some(store_liveness);
            self
        }
    }

    #[async_trait::async_trait]
    impl PdClient for RegionCachePdClient {
        type KvClient = MockKvClient;

        fn store_liveness(&self) -> Option<&crate::store::StoreLiveness> {
            self.store_liveness.as_ref()
        }

        async fn map_region_to_store(
            self: Arc<Self>,
            region: crate::region::RegionWithLeader,
        ) -> Result<crate::store::RegionStore> {
            let store_id = region.get_store_id()?;
            let store = self.cache.get_store_by_id(store_id).await?;
            Ok(crate::store::RegionStore::new(region, Arc::new(self.kv.clone())).with_store(store))
        }

        async fn store_address(&self, store_id: crate::region::StoreId) -> Result<String> {
            Ok(self.cache.get_store_by_id(store_id).await?.address.clone())
        }

        async fn store_labels(
            &self,
            store_id: crate::region::StoreId,
        ) -> Result<Vec<metapb::StoreLabel>> {
            self.store_labels_calls.fetch_add(1, Ordering::SeqCst);
            self.cache.get_store_labels(store_id).await
        }

        async fn region_for_key(&self, key: &Key) -> Result<crate::region::RegionWithLeader> {
            self.cache.get_region_by_key(key).await
        }

        async fn region_for_end_key(
            &self,
            end_key: &Key,
        ) -> Result<crate::region::RegionWithLeader> {
            self.cache.get_region_by_end_key(end_key).await
        }

        async fn region_for_id(
            &self,
            id: crate::region::RegionId,
        ) -> Result<crate::region::RegionWithLeader> {
            self.cache.get_region_by_id(id).await
        }

        async fn cached_region_for_ver_id(
            &self,
            ver_id: &RegionVerId,
        ) -> Result<Option<crate::region::RegionWithLeader>> {
            Ok(self.cache.get_cached_region_by_ver_id(ver_id).await)
        }

        async fn scan_regions(
            &self,
            start_key: Vec<u8>,
            end_key: Vec<u8>,
            limit: i32,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            self.cache
                .scan_regions(None, start_key, end_key, limit, false)
                .await
        }

        async fn batch_scan_regions(
            &self,
            key_ranges: Vec<crate::proto::pdpb::KeyRange>,
            limit: i32,
            contain_all_key_range: bool,
            need_buckets: bool,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            self.cache
                .batch_scan_regions(
                    None,
                    key_ranges,
                    limit,
                    crate::region_cache::BatchLoadOptions {
                        need_leader: false,
                        need_buckets,
                        contain_all_key_range,
                    },
                )
                .await
        }

        async fn batch_locate_key_ranges(
            &self,
            ranges: &[(Vec<u8>, Vec<u8>)],
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            let mut bo = crate::backoff::DEFAULT_REGION_BACKOFF;
            self.cache
                .batch_locate_key_ranges(
                    Some(&mut bo),
                    ranges,
                    crate::region_cache::BatchLoadOptions::default(),
                )
                .await
        }

        async fn batch_locate_key_ranges_with_backoff<K: AsRef<[u8]> + Sync>(
            &self,
            bo: &mut Backoff,
            ranges: &[(K, K)],
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            self.cache
                .batch_locate_key_ranges(
                    Some(bo),
                    ranges,
                    crate::region_cache::BatchLoadOptions::default(),
                )
                .await
        }

        async fn batch_locate_key_ranges_with_options<K: AsRef<[u8]> + Sync>(
            &self,
            bo: &mut Backoff,
            ranges: &[(K, K)],
            need_buckets: bool,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            self.cache
                .batch_locate_key_ranges(
                    Some(bo),
                    ranges,
                    crate::region_cache::BatchLoadOptions {
                        need_buckets,
                        ..Default::default()
                    },
                )
                .await
        }

        async fn locate_regions_in_range_batch(
            &self,
            start_key: &Key,
            end_key: Option<&Key>,
            limit: usize,
        ) -> Result<Vec<crate::region::RegionWithLeader>> {
            let end_bytes: &[u8] = end_key.map_or(&[], Into::into);
            let mut bo = crate::backoff::DEFAULT_REGION_BACKOFF;
            self.cache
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

        async fn all_stores(&self) -> Result<Vec<crate::store::Store>> {
            unimplemented!()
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

        async fn load_keyspace(
            &self,
            _keyspace: &str,
        ) -> Result<crate::proto::keyspacepb::KeyspaceMeta> {
            unimplemented!()
        }

        async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<()> {
            self.cache.update_leader(ver_id, leader).await
        }

        async fn invalidate_region_cache(&self, ver_id: RegionVerId) {
            self.cache.invalidate_region_cache(ver_id).await
        }

        async fn invalidate_store_cache(&self, store_id: crate::region::StoreId) {
            self.cache.invalidate_store_cache(store_id).await;
        }

        async fn on_region_epoch_not_match(
            &self,
            ver_id: RegionVerId,
            leader_hint_store_id: Option<crate::region::StoreId>,
            current_regions: Vec<metapb::Region>,
        ) -> EpochNotMatchOutcome {
            self.cache
                .on_region_epoch_not_match(ver_id, leader_hint_store_id, current_regions)
                .await
        }
    }

    fn make_region(
        id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        version: u64,
        store_id: u64,
    ) -> crate::region::RegionWithLeader {
        let peer = metapb::Peer {
            id: id * 10,
            store_id,
            ..Default::default()
        };
        crate::region::RegionWithLeader::new(
            metapb::Region {
                id,
                start_key,
                end_key,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version,
                }),
                peers: vec![peer.clone()],
                ..Default::default()
            },
            Some(peer),
        )
    }

    #[tokio::test]
    async fn test_merged_region_cache_miss_returns_epoch_not_match_and_retries_cleanly() {
        let r470 = make_region(470, vec![], vec![10], 1, 41);
        let r471 = make_region(471, vec![10], vec![], 1, 42);
        let merged_r471 = make_region(471, vec![], vec![], 2, 42);

        let mock_pd = Arc::new(CachedMockPd::new(vec![r470.clone(), r471.clone()]));
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            kv_calls_hook.fetch_add(1, Ordering::SeqCst);
            let cop = req
                .downcast_ref::<coprocessor::Request>()
                .expect("cop request");
            let region_id = cop.context.as_ref().unwrap().region_id;
            assert_eq!(
                region_id, 471,
                "only merged region 471 should be dispatched"
            );
            ok("merged-ok")
        });
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        // 1. Caller locates key ranges before merge: caches region 470 and region 471.
        let locs = sender
            .locate_key_ranges(&mut bo(), &[(vec![1], vec![20])])
            .await
            .unwrap();
        assert_eq!(locs.len(), 2);
        assert_eq!(locs[0].ver_id, r470.ver_id());
        assert_eq!(locs[1].ver_id, r471.ver_id());

        // 2. Region 470 is merged into region 471 on PD and invalidated from the cache.
        *mock_pd.regions_by_key.lock().unwrap() = vec![merged_r471.clone()];
        pd_client.invalidate_region_cache(r470.ver_id()).await;

        // 3. `rpc_context` reads only the cache and returns `Ok(None)` without calling PD by ID.
        assert!(sender.rpc_context(&r470.ver_id()).await.unwrap().is_none());
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);

        // 4. `send` treats the cache miss as stale (`EpochNotMatch`) with zero PD/TiKV calls.
        let stale_res = sender
            .send(
                &mut bo(),
                &r470.ver_id(),
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(stale_res
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.epoch_not_match.as_ref())
            .is_some());
        assert!(stale_res.rpc_ctx.is_none());
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(kv_calls.load(Ordering::SeqCst), 0);

        // 5. Caller retries by re-locating key ranges (borrowed this time) and sending to the
        // fresh merged region.
        let fresh_locs = sender
            .locate_key_ranges(&mut bo(), &[(&[1u8][..], &[20u8][..])])
            .await
            .unwrap();
        assert_eq!(fresh_locs.len(), 1);
        assert_eq!(fresh_locs[0].ver_id, merged_r471.ver_id());

        let ok_res = sender
            .send(
                &mut bo(),
                &fresh_locs[0].ver_id,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(ok_res.resp.data, b"merged-ok");
        assert!(ok_res.resp.region_error.is_none());
        assert_eq!(ok_res.rpc_ctx.unwrap().ver_id, merged_r471.ver_id());
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(kv_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_send_in_place_retry_after_invalidation_returns_epoch_not_match_without_region_for_id(
    ) {
        let r470 = make_region(470, vec![], vec![10], 1, 41);
        let mock_pd = Arc::new(CachedMockPd::new(vec![r470.clone()]));
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        // TiKV returns NotLeader(leader = None) while region 470 is being merged away;
        // `handle_region_error` invalidates region 470 from the cache, so the retry iteration
        // must return `EpochNotMatch` instead of querying PD by region ID.
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            kv_calls_hook.fetch_add(1, Ordering::SeqCst);
            region_err(errorpb::Error {
                not_leader: Some(errorpb::NotLeader {
                    region_id: 470,
                    leader: None,
                }),
                ..Default::default()
            })
        });
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        let locs = sender
            .locate_key_ranges(&mut bo(), &[(vec![1], vec![5])])
            .await
            .unwrap();
        assert_eq!(locs[0].ver_id, r470.ver_id());

        let res = sender
            .send(
                &mut bo(),
                &r470.ver_id(),
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(res
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.epoch_not_match.as_ref())
            .is_some());
        assert!(res.rpc_ctx.is_none());
        assert_eq!(kv_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
    }

    #[derive(Clone, Copy, Debug)]
    enum CopRr1ErrKind {
        ReadIndexNotReady,
        ProposalInMergingMode,
        RegionNotInitialized,
        KeyNotInRegion,
        FlashbackInProgress,
        FlashbackNotPrepared,
    }

    impl CopRr1ErrKind {
        fn to_errorpb(self, msg: &str) -> errorpb::Error {
            let mut err = errorpb::Error {
                message: msg.to_owned(),
                ..Default::default()
            };
            match self {
                Self::ReadIndexNotReady => err.read_index_not_ready = Some(Default::default()),
                Self::ProposalInMergingMode => {
                    err.proposal_in_merging_mode = Some(Default::default())
                }
                Self::RegionNotInitialized => err.region_not_initialized = Some(Default::default()),
                Self::KeyNotInRegion => err.key_not_in_region = Some(Default::default()),
                Self::FlashbackInProgress => {
                    err.flashback_in_progress = Some(errorpb::FlashbackInProgress {
                        region_id: 470,
                        flashback_start_ts: 42,
                    });
                }
                Self::FlashbackNotPrepared => {
                    err.flashback_not_prepared =
                        Some(errorpb::FlashbackNotPrepared { region_id: 470 });
                }
            }
            err
        }

        fn expected_backoff_type(self) -> BackoffType {
            match self {
                Self::ReadIndexNotReady | Self::ProposalInMergingMode => {
                    BackoffType::RegionScheduling
                }
                Self::RegionNotInitialized => BackoffType::RegionNotInitialized,
                Self::KeyNotInRegion | Self::FlashbackInProgress | Self::FlashbackNotPrepared => {
                    BackoffType::RegionMiss
                }
            }
        }

        fn matches_errorpb(self, err: &errorpb::Error) -> bool {
            match self {
                Self::ReadIndexNotReady => err.read_index_not_ready.is_some(),
                Self::ProposalInMergingMode => err.proposal_in_merging_mode.is_some(),
                Self::RegionNotInitialized => err.region_not_initialized.is_some(),
                Self::KeyNotInRegion => err.key_not_in_region.is_some(),
                Self::FlashbackInProgress => err.flashback_in_progress.is_some(),
                Self::FlashbackNotPrepared => err.flashback_not_prepared.is_some(),
            }
        }
    }

    #[cfg(feature = "client-go-metrics")]
    fn cop_backoff_metric_samples(label: &str) -> u64 {
        prometheus::gather()
            .iter()
            .find(|f| f.get_name() == "tidb_tikvclient_backoff_seconds")
            .and_then(|f| {
                f.get_metric().iter().find(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.get_name() == "type" && l.get_value() == label)
                })
            })
            .map_or(0, |m| m.get_histogram().get_sample_count())
    }

    #[cfg(feature = "client-go-metrics")]
    fn cop_region_err_metric_count(err_type: &str, store_id: &str) -> u64 {
        prometheus::gather()
            .iter()
            .find(|f| f.get_name() == "tidb_tikvclient_region_err_total")
            .and_then(|f| {
                f.get_metric().iter().find(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.get_name() == "type" && l.get_value() == err_type)
                        && m.get_label()
                            .iter()
                            .any(|l| l.get_name() == "store" && l.get_value() == store_id)
                })
            })
            .map_or(0, |m| m.get_counter().get_value() as u64)
    }

    #[rstest::rstest]
    #[case(
        CopRr1ErrKind::ReadIndexNotReady,
        1510,
        "regionScheduling",
        "read_index_not_ready"
    )]
    #[case(
        CopRr1ErrKind::ProposalInMergingMode,
        1510,
        "regionScheduling",
        "proposal_in_merging_mode"
    )]
    #[case(
        CopRr1ErrKind::RegionNotInitialized,
        2022,
        "",
        "region_not_initialized"
    )]
    #[tokio::test(start_paused = true)]
    async fn test_in_place_region_errors_retry_without_invalidating_region_or_store(
        #[case] kind: CopRr1ErrKind,
        #[case] expected_sleep_ms: u64,
        #[case] _metric_bo_label: &str,
        #[case] _metric_err_label: &str,
    ) {
        let r470 = make_region(470, vec![], vec![20], 1, 41);
        let mock_pd = Arc::new(CachedMockPd::new(vec![r470.clone()]));
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        let marker = format!("cop-rr1-in-place-{kind:?}");
        let marker_hook = marker.clone();
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            if kv_calls_hook.fetch_add(1, Ordering::SeqCst) < 10 {
                region_err(kind.to_errorpb(&marker_hook))
            } else {
                ok("cop-ok")
            }
        });
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        let mut backoff = Backoff::time_budget(20_000).start();
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        assert_eq!(locs[0].ver_id, r470.ver_id());

        #[cfg(feature = "client-go-metrics")]
        let (bo_before, err_before) = {
            metrics::register();
            (
                cop_backoff_metric_samples(_metric_bo_label),
                cop_region_err_metric_count(_metric_err_label, "41"),
            )
        };
        let log_start = crate::util::log::test_logger::checkpoint();
        let start = tokio::time::Instant::now();

        let res = sender
            .send(
                &mut backoff,
                &r470.ver_id(),
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"cop-ok");
        assert!(res.resp.region_error.is_none());
        assert_eq!(kv_calls.load(Ordering::SeqCst), 11);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backoff.total_sleep_ms(), expected_sleep_ms);
        assert_eq!(start.elapsed(), Duration::from_millis(expected_sleep_ms));

        let retry_logs: Vec<_> = crate::util::log::test_logger::since(log_start)
            .into_iter()
            .filter(|r| {
                r.level == log::Level::Debug
                    && r.message == "retry later"
                    && r.kv("error").is_some_and(|e| e.contains(&marker))
            })
            .collect();
        assert_eq!(retry_logs.len(), 10);
        assert!(retry_logs
            .iter()
            .all(|r| r.kv("type") == Some(kind.expected_backoff_type().go_config())));

        #[cfg(feature = "client-go-metrics")]
        {
            assert!(cop_backoff_metric_samples(_metric_bo_label) >= bo_before + 10);
            assert!(cop_region_err_metric_count(_metric_err_label, "41") >= err_before + 10);
        }
    }

    #[rstest::rstest]
    #[case(CopRr1ErrKind::ReadIndexNotReady)]
    #[case(CopRr1ErrKind::ProposalInMergingMode)]
    #[case(CopRr1ErrKind::RegionNotInitialized)]
    #[tokio::test(start_paused = true)]
    async fn test_in_place_region_errors_exhaust_budget_cleanly(#[case] kind: CopRr1ErrKind) {
        let r470 = make_region(470, vec![], vec![20], 1, 41);
        let mock_pd = Arc::new(CachedMockPd::new(vec![r470.clone()]));
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            kv_calls_hook.fetch_add(1, Ordering::SeqCst);
            region_err(kind.to_errorpb("cop-exhaust"))
        });
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        let mut backoff = Backoff::time_budget(10).start();
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        let err = sender
            .send(
                &mut backoff,
                &locs[0].ver_id,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        match err {
            Error::BackoffExhausted {
                kind: exhausted_kind,
                last,
            } => {
                assert_eq!(exhausted_kind, kind.expected_backoff_type());
                assert!(
                    matches!(*last, Error::RegionError(ref re) if kind.matches_errorpb(re)),
                    "unexpected last error: {last:?}"
                );
            }
            other => panic!("expected BackoffExhausted, got {other:?}"),
        }
        assert_eq!(kv_calls.load(Ordering::SeqCst), 4);
        assert_eq!(backoff.total_sleep_ms(), 14);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.get_store_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_key_not_in_region_invalidates_region_only_and_hands_back_for_region_miss_backoff()
    {
        let r470 = make_region(470, vec![], vec![10], 1, 41);
        let updated_r470 = make_region(470, vec![], vec![20], 2, 41);
        let mock_pd = Arc::new(CachedMockPd::new(vec![r470.clone()]));
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        let marker = "cop-key-not-in-region";
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            if kv_calls_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                region_err(CopRr1ErrKind::KeyNotInRegion.to_errorpb(marker))
            } else {
                ok("reloaded")
            }
        });
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        let mut backoff = Backoff::time_budget(20_000).start();
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        assert_eq!(locs[0].ver_id, r470.ver_id());

        // PD now serves the updated region boundaries.
        *mock_pd.regions_by_key.lock().unwrap() = vec![updated_r470.clone()];

        #[cfg(feature = "client-go-metrics")]
        let (bo_before, err_before) = {
            metrics::register();
            (
                cop_backoff_metric_samples("regionMiss"),
                cop_region_err_metric_count("key_not_in_region", "41"),
            )
        };
        let log_start = crate::util::log::test_logger::checkpoint();
        let start = tokio::time::Instant::now();

        let res = sender
            .send(
                &mut backoff,
                &r470.ver_id(),
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        let region_err = res.resp.region_error.expect("region error handed back");
        assert!(region_err.key_not_in_region.is_some());
        // `CopSender::send` itself returns `(false, nil)`-equivalent without sleeping so the
        // outer `handleCopResponse` caller performs a single `BoRegionMiss` sleep before relocating.
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(pd_client
            .cached_region_for_ver_id(&r470.ver_id())
            .await
            .unwrap()
            .is_none());
        assert_eq!(mock_pd.get_store_calls.load(Ordering::SeqCst), 1);

        // `handle_region_error` returns `Ok(false)` on `KeyNotInRegion` (never `Ok(true)`).
        let region_store = pd_client
            .clone()
            .map_region_to_store(r470.clone())
            .await
            .unwrap();
        let resolved = handle_region_error(
            pd_client.clone(),
            &CopRr1ErrKind::KeyNotInRegion.to_errorpb("direct-check"),
            region_store,
        )
        .await
        .unwrap();
        assert!(!resolved, "KeyNotInRegion must return Ok(false)");

        // Outer caller (`handleCopResponse`) sleeps `RegionMiss` before re-locating and resending.
        CopSender::<RegionCachePdClient>::backoff(
            &mut backoff,
            BackoffType::RegionMiss,
            Error::RegionError(region_err),
        )
        .await
        .unwrap();
        assert_eq!(backoff.total_sleep_ms(), 2);
        assert_eq!(start.elapsed(), Duration::from_millis(2));
        assert!(start.elapsed() > Duration::ZERO);

        let fresh_locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        assert_eq!(fresh_locs[0].ver_id, updated_r470.ver_id());
        let ok_res = sender
            .send(
                &mut backoff,
                &fresh_locs[0].ver_id,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(ok_res.resp.data, b"reloaded");
        assert!(ok_res.resp.region_error.is_none());
        assert_eq!(kv_calls.load(Ordering::SeqCst), 2);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 2);
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backoff.total_sleep_ms(), 2);
        assert_eq!(start.elapsed(), Duration::from_millis(2));

        let records = crate::util::log::test_logger::since(log_start);
        assert!(
            records.iter().any(|r| r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("regionMiss")
                && r.kv("error").is_some_and(|e| e.contains(marker))),
            "KeyNotInRegion caller backoff should log retry later with type=regionMiss"
        );
        assert!(
            records.iter().any(|r| r.level == log::Level::Error
                && r.message == "tikv reports KeyNotInRegion"
                && r.kv("error").is_some_and(|e| e.contains(marker))),
            "KeyNotInRegion should log an error record"
        );
        #[cfg(feature = "client-go-metrics")]
        {
            assert!(cop_backoff_metric_samples("regionMiss") > bo_before);
            assert!(cop_region_err_metric_count("key_not_in_region", "41") > err_before);
        }
    }

    #[rstest::rstest]
    #[case(CopRr1ErrKind::FlashbackInProgress)]
    #[case(CopRr1ErrKind::FlashbackNotPrepared)]
    #[tokio::test(start_paused = true)]
    async fn test_flashback_errors_fail_immediately(#[case] kind: CopRr1ErrKind) {
        let r470 = make_region(470, vec![], vec![20], 1, 41);
        let mock_pd = Arc::new(CachedMockPd::new(vec![r470.clone()]));
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            kv_calls_hook.fetch_add(1, Ordering::SeqCst);
            region_err(kind.to_errorpb("cop-flashback"))
        });
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        let mut backoff = Backoff::time_budget(20_000).start();
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        let start = tokio::time::Instant::now();
        let err = sender
            .send(
                &mut backoff,
                &locs[0].ver_id,
                coprocessor::Request::default(),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::RegionError(ref re) if kind.matches_errorpb(re)),
            "expected immediate RegionError, got {err:?}"
        );
        assert_eq!(kv_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct RecordedCopAttempt {
        store_id: u64,
        peer_id: u64,
        replica_read: bool,
        stale_read: bool,
        max_execution_duration_ms: u64,
        resolved_locks: Vec<u64>,
        committed_locks: Vec<u64>,
    }

    fn make_multi_region(
        id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        version: u64,
        store_ids: &[u64],
        leader_store_id: u64,
    ) -> crate::region::RegionWithLeader {
        let peers: Vec<metapb::Peer> = store_ids
            .iter()
            .map(|&store_id| metapb::Peer {
                id: id * 100 + store_id,
                store_id,
                ..Default::default()
            })
            .collect();
        let leader = peers
            .iter()
            .find(|p| p.store_id == leader_store_id)
            .cloned();
        crate::region::RegionWithLeader::new(
            metapb::Region {
                id,
                start_key,
                end_key,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version,
                }),
                peers,
                ..Default::default()
            },
            leader,
        )
    }

    fn store_label(key: &str, value: &str) -> metapb::StoreLabel {
        metapb::StoreLabel {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }

    type CachedCopEnv = (
        Arc<CachedMockPd>,
        Arc<RegionCachePdClient>,
        CopSender<RegionCachePdClient>,
        Arc<Mutex<Vec<RecordedCopAttempt>>>,
    );

    fn setup_cached_sender(
        regions: Vec<crate::region::RegionWithLeader>,
        labels: std::collections::HashMap<StoreId, Vec<metapb::StoreLabel>>,
        liveness: Option<crate::store::StoreLiveness>,
        handler: impl Fn(&RecordedCopAttempt, &coprocessor::Request) -> Result<Box<dyn Any>>
            + Send
            + Sync
            + 'static,
    ) -> CachedCopEnv {
        let mock_pd = Arc::new(CachedMockPd::new(regions).with_store_labels(labels));
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_hook = recorded.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let cop = req
                .downcast_ref::<coprocessor::Request>()
                .expect("cop request");
            let ctx = cop.context.as_ref().expect("context");
            let peer = ctx.peer.as_ref().expect("peer");
            let attempt = RecordedCopAttempt {
                store_id: peer.store_id,
                peer_id: peer.id,
                replica_read: ctx.replica_read,
                stale_read: ctx.stale_read,
                max_execution_duration_ms: ctx.max_execution_duration_ms,
                resolved_locks: ctx.resolved_locks.clone(),
                committed_locks: ctx.committed_locks.clone(),
            };
            recorded_hook.lock().unwrap().push(attempt.clone());
            handler(&attempt, cop)
        });
        let mut client =
            RegionCachePdClient::new(crate::region_cache::RegionCache::new(mock_pd.clone()), kv);
        if let Some(store_liveness) = liveness {
            client = client.with_store_liveness(store_liveness);
        }
        let pd_client = Arc::new(client);
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();
        (mock_pd, pd_client, sender, recorded)
    }

    #[derive(Clone, Copy, Debug)]
    enum ShortTimeoutKind {
        ServerIsBusyDeadline,
        GrpcDeadlineExceeded,
    }

    impl ShortTimeoutKind {
        fn into_result(self) -> Result<Box<dyn Any>> {
            match self {
                Self::ServerIsBusyDeadline => region_err(errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy {
                        reason: "deadline is exceeded".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                Self::GrpcDeadlineExceeded => {
                    Err(Error::GrpcAPI(tonic::Status::deadline_exceeded("timeout")))
                }
            }
        }
    }

    #[tokio::test]
    async fn test_cop_sender_inherits_transaction_replica_read_and_send_options_overrides() {
        let region = make_multi_region(10, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (_mock_pd, pd_client, _sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            |attempt, _| ok(&format!("store-{}", attempt.store_id)),
        );
        let mut txn = crate::Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            crate::TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        txn.set_replica_read(ReplicaRead::follower());
        let sender = txn.cop_sender().unwrap();
        assert_eq!(sender.replica_read(), &ReplicaRead::follower());

        let locs = sender
            .locate_key_ranges(&mut bo(), &[(vec![1], vec![5])])
            .await
            .unwrap();
        assert_eq!(locs[0].ver_id, region.ver_id());

        let mut req_with_stale = coprocessor::Request::default();
        req_with_stale
            .context
            .get_or_insert_with(Default::default)
            .stale_read = true;

        // 1. Default inherits `Transaction::replica_read` (`Follower`), clearing `stale_read`.
        let res1 = sender
            .send(
                &mut bo(),
                &region.ver_id(),
                req_with_stale.clone(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_ne!(res1.rpc_ctx.unwrap().store_id, 41);

        // 2. Per-call `CopSendOptions` overrides sender default to `Leader`.
        let res2 = sender
            .send_with_options(
                &mut bo(),
                &region.ver_id(),
                req_with_stale.clone(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                CopSendOptions::new().replica_read(ReplicaRead::leader()),
            )
            .await
            .unwrap();
        assert_eq!(res2.rpc_ctx.unwrap().store_id, 41);

        // 3. `set_replica_read` updates subsequent `send` calls.
        let mut sender = sender;
        sender.set_replica_read(ReplicaRead::prefer_leader());
        assert_eq!(sender.replica_read(), &ReplicaRead::prefer_leader());
        let res3 = sender
            .send(
                &mut bo(),
                &region.ver_id(),
                req_with_stale,
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res3.rpc_ctx.unwrap().store_id, 41);

        let attempts = recorded.lock().unwrap();
        assert_eq!(attempts.len(), 3);
        assert!(attempts[0].replica_read);
        assert!(!attempts[0].stale_read);
        assert_ne!(attempts[0].store_id, 41);
        assert!(!attempts[1].replica_read);
        assert!(!attempts[1].stale_read);
        assert_eq!(attempts[1].store_id, 41);
        assert!(!attempts[2].replica_read);
        assert!(!attempts[2].stale_read);
        assert_eq!(attempts[2].store_id, 41);
    }

    #[tokio::test(start_paused = true)]
    async fn test_follower_mode_targets_followers_only_preserves_leader_and_falls_back_on_busy() {
        let region = make_multi_region(11, vec![], vec![20], 1, &[41, 42, 43], 41);
        let phase = Arc::new(AtomicUsize::new(0));
        let phase_hook = phase.clone();
        let seen_in_phase3 = Arc::new(AtomicUsize::new(0));
        let seen_in_phase3_hook = seen_in_phase3.clone();
        let (_mock_pd, pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |attempt, _| match phase_hook.load(Ordering::SeqCst) {
                0 => ok("follower-ok"),
                1 => {
                    if attempt.store_id == 41 {
                        ok("leader-fallback-ok")
                    } else {
                        region_err(errorpb::Error {
                            server_is_busy: Some(Default::default()),
                            ..Default::default()
                        })
                    }
                }
                _ => {
                    if seen_in_phase3_hook.fetch_add(1, Ordering::SeqCst) < 3 {
                        region_err(errorpb::Error {
                            server_is_busy: Some(Default::default()),
                            ..Default::default()
                        })
                    } else {
                        ok("round2-ok")
                    }
                }
            },
        );
        let sender = base_sender.with_replica_read(ReplicaRead::follower());
        let mut backoff = Backoff::time_budget(20_000).start();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        // Phase 0: normal follower read hits 42 or 43 with `replica_read = true`, leader unchanged.
        for _ in 0..8 {
            let res = sender
                .send(
                    &mut backoff,
                    &region.ver_id(),
                    coprocessor::Request::default(),
                    crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                )
                .await
                .unwrap();
            assert_eq!(res.resp.data, b"follower-ok");
            let store_id = res.rpc_ctx.unwrap().store_id;
            assert!(store_id == 42 || store_id == 43);
        }
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&region.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );

        // Phase 1: both followers return ServerIsBusy -> falls back to leader (replica_read = false)
        // with 0 sleeps.
        recorded.lock().unwrap().clear();
        phase.store(1, Ordering::SeqCst);
        let sleep_before = backoff.total_sleep_ms();
        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"leader-fallback-ok");
        assert_eq!(backoff.total_sleep_ms(), sleep_before);
        let phase1_attempts = recorded.lock().unwrap().clone();
        assert_eq!(phase1_attempts.len(), 3);
        assert!(phase1_attempts[0].replica_read && phase1_attempts[0].store_id != 41);
        assert!(phase1_attempts[1].replica_read && phase1_attempts[1].store_id != 41);
        assert!(!phase1_attempts[2].replica_read && phase1_attempts[2].store_id == 41);

        // Phase 2: all 3 replicas return ServerIsBusy once -> ServerBusy backoff once, resets round.
        recorded.lock().unwrap().clear();
        phase.store(2, Ordering::SeqCst);
        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"round2-ok");
        assert!(backoff.total_sleep_ms() > sleep_before);
        assert_eq!(recorded.lock().unwrap().len(), 4);
    }

    /// SR0: `CopStaleRead` as TiDB's `copIteratorWorker` sets it (coprocessor.go:1375-1379).
    #[tokio::test]
    async fn test_cop_stale_read_data_is_not_ready_and_meet_lock_fallback() {
        let region = make_multi_region(14, vec![], vec![20], 1, &[41, 42, 43], 41);
        let labels = std::collections::HashMap::from([
            (41, vec![store_label("zone", "west")]),
            (42, vec![store_label("zone", "east")]),
            (43, vec![store_label("zone", "west")]),
        ]);
        let (_mock_pd, _pd_client, sender, recorded) =
            setup_cached_sender(vec![region.clone()], labels, None, |attempt, _| {
                if attempt.stale_read {
                    region_err(errorpb::Error {
                        data_is_not_ready: Some(errorpb::DataIsNotReady {
                            region_id: 14,
                            peer_id: attempt.peer_id,
                            safe_ts: 1,
                        }),
                        ..Default::default()
                    })
                } else {
                    ok(&format!("store-{}", attempt.store_id))
                }
            });
        // The sender's policy is a follower read; the stale setting overrides it.
        let sender = sender.with_replica_read(ReplicaRead::follower());
        let east = CopSendOptions::new()
            .replica_read(ReplicaRead::leader().with_match_labels([store_label("zone", "east")]));
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        let send = |stale| {
            let east = east.clone();
            let sender = &sender;
            let ver_id = region.ver_id();
            async move {
                sender
                    .send_with_stale_read(
                        &mut bo(),
                        &ver_id,
                        coprocessor::Request::default(),
                        crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                        east,
                        stale,
                    )
                    .await
                    .unwrap()
            }
        };
        let take = || {
            std::mem::take(&mut *recorded.lock().unwrap())
                .into_iter()
                .map(|a| (a.store_id, a.replica_read, a.stale_read))
                .collect::<Vec<_>>()
        };

        // Stale + Mixed: the label-matching follower as a stale read; `DataIsNotReady` moves
        // the request to the leader as a leader read, with no backoff.
        let res = send(CopStaleRead::StaleWithMixed).await;
        assert_eq!(res.resp.data, b"store-41");
        assert_eq!(take(), vec![(42, false, true), (41, false, false)]);

        // Meet-lock fallback: a leader read, whatever the replica read policy.
        let res = send(CopStaleRead::MeetLockFallback).await;
        assert_eq!(res.resp.data, b"store-41");
        assert_eq!(take(), vec![(41, false, false)]);

        // Off: the same as `send_with_options` (here a leader read, no `stale_read`).
        let res = send(CopStaleRead::Off).await;
        assert_eq!(res.resp.data, b"store-41");
        assert_eq!(take(), vec![(41, false, false)]);
        assert_eq!(backoff.total_sleep_ms(), 0);
    }

    #[tokio::test]
    async fn test_mixed_mode_without_labels_skips_label_rpc_and_distributes_across_replicas() {
        let region = make_multi_region(12, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (_mock_pd, pd_client, base_sender, recorded) =
            setup_cached_sender(vec![region.clone()], Default::default(), None, |_, _| {
                ok("mixed-ok")
            });
        let sender = base_sender.with_replica_read(ReplicaRead::mixed());
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        let mut hit_stores = std::collections::HashSet::new();
        for _ in 0..64 {
            sender
                .send(
                    &mut backoff,
                    &region.ver_id(),
                    coprocessor::Request::default(),
                    crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                )
                .await
                .unwrap();
            let last = recorded.lock().unwrap().last().cloned().unwrap();
            assert_eq!(last.replica_read, last.store_id != 41);
            assert!(!last.stale_read);
            hit_stores.insert(last.store_id);
        }
        assert_eq!(pd_client.store_labels_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            hit_stores.len(),
            3,
            "expected all 3 voters to receive reads"
        );
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&region.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );
    }

    #[tokio::test]
    async fn test_mixed_mode_match_labels_preference_and_follower_beats_unmatched_leader() {
        let region = make_multi_region(13, vec![], vec![20], 1, &[41, 42, 43], 41);
        let labels_a = std::collections::HashMap::from([
            (41, vec![store_label("zone", "east")]),
            (42, vec![store_label("zone", "east")]),
            (43, vec![store_label("zone", "west")]),
        ]);
        let (_mock_pd_a, pd_client_a, base_sender_a, recorded_a) =
            setup_cached_sender(vec![region.clone()], labels_a, None, |_, _| ok("a"));
        let sender_a = base_sender_a.with_replica_read(
            ReplicaRead::mixed().with_match_labels([store_label("zone", "east")]),
        );
        sender_a
            .locate_key_ranges(&mut bo(), &[(vec![1], vec![5])])
            .await
            .unwrap();
        for _ in 0..4 {
            sender_a
                .send(
                    &mut bo(),
                    &region.ver_id(),
                    coprocessor::Request::default(),
                    crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                )
                .await
                .unwrap();
        }
        assert_eq!(pd_client_a.store_labels_calls.load(Ordering::SeqCst), 12);
        {
            let attempts_a = recorded_a.lock().unwrap();
            assert!(
                attempts_a
                    .iter()
                    .all(|a| a.store_id == 41 && !a.replica_read),
                "matching leader 41 should beat matching follower 42: {attempts_a:?}"
            );
        }

        // Now leader 41 does not match while follower 42 matches -> 42 wins.
        let labels_b = std::collections::HashMap::from([
            (41, vec![store_label("zone", "west")]),
            (42, vec![store_label("zone", "east")]),
            (43, vec![store_label("zone", "west")]),
        ]);
        let (_mock_pd_b, pd_client_b, base_sender_b, recorded_b) =
            setup_cached_sender(vec![region.clone()], labels_b, None, |_, _| ok("b"));
        let sender_b = base_sender_b.with_replica_read(
            ReplicaRead::mixed().with_match_labels([store_label("zone", "east")]),
        );
        sender_b
            .locate_key_ranges(&mut bo(), &[(vec![1], vec![5])])
            .await
            .unwrap();
        for _ in 0..4 {
            sender_b
                .send(
                    &mut bo(),
                    &region.ver_id(),
                    coprocessor::Request::default(),
                    crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                )
                .await
                .unwrap();
        }
        {
            let attempts_b = recorded_b.lock().unwrap();
            assert!(
                attempts_b
                    .iter()
                    .all(|a| a.store_id == 42 && a.replica_read && !a.stale_read),
                "matching follower 42 should beat non-matching leader 41: {attempts_b:?}"
            );
        }
        assert_eq!(
            pd_client_b
                .cached_region_for_ver_id(&region.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );
    }

    #[tokio::test]
    async fn test_prefer_leader_mode_prefers_healthy_leader_and_falls_back_on_busy_or_unreachable()
    {
        let region = make_multi_region(14, vec![], vec![20], 1, &[41, 42, 43], 41);
        let leader_busy = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let leader_busy_hook = leader_busy.clone();
        let leader_unreachable = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let leader_unreachable_hook = leader_unreachable.clone();
        let liveness = crate::store::StoreLiveness::new(Arc::new(move |store_id| {
            let unreach = leader_unreachable_hook.clone();
            Box::pin(async move {
                if store_id == 41 && unreach.load(Ordering::SeqCst) {
                    Some(Liveness::Unreachable)
                } else {
                    Some(Liveness::Reachable)
                }
            })
        }));
        let (_mock_pd, pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            Some(liveness),
            move |attempt, _| {
                if attempt.store_id == 41 && leader_busy_hook.load(Ordering::SeqCst) {
                    region_err(errorpb::Error {
                        server_is_busy: Some(Default::default()),
                        ..Default::default()
                    })
                } else {
                    ok("ok")
                }
            },
        );
        let sender = base_sender.with_replica_read(ReplicaRead::prefer_leader());
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        // 1. Healthy leader: hits 41 (`replica_read = false`).
        sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(recorded.lock().unwrap()[0].store_id, 41);
        assert!(!recorded.lock().unwrap()[0].replica_read);

        // 2. Leader ServerIsBusy: fast-retries follower with 0 sleeps.
        recorded.lock().unwrap().clear();
        leader_busy.store(true, Ordering::SeqCst);
        sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(backoff.total_sleep_ms(), 0);
        let busy_attempts = recorded.lock().unwrap().clone();
        assert_eq!(busy_attempts.len(), 2);
        assert_eq!(busy_attempts[0].store_id, 41);
        assert!(busy_attempts[1].replica_read && busy_attempts[1].store_id != 41);

        // 3. Leader Unreachable: skips 41 cleanly, hits follower.
        recorded.lock().unwrap().clear();
        leader_busy.store(false, Ordering::SeqCst);
        leader_unreachable.store(true, Ordering::SeqCst);
        assert_eq!(
            pd_client.store_liveness().unwrap().check(41).await,
            Liveness::Unreachable
        );
        sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        let unreach_attempts = recorded.lock().unwrap().clone();
        assert_eq!(unreach_attempts.len(), 1);
        assert!(unreach_attempts[0].replica_read && unreach_attempts[0].store_id != 41);
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&region.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );
    }

    #[rstest::rstest]
    #[case(ShortTimeoutKind::ServerIsBusyDeadline)]
    #[case(ShortTimeoutKind::GrpcDeadlineExceeded)]
    #[tokio::test(start_paused = true)]
    async fn test_short_read_timeout_leader_failover_across_followers(
        #[case] kind: ShortTimeoutKind,
    ) {
        let region = make_multi_region(15, vec![], vec![20], 1, &[41, 42, 43], 41);
        let fail_first_follower = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_first_follower_hook = fail_first_follower.clone();
        let failed_follower_store = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let failed_follower_store_hook = failed_follower_store.clone();
        let (mock_pd, pd_client, sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |attempt, _| {
                if attempt.store_id == 41 {
                    return kind.into_result();
                }
                if fail_first_follower_hook.load(Ordering::SeqCst)
                    && failed_follower_store_hook
                        .compare_exchange(0, attempt.store_id, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    return kind.into_result();
                }
                ok("follower-failover-ok")
            },
        );
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        let mut req = coprocessor::Request::default();
        req.context
            .get_or_insert_with(Default::default)
            .max_execution_duration_ms = 100;

        // 1. Leader times out -> first healthy follower succeeds (`replica_read = true`, 0 sleep).
        let res1 = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                req.clone(),
                Duration::from_millis(100),
            )
            .await
            .unwrap();
        assert_eq!(res1.resp.data, b"follower-failover-ok");
        let chosen1 = res1.rpc_ctx.unwrap().store_id;
        assert!(chosen1 == 42 || chosen1 == 43);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert!(pd_client
            .cached_region_for_ver_id(&region.ver_id())
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&region.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );
        let a1 = recorded.lock().unwrap().clone();
        assert_eq!(a1.len(), 2);
        assert!(
            !a1[0].replica_read && a1[0].store_id == 41 && a1[0].max_execution_duration_ms == 100
        );
        assert!(
            a1[1].replica_read
                && a1[1].store_id == chosen1
                && a1[1].max_execution_duration_ms == 100
        );

        // 2. Leader + 1st follower time out -> 2nd follower succeeds.
        recorded.lock().unwrap().clear();
        failed_follower_store.store(0, Ordering::SeqCst);
        fail_first_follower.store(true, Ordering::SeqCst);
        let res2 = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                req,
                Duration::from_millis(100),
            )
            .await
            .unwrap();
        assert_eq!(res2.resp.data, b"follower-failover-ok");
        let chosen2 = res2.rpc_ctx.unwrap().store_id;
        assert!(chosen2 == 42 || chosen2 == 43);
        assert_ne!(chosen2, failed_follower_store.load(Ordering::SeqCst));
        assert_eq!(backoff.total_sleep_ms(), 0);
        let a2 = recorded.lock().unwrap().clone();
        assert_eq!(a2.len(), 3);
        assert!(!a2[0].replica_read && a2[0].store_id == 41);
        assert!(
            a2[1].replica_read && a2[1].store_id == failed_follower_store.load(Ordering::SeqCst)
        );
        assert!(a2[2].replica_read && a2[2].store_id == chosen2);
        assert!(a2.iter().all(|a| a.max_execution_duration_ms == 100));

        // 3. Even if caller sets only RPC timeout < READ_TIMEOUT_SHORT (max_execution_duration_ms=0),
        // failover still activates cleanly.
        recorded.lock().unwrap().clear();
        failed_follower_store.store(0, Ordering::SeqCst);
        let res3 = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                Duration::from_millis(150),
            )
            .await
            .unwrap();
        assert_eq!(res3.resp.data, b"follower-failover-ok");
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
    }

    #[rstest::rstest]
    #[case(ShortTimeoutKind::ServerIsBusyDeadline)]
    #[case(ShortTimeoutKind::GrpcDeadlineExceeded)]
    #[tokio::test(start_paused = true)]
    async fn test_short_read_timeout_all_replicas_exhausted_returns_fake_epoch_not_match_and_outer_retries_default(
        #[case] kind: ShortTimeoutKind,
    ) {
        let region = make_multi_region(16, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (mock_pd, pd_client, sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |attempt, cop| {
                if attempt.max_execution_duration_ms > 0 {
                    kind.into_result()
                } else {
                    assert!(cop.context.as_ref().unwrap().max_execution_duration_ms == 0);
                    ok("default-timeout-ok")
                }
            },
        );
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        let mut short_req = coprocessor::Request::default();
        short_req
            .context
            .get_or_insert_with(Default::default)
            .max_execution_duration_ms = 100;

        let res1 = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                short_req,
                Duration::from_millis(100),
            )
            .await
            .unwrap();
        let region_err = res1.resp.region_error.expect("pseudo EpochNotMatch");
        assert!(region_err.epoch_not_match.is_some());
        assert!(res1.rpc_ctx.is_none());
        assert_eq!(backoff.total_sleep_ms(), 0);
        // Region cache must NOT be invalidated on short-timeout exhaustion.
        assert!(pd_client
            .cached_region_for_ver_id(&region.ver_id())
            .await
            .unwrap()
            .is_some());
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);

        let a1 = recorded.lock().unwrap().clone();
        assert_eq!(a1.len(), 3);
        assert_eq!(a1[0].store_id, 41);
        assert!(!a1[0].replica_read);
        assert!(a1[1].replica_read && a1[2].replica_read);
        let followers: std::collections::HashSet<u64> =
            [a1[1].store_id, a1[2].store_id].into_iter().collect();
        assert_eq!(followers, std::collections::HashSet::from([42, 43]));

        // Outer caller (`handle_cop_response`) sleeps BoRegionMiss once and retries with default timeout.
        CopSender::<RegionCachePdClient>::backoff(
            &mut backoff,
            BackoffType::RegionMiss,
            Error::RegionError(region_err),
        )
        .await
        .unwrap();
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        recorded.lock().unwrap().clear();
        let res2 = sender
            .send(
                &mut backoff,
                &locs[0].ver_id,
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res2.resp.data, b"default-timeout-ok");
        assert_eq!(res2.rpc_ctx.unwrap().store_id, 41);
        let a2 = recorded.lock().unwrap().clone();
        assert_eq!(a2.len(), 1);
        assert_eq!(a2[0].store_id, 41);
        assert!(!a2[0].replica_read);
    }

    #[tokio::test(start_paused = true)]
    async fn test_non_short_timeout_deadline_server_is_busy_does_not_fail_over_to_follower() {
        let region = make_multi_region(17, vec![], vec![20], 1, &[41, 42, 43], 41);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let (_mock_pd, _pd_client, sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |_, _| {
                if calls_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    ShortTimeoutKind::ServerIsBusyDeadline.into_result()
                } else {
                    ok("leader-retried-ok")
                }
            },
        );
        let mut backoff = Backoff::time_budget(20_000).start();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        let mut req = coprocessor::Request::default();
        req.context
            .get_or_insert_with(Default::default)
            .max_execution_duration_ms =
            crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT.as_millis() as u64;

        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                req,
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"leader-retried-ok");
        assert!(backoff.total_sleep_ms() > 0);
        let attempts = recorded.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts.iter().all(|a| a.store_id == 41 && !a.replica_read));
    }

    #[tokio::test]
    async fn test_not_leader_on_follower_in_region_hint_updates_leader_and_retries_without_sleep() {
        let region = make_multi_region(18, vec![], vec![20], 1, &[41, 42, 43], 41);
        let hint_peer = region.region.peers[2].clone(); // store 43
        let hint_peer_hook = hint_peer.clone();
        let labels = std::collections::HashMap::from([
            (41, vec![store_label("zone", "west")]),
            (42, vec![store_label("zone", "east")]),
            (43, vec![store_label("zone", "west")]),
        ]);
        let (_mock_pd, pd_client, base_sender, recorded) =
            setup_cached_sender(vec![region.clone()], labels, None, move |attempt, _| {
                if attempt.store_id == 43 && !attempt.replica_read {
                    ok("new-leader-43")
                } else {
                    region_err(errorpb::Error {
                        not_leader: Some(errorpb::NotLeader {
                            region_id: 18,
                            leader: Some(hint_peer_hook.clone()),
                        }),
                        ..Default::default()
                    })
                }
            });
        let sender = base_sender.with_replica_read(
            ReplicaRead::follower().with_match_labels([store_label("zone", "east")]),
        );
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"new-leader-43");
        assert_eq!(res.rpc_ctx.unwrap().store_id, 43);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&region.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader,
            Some(hint_peer)
        );
        let attempts = recorded.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts[0].replica_read);
        assert_eq!(attempts[1].store_id, 43);
        assert!(!attempts[1].replica_read);
    }

    #[tokio::test]
    async fn test_not_leader_on_follower_out_of_region_hint_invalidates_region_and_returns_without_sleep(
    ) {
        let region = make_multi_region(19, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (_mock_pd, pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |_, _| {
                region_err(errorpb::Error {
                    not_leader: Some(errorpb::NotLeader {
                        region_id: 19,
                        leader: Some(metapb::Peer {
                            id: 999,
                            store_id: 99,
                            ..Default::default()
                        }),
                    }),
                    ..Default::default()
                })
            },
        );
        let sender = base_sender.with_replica_read(ReplicaRead::follower());
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert!(res
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.not_leader.as_ref())
            .is_some());
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert!(pd_client
            .cached_region_for_ver_id(&region.ver_id())
            .await
            .unwrap()
            .is_none());
        assert_eq!(recorded.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_not_leader_none_on_follower_backs_off_region_scheduling_and_tries_next_replica() {
        let region = make_multi_region(20, vec![], vec![20], 1, &[41, 42, 43], 41);
        let first_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let first_done_hook = first_done.clone();
        let (mock_pd, pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |_, _| {
                if !first_done_hook.swap(true, Ordering::SeqCst) {
                    region_err(errorpb::Error {
                        not_leader: Some(errorpb::NotLeader {
                            region_id: 20,
                            leader: None,
                        }),
                        ..Default::default()
                    })
                } else {
                    ok("next-replica-ok")
                }
            },
        );
        let sender = base_sender.with_replica_read(ReplicaRead::follower());
        let mut backoff = Backoff::time_budget(20_000).start();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"next-replica-ok");
        assert!(backoff.total_sleep_ms() > 0);
        assert!(pd_client
            .cached_region_for_ver_id(&region.ver_id())
            .await
            .unwrap()
            .is_some());
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        let attempts = recorded.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert_ne!(attempts[0].store_id, attempts[1].store_id);
    }

    #[tokio::test]
    async fn test_region_not_found_on_follower_invalidates_cache_and_retries_cached_leader_or_returns(
    ) {
        let region = make_multi_region(21, vec![], vec![20], 1, &[41, 42, 43], 41);
        let updated_region = make_multi_region(21, vec![], vec![20], 2, &[41, 42, 43], 41);
        let leader_also_missing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let leader_also_missing_hook = leader_also_missing.clone();
        let (mock_pd, pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |attempt, _| {
                if attempt.store_id == 41 && !leader_also_missing_hook.load(Ordering::SeqCst) {
                    ok("leader-recovery-ok")
                } else {
                    region_err(errorpb::Error {
                        region_not_found: Some(errorpb::RegionNotFound { region_id: 21 }),
                        ..Default::default()
                    })
                }
            },
        );
        let sender = base_sender.with_replica_read(ReplicaRead::follower());
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        // 1. Follower returns RegionNotFound -> immediately hard-invalidates region cache and
        // retries cached leader 41 on existing route (`replica_read = false`, 0 sleep, 0 PD call).
        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"leader-recovery-ok");
        assert_eq!(res.rpc_ctx.unwrap().store_id, 41);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert!(pd_client
            .cached_region_for_ver_id(&region.ver_id())
            .await
            .unwrap()
            .is_none());
        let a1 = recorded.lock().unwrap().clone();
        assert_eq!(a1.len(), 2);
        assert!(a1[0].replica_read && a1[0].store_id != 41);
        assert!(!a1[1].replica_read && a1[1].store_id == 41);

        // 2. Re-locate refreshed region, now BOTH follower and leader return RegionNotFound ->
        // invalidates cache and returns RegionNotFound to caller without sleeping.
        *mock_pd.regions_by_key.lock().unwrap() = vec![updated_region.clone()];
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        assert_eq!(locs[0].ver_id, updated_region.ver_id());
        recorded.lock().unwrap().clear();
        leader_also_missing.store(true, Ordering::SeqCst);
        let res2 = sender
            .send(
                &mut backoff,
                &updated_region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert!(res2
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.region_not_found.as_ref())
            .is_some());
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert!(pd_client
            .cached_region_for_ver_id(&updated_region.ver_id())
            .await
            .unwrap()
            .is_none());
        let a2 = recorded.lock().unwrap().clone();
        assert_eq!(a2.len(), 2);
        assert!(a2[0].replica_read);
        assert!(!a2[1].replica_read && a2[1].store_id == 41);
    }

    #[tokio::test]
    async fn test_flashback_in_progress_on_follower_switches_to_leader_and_leader_fails_immediately(
    ) {
        let region = make_multi_region(22, vec![], vec![20], 1, &[41, 42, 43], 41);
        let leader_flashback = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let leader_flashback_hook = leader_flashback.clone();
        let (_mock_pd, _pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |attempt, _| {
                if attempt.store_id == 41 && !leader_flashback_hook.load(Ordering::SeqCst) {
                    ok("leader-ok")
                } else {
                    region_err(errorpb::Error {
                        flashback_in_progress: Some(errorpb::FlashbackInProgress {
                            region_id: 22,
                            flashback_start_ts: 88,
                        }),
                        ..Default::default()
                    })
                }
            },
        );
        let sender = base_sender.with_replica_read(ReplicaRead::follower());
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        // 1. Follower returns FlashbackInProgress -> switches to Leader mode and retries leader 41.
        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"leader-ok");
        assert_eq!(backoff.total_sleep_ms(), 0);
        let a1 = recorded.lock().unwrap().clone();
        assert_eq!(a1.len(), 2);
        assert!(a1[0].replica_read && a1[0].store_id != 41);
        assert!(!a1[1].replica_read && a1[1].store_id == 41);

        // 2. Follower AND leader return FlashbackInProgress -> terminal Err(RegionError) at once.
        recorded.lock().unwrap().clear();
        leader_flashback.store(true, Ordering::SeqCst);
        let err = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::RegionError(ref re) if re.flashback_in_progress.is_some()
        ));
        assert_eq!(backoff.total_sleep_ms(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_read_index_not_ready_on_follower_backs_off_without_invalidating_and_advances() {
        let region = make_multi_region(23, vec![], vec![20], 1, &[41, 42, 43], 41);
        let fail_count = Arc::new(AtomicUsize::new(0));
        let fail_count_hook = fail_count.clone();
        let (mock_pd, pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |_, _| {
                if fail_count_hook.fetch_add(1, Ordering::SeqCst) < 3 {
                    region_err(errorpb::Error {
                        read_index_not_ready: Some(Default::default()),
                        ..Default::default()
                    })
                } else {
                    ok("after-split-ok")
                }
            },
        );
        let sender = base_sender.with_replica_read(ReplicaRead::follower());
        let mut backoff = Backoff::time_budget(20_000).start();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        // Fails once on each of the 3 replicas (`42`/`43` -> `41`), keeping the region cache
        // intact, then resets the round and succeeds on attempt 4.
        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"after-split-ok");
        assert!(backoff.total_sleep_ms() > 0);
        assert!(pd_client
            .cached_region_for_ver_id(&region.ver_id())
            .await
            .unwrap()
            .is_some());
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);

        let attempts = recorded.lock().unwrap();
        assert_eq!(attempts.len(), 4);
        let first_round_stores: std::collections::HashSet<u64> =
            attempts[..3].iter().map(|a| a.store_id).collect();
        assert_eq!(
            first_round_stores.len(),
            3,
            "first 3 attempts must walk all 3 untried replicas: {attempts:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_store_liveness_skips_unreachable_candidates_and_updates_on_connection_error() {
        let region1 = make_multi_region(24, vec![], vec![10], 1, &[41, 42, 43], 41);
        let region2 = make_multi_region(25, vec![10], vec![20], 1, &[41, 42, 43], 41);
        let store_41_dead = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let store_41_dead_hook = store_41_dead.clone();
        let store_42_dead = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let store_42_dead_hook = store_42_dead.clone();
        let liveness = crate::store::StoreLiveness::new(Arc::new(move |store_id| {
            let dead_41 = store_41_dead_hook.load(Ordering::SeqCst);
            let dead_42 = store_42_dead_hook.load(Ordering::SeqCst);
            Box::pin(async move {
                if (store_id == 41 && dead_41) || (store_id == 42 && dead_42) {
                    Some(Liveness::Unreachable)
                } else {
                    Some(Liveness::Reachable)
                }
            })
        }));
        let store_41_down_rpc = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let store_41_down_rpc_hook = store_41_down_rpc.clone();
        let (_mock_pd, pd_client, sender, recorded) = setup_cached_sender(
            vec![region1.clone(), region2.clone()],
            Default::default(),
            Some(liveness),
            move |attempt, _| {
                if attempt.store_id == 41 && store_41_down_rpc_hook.load(Ordering::SeqCst) {
                    Err(Error::GrpcAPI(tonic::Status::unavailable("conn refused")))
                } else {
                    ok(&format!("store-{}", attempt.store_id))
                }
            },
        );
        assert_eq!(
            pd_client.store_liveness().unwrap().check(42).await,
            Liveness::Unreachable
        );
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![15])])
            .await
            .unwrap();

        // 1. Follower mode skips Unreachable follower 42 and picks healthy follower 43.
        let res1 = sender
            .send_with_options(
                &mut backoff,
                &region1.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                CopSendOptions::new().replica_read(ReplicaRead::follower()),
            )
            .await
            .unwrap();
        assert_eq!(res1.rpc_ctx.unwrap().store_id, 43);

        // 2. Store 41 fails with Status::unavailable -> check_store_liveness transitions 41 to
        // Unreachable, falls back to healthy voter 43 (`replica_read = false`) and updates leader.
        recorded.lock().unwrap().clear();
        store_41_dead.store(true, Ordering::SeqCst);
        store_41_down_rpc.store(true, Ordering::SeqCst);
        let res2 = sender
            .send(
                &mut backoff,
                &region1.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res2.rpc_ctx.unwrap().store_id, 43);
        assert_eq!(
            pd_client.store_liveness().unwrap().get(41),
            Liveness::Unreachable
        );
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&region1.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            43
        );
        let a2 = recorded.lock().unwrap().clone();
        assert_eq!(a2.len(), 2);
        assert_eq!(a2[0].store_id, 41);
        assert_eq!(a2[1].store_id, 43);
        assert!(!a2[1].replica_read);

        // 3. Subsequent request on region2 skips already-Unreachable leader 41 immediately without
        // dispatching to 41.
        recorded.lock().unwrap().clear();
        let res3 = sender
            .send(
                &mut backoff,
                &region2.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res3.rpc_ctx.unwrap().store_id, 43);
        let a3 = recorded.lock().unwrap();
        assert_eq!(a3.len(), 1);
        assert_eq!(a3[0].store_id, 43);
        assert!(!a3[0].replica_read);
    }

    #[tokio::test]
    async fn test_follower_read_preserves_read_lock_hints() {
        let region = make_multi_region(26, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (_mock_pd, _pd_client, base_sender, recorded) =
            setup_cached_sender(vec![region.clone()], Default::default(), None, |_, _| {
                ok("hints-ok")
            });
        let sender = base_sender.with_replica_read(ReplicaRead::follower());
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        sender.lock_hints().put_resolved([50]);
        sender.lock_hints().put_committed([60]);

        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"hints-ok");
        let attempts = recorded.lock().unwrap();
        assert_eq!(attempts.len(), 1);
        assert!(attempts[0].replica_read);
        assert_eq!(attempts[0].resolved_locks, vec![50]);
        assert_eq!(attempts[0].committed_locks, vec![60]);
    }

    #[tokio::test(start_paused = true)]
    async fn test_cop_epoch_not_match_split_updates_cache_without_pd_calls_or_inner_sleep() {
        let r470 = make_multi_region(470, vec![], vec![20], 1, &[41, 42], 41);
        let child_left = make_multi_region(470, vec![], vec![10], 2, &[42, 41], 42);
        let child_right = make_multi_region(471, vec![10], vec![20], 2, &[43], 43);

        let left_meta = (*child_left.region).clone();
        let right_meta = (*child_right.region).clone();
        let (mock_pd, pd_client, sender, recorded) = setup_cached_sender(
            vec![r470.clone()],
            Default::default(),
            None,
            move |_attempt, cop| {
                let ctx = cop.context.as_ref().unwrap();
                if ctx.region_epoch.as_ref().unwrap().version < 2 {
                    return region_err(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![left_meta.clone(), right_meta.clone()],
                        }),
                        ..Default::default()
                    });
                }
                ok(&format!("region-{}", ctx.region_id))
            },
        );

        let mut backoff = bo();
        let initial_locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![18])])
            .await
            .unwrap();
        assert_eq!(initial_locs.len(), 1);
        assert_eq!(initial_locs[0].ver_id, r470.ver_id());
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);

        let start = tokio::time::Instant::now();
        let res = sender
            .send(
                &mut backoff,
                &r470.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert!(res
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.epoch_not_match.as_ref())
            .is_some());
        // Must perform zero inner sleeps so outer tidb-rs never double-sleeps.
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert!(pd_client
            .cached_region_for_ver_id(&r470.ver_id())
            .await
            .unwrap()
            .is_none());

        // Subsequent range location after split hits the updated RegionCache with 0 extra PD calls.
        let split_locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![18])])
            .await
            .unwrap();
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(split_locs.len(), 2);
        assert_eq!(split_locs[0].ver_id, child_left.ver_id());
        assert_eq!(split_locs[1].ver_id, child_right.ver_id());

        // Child left uses responding store 41 (not peer[0] = 42) as initial leader; child right uses 43.
        let res_left = sender
            .send(
                &mut backoff,
                &split_locs[0].ver_id,
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res_left.resp.data, b"region-470");
        assert_eq!(res_left.rpc_ctx.unwrap().store_id, 41);

        let res_right = sender
            .send(
                &mut backoff,
                &split_locs[1].ver_id,
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res_right.resp.data, b"region-471");
        assert_eq!(res_right.rpc_ctx.unwrap().store_id, 43);

        let log = recorded.lock().unwrap();
        assert_eq!(log.len(), 3);
        assert_eq!(log[1].store_id, 41);
        assert_eq!(log[2].store_id, 43);
    }

    #[tokio::test(start_paused = true)]
    async fn test_cop_epoch_not_match_merge_evicts_both_children_without_pd_calls() {
        let r470 = make_multi_region(470, vec![], vec![10], 1, &[41], 41);
        let r471 = make_multi_region(471, vec![10], vec![], 1, &[42], 42);
        let merged = make_multi_region(471, vec![], vec![], 2, &[43], 43);

        let merged_meta = (*merged.region).clone();
        let (mock_pd, pd_client, sender, _recorded) = setup_cached_sender(
            vec![r470.clone(), r471.clone()],
            Default::default(),
            None,
            move |_attempt, cop| {
                let ctx = cop.context.as_ref().unwrap();
                if ctx.region_epoch.as_ref().unwrap().version < 2 {
                    return region_err(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![merged_meta.clone()],
                        }),
                        ..Default::default()
                    });
                }
                ok("merged-ok")
            },
        );

        let mut backoff = bo();
        let initial_locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![25])])
            .await
            .unwrap();
        assert_eq!(initial_locs.len(), 2);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);

        let start = tokio::time::Instant::now();
        let res = sender
            .send(
                &mut backoff,
                &r470.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert!(res
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.epoch_not_match.as_ref())
            .is_some());
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert!(pd_client
            .cached_region_for_ver_id(&r470.ver_id())
            .await
            .unwrap()
            .is_none());
        assert!(pd_client
            .cached_region_for_ver_id(&r471.ver_id())
            .await
            .unwrap()
            .is_none());

        let merged_locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![25])])
            .await
            .unwrap();
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(merged_locs.len(), 1);
        assert_eq!(merged_locs[0].ver_id, merged.ver_id());

        let ok_res = sender
            .send(
                &mut backoff,
                &merged_locs[0].ver_id,
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(ok_res.resp.data, b"merged-ok");
        assert_eq!(ok_res.rpc_ctx.unwrap().store_id, 43);
    }

    #[tokio::test(start_paused = true)]
    async fn test_cop_epoch_not_match_tikv_behind_sleeps_once_and_retries_in_place() {
        let cached = make_multi_region(470, vec![], vec![20], 10, &[41], 41);
        let behind = (*make_multi_region(470, vec![], vec![20], 9, &[41], 41).region).clone();

        let first_err = Arc::new(AtomicUsize::new(0));
        let err_count = first_err.clone();
        let (mock_pd, pd_client, sender, recorded) = setup_cached_sender(
            vec![cached.clone()],
            Default::default(),
            None,
            move |_attempt, _cop| {
                if err_count.fetch_add(1, Ordering::SeqCst) == 0 {
                    return region_err(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![behind.clone()],
                        }),
                        ..Default::default()
                    });
                }
                ok("caught-up")
            },
        );

        let mut backoff = Backoff::no_jitter_backoff(5, 100, 3);
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![10])])
            .await
            .unwrap();
        assert_eq!(locs[0].ver_id, cached.ver_id());
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);

        let start = tokio::time::Instant::now();
        let res = sender
            .send(
                &mut backoff,
                &cached.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"caught-up");
        assert!(res.resp.region_error.is_none());
        assert!(start.elapsed() >= Duration::from_millis(5));
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&cached.ver_id())
                .await
                .unwrap()
                .map(|r| r.ver_id().ver),
            Some(10)
        );
        assert_eq!(recorded.lock().unwrap().len(), 2);
    }

    #[rstest::rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test(start_paused = true)]
    async fn test_cop_epoch_not_match_empty_or_invalid_invalidates_without_inner_sleep(
        #[case] empty_current_regions: bool,
    ) {
        let r470 = make_multi_region(470, vec![], vec![20], 1, &[41], 41);
        let invalid_regions = if empty_current_regions {
            vec![]
        } else {
            vec![metapb::Region {
                id: 471,
                start_key: vec![],
                end_key: vec![20],
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 2,
                }),
                peers: vec![],
                ..Default::default()
            }]
        };

        let (_mock_pd, pd_client, sender, _recorded) = setup_cached_sender(
            vec![r470.clone()],
            Default::default(),
            None,
            move |_attempt, _cop| {
                region_err(errorpb::Error {
                    epoch_not_match: Some(errorpb::EpochNotMatch {
                        current_regions: invalid_regions.clone(),
                    }),
                    ..Default::default()
                })
            },
        );

        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![10])])
            .await
            .unwrap();
        let start = tokio::time::Instant::now();
        let res = sender
            .send(
                &mut backoff,
                &r470.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert!(res
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.epoch_not_match.as_ref())
            .is_some());
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert!(pd_client
            .cached_region_for_ver_id(&r470.ver_id())
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn test_cop_stale_command_retries_in_place_without_backoff_or_cache_invalidation() {
        // 1. Leader mode: leader 41 returns StaleCommand twice, then NotLeader(Some(42)) ->
        // retries with 0 sleeps, 0 cache invalidation, and 0 PD calls.
        let r480 = make_multi_region(480, vec![], vec![20], 1, &[41, 42, 43], 41);
        let peer_42 = r480
            .region
            .peers
            .iter()
            .find(|p| p.store_id == 42)
            .unwrap()
            .clone();
        let peer_42_hint = peer_42.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let (mock_pd, pd_client, sender, recorded) = setup_cached_sender(
            vec![r480.clone()],
            Default::default(),
            None,
            move |attempt, _| {
                let step = calls_hook.fetch_add(1, Ordering::SeqCst);
                if step < 2 {
                    assert_eq!(attempt.store_id, 41);
                    region_err(errorpb::Error {
                        stale_command: Some(Default::default()),
                        ..Default::default()
                    })
                } else if step == 2 {
                    assert_eq!(attempt.store_id, 41);
                    region_err(errorpb::Error {
                        not_leader: Some(errorpb::NotLeader {
                            region_id: 480,
                            leader: Some(peer_42_hint.clone()),
                        }),
                        ..Default::default()
                    })
                } else {
                    ok("recovered-from-stale-command")
                }
            },
        );
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![10])])
            .await
            .unwrap();
        let start = tokio::time::Instant::now();
        let res = sender
            .send(
                &mut backoff,
                &r480.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"recovered-from-stale-command");
        assert_eq!(res.rpc_ctx.unwrap().store_id, 42);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&r480.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            42
        );
        assert_eq!(recorded.lock().unwrap().len(), 4);

        // 2. Leader mode fallback after 10 leader attempts on StaleCommand: steps to voter 42
        // (`replica_read = false`) and updates leader without invalidation or backoff.
        let r481 = make_multi_region(481, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (mock_pd2, pd_client2, sender2, recorded2) = setup_cached_sender(
            vec![r481.clone()],
            Default::default(),
            None,
            move |attempt, _| {
                if attempt.store_id == 41 {
                    region_err(errorpb::Error {
                        stale_command: Some(Default::default()),
                        ..Default::default()
                    })
                } else {
                    ok("follower-became-leader")
                }
            },
        );
        let mut backoff2 = bo();
        sender2
            .locate_key_ranges(&mut backoff2, &[(vec![1], vec![10])])
            .await
            .unwrap();
        let start2 = tokio::time::Instant::now();
        let res2 = sender2
            .send(
                &mut backoff2,
                &r481.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res2.resp.data, b"follower-became-leader");
        assert_eq!(res2.rpc_ctx.unwrap().store_id, 42);
        assert_eq!(start2.elapsed(), Duration::ZERO);
        assert_eq!(backoff2.total_sleep_ms(), 0);
        assert_eq!(mock_pd2.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd2.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        {
            let attempts2 = recorded2.lock().unwrap();
            assert_eq!(attempts2.len(), 11);
            assert!(attempts2[..10]
                .iter()
                .all(|a| a.store_id == 41 && !a.replica_read));
            assert_eq!(attempts2[10].store_id, 42);
            assert!(!attempts2[10].replica_read);
        }
        assert_eq!(
            pd_client2
                .cached_region_for_ver_id(&r481.ver_id())
                .await
                .unwrap()
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            42
        );

        // 3. Follower mode: first follower returns StaleCommand -> immediately steps to next peer
        // (`maxAttempt = 1`), 0 sleeps, 0 cache invalidation.
        let r482 = make_multi_region(482, vec![], vec![20], 1, &[41, 42, 43], 41);
        let first_follower_seen = Arc::new(AtomicUsize::new(0));
        let ff_hook = first_follower_seen.clone();
        let (mock_pd3, pd_client3, base_sender3, recorded3) =
            setup_cached_sender(vec![r482.clone()], Default::default(), None, move |_, _| {
                if ff_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    region_err(errorpb::Error {
                        stale_command: Some(Default::default()),
                        ..Default::default()
                    })
                } else {
                    ok("next-replica-ok")
                }
            });
        let sender3 = base_sender3.with_replica_read(ReplicaRead::follower());
        let mut backoff3 = bo();
        sender3
            .locate_key_ranges(&mut backoff3, &[(vec![1], vec![10])])
            .await
            .unwrap();
        let start3 = tokio::time::Instant::now();
        let res3 = sender3
            .send(
                &mut backoff3,
                &r482.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res3.resp.data, b"next-replica-ok");
        assert_eq!(start3.elapsed(), Duration::ZERO);
        assert_eq!(backoff3.total_sleep_ms(), 0);
        assert_eq!(mock_pd3.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd3.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert!(pd_client3
            .cached_region_for_ver_id(&r482.ver_id())
            .await
            .unwrap()
            .is_some());
        {
            let attempts3 = recorded3.lock().unwrap();
            assert_eq!(attempts3.len(), 2);
            assert_ne!(attempts3[0].store_id, attempts3[1].store_id);
        }

        // 4. Infinite StaleCommand on ALL replicas exhausts bounded attempts (10 leader + 2 followers
        // in Leader mode; 3 peers in Follower mode), invalidates cache once, and returns
        // pseudo EpochNotMatch with ZERO inner sleeps.
        for mode in [ReplicaRead::leader(), ReplicaRead::follower()] {
            let r483 = make_multi_region(483, vec![], vec![20], 1, &[41, 42, 43], 41);
            let expected_attempts = if mode == ReplicaRead::leader() { 12 } else { 3 };
            let (mock_pd4, pd_client4, base_sender4, recorded4) =
                setup_cached_sender(vec![r483.clone()], Default::default(), None, move |_, _| {
                    region_err(errorpb::Error {
                        stale_command: Some(Default::default()),
                        ..Default::default()
                    })
                });
            let sender4 = base_sender4.with_replica_read(mode);
            let mut backoff4 = bo();
            sender4
                .locate_key_ranges(&mut backoff4, &[(vec![1], vec![10])])
                .await
                .unwrap();
            let start4 = tokio::time::Instant::now();
            let res4 = sender4
                .send(
                    &mut backoff4,
                    &r483.ver_id(),
                    coprocessor::Request::default(),
                    crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                )
                .await
                .unwrap();
            assert!(res4
                .resp
                .region_error
                .as_ref()
                .and_then(|e| e.epoch_not_match.as_ref())
                .is_some());
            assert!(res4.rpc_ctx.is_none());
            assert_eq!(start4.elapsed(), Duration::ZERO);
            assert_eq!(backoff4.total_sleep_ms(), 0);
            assert_eq!(mock_pd4.get_region_by_key_calls.load(Ordering::SeqCst), 0);
            assert_eq!(mock_pd4.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
            assert!(pd_client4
                .cached_region_for_ver_id(&r483.ver_id())
                .await
                .unwrap()
                .is_none());
            assert_eq!(recorded4.lock().unwrap().len(), expected_attempts);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_cop_region_not_found_leader_mode_invalidates_without_inner_sleep() {
        let r484 = make_multi_region(484, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (mock_pd, pd_client, sender, recorded) =
            setup_cached_sender(vec![r484.clone()], Default::default(), None, move |_, _| {
                region_err(errorpb::Error {
                    region_not_found: Some(errorpb::RegionNotFound { region_id: 484 }),
                    ..Default::default()
                })
            });
        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![10])])
            .await
            .unwrap();
        let start = tokio::time::Instant::now();
        let res = sender
            .send(
                &mut backoff,
                &r484.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert!(res
            .resp
            .region_error
            .as_ref()
            .and_then(|e| e.region_not_found.as_ref())
            .is_some());
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(recorded.lock().unwrap().len(), 1);
        assert!(pd_client
            .cached_region_for_ver_id(&r484.ver_id())
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn test_cop_locate_key_ranges_uses_batch_scan_partial_hits_and_fallback() {
        let r1 = make_region(1, vec![], vec![10], 1, 41);
        let r2 = make_region(2, vec![10], vec![20], 1, 42);
        let r3 = make_region(3, vec![20], vec![30], 1, 43);
        let r4 = make_region(4, vec![30], vec![], 1, 44);
        let mock_pd = Arc::new(CachedMockPd::new(vec![
            r1.clone(),
            r2.clone(),
            r3.clone(),
            r4.clone(),
        ]));
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            MockKvClient::default(),
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        // 1. Cold cache: 1 BatchScanRegions RPC, 0 get_region calls.
        let mut backoff = bo();
        let locs = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![15]), (vec![25], vec![35])])
            .await
            .unwrap();
        assert_eq!(
            locs.iter().map(|l| l.ver_id.id).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.scan_regions_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);

        // 2. Warm repeat -> 0 PD calls.
        let locs_warm = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![15]), (vec![25], vec![35])])
            .await
            .unwrap();
        assert_eq!(locs_warm, locs);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);

        // 3. Partial miss after middle invalidation -> requests only [10, 15).
        pd_client.invalidate_region_cache(r2.ver_id()).await;
        mock_pd.last_batch_ranges.lock().unwrap().clear();
        let locs_partial = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![15]), (vec![25], vec![35])])
            .await
            .unwrap();
        assert_eq!(locs_partial, locs);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            mock_pd.last_batch_ranges.lock().unwrap()[0],
            vec![crate::proto::pdpb::KeyRange {
                start_key: vec![10],
                end_key: vec![15],
            }]
        );

        // 4. Unimplemented BatchScanRegions falls back cleanly to ScanRegions.
        mock_pd
            .unimplemented_batch_scan
            .store(true, Ordering::SeqCst);
        pd_client.invalidate_region_cache(r1.ver_id()).await;
        pd_client.invalidate_region_cache(r4.ver_id()).await;
        let locs_fb = sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![15]), (vec![25], vec![35])])
            .await
            .unwrap();
        assert_eq!(locs_fb, locs);
        assert_eq!(mock_pd.batch_scan_regions_calls.load(Ordering::SeqCst), 3);
        assert_eq!(mock_pd.scan_regions_calls.load(Ordering::SeqCst), 2);
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_cop_locate_key_ranges_with_buckets_carries_pd_buckets() {
        let buckets = |id: u64, version: u64, keys: Vec<Vec<u8>>| {
            Some(metapb::Buckets {
                region_id: id,
                version,
                keys,
                ..Default::default()
            })
        };
        let r1 = make_region(1, vec![], vec![10], 1, 41).with_buckets(buckets(
            1,
            3,
            vec![vec![], vec![5], vec![10]],
        ));
        let r2 = make_region(2, vec![10], vec![], 1, 42);
        let mock_pd = Arc::new(CachedMockPd::new(vec![r1.clone(), r2.clone()]));
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            MockKvClient::default(),
        ));
        let sender =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();

        let locs = sender
            .locate_key_ranges_with_options(&mut bo(), &[(vec![1], vec![15])], true)
            .await
            .unwrap();
        assert_eq!(locs.len(), 2);
        let b = locs[0].buckets.as_ref().expect("region 1 buckets");
        assert_eq!(
            (b.version, b.keys.clone()),
            (3, vec![vec![], vec![5], vec![10]])
        );
        assert!(locs[1].buckets.is_none(), "region 2 has no buckets");

        // Without `need_buckets` PD sends none; a fresh cache then locates without buckets.
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd.clone()),
            MockKvClient::default(),
        ));
        let sender = CopSender::new(pd_client, Keyspace::Disable, Timestamp::default()).unwrap();
        let locs = sender
            .locate_key_ranges(&mut bo(), &[(vec![1], vec![15])])
            .await
            .unwrap();
        assert!(locs.iter().all(|l| l.buckets.is_none()));
    }

    // go: client-go locate.RegionRequestSender.SendReqCtx L2
    #[tokio::test]
    async fn cop_sender_sets_is_retry_request_on_in_sender_retry() {
        let flags = Arc::new(Mutex::new(Vec::<bool>::new()));
        let flags_hook = flags.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = attempts.clone();
        let pd_client = pd(move |req| {
            flags_hook
                .lock()
                .unwrap()
                .push(req.context.as_ref().is_some_and(|c| c.is_retry_request));
            if attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                return region_err(errorpb::Error {
                    stale_command: Some(errorpb::StaleCommand {}),
                    ..Default::default()
                });
            }
            ok("done")
        });
        let ver_id = pd_client
            .region_for_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap()
            .ver_id();
        let cop = sender(pd_client);
        let mut backoff = bo();
        let res = cop
            .send(
                &mut backoff,
                &ver_id,
                coprocessor::Request::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"done");
        assert_eq!(*flags.lock().unwrap(), vec![false, true]);
    }

    // go: client-go locate.patchRequestSource L2
    /// Each attempt sends the caller's `request_source` patched for its replica, the retry
    /// with the first attempt's read type (`region_request.go:990-992, 2147-2168`).
    #[tokio::test]
    async fn cop_sender_patches_request_source_per_attempt() {
        let sources = Arc::new(Mutex::new(Vec::<String>::new()));
        let sources_hook = sources.clone();
        let pd_client = pd(move |req| {
            let mut sources = sources_hook.lock().unwrap();
            sources.push(req.context.as_ref().unwrap().request_source.clone());
            if sources.len() == 1 {
                return region_err(errorpb::Error {
                    stale_command: Some(errorpb::StaleCommand {}),
                    ..Default::default()
                });
            }
            ok("done")
        });
        let ver_id = pd_client
            .region_for_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap()
            .ver_id();
        let cop = sender(pd_client);
        let req = coprocessor::Request {
            context: Some(kvrpcpb::Context {
                request_source: "external_Select".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let res = cop
            .send(&mut bo(), &ver_id, req, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"done");
        assert_eq!(
            *sources.lock().unwrap(),
            vec![
                "leader_external_Select".to_owned(),
                "retry_leader_leader_external_Select".to_owned(),
            ]
        );
    }

    /// The request body moves from attempt to attempt instead of being copied: every attempt
    /// still sends the caller's whole request, starting from the caller's context.
    #[tokio::test]
    async fn cop_sender_retry_resends_the_whole_request() {
        let seen = Arc::new(Mutex::new(Vec::<coprocessor::Request>::new()));
        let seen_hook = seen.clone();
        let pd_client = pd(move |req| {
            let mut seen = seen_hook.lock().unwrap();
            seen.push(req.clone());
            if seen.len() == 1 {
                return region_err(errorpb::Error {
                    stale_command: Some(errorpb::StaleCommand {}),
                    ..Default::default()
                });
            }
            ok("done")
        });
        let ver_id = pd_client
            .region_for_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap()
            .ver_id();
        let cop = sender(pd_client);
        let req = coprocessor::Request {
            context: Some(kvrpcpb::Context {
                priority: kvrpcpb::CommandPri::High.into(),
                ..Default::default()
            }),
            tp: super::super::coprocessor::REQ_TYPE_DAG,
            data: b"dag".to_vec(),
            start_ts: 7,
            ranges: (0u8..100)
                .map(|i| coprocessor::KeyRange {
                    start: vec![b'a', i],
                    end: vec![b'a', i, 0],
                })
                .collect(),
            ..Default::default()
        };
        let res = cop
            .send(&mut bo(), &ver_id, req.clone(), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"done");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for (attempt, sent) in seen.iter().enumerate() {
            let ctx = sent.context.as_ref().unwrap();
            assert_eq!(ctx.priority, i32::from(kvrpcpb::CommandPri::High));
            assert_eq!(ctx.is_retry_request, attempt > 0);
            assert!(ctx.peer.is_some());
            let mut body = sent.clone();
            body.context = req.context.clone();
            assert_eq!(body, req, "attempt {attempt}");
        }
    }

    // go: client-go locate.RegionRequestSender.onRegionError L2
    // Replays all 22 region-error classification vectors in
    // `tests/vectors/client_go_v2/region_error.jsonl` directly against `CopSender::send` so
    // `CopSender` stays locked in parity with `RetryableMultiRegion` and pinned `client-go`.
    #[tokio::test(start_paused = true)]
    async fn govec_replay_cop_sender_region_error_vectors() {
        let split_left = metapb::Region {
            id: 1,
            start_key: vec![],
            end_key: b"m".to_vec(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![
                metapb::Peer {
                    id: 101,
                    store_id: 41,
                    ..Default::default()
                },
                metapb::Peer {
                    id: 102,
                    store_id: 42,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let split_right = metapb::Region {
            id: 2,
            start_key: b"m".to_vec(),
            end_key: vec![],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![
                metapb::Peer {
                    id: 201,
                    store_id: 41,
                    ..Default::default()
                },
                metapb::Peer {
                    id: 202,
                    store_id: 42,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let make_err = |id: &str| -> errorpb::Error {
            match id {
                "not_leader_with_hint" => errorpb::Error {
                    not_leader: Some(errorpb::NotLeader {
                        region_id: 1,
                        leader: Some(metapb::Peer {
                            id: 102,
                            store_id: 42,
                            ..Default::default()
                        }),
                    }),
                    ..Default::default()
                },
                "not_leader_without_hint" => errorpb::Error {
                    not_leader: Some(errorpb::NotLeader {
                        region_id: 1,
                        leader: None,
                    }),
                    ..Default::default()
                },
                "region_not_found" => errorpb::Error {
                    region_not_found: Some(errorpb::RegionNotFound { region_id: 1 }),
                    ..Default::default()
                },
                "key_not_in_region" => errorpb::Error {
                    key_not_in_region: Some(errorpb::KeyNotInRegion {
                        key: b"a".to_vec(),
                        region_id: 1,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "epoch_not_match_with_current_regions" => errorpb::Error {
                    epoch_not_match: Some(errorpb::EpochNotMatch {
                        current_regions: vec![split_left.clone(), split_right.clone()],
                    }),
                    ..Default::default()
                },
                "epoch_not_match_empty" => errorpb::Error {
                    epoch_not_match: Some(errorpb::EpochNotMatch {
                        current_regions: vec![],
                    }),
                    ..Default::default()
                },
                "server_is_busy_zero_wait" => errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy {
                        reason: "busy".to_owned(),
                        estimated_wait_ms: 0,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "server_is_busy_with_wait" => errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy {
                        reason: "busy".to_owned(),
                        estimated_wait_ms: 500,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "stale_command" => errorpb::Error {
                    stale_command: Some(errorpb::StaleCommand {}),
                    ..Default::default()
                },
                "store_not_match" => errorpb::Error {
                    store_not_match: Some(errorpb::StoreNotMatch {
                        request_store_id: 41,
                        actual_store_id: 99,
                    }),
                    ..Default::default()
                },
                "raft_entry_too_large" => errorpb::Error {
                    raft_entry_too_large: Some(errorpb::RaftEntryTooLarge {
                        region_id: 1,
                        entry_size: 9_999_999,
                    }),
                    ..Default::default()
                },
                "max_timestamp_not_synced" => errorpb::Error {
                    max_timestamp_not_synced: Some(errorpb::MaxTimestampNotSynced {}),
                    ..Default::default()
                },
                "read_index_not_ready" => errorpb::Error {
                    read_index_not_ready: Some(errorpb::ReadIndexNotReady {
                        region_id: 1,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "proposal_in_merging_mode" => errorpb::Error {
                    proposal_in_merging_mode: Some(errorpb::ProposalInMergingMode { region_id: 1 }),
                    ..Default::default()
                },
                "data_is_not_ready" => errorpb::Error {
                    data_is_not_ready: Some(errorpb::DataIsNotReady {
                        region_id: 1,
                        peer_id: 101,
                        safe_ts: 10,
                    }),
                    ..Default::default()
                },
                "region_not_initialized" => errorpb::Error {
                    region_not_initialized: Some(errorpb::RegionNotInitialized { region_id: 1 }),
                    ..Default::default()
                },
                "disk_full" => errorpb::Error {
                    disk_full: Some(errorpb::DiskFull {
                        store_id: vec![41],
                        reason: "disk full".to_owned(),
                    }),
                    ..Default::default()
                },
                "recovery_in_progress" => errorpb::Error {
                    recovery_in_progress: Some(errorpb::RecoveryInProgress { region_id: 1 }),
                    ..Default::default()
                },
                "flashback_in_progress" => errorpb::Error {
                    flashback_in_progress: Some(errorpb::FlashbackInProgress {
                        region_id: 1,
                        flashback_start_ts: 100,
                    }),
                    ..Default::default()
                },
                "flashback_not_prepared" => errorpb::Error {
                    flashback_not_prepared: Some(errorpb::FlashbackNotPrepared { region_id: 1 }),
                    ..Default::default()
                },
                "is_witness" => errorpb::Error {
                    is_witness: Some(errorpb::IsWitness { region_id: 1 }),
                    ..Default::default()
                },
                "mismatch_peer_id" => errorpb::Error {
                    mismatch_peer_id: Some(errorpb::MismatchPeerId {
                        request_peer_id: 101,
                        store_peer_id: 999,
                    }),
                    ..Default::default()
                },
                other => panic!("unmapped region_error vector id: {other}"),
            }
        };

        let raw = include_str!("../../tests/vectors/client_go_v2/region_error.jsonl");
        let mut replayed = 0usize;
        for (line_no, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let v: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("region_error.jsonl:{}: {e}", line_no + 1));
            let id = v["id"].as_str().unwrap();
            let exp_attempts = v["attempts_in_sender"].as_u64().unwrap() as usize;
            let exp_returned_region_err = v["returned_region_err"].as_bool().unwrap();
            let exp_terminal = v["terminal_error"].as_bool().unwrap();
            let exp_region_invalidated = v["region_cache_invalidated"].as_bool().unwrap();
            let exp_store_closed = v["store_addr_closed"].as_bool().unwrap();
            let exp_backoff_times: std::collections::BTreeMap<String, u32> = v["backoff_times"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, val)| (k.clone(), val.as_u64().unwrap() as u32))
                .collect();
            replayed += 1;

            let injected = make_err(id);
            let attempts = Arc::new(AtomicUsize::new(0));
            let attempts_hook = attempts.clone();
            let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
                if attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    return region_err(injected.clone());
                }
                ok("ok")
            });
            let region = crate::region::RegionWithLeader::new(
                metapb::Region {
                    id: 1,
                    start_key: vec![],
                    end_key: vec![],
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver: 1,
                        version: 1,
                    }),
                    peers: vec![
                        metapb::Peer {
                            id: 101,
                            store_id: 41,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: 102,
                            store_id: 42,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                Some(metapb::Peer {
                    id: 101,
                    store_id: 41,
                    ..Default::default()
                }),
            );
            let ver_id = region.ver_id();
            let mock_pd = Arc::new(CachedMockPd::new(vec![region]));
            let pd_client = Arc::new(RegionCachePdClient::new(
                crate::region_cache::RegionCache::new(mock_pd.clone()),
                kv,
            ));
            // Warm region & store caches.
            let _ = pd_client
                .region_for_key(&Key::from(b"a".to_vec()))
                .await
                .unwrap();
            let _ = pd_client.store_labels(41).await.unwrap();
            let _ = pd_client.store_labels(42).await.unwrap();
            let store_calls_before = mock_pd.get_store_calls.load(Ordering::SeqCst);

            let cop =
                CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();
            let mut backoff = Backoff::time_budget(20_000).start();
            let res = cop
                .send(
                    &mut backoff,
                    &ver_id,
                    coprocessor::Request::default(),
                    Duration::from_secs(5),
                )
                .await;
            let actual_backoff_times: std::collections::BTreeMap<String, u32> = backoff
                .backoff_times()
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect();

            if exp_terminal {
                assert!(
                    matches!(res, Err(Error::RegionError(_))),
                    "cop vector {id}: expected terminal RegionError, got {res:?}"
                );
                assert_eq!(
                    attempts.load(Ordering::SeqCst),
                    1,
                    "cop vector {id}: attempts"
                );
                assert!(
                    actual_backoff_times.is_empty(),
                    "cop vector {id}: terminal error must not back off"
                );
                continue;
            }

            let send_res =
                res.unwrap_or_else(|e| panic!("cop vector {id}: expected Ok, got {e:?}"));

            // Known intentional Leader-mode difference for `not_leader_without_hint` (documented in
            // `specs/retry/spec.md` §4): `CopSender` in Leader mode returns `region_error` after
            // invalidating the cached region so the outer caller reloads from PD, whereas Go's
            // replicaSelector probes peer 102 first.
            if id != "not_leader_without_hint" {
                assert_eq!(
                    attempts.load(Ordering::SeqCst),
                    exp_attempts,
                    "cop vector {id}: attempts_in_sender mismatch"
                );
                assert_eq!(
                    send_res.resp.region_error.is_some(),
                    exp_returned_region_err,
                    "cop vector {id}: returned_region_err mismatch"
                );
                assert_eq!(
                    actual_backoff_times, exp_backoff_times,
                    "cop vector {id}: backoff_times mismatch"
                );
                // Check region cache invalidation: `epoch_not_match_with_current_regions` updates
                // the cache in-place to v2 (not a miss), while invalidated cases miss on `ver_id`.
                let still_cached = if id == "epoch_not_match_with_current_regions" {
                    pd_client
                        .cached_region_for_ver_id(&crate::region::RegionVerId {
                            id: 1,
                            conf_ver: 1,
                            ver: 2,
                        })
                        .await
                        .unwrap()
                        .is_some()
                } else {
                    pd_client
                        .cached_region_for_ver_id(&ver_id)
                        .await
                        .unwrap()
                        .is_some()
                };
                assert_eq!(
                    !still_cached, exp_region_invalidated,
                    "cop vector {id}: region_cache_invalidated mismatch"
                );
            }

            // Re-reading store 41 hits PD iff store 41 was invalidated.
            let _ = pd_client.store_labels(41).await.unwrap();
            let store_invalidated =
                mock_pd.get_store_calls.load(Ordering::SeqCst) > store_calls_before;
            assert_eq!(
                store_invalidated, exp_store_closed,
                "cop vector {id}: store_addr_closed mismatch"
            );
        }
        assert_eq!(
            replayed, 22,
            "expected all 22 region_error vectors to replay on CopSender"
        );
    }

    // go: client-go locate.replicaSelector.onDataIsNotReady L2
    // Persistent `DataIsNotReady` on `CopSender` must terminate after exhausting the selector
    // round (returning pseudo `EpochNotMatch`) rather than spinning in a 0 ms infinite loop.
    #[tokio::test(start_paused = true)]
    async fn cop_sender_persistent_data_is_not_ready_terminates_cleanly() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = attempts.clone();
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            attempts_hook.fetch_add(1, Ordering::SeqCst);
            region_err(errorpb::Error {
                data_is_not_ready: Some(errorpb::DataIsNotReady {
                    region_id: 1,
                    peer_id: 101,
                    safe_ts: 10,
                }),
                ..Default::default()
            })
        });
        let region = crate::region::RegionWithLeader::new(
            metapb::Region {
                id: 1,
                start_key: vec![],
                end_key: vec![],
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![
                    metapb::Peer {
                        id: 101,
                        store_id: 41,
                        ..Default::default()
                    },
                    metapb::Peer {
                        id: 102,
                        store_id: 42,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            Some(metapb::Peer {
                id: 101,
                store_id: 41,
                ..Default::default()
            }),
        );
        let ver_id = region.ver_id();
        let mock_pd = Arc::new(CachedMockPd::new(vec![region]));
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd),
            kv,
        ));
        let _ = pd_client
            .region_for_key(&Key::from(b"a".to_vec()))
            .await
            .unwrap();
        let cop =
            CopSender::new(pd_client.clone(), Keyspace::Disable, Timestamp::default()).unwrap();
        let mut backoff = Backoff::time_budget(200).start();
        let res = cop
            .send(
                &mut backoff,
                &ver_id,
                coprocessor::Request::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert!(
            res.resp
                .region_error
                .as_ref()
                .is_some_and(|e| e.epoch_not_match.is_some()),
            "expected pseudo EpochNotMatch after selector round exhaustion, got {:?}",
            res.resp.region_error
        );
        let total = attempts.load(Ordering::SeqCst);
        assert!(
            (10..=12).contains(&total),
            "expected bounded CopSender attempts (10 leader + 1 follower), got {total}"
        );
    }

    #[tokio::test]
    async fn cop_sender_apiv2_keyspace_locate_send_decode_and_resolve_lock() {
        use crate::kv::codec::BytesEncoder;
        use crate::region::RegionWithLeader;

        let encode_bytes = |raw: &[u8]| {
            let mut out = Vec::new();
            out.encode_bytes(raw, false).unwrap();
            out
        };

        let ks = Keyspace::Enable { keyspace_id: 7 };
        let prefix = [b'x', 0, 0, 7];
        let end_prefix = [b'x', 0, 0, 8];

        // Two regions covering keyspace 7:
        // R1: [b"x\0\0\x06a", b"x\0\0\x07m") -> logical ["", "m")
        // R2: [b"x\0\0\x07m", b"x\0\0\x08z") -> logical ["m", "")
        let r1 = RegionWithLeader::new(
            metapb::Region {
                id: 701,
                start_key: vec![b'x', 0, 0, 6, b'a'],
                end_key: [prefix.as_slice(), b"m"].concat(),
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![metapb::Peer {
                    id: 711,
                    store_id: 41,
                    ..Default::default()
                }],
                ..Default::default()
            },
            Some(metapb::Peer {
                id: 711,
                store_id: 41,
                ..Default::default()
            }),
        );
        let r2 = RegionWithLeader::new(
            metapb::Region {
                id: 702,
                start_key: [prefix.as_slice(), b"m"].concat(),
                end_key: vec![b'x', 0, 0, 8, b'z'],
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![metapb::Peer {
                    id: 712,
                    store_id: 41,
                    ..Default::default()
                }],
                ..Default::default()
            },
            Some(metapb::Peer {
                id: 712,
                store_id: 41,
                ..Default::default()
            }),
        );
        let r1_ver = r1.ver_id();
        let r2_ver = r2.ver_id();

        let cop_calls = Arc::new(AtomicUsize::new(0));
        let cop_calls_hook = cop_calls.clone();
        let seen_reqs = Arc::new(Mutex::new(Vec::<coprocessor::Request>::new()));
        let seen_reqs_hook = seen_reqs.clone();
        let seen_check_primary = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let seen_check_hook = seen_check_primary.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(req) = req.downcast_ref::<coprocessor::Request>() {
                seen_reqs_hook.lock().unwrap().push(req.clone());
                let call = cop_calls_hook.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    // Transient ServerIsBusy on attempt 0 forces an in-sender retry: outgoing
                    // ranges/tasks must NOT be double-encoded on attempt 1.
                    return Ok(Box::new(coprocessor::Response {
                        region_error: Some(Box::new(errorpb::Error {
                            server_is_busy: Some(errorpb::ServerIsBusy::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if call == 1 {
                    // Return cross-keyspace range + SharedLock wrapper with physical keys.
                    let member = kvrpcpb::LockInfo {
                        key: [prefix.as_slice(), b"k1"].concat(),
                        primary_lock: [prefix.as_slice(), b"p1"].concat(),
                        lock_version: 5,
                        lock_ttl: 0,
                        lock_type: kvrpcpb::Op::Lock as i32,
                        ..Default::default()
                    };
                    let wrapper = kvrpcpb::LockInfo {
                        key: [prefix.as_slice(), b"k1"].concat(),
                        lock_type: kvrpcpb::Op::SharedLock as i32,
                        shared_lock_infos: vec![member],
                        ..Default::default()
                    };
                    return Ok(Box::new(coprocessor::Response {
                        data: b"ok".to_vec(),
                        range: Some(coprocessor::KeyRange {
                            start: [prefix.as_slice(), b"a"].concat(),
                            end: vec![b'x', 0, 0, 8, b'z'],
                        }),
                        locked: Some(Box::new(wrapper)),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                // Call 2 (region 702): return EpochNotMatch with 1 in-keyspace split child and
                // 1 out-of-keyspace region (memcomparable-encoded on wire).
                return Ok(Box::new(coprocessor::Response {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![
                                metapb::Region {
                                    id: 702,
                                    start_key: encode_bytes(&[prefix.as_slice(), b"m"].concat()),
                                    end_key: encode_bytes(&[prefix.as_slice(), b"t"].concat()),
                                    region_epoch: Some(metapb::RegionEpoch {
                                        conf_ver: 1,
                                        version: 2,
                                    }),
                                    peers: vec![metapb::Peer {
                                        id: 712,
                                        store_id: 41,
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                },
                                metapb::Region {
                                    id: 999,
                                    start_key: encode_bytes(&[b'x', 0, 0, 9, b'a']),
                                    end_key: encode_bytes(&[b'x', 0, 0, 9, b'z']),
                                    region_epoch: Some(metapb::RegionEpoch {
                                        conf_ver: 1,
                                        version: 2,
                                    }),
                                    ..Default::default()
                                },
                            ],
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                seen_check_hook
                    .lock()
                    .unwrap()
                    .push(req.primary_key.clone());
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 0,
                    commit_version: 0,
                    action: kvrpcpb::Action::TtlExpireRollback as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ResolveLockRequest>() {
                return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
            }
            panic!("unexpected RPC in API v2 CopSender test");
        });

        let mock_pd = Arc::new(CachedMockPd::new(vec![r1, r2]));
        let pd_client = Arc::new(RegionCachePdClient::new(
            crate::region_cache::RegionCache::new(mock_pd),
            kv,
        ));

        // Both Enable and ApiV2NoPrefix must construct cleanly.
        assert!(CopSender::new(
            pd_client.clone(),
            Keyspace::ApiV2NoPrefix,
            Timestamp::from_version(100),
        )
        .is_ok());

        let cop = CopSender::new(pd_client.clone(), ks, Timestamp::from_version(100)).unwrap();

        // 1. locate_key_ranges maps open-ended logical range to clamped logical RegionLocations.
        let mut backoff = bo();
        let locs = cop
            .locate_key_ranges(&mut backoff, &[(vec![], vec![])])
            .await
            .unwrap();
        assert_eq!(locs.len(), 2);
        assert_eq!(locs[0].ver_id, r1_ver);
        assert!(locs[0].start_key.is_empty());
        assert_eq!(locs[0].end_key, b"m");
        assert_eq!(locs[1].ver_id, r2_ver);
        assert_eq!(locs[1].start_key, b"m");
        assert!(locs[1].end_key.is_empty());

        // 2. send_with_options sets api_version=V2 + keyspace_id=7, encodes ranges & tasks ONCE
        //    across retries, and decodes resp.range + resp.locked.
        let req = coprocessor::Request {
            ranges: vec![coprocessor::KeyRange {
                start: b"a".to_vec(),
                end: vec![],
            }],
            tasks: vec![coprocessor::StoreBatchTask {
                region_id: 702,
                ranges: vec![coprocessor::KeyRange {
                    start: b"m".to_vec(),
                    end: b"z".to_vec(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let res = cop
            .send(&mut backoff, &r1_ver, req, Duration::from_secs(5))
            .await
            .unwrap();
        {
            let recorded = seen_reqs.lock().unwrap();
            assert_eq!(recorded.len(), 2, "expected initial attempt + 1 retry");
            for sent in recorded.iter() {
                let ctx = sent.context.as_ref().unwrap();
                assert_eq!(ctx.api_version, kvrpcpb::ApiVersion::V2 as i32);
                assert_eq!(ctx.keyspace_id, 7);
                assert_eq!(sent.ranges[0].start, [prefix.as_slice(), b"a"].concat());
                assert_eq!(sent.ranges[0].end, end_prefix.to_vec());
                assert_eq!(
                    sent.tasks[0].ranges[0].start,
                    [prefix.as_slice(), b"m"].concat()
                );
                assert_eq!(
                    sent.tasks[0].ranges[0].end,
                    [prefix.as_slice(), b"z"].concat()
                );
            }
        }
        let resp_range = res.resp.range.expect("expected decoded resp.range");
        assert_eq!(resp_range.start, b"a");
        assert!(resp_range.end.is_empty(), "cross-keyspace end must clamp");
        let decoded_lock = res.resp.locked.expect("expected decoded resp.locked");
        assert_eq!(decoded_lock.key, b"k1");
        assert_eq!(decoded_lock.shared_lock_infos[0].key, b"k1");
        assert_eq!(decoded_lock.shared_lock_infos[0].primary_lock, b"p1");

        // 3. resolve_lock re-encodes the decoded SharedLock wrapper back to physical keys.
        cop.resolve_lock(&mut backoff, *decoded_lock).await.unwrap();
        assert_eq!(
            *seen_check_primary.lock().unwrap(),
            vec![[prefix.as_slice(), b"p1"].concat()]
        );

        // 4. EpochNotMatch updates RegionCache with raw physical bounds while returning decoded
        //    logical EpochNotMatch (filtering out-of-keyspace region 999).
        let res_enm = cop
            .send(
                &mut backoff,
                &r2_ver,
                coprocessor::Request::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        let enm = res_enm.resp.region_error.unwrap().epoch_not_match.unwrap();
        assert_eq!(enm.current_regions.len(), 1);
        assert_eq!(enm.current_regions[0].id, 702);
        assert_eq!(enm.current_regions[0].start_key, b"m");
        assert_eq!(enm.current_regions[0].end_key, b"t");
    }

    /// `send` and `send_with_options` return `send_with_stale_read`'s future, not an `async fn`
    /// wrapper around it that would keep a second copy of the arguments (the ~750-byte
    /// `coprocessor::Request`) alive across the await. Callers keep this future within jemalloc's
    /// thread-cache size classes.
    #[test]
    fn test_send_wrappers_add_no_future_size() {
        fn future_size<'a, F, Fut>(_: F) -> usize
        where
            F: FnOnce(&'a CopSender, &'a mut Backoff, &'a RegionVerId, coprocessor::Request) -> Fut,
            Fut: std::future::Future,
        {
            std::mem::size_of::<Fut>()
        }
        let timeout = crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT;
        let stale = future_size(|s, bo, v, r| {
            s.send_with_stale_read(bo, v, r, timeout, CopSendOptions::new(), CopStaleRead::Off)
        });
        let options = future_size(|s, bo, v, r| {
            s.send_with_options(bo, v, r, timeout, CopSendOptions::new())
        });
        let send = future_size(|s, bo, v, r| s.send(bo, v, r, timeout));
        assert_eq!(options, stale);
        assert_eq!(send, stale);
    }

    #[tokio::test]
    async fn test_copr_sender_rpc_target_observer_retry_and_override() {
        let region = make_multi_region(21, vec![], vec![20], 1, &[41, 42, 43], 41);
        let (_mock_pd, _pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |attempt, _| {
                if attempt.store_id == 41 {
                    ok("leader-ok")
                } else {
                    region_err(errorpb::Error {
                        region_not_found: Some(errorpb::RegionNotFound { region_id: 21 }),
                        ..Default::default()
                    })
                }
            },
        );

        let default_observed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let default_hook = Arc::clone(&default_observed);
        let default_obs = crate::RpcTargetObserver::new(move |addr: &str| {
            default_hook.lock().unwrap().push(addr.to_owned());
        });

        let sender = base_sender
            .with_replica_read(ReplicaRead::follower())
            .with_rpc_target_observer(Some(default_obs.clone()));
        assert_eq!(sender.rpc_target_observer(), Some(&default_obs));

        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        // 1. Follower fails with RegionNotFound -> retries leader 41; observer sees BOTH stores.
        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"leader-ok");
        let attempts = recorded.lock().unwrap().clone();
        assert_eq!(attempts.len(), 2);
        let expected_addrs: Vec<String> = attempts
            .iter()
            .map(|a| format!("10.0.0.{}:20160", a.store_id))
            .collect();
        assert_eq!(*default_observed.lock().unwrap(), expected_addrs);

        // 2. Per-request CopSendOptions observer overrides the sender-level observer.
        default_observed.lock().unwrap().clear();
        recorded.lock().unwrap().clear();
        let override_observed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let override_hook = Arc::clone(&override_observed);
        let override_obs = crate::RpcTargetObserver::new(move |addr: &str| {
            override_hook.lock().unwrap().push(addr.to_owned());
        });
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        let res2 = sender
            .send_with_options(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                CopSendOptions::new().rpc_target_observer(Some(override_obs)),
            )
            .await
            .unwrap();
        assert_eq!(res2.resp.data, b"leader-ok");
        assert!(default_observed.lock().unwrap().is_empty());
        let attempts2 = recorded.lock().unwrap().clone();
        let expected_addrs2: Vec<String> = attempts2
            .iter()
            .map(|a| format!("10.0.0.{}:20160", a.store_id))
            .collect();
        assert_eq!(*override_observed.lock().unwrap(), expected_addrs2);
    }

    #[tokio::test]
    async fn test_copr_sender_rpc_trace_observer_retry_override_and_error() {
        let region = make_multi_region(21, vec![], vec![20], 1, &[41, 42, 43], 41);
        let fail_all = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_all_hook = Arc::clone(&fail_all);
        let (_mock_pd, _pd_client, base_sender, recorded) = setup_cached_sender(
            vec![region.clone()],
            Default::default(),
            None,
            move |attempt, _| {
                if fail_all_hook.load(Ordering::SeqCst) {
                    return Err(Error::StringError("cop-transport-error".to_owned()));
                }
                if attempt.store_id == 41 {
                    Ok(Box::new(coprocessor::Response {
                        data: b"leader-ok".to_vec(),
                        exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                process_wall_time_ns: 410,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }))
                } else {
                    Ok(Box::new(coprocessor::Response {
                        region_error: Some(Box::new(errorpb::Error {
                            region_not_found: Some(errorpb::RegionNotFound { region_id: 21 }),
                            ..Default::default()
                        })),
                        exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                process_wall_time_ns: 420,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }))
                }
            },
        );

        let default_events = Arc::new(Mutex::new(Vec::<crate::RpcTraceEvent>::new()));
        let default_hook = Arc::clone(&default_events);
        let default_obs = crate::RpcTraceObserver::new(move |ev: &crate::RpcTraceEvent| {
            default_hook.lock().unwrap().push(ev.clone());
        });

        let sender = base_sender
            .with_replica_read(ReplicaRead::follower())
            .with_rpc_trace_observer(Some(default_obs.clone()));
        assert_eq!(sender.rpc_trace_observer(), Some(&default_obs));

        let mut backoff = bo();
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();

        // 1. Follower fails with RegionNotFound -> retries leader 41; observer receives BOTH
        //    attempts with region_id, store_addr, cmd_type = "Cop", and ExecDetailsV2.
        let res = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"leader-ok");
        let attempts = recorded.lock().unwrap().clone();
        assert_eq!(attempts.len(), 2);
        let events = default_events.lock().unwrap().clone();
        assert_eq!(events.len(), 2);
        assert_ne!(events[0].send_seq, 0);
        assert_eq!(events[0].send_seq, events[1].send_seq);
        assert_eq!(events[0].attempt, 0);
        assert_eq!(events[1].attempt, 1);
        assert_eq!(events[0].region_id, 21);
        assert_eq!(events[0].cmd_type, "Cop");
        assert_eq!(
            events[0].store_addr,
            format!("10.0.0.{}:20160", attempts[0].store_id)
        );
        assert_eq!(
            events[0]
                .exec_details_v2
                .as_ref()
                .and_then(|d| d.time_detail_v2.as_ref())
                .map(|t| t.process_wall_time_ns),
            Some(420)
        );
        assert_eq!(events[0].batch_receive, None);
        assert_eq!(events[1].region_id, 21);
        assert_eq!(events[1].cmd_type, "Cop");
        assert_eq!(events[1].store_addr, "10.0.0.41:20160");
        assert_eq!(
            events[1]
                .exec_details_v2
                .as_ref()
                .and_then(|d| d.time_detail_v2.as_ref())
                .map(|t| t.process_wall_time_ns),
            Some(410)
        );

        // 2. Per-request CopSendOptions override suppresses the sender-level observer.
        default_events.lock().unwrap().clear();
        recorded.lock().unwrap().clear();
        let override_events = Arc::new(Mutex::new(Vec::<crate::RpcTraceEvent>::new()));
        let override_hook = Arc::clone(&override_events);
        let override_obs = crate::RpcTraceObserver::new(move |ev: &crate::RpcTraceEvent| {
            override_hook.lock().unwrap().push(ev.clone());
        });
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        sender
            .send_with_options(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
                CopSendOptions::new().rpc_trace_observer(Some(override_obs)),
            )
            .await
            .unwrap();
        assert!(default_events.lock().unwrap().is_empty());
        let ov_evs = override_events.lock().unwrap().clone();
        assert_eq!(ov_evs.len(), 2);
        assert_ne!(ov_evs[0].send_seq, events[0].send_seq);
        assert_eq!(ov_evs[0].send_seq, ov_evs[1].send_seq);
        assert_eq!(ov_evs[0].attempt, 0);
        assert_eq!(ov_evs[1].attempt, 1);

        // 3. Transport error still fires RpcTraceEvent with exec_details_v2 == None.
        default_events.lock().unwrap().clear();
        fail_all.store(true, Ordering::SeqCst);
        sender
            .locate_key_ranges(&mut backoff, &[(vec![1], vec![5])])
            .await
            .unwrap();
        let err = sender
            .send(
                &mut backoff,
                &region.ver_id(),
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap_err();
        assert!(format!("{err:?}").contains("cop-transport-error"));
        let err_events = default_events.lock().unwrap().clone();
        assert_eq!(err_events.len(), 1);
        assert_ne!(err_events[0].send_seq, ov_evs[0].send_seq);
        assert_eq!(err_events[0].attempt, 0);
        assert_eq!(err_events[0].region_id, 21);
        assert_eq!(err_events[0].cmd_type, "Cop");
        assert_eq!(err_events[0].exec_details_v2, None);
    }

    #[tokio::test]
    async fn cop_sender_source_stmt_preserves_existing_fields_and_supports_override() {
        let seen: Arc<Mutex<Vec<Option<kvrpcpb::SourceStmt>>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_c = Arc::clone(&seen);
        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let cop = req
                .downcast_ref::<coprocessor::Request>()
                .expect("expected coprocessor::Request");
            seen_c
                .lock()
                .unwrap()
                .push(cop.context.as_ref().and_then(|c| c.source_stmt.clone()));
            Ok(Box::new(coprocessor::Response::default()) as Box<dyn Any>)
        });

        let pd = MockPdClient::new(client);
        let mut s = sender(pd);
        let mut bo = Backoff::no_backoff();
        let locs = s
            .locate_key_ranges(&mut bo, &[(vec![0], vec![5])])
            .await
            .unwrap();
        let ver = locs[0].ver_id.clone();

        // 1. Unset leaves Context.source_stmt as None.
        s.send(
            &mut bo,
            &ver,
            coprocessor::Request::default(),
            crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(seen.lock().unwrap().pop().flatten(), None);

        // 2. Sender default injects connection_id & session_alias while preserving start_ts & stmt_id.
        s.set_source_stmt(Some(crate::SourceStmtInfo::new(77, "cop_alias")));
        let mut req = coprocessor::Request::default();
        req.context = Some(kvrpcpb::Context {
            source_stmt: Some(kvrpcpb::SourceStmt {
                start_ts: 999,
                connection_id: 1,
                stmt_id: 5,
                session_alias: "old".to_owned(),
            }),
            ..Default::default()
        });
        s.send(
            &mut bo,
            &ver,
            req,
            crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(
            seen.lock().unwrap().pop().flatten(),
            Some(kvrpcpb::SourceStmt {
                start_ts: 999,
                connection_id: 77,
                stmt_id: 5,
                session_alias: "cop_alias".to_owned(),
            })
        );

        // 3. Per-request CopSendOptions override takes precedence over sender default.
        s.send_with_options(
            &mut bo,
            &ver,
            coprocessor::Request::default(),
            crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            CopSendOptions::new().source_stmt(Some(crate::SourceStmtInfo::new(88, "override"))),
        )
        .await
        .unwrap();
        assert_eq!(
            seen.lock().unwrap().pop().flatten(),
            Some(kvrpcpb::SourceStmt {
                start_ts: 0,
                connection_id: 88,
                stmt_id: 0,
                session_alias: "override".to_owned(),
            })
        );
    }

    #[tokio::test]
    async fn cop_sender_store_limit_fails_fast_without_retry_invalidation_or_leak() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering as AtomicOrdering;

        struct GateKvClient {
            block: AtomicBool,
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
            dispatches: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl crate::store::KvClient for GateKvClient {
            async fn dispatch(&self, _req: &dyn crate::store::Request) -> Result<Box<dyn Any>> {
                self.dispatches.fetch_add(1, AtomicOrdering::SeqCst);
                if self.block.load(AtomicOrdering::Acquire) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                Ok(Box::new(coprocessor::Response::default()) as Box<dyn Any>)
            }
        }

        let kv = Arc::new(GateKvClient {
            block: AtomicBool::new(true),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            dispatches: AtomicUsize::new(0),
        });
        let kv_hook = Arc::clone(&kv);
        let invalidations = Arc::new(AtomicUsize::new(0));
        let inv_hook = Arc::clone(&invalidations);
        let mut region = MockPdClient::region1();
        // 3 peers so any erroneous failover would hit store 2 or store 3.
        Arc::make_mut(&mut region.region).peers = vec![
            metapb::Peer {
                id: 11,
                store_id: 1,
                ..Default::default()
            },
            metapb::Peer {
                id: 12,
                store_id: 2,
                ..Default::default()
            },
            metapb::Peer {
                id: 13,
                store_id: 3,
                ..Default::default()
            },
        ];
        region.leader = Some(region.region.peers[0].clone());
        let ver = region.ver_id();
        let region_for_hook = region.clone();

        let pd = Arc::new(
            MockPdClient::new(MockKvClient::default())
                .with_store_limit(1)
                .with_region_for_id_hook(move |_| Ok(region_for_hook.clone()))
                .with_invalidate_region_hook(move |_| {
                    inv_hook.fetch_add(1, AtomicOrdering::SeqCst);
                })
                .with_map_region_to_store_hook(move |r| {
                    let sid = r.leader.as_ref().map_or(1, |p| p.store_id);
                    Ok(
                        crate::store::RegionStore::new(r, Arc::clone(&kv_hook) as _).with_store(
                            Arc::new(metapb::Store {
                                id: sid,
                                address: format!("10.0.1.{sid}:20160"),
                                ..Default::default()
                            }),
                        ),
                    )
                }),
        );

        let s = CopSender::new(Arc::clone(&pd), Keyspace::Disable, Timestamp::default()).unwrap();

        // Launch 1st Cop RPC that holds store 1's single slot.
        let s1 = s.clone();
        let ver1 = ver.clone();
        let mut req1_handle = tokio::spawn(async move {
            let mut bo = Backoff::time_budget(5_000);
            s1.send(
                &mut bo,
                &ver1,
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
        });
        kv.entered.notified().await;
        assert_eq!(pd.store_limit_inflight(1), 1);

        // 2nd Cop RPC fails fast with TokenLimit without retry, failover, backoff, or invalidation.
        let mut bo2 = Backoff::time_budget(5_000);
        let err = s
            .send(
                &mut bo2,
                &ver,
                coprocessor::Request::default(),
                crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::TokenLimit { store_id: 1 }), "{err:?}");
        assert_eq!(kv.dispatches.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(invalidations.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(bo2.total_sleep_ms(), 0);
        #[cfg(feature = "client-go-metrics")]
        {
            let families = prometheus::gather();
            let hit = families
                .iter()
                .find(|f| f.get_name() == "tidb_tikvclient_get_store_limit_token_error")
                .and_then(|f| {
                    f.get_metric().iter().find(|m| {
                        m.get_label()
                            .iter()
                            .any(|l| l.get_name() == "address" && l.get_value() == "10.0.1.1:20160")
                            && m.get_label()
                                .iter()
                                .any(|l| l.get_name() == "store" && l.get_value() == "1")
                    })
                });
            assert!(
                hit.is_some_and(|m| m.get_counter().get_value() >= 1.0),
                "expected tidb_tikvclient_get_store_limit_token_error{{address=\"10.0.1.1:20160\",store=\"1\"}}"
            );
        }

        // Cancel the in-flight request mid-RPC: slot must be released without leaking.
        req1_handle.abort();
        let _ = (&mut req1_handle).await;
        assert_eq!(pd.store_limit_inflight(1), 0);

        // Next request succeeds once slot is free.
        kv.block.store(false, AtomicOrdering::Release);
        let mut bo3 = Backoff::no_backoff();
        s.send(
            &mut bo3,
            &ver,
            coprocessor::Request::default(),
            crate::transaction::DEFAULT_COPROCESSOR_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(pd.store_limit_inflight(1), 0);
    }
}
