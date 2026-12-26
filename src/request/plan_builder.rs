// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;

use super::plan::{PreserveShard, PrewriteLockMode};
use super::Keyspace;
use crate::backoff::Backoff;
use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::pd::PdClient;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::region::RegionWithLeader;
use crate::request::plan::{CleanupLocks, RetryableAllStores};
use crate::request::shard::HasNextBatch;
use crate::request::Dispatch;
use crate::request::ExtractError;
use crate::request::KvRequest;
use crate::request::Merge;
use crate::request::MergeResponse;
use crate::request::NextBatch;
use crate::request::Plan;
use crate::request::Process;
use crate::request::ProcessResponse;
use crate::request::ReplicaRead;
use crate::request::ResolveLock;
use crate::request::RetryableMultiRegion;
use crate::request::Shardable;
use crate::request::{DefaultProcessor, StoreRequest};
use crate::store::HasKeyErrors;
use crate::store::HasRegionError;
use crate::store::HasRegionErrors;
use crate::store::Liveness;
use crate::store::RegionStore;
use crate::transaction::HasLocks;
use crate::transaction::LostReplies;
use crate::transaction::ReadLockHints;
use crate::transaction::ResolveLocksContext;
use crate::transaction::ResolveLocksOptions;
use crate::transaction::BATCH_GET_SIZE;
use crate::Result;
use crate::Timestamp;

/// Builder type for plans (see that module for more).
pub struct PlanBuilder<PdC: PdClient, P: Plan, Ph: PlanBuilderPhase> {
    pd_client: Arc<PdC>,
    plan: P,
    phantom: PhantomData<Ph>,
}

/// Used to ensure that a plan has a designated target or targets, a target is
/// a particular TiKV server.
pub trait PlanBuilderPhase {}
pub struct NoTarget;
impl PlanBuilderPhase for NoTarget {}
pub struct Targetted;
impl PlanBuilderPhase for Targetted {}

impl<PdC: PdClient, Req: KvRequest> PlanBuilder<PdC, Dispatch<Req>, NoTarget> {
    // go: client-go tikv.KVStore.SendReq L3
    // go: client-go tikv.NewRegionRequestSender L3
    // go: client-go locate.NewRegionRequestSender L3
    pub fn new(pd_client: Arc<PdC>, keyspace: Keyspace, mut request: Req) -> Self {
        // go: client-go apicodec.codecV1.EncodeRequest L2
        // go: client-go apicodec.codecV2.EncodeRequest L3
        // go: client-go apicodec.setAPICtx L3
        request.set_api_version(keyspace.api_version());
        if !request.is_read_req() {
            request.clear_replica_read();
        }
        let resource_control = pd_client.resource_control();
        let store_limiter = pd_client.store_limiter().filter(|l| l.limit() > 0).cloned();
        PlanBuilder {
            pd_client,
            plan: Dispatch {
                request,
                kv_client: None,
                lock_hints: None,
                read_timeout: None,
                replica_read: ReplicaRead::leader(),
                snapshot_runtime_stats: None,
                rpc_target_observer: None,
                rpc_trace_observer: None,
                source_stmt: None,
                target_addr: None,
                target_region_id: 0,
                target_store_id: 0,
                trace_send_seq: 0,
                trace_attempt: 0,
                request_source: Default::default(),
                stale_read: None,
                resource_control,
                store_limiter,
                replica_number: 1,
                first_outcome: None,
                lost_replies: None,
            },
            phantom: PhantomData,
        }
    }

    /// Attach a per-snapshot opt-in [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats)
    /// accumulator (`client-go` `KVSnapshot.SetRuntimeStats`). When `None`, responses record
    /// nothing.
    pub fn snapshot_runtime_stats(
        mut self,
        stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    ) -> Self {
        self.plan.snapshot_runtime_stats = stats;
        self
    }

    /// Attach an opt-in per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver) invoked
    /// with the target TiKV store address immediately before each RPC attempt.
    pub fn rpc_target_observer(mut self, observer: Option<crate::RpcTargetObserver>) -> Self {
        self.plan.rpc_target_observer = observer;
        self
    }

    /// Attach an opt-in per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver) invoked with
    /// [`RpcTraceEvent`](crate::RpcTraceEvent) after each RPC attempt completes.
    pub fn rpc_trace_observer(mut self, observer: Option<crate::RpcTraceObserver>) -> Self {
        self.plan.rpc_trace_observer = observer;
        self
    }

    /// Remember the replies lost by a request that may commit its transaction.
    pub(crate) fn lost_replies(mut self, lost_replies: Option<Arc<LostReplies>>) -> Self {
        self.plan.lost_replies = lost_replies;
        self
    }

    /// Attach optional [`SourceStmtInfo`](crate::SourceStmtInfo) injected into
    /// `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` on every outbound RPC
    /// attempt.
    pub fn source_stmt(mut self, info: Option<crate::SourceStmtInfo>) -> Self {
        if let Some(info) = &info {
            self.plan
                .request
                .set_source_stmt(info.connection_id, &info.session_alias);
        }
        self.plan.source_stmt = info;
        self
    }

    /// Pin the `(send_seq, attempt)` grouping coordinates for a single-region dispatch driven by
    /// an external `SendReqCtx` loop (such as `KVScanner`).
    pub(crate) fn rpc_trace_send(mut self, send_seq: u64, attempt: u32) -> Self {
        self.plan.trace_send_seq = send_seq;
        self.plan.trace_attempt = attempt;
        self
    }

    /// Configure replica-read routing (`Leader`, `Follower`, `Mixed`, `PreferLeader`, and
    /// optional store label filters) for this request.
    ///
    /// Defense-in-depth: non-read requests (`!request.is_read_req()`) always remain in
    /// [`ReplicaRead::leader()`].
    #[must_use]
    pub fn replica_read(mut self, replica_read: ReplicaRead) -> Self {
        if self.plan.request.is_read_req() {
            self.plan.replica_read = replica_read;
        }
        self
    }

    // go: client-go tikvrpc.Request.EnableStaleWithMixedReplicaRead L2
    /// Send this read as a stale read (client-go `KVSnapshot.SetIsStalenessReadOnly`, which a
    /// snapshot `Get` / `BatchGet` turns into `req.EnableStaleWithMixedReplicaRead()`). With
    /// `false`, or for a request that is not a read, nothing changes.
    ///
    /// Replica selection follows client-go's `replicaSelector` for a stale read (`Mixed` over
    /// all peers, learners included, keeping the `match_labels` of
    /// [`replica_read`](Self::replica_read)): the first attempt is a stale read, a
    /// `DataIsNotReady` moves the read to the leader without `stale_read`. After a lock the read
    /// goes to the leader without `stale_read` (`DisableStaleReadMeetLock`), for the whole read
    /// or, with `per_region` (a `BatchGet`), for that region.
    #[must_use]
    pub fn stale_read(mut self, stale_read: bool, per_region: bool) -> Self {
        self.plan.stale_read = (stale_read && self.plan.request.is_read_req())
            .then(|| crate::request::plan::StaleRead::new(per_region));
        self
    }

    // go: client-go txnsnapshot.ClientHelper.SendReqCtx L2
    /// Send the current contents of `hints` with every dispatch of this request, retries
    /// included (client-go `ClientHelper.SendReqCtx`). Pair it with
    /// [`resolve_lock_for_read`](PlanBuilder::resolve_lock_for_read) on the same hints.
    pub fn read_lock_hints(mut self, hints: ReadLockHints) -> Self {
        self.plan.lock_hints = Some(hints);
        self
    }

    /// Send the first attempt with `timeout` as its deadline (TiDB's
    /// `tikv_client_read_timeout`; see [`ReadTimeout`](crate::request::plan::ReadTimeout)):
    /// the first attempt of the read, or with `per_region` the first one to each region.
    /// `None` keeps the default timeout.
    pub fn read_timeout(mut self, timeout: Option<Duration>, per_region: bool) -> Self {
        self.plan.read_timeout =
            timeout.map(|t| crate::request::plan::ReadTimeout::new(t, per_region));
        self
    }

    pub(crate) fn read_timeout_state(
        mut self,
        timeout: Option<crate::request::plan::ReadTimeout>,
    ) -> Self {
        self.plan.read_timeout = timeout;
        self
    }
}

/// What became of [`PlanBuilder::send_first`].
pub(crate) enum FirstSend {
    /// TiKV answered without a region error and without a key error.
    Clean(kvrpcpb::GetResponse),
    /// The request was sent to the leader of this region and needs the retry plan.
    NeedsPlan(RegionWithLeader, Result<kvrpcpb::GetResponse>),
    /// Nothing was sent.
    NotSent,
}

impl<PdC: PdClient> PlanBuilder<PdC, Dispatch<kvrpcpb::GetRequest>, NoTarget> {
    /// Send a point get to the leader of its region, without the retry plan around it.
    ///
    /// Nearly every point get is answered by its first attempt. For those the plan
    /// ([`RetryableMultiRegion`] over [`ResolveLock`]) only adds copies of the request, one
    /// boxed future per layer, a semaphore and a replica selector. The attempt sent here is the
    /// one the plan would send: the same region, leader, request, statistics and metrics.
    /// Everything that is not a clean answer goes to the plan through
    /// [`first_outcome`](Self::first_outcome).
    ///
    /// The caller must not use it for a read that starts elsewhere than at the leader, a stale
    /// read, a read with its own first timeout or a traced read: their first attempt has state
    /// that belongs to the plan.
    pub(crate) async fn send_first(self, key: &crate::Key) -> FirstSend {
        let PlanBuilder {
            pd_client,
            mut plan,
            ..
        } = self;
        debug_assert!(
            plan.stale_read.is_none()
                && plan.read_timeout.is_none()
                && plan.rpc_trace_observer.is_none()
        );
        let Ok(region) = pd_client.region_for_key(key).await else {
            return FirstSend::NotSent;
        };
        if !target_leader(&pd_client, &mut plan, &region).await {
            return FirstSend::NotSent;
        }
        match plan.send().await {
            Ok(response) if response.region_error.is_none() && response.error.is_none() => {
                FirstSend::Clean(response)
            }
            outcome => FirstSend::NeedsPlan(region, outcome),
        }
    }
}

/// Aim `plan` at the leader of `region`. `false`: there is no leader that can be asked now, and
/// `plan` must not be sent.
async fn target_leader<PdC: PdClient, Req: KvRequest>(
    pd_client: &Arc<PdC>,
    plan: &mut Dispatch<Req>,
    region: &RegionWithLeader,
) -> bool
where
    Dispatch<Req>: Shardable,
{
    let Some(leader) = region.leader.clone() else {
        return false;
    };
    if pd_client
        .store_liveness()
        .is_some_and(|l| l.get(leader.store_id) != Liveness::Reachable)
    {
        return false;
    }
    let Ok(store) = pd_client.clone().map_region_to_store(region.clone()).await else {
        return false;
    };
    if Shardable::apply_store(plan, &store).is_err() {
        return false;
    }
    plan.set_target(region, &leader, false);
    true
}

/// The part of a batch get in one region, for the retry plan.
pub(crate) struct RegionNeedsPlan {
    pub(crate) region: RegionWithLeader,
    pub(crate) keys: Vec<Vec<u8>>,
    /// What the first attempt met; `None`: it was not sent.
    pub(crate) outcome: Option<Result<kvrpcpb::BatchGetResponse>>,
    /// Whether it is the only part of the batch get.
    pub(crate) single: bool,
}

impl<PdC: PdClient> PlanBuilder<PdC, Dispatch<kvrpcpb::BatchGetRequest>, NoTarget> {
    // go: client-go txnsnapshot.KVSnapshot.batchGetKeysByRegions L2
    /// [`send_first`](Self::send_first) for a batch get: ask the leaders of all regions of
    /// `keys` at the same time, without the retry plan around each of them. A region that does
    /// not give a clean answer goes to `run_plan` at once, without waiting for the others; that
    /// runs the plan with [`first_outcome`](Self::first_outcome) and
    /// [`execute_in_region`](RetryableMultiRegion::execute_in_region).
    ///
    /// Returns the pairs of every region, or the keys if a region could not be located; nothing
    /// was sent then.
    ///
    /// The request of `self` has no keys. The conditions of `send_first` apply.
    pub(crate) async fn send_first_batch<'a>(
        self,
        mut keys: Vec<crate::Key>,
        run_plan: impl Fn(RegionNeedsPlan) -> BoxFuture<'a, Result<Vec<crate::KvPair>>>,
    ) -> std::result::Result<Result<Vec<crate::KvPair>>, Vec<crate::Key>> {
        let PlanBuilder {
            pd_client, plan, ..
        } = self;
        debug_assert!(
            plan.request.keys.is_empty()
                && plan.stale_read.is_none()
                && plan.read_timeout.is_none()
                && plan.rpc_trace_observer.is_none()
        );
        // The requests are those of `BatchGetRequest::shards`.
        keys.sort_unstable();
        let mut regions: Vec<(RegionWithLeader, usize)> = Vec::new();
        let mut start = 0;
        while let Some(key) = keys.get(start) {
            let Ok(region) = pd_client.region_for_key(key).await else {
                return Err(keys);
            };
            // The region was found by this key: go on even if it does not contain it.
            let mut end = start + 1;
            while end < keys.len() && end - start < BATCH_GET_SIZE && region.contains(&keys[end]) {
                end += 1;
            }
            regions.push((region, end - start));
            start = end;
        }

        let mut keys = keys.into_iter().map(Vec::from);
        let single = regions.len() == 1;
        let mut attempts = Vec::with_capacity(regions.len());
        for (region, count) in regions {
            let mut plan = plan.clone();
            plan.request.keys = keys.by_ref().take(count).collect();
            let (pd_client, run_plan) = (&pd_client, &run_plan);
            attempts.push(async move {
                let outcome = if target_leader(pd_client, &mut plan, &region).await {
                    Some(plan.send().await)
                } else {
                    None
                };
                match outcome {
                    Some(Ok(response)) if is_clean(&response) => {
                        Ok(response.pairs.into_iter().map(Into::into).collect())
                    }
                    outcome => {
                        run_plan(RegionNeedsPlan {
                            region,
                            keys: plan.request.keys,
                            outcome,
                            single,
                        })
                        .await
                    }
                }
            });
        }
        let found: Result<Vec<Vec<_>>> = futures::future::join_all(attempts)
            .await
            .into_iter()
            .collect();
        Ok(found.map(|regions| regions.into_iter().flatten().collect()))
    }
}

fn is_clean(response: &kvrpcpb::BatchGetResponse) -> bool {
    response.region_error.is_none()
        && response.error.is_none()
        && response.pairs.iter().all(|pair| pair.error.is_none())
}

impl<PdC: PdClient, Req: KvRequest> PlanBuilder<PdC, Dispatch<Req>, NoTarget> {
    /// Give the plan the outcome of an attempt that was already sent as the outcome of its first
    /// attempt.
    pub(crate) fn first_outcome(mut self, outcome: Option<Result<Req::Response>>) -> Self {
        self.plan.first_outcome = outcome.map(crate::request::plan::FirstOutcome::new);
        self
    }
}

impl<PdC: PdClient, P: Plan> PlanBuilder<PdC, P, Targetted> {
    /// Return the built plan, note that this can only be called once the plan
    /// has a target.
    pub fn plan(self) -> P {
        self.plan
    }
}

impl<PdC: PdClient, P: Plan, Ph: PlanBuilderPhase> PlanBuilder<PdC, P, Ph> {
    /// If there is a lock error, then resolve the lock and retry the request.
    pub fn resolve_lock(
        self,
        timestamp: Timestamp,
        mut backoff: Backoff,
        keyspace: Keyspace,
    ) -> PlanBuilder<PdC, ResolveLock<P, PdC>, Ph>
    where
        P::Result: HasLocks,
    {
        use crate::timestamp::TimestampExt;
        let txn_start_ts = timestamp.version();
        if backoff.txn_start_ts().is_none() {
            backoff.set_txn_start_ts(txn_start_ts);
        }
        let mut region_backoff = DEFAULT_REGION_BACKOFF;
        region_backoff.set_txn_start_ts(txn_start_ts);
        PlanBuilder {
            pd_client: self.pd_client.clone(),
            plan: ResolveLock {
                inner: self.plan,
                timestamp,
                backoff,
                region_backoff,
                pd_client: self.pd_client,
                keyspace,
                read_hints: None,
                lite: false,
                prewrite_mode: PrewriteLockMode::None,
            },
            phantom: PhantomData,
        }
    }

    /// [`resolve_lock`](PlanBuilder::resolve_lock) for an optimistic `Prewrite` (client-go
    /// `actionPrewrite.handleSingleBatch`, `txnkv/transaction/prewrite.go:443-499`): expands
    /// `shared_lock_infos` and returns `WriteConflict` immediately if any encountered lock
    /// (plain or shared-lock member) has `lock_version > start_ts` instead of waiting on TTL.
    pub fn resolve_lock_for_optimistic_prewrite(
        self,
        timestamp: Timestamp,
        backoff: Backoff,
        keyspace: Keyspace,
    ) -> PlanBuilder<PdC, ResolveLock<P, PdC>, Ph>
    where
        P::Result: HasLocks,
    {
        let mut builder = self.resolve_lock(timestamp, backoff, keyspace);
        builder.plan.prewrite_mode = PrewriteLockMode::Optimistic;
        builder
    }

    /// [`resolve_lock`](PlanBuilder::resolve_lock) for a pessimistic `Prewrite` or `PessimisticLock`
    /// (client-go `actionPrewrite.handleSingleBatch`, `prewrite.go:443-467`;
    /// `actionPessimisticLock.handleKeyErrorForResolve`, `pessimistic.go:311-322`): expands
    /// `shared_lock_infos` into member locks before resolution without the optimistic
    /// early-`WriteConflict` exit.
    pub fn resolve_lock_for_pessimistic_prewrite(
        self,
        timestamp: Timestamp,
        backoff: Backoff,
        keyspace: Keyspace,
    ) -> PlanBuilder<PdC, ResolveLock<P, PdC>, Ph>
    where
        P::Result: HasLocks,
    {
        let mut builder = self.resolve_lock(timestamp, backoff, keyspace);
        builder.plan.prewrite_mode = PrewriteLockMode::Pessimistic;
        builder
    }

    /// [`resolve_lock`](PlanBuilder::resolve_lock) for `PessimisticLock` (client-go
    /// `actionPessimisticLock.handleKeyErrorForResolve`, `pessimistic.go:311-322`): expands
    /// `shared_lock_infos` into member locks before resolution.
    pub fn resolve_lock_for_pessimistic_lock(
        self,
        timestamp: Timestamp,
        backoff: Backoff,
        keyspace: Keyspace,
    ) -> PlanBuilder<PdC, ResolveLock<P, PdC>, Ph>
    where
        P::Result: HasLocks,
    {
        self.resolve_lock_for_pessimistic_prewrite(timestamp, backoff, keyspace)
    }

    /// [`resolve_lock`](PlanBuilder::resolve_lock) for a read (client-go `ForRead`): the
    /// transactions whose locks the read may ignore or read through are added to `hints`,
    /// which the request (built with [`read_lock_hints`](PlanBuilder::read_lock_hints) on the
    /// same hints) sends on its retry. `lite`: resolve only the encountered keys of small
    /// transactions' locks (client-go `ResolveLocksOptions.Lite`; a snapshot's point get).
    pub fn resolve_lock_for_read(
        self,
        timestamp: Timestamp,
        backoff: Backoff,
        keyspace: Keyspace,
        hints: ReadLockHints,
        lite: bool,
    ) -> PlanBuilder<PdC, ResolveLock<P, PdC>, Ph>
    where
        P::Result: HasLocks,
    {
        let mut builder = self.resolve_lock(timestamp, backoff, keyspace);
        builder.plan.read_hints = Some(hints);
        builder.plan.lite = lite;
        builder
    }

    pub fn cleanup_locks(
        self,
        ctx: ResolveLocksContext,
        options: ResolveLocksOptions,
        backoff: Backoff,
        keyspace: Keyspace,
    ) -> PlanBuilder<PdC, CleanupLocks<P, PdC>, Ph>
    where
        P: Shardable + NextBatch,
        P::Result: HasLocks + HasNextBatch + HasRegionError + HasKeyErrors,
    {
        PlanBuilder {
            pd_client: self.pd_client.clone(),
            plan: CleanupLocks {
                inner: self.plan,
                ctx,
                options,
                store: None,
                backoff,
                pd_client: self.pd_client,
                keyspace,
            },
            phantom: PhantomData,
        }
    }

    /// Merge the results of a request. Usually used where a request is sent to multiple regions
    /// to combine the responses from each region.
    pub fn merge<In, M: Merge<In>>(self, merge: M) -> PlanBuilder<PdC, MergeResponse<P, In, M>, Ph>
    where
        In: Clone + Send + Sync + 'static,
        P: Plan<Result = Vec<Result<In>>>,
    {
        PlanBuilder {
            pd_client: self.pd_client.clone(),
            plan: MergeResponse {
                inner: self.plan,
                merge,
                phantom: PhantomData,
            },
            phantom: PhantomData,
        }
    }

    /// Apply the default processing step to a response (usually only needed if the request is sent
    /// to a single region because post-porcessing can be incorporated in the merge step for
    /// multi-region requests).
    pub fn post_process_default(self) -> PlanBuilder<PdC, ProcessResponse<P, DefaultProcessor>, Ph>
    where
        P: Plan,
        DefaultProcessor: Process<P::Result>,
    {
        PlanBuilder {
            pd_client: self.pd_client.clone(),
            plan: ProcessResponse {
                inner: self.plan,
                processor: DefaultProcessor,
            },
            phantom: PhantomData,
        }
    }
}

/// Named flags for [`PlanBuilder::make_retry_multi_region`]: passed positionally,
/// three same-typed bools would let a transposed call site compile silently.
#[derive(Default)]
struct RetryFlags {
    preserve_region_results: bool,
    terminal_on_undetermined: bool,
    terminal_on_dispatch_error: bool,
}

impl<PdC: PdClient, P: Plan + Shardable> PlanBuilder<PdC, P, NoTarget>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    /// Split the request into shards sending a request to the region of each shard.
    pub fn retry_multi_region(
        self,
        backoff: Backoff,
    ) -> PlanBuilder<PdC, RetryableMultiRegion<P, PdC>, Targetted> {
        self.make_retry_multi_region(backoff, RetryFlags::default())
    }

    /// Preserve all results, even some of them are Err.
    /// To pass all responses to merge, and handle partial successful results correctly.
    pub fn retry_multi_region_preserve_results(
        self,
        backoff: Backoff,
    ) -> PlanBuilder<PdC, RetryableMultiRegion<P, PdC>, Targetted> {
        self.make_retry_multi_region(
            backoff,
            RetryFlags {
                preserve_region_results: true,
                ..Default::default()
            },
        )
    }

    /// Like [`Self::retry_multi_region`], but an `errorpb.UndeterminedResult` is
    /// terminal on first sight. For commit points (primary commit; async/1PC
    /// prewrite) — see `RetryableMultiRegion::terminal_on_undetermined`.
    pub fn retry_multi_region_terminal_on_undetermined(
        self,
        backoff: Backoff,
    ) -> PlanBuilder<PdC, RetryableMultiRegion<P, PdC>, Targetted> {
        self.make_retry_multi_region(
            backoff,
            RetryFlags {
                terminal_on_undetermined: true,
                ..Default::default()
            },
        )
    }

    /// Like [`Self::retry_multi_region_terminal_on_undetermined`], and additionally
    /// a DISPATCH-stage gRPC error is terminal. For the request whose replay is not
    /// idempotent with respect to its own result (raw CAS): a lost response is as
    /// ambiguous as an undetermined apply outcome, and a replay could contradict the
    /// first attempt's own effect. Sharding/connection errors still retry — see
    /// `RetryableMultiRegion::terminal_on_dispatch_error`.
    pub fn retry_multi_region_terminal_on_ambiguous_outcome(
        self,
        backoff: Backoff,
    ) -> PlanBuilder<PdC, RetryableMultiRegion<P, PdC>, Targetted> {
        self.make_retry_multi_region(
            backoff,
            RetryFlags {
                terminal_on_undetermined: true,
                terminal_on_dispatch_error: true,
                ..Default::default()
            },
        )
    }

    fn make_retry_multi_region(
        self,
        backoff: Backoff,
        flags: RetryFlags,
    ) -> PlanBuilder<PdC, RetryableMultiRegion<P, PdC>, Targetted> {
        PlanBuilder {
            pd_client: self.pd_client.clone(),
            plan: RetryableMultiRegion {
                inner: self.plan,
                pd_client: self.pd_client,
                backoff,
                preserve_region_results: flags.preserve_region_results,
                terminal_on_undetermined: flags.terminal_on_undetermined,
                terminal_on_dispatch_error: flags.terminal_on_dispatch_error,
            },
            phantom: PhantomData,
        }
    }
}

impl<PdC: PdClient, P: Plan, Ph: PlanBuilderPhase> PlanBuilder<PdC, ResolveLock<P, PdC>, Ph>
where
    P::Result: HasLocks,
{
    /// Retry the lock resolution's own requests on region errors with `backoff` instead of
    /// [`DEFAULT_REGION_BACKOFF`]. A read passes its `RetryOptions::region_backoff`: client-go
    /// resolves with the read's own `Backoffer` (`ResolveLocks(bo, ..)`), so a lock met while
    /// a TiKV is down does not fail the read after a fixed ~1.5 s (tidb-rs
    /// `client-go-parity.md` P0-1).
    #[must_use]
    pub fn lock_region_backoff(mut self, mut backoff: Backoff) -> Self {
        use crate::timestamp::TimestampExt;
        if backoff.txn_start_ts().is_none() {
            backoff.set_txn_start_ts(self.plan.timestamp.version());
        }
        self.plan.region_backoff = backoff;
        self
    }
}

impl<PdC: PdClient, R: KvRequest> PlanBuilder<PdC, Dispatch<R>, NoTarget> {
    /// Target the request at a single region; caller supplies the store to target.
    pub async fn single_region_with_store(
        self,
        store: RegionStore,
    ) -> Result<PlanBuilder<PdC, Dispatch<R>, Targetted>> {
        set_single_region_store(self.plan, store, self.pd_client)
    }

    /// Target the request at a specific peer of `region` with explicit `replica_read` routing.
    ///
    /// Defense-in-depth: `replica_read` is forced to `false` when `!request.is_read_req()`.
    pub(crate) fn single_region_with_target(
        mut self,
        store: RegionStore,
        region: &RegionWithLeader,
        peer: &metapb::Peer,
        replica_read: bool,
    ) -> PlanBuilder<PdC, Dispatch<R>, Targetted> {
        let replica_read = replica_read && self.plan.request.is_read_req();
        self.plan.request.set_target(region, peer, replica_read);
        self.plan.target_region_id = region.region.id;
        self.plan.target_store_id = peer.store_id;
        if self.plan.rpc_target_observer.is_some()
            || self.plan.rpc_trace_observer.is_some()
            || self
                .plan
                .store_limiter
                .as_ref()
                .is_some_and(|l| l.limit() > 0)
        {
            self.plan.target_addr = Some(store.store_address().to_owned());
        }
        self.plan.kv_client = Some(store.client);
        PlanBuilder {
            plan: self.plan,
            pd_client: self.pd_client,
            phantom: PhantomData,
        }
    }
}

impl<PdC: PdClient, P: Plan + StoreRequest> PlanBuilder<PdC, P, NoTarget>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    pub fn all_stores(
        self,
        backoff: Backoff,
    ) -> PlanBuilder<PdC, RetryableAllStores<P, PdC>, Targetted> {
        PlanBuilder {
            pd_client: self.pd_client.clone(),
            plan: RetryableAllStores {
                inner: self.plan,
                pd_client: self.pd_client,
                backoff,
            },
            phantom: PhantomData,
        }
    }
}

impl<PdC: PdClient, P: Plan + Shardable> PlanBuilder<PdC, P, NoTarget>
where
    P::Result: HasKeyErrors,
{
    pub fn preserve_shard(self) -> PlanBuilder<PdC, PreserveShard<P>, NoTarget> {
        PlanBuilder {
            pd_client: self.pd_client.clone(),
            plan: PreserveShard {
                inner: self.plan,
                shard: None,
            },
            phantom: PhantomData,
        }
    }
}

impl<PdC: PdClient, P: Plan> PlanBuilder<PdC, P, Targetted>
where
    P::Result: HasKeyErrors + HasRegionErrors,
{
    pub fn extract_error(self) -> PlanBuilder<PdC, ExtractError<P>, Targetted> {
        PlanBuilder {
            pd_client: self.pd_client,
            plan: ExtractError { inner: self.plan },
            phantom: self.phantom,
        }
    }
}

fn set_single_region_store<PdC: PdClient, R: KvRequest>(
    mut plan: Dispatch<R>,
    store: RegionStore,
    pd_client: Arc<PdC>,
) -> Result<PlanBuilder<PdC, Dispatch<R>, Targetted>> {
    plan.request.set_leader(&store.region_with_leader)?;
    plan.target_region_id = store.region_with_leader.region.id;
    plan.target_store_id = store.store_id();
    if plan.rpc_target_observer.is_some()
        || plan.rpc_trace_observer.is_some()
        || plan.store_limiter.as_ref().is_some_and(|l| l.limit() > 0)
    {
        plan.target_addr = Some(store.store_address().to_owned());
    }
    plan.kv_client = Some(store.client);
    Ok(PlanBuilder {
        plan,
        pd_client,
        phantom: PhantomData,
    })
}

/// Indicates that a request operates on a single key.
pub trait SingleKey {
    #[allow(clippy::ptr_arg)]
    fn key(&self) -> &Vec<u8>;
}
