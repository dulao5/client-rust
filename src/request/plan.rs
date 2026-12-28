// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::marker::PhantomData;
use std::sync::Arc;

use async_recursion::async_recursion;
use async_trait::async_trait;
use futures::prelude::*;
use log::debug;
use log::error;
use log::info;
use log::warn;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tonic::Code;

use crate::backoff::Backoff;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::pd::PdClient;
use crate::proto::errorpb;
use crate::proto::errorpb::EpochNotMatch;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::pdpb::Timestamp;
use crate::region::StoreId;
use crate::region::{RegionVerId, RegionWithLeader};
use crate::region_cache::EpochNotMatchOutcome;
use crate::request::shard::HasNextBatch;
use crate::request::NextBatch;
use crate::request::Shardable;
use crate::request::{KvRequest, StoreRequest};
use crate::stats::tikv_stats;
use crate::store::HasRegionError;
use crate::store::HasRegionErrors;
use crate::store::KvClient;
use crate::store::Liveness;
use crate::store::RegionStore;
use crate::store::{HasKeyErrors, Store};
use crate::timestamp::TimestampExt;
use crate::transaction::resolve_locks_with_expiry;
use crate::transaction::HasLocks;
use crate::transaction::LockBackoff;
use crate::transaction::LostReplies;
use crate::transaction::ResolveLocksContext;
use crate::transaction::ResolveLocksOptions;
use crate::util::iter::FlatMapOkIterExt;
use crate::Error;
use crate::Result;

use super::keyspace::Keyspace;
use super::replica::ReplicaSelector;
use super::replica::SelectedReplica;

/// A plan for how to execute a request. A user builds up a plan with various
/// options, then exectutes it.
#[async_trait]
pub trait Plan: Sized + Clone + Sync + Send + 'static {
    /// The ultimate result of executing the plan (should be a high-level type, not a GRPC response).
    type Result: Send;

    /// Execute the plan.
    async fn execute(&self) -> Result<Self::Result>;

    /// The name of the request this plan sends (e.g. `kv_get`), for logs; empty if unknown.
    fn label(&self) -> &'static str {
        ""
    }

    /// Optional per-attempt RPC target observer attached to the underlying `Dispatch` plan.
    #[doc(hidden)]
    fn rpc_target_observer(&self) -> Option<crate::RpcTargetObserver> {
        None
    }

    /// Optional per-attempt RPC trace observer attached to the underlying `Dispatch` plan.
    #[doc(hidden)]
    fn rpc_trace_observer(&self) -> Option<crate::RpcTraceObserver> {
        None
    }

    /// Optional `Context.source_stmt` metadata attached to the underlying `Dispatch` plan.
    #[doc(hidden)]
    fn source_stmt(&self) -> Option<crate::SourceStmtInfo> {
        None
    }

    /// Advance the `(send_seq, attempt)` grouping coordinates for an attempt inside the active
    /// `SendReqCtx`-equivalent loop (allocating a fresh `send_seq` with `attempt = 0` on the
    /// first attempt, or incrementing `attempt` on an in-loop retry). No-op when untraced.
    #[doc(hidden)]
    fn prepare_trace_attempt(&mut self) {}

    /// Clear the active `send_seq` so the next dispatch starts a fresh `SendReqCtx`-equivalent
    /// group (used on multi-region sharding, outer region re-split/reload, and post-lock retry).
    #[doc(hidden)]
    fn reset_trace_send(&mut self) {}

    /// Set the routing target (`Context.region_id`, `region_epoch`, `peer`) on the inner request,
    /// if applicable.
    #[doc(hidden)]
    fn set_target(&mut self, _region: &RegionWithLeader, _peer: &metapb::Peer) {}

    /// Mark `Context.is_retry_request = true` on the inner request after an attempt has been
    /// dispatched, so every subsequent retry (failover candidate, same-region retry, split
    /// child shard, or post-lock-resolution retry) carries `is_retry_request = true`.
    #[doc(hidden)]
    fn mark_retry_request(&mut self) {}

    /// Make the lock resolution inside this plan draw from `budget`, a
    /// [`Backoff::time_budget`] forked for one region of a multi-region request, so that a
    /// region's retries, lock resolution and lock waits share one budget as client-go's
    /// per-batch `bo` does. Plans without lock resolution ignore it.
    fn use_budget(&mut self, _budget: &Backoff) {}

    /// Attach `limiter` when `tidb_store_limit` became non-zero after this plan was constructed
    /// (zero-cost no-op while `limit <= 0`).
    #[doc(hidden)]
    fn refresh_store_limiter(&mut self, _limiter: Option<&Arc<crate::store_limit::StoreLimiter>>) {}
}

/// The simplest plan which just dispatches a request to a specific kv server.
#[derive(Clone)]
pub struct Dispatch<Req: KvRequest> {
    pub request: Req,
    pub kv_client: Option<Arc<dyn KvClient + Send + Sync>>,
    /// Optional per-attempt RPC target address observer (`client-go` `interceptor.RPCInterceptor`).
    pub(crate) rpc_target_observer: Option<crate::RpcTargetObserver>,
    /// Optional per-attempt RPC trace observer (`client-go` OpenTracing RPC span +
    /// `buildSpanInfoFromResp` + `batchRecvLoop` receive event).
    pub(crate) rpc_trace_observer: Option<crate::RpcTraceObserver>,
    /// Optional `Context.source_stmt.{connection_id, session_alias}` injected on outbound RPCs.
    pub(crate) source_stmt: Option<crate::SourceStmtInfo>,
    /// Target store address captured in `apply_store` only when `rpc_target_observer`,
    /// `rpc_trace_observer`, or an active `store_limiter` needs it.
    pub(crate) target_addr: Option<String>,
    /// Target region ID captured when targeting a region for [`Self::rpc_trace_observer`].
    pub(crate) target_region_id: u64,
    /// Target TiKV store ID captured in `apply_store` / `set_target` for [`Self::store_limiter`].
    pub(crate) target_store_id: u64,
    /// Active `SendReqCtx`-equivalent grouping ID (`0` until first traced attempt).
    pub(crate) trace_send_seq: u64,
    /// Zero-based attempt index within [`Self::trace_send_seq`].
    pub(crate) trace_attempt: u32,
    /// Optional client-side resource group controller (RU accounting and per-group priority override).
    pub(crate) resource_control: Option<Arc<crate::ResourceGroupController>>,
    /// Per-client per-store in-flight request limiter (`None` when `limit <= 0` at plan build).
    pub(crate) store_limiter: Option<Arc<crate::store_limit::StoreLimiter>>,
    /// Number of Voter + Learner peers in the target region (client-go `req.ReplicaNumber`),
    /// defaulting to `1` when peer metadata is absent.
    pub(crate) replica_number: i64,
    /// `Some` for a request that may commit its transaction, see [`LostReplies`].
    pub(crate) lost_replies: Option<Arc<LostReplies>>,
}

/// Counts Voter + Learner peers of `region` matching client-go
/// `locate/region_request.go:1077-1085` (falling back to `1` when empty).
pub(crate) fn region_replica_number(region: &metapb::Region) -> i64 {
    let count = region
        .peers
        .iter()
        .filter(|p| {
            matches!(
                p.role(),
                metapb::PeerRole::Voter | metapb::PeerRole::Learner
            )
        })
        .count() as i64;
    if count > 0 {
        count
    } else {
        1
    }
}

#[async_trait]
impl<Req: KvRequest> Plan for Dispatch<Req> {
    type Result = Req::Response;

    fn label(&self) -> &'static str {
        self.request.label()
    }

    fn rpc_target_observer(&self) -> Option<crate::RpcTargetObserver> {
        self.rpc_target_observer.clone()
    }

    fn rpc_trace_observer(&self) -> Option<crate::RpcTraceObserver> {
        self.rpc_trace_observer.clone()
    }

    fn source_stmt(&self) -> Option<crate::SourceStmtInfo> {
        self.source_stmt.clone()
    }

    fn prepare_trace_attempt(&mut self) {
        if self.rpc_trace_observer.is_some() {
            if self.trace_send_seq == 0 {
                self.trace_send_seq = crate::util::exec_details::next_rpc_trace_send_seq();
                self.trace_attempt = 0;
            } else {
                self.trace_attempt = self.trace_attempt.saturating_add(1);
            }
        }
    }

    fn reset_trace_send(&mut self) {
        self.trace_send_seq = 0;
        self.trace_attempt = 0;
    }

    fn set_target(&mut self, region: &RegionWithLeader, peer: &metapb::Peer) {
        self.target_region_id = region.region.id;
        self.target_store_id = peer.store_id;
        self.replica_number = region_replica_number(&region.region);
        self.request.set_target(region, peer, false);
    }

    fn mark_retry_request(&mut self) {
        self.request.set_is_retry_request(true);
    }

    fn refresh_store_limiter(&mut self, limiter: Option<&Arc<crate::store_limit::StoreLimiter>>) {
        if self.store_limiter.is_none() {
            if let Some(limiter) = limiter {
                if limiter.limit() > 0 {
                    self.store_limiter = Some(Arc::clone(limiter));
                }
            }
        }
    }

    async fn execute(&self) -> Result<Self::Result> {
        // go: client-go locate.RegionRequestSender.trySend L2
        let store_token = match &self.store_limiter {
            Some(limiter) if self.target_store_id != 0 => limiter.acquire_if_enabled(
                self.target_store_id,
                self.target_addr.as_deref().unwrap_or(""),
            )?,
            _ => None,
        };
        let stats = tikv_stats(self.request.label());
        let clear_replica_read = !self.request.is_read_req() && self.request.has_replica_read();
        // `PlanBuilder::source_stmt` already wrote it into the request; a request without it (a
        // plan that replaced its context) gets it here.
        let source_stmt = self.source_stmt.as_ref().filter(|info| {
            !self
                .request
                .kvrpc_context()
                .and_then(|c| c.source_stmt.as_ref())
                .is_some_and(|s| {
                    s.connection_id == info.connection_id && s.session_alias == info.session_alias
                })
        });

        // Client-side resource control pre-RPC hook (client-go `interceptedClient.SendRequest`,
        // `client_interceptor.go:48-66`): charges the base RU cost to the resource group, waiting for
        // tokens if it has none left, and fills `penalty` and `override_priority` when currently
        // unset (`0`).
        let mut rc_active: Option<(Arc<crate::ResourceGroupController>, crate::RequestCharge)> =
            None;
        let ru_details = if let Some(controller) = &self.resource_control {
            let ctx = self.request.kvrpc_context();
            let rg_name = ctx
                .and_then(|c| c.resource_control_context.as_ref())
                .map_or("", |rc| rc.resource_group_name.as_str());
            let req_source = ctx.map_or("", |c| c.request_source.as_str());
            let (is_write, write_bytes) =
                crate::resource_control::request_write_info(&self.request);
            if let Some(charge) = controller
                .on_request(
                    rg_name,
                    req_source,
                    crate::RequestInfo {
                        is_write,
                        write_bytes,
                        replica_number: self.replica_number.max(1),
                        store_id: self.target_store_id,
                    },
                )
                .await?
            {
                let details = crate::resource_control::current_ru_details();
                if let Some(d) = &details {
                    d.update(&charge.consumption, charge.wait_duration);
                }
                rc_active = Some((Arc::clone(controller), charge));
                details
            } else {
                None
            }
        } else {
            None
        };

        let changed;
        let request = if clear_replica_read || source_stmt.is_some() || rc_active.is_some() {
            let mut request = self.request.clone();
            if clear_replica_read {
                request.clear_replica_read();
            }
            if let Some(info) = source_stmt {
                request.set_source_stmt(info.connection_id, &info.session_alias);
            }
            if let Some((_, charge)) = &rc_active {
                request.set_override_priority_if_unset(u64::from(charge.priority));
                request.set_resource_group_penalty(charge.penalty.into());
            }
            changed = request;
            &changed
        } else {
            &self.request
        };
        if let (Some(observer), Some(addr)) = (&self.rpc_target_observer, &self.target_addr) {
            observer.observe(addr);
        }
        let kv_client = self
            .kv_client
            .as_ref()
            .expect("Unreachable: kv_client has not been initialised in Dispatch");
        let (result, trace_timing) = if self.rpc_trace_observer.is_some() {
            let wall_start = std::time::SystemTime::now();
            let mono_start = std::time::Instant::now();
            let (res, batch_receive) =
                crate::util::exec_details::capture_batch_receive(kv_client.dispatch(request)).await;
            let elapsed = mono_start.elapsed();
            (res, Some((wall_start, elapsed, batch_receive)))
        } else {
            (kv_client.dispatch(request).await, None)
        };
        let result: Result<Req::Response> = {
            let result = stats.done(result);
            if let Some(lost_replies) = &self.lost_replies {
                lost_replies.record(request.as_any(), &result);
            }
            result.map(|r| {
                *r.downcast()
                    .expect("Downcast failed: request and response type mismatch")
            })
        };
        let response_info = result
            .as_ref()
            .ok()
            .map(|r| crate::resource_control::extract_response_info(r));
        let mut refused = None;
        if let (Some((controller, charge)), Some((read_bytes, kv_cpu))) = (rc_active, response_info)
        {
            match controller.on_response(&charge, read_bytes, kv_cpu).await {
                Ok((consumption, waited)) => {
                    if let Some(d) = &ru_details {
                        d.update(&consumption, waited);
                    }
                }
                Err(err) => refused = Some(err),
            }
        }
        drop(store_token);
        if let (Some(observer), Some((start, duration, batch_receive))) =
            (&self.rpc_trace_observer, trace_timing)
        {
            let exec_details_v2 = result
                .as_ref()
                .ok()
                .and_then(|r| crate::util::exec_details::extract_exec_details_v2(r));
            let send_seq = if self.trace_send_seq != 0 {
                self.trace_send_seq
            } else {
                crate::util::exec_details::next_rpc_trace_send_seq()
            };
            let event = crate::RpcTraceEvent {
                send_seq,
                attempt: self.trace_attempt,
                region_id: self.target_region_id,
                store_addr: self.target_addr.clone().unwrap_or_default(),
                cmd_type: crate::util::exec_details::cmd_type_from_label(self.request.label()),
                start,
                duration,
                exec_details_v2,
                batch_receive,
            };
            observer.observe(&event);
        }
        if let Some(err) = refused {
            return Err(err);
        }
        result
    }
}

impl<Req: KvRequest + StoreRequest> StoreRequest for Dispatch<Req> {
    fn apply_store(&mut self, store: &Store) {
        debug_assert!(
            self.rpc_target_observer.is_none(),
            "StoreRequest does not carry a store address for RpcTargetObserver"
        );
        debug_assert!(
            self.rpc_trace_observer.is_none(),
            "StoreRequest does not carry a region/store address for RpcTraceObserver"
        );
        self.kv_client = Some(store.client.clone());
        self.request.apply_store(store);
    }
}

const MULTI_REGION_CONCURRENCY: usize = 16;
const MULTI_STORES_CONCURRENCY: usize = 16;

pub(crate) fn is_grpc_error(e: &Error) -> bool {
    matches!(e, Error::GrpcAPI(_) | Error::Grpc(_))
}

// go: client-go locate.isCauseByDeadlineExceeded L1
pub(crate) fn is_grpc_deadline_exceeded(e: &Error) -> bool {
    matches!(e, Error::GrpcAPI(status) if status.code() == Code::DeadlineExceeded)
}

/// Await every task in `join_set`, reassembling the results in spawn order.
///
/// Contract: on any join failure (a panicked or cancelled task) the remaining tasks
/// are aborted via [`JoinSet::shutdown`] before the error is returned — an error from
/// the surrounding handler therefore means *no further effects from this call*. The
/// previous `try_join_all`-over-`JoinHandle`s code instead **detached** in-flight
/// tasks on early return, which let them race on after the caller had already
/// observed the failure and panicked the runtime's timer driver when a short-lived
/// runtime shut down underneath them (#534).
async fn collect_join_set_results<T>(
    mut join_set: JoinSet<(usize, T)>,
    task_count: usize,
    handler_name: &str,
) -> Result<Vec<T>>
where
    T: Send + 'static,
{
    let mut results = (0..task_count).map(|_| None).collect::<Vec<_>>();
    while let Some(join_result) = join_set.join_next().await {
        match join_result {
            Ok((idx, val)) => results[idx] = Some(val),
            Err(e) => {
                error!(
                    handler = handler_name,
                    task_count = task_count,
                    error:% = e;
                    "failed to join task"
                );
                join_set.shutdown().await;
                return Err(Error::JoinError(e));
            }
        }
    }

    Ok(results
        .into_iter()
        .map(|result| result.expect("all spawned tasks should return a result"))
        .collect())
}

/// Did the server say the request's outcome is UNKNOWN — e.g. a raft timeout where the
/// apply result was never observed (`errorpb.UndeterminedResult`)? A commit receiving
/// this must be reported as undetermined: reporting plain failure would invite the
/// caller to retry effects that may already be durable.
pub(crate) fn is_undetermined_region_error(e: &Error) -> bool {
    matches!(e, Error::RegionError(re) if re.undetermined_result.is_some())
}

/// Did this error come from the response body, rather than from a failure to obtain a
/// response at all?
///
/// These are the two error types the `HasKeyErrors` response impls construct — see
/// `has_key_error!` / `extract_errors` (a `kvrpcpb::KeyError` field) and `has_str_error!`
/// (a raw endpoint's string `error` field). Everything else reaching `key_errors()` got
/// there through the catch-all arm of `HasKeyErrors for Result<T, Error>`, which reports
/// any per-shard `Err` — a transport failure, an exhausted retry — and must not be
/// relabelled as something the server said about a key.
fn is_response_error(e: &Error) -> bool {
    matches!(e, Error::KeyError(_) | Error::KvError { .. })
}

pub struct RetryableMultiRegion<P: Plan, PdC: PdClient> {
    pub(super) inner: P,
    pub pd_client: Arc<PdC>,
    pub backoff: Backoff,

    /// Preserve all regions' results for other downstream plans to handle.
    /// If true, return Ok and preserve all regions' results, even if some of them are Err.
    /// Otherwise, return the first Err if there is any.
    pub preserve_region_results: bool,

    /// Terminal treatment of `errorpb.UndeterminedResult` (an unknown raft apply
    /// outcome). client-go's transport never retries it and each ACTION decides
    /// (region_request.go: "should not retry ... processed by the caller"); its one
    /// terminal action is the primary non-async commit (commit.go: returns
    /// ErrResultUndetermined). Plans opt in when a replay could produce a WRONG
    /// RESULT (raw CAS replaying against its own effect) or when the request is a
    /// commit point and a later, different retry error must not overwrite the
    /// uncertainty (primary commit; async/1PC prewrite — stricter than client-go,
    /// in the safe direction). Everything else retries: re-applying an idempotent
    /// request resolves the uncertainty, and on backoff exhaustion the error
    /// escapes UNCHANGED for the caller to classify.
    pub terminal_on_undetermined: bool,

    /// Terminal treatment of a DISPATCH-stage gRPC error, for the request whose
    /// replay is not idempotent with respect to its own result: raw CAS. Once the
    /// request may have been sent, a lost response is as ambiguous as
    /// `errorpb.UndeterminedResult` — a replay would compare against the first
    /// attempt's own write and could report `succeed = false` for a write that
    /// happened. Sharding/connection errors still retry (the request was never
    /// sent), and commit points do NOT set this: replaying a commit is idempotent —
    /// it can only resolve the uncertainty — and client-go's transport likewise
    /// retries RPC errors there (region_request.go, onSendFail).
    pub terminal_on_dispatch_error: bool,
}

struct CandidateResponse<R> {
    response: R,
    key_errors: Option<Vec<Error>>,
    region_error: Option<errorpb::Error>,
    region_store: RegionStore,
    used_fallback: bool,
}

impl<R> CandidateResponse<R>
where
    R: HasKeyErrors + HasRegionError,
{
    fn new(mut response: R, region_store: RegionStore, used_fallback: bool) -> Self {
        let key_errors = response.key_errors();
        let region_error = response.region_error();
        Self {
            response,
            key_errors,
            region_error,
            region_store,
            used_fallback,
        }
    }

    fn is_fallback_not_leader(&self) -> bool {
        self.used_fallback
            && self.key_errors.is_none()
            && self
                .region_error
                .as_ref()
                .is_some_and(|error| error.not_leader.is_some())
    }

    fn is_fallback_server_busy(&self) -> bool {
        self.used_fallback
            && self.key_errors.is_none()
            && self
                .region_error
                .as_ref()
                .is_some_and(|error| error.server_is_busy.is_some())
    }

    fn accepted_fallback_leader(&self) -> Option<metapb::Peer> {
        // go: client-go locate.replicaSelector.onSendSuccess L2
        if !self.used_fallback || self.region_error.is_some() {
            return None;
        }
        self.region_store.region_with_leader.leader.clone()
    }
}

enum CandidateAttempt<R> {
    Response(Box<CandidateResponse<R>>),
    MapRegionToStoreError(Error),
    RoutingError {
        error: Error,
        invalidate_region: bool,
    },
    OtherError(Error),
}

enum CandidateRoundResult<R> {
    Response(Box<CandidateResponse<R>>),
    MapRegionToStoreError(Error),
    RoutingError {
        error: Error,
        invalidate_region: bool,
    },
    OtherError(Error),
}

struct RetryContext<PdC> {
    pd_client: Arc<PdC>,
    /// Limits the requests in flight at the same time.
    permits: Arc<Semaphore>,
    preserve_region_results: bool,
    terminal_on_undetermined: bool,
    terminal_on_dispatch_error: bool,
}

impl<PdC> Clone for RetryContext<PdC> {
    fn clone(&self) -> Self {
        Self {
            pd_client: self.pd_client.clone(),
            permits: self.permits.clone(),
            preserve_region_results: self.preserve_region_results,
            terminal_on_undetermined: self.terminal_on_undetermined,
            terminal_on_dispatch_error: self.terminal_on_dispatch_error,
        }
    }
}

pub(crate) enum GrpcErrorAction {
    TryNextPeer,
    TryNextPeerAndInvalidate,
    Return,
}

/// What one attempt at a region decided (see `RetryableMultiRegion::single_shard_handler`).
enum ShardStep<P, R> {
    /// The final answer for the region.
    Done(Result<R>),
    /// Retry the same region, after any backoff already slept.
    Again {
        plan: Box<P>,
        backoff: Backoff,
        selector: ReplicaSelector,
    },
}

// go: client-go locate.RegionRequestSender.onSendFail L2
pub(crate) fn grpc_error_action(error: &Error) -> GrpcErrorAction {
    match error {
        // A transport setup error means this Store cannot currently be used.
        Error::Grpc(_) => GrpcErrorAction::TryNextPeerAndInvalidate,
        Error::GrpcAPI(status) if std::error::Error::source(status).is_some() => {
            // Tonic maps lower-level I/O and HTTP/2 failures to Status, and
            // keeps the transport error as its source. Its code is not always
            // Unavailable (for example, an HTTP/2 failure can be Internal or
            // ResourceExhausted), so inspect the source before the code.
            GrpcErrorAction::TryNextPeerAndInvalidate
        }
        Error::GrpcAPI(status) => match status.code() {
            // client-go retries a remote/keepalive cancellation after replacing
            // the connection. Dropping a Rust request future cancels this whole
            // task, so a Canceled status observed here came from the RPC side.
            // Tonic can synthesize source-less Internal/Unknown statuses when
            // an HTTP/2 stream ends before a complete response is decoded
            // (for example "Missing response message"). Those are
            // indistinguishable here from an application status, but treating
            // them as terminal would miss the cold-region recovery path when
            // the cached leader disconnects mid-response.
            Code::Unavailable | Code::Cancelled | Code::Internal | Code::Unknown => {
                GrpcErrorAction::TryNextPeerAndInvalidate
            }
            // A request deadline does not prove that the Store or Region route
            // is stale. Try another replica, but preserve the shared caches.
            Code::DeadlineExceeded => GrpcErrorAction::TryNextPeer,
            // Application-level statuses (invalid arguments, auth failures,
            // unsupported APIs, explicit server resource limits, etc.) cannot
            // be healed by replaying the request on every replica. client-go
            // asks the Store's health service on every send failure to tell
            // this case apart; here the liveness check (`StoreLiveness`) only
            // follows transport-level failures, so an explicit status with no
            // transport source is still taken as the server's answer.
            _ => GrpcErrorAction::Return,
        },
        _ => GrpcErrorAction::Return,
    }
}

// go: client-go locate.baseReplicaSelector.checkLiveness L2
// go: client-go locate.replicaSelector.onSendFailure L2
/// After a connection-level failure to a store, check its liveness (client-go `onSendFail` →
/// `replicaSelector.onSendFailure` → `checkLiveness`, internal/locate/region_request.go:1663,
/// replica_selector.go:616): an unreachable store is skipped by later rounds until its
/// health-check loop sees it back.
pub(crate) async fn check_store_liveness<PdC: PdClient>(pd_client: &Arc<PdC>, store_id: StoreId) {
    if let Some(store_liveness) = pd_client.store_liveness() {
        let liveness = store_liveness.check(store_id).await;
        debug!(
            store_id = store_id,
            liveness:? = liveness;
            "store liveness after a send failure"
        );
    }
}

/// Whether `error` is a NotLeader whose leader hint names a store not known to be reachable.
///
/// A follower of a hibernated Region can still name the dead leader. client-go updates the
/// leader and retries at once (`onNotLeader`, internal/locate/replica_selector.go:474), and its
/// per-request selector then skips that leader and every replica already tried. The
/// single-target paths keep no such state, so they back off instead of retrying at once,
/// which would loop between the dead leader's hint and the same follower.
pub(crate) fn not_leader_hint_is_unreachable<PdC: PdClient>(
    pd_client: &PdC,
    error: &errorpb::Error,
) -> bool {
    let hint = error
        .not_leader
        .as_ref()
        .and_then(|not_leader| not_leader.leader.as_ref());
    match (pd_client.store_liveness(), hint) {
        (Some(store_liveness), Some(leader)) => {
            store_liveness.get(leader.store_id) != Liveness::Reachable
        }
        _ => false,
    }
}

impl<P: Plan + Shardable, PdC: PdClient> RetryableMultiRegion<P, PdC>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    fn retry_context(&self) -> RetryContext<PdC> {
        // Limit the maximum concurrency of multi-region request. If there are
        // too many concurrent requests, TiKV is more likely to return a "TiKV
        // is busy" error
        // go: client-go util.NewRateLimit L3
        RetryContext {
            pd_client: self.pd_client.clone(),
            permits: Arc::new(Semaphore::new(MULTI_REGION_CONCURRENCY)),
            preserve_region_results: self.preserve_region_results,
            terminal_on_undetermined: self.terminal_on_undetermined,
            terminal_on_dispatch_error: self.terminal_on_dispatch_error,
        }
    }

    /// The first attempt of a plan with one shard, run on the calling task.
    async fn first_shard_attempt(
        context: RetryContext<PdC>,
        plan: Box<P>,
        region: RegionWithLeader,
        backoff: Backoff,
    ) -> Result<<Self as Plan>::Result> {
        let selector = ReplicaSelector::new(region);
        // Boxed as the spawned task was: the handler's future is large, and polling it
        // inline on the caller's stack can overflow small stacks (debug builds, tests).
        Box::pin(Self::single_shard_handler(context, plan, selector, backoff)).await
    }

    // A plan may involve multiple shards
    // go: client-go transaction.twoPhaseCommitter.doActionOnBatches L2
    // go: client-go locate.RegionRequestSender.SendReq L2
    #[async_recursion]
    // go: client-go locate.RegionCache.loadRegion L2
    async fn single_plan_handler(
        context: RetryContext<PdC>,
        current_plan: Box<P>,
        mut backoff: Backoff,
        first_attempt: bool,
    ) -> Result<<Self as Plan>::Result> {
        // go: client-go transaction.batchMutations.relocate L3
        let shards = loop {
            let shards = current_plan
                .shards(&context.pd_client)
                .collect::<Vec<_>>()
                .await;
            let pd_err_idx = shards
                .iter()
                .position(|res| res.as_ref().err().is_some_and(Error::is_pd_rpc_error));
            if let Some(idx) = pd_err_idx {
                let err = shards.into_iter().nth(idx).unwrap().unwrap_err();
                backoff.backoff(BackoffType::PdRpc, err).await?;
                continue;
            }
            break shards;
        };
        let shards_len = shards.len();
        debug!(shards = shards_len; "single_plan_handler");
        // The first attempt of a plan with one shard (a batch within one region): run it on this
        // task. Spawning it costs a task, a join set and two cross-thread wake-ups per request, a
        // visible share of a small request's latency; with one shard nothing runs in parallel.
        // client-go sends a single-region request from the calling goroutine too. Retries after a
        // region error (which re-enter this function from the shard handler) spawn as before: run
        // inline, every retry would nest one more level of polls on the caller's stack.
        if shards_len == 1 && first_attempt {
            let (shard, region) = shards.into_iter().next().expect("one shard")?;
            let mut plan = Box::new(current_plan.clone_then_apply_shard(shard));
            // A single region keeps the budget itself (see below).
            if backoff.is_time_budget() {
                plan.use_budget(&backoff);
            }
            let result = Self::first_shard_attempt(context.clone(), plan, region, backoff).await;
            return Self::merge_shard_results(&context, vec![result]);
        }
        let mut attempts = Vec::with_capacity(shards_len);
        for shard in shards {
            // Nothing has been sent yet: an error here has no effects to wait for.
            let (shard, region) = shard?;
            let mut clone = Box::new(current_plan.clone_then_apply_shard(shard));
            if shards_len > 1 {
                // Multi-region fanout (or re-split into multiple shards): each region shard gets
                // its own `SendReqCtx`-equivalent `send_seq`.
                clone.reset_trace_send();
            }
            let shard_context = context.clone();
            // Several regions at once: each gets its own copy of the budget, as client-go's
            // `bo.Fork()` + `Clone()` per batch (`batchGetKeysByRegions`,
            // txnsnapshot/snapshot.go:496-503); a single region keeps the budget itself
            // (:489-490).
            let backoff = if shards_len > 1 {
                backoff.fork()
            } else {
                backoff.clone()
            };
            if backoff.is_time_budget() {
                clone.use_budget(&backoff);
            }
            attempts.push(Self::single_shard_handler(
                shard_context,
                clone,
                ReplicaSelector::new(region),
                backoff,
            ));
        }

        let exec_details = crate::util::exec_details::current_exec_details();
        let ru_details = crate::resource_control::current_ru_details();
        let mut join_set = JoinSet::new();
        for (idx, attempt) in attempts.into_iter().enumerate() {
            // go: client-go transaction.batchExecutor.startWorker L3
            join_set.spawn(crate::util::exec_details::scope_optional(
                exec_details.clone(),
                crate::resource_control::scope_optional(ru_details.clone(), async move {
                    (idx, attempt.await)
                }),
            ));
        }
        // go: client-go transaction.batchExecutor.process L3
        let results = collect_join_set_results(join_set, shards_len, "single_plan_handler").await?;
        Self::merge_shard_results(&context, results)
    }

    /// The result of a plan from the results of its shards, in shard order.
    fn merge_shard_results(
        context: &RetryContext<PdC>,
        results: Vec<Result<<Self as Plan>::Result>>,
    ) -> Result<<Self as Plan>::Result> {
        if context.preserve_region_results {
            Ok(results
                .into_iter()
                .flat_map_ok(|x| x)
                .map(|x| match x {
                    Ok(r) => r,
                    Err(e) => Err(e),
                })
                .collect())
        } else {
            // A terminal undetermined outcome must never be masked by another shard's
            // determinate error. `collect::<Result<_>>()` would return the first error
            // by shard index, so if a lower-index shard failed with (say) a gRPC error
            // while a higher-index shard reported `UndeterminedResult`, the caller would
            // be told the request definitely failed — and might replay a transaction
            // that may already be durable. So an undetermined error
            // from ANY shard wins over a determinate one.
            let mut oks = Vec::with_capacity(results.len());
            let mut first_err: Option<Error> = None;
            let mut undetermined: Option<Error> = None;
            for r in results {
                match r {
                    Ok(v) => oks.push(v),
                    Err(e) if undetermined.is_none() && is_undetermined_region_error(&e) => {
                        undetermined = Some(e)
                    }
                    Err(e) if first_err.is_none() => first_err = Some(e),
                    Err(_) => {}
                }
            }
            if let Some(e) = undetermined.or(first_err) {
                return Err(e);
            }
            Ok(oks.into_iter().flatten().collect())
        }
    }

    // go: client-go locate.sendReqState.send L2
    async fn execute_candidate(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        region: &RegionWithLeader,
        target: &SelectedReplica,
        permits: &Semaphore,
        terminal_on_dispatch_error: bool,
    ) -> CandidateAttempt<P::Result> {
        let peer = &target.peer;
        let is_fallback = target.is_fallback;
        let mut candidate_region = region.clone();
        candidate_region.leader = Some(peer.clone());

        let region_store = match pd_client
            .clone()
            .map_region_to_store(candidate_region)
            .await
        {
            Ok(region_store) => region_store,
            Err(err) => {
                debug!(
                    fallback = is_fallback,
                    error:? = err;
                    "single_shard_handler::map_store failed"
                );
                if is_grpc_error(&err) {
                    check_store_liveness(pd_client, peer.store_id).await;
                }
                // Mapping includes opening the TiKV channel. Drop the Store
                // entry so a later attempt can reload a changed address from
                // PD instead of reconnecting to stale metadata indefinitely.
                pd_client.invalidate_store_cache(peer.store_id).await;
                return CandidateAttempt::MapRegionToStoreError(err);
            }
        };
        plan.refresh_store_limiter(pd_client.store_limiter());
        if let Err(error) = plan.apply_store(&region_store) {
            // Applying a successfully mapped Store mutates the request. This is
            // not a PD/connection lookup failure and trying another peer cannot
            // repair an invalid request.
            return CandidateAttempt::OtherError(error);
        }
        plan.set_target(region, peer);
        plan.prepare_trace_attempt();

        // Fallback attempts are sequential inside one shard, so at most one
        // concurrency permit is held at a time.
        // go: client-go util.RateLimit.GetToken L3
        let permit = permits.acquire().await.unwrap();
        let result = plan.execute().await;
        // go: client-go util.RateLimit.PutToken L3
        drop(permit);

        match result {
            Ok(response) => CandidateAttempt::Response(Box::new(CandidateResponse::new(
                response,
                region_store,
                is_fallback,
            ))),
            // go: client-go locate.RegionRequestSender.GetRPCError L3
            Err(error) if is_grpc_error(&error) => {
                debug!(
                    fallback = is_fallback,
                    error:? = error;
                    "single_shard_handler:execute: grpc error"
                );
                let action = grpc_error_action(&error);
                if matches!(action, GrpcErrorAction::TryNextPeerAndInvalidate) {
                    check_store_liveness(pd_client, peer.store_id).await;
                }
                // A non-idempotent request (raw CAS) may have reached the
                // server and must not be replayed, including on a follower.
                if terminal_on_dispatch_error {
                    pd_client.invalidate_region_cache(region.ver_id()).await;
                    pd_client.invalidate_store_cache(peer.store_id).await;
                    return CandidateAttempt::OtherError(error);
                }

                // go: client-go locate.RegionRequestSender.SendReqCtx L2
                // Transport/RPC retry inside the sender (`region_request.go:937-939`,
                // `prewrite.go:286-307`): subsequent retries (including any later re-sharded
                // children after EpochNotMatch) must carry `Context.is_retry_request = true`.
                if !matches!(action, GrpcErrorAction::Return) {
                    plan.mark_retry_request();
                }

                match action {
                    GrpcErrorAction::TryNextPeerAndInvalidate => {
                        pd_client.invalidate_store_cache(peer.store_id).await;
                        CandidateAttempt::RoutingError {
                            error,
                            invalidate_region: true,
                        }
                    }
                    GrpcErrorAction::TryNextPeer => CandidateAttempt::RoutingError {
                        error,
                        invalidate_region: false,
                    },
                    GrpcErrorAction::Return => CandidateAttempt::OtherError(error),
                }
            }
            Err(error) => {
                debug!(error:? = error; "single_shard_handler:execute: error");
                CandidateAttempt::OtherError(error)
            }
        }
    }

    // go: client-go locate.sendReqState.next L2
    async fn execute_candidate_round(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        selector: &mut ReplicaSelector,
        permits: &Semaphore,
        terminal_on_dispatch_error: bool,
    ) -> CandidateRoundResult<P::Result> {
        let region = selector.region().clone();
        let followers_only = selector.begin_round();
        let mut last_map_region_to_store_error = None;
        let mut last_routing_error = None;
        let mut invalidate_region = false;
        let mut saw_fallback_not_leader = false;
        let mut last_server_busy_response = None;
        let mut dispatched_in_round = 0usize;

        while let Some(target) = selector.next(|store_id| {
            pd_client
                .store_liveness()
                .map_or(Liveness::Reachable, |l| l.get(store_id))
        }) {
            if dispatched_in_round > 0 {
                // In-round candidate failover (`region_request.go:937-939`, `sendTimes > 0`).
                plan.mark_retry_request();
            }
            let attempt_start = tokio::time::Instant::now();
            let attempt = Self::execute_candidate(
                pd_client,
                plan,
                &region,
                &target,
                permits,
                terminal_on_dispatch_error,
            )
            .await;
            if !matches!(attempt, CandidateAttempt::MapRegionToStoreError(_)) {
                selector.record_attempt_duration(attempt_start.elapsed());
                dispatched_in_round += 1;
            }
            match attempt {
                CandidateAttempt::MapRegionToStoreError(error) => {
                    // Mapping includes Store lookup and opening a TiKV channel.
                    // One unavailable candidate must not hide a later healthy
                    // voter, especially while waking a cold Region.
                    last_map_region_to_store_error = Some(error);
                }
                CandidateAttempt::RoutingError {
                    error,
                    invalidate_region: candidate_invalidates_region,
                } => {
                    // Preserve the fact that at least one mapped candidate had
                    // a transport routing failure. A later mapping failure must
                    // not hide the need to reload an exhausted Region route.
                    invalidate_region |= candidate_invalidates_region;
                    last_routing_error = Some(error);
                }
                CandidateAttempt::Response(response) if response.is_fallback_not_leader() => {
                    // A follower hint is unnecessary for the three-replica cold-region path: keep
                    // walking the Region's voters. A real new leader will accept its request
                    // later in this same round.
                    saw_fallback_not_leader = true;
                }
                CandidateAttempt::Response(response) if response.is_fallback_server_busy() => {
                    // go: client-go locate.replicaSelector.canFastRetry L2
                    // A follower probe can be rejected at the entrance. Keep trying other voters
                    // before backing off (client-go `onServerIsBusy` + `canFastRetry`,
                    // `replica_selector.go:534-578`).
                    // go: client-go locate.baseReplicaSelector.addPendingBackoff L3
                    last_server_busy_response = Some(response);
                }
                CandidateAttempt::Response(response)
                    if response.region_error.as_ref().is_some_and(|err| {
                        err.stale_command.is_some() || err.data_is_not_ready.is_some()
                    }) =>
                {
                    // go: client-go locate.RegionRequestSender.onRegionError L2
                    // Neither `StaleCommand` nor `DataIsNotReady` waits or invalidates the cached
                    // region (client-go `region_request.go:1969-1981`, `:2056-2070`): the leader is
                    // tried again up to `MAX_REPLICA_ATTEMPT` times and `MAX_REPLICA_ATTEMPT_TIME`,
                    // then the remaining voters. An error that persists ends the round, and the
                    // caller backs off.
                    if let Some(region_err) = response.region_error {
                        metrics::region_error(&region_err, target.peer.store_id);
                        last_routing_error = Some(Error::RegionError(Box::new(region_err)));
                    }
                    selector.on_stale_command();
                }
                CandidateAttempt::OtherError(error) => {
                    return CandidateRoundResult::OtherError(error);
                }
                CandidateAttempt::Response(response) => {
                    return CandidateRoundResult::Response(response);
                }
            }
        }

        debug!(
            region:? = region.ver_id(),
            selector:? = selector;
            "replica selector exhausted candidates in round"
        );

        if invalidate_region {
            // A transport failure means the cached Region route may be stale.
            // Do not let a later fallback ServerIsBusy response preserve that
            // route: the follower may have rejected the request before
            // validating Region membership.
            if let Some(error) = last_routing_error.take() {
                return CandidateRoundResult::RoutingError {
                    error,
                    invalidate_region: true,
                };
            }
        }

        if saw_fallback_not_leader && !followers_only {
            // The cached peer list may be stale even though follower hints are
            // deliberately ignored. Reload it after exhausting every voter.
            return CandidateRoundResult::RoutingError {
                error: Error::LeaderNotFound {
                    region: region.ver_id(),
                },
                invalidate_region: true,
            };
        }

        // go: client-go locate.baseReplicaSelector.backoffOnNoCandidate L2
        if let Some(response) = last_server_busy_response {
            CandidateRoundResult::Response(response)
        } else if let Some(error) = last_routing_error {
            CandidateRoundResult::RoutingError {
                error,
                invalidate_region,
            }
        } else if let Some(error) = last_map_region_to_store_error {
            CandidateRoundResult::MapRegionToStoreError(error)
        } else {
            CandidateRoundResult::RoutingError {
                error: Error::LeaderNotFound {
                    region: region.ver_id(),
                },
                invalidate_region: !followers_only,
            }
        }
    }

    // go: client-go locate.replicaSelector.onSendSuccess L2
    async fn update_leader_after_fallback(
        pd_client: &Arc<PdC>,
        region_ver_id: &RegionVerId,
        leader: Option<metapb::Peer>,
    ) {
        // A response without a Region error proves that a normal request was
        // accepted by the fallback peer as leader. Update the cache before
        // returning key-level errors, which are interpreted by higher layers.
        if let Some(peer) = leader {
            if let Err(error) = pd_client.update_leader(region_ver_id.clone(), peer).await {
                debug!(error:? = error; "failed to update leader after follower fallback");
            }
        }
    }

    /// Back off as `backoff_type` before retrying the same region. A ServerIsBusy from the
    /// leader backs off as client-go's `BoTiKVServerBusy` (`replicaSelector.onServerIsBusy`,
    /// internal/locate/replica_selector.go:562): 2-10 s, not charged to the budget.
    async fn backoff_same_region(
        plan: Box<P>,
        mut backoff: Backoff,
        selector: ReplicaSelector,
        error: Error,
        backoff_type: BackoffType,
    ) -> ShardStep<P, <Self as Plan>::Result> {
        match backoff.backoff(backoff_type, error).await {
            Ok(()) => ShardStep::Again {
                plan,
                backoff,
                selector,
            },
            Err(err) => ShardStep::Done(Err(err)),
        }
    }

    /// Send to one region until it answers for good, retrying the same region in a loop.
    ///
    /// The retries of the same region (ServerIsBusy, a failed follower probe) used to call
    /// this function again and await it, nesting one more level of futures on the task's
    /// stack per retry: 20 ServerIsBusy in a row overflowed a test thread's 2 MiB stack
    /// (debug build), and client-go waits out a busy TiKV for minutes (P0-1b). A loop keeps
    /// the depth constant and stays on the same task, so task-bound context (statement
    /// cancellation, CPU / resource-group accounting) is kept. Retries that re-shard
    /// (`single_plan_handler`) already run in tasks of their own.
    async fn single_shard_handler(
        context: RetryContext<PdC>,
        mut plan: Box<P>,
        mut selector: ReplicaSelector,
        mut backoff: Backoff,
    ) -> Result<<Self as Plan>::Result> {
        loop {
            match Self::single_shard_attempt(context.clone(), plan, selector, backoff).await {
                ShardStep::Done(result) => return result,
                ShardStep::Again {
                    plan: mut p,
                    backoff: b,
                    selector: s,
                } => {
                    // Same-region retry inside the sender (`region_request.go:937-939`).
                    p.mark_retry_request();
                    plan = p;
                    backoff = b;
                    selector = s;
                }
            }
        }
    }

    /// One attempt of [`single_shard_handler`](Self::single_shard_handler).
    #[async_recursion]
    async fn single_shard_attempt(
        context: RetryContext<PdC>,
        mut plan: Box<P>,
        mut selector: ReplicaSelector,
        backoff: Backoff,
    ) -> ShardStep<P, <Self as Plan>::Result> {
        let region_ver_id = selector.region().ver_id();
        let store_id = selector.region().get_store_id().ok();
        debug!(
            plan = plan.label(),
            region:? = region_ver_id,
            store_id:? = store_id;
            "single_shard_handler"
        );

        let round_result = Self::execute_candidate_round(
            &context.pd_client,
            &mut plan,
            &mut selector,
            &context.permits,
            context.terminal_on_dispatch_error,
        )
        .await;
        let followers_only = selector.is_followers_only_round();

        let response = match round_result {
            CandidateRoundResult::Response(response) => *response,
            CandidateRoundResult::MapRegionToStoreError(error) if followers_only => {
                return Self::backoff_same_region(
                    plan,
                    backoff,
                    selector,
                    error,
                    BackoffType::TikvRpc,
                )
                .await;
            }
            CandidateRoundResult::MapRegionToStoreError(error) => {
                // Every candidate failed before dispatch while mapping its Store.
                // The cached peer list may have been replaced completely, so
                // reload the Region instead of retrying the same stale peers.
                return ShardStep::Done(
                    Self::retry_after_routing_error(context, plan, region_ver_id, backoff, error)
                        .await,
                );
            }
            CandidateRoundResult::OtherError(error) => return ShardStep::Done(Err(error)),
            CandidateRoundResult::RoutingError {
                error: Error::LeaderNotFound { .. },
                ..
            } if followers_only => {
                // Every probed follower answered NotLeader. Ignore all hints
                // and restore the cached leader without charging another
                // backoff: the one-shot probe cannot fire again in this
                // request, so the next leader error follows the normal path.
                return ShardStep::Again {
                    plan,
                    backoff,
                    selector,
                };
            }
            CandidateRoundResult::RoutingError { error, .. } if followers_only => {
                return Self::backoff_same_region(
                    plan,
                    backoff,
                    selector,
                    error,
                    BackoffType::TikvRpc,
                )
                .await;
            }
            CandidateRoundResult::RoutingError {
                error,
                invalidate_region: false,
                ..
            } => {
                return ShardStep::Done(
                    Self::retry_after_error(context, plan, backoff, error).await,
                );
            }
            CandidateRoundResult::RoutingError {
                error,
                invalidate_region: true,
                ..
            } => {
                return ShardStep::Done(
                    Self::retry_after_routing_error(context, plan, region_ver_id, backoff, error)
                        .await,
                );
            }
        };

        Self::handle_candidate_response(context, plan, backoff, selector, response).await
    }

    // go: client-go transaction.actionPessimisticLock.handleRegionError L2
    async fn handle_candidate_response(
        context: RetryContext<PdC>,
        plan: Box<P>,
        mut backoff: Backoff,
        mut selector: ReplicaSelector,
        response: CandidateResponse<P::Result>,
    ) -> ShardStep<P, <Self as Plan>::Result> {
        let region_ver_id = selector.region().ver_id();
        let followers_only = selector.is_followers_only_round();
        let fallback_leader = response.accepted_fallback_leader();
        Self::update_leader_after_fallback(&context.pd_client, &region_ver_id, fallback_leader)
            .await;
        let CandidateResponse {
            response,
            key_errors,
            region_error,
            region_store,
            used_fallback,
        } = response;

        if let Some(error) = key_errors {
            debug!(error:? = error; "single_shard_handler:execute: key errors");
            return ShardStep::Done(Ok(vec![Err(Error::MultipleKeyErrors(error))]));
        }
        let Some(error) = region_error else {
            return ShardStep::Done(Ok(vec![Ok(response)]));
        };

        if let Some(server_is_busy) = error.server_is_busy.as_ref() {
            if !used_fallback {
                selector.on_server_is_busy(server_is_busy.estimated_wait_ms);
            }
            // The probe was inconclusive, or the leader may accept the request after a wait.
            if followers_only || (!used_fallback && server_is_busy.estimated_wait_ms == 0) {
                // go: client-go locate.baseReplicaSelector.backoffOnRetry L3
                return Self::backoff_same_region(
                    plan,
                    backoff,
                    selector,
                    Error::RegionError(Box::new(error)),
                    BackoffType::ServerBusy,
                )
                .await;
            }
        }

        if context.terminal_on_undetermined && error.undetermined_result.is_some() {
            return ShardStep::Done(Err(Error::RegionError(Box::new(error))));
        }

        if error.read_index_not_ready.is_some()
            || error.proposal_in_merging_mode.is_some()
            || error.region_not_initialized.is_some()
            || error.max_timestamp_not_synced.is_some()
            || error.disk_full.is_some()
        {
            return match retry_on_region_error(
                context.pd_client.clone(),
                &mut backoff,
                error,
                region_store,
                false,
                || {
                    warn!(
                        plan = plan.label(),
                        region:? = region_ver_id;
                        "giving up after exhausting retries on region error"
                    );
                },
            )
            .await
            {
                Ok(()) => ShardStep::Again {
                    plan,
                    backoff,
                    selector,
                },
                Err(err) => ShardStep::Done(Err(err)),
            };
        }

        ShardStep::Done(
            Self::handle_region_response(
                context,
                plan,
                region_ver_id,
                region_store,
                backoff,
                error,
            )
            .await,
        )
    }

    async fn handle_region_response(
        context: RetryContext<PdC>,
        mut plan: Box<P>,
        region_ver_id: RegionVerId,
        region_store: RegionStore,
        mut backoff: Backoff,
        error: errorpb::Error,
    ) -> Result<<Self as Plan>::Result> {
        debug!(
            plan = plan.label(),
            error:? = error,
            region:? = region_ver_id;
            "single_shard_handler:execute: region error"
        );
        // For CAS and commit points, an unknown apply outcome must surface on
        // first sight: replaying could contradict its own effect, and a later
        // different error must not overwrite the uncertainty.
        if context.terminal_on_undetermined && error.undetermined_result.is_some() {
            return Err(Error::RegionError(Box::new(error)));
        }

        // Only region errors that `client-go`'s `RegionRequestSender.onRegionError` retries
        // internally (`region_request.go:1831, 1958, 1975`, setting `sendTimes > 0` /
        // `retryTimes > 0`) mark `is_retry_request = true`. Errors returned to the caller for
        // cache reload / re-sharding (`EpochNotMatch`, `RegionNotFound`, `KeyNotInRegion`,
        // `StoreNotMatch`, `NotLeader(None)`) preserve the existing flag without setting it
        // (`prewrite.go:286-307`).
        let in_send_req_ctx_retry = error
            .not_leader
            .as_ref()
            .is_some_and(|nl| nl.leader.is_some())
            || error.server_is_busy.is_some()
            || error.stale_command.is_some()
            || error.undetermined_result.is_some();
        if in_send_req_ctx_retry {
            plan.mark_retry_request();
        } else {
            // Errors returned to the caller for cache reload / re-sharding (`EpochNotMatch`,
            // `RegionNotFound`, `KeyNotInRegion`, `StoreNotMatch`, `NotLeader(None)`) start a
            // new `SendReqCtx` even if the reloaded region keeps the same `region_id`.
            plan.reset_trace_send();
        }

        // A resolved region error (e.g. NotLeader naming the new leader) is retried at once
        // but its step is still charged: client-go does not back off there and relies on the
        // replica selector's per-replica limits, which this crate does not port; charging
        // keeps such retries bounded.
        retry_on_region_error(
            context.pd_client.clone(),
            &mut backoff,
            error,
            region_store,
            false,
            || {
                warn!(
                    plan = plan.label(),
                    region:? = region_ver_id;
                    "giving up after exhausting retries on region error"
                );
            },
        )
        .await?;
        Self::single_plan_handler(context, plan, backoff, false).await
    }

    async fn retry_after_routing_error(
        context: RetryContext<PdC>,
        plan: Box<P>,
        region: RegionVerId,
        backoff: Backoff,
        error: Error,
    ) -> Result<<Self as Plan>::Result> {
        debug!(plan = plan.label(), error:? = error; "retry_after_routing_error");
        context.pd_client.invalidate_region_cache(region).await;
        Self::retry_after_error(context, plan, backoff, error).await
    }

    async fn retry_after_error(
        context: RetryContext<PdC>,
        mut plan: Box<P>,
        mut backoff: Backoff,
        error: Error,
    ) -> Result<<Self as Plan>::Result> {
        plan.reset_trace_send();
        let t = if matches!(error, Error::PdClientError(_)) {
            BackoffType::PdRpc
        } else if is_grpc_error(&error) {
            BackoffType::TikvRpc
        } else {
            BackoffType::RegionMiss
        };
        backoff.backoff(t, error).await?;
        Self::single_plan_handler(context, plan, backoff, false).await
    }
}

fn is_terminal_region_error(e: &errorpb::Error) -> bool {
    e.raft_entry_too_large.is_some()
        || e.flashback_in_progress.is_some()
        || e.flashback_not_prepared.is_some()
}

/// Handle a region error and sleep using `backoff` unless the error was resolved immediately
/// (e.g. a `NotLeader` carrying a valid leader hint) and `force_sleep` is `false`.
pub(crate) async fn retry_on_region_error<PdC: PdClient>(
    pd_client: Arc<PdC>,
    backoff: &mut Backoff,
    error: errorpb::Error,
    region_store: RegionStore,
    force_sleep: bool,
    on_exhausted: impl FnOnce(),
) -> Result<()> {
    if is_terminal_region_error(&error) {
        let _ = handle_region_error(pd_client, &error, region_store).await?;
        return Ok(());
    }
    let backoff_type = metrics::backoff_type_for_region_error(&error);
    if error.epoch_not_match.is_some() && !force_sleep {
        // When `current_regions` updates the cache directly, retry immediately without charging
        // or sleeping backoff.
        if handle_region_error(pd_client, &error, region_store).await? {
            return Ok(());
        }
        let Some(step) = backoff.next_step(backoff_type, None) else {
            on_exhausted();
            return Err(
                backoff.exhausted_for(Some(backoff_type), Error::RegionError(Box::new(error)))
            );
        };
        let err_for_backoff = Error::RegionError(Box::new(error));
        backoff
            .finish_step(backoff_type, step, &err_for_backoff)
            .await;
        return Ok(());
    }
    let Some(step) = backoff.next_step(backoff_type, None) else {
        on_exhausted();
        return Err(backoff.exhausted_for(Some(backoff_type), Error::RegionError(Box::new(error))));
    };
    let region_error_resolved = handle_region_error(pd_client, &error, region_store).await?;
    if !region_error_resolved || force_sleep {
        let err_for_backoff = Error::RegionError(Box::new(error));
        backoff
            .finish_step(backoff_type, step, &err_for_backoff)
            .await;
    }
    Ok(())
}

// Returns
// 1. Ok(true): error has been resolved, retry immediately
// 2. Ok(false): backoff, and then retry
// 3. Err(Error): can't be resolved, return the error to upper level
// go: client-go locate.RegionRequestSender.onRegionError L2
pub(crate) async fn handle_region_error<PdC: PdClient>(
    pd_client: Arc<PdC>,
    e: &errorpb::Error,
    region_store: RegionStore,
) -> Result<bool> {
    let ver_id = region_store.region_with_leader.ver_id();
    let store_id = region_store.region_with_leader.get_store_id();
    debug!(error:? = e, region:? = ver_id; "handling region error");
    metrics::region_error(e, store_id.as_ref().copied().unwrap_or(0));
    if let Some(not_leader) = &e.not_leader {
        if not_leader_hint_is_unreachable(pd_client.as_ref(), e) {
            // go: client-go locate.baseReplicaSelector.updateLeader L2
            // Following requests must not go to a leader that cannot answer; the cache keeps the
            // old one until a reachable leader is named. The cached leader may be the very peer
            // that answered, so asking again at once would only repeat the answer.
            Ok(false)
        } else if let Some(leader) = not_leader.leader.clone() {
            match pd_client
                .update_leader(region_store.region_with_leader.ver_id(), leader)
                .await
            {
                Ok(_) => Ok(true),
                Err(e) => {
                    pd_client.invalidate_region_cache(ver_id).await;
                    Err(e)
                }
            }
        } else {
            // The peer doesn't know who is the current leader. Generally it's because
            // the Raft group is in an election, but it's possible that the peer is
            // isolated and removed from the Raft group. So it's necessary to reload
            // the region from PD.
            pd_client.invalidate_region_cache(ver_id).await;
            Ok(false)
        }
    } else if e.store_not_match.is_some() {
        pd_client.invalidate_region_cache(ver_id).await;
        if let Ok(store_id) = store_id {
            pd_client.invalidate_store_cache(store_id).await;
        }
        Ok(false)
    } else if let Some(epoch_not_match) = &e.epoch_not_match {
        Ok(matches!(
            on_region_epoch_not_match(pd_client.clone(), region_store, epoch_not_match.clone())
                .await?,
            EpochNotMatchOutcome::Updated
        ))
    } else if let Some(bucket_version_not_match) = &e.bucket_version_not_match {
        // client-go `region_request.go:1929-1939`: bucket version is not match, we should split
        // this cop request again. Only the cached buckets change; the region error goes back
        // to the caller.
        debug!(
            latest_bucket_version = bucket_version_not_match.version,
            region:? = ver_id;
            "tikv reports `BucketVersionNotMatch` retry later"
        );
        pd_client
            .on_bucket_version_not_match(
                &ver_id,
                bucket_version_not_match.version,
                bucket_version_not_match.keys.clone(),
            )
            .await;
        Ok(false)
    } else if e.key_not_in_region.is_some() {
        // client-go `region_request.go:1910-1914`: log error, invalidate region cache only
        // (keep store cache and connection intact), and return `Ok(false)` so
        // `retry_on_region_error` / outer callers sleep with `BoRegionMiss` before relocating
        // (`snapshot.go:557-568,858-868`, `scan.go:274-287`, TiDB `coprocessor.go:1556/1703`).
        error!(region:? = ver_id, error:? = e; "tikv reports KeyNotInRegion");
        pd_client.invalidate_region_cache(ver_id).await;
        Ok(false)
    } else if e.region_not_found.is_some() {
        pd_client.invalidate_region_cache(ver_id).await;
        Ok(false)
    } else if e.stale_command.is_some() {
        // client-go `region_request.go:1969-1981`: without a replica selector, `StaleCommand`
        // backs off `BoStaleCmd` without invalidating the region cache (a Raft term bump does
        // not mean region boundaries or peers changed).
        Ok(false)
    } else if e.read_index_not_ready.is_some()
        || e.proposal_in_merging_mode.is_some()
        || e.region_not_initialized.is_some()
        || e.max_timestamp_not_synced.is_some()
        || e.disk_full.is_some()
    {
        // client-go `region_request.go:1837-1845, 2003-2051`: transient region/store state;
        // back off and retry the same peer without invalidating region or store caches.
        Ok(false)
    } else if e.data_is_not_ready.is_some() {
        // client-go `region_request.go:2056-2070`: retry immediately without backoff or
        // invalidating region/store caches.
        Ok(true)
    } else if e.recovery_in_progress.is_some()
        || e.is_witness.is_some()
        || e.mismatch_peer_id.is_some()
    {
        // client-go `region_request.go:1847-1865, 2076-2086`: invalidate the region cache only
        // (keep store cache intact) and reload from PD.
        pd_client.invalidate_region_cache(ver_id).await;
        Ok(false)
    } else if e.undetermined_result.is_some() {
        // The apply outcome is UNKNOWN (a raft timeout, errorpb.UndeterminedResult).
        // Default: retry — matching client-go's ACTION layers (ordinary prewrites and
        // secondary commits back off and re-send; re-applying an idempotent request
        // resolves the uncertainty). Routing is not suspect, so nothing is
        // invalidated. On backoff exhaustion the error escapes UNCHANGED, and commit
        // paths classify it via `is_undetermined_region_error`. Plans for which a
        // replay is unsafe never reach this arm — see `terminal_on_undetermined`.
        Ok(false)
    } else if e.server_is_busy.is_some() {
        // ServerIsBusy is a definitive rejection, so retrying is safe. The
        // cached leader remains valid; the caller applies the normal Region
        // backoff and may run the one-shot follower probe for ServerIsBusy(0).
        Ok(false)
    } else if is_terminal_region_error(e) {
        // `client-go` (`region_request.go:1870-1897`) fails immediately without invalidating
        // caches or backing off on Leader-mode `FlashbackInProgress` / `FlashbackNotPrepared`,
        // formatting `"region %d is in flashback progress, FlashbackStartTS is %d"` /
        // `"region %d is not prepared for the flashback"` (surfaced as MySQL 1105 in TiDB).
        // Downstream `tidb-rs` (`driver/error.rs`) maps `Error::RegionError` and should
        // format these two variants accordingly instead of falling through to
        // `RegionUnavailable`.
        Err(Error::RegionError(Box::new(e.clone())))
    } else {
        debug!(
            region:? = ver_id,
            error:? = e;
            "unknown region error, invalidating region and store caches"
        );
        pd_client.invalidate_region_cache(ver_id).await;
        if let Ok(store_id) = store_id {
            pd_client.invalidate_store_cache(store_id).await;
        }
        Ok(false)
    }
}

// Returns
// 1. Ok(true): error has been resolved, retry immediately
// 2. Ok(false): backoff, and then retry
// 3. Err(Error): can't be resolved, return the error to upper level
// go: client-go locate.RegionRequestSender.onRegionError L2
pub(crate) async fn on_region_epoch_not_match<PdC: PdClient>(
    pd_client: Arc<PdC>,
    region_store: RegionStore,
    error: EpochNotMatch,
) -> Result<EpochNotMatchOutcome> {
    let ver_id = region_store.region_with_leader.ver_id();
    let leader_hint_store_id = region_store
        .region_with_leader
        .leader
        .as_ref()
        .map(|peer| peer.store_id);
    Ok(pd_client
        .on_region_epoch_not_match(ver_id, leader_hint_store_id, error.current_regions)
        .await)
}

impl<P: Plan, PdC: PdClient> Clone for RetryableMultiRegion<P, PdC> {
    fn clone(&self) -> Self {
        RetryableMultiRegion {
            inner: self.inner.clone(),
            pd_client: self.pd_client.clone(),
            backoff: self.backoff.clone(),
            preserve_region_results: self.preserve_region_results,
            terminal_on_undetermined: self.terminal_on_undetermined,
            terminal_on_dispatch_error: self.terminal_on_dispatch_error,
        }
    }
}

#[async_trait]
impl<P: Plan + Shardable, PdC: PdClient> Plan for RetryableMultiRegion<P, PdC>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    type Result = Vec<Result<P::Result>>;

    async fn execute(&self) -> Result<Self::Result> {
        let context = self.retry_context();
        let mut inner = self.inner.clone();
        let mut backoff = self.backoff.clone();
        if backoff.is_unstarted_time_budget() {
            // A time budget the caller did not start (reads start theirs with
            // `RetryOptions::for_read`; a write's comes straight from the template): one per
            // execution, which the plan's lock resolution draws from too, so that budgets
            // never multiply (client-rust#12 review).
            backoff = backoff.start();
            inner.use_budget(&backoff);
        }
        Self::single_plan_handler(context, Box::new(inner), backoff, true).await
    }
}

pub struct RetryableAllStores<P: Plan, PdC: PdClient> {
    pub(super) inner: P,
    pub pd_client: Arc<PdC>,
    pub backoff: Backoff,
}

impl<P: Plan, PdC: PdClient> Clone for RetryableAllStores<P, PdC> {
    fn clone(&self) -> Self {
        RetryableAllStores {
            inner: self.inner.clone(),
            pd_client: self.pd_client.clone(),
            backoff: self.backoff.clone(),
        }
    }
}

// About `HasRegionError`:
// Store requests should be return region errors.
// But as the response of only store request by now (UnsafeDestroyRangeResponse) has the `region_error` field,
// we require `HasRegionError` to check whether there is region error returned from TiKV.
#[async_trait]
impl<P: Plan + StoreRequest, PdC: PdClient> Plan for RetryableAllStores<P, PdC>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    type Result = Vec<Result<P::Result>>;

    async fn execute(&self) -> Result<Self::Result> {
        let concurrency_permits = Arc::new(Semaphore::new(MULTI_STORES_CONCURRENCY));
        let stores = self.pd_client.clone().all_stores().await?;
        let stores_len = stores.len();
        let exec_details = crate::util::exec_details::current_exec_details();
        let ru_details = crate::resource_control::current_ru_details();
        let mut join_set = JoinSet::new();
        for (idx, store) in stores.into_iter().enumerate() {
            let mut clone = self.inner.clone();
            clone.apply_store(&store);
            let backoff = self.backoff.clone();
            let concurrency_permits = concurrency_permits.clone();
            let store_exec_details = exec_details.clone();
            let store_ru_details = ru_details.clone();
            join_set.spawn(crate::util::exec_details::scope_optional(
                store_exec_details,
                crate::resource_control::scope_optional(store_ru_details, async move {
                    (
                        idx,
                        Self::single_store_handler(clone, backoff, concurrency_permits).await,
                    )
                }),
            ));
        }

        let results =
            collect_join_set_results(join_set, stores_len, "single_store_handler").await?;
        Ok(results)
    }
}

impl<P: Plan, PdC: PdClient> RetryableAllStores<P, PdC>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    async fn single_store_handler(
        plan: P,
        mut backoff: Backoff,
        permits: Arc<Semaphore>,
    ) -> Result<P::Result> {
        loop {
            let permit = permits.acquire().await.unwrap();
            let res = plan.execute().await;
            drop(permit);

            match res {
                Ok(mut resp) => {
                    if let Some(e) = resp.key_errors() {
                        return Err(Error::MultipleKeyErrors(e));
                    } else if let Some(e) = resp.region_error() {
                        // Store request should not return region error.
                        return Err(Error::RegionError(Box::new(e)));
                    } else {
                        return Ok(resp);
                    }
                }
                Err(e) if is_grpc_error(&e) => {
                    backoff.backoff(BackoffType::TikvRpc, e).await?;
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

/// A technique for merging responses into a single result (with type `Out`).
pub trait Merge<In>: Sized + Clone + Send + Sync + 'static {
    type Out: Send;

    fn merge(&self, input: Vec<Result<In>>) -> Result<Self::Out>;
}

#[derive(Clone)]
pub struct MergeResponse<P: Plan, In, M: Merge<In>> {
    pub inner: P,
    pub merge: M,
    pub phantom: PhantomData<In>,
}

#[async_trait]
impl<In: Clone + Send + Sync + 'static, P: Plan<Result = Vec<Result<In>>>, M: Merge<In>> Plan
    for MergeResponse<P, In, M>
{
    type Result = M::Out;

    async fn execute(&self) -> Result<Self::Result> {
        self.merge.merge(self.inner.execute().await?)
    }
}

/// A merge strategy which collects data from a response into a single type.
#[derive(Clone, Copy)]
pub struct Collect;

/// A merge strategy that only takes the first element. It's used for requests
/// that should have exactly one response, e.g. a get request.
#[derive(Clone, Copy)]
pub struct CollectSingle;

#[doc(hidden)]
#[macro_export]
macro_rules! collect_single {
    ($type_: ty) => {
        impl Merge<$type_> for CollectSingle {
            type Out = $type_;

            fn merge(&self, mut input: Vec<Result<$type_>>) -> Result<Self::Out> {
                assert!(input.len() == 1);
                input.pop().unwrap()
            }
        }
    };
}

/// A merge strategy to be used with
/// [`preserve_shard`](super::plan_builder::PlanBuilder::preserve_shard).
/// It matches the shards preserved before and the values returned in the response.
#[derive(Clone, Debug)]
pub struct CollectWithShard;

/// A merge strategy which returns an error if any response is an error and
/// otherwise returns a Vec of the results.
#[derive(Clone, Copy)]
pub struct CollectError;

impl<T: Send> Merge<T> for CollectError {
    type Out = Vec<T>;

    fn merge(&self, input: Vec<Result<T>>) -> Result<Self::Out> {
        input.into_iter().collect()
    }
}

/// Process data into another kind of data.
pub trait Process<In>: Sized + Clone + Send + Sync + 'static {
    type Out: Send;

    fn process(&self, input: Result<In>) -> Result<Self::Out>;
}

macro_rules! forward_target_plan_methods {
    () => {
        fn rpc_target_observer(&self) -> Option<crate::RpcTargetObserver> {
            self.inner.rpc_target_observer()
        }

        fn rpc_trace_observer(&self) -> Option<crate::RpcTraceObserver> {
            self.inner.rpc_trace_observer()
        }

        fn source_stmt(&self) -> Option<crate::SourceStmtInfo> {
            self.inner.source_stmt()
        }

        fn prepare_trace_attempt(&mut self) {
            self.inner.prepare_trace_attempt();
        }

        fn reset_trace_send(&mut self) {
            self.inner.reset_trace_send();
        }

        fn set_target(&mut self, region: &RegionWithLeader, peer: &metapb::Peer) {
            self.inner.set_target(region, peer);
        }

        fn mark_retry_request(&mut self) {
            self.inner.mark_retry_request();
        }

        fn refresh_store_limiter(
            &mut self,
            limiter: Option<&Arc<crate::store_limit::StoreLimiter>>,
        ) {
            self.inner.refresh_store_limiter(limiter);
        }
    };
}

#[derive(Clone)]
pub struct ProcessResponse<P: Plan, Pr: Process<P::Result>> {
    pub inner: P,
    pub processor: Pr,
}

#[async_trait]
impl<P: Plan, Pr: Process<P::Result>> Plan for ProcessResponse<P, Pr> {
    type Result = Pr::Out;

    async fn execute(&self) -> Result<Self::Result> {
        self.processor.process(self.inner.execute().await)
    }

    fn label(&self) -> &'static str {
        self.inner.label()
    }

    forward_target_plan_methods!();

    fn use_budget(&mut self, budget: &Backoff) {
        self.inner.use_budget(budget)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DefaultProcessor;

/// Prewrite-specific lock-handling mode on [`ResolveLock`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrewriteLockMode {
    /// Non-prewrite request: shared-lock wrappers are refused by `reject_shared_locks`.
    None,
    /// Optimistic prewrite (`client-go` `txnkv/transaction/prewrite.go:443-499`): expand
    /// non-empty `shared_lock_infos` into member locks and immediately return `WriteConflict`
    /// if any plain lock or member has `lock_version > start_ts`.
    Optimistic,
    /// Pessimistic prewrite (`client-go` `txnkv/transaction/prewrite.go:443-467`): expand
    /// non-empty `shared_lock_infos` into member locks before resolution without the
    /// optimistic early-`WriteConflict` exit.
    Pessimistic,
}

pub struct ResolveLock<P: Plan, PdC: PdClient> {
    pub inner: P,
    pub timestamp: Timestamp,
    pub pd_client: Arc<PdC>,
    pub backoff: Backoff,
    /// Region-error retries of the lock resolution's own requests (CheckTxnStatus,
    /// CheckSecondaryLocks, ResolveLock, PessimisticRollback). client-go resolves with the
    /// request's own `Backoffer` (`ResolveLocks(bo, ..)`, txnlock/lock_resolver.go),
    /// so its budget is the request's, not a fixed one; here the caller's
    /// `RetryOptions::region_backoff` (P0-1 of tidb-rs `client-go-parity.md`).
    pub region_backoff: Backoff,
    pub keyspace: Keyspace,
    /// Prewrite lock handling (shared-lock expansion and optimistic early `WriteConflict`).
    pub prewrite_mode: PrewriteLockMode,
}

impl<P: Plan, PdC: PdClient> Clone for ResolveLock<P, PdC> {
    fn clone(&self) -> Self {
        ResolveLock {
            inner: self.inner.clone(),
            timestamp: self.timestamp.clone(),
            pd_client: self.pd_client.clone(),
            backoff: self.backoff.clone(),
            region_backoff: self.region_backoff.clone(),
            keyspace: self.keyspace,
            prewrite_mode: self.prewrite_mode,
        }
    }
}

// go: client-go error.NewErrWriteConflictWithArgs L3
fn optimistic_prewrite_write_conflict(start_ts: u64, lock: &kvrpcpb::LockInfo) -> Error {
    Error::KeyError(Box::new(kvrpcpb::KeyError {
        conflict: Some(kvrpcpb::WriteConflict {
            start_ts,
            conflict_ts: lock.lock_version,
            key: lock.key.clone(),
            primary: lock.primary_lock.clone(),
            conflict_commit_ts: 0,
            reason: kvrpcpb::write_conflict::Reason::Optimistic as i32,
        }),
        ..Default::default()
    }))
}

#[async_trait]
impl<P: Plan, PdC: PdClient> Plan for ResolveLock<P, PdC>
where
    P::Result: HasLocks,
{
    type Result = P::Result;

    fn label(&self) -> &'static str {
        self.inner.label()
    }

    forward_target_plan_methods!();

    fn use_budget(&mut self, budget: &Backoff) {
        if self.backoff.is_time_budget() {
            self.backoff = budget.clone();
        }
        if self.region_backoff.is_time_budget() {
            self.region_backoff = budget.clone();
        }
    }

    async fn execute(&self) -> Result<Self::Result> {
        let mut result = self.inner.execute().await?;
        // The copy that is changed for the retries, made only once a lock is met.
        let mut retry: Option<P> = None;
        let mut lock_backoff = LockBackoff::new(self.backoff.clone());
        loop {
            let mut locks = result.take_locks();
            if locks.is_empty() {
                return Ok(result);
            }
            if self.prewrite_mode != PrewriteLockMode::None {
                // go: client-go transaction.actionPrewrite.handleSingleBatch L2
                //
                // Both optimistic and pessimistic prewrites expand non-empty `shared_lock_infos`
                // into member locks before resolution (`txnkv/transaction/prewrite.go:443-467`).
                // Optimistic prewrite additionally returns `WriteConflict` immediately on any
                // lock with `lock_version > start_ts` (`prewrite.go:456-461, 490-499`).
                let start_ts = self.timestamp.version();
                let early_conflict = self.prewrite_mode == PrewriteLockMode::Optimistic;
                let mut expanded = Vec::with_capacity(locks.len());
                for lock in locks {
                    if !lock.shared_lock_infos.is_empty() {
                        for member in lock.shared_lock_infos {
                            if early_conflict && member.lock_version > start_ts {
                                return Err(optimistic_prewrite_write_conflict(start_ts, &member));
                            }
                            expanded.push(member);
                        }
                    } else {
                        if early_conflict && lock.lock_version > start_ts {
                            return Err(optimistic_prewrite_write_conflict(start_ts, &lock));
                        }
                        expanded.push(lock);
                    }
                }
                locks = expanded;
            }
            if self.backoff.is_none() {
                return Err(Error::ResolveLockError(locks));
            }

            let pd_client = self.pd_client.clone();
            let rpc_target_observer = self.inner.rpc_target_observer();
            let rpc_trace_observer = self.inner.rpc_trace_observer();
            let source_stmt = self.inner.source_stmt();
            let found = resolve_locks_with_expiry(
                locks,
                self.timestamp.clone(),
                pd_client.clone(),
                self.keyspace,
                self.region_backoff.clone(),
                rpc_target_observer,
                rpc_trace_observer,
                source_stmt,
            )
            .await?;
            if !found.live.is_empty() {
                // client-go `BackoffWithMaxSleepTxnLockFast(msBeforeExpired)`.
                lock_backoff
                    .wait_or_exhausted(found.ms_before_expired, pd_client, found.live)
                    .await?;
            }
            // client-go starts a new `SendReqCtx` after lock resolution.
            let inner = retry.get_or_insert_with(|| self.inner.clone());
            inner.reset_trace_send();
            result = inner.execute().await?;
        }
    }
}

#[derive(Debug, Default)]
pub struct CleanupLocksResult {
    pub region_error: Option<errorpb::Error>,
    pub key_error: Option<Vec<Error>>,
    pub resolved_locks: usize,
}

impl Clone for CleanupLocksResult {
    fn clone(&self) -> Self {
        Self {
            resolved_locks: self.resolved_locks,
            ..Default::default() // Ignore errors, which should be extracted by `extract_error()`.
        }
    }
}

impl HasRegionError for CleanupLocksResult {
    fn region_error(&mut self) -> Option<errorpb::Error> {
        self.region_error.take()
    }
}

impl HasKeyErrors for CleanupLocksResult {
    fn key_errors(&mut self) -> Option<Vec<Error>> {
        self.key_error.take()
    }
}

impl Merge<CleanupLocksResult> for Collect {
    type Out = CleanupLocksResult;

    fn merge(&self, input: Vec<Result<CleanupLocksResult>>) -> Result<Self::Out> {
        input
            .into_iter()
            .try_fold(CleanupLocksResult::default(), |acc, x| {
                Ok(CleanupLocksResult {
                    resolved_locks: acc.resolved_locks + x?.resolved_locks,
                    ..Default::default()
                })
            })
    }
}

pub struct CleanupLocks<P: Plan, PdC: PdClient> {
    pub inner: P,
    pub ctx: ResolveLocksContext,
    pub options: ResolveLocksOptions,
    pub store: Option<RegionStore>,
    pub pd_client: Arc<PdC>,
    pub keyspace: Keyspace,
    pub backoff: Backoff,
}

impl<P: Plan, PdC: PdClient> Clone for CleanupLocks<P, PdC> {
    fn clone(&self) -> Self {
        CleanupLocks {
            inner: self.inner.clone(),
            ctx: self.ctx.clone(),
            options: self.options,
            store: None,
            pd_client: self.pd_client.clone(),
            keyspace: self.keyspace,
            backoff: self.backoff.clone(),
        }
    }
}

#[async_trait]
impl<P: Plan + Shardable + NextBatch, PdC: PdClient> Plan for CleanupLocks<P, PdC>
where
    P::Result: HasLocks + HasNextBatch + HasKeyErrors + HasRegionError,
{
    type Result = CleanupLocksResult;

    forward_target_plan_methods!();

    async fn execute(&self) -> Result<Self::Result> {
        let mut result = CleanupLocksResult::default();
        let mut inner = self.inner.clone();
        let mut lock_resolver = crate::transaction::LockResolver::new(self.ctx.clone());
        let region = &self.store.as_ref().unwrap().region_with_leader;
        let mut has_more_batch = true;

        // go: client-go tikv.scanLocksInOneRegionWithStartKey L3
        while has_more_batch {
            let mut scan_lock_resp = inner.execute().await?;

            // Propagate errors to `retry_multi_region` for retry.
            if let Some(e) = scan_lock_resp.key_errors() {
                info!(error:? = e; "CleanupLocks::execute inner key errors");
                result.key_error = Some(e);
                return Ok(result);
            } else if let Some(e) = scan_lock_resp.region_error() {
                info!(error = e.message.as_str(); "CleanupLocks::execute inner region error");
                result.region_error = Some(e);
                return Ok(result);
            }

            // Iterate to next batch of inner.
            match scan_lock_resp.has_next_batch() {
                Some(range) if region.contains(range.0.as_ref()) => {
                    debug!(next_range:? = range; "CleanupLocks::execute next range");
                    inner.next_batch(range);
                }
                _ => has_more_batch = false,
            }

            let mut locks = scan_lock_resp.take_locks();
            if locks.is_empty() {
                break;
            }
            if locks.len() < self.options.batch_size as usize {
                has_more_batch = false;
            }

            // BEFORE any filter: a shared-lock wrapper's fields (including
            // `use_async_commit`) must not be read — filtering on them would silently
            // drop the real member locks. Refuse instead; see `reject_shared_locks`.
            crate::transaction::reject_shared_locks(&locks)?;
            if self.options.async_commit_only {
                locks = locks
                    .into_iter()
                    .filter(|l| l.use_async_commit)
                    .collect::<Vec<_>>();
            }
            debug!(locks = locks.len(); "CleanupLocks::execute meet locks");

            let lock_size = locks.len();
            // go: client-go tikv.batchResolveLocksInOneRegion L3
            match lock_resolver
                .cleanup_locks(
                    self.store.clone().unwrap(),
                    locks,
                    self.pd_client.clone(),
                    self.keyspace,
                )
                .await
            {
                Ok(()) => {
                    result.resolved_locks += lock_size;
                }
                // Propagate errors to `retry_multi_region` for retry. The variant now
                // says which kind arrived, so neither arm has to pop an element to find
                // out. That also fixes a real leak in the old single-variant code: it
                // popped the last error to type-test it, and on the key-error path
                // assigned the *remaining* vec to `key_error` — so a lone key error was
                // dropped and `key_errors()` went on to report `Some(vec![])`, an error
                // carrying no errors.
                Err(Error::MultipleRegionErrors(mut errors)) => {
                    if let Some(Error::RegionError(e)) = errors.pop() {
                        result.region_error = Some(*e);
                    }
                    return Ok(result);
                }
                Err(Error::MultipleKeyErrors(errors)) => {
                    result.key_error = Some(errors);
                    return Ok(result);
                }
                Err(e) => {
                    return Err(e);
                }
            }

            // TODO: improve backoff
            // if self.backoff.is_none() {
            //     return Err(Error::ResolveLockError);
            // }
        }

        Ok(result)
    }
}

/// When executed, the plan extracts errors from its inner plan, and returns an
/// `Err` wrapping the error.
///
/// We usually need to apply this plan if (and only if) the output of the inner
/// plan is of a response type.
///
/// The errors come from two places: `Err` from inner plans, and `Ok(response)`
/// where `response` contains unresolved errors (`error` and `region_error`).
pub struct ExtractError<P: Plan> {
    pub inner: P,
}

impl<P: Plan> Clone for ExtractError<P> {
    fn clone(&self) -> Self {
        ExtractError {
            inner: self.inner.clone(),
        }
    }
}

#[async_trait]
impl<P: Plan> Plan for ExtractError<P>
where
    P::Result: HasKeyErrors + HasRegionErrors,
{
    type Result = P::Result;

    fn label(&self) -> &'static str {
        self.inner.label()
    }

    forward_target_plan_methods!();

    fn use_budget(&mut self, budget: &Backoff) {
        self.inner.use_budget(budget)
    }

    async fn execute(&self) -> Result<Self::Result> {
        let mut result = self.inner.execute().await?;
        // Each branch names what it found. Previously both produced one
        // `ExtractedErrors`, so a caller had to pop an element and inspect its type to
        // learn which kind it was holding — and whether a caller saw that variant at
        // all depended on whether a collapsing merge sat between the retry layer and
        // this plan (see `MultipleKeyErrors`' docs).
        if let Some(errors) = result.key_errors() {
            // `HasKeyErrors for Result<T, Error>` yields *any* per-shard `Err`, not only
            // errors the response carried — that is how a plan keeping its
            // `Vec<Result<_>>` (see `retry_multi_region_preserve_results`) carries a hard
            // failure through. Wrap only what the response itself reported; a transport
            // or exhausted-retry error keeps its own class instead of being relabelled.
            //
            // "Reported by the response" is exactly the two error types the `HasKeyErrors`
            // response impls construct: `KeyError` from a `kvrpcpb::KeyError` field
            // (`has_key_error!`, `extract_errors`) and `KvError` from a raw endpoint's
            // string `error` field (`has_str_error!`). Both must be treated alike, or
            // plan shape would still decide the variant for raw operations — the very
            // thing this split removes.
            if errors.iter().all(is_response_error) {
                Err(Error::MultipleKeyErrors(errors))
            } else {
                Err(errors
                    .into_iter()
                    .find(|e| !is_response_error(e))
                    .expect("a non-response error exists: the all() test above failed"))
            }
        } else if let Some(errors) = result.region_errors() {
            Err(Error::MultipleRegionErrors(
                errors
                    .into_iter()
                    .map(|e| Error::RegionError(Box::new(e)))
                    .collect(),
            ))
        } else {
            Ok(result)
        }
    }
}

/// When executed, the plan clones the shard and execute its inner plan, then
/// returns `(shard, response)`.
///
/// It's useful when the information of shard are lost in the response but needed
/// for processing.
pub struct PreserveShard<P: Plan + Shardable> {
    pub inner: P,
    pub shard: Option<P::Shard>,
}

impl<P: Plan + Shardable> Clone for PreserveShard<P> {
    fn clone(&self) -> Self {
        PreserveShard {
            inner: self.inner.clone(),
            shard: None,
        }
    }
}

#[async_trait]
impl<P> Plan for PreserveShard<P>
where
    P: Plan + Shardable,
{
    type Result = ResponseWithShard<P::Result, P::Shard>;

    fn label(&self) -> &'static str {
        self.inner.label()
    }

    forward_target_plan_methods!();

    fn use_budget(&mut self, budget: &Backoff) {
        self.inner.use_budget(budget)
    }

    async fn execute(&self) -> Result<Self::Result> {
        let res = self.inner.execute().await?;
        let shard = self
            .shard
            .as_ref()
            .expect("Unreachable: Shardable::apply_shard() is not called before executing PreserveShard")
            .clone();
        Ok(ResponseWithShard(res, shard))
    }
}

// contains a response and the corresponding shards
#[derive(Debug, Clone)]
pub struct ResponseWithShard<Resp, Shard>(pub Resp, pub Shard);

impl<Resp: HasKeyErrors, Shard> HasKeyErrors for ResponseWithShard<Resp, Shard> {
    fn key_errors(&mut self) -> Option<Vec<Error>> {
        self.0.key_errors()
    }
}

impl<Resp: HasLocks, Shard> HasLocks for ResponseWithShard<Resp, Shard> {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.0.take_locks()
    }
}

impl<Resp: HasRegionError, Shard> HasRegionError for ResponseWithShard<Resp, Shard> {
    fn region_error(&mut self) -> Option<errorpb::Error> {
        self.0.region_error()
    }
}

#[cfg(test)]
mod test {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use futures::stream::BoxStream;
    use futures::stream::{self};
    use tokio::time::sleep;

    use super::*;
    use crate::mock::MockPdClient;
    use crate::proto::kvrpcpb::BatchGetResponse;

    #[test]
    fn grpc_statuses_are_classified_without_cache_churn_for_deadlines() {
        #[derive(Debug)]
        struct StatusWithSource(tonic::Status);

        impl std::fmt::Display for StatusWithSource {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(formatter)
            }
        }

        impl std::error::Error for StatusWithSource {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        let unavailable = Error::GrpcAPI(tonic::Status::unavailable("down"));
        assert!(matches!(
            grpc_error_action(&unavailable),
            GrpcErrorAction::TryNextPeerAndInvalidate
        ));

        let deadline = Error::GrpcAPI(tonic::Status::deadline_exceeded("slow"));
        assert!(matches!(
            grpc_error_action(&deadline),
            GrpcErrorAction::TryNextPeer
        ));

        let invalid = Error::GrpcAPI(tonic::Status::invalid_argument("bad request"));
        assert!(matches!(
            grpc_error_action(&invalid),
            GrpcErrorAction::Return
        ));

        let explicit_unknown = Error::GrpcAPI(tonic::Status::unknown("stream closed"));
        assert!(matches!(
            grpc_error_action(&explicit_unknown),
            GrpcErrorAction::TryNextPeerAndInvalidate
        ));

        let source_less_internal =
            Error::GrpcAPI(tonic::Status::internal("Missing response message."));
        assert!(matches!(
            grpc_error_action(&source_less_internal),
            GrpcErrorAction::TryNextPeerAndInvalidate
        ));

        let explicit_resource_limit = Error::GrpcAPI(tonic::Status::resource_exhausted("limit"));
        assert!(matches!(
            grpc_error_action(&explicit_resource_limit),
            GrpcErrorAction::Return
        ));

        let transport_status = tonic::Status::from_error(Box::new(StatusWithSource(
            tonic::Status::resource_exhausted("http2 overload"),
        )));
        assert_eq!(transport_status.code(), Code::ResourceExhausted);
        let transport_error = Error::GrpcAPI(transport_status);
        assert!(matches!(
            grpc_error_action(&transport_error),
            GrpcErrorAction::TryNextPeerAndInvalidate
        ));
    }

    #[test]
    fn server_busy_probe_counts_only_zero_wait_of_the_leader() {
        let mut selector = ReplicaSelector::new(MockPdClient::region1());
        for (estimated_wait_ms, probe) in [(0, false), (10, false), (0, true), (0, false)] {
            assert!(!selector.next(|_| Liveness::Reachable).unwrap().is_fallback);
            selector.on_server_is_busy(estimated_wait_ms);
            assert_eq!(selector.begin_round(), probe, "the probe comes once");
            if probe {
                assert!(!selector.begin_round());
            }
        }
    }

    #[derive(Clone)]
    struct ErrPlan;

    #[async_trait]
    impl Plan for ErrPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Err(Error::Unimplemented)
        }
    }

    impl Shardable for ErrPlan {
        type Shard = ();

        fn shards(
            &self,
            _: &Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'static, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(1..=3).map(|_| Err(Error::Unimplemented))).boxed()
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_err() {
        let plan = RetryableMultiRegion {
            inner: ResolveLock {
                inner: ErrPlan,
                timestamp: Timestamp::default(),
                backoff: Backoff::no_backoff(),
                region_backoff: Backoff::no_backoff(),
                pd_client: Arc::new(MockPdClient::default()),
                keyspace: Keyspace::Disable,
                prewrite_mode: PrewriteLockMode::None,
            },
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_backoff(),
            preserve_region_results: false,
            terminal_on_undetermined: false,
            terminal_on_dispatch_error: false,
        };
        assert!(plan.execute().await.is_err())
    }

    #[tokio::test]
    async fn test_join_set_results_keep_spawn_order() {
        let mut join_set = JoinSet::new();
        for (idx, delay_ms) in [(0, 30), (1, 10), (2, 20)] {
            join_set.spawn(async move {
                sleep(Duration::from_millis(delay_ms)).await;
                (idx, idx)
            });
        }

        let results = collect_join_set_results(join_set, 3, "test_handler")
            .await
            .unwrap();

        assert_eq!(results, vec![0, 1, 2]);
    }

    /// Always answers with an undetermined apply outcome, and counts how many times
    /// it is dispatched. The retry loop re-shards a CLONE per attempt, so the count
    /// lives behind an `Arc` the clones share.
    #[derive(Clone, Default)]
    struct UndeterminedPlan {
        dispatches: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Plan for UndeterminedPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            self.dispatches.fetch_add(1, Ordering::SeqCst);
            // The server says the apply outcome is UNKNOWN.
            Ok(BatchGetResponse {
                region_error: Some(Box::new(errorpb::Error {
                    undetermined_result: Some(errorpb::UndeterminedResult::default()),
                    ..Default::default()
                })),
                ..Default::default()
            })
        }
    }

    impl Shardable for UndeterminedPlan {
        type Shard = ();

        fn shards(
            &self,
            _: &Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'static, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![Ok(((), MockPdClient::region1()))])).boxed()
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn an_undetermined_result_is_terminal_on_first_sight_for_optedin_plans() {
        // CAS and commit points: a replay could contradict its own effect, and a
        // later different error must not overwrite the uncertainty. The error alone
        // cannot prove terminality — retrying to exhaustion resurfaces the SAME
        // error — so the proof is the dispatch count: a generous backoff that WOULD
        // allow 10 retries, and exactly one dispatch anyway.
        let inner = UndeterminedPlan::default();
        let dispatches = inner.dispatches.clone();
        let plan = RetryableMultiRegion {
            inner,
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_jitter_backoff(1, 2, 10),
            preserve_region_results: false,
            terminal_on_undetermined: true,
            terminal_on_dispatch_error: false,
        };
        let err = plan.execute().await.unwrap_err();
        assert!(
            is_undetermined_region_error(&err),
            "want the undetermined region error surfaced unchanged, got {err:?}"
        );
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            1,
            "terminal means the first sight is the last: no replay may follow"
        );
    }

    #[tokio::test]
    async fn an_undetermined_result_stays_recognizable_when_retries_exhaust() {
        // Everything else retries (client-go's action-layer behavior for ordinary
        // prewrites and secondary commits); when the backoff exhausts, the error
        // must escape UNCHANGED so commit paths can still classify it as undetermined.
        // The dispatch count proves the retries actually happened — the complement
        // of the terminal test above.
        const RETRIES: u32 = 3;
        let inner = UndeterminedPlan::default();
        let dispatches = inner.dispatches.clone();
        let plan = RetryableMultiRegion {
            inner,
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_jitter_backoff(1, 2, RETRIES),
            preserve_region_results: false,
            terminal_on_undetermined: false,
            terminal_on_dispatch_error: false,
        };
        let err = plan.execute().await.unwrap_err();
        assert!(
            is_undetermined_region_error(&err),
            "want the undetermined region error preserved, got {err:?}"
        );
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            RETRIES as usize + 1,
            "the default path retries: one initial dispatch plus one per backoff attempt"
        );
    }

    /// Always fails DISPATCH with a gRPC status error (the shape of a lost response:
    /// the request may have reached the server), counting dispatches like
    /// [`UndeterminedPlan`].
    #[derive(Clone, Default)]
    struct GrpcErrPlan {
        dispatches: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Plan for GrpcErrPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            self.dispatches.fetch_add(1, Ordering::SeqCst);
            Err(Error::GrpcAPI(tonic::Status::unavailable("response lost")))
        }
    }

    impl Shardable for GrpcErrPlan {
        type Shard = ();

        fn shards(
            &self,
            _: &Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'static, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![Ok(((), MockPdClient::region1()))])).boxed()
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_dispatch_error_is_terminal_on_first_sight_for_nonidempotent_plans() {
        // Raw CAS: a dispatch that may have reached the server is as ambiguous as
        // UndeterminedResult — a replay would compare against its own effect. Same
        // proof shape as the terminal-on-undetermined test: a backoff that WOULD
        // allow 10 retries, and exactly one dispatch anyway.
        let inner = GrpcErrPlan::default();
        let dispatches = inner.dispatches.clone();
        let plan = RetryableMultiRegion {
            inner,
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_jitter_backoff(1, 2, 10),
            preserve_region_results: false,
            terminal_on_undetermined: true,
            terminal_on_dispatch_error: true,
        };
        let err = plan.execute().await.unwrap_err();
        assert!(
            is_grpc_error(&err),
            "want the gRPC error surfaced unchanged, got {err:?}"
        );
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            1,
            "a non-idempotent request must never be replayed once it may have been sent"
        );
    }

    #[tokio::test]
    async fn a_dispatch_error_still_retries_for_commit_points() {
        // Commit points set only `terminal_on_undetermined`: replaying a commit is
        // idempotent — it can only resolve the uncertainty — and client-go's
        // transport likewise retries RPC errors there (region_request.go,
        // onSendFail). On exhaustion the error escapes unchanged for the commit
        // path to classify as undetermined.
        const RETRIES: u32 = 3;
        let inner = GrpcErrPlan::default();
        let dispatches = inner.dispatches.clone();
        let plan = RetryableMultiRegion {
            inner,
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_jitter_backoff(1, 2, RETRIES),
            preserve_region_results: false,
            terminal_on_undetermined: true,
            terminal_on_dispatch_error: false,
        };
        let err = plan.execute().await.unwrap_err();
        assert!(
            is_grpc_error(&err),
            "want the gRPC error preserved for the caller to classify, got {err:?}"
        );
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            RETRIES as usize + 1,
            "commit dispatches retry gRPC errors: one initial plus one per backoff attempt"
        );
    }

    #[test]
    fn undetermined_region_errors_are_recognized() {
        // errorpb.UndeterminedResult: the apply outcome is UNKNOWN. The commit path
        // must map this to UndeterminedError — a plain failure would invite the caller
        // to retry effects that may already be durable.
        let undetermined = Error::RegionError(Box::new(errorpb::Error {
            undetermined_result: Some(errorpb::UndeterminedResult::default()),
            ..Default::default()
        }));
        assert!(is_undetermined_region_error(&undetermined));

        let busy = Error::RegionError(Box::new(errorpb::Error {
            server_is_busy: Some(errorpb::ServerIsBusy::default()),
            ..Default::default()
        }));
        assert!(!is_undetermined_region_error(&busy));
        assert!(!is_undetermined_region_error(&Error::StringError(
            "x".to_owned()
        )));
    }

    /// A two-shard plan: the LOWER-index shard fails determinately, the HIGHER-index
    /// shard reports `UndeterminedResult`. Reproduces the masking hazard the shard
    /// aggregation guards against.
    #[derive(Clone)]
    struct MaskingPlan {
        idx: usize,
    }

    #[async_trait]
    impl Plan for MaskingPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            if self.idx == 0 {
                // Determinate, lower index — the error that MUST NOT win.
                Err(Error::Unimplemented)
            } else {
                // Undetermined, higher index.
                Ok(BatchGetResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        undetermined_result: Some(errorpb::UndeterminedResult::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                })
            }
        }
    }

    impl Shardable for MaskingPlan {
        type Shard = usize;

        fn shards(
            &self,
            _: &Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'static, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![
                Ok((0usize, MockPdClient::region1())),
                Ok((1usize, MockPdClient::region2())),
            ]))
            .boxed()
        }

        fn apply_shard(&mut self, shard: Self::Shard) {
            self.idx = shard;
        }

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn an_undetermined_shard_is_not_masked_by_another_shards_error() {
        // THE MASKING HAZARD. Shard 0 fails determinately (lower index); shard 1 is
        // undetermined. First-error-by-index would report shard 0's determinate
        // failure and hide the fact that shard 1 may have applied — claiming clean
        // failure for a write that may be durable.
        // The aggregation must surface the undetermined error instead.
        let plan = RetryableMultiRegion {
            inner: MaskingPlan { idx: 0 },
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_backoff(),
            preserve_region_results: false,
            terminal_on_undetermined: true,
            terminal_on_dispatch_error: false,
        };
        let err = plan.execute().await.unwrap_err();
        assert!(
            is_undetermined_region_error(&err),
            "the undetermined shard must win over the determinate one, got {err:?}"
        );
    }

    /// A single-shard plan whose response carries a key error or a region error.
    #[derive(Clone)]
    struct FailingPlan {
        key_error: bool,
    }

    #[async_trait]
    impl Plan for FailingPlan {
        type Result = kvrpcpb::GetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            let mut resp = kvrpcpb::GetResponse::default();
            if self.key_error {
                resp.error = Some(Box::new(kvrpcpb::KeyError {
                    abort: "boom".to_owned(),
                    ..Default::default()
                }));
            } else {
                resp.region_error = Some(Box::new(errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy::default()),
                    ..Default::default()
                }));
            }
            Ok(resp)
        }
    }

    impl Shardable for FailingPlan {
        type Shard = ();

        fn shards(
            &self,
            _: &Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'static, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![Ok(((), MockPdClient::region1()))])).boxed()
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    fn retryable(key_error: bool) -> RetryableMultiRegion<FailingPlan, MockPdClient> {
        RetryableMultiRegion {
            inner: FailingPlan { key_error },
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_backoff(),
            preserve_region_results: false,
            terminal_on_undetermined: false,
            terminal_on_dispatch_error: false,
        }
    }

    /// THE INVARIANT THIS REFACTOR BUYS. A response key error must surface as
    /// `MultipleKeyErrors` whether or not a collapsing merge sits between the retry
    /// layer and `ExtractError`.
    ///
    /// Before the split these two shapes produced *different* variants — without a
    /// merge, `ExtractError` normalized the per-shard `Vec<Result<_>>` into
    /// `ExtractedErrors`; with `CollectSingle`, the merge popped the `Result` out first
    /// so `MultipleKeyErrors` escaped untouched. Callers matched one and silently missed
    /// the other, and adding a merge to any plan flipped it with no compile error.
    #[tokio::test]
    async fn key_errors_surface_under_one_variant_whatever_the_plan_shape() {
        // Shape A: no collapsing merge — ExtractError sees Vec<Result<_>>.
        let unmerged = ExtractError {
            inner: retryable(true),
        };
        assert!(
            matches!(unmerged.execute().await, Err(Error::MultipleKeyErrors(_))),
            "unmerged plan must report key errors as MultipleKeyErrors"
        );

        // Shape B: CollectSingle pops the single Result out before ExtractError.
        let merged = ExtractError {
            inner: MergeResponse {
                inner: retryable(true),
                merge: CollectSingle,
                phantom: PhantomData,
            },
        };
        assert!(
            matches!(merged.execute().await, Err(Error::MultipleKeyErrors(_))),
            "merged plan must report key errors as MultipleKeyErrors too"
        );
    }

    /// A bare plan whose response carries a region error, with no retry layer above it.
    #[derive(Clone)]
    struct RegionErrPlan;

    #[async_trait]
    impl Plan for RegionErrPlan {
        type Result = kvrpcpb::GetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Ok(kvrpcpb::GetResponse {
                region_error: Some(Box::new(errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy::default()),
                    ..Default::default()
                })),
                ..Default::default()
            })
        }
    }

    /// Raw endpoints report failures as a string `error` field, which `has_str_error!`
    /// turns into `Error::KvError` rather than `Error::KeyError`. That must be treated
    /// as response-originated too — otherwise `batch_put_with_ttl` (no merge) would
    /// return a bare `KvError` while `put_with_ttl` (CollectSingle) returned
    /// `MultipleKeyErrors`, and plan shape would still decide the public variant.
    #[tokio::test]
    async fn raw_string_errors_are_response_errors_under_either_plan_shape() {
        #[derive(Clone)]
        struct RawErrPlan;

        #[async_trait]
        impl Plan for RawErrPlan {
            type Result = kvrpcpb::RawPutResponse;

            async fn execute(&self) -> Result<Self::Result> {
                Ok(kvrpcpb::RawPutResponse {
                    error: "boom".to_owned(),
                    ..Default::default()
                })
            }
        }

        // Unmerged: ExtractError classifies the response's string error.
        let unmerged = ExtractError { inner: RawErrPlan };
        match unmerged.execute().await {
            Err(Error::MultipleKeyErrors(errors)) => {
                assert!(matches!(errors.as_slice(), [Error::KvError { .. }]));
            }
            other => panic!("want MultipleKeyErrors([KvError]), got {other:?}"),
        }

        // And a shard error carried through as a Vec<Result<_>> classifies the same way.
        #[derive(Clone)]
        struct PreservedRawErr;

        #[async_trait]
        impl Plan for PreservedRawErr {
            type Result = Vec<Result<kvrpcpb::RawPutResponse>>;

            async fn execute(&self) -> Result<Self::Result> {
                Ok(vec![Ok(kvrpcpb::RawPutResponse {
                    error: "boom".to_owned(),
                    ..Default::default()
                })])
            }
        }

        let preserved = ExtractError {
            inner: PreservedRawErr,
        };
        assert!(
            matches!(preserved.execute().await, Err(Error::MultipleKeyErrors(_))),
            "the same response error must not change variant with plan shape"
        );
    }

    /// A hard per-shard failure must keep its own class. `HasKeyErrors for
    /// Result<T, Error>` reports *any* `Err` as a key error, so without a guard in
    /// `ExtractError` a gRPC or exhausted-retry failure carried through a
    /// preserve-results plan would be relabelled `MultipleKeyErrors` — the exact
    /// mislabelling this refactor exists to remove.
    #[tokio::test]
    async fn a_non_key_error_is_not_relabelled_as_a_key_error() {
        #[derive(Clone)]
        struct PreservedShardErr;

        #[async_trait]
        impl Plan for PreservedShardErr {
            type Result = Vec<Result<kvrpcpb::GetResponse>>;

            async fn execute(&self) -> Result<Self::Result> {
                Ok(vec![Err(Error::Unimplemented)])
            }
        }

        let plan = ExtractError {
            inner: PreservedShardErr,
        };
        match plan.execute().await {
            Err(Error::Unimplemented) => {}
            other => panic!("want the hard error propagated unchanged, got {other:?}"),
        }
    }

    /// The region-error counterpart: a distinct variant, so a caller no longer has to
    /// pop an element and type-test it to learn which kind it is holding.
    ///
    /// Note the shape. `RetryableMultiRegion` consumes region errors itself — it retries
    /// them and, once the backoff is spent, returns a bare `Error::RegionError`. So
    /// `ExtractError` only ever sees a region error for a plan with no retry layer above
    /// it, as `LockResolver::batch_resolve_locks` builds it.
    #[tokio::test]
    async fn region_errors_surface_as_multiple_region_errors() {
        let plan = ExtractError {
            inner: RegionErrPlan,
        };
        match plan.execute().await {
            Err(Error::MultipleRegionErrors(errors)) => {
                assert!(matches!(errors.as_slice(), [Error::RegionError(_)]));
            }
            other => panic!("want MultipleRegionErrors, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_retry_multi_region_logs_backoff_retry_later_and_max_sleep() {
        use std::any::Any;

        use crate::mock::MockKvClient;
        use crate::request::PlanBuilder;
        use crate::transaction::lowering::new_get_request;

        let start = crate::util::log::test_logger::checkpoint();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        message: "not leader test-812".to_owned(),
                        not_leader: Some(errorpb::NotLeader::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let req = new_get_request(b"k".to_vec().into(), Timestamp::from_version(7777));
        let bo = Backoff::time_budget(10).start().with_txn_start_ts(7777);
        let plan = PlanBuilder::new(pd_client, Keyspace::Disable, req)
            .retry_multi_region(bo)
            .merge(CollectSingle)
            .plan();
        assert!(plan.execute().await.is_err());

        let records = crate::util::log::test_logger::since(start);
        assert!(
            records.iter().any(|r| {
                r.level == log::Level::Debug
                    && r.message == "backoff"
                    && r.kv("base") == Some("2")
                    && r.kv("sleep") == Some("2")
                    && r.kv("attempts") == Some("0")
            }),
            "expected 'backoff' log in plan retry path"
        );
        assert!(
            records.iter().any(|r| {
                r.level == log::Level::Debug
                    && r.message == "retry later"
                    && r.kv("type") == Some("regionScheduling")
                    && r.kv("txnStartTS") == Some("7777")
                    && r.kv("error")
                        .is_some_and(|e| e.contains("not leader test-812"))
            }),
            "expected 'retry later' log with txnStartTS in plan retry path"
        );
        let warn_rec = records
            .iter()
            .find(|r| {
                r.level == log::Level::Warn
                    && r.message.starts_with(
                        "regionScheduling backoffer.maxSleep 10ms is exceeded, errors:",
                    )
                    && r.message.contains("not leader test-812")
            })
            .expect("expected backoffer.maxSleep WARN from plan retry path");
        assert!(warn_rec.kvs.is_empty(), "got kvs: {:?}", warn_rec.kvs);
    }

    #[tokio::test]
    async fn retry_on_region_error_does_not_record_resolved_not_leader() {
        let pd = Arc::new(MockPdClient::default().with_update_leader_hook(|_, _| Ok(())));
        let region_store = pd
            .clone()
            .map_region_to_store(MockPdClient::region1())
            .await
            .unwrap();
        let mut bo = Backoff::time_budget(2).start();
        let start = crate::util::log::test_logger::checkpoint();

        // Resolved NotLeader with leader hint does not sleep and must not record an error.
        let resolved_err = errorpb::Error {
            message: "resolved-hint-never-logged".to_owned(),
            not_leader: Some(errorpb::NotLeader {
                leader: Some(metapb::Peer {
                    id: 99,
                    store_id: 42,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        retry_on_region_error(
            pd.clone(),
            &mut bo,
            resolved_err,
            region_store.clone(),
            false,
            || {},
        )
        .await
        .unwrap();

        // Exhaust on a separate unresolved error: the earlier resolved hint must not appear.
        let exhausted = retry_on_region_error(
            pd,
            &mut bo,
            errorpb::Error {
                message: "unresolved-final-err".to_owned(),
                stale_command: Some(Default::default()),
                ..Default::default()
            },
            region_store,
            false,
            || {},
        )
        .await;
        assert!(matches!(exhausted, Err(Error::BackoffExhausted { .. })));

        let records = crate::util::log::test_logger::since(start);
        let warn_rec = records
            .iter()
            .find(|r| {
                r.level == log::Level::Warn
                    && r.message.contains("backoffer.maxSleep 2ms is exceeded")
            })
            .expect("expected maxSleep WARN");
        assert!(
            !warn_rec.message.contains("resolved-hint-never-logged"),
            "resolved region error should not be in error history: {:?}",
            warn_rec.message
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum Rr1RegionErrKind {
        ReadIndexNotReady,
        ProposalInMergingMode,
        RegionNotInitialized,
        KeyNotInRegion,
        FlashbackInProgress,
        FlashbackNotPrepared,
    }

    impl Rr1RegionErrKind {
        fn to_errorpb(self, msg: &str) -> errorpb::Error {
            let mut err = errorpb::Error {
                message: msg.to_owned(),
                ..Default::default()
            };
            match self {
                Self::ReadIndexNotReady => {
                    err.read_index_not_ready = Some(Default::default());
                }
                Self::ProposalInMergingMode => {
                    err.proposal_in_merging_mode = Some(Default::default());
                }
                Self::RegionNotInitialized => {
                    err.region_not_initialized = Some(Default::default());
                }
                Self::KeyNotInRegion => {
                    err.key_not_in_region = Some(Default::default());
                }
                Self::FlashbackInProgress => {
                    err.flashback_in_progress = Some(errorpb::FlashbackInProgress {
                        region_id: 1,
                        flashback_start_ts: 42,
                    });
                }
                Self::FlashbackNotPrepared => {
                    err.flashback_not_prepared =
                        Some(errorpb::FlashbackNotPrepared { region_id: 1 });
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
                Self::KeyNotInRegion => BackoffType::RegionMiss,
                Self::FlashbackInProgress | Self::FlashbackNotPrepared => BackoffType::RegionMiss,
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

    #[derive(Clone, Copy, Debug)]
    enum MultiRegionReadKind {
        Get,
        BatchGet,
    }

    struct PlanCacheRetryPd {
        regions: std::sync::Mutex<Vec<RegionWithLeader>>,
        get_region_calls: AtomicUsize,
        get_store_calls: AtomicUsize,
    }

    impl PlanCacheRetryPd {
        fn new(regions: Vec<RegionWithLeader>) -> Self {
            Self {
                regions: std::sync::Mutex::new(regions),
                get_region_calls: AtomicUsize::new(0),
                get_store_calls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl crate::pd::RetryClientTrait for PlanCacheRetryPd {
        async fn get_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
            self.get_region_calls.fetch_add(1, Ordering::SeqCst);
            let k: crate::Key = key.clone().into();
            self.regions
                .lock()
                .unwrap()
                .iter()
                .find(|r| r.contains(&k))
                .cloned()
                .ok_or(Error::RegionForKeyNotFound { key })
        }

        async fn get_prev_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
            Err(Error::RegionForKeyNotFound { key })
        }

        async fn get_region_by_id(
            self: Arc<Self>,
            region_id: crate::region::RegionId,
        ) -> Result<RegionWithLeader> {
            self.regions
                .lock()
                .unwrap()
                .iter()
                .find(|r| r.id() == region_id)
                .cloned()
                .ok_or(Error::RegionNotFoundInResponse { region_id })
        }

        async fn get_store(self: Arc<Self>, id: StoreId) -> Result<Option<metapb::Store>> {
            self.get_store_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(metapb::Store {
                id,
                address: format!("store-{id}"),
                ..Default::default()
            }))
        }

        async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
            Ok(Vec::new())
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<u64> {
            Ok(safepoint)
        }

        async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
            Ok(0)
        }

        async fn load_keyspace(
            &self,
            _keyspace: &str,
        ) -> Result<crate::proto::keyspacepb::KeyspaceMeta> {
            unreachable!()
        }
    }

    struct PlanCachePdClient<KvC = crate::mock::MockKvClient> {
        retry: Arc<PlanCacheRetryPd>,
        cache: crate::region_cache::RegionCache<PlanCacheRetryPd>,
        kv: KvC,
        rc: Option<Arc<crate::ResourceGroupController>>,
    }

    impl PlanCachePdClient<crate::mock::MockKvClient> {
        fn new(regions: Vec<RegionWithLeader>, kv: crate::mock::MockKvClient) -> Arc<Self> {
            Self::with_kv(regions, kv)
        }
    }

    impl<KvC> PlanCachePdClient<KvC> {
        fn with_kv(regions: Vec<RegionWithLeader>, kv: KvC) -> Arc<Self> {
            Self::with_kv_and_rc(regions, kv, None)
        }

        fn with_kv_and_rc(
            regions: Vec<RegionWithLeader>,
            kv: KvC,
            rc: Option<Arc<crate::ResourceGroupController>>,
        ) -> Arc<Self> {
            let retry = Arc::new(PlanCacheRetryPd::new(regions));
            let cache = crate::region_cache::RegionCache::new(retry.clone());
            Arc::new(Self {
                retry,
                cache,
                kv,
                rc,
            })
        }
    }

    #[async_trait]
    impl<KvC> PdClient for PlanCachePdClient<KvC>
    where
        KvC: crate::store::KvClient + Clone + Send + Sync + 'static,
    {
        type KvClient = KvC;

        async fn map_region_to_store(
            self: Arc<Self>,
            region: RegionWithLeader,
        ) -> Result<RegionStore> {
            let store_id = region.get_store_id()?;
            let store = self.cache.get_store_by_id(store_id).await?;
            Ok(RegionStore::new(region, Arc::new(self.kv.clone())).with_store(store))
        }

        async fn region_for_key(&self, key: &crate::Key) -> Result<RegionWithLeader> {
            self.cache.get_region_by_key(key).await
        }

        async fn region_for_end_key(&self, end_key: &crate::Key) -> Result<RegionWithLeader> {
            self.cache.get_region_by_end_key(end_key).await
        }

        async fn region_for_id(&self, id: crate::region::RegionId) -> Result<RegionWithLeader> {
            self.cache.get_region_by_id(id).await
        }

        async fn cached_region_for_ver_id(
            &self,
            ver_id: &RegionVerId,
        ) -> Result<Option<RegionWithLeader>> {
            Ok(self.cache.get_cached_region_by_ver_id(ver_id).await)
        }

        async fn all_stores(&self) -> Result<Vec<Store>> {
            Ok(vec![Store::new(Arc::new(self.kv.clone()))])
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<u64> {
            Ok(safepoint)
        }

        async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
            Ok(0)
        }

        async fn load_keyspace(
            &self,
            _keyspace: &str,
        ) -> Result<crate::proto::keyspacepb::KeyspaceMeta> {
            unreachable!()
        }

        fn resource_control(&self) -> Option<Arc<crate::ResourceGroupController>> {
            self.rc.clone()
        }

        async fn update_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) -> Result<()> {
            self.cache.update_leader(ver_id, leader).await
        }

        async fn invalidate_region_cache(&self, ver_id: RegionVerId) {
            self.cache.invalidate_region_cache(ver_id).await;
        }

        async fn invalidate_store_cache(&self, store_id: StoreId) {
            self.cache.invalidate_store_cache(store_id).await;
        }

        async fn store_labels(&self, store_id: StoreId) -> Result<Vec<metapb::StoreLabel>> {
            self.cache.get_store_labels(store_id).await
        }

        async fn on_region_epoch_not_match(
            &self,
            ver_id: RegionVerId,
            leader_hint_store_id: Option<StoreId>,
            current_regions: Vec<metapb::Region>,
        ) -> EpochNotMatchOutcome {
            self.cache
                .on_region_epoch_not_match(ver_id, leader_hint_store_id, current_regions)
                .await
        }
    }

    fn rr1_region(
        id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        version: u64,
        store_id: u64,
    ) -> RegionWithLeader {
        let peer = metapb::Peer {
            id: id * 10,
            store_id,
            ..Default::default()
        };
        RegionWithLeader::new(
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

    #[cfg(feature = "client-go-metrics")]
    fn backoff_metric_samples(label: &str) -> u64 {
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
    fn region_err_metric_count(err_type: &str, store_id: &str) -> u64 {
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

    async fn run_multi_region_read(
        pd_client: Arc<PlanCachePdClient>,
        read_kind: MultiRegionReadKind,
        bo: Backoff,
    ) -> Result<Vec<u8>> {
        match read_kind {
            MultiRegionReadKind::Get => {
                let req = crate::transaction::lowering::new_get_request(
                    vec![2u8].into(),
                    Timestamp::from_version(100),
                );
                let plan = crate::request::PlanBuilder::new(pd_client, Keyspace::Disable, req)
                    .retry_multi_region(bo)
                    .merge(CollectSingle)
                    .plan();
                let resp = plan.execute().await?;
                Ok(resp.value)
            }
            MultiRegionReadKind::BatchGet => {
                let req = crate::transaction::lowering::new_batch_get_request(
                    vec![vec![2u8].into(), vec![15u8].into()].into_iter(),
                    Timestamp::from_version(100),
                );
                let plan = crate::request::PlanBuilder::new(pd_client, Keyspace::Disable, req)
                    .retry_multi_region(bo)
                    .plan();
                let resps = plan.execute().await?;
                let mut values = Vec::new();
                for r in resps {
                    for p in r?.pairs {
                        values.extend_from_slice(&p.value);
                    }
                }
                Ok(values)
            }
        }
    }

    #[rstest::rstest]
    #[case(
        Rr1RegionErrKind::ReadIndexNotReady,
        MultiRegionReadKind::Get,
        1510,
        "regionScheduling",
        "read_index_not_ready"
    )]
    #[case(
        Rr1RegionErrKind::ReadIndexNotReady,
        MultiRegionReadKind::BatchGet,
        1510,
        "regionScheduling",
        "read_index_not_ready"
    )]
    #[case(
        Rr1RegionErrKind::ProposalInMergingMode,
        MultiRegionReadKind::Get,
        1510,
        "regionScheduling",
        "proposal_in_merging_mode"
    )]
    #[case(
        Rr1RegionErrKind::ProposalInMergingMode,
        MultiRegionReadKind::BatchGet,
        1510,
        "regionScheduling",
        "proposal_in_merging_mode"
    )]
    #[case(
        Rr1RegionErrKind::RegionNotInitialized,
        MultiRegionReadKind::Get,
        2022,
        "",
        "region_not_initialized"
    )]
    #[case(
        Rr1RegionErrKind::RegionNotInitialized,
        MultiRegionReadKind::BatchGet,
        2022,
        "",
        "region_not_initialized"
    )]
    #[tokio::test(start_paused = true)]
    async fn retryable_multi_region_retries_in_place_without_invalidating_region_or_store(
        #[case] kind: Rr1RegionErrKind,
        #[case] read_kind: MultiRegionReadKind,
        #[case] expected_sleep_ms: u64,
        #[case] _metric_bo_label: &str,
        #[case] _metric_err_label: &str,
    ) {
        use std::any::Any;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let marker = format!("plan-rr1-in-place-{kind:?}-{read_kind:?}");
        let marker_hook = marker.clone();

        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let n = calls_hook.fetch_add(1, Ordering::SeqCst);
            if req.is::<kvrpcpb::GetRequest>() {
                let resp = if n < 10 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(kind.to_errorpb(&marker_hook))),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"ok".to_vec(),
                        ..Default::default()
                    }
                };
                return Ok(Box::new(resp) as Box<dyn Any>);
            }
            if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                let resp = if n < 10 {
                    kvrpcpb::BatchGetResponse {
                        region_error: Some(Box::new(kind.to_errorpb(&marker_hook))),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::BatchGetResponse {
                        pairs: bg
                            .keys
                            .iter()
                            .map(|k| kvrpcpb::KvPair {
                                key: k.clone(),
                                value: b"ok".to_vec(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }
                };
                return Ok(Box::new(resp) as Box<dyn Any>);
            }
            panic!("unexpected request");
        });

        let pd_client = PlanCachePdClient::new(vec![rr1_region(1, vec![], vec![20], 1, 41)], kv);
        let bo = Backoff::time_budget(20_000).start();
        #[cfg(feature = "client-go-metrics")]
        let (bo_before, err_before) = {
            metrics::register();
            (
                backoff_metric_samples(_metric_bo_label),
                region_err_metric_count(_metric_err_label, "41"),
            )
        };
        let log_start = crate::util::log::test_logger::checkpoint();
        let start = tokio::time::Instant::now();

        let got = run_multi_region_read(pd_client.clone(), read_kind, bo.clone())
            .await
            .unwrap();
        let expected_val = match read_kind {
            MultiRegionReadKind::Get => b"ok".to_vec(),
            MultiRegionReadKind::BatchGet => b"okok".to_vec(),
        };
        assert_eq!(got, expected_val);
        assert_eq!(calls.load(Ordering::SeqCst), 11);
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(pd_client.retry.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(bo.total_sleep_ms(), expected_sleep_ms);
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
            assert!(backoff_metric_samples(_metric_bo_label) >= bo_before + 10);
            assert!(region_err_metric_count(_metric_err_label, "41") >= err_before + 10);
        }
    }

    #[rstest::rstest]
    #[case(Rr1RegionErrKind::ReadIndexNotReady, MultiRegionReadKind::Get)]
    #[case(Rr1RegionErrKind::ReadIndexNotReady, MultiRegionReadKind::BatchGet)]
    #[case(Rr1RegionErrKind::ProposalInMergingMode, MultiRegionReadKind::Get)]
    #[case(Rr1RegionErrKind::ProposalInMergingMode, MultiRegionReadKind::BatchGet)]
    #[case(Rr1RegionErrKind::RegionNotInitialized, MultiRegionReadKind::Get)]
    #[case(Rr1RegionErrKind::RegionNotInitialized, MultiRegionReadKind::BatchGet)]
    #[tokio::test(start_paused = true)]
    async fn retryable_multi_region_exhausts_budget_without_invalidating_caches(
        #[case] kind: Rr1RegionErrKind,
        #[case] read_kind: MultiRegionReadKind,
    ) {
        use std::any::Any;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            calls_hook.fetch_add(1, Ordering::SeqCst);
            let err = kind.to_errorpb("exhausted");
            if req.is::<kvrpcpb::GetRequest>() {
                return Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(err)),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::BatchGetRequest>() {
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    region_error: Some(Box::new(err)),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            panic!("unexpected request");
        });

        let pd_client = PlanCachePdClient::new(vec![rr1_region(1, vec![], vec![20], 1, 41)], kv);
        let bo = Backoff::time_budget(10).start();
        let err = run_multi_region_read(pd_client.clone(), read_kind, bo.clone())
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
        // 2 + 4 + 8 = 14ms >= 10ms -> 3 retries + 1 final attempt = 4 dispatches.
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(bo.total_sleep_ms(), 14);
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(pd_client.retry.get_store_calls.load(Ordering::SeqCst), 1);
    }

    #[rstest::rstest]
    #[case(MultiRegionReadKind::Get, 2, b"ok")]
    #[case(MultiRegionReadKind::BatchGet, 3, b"okok")]
    #[tokio::test(start_paused = true)]
    async fn retryable_multi_region_key_not_in_region_reloads_region_only_with_region_miss_backoff(
        #[case] read_kind: MultiRegionReadKind,
        #[case] expected_region_calls: usize,
        #[case] expected_value: &[u8],
    ) {
        use std::any::Any;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let marker = format!("plan-key-not-in-region-{read_kind:?}");
        let marker_hook = marker.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let n = calls_hook.fetch_add(1, Ordering::SeqCst);
            if req.is::<kvrpcpb::GetRequest>() {
                let resp = if n == 0 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(
                            Rr1RegionErrKind::KeyNotInRegion.to_errorpb(&marker_hook),
                        )),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"ok".to_vec(),
                        ..Default::default()
                    }
                };
                return Ok(Box::new(resp) as Box<dyn Any>);
            }
            if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                let resp = if n == 0 {
                    kvrpcpb::BatchGetResponse {
                        region_error: Some(Box::new(
                            Rr1RegionErrKind::KeyNotInRegion.to_errorpb(&marker_hook),
                        )),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::BatchGetResponse {
                        pairs: bg
                            .keys
                            .iter()
                            .map(|k| kvrpcpb::KvPair {
                                key: k.clone(),
                                value: b"ok".to_vec(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }
                };
                return Ok(Box::new(resp) as Box<dyn Any>);
            }
            panic!("unexpected request");
        });

        let pd_client = PlanCachePdClient::new(vec![rr1_region(1, vec![], vec![20], 1, 41)], kv);
        // Update PD's regions after initial cache population simulation (split on the same store
        // 41 for BatchGet, epoch bump on store 41 for Get).
        let pd_for_hook = pd_client.clone();
        let new_regions = match read_kind {
            MultiRegionReadKind::Get => vec![rr1_region(1, vec![], vec![20], 2, 41)],
            MultiRegionReadKind::BatchGet => vec![
                rr1_region(10, vec![], vec![10], 2, 41),
                rr1_region(11, vec![10], vec![20], 2, 41),
            ],
        };
        // Pre-populate cache with the stale region, then swap PD metadata before the read.
        let _ = pd_for_hook.region_for_key(&vec![2u8].into()).await.unwrap();
        *pd_for_hook.retry.regions.lock().unwrap() = new_regions;

        #[cfg(feature = "client-go-metrics")]
        let (bo_before, err_before) = {
            metrics::register();
            (
                backoff_metric_samples("regionMiss"),
                region_err_metric_count("key_not_in_region", "41"),
            )
        };
        let log_start = crate::util::log::test_logger::checkpoint();
        let start = tokio::time::Instant::now();
        let bo = Backoff::time_budget(20_000).start();

        let got = run_multi_region_read(pd_client.clone(), read_kind, bo.clone())
            .await
            .unwrap();
        assert_eq!(got, expected_value);
        assert_eq!(bo.total_sleep_ms(), 2);
        assert_eq!(start.elapsed(), Duration::from_millis(2));
        assert!(start.elapsed() > Duration::ZERO);
        assert_eq!(
            pd_client.retry.get_region_calls.load(Ordering::SeqCst),
            expected_region_calls
        );
        assert_eq!(pd_client.retry.get_store_calls.load(Ordering::SeqCst), 1);

        let records = crate::util::log::test_logger::since(log_start);
        assert!(
            records.iter().any(|r| r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("regionMiss")
                && r.kv("error").is_some_and(|e| e.contains(&marker))),
            "KeyNotInRegion should log retry later with type=regionMiss"
        );
        assert!(
            records.iter().any(|r| r.level == log::Level::Error
                && r.message == "tikv reports KeyNotInRegion"
                && r.kv("error").is_some_and(|e| e.contains(&marker))),
            "KeyNotInRegion should log an error record"
        );
        #[cfg(feature = "client-go-metrics")]
        {
            assert!(backoff_metric_samples("regionMiss") > bo_before);
            assert!(region_err_metric_count("key_not_in_region", "41") > err_before);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retryable_multi_region_key_not_in_region_persistent_exhausts_without_dropping_store() {
        use std::any::Any;

        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            assert!(req.is::<kvrpcpb::GetRequest>());
            Ok(Box::new(kvrpcpb::GetResponse {
                region_error: Some(Box::new(
                    Rr1RegionErrKind::KeyNotInRegion.to_errorpb("persistent-knir"),
                )),
                ..Default::default()
            }) as Box<dyn Any>)
        });
        let pd_client = PlanCachePdClient::new(vec![rr1_region(1, vec![], vec![20], 1, 41)], kv);
        let start = tokio::time::Instant::now();
        let bo = Backoff::time_budget(10).start();
        let err = run_multi_region_read(pd_client.clone(), MultiRegionReadKind::Get, bo.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::BackoffExhausted {
                kind: BackoffType::RegionMiss,
                ref last,
            } if matches!(**last, Error::RegionError(ref re) if re.key_not_in_region.is_some())
        ));
        // RegionMiss (2 + 4 + 8 = 14ms >= 10ms) -> 4 PD region reloads, store cache kept.
        assert_eq!(bo.total_sleep_ms(), 14);
        assert_eq!(start.elapsed(), Duration::from_millis(14));
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 4);
        assert_eq!(pd_client.retry.get_store_calls.load(Ordering::SeqCst), 1);
    }

    #[rstest::rstest]
    #[case(Rr1RegionErrKind::FlashbackInProgress, MultiRegionReadKind::Get)]
    #[case(Rr1RegionErrKind::FlashbackInProgress, MultiRegionReadKind::BatchGet)]
    #[case(Rr1RegionErrKind::FlashbackNotPrepared, MultiRegionReadKind::Get)]
    #[case(Rr1RegionErrKind::FlashbackNotPrepared, MultiRegionReadKind::BatchGet)]
    #[tokio::test(start_paused = true)]
    async fn retryable_multi_region_flashback_fails_immediately(
        #[case] kind: Rr1RegionErrKind,
        #[case] read_kind: MultiRegionReadKind,
    ) {
        use std::any::Any;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            calls_hook.fetch_add(1, Ordering::SeqCst);
            let err = kind.to_errorpb("flashback");
            if req.is::<kvrpcpb::GetRequest>() {
                return Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(err)),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::BatchGetRequest>() {
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    region_error: Some(Box::new(err)),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            panic!("unexpected request");
        });

        let pd_client = PlanCachePdClient::new(vec![rr1_region(1, vec![], vec![20], 1, 41)], kv);
        let bo = Backoff::time_budget(20_000).start();
        let start = tokio::time::Instant::now();
        let err = run_multi_region_read(pd_client.clone(), read_kind, bo.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::RegionError(ref re) if kind.matches_errorpb(re)),
            "expected immediate RegionError, got {err:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(pd_client.retry.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(bo.total_sleep_ms(), 0);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct CapturedReadAttempt {
        store_id: StoreId,
        replica_read: bool,
        stale_read: bool,
        deadline_ms: u64,
        rpc_timeout_ms: u64,
    }

    fn multi_peer_region(
        id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        version: u64,
        peer_stores: &[StoreId],
    ) -> RegionWithLeader {
        let peers: Vec<metapb::Peer> = peer_stores
            .iter()
            .enumerate()
            .map(|(i, &store_id)| metapb::Peer {
                id: id * 10 + i as u64 + 1,
                store_id,
                ..Default::default()
            })
            .collect();
        let leader = peers.first().cloned();
        RegionWithLeader::new(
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

    fn capture_ctx<R: crate::store::Request>(
        req: &R,
        ctx: Option<&kvrpcpb::Context>,
    ) -> CapturedReadAttempt {
        let ctx = ctx.expect("context must be populated");
        let mut ctx_for_rpc = Some(ctx.clone());
        let rpc_timeout_ms =
            crate::store::with_deadline(&mut ctx_for_rpc, req.default_timeout()).as_millis() as u64;
        CapturedReadAttempt {
            store_id: ctx.peer.as_ref().expect("target peer").store_id,
            replica_read: ctx.replica_read,
            stale_read: ctx.stale_read,
            deadline_ms: ctx.max_execution_duration_ms,
            rpc_timeout_ms,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cold_region_fallback_updates_leader() {
        use std::any::Any;
        use std::sync::Mutex;

        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();

        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let get = req.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
            let captured = capture_ctx(get, get.context.as_ref());
            let store_id = captured.store_id;
            attempts_hook.lock().unwrap().push(captured);
            if store_id == 41 {
                return Err(Error::GrpcAPI(tonic::Status::unavailable("cold leader")));
            }
            Ok(Box::new(kvrpcpb::GetResponse {
                value: b"from-44".to_vec(),
                ..Default::default()
            }) as Box<dyn Any>)
        });

        let pd_client = PlanCachePdClient::new(
            vec![multi_peer_region(1, vec![], vec![20], 1, &[41, 44, 45])],
            kv,
        );
        let bo = Backoff::time_budget(20_000).start();
        let got = run_multi_region_read(pd_client.clone(), MultiRegionReadKind::Get, bo)
            .await
            .unwrap();
        assert_eq!(got, b"from-44");
        assert_eq!(
            *attempts.lock().unwrap(),
            vec![
                CapturedReadAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 30_000,
                },
                CapturedReadAttempt {
                    store_id: 44,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 30_000,
                },
            ]
        );
        assert_eq!(
            pd_client
                .region_for_key(&vec![2u8].into())
                .await
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            44
        );
    }

    #[tokio::test(start_paused = true)]
    async fn non_read_requests_never_set_replica_read_on_deadline_exceeded() {
        use std::any::Any;
        use std::sync::Mutex;

        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();

        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(prewrite) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                let captured = capture_ctx(prewrite, prewrite.context.as_ref());
                let store_id = captured.store_id;
                attempts_hook.lock().unwrap().push(captured);
                if store_id == 41 {
                    return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded("slow")));
                }
                return Ok(Box::new(kvrpcpb::PrewriteResponse::default()) as Box<dyn Any>);
            }
            if let Some(check) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                let captured = capture_ctx(check, check.context.as_ref());
                let store_id = captured.store_id;
                attempts_hook.lock().unwrap().push(captured);
                if store_id == 41 {
                    return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded("slow")));
                }
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse::default()) as Box<dyn Any>);
            }
            panic!("unexpected request");
        });

        let pd_client = PlanCachePdClient::new(
            vec![multi_peer_region(1, vec![], vec![20], 1, &[41, 44, 45])],
            kv,
        );

        let mut prewrite = kvrpcpb::PrewriteRequest {
            mutations: vec![kvrpcpb::Mutation {
                op: kvrpcpb::Op::Put as i32,
                key: vec![2u8],
                value: vec![1u8],
                ..Default::default()
            }],
            primary_lock: vec![2u8],
            start_version: 100,
            lock_ttl: 5000,
            context: Some(kvrpcpb::Context {
                replica_read: true,
                stale_read: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        prewrite.context.as_mut().unwrap().replica_read = true;
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, prewrite)
            .retry_multi_region(Backoff::time_budget(20_000).start())
            .plan();
        plan.execute().await.unwrap();

        let check = kvrpcpb::CheckTxnStatusRequest {
            primary_key: vec![2u8],
            lock_ts: 100,
            current_ts: 200,
            context: Some(kvrpcpb::Context {
                replica_read: true,
                stale_read: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let plan = crate::request::PlanBuilder::new(pd_client, Keyspace::Disable, check)
            .retry_multi_region(Backoff::time_budget(20_000).start())
            .plan();
        plan.execute().await.unwrap();

        let recorded = attempts.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert!(
            recorded.iter().all(|a| !a.replica_read && !a.stale_read),
            "write and lock-resolver RPCs must never send replica_read or stale_read: {recorded:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_exceeded_falls_back_to_a_voter_and_updates_leader() {
        use std::any::Any;
        use std::sync::Mutex;

        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();

        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let get = req.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
            let captured = capture_ctx(get, get.context.as_ref());
            let store_id = captured.store_id;
            attempts_hook.lock().unwrap().push(captured);
            if store_id == 41 {
                return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                    "default deadline",
                )));
            }
            Ok(Box::new(kvrpcpb::GetResponse {
                value: b"from-44".to_vec(),
                ..Default::default()
            }) as Box<dyn Any>)
        });

        let pd_client = PlanCachePdClient::new(
            vec![multi_peer_region(1, vec![], vec![20], 1, &[41, 44, 45])],
            kv,
        );
        let bo = Backoff::time_budget(20_000).start();
        let got = run_multi_region_read(pd_client.clone(), MultiRegionReadKind::Get, bo)
            .await
            .unwrap();
        assert_eq!(got, b"from-44");
        assert_eq!(
            *attempts.lock().unwrap(),
            vec![
                CapturedReadAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 30_000,
                },
                CapturedReadAttempt {
                    store_id: 44,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 30_000,
                },
            ]
        );
        assert_eq!(
            pd_client
                .region_for_key(&vec![2u8].into())
                .await
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            44
        );
    }

    fn rr4_kv_ok_value(
        req: &dyn std::any::Any,
        value: &[u8],
        attempts: &std::sync::Mutex<Vec<CapturedReadAttempt>>,
    ) -> Option<(StoreId, Result<Box<dyn std::any::Any>>)> {
        if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
            let captured = capture_ctx(get, get.context.as_ref());
            let store_id = captured.store_id;
            attempts.lock().unwrap().push(captured);
            return Some((
                store_id,
                Ok(Box::new(kvrpcpb::GetResponse {
                    value: value.to_vec(),
                    ..Default::default()
                }) as Box<dyn std::any::Any>),
            ));
        }
        if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
            let captured = capture_ctx(bg, bg.context.as_ref());
            let store_id = captured.store_id;
            attempts.lock().unwrap().push(captured);
            let pairs = bg
                .keys
                .iter()
                .map(|k| kvrpcpb::KvPair {
                    key: k.clone(),
                    value: value.to_vec(),
                    ..Default::default()
                })
                .collect();
            return Some((
                store_id,
                Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs,
                    ..Default::default()
                }) as Box<dyn std::any::Any>),
            ));
        }
        None
    }

    fn rr4_region_err_response(
        req: &dyn std::any::Any,
        region_err: errorpb::Error,
    ) -> Box<dyn std::any::Any> {
        if req.is::<kvrpcpb::GetRequest>() {
            Box::new(kvrpcpb::GetResponse {
                region_error: Some(Box::new(region_err)),
                ..Default::default()
            })
        } else if req.is::<kvrpcpb::BatchGetRequest>() {
            Box::new(kvrpcpb::BatchGetResponse {
                region_error: Some(Box::new(region_err)),
                ..Default::default()
            })
        } else {
            panic!("unexpected request")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn non_read_requests_clear_the_replica_read_of_the_caller() {
        use std::any::Any;
        use std::sync::Mutex;

        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();

        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(prewrite) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                attempts_hook
                    .lock()
                    .unwrap()
                    .push(capture_ctx(prewrite, prewrite.context.as_ref()));
                return Ok(Box::new(kvrpcpb::PrewriteResponse::default()) as Box<dyn Any>);
            }
            if let Some(check) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                attempts_hook
                    .lock()
                    .unwrap()
                    .push(capture_ctx(check, check.context.as_ref()));
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse::default()) as Box<dyn Any>);
            }
            if let Some(raw_get) = req.downcast_ref::<kvrpcpb::RawGetRequest>() {
                attempts_hook
                    .lock()
                    .unwrap()
                    .push(capture_ctx(raw_get, raw_get.context.as_ref()));
                return Ok(Box::new(kvrpcpb::RawGetResponse::default()) as Box<dyn Any>);
            }
            panic!("unexpected request");
        });

        let pd_client = PlanCachePdClient::new(
            vec![multi_peer_region(1, vec![], vec![20], 1, &[41, 44, 45])],
            kv,
        );

        let prewrite = kvrpcpb::PrewriteRequest {
            mutations: vec![kvrpcpb::Mutation {
                op: kvrpcpb::Op::Put as i32,
                key: vec![2u8],
                value: vec![1u8],
                ..Default::default()
            }],
            primary_lock: vec![2u8],
            start_version: 100,
            lock_ttl: 5000,
            context: Some(kvrpcpb::Context {
                replica_read: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, prewrite)
            .retry_multi_region(Backoff::time_budget(20_000).start())
            .plan();
        plan.execute().await.unwrap();

        let check = kvrpcpb::CheckTxnStatusRequest {
            primary_key: vec![2u8],
            lock_ts: 100,
            current_ts: 200,
            context: Some(kvrpcpb::Context {
                replica_read: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, check)
            .retry_multi_region(Backoff::time_budget(20_000).start())
            .plan();
        plan.execute().await.unwrap();

        let raw_get = kvrpcpb::RawGetRequest {
            key: vec![2u8],
            context: Some(kvrpcpb::Context {
                replica_read: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let plan = crate::request::PlanBuilder::new(pd_client, Keyspace::Disable, raw_get)
            .retry_multi_region(Backoff::time_budget(20_000).start())
            .merge(CollectSingle)
            .plan();
        plan.execute().await.unwrap();

        let recorded = attempts.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert!(
            recorded
                .iter()
                .all(|a| a.store_id == 41 && !a.replica_read && !a.stale_read),
            "writes, lock resolution, and raw KV must never enable replica_read: {recorded:?}"
        );
    }

    #[rstest::rstest]
    #[case(MultiRegionReadKind::Get)]
    #[case(MultiRegionReadKind::BatchGet)]
    #[tokio::test(start_paused = true)]
    async fn epoch_not_match_split_updates_cache_without_backoff_or_pd_calls(
        #[case] read_kind: MultiRegionReadKind,
    ) {
        use std::sync::Mutex;

        // Child 1 lists store 42 before store 41 so the test proves leader_hint_store_id (41)
        // overrides peer order as the initial work leader; child 2 is hosted on store 43.
        let split_left = metapb::Region {
            id: 1,
            start_key: vec![],
            end_key: vec![10],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![
                metapb::Peer {
                    id: 102,
                    store_id: 42,
                    ..Default::default()
                },
                metapb::Peer {
                    id: 101,
                    store_id: 41,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let split_right = metapb::Region {
            id: 2,
            start_key: vec![10],
            end_key: vec![20],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![metapb::Peer {
                id: 203,
                store_id: 43,
                ..Default::default()
            }],
            ..Default::default()
        };

        for use_no_backoff in [false, true] {
            let dispatches = Arc::new(Mutex::new(Vec::<(u64, u64, u64, Vec<Vec<u8>>)>::new()));
            let dispatches_hook = dispatches.clone();
            let left = split_left.clone();
            let right = split_right.clone();
            let kv =
                crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
                    let (ctx, keys) = if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                        (get.context.clone().unwrap(), vec![get.key.clone()])
                    } else if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                        (bg.context.clone().unwrap(), bg.keys.clone())
                    } else {
                        panic!("unexpected request");
                    };
                    let ver = ctx.region_epoch.as_ref().unwrap().version;
                    let store_id = ctx.peer.as_ref().unwrap().store_id;
                    dispatches_hook
                        .lock()
                        .unwrap()
                        .push((ctx.region_id, ver, store_id, keys));
                    if ver < 2 {
                        return Ok(rr4_region_err_response(
                            req,
                            errorpb::Error {
                                epoch_not_match: Some(errorpb::EpochNotMatch {
                                    current_regions: vec![left.clone(), right.clone()],
                                }),
                                ..Default::default()
                            },
                        ));
                    }
                    rr4_kv_ok_value(req, b"ok", &Mutex::new(Vec::new()))
                        .unwrap()
                        .1
                });

            let pd_client = PlanCachePdClient::new(
                vec![multi_peer_region(1, vec![], vec![20], 1, &[41, 42])],
                kv,
            );
            let old_ver = pd_client
                .region_for_key(&vec![2u8].into())
                .await
                .unwrap()
                .ver_id();
            assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);

            let bo = if use_no_backoff {
                Backoff::no_backoff()
            } else {
                Backoff::time_budget(20_000).start()
            };
            let start = tokio::time::Instant::now();
            let got = run_multi_region_read(pd_client.clone(), read_kind, bo.clone())
                .await
                .unwrap();
            let expected_val = match read_kind {
                MultiRegionReadKind::Get => b"ok".to_vec(),
                MultiRegionReadKind::BatchGet => b"okok".to_vec(),
            };
            assert_eq!(got, expected_val);
            assert_eq!(start.elapsed(), Duration::ZERO);
            assert_eq!(bo.total_sleep_ms(), 0);
            assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);
            assert!(pd_client
                .cached_region_for_ver_id(&old_ver)
                .await
                .unwrap()
                .is_none());

            let log = dispatches.lock().unwrap().clone();
            match read_kind {
                MultiRegionReadKind::Get => {
                    assert_eq!(
                        log,
                        vec![(1, 1, 41, vec![vec![2]]), (1, 2, 41, vec![vec![2]]),]
                    );
                }
                MultiRegionReadKind::BatchGet => {
                    assert_eq!(log[0], (1, 1, 41, vec![vec![2], vec![15]]));
                    let mut retries = log[1..].to_vec();
                    retries.sort_by_key(|entry| entry.0);
                    assert_eq!(
                        retries,
                        vec![(1, 2, 41, vec![vec![2]]), (2, 2, 43, vec![vec![15]]),]
                    );
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn epoch_not_match_merge_evicts_both_regions_without_backoff_or_pd_calls() {
        use std::sync::Mutex;

        let merged_r2 = metapb::Region {
            id: 2,
            start_key: vec![],
            end_key: vec![],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![metapb::Peer {
                id: 203,
                store_id: 43,
                ..Default::default()
            }],
            ..Default::default()
        };

        let dispatches = Arc::new(Mutex::new(Vec::<(u64, u64, u64, Vec<Vec<u8>>)>::new()));
        let dispatches_hook = dispatches.clone();
        let merged = merged_r2.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
            let bg = req
                .downcast_ref::<kvrpcpb::BatchGetRequest>()
                .expect("batch get");
            let ctx = bg.context.as_ref().unwrap();
            let ver = ctx.region_epoch.as_ref().unwrap().version;
            let store_id = ctx.peer.as_ref().unwrap().store_id;
            dispatches_hook
                .lock()
                .unwrap()
                .push((ctx.region_id, ver, store_id, bg.keys.clone()));
            if ver < 2 {
                return Ok(rr4_region_err_response(
                    req,
                    errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![merged.clone()],
                        }),
                        ..Default::default()
                    },
                ));
            }
            rr4_kv_ok_value(req, b"ok", &Mutex::new(Vec::new()))
                .unwrap()
                .1
        });

        let r1 = multi_peer_region(1, vec![], vec![10], 1, &[41]);
        let r2 = multi_peer_region(2, vec![10], vec![], 1, &[42]);
        let r1_ver = r1.ver_id();
        let r2_ver = r2.ver_id();
        let pd_client = PlanCachePdClient::new(vec![r1, r2], kv);

        let bo = Backoff::time_budget(20_000).start();
        let start = tokio::time::Instant::now();
        let got =
            run_multi_region_read(pd_client.clone(), MultiRegionReadKind::BatchGet, bo.clone())
                .await
                .unwrap();
        assert_eq!(got, b"okok");
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(bo.total_sleep_ms(), 0);
        // Initial cold load fetched R1 and R2 (2 calls); merge retry made 0 extra PD calls.
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 2);
        assert!(pd_client
            .cached_region_for_ver_id(&r1_ver)
            .await
            .unwrap()
            .is_none());
        assert!(pd_client
            .cached_region_for_ver_id(&r2_ver)
            .await
            .unwrap()
            .is_none());

        let log = dispatches.lock().unwrap();
        let merged_attempts: Vec<_> = log
            .iter()
            .filter(|entry| entry.0 == 2 && entry.1 == 2)
            .cloned()
            .collect();
        assert!(!merged_attempts.is_empty());
        assert!(merged_attempts.iter().all(|entry| entry.2 == 43));
    }

    #[rstest::rstest]
    #[case(MultiRegionReadKind::Get)]
    #[case(MultiRegionReadKind::BatchGet)]
    #[tokio::test(start_paused = true)]
    async fn epoch_not_match_tikv_behind_backs_off_and_preserves_cache(
        #[case] read_kind: MultiRegionReadKind,
    ) {
        let behind_region = metapb::Region {
            id: 1,
            start_key: vec![],
            end_key: vec![20],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 9,
            }),
            peers: vec![metapb::Peer {
                id: 11,
                store_id: 41,
                ..Default::default()
            }],
            ..Default::default()
        };
        let first_behind = Arc::new(AtomicBool::new(true));
        let first_flag = first_behind.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
            if first_flag.swap(false, Ordering::SeqCst) {
                return Ok(rr4_region_err_response(
                    req,
                    errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![behind_region.clone()],
                        }),
                        ..Default::default()
                    },
                ));
            }
            rr4_kv_ok_value(req, b"ok", &std::sync::Mutex::new(Vec::new()))
                .unwrap()
                .1
        });

        let cached_region = multi_peer_region(1, vec![], vec![20], 10, &[41]);
        let cached_ver = cached_region.ver_id();
        let pd_client = PlanCachePdClient::new(vec![cached_region], kv);
        let bo = Backoff::no_jitter_backoff(5, 100, 3);
        let start = tokio::time::Instant::now();
        let got = run_multi_region_read(pd_client.clone(), read_kind, bo)
            .await
            .unwrap();
        let expected_val = match read_kind {
            MultiRegionReadKind::Get => b"ok".to_vec(),
            MultiRegionReadKind::BatchGet => b"okok".to_vec(),
        };
        assert_eq!(got, expected_val);
        assert!(start.elapsed() >= Duration::from_millis(5));
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&cached_ver)
                .await
                .unwrap()
                .map(|r| r.ver_id().ver),
            Some(10)
        );
    }

    #[rstest::rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test(start_paused = true)]
    async fn epoch_not_match_empty_or_invalid_invalidates_and_backs_off(
        #[case] empty_current_regions: bool,
    ) {
        let pd_regions = vec![multi_peer_region(1, vec![], vec![20], 1, &[41])];
        let invalid_regions = if empty_current_regions {
            vec![]
        } else {
            vec![metapb::Region {
                id: 2,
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
        let returned_err = Arc::new(AtomicBool::new(false));
        let err_flag = returned_err.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
            let get = req.downcast_ref::<kvrpcpb::GetRequest>().expect("get");
            let ver = get
                .context
                .as_ref()
                .unwrap()
                .region_epoch
                .as_ref()
                .unwrap()
                .version;
            if ver == 1 && !err_flag.swap(true, Ordering::SeqCst) {
                return Ok(rr4_region_err_response(
                    req,
                    errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: invalid_regions.clone(),
                        }),
                        ..Default::default()
                    },
                ));
            }
            rr4_kv_ok_value(req, b"ok", &std::sync::Mutex::new(Vec::new()))
                .unwrap()
                .1
        });

        let pd_client = PlanCachePdClient::new(pd_regions, kv);
        let stale_ver = pd_client
            .region_for_key(&vec![2u8].into())
            .await
            .unwrap()
            .ver_id();
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);

        // Update PD to serve version 2 once the cached version 1 region is invalidated.
        *pd_client.retry.regions.lock().unwrap() =
            vec![multi_peer_region(1, vec![], vec![20], 2, &[42])];

        let bo = Backoff::no_jitter_backoff(5, 100, 3);
        let start = tokio::time::Instant::now();
        let got = run_multi_region_read(pd_client.clone(), MultiRegionReadKind::Get, bo)
            .await
            .unwrap();
        assert_eq!(got, b"ok");
        assert!(start.elapsed() >= Duration::from_millis(5));
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 2);
        assert!(pd_client
            .cached_region_for_ver_id(&stale_ver)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            pd_client
                .region_for_key(&vec![2u8].into())
                .await
                .unwrap()
                .ver_id()
                .ver,
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stale_command_does_not_invalidate_region_cache() {
        use std::any::Any;

        use crate::mock::MockKvClient;

        let pd_regions = vec![multi_peer_region(1, vec![], vec![20], 1, &[41])];
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = attempts.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let n = attempts_hook.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Ok(rr4_region_err_response(
                    req,
                    errorpb::Error {
                        stale_command: Some(Default::default()),
                        ..Default::default()
                    },
                ));
            }
            rr4_kv_ok_value(req, b"ok", &std::sync::Mutex::new(Vec::new()))
                .unwrap()
                .1
        });
        let pd_client = PlanCachePdClient::new(pd_regions, kv);
        let ver = pd_client
            .region_for_key(&vec![2u8].into())
            .await
            .unwrap()
            .ver_id();
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);

        let bo = Backoff::no_jitter_backoff(2, 100, 3);
        let got = run_multi_region_read(pd_client.clone(), MultiRegionReadKind::Get, bo)
            .await
            .unwrap();
        assert_eq!(got, b"ok");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        // Preserves RegionCache across StaleCommand retry (0 extra PD GetRegion calls).
        assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);
        assert!(pd_client
            .cached_region_for_ver_id(&ver)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn test_shard_pd_rpc_error_backs_off_as_pd_rpc_and_recovers() {
        let kv = crate::mock::MockKvClient::with_dispatch_hook(|req: &dyn std::any::Any| {
            rr4_kv_ok_value(req, b"ok", &std::sync::Mutex::new(Vec::new()))
                .unwrap()
                .1
        });
        let region = RegionWithLeader::new(
            metapb::Region {
                id: 1,
                start_key: vec![],
                end_key: vec![],
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![metapb::Peer {
                    id: 101,
                    store_id: 41,
                    ..Default::default()
                }],
                ..Default::default()
            },
            Some(metapb::Peer {
                id: 101,
                store_id: 41,
                ..Default::default()
            }),
        );

        // 1. Always-failing PD during region lookup exhausts as BackoffType::PdRpc.
        let fail_calls = Arc::new(AtomicUsize::new(0));
        let fail_calls_hook = fail_calls.clone();
        let pd_fail = Arc::new(
            MockPdClient::new(kv.clone()).with_region_for_key_hook(move |_| {
                fail_calls_hook.fetch_add(1, Ordering::SeqCst);
                Err(Error::PdClientError(
                    "failed to connect to PD endpoints [http://127.0.0.1:2379]".to_owned(),
                ))
            }),
        );
        let req = crate::transaction::lowering::new_get_request(
            vec![2u8].into(),
            Timestamp::from_version(100),
        );
        let err = crate::request::PlanBuilder::new(pd_fail, Keyspace::Disable, req)
            .retry_multi_region(Backoff::time_budget(2_000).start())
            .merge(CollectSingle)
            .plan()
            .execute()
            .await
            .unwrap_err();
        assert!(
            fail_calls.load(Ordering::SeqCst) >= 2,
            "expected PdRpc retries on PD shard failure, got {}",
            fail_calls.load(Ordering::SeqCst)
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

        // 2. Transient PD failure (2 errors then valid region) recovers cleanly.
        let recover_calls = Arc::new(AtomicUsize::new(0));
        let recover_calls_hook = recover_calls.clone();
        let region_ok = region.clone();
        let pd_recover = Arc::new(MockPdClient::new(kv).with_region_for_key_hook(move |_| {
            if recover_calls_hook.fetch_add(1, Ordering::SeqCst) < 2 {
                Err(Error::PdClientError("PD temporarily hung".to_owned()))
            } else {
                Ok(region_ok.clone())
            }
        }));
        let req_ok = crate::transaction::lowering::new_get_request(
            vec![2u8].into(),
            Timestamp::from_version(100),
        );
        let got = crate::request::PlanBuilder::new(pd_recover, Keyspace::Disable, req_ok)
            .retry_multi_region(Backoff::time_budget(5_000).start())
            .merge(CollectSingle)
            .plan()
            .execute()
            .await
            .unwrap()
            .value;
        assert_eq!(got, b"ok");
        assert_eq!(recover_calls.load(Ordering::SeqCst), 3);
    }

    // go: client-go transaction.actionPrewrite.handleSingleBatch L2
    //
    // Verifies optimistic prewrite returns `WriteConflict` immediately (with zero
    // `CheckTxnStatus` RPCs) when encountering either a plain lock or a shared-lock member
    // with `lock_version > start_ts`, whereas pessimistic prewrite (`resolve_lock`) still
    // resolves the lock normally.
    #[tokio::test]
    async fn optimistic_prewrite_early_write_conflict_on_larger_ts_plain_and_shared_lock() {
        use std::any::Any;

        use crate::mock::MockKvClient;

        let make_prewrite_req = |start_ts: u64| {
            let mut m = kvrpcpb::Mutation::default();
            m.op = kvrpcpb::Op::Put as i32;
            m.key = vec![2u8];
            m.value = b"v".to_vec();
            crate::transaction::lowering::new_prewrite_request(
                vec![m],
                vec![2u8].into(),
                Timestamp::from_version(start_ts),
                3_000,
            )
        };

        // 1. Plain lock with `lock_version (200) > start_ts (100)` -> immediate WriteConflict, 0 CheckTxnStatus.
        let check_calls = Arc::new(AtomicUsize::new(0));
        let check_calls_hook = check_calls.clone();
        let pd_plain = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        errors: vec![kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                key: vec![2u8],
                                primary_lock: vec![1u8],
                                lock_version: 200,
                                lock_ttl: 20_000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    check_calls_hook.fetch_add(1, Ordering::SeqCst);
                }
                panic!("unexpected RPC in optimistic plain-lock early conflict");
            },
        )));
        let err =
            crate::request::PlanBuilder::new(pd_plain, Keyspace::Disable, make_prewrite_req(100))
                .resolve_lock_for_optimistic_prewrite(
                    Timestamp::from_version(100),
                    Backoff::no_jitter_backoff(2, 100, 5),
                    Keyspace::Disable,
                )
                .retry_multi_region(Backoff::no_jitter_backoff(2, 100, 5))
                .merge(CollectError)
                .extract_error()
                .plan()
                .execute()
                .await
                .unwrap_err();
        assert_eq!(check_calls.load(Ordering::SeqCst), 0);
        match err {
            Error::KeyError(ke) => {
                let conflict = ke.conflict.expect("expected WriteConflict");
                assert_eq!(conflict.start_ts, 100);
                assert_eq!(conflict.conflict_ts, 200);
                assert_eq!(conflict.key, vec![2u8]);
                assert_eq!(conflict.primary, vec![1u8]);
                assert_eq!(
                    conflict.reason,
                    kvrpcpb::write_conflict::Reason::Optimistic as i32
                );
            }
            other => panic!("expected Error::KeyError(WriteConflict), got {other:?}"),
        }

        // 2. Shared-lock wrapper carrying a member with `lock_version (250) > start_ts (100)`
        //    -> immediate WriteConflict, 0 CheckTxnStatus.
        let shared_checks = Arc::new(AtomicUsize::new(0));
        let shared_checks_hook = shared_checks.clone();
        let pd_shared = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        errors: vec![kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                key: vec![2u8],
                                lock_type: kvrpcpb::Op::SharedLock as i32,
                                shared_lock_infos: vec![
                                    kvrpcpb::LockInfo {
                                        key: vec![2u8],
                                        primary_lock: vec![1u8],
                                        lock_version: 50,
                                        lock_ttl: 100,
                                        lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
                                        ..Default::default()
                                    },
                                    kvrpcpb::LockInfo {
                                        key: vec![2u8],
                                        primary_lock: vec![3u8],
                                        lock_version: 250,
                                        lock_ttl: 20_000,
                                        lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
                                        ..Default::default()
                                    },
                                ],
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    shared_checks_hook.fetch_add(1, Ordering::SeqCst);
                }
                panic!("unexpected RPC in optimistic shared-lock early conflict");
            },
        )));
        let err =
            crate::request::PlanBuilder::new(pd_shared, Keyspace::Disable, make_prewrite_req(100))
                .resolve_lock_for_optimistic_prewrite(
                    Timestamp::from_version(100),
                    Backoff::no_jitter_backoff(2, 100, 5),
                    Keyspace::Disable,
                )
                .retry_multi_region(Backoff::no_jitter_backoff(2, 100, 5))
                .merge(CollectError)
                .extract_error()
                .plan()
                .execute()
                .await
                .unwrap_err();
        assert_eq!(shared_checks.load(Ordering::SeqCst), 0);
        match err {
            Error::KeyError(ke) => {
                let conflict = ke
                    .conflict
                    .expect("expected WriteConflict from shared lock");
                assert_eq!(conflict.start_ts, 100);
                assert_eq!(conflict.conflict_ts, 250);
                assert_eq!(conflict.key, vec![2u8]);
                assert_eq!(conflict.primary, vec![3u8]);
                assert_eq!(
                    conflict.reason,
                    kvrpcpb::write_conflict::Reason::Optimistic as i32
                );
            }
            other => panic!("expected Error::KeyError(WriteConflict), got {other:?}"),
        }

        // 3. Pessimistic prewrite (`resolve_lock`, not optimistic) still resolves a larger-TS lock.
        let pess_attempts = Arc::new(AtomicUsize::new(0));
        let pess_attempts_hook = pess_attempts.clone();
        let pess_checks = Arc::new(AtomicUsize::new(0));
        let pess_checks_hook = pess_checks.clone();
        let pd_pess = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    if pess_attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(Box::new(kvrpcpb::PrewriteResponse {
                            errors: vec![kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: vec![2u8],
                                    primary_lock: vec![1u8],
                                    lock_version: 200,
                                    lock_ttl: 0,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    pess_checks_hook.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 0,
                        lock_ttl: 0,
                        action: kvrpcpb::Action::TtlExpireRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in pessimistic prewrite test");
            },
        )));
        let res =
            crate::request::PlanBuilder::new(pd_pess, Keyspace::Disable, make_prewrite_req(100))
                .resolve_lock_for_pessimistic_prewrite(
                    Timestamp::from_version(100),
                    Backoff::no_jitter_backoff(2, 100, 5),
                    Keyspace::Disable,
                )
                .retry_multi_region(Backoff::no_jitter_backoff(2, 100, 5))
                .merge(CollectError)
                .extract_error()
                .plan()
                .execute()
                .await;
        assert!(res.is_ok(), "pessimistic prewrite must resolve and retry");
        assert_eq!(pess_checks.load(Ordering::SeqCst), 1);
        assert_eq!(pess_attempts.load(Ordering::SeqCst), 2);

        // 4. Pessimistic prewrite encountering a `SharedLock` wrapper expands `shared_lock_infos`
        //    into member locks and resolves them instead of failing `reject_shared_locks`
        //    (`dulao5/tidb-rs#650`, `prewrite.go:443-467`).
        let pess_shared_attempts = Arc::new(AtomicUsize::new(0));
        let pess_shared_attempts_hook = pess_shared_attempts.clone();
        let pess_shared_rollbacks = Arc::new(AtomicUsize::new(0));
        let pess_shared_rollbacks_hook = pess_shared_rollbacks.clone();
        let pd_pess_shared = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    if pess_shared_attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(Box::new(kvrpcpb::PrewriteResponse {
                            errors: vec![kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: vec![2u8],
                                    lock_type: kvrpcpb::Op::SharedLock as i32,
                                    shared_lock_infos: vec![kvrpcpb::LockInfo {
                                        key: vec![2u8],
                                        primary_lock: vec![1u8],
                                        lock_version: 250,
                                        lock_ttl: 0,
                                        lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(req.lock_ts, 250);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 0,
                        lock_ttl: 0,
                        action: kvrpcpb::Action::TtlExpireRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    assert_eq!(req.start_version, 250);
                    assert_eq!(req.keys, vec![vec![2u8]]);
                    pess_shared_rollbacks_hook.fetch_add(1, Ordering::SeqCst);
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                panic!("unexpected RPC in pessimistic shared-lock prewrite test");
            },
        )));
        let res = crate::request::PlanBuilder::new(
            pd_pess_shared,
            Keyspace::Disable,
            make_prewrite_req(100),
        )
        .resolve_lock_for_pessimistic_prewrite(
            Timestamp::from_version(100),
            Backoff::no_jitter_backoff(2, 100, 5),
            Keyspace::Disable,
        )
        .retry_multi_region(Backoff::no_jitter_backoff(2, 100, 5))
        .merge(CollectError)
        .extract_error()
        .plan()
        .execute()
        .await;
        assert!(
            res.is_ok(),
            "pessimistic prewrite must expand shared-lock wrapper and resolve member"
        );
        assert_eq!(pess_shared_rollbacks.load(Ordering::SeqCst), 1);
        assert_eq!(pess_shared_attempts.load(Ordering::SeqCst), 2);
    }

    // go: client-go integration_tests.TestIsRetryRequestFlagWithRegionError L2
    // Mirrors `client-go/integration_tests/prewrite_test.go:89-147` and
    // `txnkv/transaction/prewrite.go:286-307`:
    // 1. First prewrite attempt sends `is_retry_request = false` and fails with a transient
    //    transport error; second attempt sends `is_retry_request = true` and hits `EpochNotMatch`
    //    splitting `["a", "z"]` across two child regions (`["", "h")` and `["h", "")`); both
    //    re-sharded child prewrites preserve `is_retry_request = true` (`[false, true, true, true]`).
    // 2. A clean first-attempt `EpochNotMatch` split with no prior RPC retry keeps
    //    `is_retry_request = false` on the re-sharded child prewrites (`[false, false, false]`).
    // 3. `ResolveLock` post-lock retries without a prior RPC retry also send `is_retry_request = false`
    //    (`[false, false]`).
    #[tokio::test]
    async fn prewrite_sets_is_retry_request_across_rpc_retry_region_split_and_lock_resolve() {
        use std::any::Any;
        use std::sync::Mutex;

        use crate::mock::MockKvClient;

        let split_left = metapb::Region {
            id: 1,
            start_key: vec![],
            end_key: b"h".to_vec(),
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
        let split_right = metapb::Region {
            id: 2,
            start_key: b"h".to_vec(),
            end_key: vec![],
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![metapb::Peer {
                id: 201,
                store_id: 41,
                ..Default::default()
            }],
            ..Default::default()
        };

        let retry_flags = Arc::new(Mutex::new(Vec::<bool>::new()));
        let retry_flags_hook = retry_flags.clone();
        let attempt = Arc::new(AtomicUsize::new(0));
        let attempt_hook = attempt.clone();
        let left = split_left.clone();
        let right = split_right.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let prewrite = req
                .downcast_ref::<kvrpcpb::PrewriteRequest>()
                .expect("expected PrewriteRequest");
            let flag = prewrite
                .context
                .as_ref()
                .is_some_and(|ctx| ctx.is_retry_request);
            retry_flags_hook.lock().unwrap().push(flag);
            match attempt_hook.fetch_add(1, Ordering::SeqCst) {
                0 => Err(Error::GrpcAPI(tonic::Status::unavailable("transient"))),
                1 => Ok(Box::new(kvrpcpb::PrewriteResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![left.clone(), right.clone()],
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>),
                _ => Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>),
            }
        });
        let pd_client =
            PlanCachePdClient::new(vec![multi_peer_region(1, vec![], vec![], 1, &[41])], kv);

        let req = kvrpcpb::PrewriteRequest {
            mutations: vec![
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::Put as i32,
                    key: b"a".to_vec(),
                    value: b"va".to_vec(),
                    ..Default::default()
                },
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::Put as i32,
                    key: b"z".to_vec(),
                    value: b"vz".to_vec(),
                    ..Default::default()
                },
            ],
            primary_lock: b"a".to_vec(),
            start_version: 100,
            lock_ttl: 3_000,
            ..Default::default()
        };
        crate::request::PlanBuilder::new(pd_client, Keyspace::Disable, req)
            .retry_multi_region(Backoff::no_jitter_backoff(1, 50, 10))
            .merge(CollectError)
            .extract_error()
            .plan()
            .execute()
            .await
            .unwrap();
        assert_eq!(
            *retry_flags.lock().unwrap(),
            vec![false, true, true, true],
            "expected [false, true, true, true] across gRPC retry and region split"
        );

        // Part 2: Clean first-attempt `EpochNotMatch` split with no prior RPC retry keeps
        // `is_retry_request = false` on re-sharded child shards (matching Go `prewrite.go:286-307`).
        let clean_split_flags = Arc::new(Mutex::new(Vec::<bool>::new()));
        let clean_split_flags_hook = clean_split_flags.clone();
        let clean_split_attempts = Arc::new(AtomicUsize::new(0));
        let clean_split_attempts_hook = clean_split_attempts.clone();
        let clean_left = split_left.clone();
        let clean_right = split_right.clone();
        let clean_kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let prewrite = req
                .downcast_ref::<kvrpcpb::PrewriteRequest>()
                .expect("expected PrewriteRequest");
            let flag = prewrite
                .context
                .as_ref()
                .is_some_and(|ctx| ctx.is_retry_request);
            clean_split_flags_hook.lock().unwrap().push(flag);
            if clean_split_attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(Box::new(kvrpcpb::PrewriteResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![clean_left.clone(), clean_right.clone()],
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            } else {
                Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
            }
        });
        let pd_clean_split = PlanCachePdClient::new(
            vec![multi_peer_region(1, vec![], vec![], 1, &[41])],
            clean_kv,
        );
        let req_clean_split = kvrpcpb::PrewriteRequest {
            mutations: vec![
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::Put as i32,
                    key: b"a".to_vec(),
                    value: b"va".to_vec(),
                    ..Default::default()
                },
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::Put as i32,
                    key: b"z".to_vec(),
                    value: b"vz".to_vec(),
                    ..Default::default()
                },
            ],
            primary_lock: b"a".to_vec(),
            start_version: 100,
            lock_ttl: 3_000,
            ..Default::default()
        };
        crate::request::PlanBuilder::new(pd_clean_split, Keyspace::Disable, req_clean_split)
            .retry_multi_region(Backoff::no_jitter_backoff(1, 50, 10))
            .merge(CollectError)
            .extract_error()
            .plan()
            .execute()
            .await
            .unwrap();
        assert_eq!(
            *clean_split_flags.lock().unwrap(),
            vec![false, false, false],
            "expected [false, false, false] on first-attempt EpochNotMatch split without prior RPC retry"
        );

        // Part 3: `ResolveLock` post-lock retry without a prior RPC retry keeps
        // `is_retry_request = false` (matching Go `region_request.go:937-939`).
        let lock_retry_flags = Arc::new(Mutex::new(Vec::<bool>::new()));
        let lock_retry_hook = lock_retry_flags.clone();
        let lock_attempts = Arc::new(AtomicUsize::new(0));
        let lock_attempts_hook = lock_attempts.clone();
        let pd_lock = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(prewrite) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    let flag = prewrite
                        .context
                        .as_ref()
                        .is_some_and(|ctx| ctx.is_retry_request);
                    lock_retry_hook.lock().unwrap().push(flag);
                    if lock_attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(Box::new(kvrpcpb::PrewriteResponse {
                            errors: vec![kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: vec![2u8],
                                    primary_lock: vec![1u8],
                                    lock_version: 50,
                                    lock_ttl: 0,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 0,
                        lock_ttl: 0,
                        action: kvrpcpb::Action::TtlExpireRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in ResolveLock is_retry_request test");
            },
        )));
        let req2 = kvrpcpb::PrewriteRequest {
            mutations: vec![kvrpcpb::Mutation {
                op: kvrpcpb::Op::Put as i32,
                key: vec![2u8],
                value: b"v".to_vec(),
                ..Default::default()
            }],
            primary_lock: vec![2u8],
            start_version: 100,
            lock_ttl: 3_000,
            ..Default::default()
        };
        crate::request::PlanBuilder::new(pd_lock, Keyspace::Disable, req2)
            .resolve_lock_for_optimistic_prewrite(
                Timestamp::from_version(100),
                Backoff::no_jitter_backoff(2, 100, 5),
                Keyspace::Disable,
            )
            .retry_multi_region(Backoff::no_jitter_backoff(2, 100, 5))
            .merge(CollectError)
            .extract_error()
            .plan()
            .execute()
            .await
            .unwrap();
        assert_eq!(
            *lock_retry_flags.lock().unwrap(),
            vec![false, false],
            "expected [false, false] across ResolveLock post-lock retry without prior RPC retry"
        );
    }

    // go: client-go locate.RegionRequestSender.onRegionError L2
    // Replays all 22 region-error classification vectors in
    // `tests/vectors/client_go_v2/region_error.jsonl` generated directly from pinned `client-go`
    // (`c3b50791b9fb`, `internal/locate/region_request.go:1789-2107`).
    #[tokio::test(start_paused = true)]
    async fn govec_replay_region_error_vectors() {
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
            let exp_terminal = v["terminal_error"].as_bool().unwrap();
            let exp_region_invalidated = v["region_cache_invalidated"].as_bool().unwrap();
            let exp_store_closed = v["store_addr_closed"].as_bool().unwrap();
            let exp_second_addr = v["second_attempt_addr"].as_str().unwrap_or("");
            let exp_returned_region_err = v["returned_region_err"].as_bool().unwrap();
            let exp_go_backoff_times: std::collections::BTreeMap<String, u32> = v["backoff_times"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, val)| (k.clone(), val.as_u64().unwrap() as u32))
                .collect();
            replayed += 1;

            let injected = make_err(id);
            let attempts = Arc::new(AtomicUsize::new(0));
            let attempts_hook = attempts.clone();
            let seen_stores = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
            let seen_stores_hook = seen_stores.clone();
            let kv =
                crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
                    let get = req
                        .downcast_ref::<kvrpcpb::GetRequest>()
                        .expect("expected GetRequest");
                    let store_id = get
                        .context
                        .as_ref()
                        .and_then(|c| c.peer.as_ref())
                        .map_or(0, |p| p.store_id);
                    seen_stores_hook.lock().unwrap().push(store_id);
                    if attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(Box::new(kvrpcpb::GetResponse {
                            region_error: Some(Box::new(injected.clone())),
                            ..Default::default()
                        }) as Box<dyn std::any::Any>);
                    }
                    Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"ok".to_vec(),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>)
                });

            let pd_client = PlanCachePdClient::new(
                vec![multi_peer_region(1, vec![], vec![], 1, &[41, 42])],
                kv,
            );
            // Warm region & store caches so `get_region_calls == 1` and both stores are cached.
            let _ = pd_client
                .region_for_key(&b"a".to_vec().into())
                .await
                .unwrap();
            let _ = pd_client.store_labels(41).await.unwrap();
            let _ = pd_client.store_labels(42).await.unwrap();
            assert_eq!(pd_client.retry.get_region_calls.load(Ordering::SeqCst), 1);
            let store_calls_before = pd_client.retry.get_store_calls.load(Ordering::SeqCst);

            let req = kvrpcpb::GetRequest {
                key: b"a".to_vec(),
                version: 100,
                ..Default::default()
            };
            let bo = Backoff::time_budget(20_000).start();
            let start = tokio::time::Instant::now();
            let res = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, req)
                .retry_multi_region(bo.clone())
                .merge(CollectSingle)
                .plan()
                .execute()
                .await;
            let elapsed = start.elapsed();
            let actual_backoff_times: std::collections::BTreeMap<String, u32> = bo
                .backoff_times()
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect();

            if exp_terminal {
                assert!(
                    matches!(res, Err(Error::RegionError(_))),
                    "vector {id}: expected terminal RegionError, got {res:?}"
                );
                assert_eq!(attempts.load(Ordering::SeqCst), 1, "vector {id}: attempts");
                assert_eq!(
                    pd_client.retry.get_region_calls.load(Ordering::SeqCst),
                    1,
                    "vector {id}: terminal error must not invalidate region cache"
                );
                assert_eq!(
                    elapsed,
                    Duration::ZERO,
                    "vector {id}: no backoff on terminal"
                );
                assert!(
                    actual_backoff_times.is_empty(),
                    "vector {id}: terminal error must record no backoff, got {actual_backoff_times:?}"
                );
                continue;
            }

            let resp = res.unwrap_or_else(|e| panic!("vector {id}: expected retry Ok, got {e:?}"));
            assert_eq!(resp.value, b"ok", "vector {id}: value");
            assert_eq!(attempts.load(Ordering::SeqCst), 2, "vector {id}: attempts");

            let reloaded_from_pd = pd_client.retry.get_region_calls.load(Ordering::SeqCst) > 1;
            // Known intentional difference documented in `specs/locate/spec.md` & `specs/retry/spec.md`:
            // In `client-rust` Leader mode, `not_leader_without_hint` invalidates the region cache
            // immediately and reloads from PD (matching `region_request.go:1821` without replicaSelector),
            // whereas `client-go`'s replicaSelector probes peer 102 first.
            if id != "not_leader_without_hint" {
                assert_eq!(
                    reloaded_from_pd, exp_region_invalidated,
                    "vector {id}: region cache invalidation mismatch (reloaded={reloaded_from_pd}, go={exp_region_invalidated})"
                );
            }

            // Store cache invalidation must occur ONLY for `store_not_match`.
            let invalidated_store =
                pd_client.retry.get_store_calls.load(Ordering::SeqCst) > store_calls_before;
            assert_eq!(
                invalidated_store, exp_store_closed,
                "vector {id}: store cache invalidation mismatch (rust={invalidated_store}, go={exp_store_closed})"
            );

            // Assert exact backoff config name, count, and first-step sleep for every vector:
            // - Whenever Go's sender itself records a backoff (`!exp_go_backoff_times.is_empty()`),
            //   `RetryableMultiRegion` must match that exact config name and count.
            // - For caller-retried cache-miss errors (`exp_returned_region_err && exp_go_backoff_times.is_empty()`
            //   except in-place `epoch_not_match_with_current_regions`), Go's caller performs one
            //   `BoRegionMiss` outside `SendReqCtx`; `RetryableMultiRegion` owns that caller retry loop.
            // - `not_leader_with_hint` charges 1 `regionMiss` step without sleeping (0 ms) to bound
            //   hint loops.
            if !exp_go_backoff_times.is_empty() {
                assert_eq!(
                    actual_backoff_times, exp_go_backoff_times,
                    "vector {id}: backoff_times mismatch"
                );
            } else if id == "epoch_not_match_with_current_regions"
                || id == "data_is_not_ready"
                || id == "stale_command"
            {
                assert!(
                    actual_backoff_times.is_empty(),
                    "vector {id}: expected 0 backoffs, got {actual_backoff_times:?}"
                );
                assert_eq!(elapsed, Duration::ZERO, "vector {id}: expected 0ms sleep");
            } else if id == "not_leader_with_hint" {
                assert_eq!(exp_second_addr, "127.0.0.1:20162");
                assert_eq!(*seen_stores.lock().unwrap(), vec![41, 42]);
                assert_eq!(
                    elapsed,
                    Duration::ZERO,
                    "vector {id}: no sleep on leader hint"
                );
                assert_eq!(
                    actual_backoff_times,
                    std::collections::BTreeMap::from([("regionMiss".to_owned(), 1)]),
                    "vector {id}: leader hint charges bounded regionMiss step without sleeping"
                );
            } else {
                assert!(
                    exp_returned_region_err,
                    "vector {id}: unexpected empty Go backoff_times without returned_region_err"
                );
                assert_eq!(
                    actual_backoff_times,
                    std::collections::BTreeMap::from([("regionMiss".to_owned(), 1)]),
                    "vector {id}: caller-retried cache miss must use BoRegionMiss"
                );
                assert_eq!(
                    elapsed,
                    Duration::from_millis(2),
                    "vector {id}: regionMiss first sleep"
                );
            }

            // Verify first-step sleep matches each dedicated client-go curve.
            match id {
                "disk_full" => assert_eq!(elapsed, Duration::from_millis(500), "vector {id}"),
                "max_timestamp_not_synced"
                | "read_index_not_ready"
                | "proposal_in_merging_mode"
                | "region_not_initialized"
                | "not_leader_without_hint" => {
                    assert_eq!(elapsed, Duration::from_millis(2), "vector {id}");
                }
                "recovery_in_progress" => assert!(
                    (Duration::from_millis(50)..Duration::from_millis(100)).contains(&elapsed),
                    "vector {id}: expected EqualJitter(100ms) in [50ms, 100ms), got {elapsed:?}"
                ),
                "is_witness" => assert!(
                    (Duration::from_millis(500)..Duration::from_millis(1000)).contains(&elapsed),
                    "vector {id}: expected EqualJitter(1000ms) in [500ms, 1000ms), got {elapsed:?}"
                ),
                "server_is_busy_zero_wait" | "server_is_busy_with_wait" => assert!(
                    (Duration::from_millis(1000)..Duration::from_millis(2000)).contains(&elapsed),
                    "vector {id}: expected EqualJitter(2000ms) in [1000ms, 2000ms), got {elapsed:?}"
                ),
                _ => {}
            }
        }
        assert_eq!(
            replayed, 22,
            "expected all 22 region_error vectors to replay"
        );
    }

    // go: client-go locate.replicaSelector.onDataIsNotReady L2
    // Persistent `DataIsNotReady` must stay bounded by `ReplicaSelector` + backoff budget
    // instead of spinning in a 0 ms infinite loop on both `RetryableMultiRegion` and `KVScanner`.
    #[tokio::test(start_paused = true)]
    async fn persistent_data_is_not_ready_terminates_cleanly() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = attempts.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
            attempts_hook.fetch_add(1, Ordering::SeqCst);
            let err = errorpb::Error {
                data_is_not_ready: Some(errorpb::DataIsNotReady {
                    region_id: 1,
                    peer_id: 101,
                    safe_ts: 10,
                }),
                ..Default::default()
            };
            if req.is::<kvrpcpb::GetRequest>() {
                return Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(err)),
                    ..Default::default()
                }) as Box<dyn std::any::Any>);
            }
            if req.is::<kvrpcpb::ScanRequest>() {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(err)),
                    ..Default::default()
                }) as Box<dyn std::any::Any>);
            }
            panic!("unexpected request in persistent_data_is_not_ready_terminates_cleanly");
        });
        let pd_client =
            PlanCachePdClient::new(vec![multi_peer_region(1, vec![], vec![], 1, &[41, 42])], kv);

        // 1. PlanBuilder::retry_multi_region terminates cleanly when budget exhausts.
        let req = kvrpcpb::GetRequest {
            key: b"a".to_vec(),
            version: 100,
            ..Default::default()
        };
        let err = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, req)
            .retry_multi_region(Backoff::time_budget(20).start())
            .merge(CollectSingle)
            .plan()
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::BackoffExhausted {
                    kind: BackoffType::RegionMiss,
                    ref last,
                } if matches!(**last, Error::RegionError(ref re) if re.data_is_not_ready.is_some())
            ),
            "expected BackoffExhausted(RegionMiss, DataIsNotReady), got {err:?}"
        );
        let plan_attempts = attempts.swap(0, Ordering::SeqCst);
        assert!(
            (10..=100).contains(&plan_attempts),
            "expected bounded retry count, got {plan_attempts}"
        );

        // 2. KVScanner terminates cleanly when budget exhausts.
        let txn = crate::Transaction::new(
            crate::Timestamp::from_version(100),
            pd_client,
            crate::TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    Backoff::time_budget(20),
                    Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (b"a".to_vec()..b"z".to_vec()).into(),
            crate::ScanOptions::default(),
        );
        let scan_err = scanner.next().await.unwrap_err();
        assert!(
            matches!(
                scan_err,
                Error::BackoffExhausted {
                    kind: BackoffType::RegionMiss,
                    ref last,
                } if matches!(**last, Error::RegionError(ref re) if re.epoch_not_match.is_some())
            ),
            "expected scanner BackoffExhausted(RegionMiss, fake EpochNotMatch), got {scan_err:?}"
        );
        let scan_attempts = attempts.load(Ordering::SeqCst);
        assert!(
            (10..=100).contains(&scan_attempts),
            "expected bounded scanner retry count, got {scan_attempts}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_stale_command_retries_in_place_and_terminates_cleanly() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = attempts.clone();
        let kv = crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
            attempts_hook.fetch_add(1, Ordering::SeqCst);
            let region_error = Some(errorpb::Error {
                stale_command: Some(errorpb::StaleCommand {}),
                ..Default::default()
            });
            if req.is::<kvrpcpb::GetRequest>() {
                return Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: region_error.map(Box::new),
                    ..Default::default()
                }) as Box<dyn std::any::Any>);
            }
            if req.is::<kvrpcpb::ScanRequest>() {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: region_error.map(Box::new),
                    ..Default::default()
                }) as Box<dyn std::any::Any>);
            }
            panic!("unexpected request in persistent_stale_command_retries_in_place_and_terminates_cleanly");
        });
        let pd_client =
            PlanCachePdClient::new(vec![multi_peer_region(1, vec![], vec![], 1, &[41, 42])], kv);

        // 1. RetryableMultiRegion exhausts cleanly after bounded in-place leader retries.
        let req = kvrpcpb::GetRequest {
            key: b"a".to_vec(),
            version: 100,
            ..Default::default()
        };
        let err = crate::request::PlanBuilder::new(pd_client.clone(), Keyspace::Disable, req)
            .retry_multi_region(Backoff::time_budget(20).start())
            .merge(CollectSingle)
            .plan()
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::BackoffExhausted {
                    kind: BackoffType::RegionMiss,
                    ref last,
                } if matches!(**last, Error::RegionError(ref re) if re.stale_command.is_some())
            ),
            "expected BackoffExhausted(RegionMiss, StaleCommand), got {err:?}"
        );
        let plan_attempts = attempts.swap(0, Ordering::SeqCst);
        assert!(
            (10..=100).contains(&plan_attempts),
            "expected bounded retry count, got {plan_attempts}"
        );

        // 2. KVScanner exhausts cleanly after bounded in-place leader retries.
        let txn = crate::Transaction::new(
            crate::Timestamp::from_version(100),
            pd_client,
            crate::TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    Backoff::time_budget(20),
                    Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (b"a".to_vec()..b"z".to_vec()).into(),
            crate::ScanOptions::default(),
        );
        let scan_err = scanner.next().await.unwrap_err();
        assert!(
            matches!(
                scan_err,
                Error::BackoffExhausted {
                    kind: BackoffType::RegionMiss,
                    ref last,
                } if matches!(**last, Error::RegionError(ref re) if re.epoch_not_match.is_some())
            ),
            "expected scanner BackoffExhausted(RegionMiss, fake EpochNotMatch), got {scan_err:?}"
        );
        let scan_attempts = attempts.load(Ordering::SeqCst);
        assert!(
            (10..=100).contains(&scan_attempts),
            "expected bounded scanner retry count, got {scan_attempts}"
        );
    }

    // go: client-go locate.isLeaderCandidate L2
    // Verify `record_attempt_duration` is wired in both `RetryableMultiRegion` and `KVScanner`:
    // when each leader `StaleCommand` RPC takes 30 s, the 50 s `MAX_REPLICA_ATTEMPT_TIME` cap
    // exhausts the leader after 2 attempts (< MAX_REPLICA_ATTEMPT = 10) and fails over to the
    // follower voter on attempt 3.
    #[tokio::test(start_paused = true)]
    async fn stale_command_abandons_leader_after_max_attempt_time_in_plan_and_scanner() {
        #[derive(Clone)]
        struct SlowStaleCommandKvClient {
            seen_stores: Arc<std::sync::Mutex<Vec<StoreId>>>,
        }

        #[async_trait]
        impl crate::store::KvClient for SlowStaleCommandKvClient {
            async fn dispatch(
                &self,
                req: &dyn crate::store::Request,
            ) -> Result<Box<dyn std::any::Any>> {
                let (is_get, store_id) = {
                    let any = req.as_any();
                    if let Some(get) = any.downcast_ref::<kvrpcpb::GetRequest>() {
                        (
                            true,
                            get.context
                                .as_ref()
                                .and_then(|c| c.peer.as_ref())
                                .map_or(0, |p| p.store_id),
                        )
                    } else if let Some(scan) = any.downcast_ref::<kvrpcpb::ScanRequest>() {
                        (
                            false,
                            scan.context
                                .as_ref()
                                .and_then(|c| c.peer.as_ref())
                                .map_or(0, |p| p.store_id),
                        )
                    } else {
                        panic!("unexpected request in SlowStaleCommandKvClient");
                    }
                };
                self.seen_stores.lock().unwrap().push(store_id);

                if store_id == 41 {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    let region_error = Some(errorpb::Error {
                        stale_command: Some(errorpb::StaleCommand {}),
                        ..Default::default()
                    });
                    if is_get {
                        return Ok(Box::new(kvrpcpb::GetResponse {
                            region_error: region_error.map(Box::new),
                            ..Default::default()
                        }) as Box<dyn std::any::Any>);
                    }
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        region_error: region_error.map(Box::new),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }

                if is_get {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"ok".to_vec(),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: b"a".to_vec(),
                        value: b"ok".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn std::any::Any>)
            }
        }

        // 1. RetryableMultiRegion: 2 × 30 s = 60 s >= 50 s exhausts leader 41 -> failover to 42.
        let plan_stores = Arc::new(std::sync::Mutex::new(Vec::new()));
        let pd_plan = PlanCachePdClient::with_kv(
            vec![multi_peer_region(1, vec![], vec![], 1, &[41, 42])],
            SlowStaleCommandKvClient {
                seen_stores: plan_stores.clone(),
            },
        );
        let req = kvrpcpb::GetRequest {
            key: b"a".to_vec(),
            version: 100,
            ..Default::default()
        };
        let resp = crate::request::PlanBuilder::new(pd_plan, Keyspace::Disable, req)
            .retry_multi_region(Backoff::time_budget(20_000).start())
            .merge(CollectSingle)
            .plan()
            .execute()
            .await
            .unwrap();
        assert_eq!(resp.value, b"ok");
        assert_eq!(
            *plan_stores.lock().unwrap(),
            vec![41, 41, 42],
            "plan must abandon leader 41 after 2 × 30 s (>= 50 s) instead of 10 attempts"
        );

        // 2. KVScanner: same 2 × 30 s leader exhaustion -> failover to voter 42.
        let scan_stores = Arc::new(std::sync::Mutex::new(Vec::new()));
        let pd_scan = PlanCachePdClient::with_kv(
            vec![multi_peer_region(1, vec![], vec![], 1, &[41, 42])],
            SlowStaleCommandKvClient {
                seen_stores: scan_stores.clone(),
            },
        );
        let txn = crate::Transaction::new(
            crate::Timestamp::from_version(100),
            pd_scan,
            crate::TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    Backoff::time_budget(20_000),
                    Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (b"a".to_vec()..b"z".to_vec()).into(),
            crate::ScanOptions::default(),
        );
        let pair = scanner.next().await.unwrap().unwrap();
        assert_eq!(pair.value(), b"ok");
        assert_eq!(
            *scan_stores.lock().unwrap(),
            vec![41, 41, 42],
            "scanner must abandon leader 41 after 2 × 30 s (>= 50 s) instead of 10 attempts"
        );
    }

    /// A snapshot read, which does not go through the plans.
    fn snapshot_at_100<PdC: PdClient>(pd: Arc<PdC>) -> crate::Transaction<PdC> {
        crate::Transaction::new(
            crate::Timestamp::from_version(100),
            pd,
            crate::TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        )
    }

    #[tokio::test]
    async fn first_attempt_of_a_batch_get_runs_on_the_calling_task() {
        #[derive(Clone)]
        struct ExecDetailsCheckingKvClient {
            seen_scopes: Arc<AtomicUsize>,
            caller: Option<tokio::task::Id>,
            /// Every region is asked before the first one answers.
            all_sent: Arc<tokio::sync::Barrier>,
        }

        #[async_trait]
        impl KvClient for ExecDetailsCheckingKvClient {
            async fn dispatch(
                &self,
                _req: &dyn crate::store::Request,
            ) -> Result<Box<dyn std::any::Any>> {
                let _guard = crate::util::exec_details::KvWaitGuard::new();
                if crate::current_exec_details().is_some() {
                    self.seen_scopes.fetch_add(1, Ordering::SeqCst);
                }
                assert_eq!(tokio::task::try_id(), self.caller);
                self.all_sent.wait().await;
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(Box::new(kvrpcpb::BatchGetResponse::default()) as Box<dyn std::any::Any>)
            }
        }

        let seen_scopes = Arc::new(AtomicUsize::new(0));
        let pd = PlanCachePdClient::with_kv(
            vec![
                multi_peer_region(1, vec![], b"m".to_vec(), 1, &[41]),
                multi_peer_region(2, b"m".to_vec(), vec![], 1, &[42]),
            ],
            ExecDetailsCheckingKvClient {
                seen_scopes: Arc::clone(&seen_scopes),
                caller: tokio::task::try_id(),
                all_sent: Arc::new(tokio::sync::Barrier::new(2)),
            },
        );
        let details = Arc::new(crate::ExecDetails::default());
        crate::with_exec_details(Arc::clone(&details), async {
            let pairs = snapshot_at_100(pd)
                .batch_get(vec![b"a".to_vec(), b"z".to_vec()])
                .await
                .unwrap();
            assert_eq!(pairs.count(), 0);
        })
        .await;

        assert_eq!(
            seen_scopes.load(Ordering::SeqCst),
            2,
            "every shard sees the task-local ExecDetails of the caller"
        );
        assert!(
            details.snapshot().wait_kv_resp_duration >= 8_000_000,
            "expected >= 8ms total wait across 2 x 5ms shards, got {:?}",
            details.snapshot()
        );
    }

    /// The regions of a write are worked on by tasks of their own.
    #[tokio::test]
    async fn first_attempt_of_a_write_spawns_a_task_per_region() {
        let tasks = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = tasks.clone();
        let client =
            crate::mock::MockKvClient::with_dispatch_hook(move |req: &dyn std::any::Any| {
                assert!(req.is::<kvrpcpb::CommitRequest>());
                seen.lock().unwrap().push(tokio::task::try_id());
                Ok(Box::new(kvrpcpb::CommitResponse::default()) as Box<dyn std::any::Any>)
            });
        let pd = PlanCachePdClient::with_kv(
            vec![
                multi_peer_region(1, vec![], b"m".to_vec(), 1, &[41]),
                multi_peer_region(2, b"m".to_vec(), vec![], 1, &[42]),
            ],
            client,
        );
        let commit = kvrpcpb::CommitRequest {
            keys: vec![b"a".to_vec(), b"z".to_vec()],
            start_version: 100,
            commit_version: 101,
            ..Default::default()
        };
        crate::request::PlanBuilder::new(pd, Keyspace::Disable, commit)
            .retry_multi_region(Backoff::no_backoff())
            .plan()
            .execute()
            .await
            .unwrap();
        let tasks = tasks.lock().unwrap();
        assert_eq!(tasks.len(), 2);
        assert!(!tasks.contains(&tokio::task::try_id()), "{tasks:?}");
        assert_ne!(tasks[0], tasks[1]);
    }

    /// More regions than `MULTI_REGION_CONCURRENCY`: a batch get asks them all at once.
    #[tokio::test]
    async fn batch_get_has_no_limit_of_regions_in_flight() {
        const REGIONS: usize = MULTI_REGION_CONCURRENCY * 2;

        #[derive(Clone)]
        struct AllAtOnce(Arc<tokio::sync::Barrier>);

        #[async_trait]
        impl KvClient for AllAtOnce {
            async fn dispatch(
                &self,
                _req: &dyn crate::store::Request,
            ) -> Result<Box<dyn std::any::Any>> {
                // Passes only when every region's request is in flight.
                self.0.wait().await;
                Ok(Box::new(kvrpcpb::BatchGetResponse::default()) as Box<dyn std::any::Any>)
            }
        }

        let bound = |i: usize| match i {
            0 | REGIONS => vec![],
            i => vec![i as u8],
        };
        let regions = (0..REGIONS)
            .map(|i| multi_peer_region(i as u64 + 1, bound(i), bound(i + 1), 1, &[41]))
            .collect();
        let pd = PlanCachePdClient::with_kv(
            regions,
            AllAtOnce(Arc::new(tokio::sync::Barrier::new(REGIONS))),
        );
        let mut snapshot = snapshot_at_100(pd);
        let read = snapshot.batch_get((0..REGIONS).map(|i| vec![i as u8, 1]));
        let pairs = tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .expect("every region is asked before the first one answers")
            .unwrap();
        assert_eq!(pairs.count(), 0);
    }

    #[tokio::test]
    async fn test_prewrite_wru_scales_by_region_replica_number() {
        use crate::proto::meta_storagepb;
        use crate::proto::resource_manager;

        struct StaticRgProvider;
        #[async_trait]
        impl crate::ResourceGroupProvider for StaticRgProvider {
            async fn get_resource_group(
                &self,
                name: &str,
            ) -> Result<Option<resource_manager::ResourceGroup>> {
                Ok(
                    (name == "default").then(|| resource_manager::ResourceGroup {
                        priority: 8,
                        ..crate::resource_control::unlimited_group("default")
                    }),
                )
            }
            async fn meta_storage_get(
                &self,
                _key: Vec<u8>,
                _prefix: bool,
            ) -> Result<meta_storagepb::GetResponse> {
                Ok(meta_storagepb::GetResponse::default())
            }
            async fn meta_storage_watch(
                &self,
                _key: Vec<u8>,
                _prefix: bool,
                _start_revision: i64,
                _prev_kv: bool,
            ) -> Result<crate::MetaStorageWatchStream> {
                unreachable!()
            }

            async fn acquire_token_buckets(
                &self,
                _request: resource_manager::TokenBucketsRequest,
            ) -> Result<Vec<resource_manager::TokenBucketResponse>> {
                Ok(Vec::new())
            }
        }

        #[derive(Clone)]
        struct PrewriteOkKvClient;
        #[async_trait]
        impl KvClient for PrewriteOkKvClient {
            async fn dispatch(
                &self,
                _req: &dyn crate::store::Request,
            ) -> Result<Box<dyn std::any::Any>> {
                Ok(Box::new(kvrpcpb::PrewriteResponse::default()) as Box<dyn std::any::Any>)
            }
        }

        let ctl = crate::ResourceGroupController::load_with_provider(Arc::new(StaticRgProvider))
            .await
            .unwrap();
        ctl.set_enabled(true);

        // 3 Voter peers on region 1 (store IDs 41, 42, 43).
        let region_3_peers = multi_peer_region(1, vec![], vec![], 1, &[41, 42, 43]);
        let pd = PlanCachePdClient::with_kv_and_rc(
            vec![region_3_peers],
            PrewriteOkKvClient,
            Some(Arc::clone(&ctl)),
        );

        let req = kvrpcpb::PrewriteRequest {
            context: Some(kvrpcpb::Context {
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "default".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            mutations: vec![kvrpcpb::Mutation {
                op: kvrpcpb::Op::Put.into(),
                key: b"key1".to_vec(),
                value: vec![b'x'; 2048],
                ..Default::default()
            }],
            primary_lock: b"key1".to_vec(),
            start_version: 10,
            ..Default::default()
        };
        let write_bytes = (4 + 2048 + 4) as u64;

        let ru = Arc::new(crate::RuDetails::new());
        crate::with_ru_details(Arc::clone(&ru), async {
            crate::request::PlanBuilder::new(pd, Keyspace::Disable, req)
                .retry_multi_region(Backoff::no_backoff())
                .merge(CollectError)
                .plan()
                .execute()
                .await
                .unwrap()
        })
        .await;

        let calc = crate::KvCalculator::new(crate::RequestUnitConfig::default());
        let expected_1 = calc.before_kv_request(true, write_bytes, 1).wru;
        let expected_3 = calc.before_kv_request(true, write_bytes, 3).wru;
        let snap = ru.snapshot();
        assert!(
            (snap.wru - expected_3).abs() < 1e-9,
            "3-peer region WRU must be 3x single-replica: got {}, expected {} (1x={})",
            snap.wru,
            expected_3,
            expected_1
        );
        assert!((snap.wru - 3.0 * expected_1).abs() < 1e-9);
        assert_eq!(snap.kv_write_rpc_count, 1);
    }

    #[tokio::test]
    async fn test_multi_region_batch_get_accumulates_ru_details_across_shards() {
        use crate::proto::meta_storagepb;
        use crate::proto::resource_manager;

        struct StaticRgProvider;
        #[async_trait]
        impl crate::ResourceGroupProvider for StaticRgProvider {
            async fn get_resource_group(
                &self,
                name: &str,
            ) -> Result<Option<resource_manager::ResourceGroup>> {
                Ok(
                    (name == "default").then(|| resource_manager::ResourceGroup {
                        priority: 8,
                        ..crate::resource_control::unlimited_group("default")
                    }),
                )
            }
            async fn meta_storage_get(
                &self,
                _key: Vec<u8>,
                _prefix: bool,
            ) -> Result<meta_storagepb::GetResponse> {
                Ok(meta_storagepb::GetResponse::default())
            }
            async fn meta_storage_watch(
                &self,
                _key: Vec<u8>,
                _prefix: bool,
                _start_revision: i64,
                _prev_kv: bool,
            ) -> Result<crate::MetaStorageWatchStream> {
                unreachable!()
            }

            async fn acquire_token_buckets(
                &self,
                _request: resource_manager::TokenBucketsRequest,
            ) -> Result<Vec<resource_manager::TokenBucketResponse>> {
                Ok(Vec::new())
            }
        }

        #[derive(Clone)]
        struct RuBatchGetKvClient;
        #[async_trait]
        impl KvClient for RuBatchGetKvClient {
            async fn dispatch(
                &self,
                _req: &dyn crate::store::Request,
            ) -> Result<Box<dyn std::any::Any>> {
                Ok(Box::new(kvrpcpb::BatchGetResponse {
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                            process_wall_time_ns: 3_000_000, // 3ms -> 1.0 RU
                            ..Default::default()
                        }),
                        scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                            processed_versions_size: 65_536, // 64KiB -> 1.0 RU
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn std::any::Any>)
            }
        }

        let ctl = crate::ResourceGroupController::load_with_provider(Arc::new(StaticRgProvider))
            .await
            .unwrap();
        ctl.set_enabled(true);

        let pd = PlanCachePdClient::with_kv_and_rc(
            vec![
                multi_peer_region(1, vec![], b"m".to_vec(), 1, &[41]),
                multi_peer_region(2, b"m".to_vec(), vec![], 1, &[42]),
            ],
            RuBatchGetKvClient,
            Some(Arc::clone(&ctl)),
        );
        let req = kvrpcpb::BatchGetRequest {
            context: Some(kvrpcpb::Context {
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "default".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            keys: vec![b"a".to_vec(), b"z".to_vec()],
            version: 100,
            ..Default::default()
        };

        let ru = Arc::new(crate::RuDetails::new());
        crate::with_ru_details(Arc::clone(&ru), async {
            crate::request::PlanBuilder::new(pd, Keyspace::Disable, req)
                .retry_multi_region(Backoff::no_backoff())
                .merge(CollectError)
                .plan()
                .execute()
                .await
                .unwrap()
        })
        .await;

        let calc = crate::KvCalculator::new(crate::RequestUnitConfig::default());
        let per_shard_before = calc.before_kv_request(false, 0, 1).rru;
        let per_shard_after = calc
            .after_kv_request(false, 65_536, Duration::from_millis(3))
            .rru;
        let expected_rru = 2.0 * (per_shard_before + per_shard_after);
        let snap = ru.snapshot();
        assert_eq!(snap.kv_read_rpc_count, 2);
        assert_eq!(snap.read_bytes, 2 * 65_536);
        assert_eq!(snap.kv_cpu, Duration::from_millis(6));
        assert!(
            (snap.rru - expected_rru).abs() < 1e-9,
            "2-region BatchGet RRU mismatch: got {}, expected {}",
            snap.rru,
            expected_rru
        );
    }

    #[tokio::test]
    async fn snapshot_reads_record_get_and_batch_get_time_detail() {
        #[derive(Clone)]
        struct TimeDetailKvClient {
            get_attempts: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl KvClient for TimeDetailKvClient {
            async fn dispatch(
                &self,
                req: &dyn crate::store::Request,
            ) -> Result<Box<dyn std::any::Any>> {
                if req.as_any().is::<kvrpcpb::GetRequest>() {
                    let attempt = self.get_attempts.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        // Region error attempt must NOT be accumulated into time_detail.
                        return Ok(Box::new(kvrpcpb::GetResponse {
                            region_error: Some(Box::new(errorpb::Error {
                                not_leader: Some(errorpb::NotLeader {
                                    region_id: 1,
                                    leader: None,
                                }),
                                ..Default::default()
                            })),
                            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                    process_wall_time_ns: 999_999,
                                    ..Default::default()
                                }),
                                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                                    processed_versions: 99,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }) as Box<dyn std::any::Any>);
                    }
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"val".to_vec(),
                        exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                wait_wall_time_ns: 1_000,
                                process_wall_time_ns: 2_000,
                                process_suspend_wall_time_ns: 3_000,
                                kv_read_wall_time_ns: 4_000,
                                total_rpc_wall_time_ns: 5_000,
                                ..Default::default()
                            }),
                            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                                processed_versions: 1,
                                processed_versions_size: 41,
                                total_versions: 1,
                                rocksdb_block_cache_hit_count: 2,
                                get_snapshot_nanos: 15_700,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                if let Some(bg) = req.as_any().downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let is_first_region = bg.keys.iter().any(|k| k.as_slice() < &b"m"[..]);
                    let exec_details_v2 = if is_first_region {
                        Some(kvrpcpb::ExecDetailsV2 {
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                wait_wall_time_ns: 100,
                                process_wall_time_ns: 250,
                                process_suspend_wall_time_ns: 50,
                                kv_read_wall_time_ns: 200,
                                total_rpc_wall_time_ns: 400,
                                ..Default::default()
                            }),
                            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                                processed_versions: 1,
                                processed_versions_size: 40,
                                total_versions: 1,
                                rocksdb_block_cache_hit_count: 2,
                                get_snapshot_nanos: 10_000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })
                    } else {
                        // Exercise v1 fallback on the second concurrent shard.
                        Some(kvrpcpb::ExecDetailsV2 {
                            time_detail: Some(kvrpcpb::TimeDetail {
                                wait_wall_time_ms: 1,
                                process_wall_time_ms: 2,
                                kv_read_wall_time_ms: 3,
                                total_rpc_wall_time_ns: 4_000_000,
                            }),
                            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                                processed_versions: 2,
                                processed_versions_size: 82,
                                total_versions: 2,
                                rocksdb_block_cache_hit_count: 3,
                                get_snapshot_nanos: 5_000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })
                    };
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs: bg
                            .keys
                            .iter()
                            .map(|k| kvrpcpb::KvPair {
                                key: k.clone(),
                                value: b"ok".to_vec(),
                                ..Default::default()
                            })
                            .collect(),
                        exec_details_v2: exec_details_v2.map(Box::new),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                panic!("unexpected request {}", req.label());
            }
        }

        let get_attempts = Arc::new(AtomicUsize::new(0));
        let pd = PlanCachePdClient::with_kv(
            vec![
                multi_peer_region(1, vec![], b"m".to_vec(), 1, &[41]),
                multi_peer_region(2, b"m".to_vec(), vec![], 1, &[42]),
            ],
            TimeDetailKvClient {
                get_attempts: Arc::clone(&get_attempts),
            },
        );

        // 1. Single-region Get with 1 NotLeader retry -> only successful response counted in
        //    its opt-in SnapshotRuntimeStats (and NOT in task-local ExecDetails).
        let get_stats = Arc::new(crate::SnapshotRuntimeStats::new());
        let exec_details = Arc::new(crate::ExecDetails::default());
        let val = crate::with_exec_details(Arc::clone(&exec_details), async {
            let mut snapshot = snapshot_at_100(pd.clone());
            snapshot.set_runtime_stats(Some(Arc::clone(&get_stats)));
            snapshot.get(b"a".to_vec()).await.unwrap()
        })
        .await;
        assert_eq!(val, Some(b"val".to_vec()));
        assert_eq!(get_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(
            get_stats.time_detail(),
            crate::TimeDetailSnapshot {
                process_time: 2_000,
                suspend_time: 3_000,
                wait_time: 1_000,
                kv_read_wall_time: 4_000,
                total_rpc_wall_time: 5_000,
            }
        );
        assert_eq!(
            get_stats.scan_detail(),
            crate::ScanDetailSnapshot {
                total_keys: 1,
                processed_keys: 1,
                processed_keys_size: 41,
                rocksdb_block_cache_hit_count: 2,
                get_snapshot_duration: 15_700,
                ..Default::default()
            }
        );
        let get_rpc = get_stats.rpc_stats();
        assert_eq!(get_rpc.rpc_stats.len(), 1);
        assert_eq!(get_rpc.rpc_stats[0].cmd, "Get");
        assert_eq!(get_rpc.rpc_stats[0].count, 2);
        assert_eq!(get_rpc.err_stats.get("not_leader"), Some(&1));

        // 2. Multi-region BatchGet across 2 concurrent shards (v2 + v1 fallback) -> summed into
        //    its own SnapshotRuntimeStats without touching `get_stats`.
        let bg_stats = Arc::new(crate::SnapshotRuntimeStats::new());
        let pairs = crate::with_exec_details(Arc::clone(&exec_details), async {
            let mut snapshot = snapshot_at_100(pd.clone());
            snapshot.set_runtime_stats(Some(Arc::clone(&bg_stats)));
            let keys = vec![b"a".to_vec(), b"z".to_vec()];
            snapshot.batch_get(keys).await.unwrap().collect::<Vec<_>>()
        })
        .await;
        assert_eq!(pairs.len(), 2);
        assert_eq!(
            bg_stats.time_detail(),
            crate::TimeDetailSnapshot {
                process_time: 2_000_250,
                suspend_time: 50,
                wait_time: 1_000_100,
                kv_read_wall_time: 3_000_200,
                total_rpc_wall_time: 4_000_400,
            }
        );
        assert_eq!(
            bg_stats.scan_detail(),
            crate::ScanDetailSnapshot {
                total_keys: 3,
                processed_keys: 3,
                processed_keys_size: 122,
                rocksdb_block_cache_hit_count: 5,
                get_snapshot_duration: 15_000,
                ..Default::default()
            }
        );
        let bg_rpc = bg_stats.rpc_stats();
        assert_eq!(bg_rpc.rpc_stats.len(), 1);
        assert_eq!(bg_rpc.rpc_stats[0].cmd, "BatchGet");
        assert_eq!(bg_rpc.rpc_stats[0].count, 2);
        assert!(bg_rpc.err_stats.is_empty());
        // Earlier snapshot's stats remained isolated.
        assert_eq!(get_stats.time_detail().process_time, 2_000);
        assert_eq!(get_stats.scan_detail().processed_keys, 1);

        // 3. Opt-in: a Get without stats does not touch any existing ones.
        let val2 = snapshot_at_100(pd).get(b"a".to_vec()).await.unwrap();
        assert_eq!(val2, Some(b"val".to_vec()));
        assert_eq!(get_stats.time_detail().process_time, 2_000);
        assert_eq!(bg_stats.time_detail().process_time, 2_000_250);
    }

    #[tokio::test]
    async fn store_limit_get_rejects_without_retry_or_invalidation_and_handles_dynamic_resize_and_cancel(
    ) {
        use std::any::Any;
        use std::sync::atomic::AtomicBool;

        use crate::mock::MockKvClient;

        struct GateGetClient {
            block: AtomicBool,
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
            dispatches: AtomicUsize,
        }

        #[async_trait]
        impl crate::store::KvClient for GateGetClient {
            async fn dispatch(&self, req: &dyn crate::store::Request) -> Result<Box<dyn Any>> {
                self.dispatches.fetch_add(1, Ordering::SeqCst);
                if self.block.load(Ordering::Acquire) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                if req.as_any().is::<kvrpcpb::GetRequest>() {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"ok".to_vec(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(bg) = req.as_any().downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs: bg
                            .keys
                            .iter()
                            .map(|k| kvrpcpb::KvPair {
                                key: k.clone(),
                                value: b"ok".to_vec(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request {}", req.label());
            }
        }

        let kv = Arc::new(GateGetClient {
            block: AtomicBool::new(true),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            dispatches: AtomicUsize::new(0),
        });
        let kv_hook = Arc::clone(&kv);
        let invalidations = Arc::new(AtomicUsize::new(0));
        let inv_hook = Arc::clone(&invalidations);
        let r1 = multi_peer_region(101, vec![], b"m".to_vec(), 1, &[1, 2, 3]);
        let r2 = multi_peer_region(102, b"m".to_vec(), vec![], 1, &[1, 2, 3]);
        let r1_for_key = r1.clone();
        let r2_for_key = r2.clone();

        let pd = Arc::new(
            MockPdClient::new(MockKvClient::default())
                .with_store_limit(1)
                .with_region_for_key_hook(move |k| {
                    let bytes: &[u8] = k.as_ref();
                    if bytes < b"m".as_slice() {
                        Ok(r1_for_key.clone())
                    } else {
                        Ok(r2_for_key.clone())
                    }
                })
                .with_invalidate_region_hook(move |_| {
                    inv_hook.fetch_add(1, Ordering::SeqCst);
                })
                .with_map_region_to_store_hook(move |r| {
                    let sid = r.leader.as_ref().map_or(1, |p| p.store_id);
                    Ok(
                        crate::store::RegionStore::new(r, Arc::clone(&kv_hook) as _).with_store(
                            Arc::new(metapb::Store {
                                id: sid,
                                address: format!("10.0.2.{sid}:20160"),
                                ..Default::default()
                            }),
                        ),
                    )
                }),
        );

        let run_get = |pd: Arc<MockPdClient>, key: &[u8]| {
            let key = key.to_vec();
            async move {
                let req = kvrpcpb::GetRequest {
                    key,
                    version: 100,
                    ..Default::default()
                };
                crate::request::PlanBuilder::new(pd, Keyspace::Disable, req)
                    .retry_multi_region(Backoff::time_budget(5_000))
                    .merge(CollectSingle)
                    .post_process_default()
                    .plan()
                    .execute()
                    .await
            }
        };

        // 1. First Get holds store 1's single slot; second Get fails fast with TokenLimit without
        //    retrying, failing over to peers 2/3, or invalidating the region cache.
        let mut h1 = tokio::spawn(run_get(Arc::clone(&pd), b"a"));
        kv.entered.notified().await;
        assert_eq!(pd.store_limit_inflight(1), 1);

        let err = run_get(Arc::clone(&pd), b"a").await.unwrap_err();
        assert!(matches!(err, Error::TokenLimit { store_id: 1 }), "{err:?}");
        assert_eq!(kv.dispatches.load(Ordering::SeqCst), 1);
        assert_eq!(invalidations.load(Ordering::SeqCst), 0);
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
                            .any(|l| l.get_name() == "address" && l.get_value() == "10.0.2.1:20160")
                            && m.get_label()
                                .iter()
                                .any(|l| l.get_name() == "store" && l.get_value() == "1")
                    })
                });
            assert!(
                hit.is_some_and(|m| m.get_counter().get_value() >= 1.0),
                "expected tidb_tikvclient_get_store_limit_token_error{{address=\"10.0.2.1:20160\",store=\"1\"}}"
            );
        }

        // 2. Disable limit (1 -> 0) while h1 is in flight: new requests pass with no guard;
        //    cancelling h1 releases its slot so re-enabling starts cleanly at 0.
        pd.set_store_limit(0);
        kv.block.store(false, Ordering::Release);
        assert_eq!(
            run_get(Arc::clone(&pd), b"a").await.unwrap(),
            Some(b"ok".to_vec())
        );
        assert_eq!(pd.store_limit_inflight(1), 1);
        h1.abort();
        let _ = (&mut h1).await;
        assert_eq!(pd.store_limit_inflight(1), 0);

        // 3. Re-enable limit = 1 and fan out a 2-region BatchGet to the same store 1 while
        //    blocking: shard 1 holds the single slot so shard 2 fails fast with TokenLimit; once
        //    shard 1 completes, BatchGet surfaces TokenLimit and leaves inflight == 0.
        pd.set_store_limit(1);
        kv.block.store(true, Ordering::Release);
        let bg_req = kvrpcpb::BatchGetRequest {
            keys: vec![b"a".to_vec(), b"z".to_vec()],
            version: 100,
            ..Default::default()
        };
        let bg_pd = Arc::clone(&pd);
        let bg_handle = tokio::spawn(async move {
            crate::request::PlanBuilder::new(bg_pd, Keyspace::Disable, bg_req)
                .retry_multi_region(Backoff::time_budget(5_000))
                .plan()
                .execute()
                .await
        });
        kv.entered.notified().await;
        // Let the sibling shard attempt acquisition and hit TokenLimit before unblocking shard 1.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(pd.store_limit_inflight(1), 1);
        kv.release.notify_one();
        let bg_err = bg_handle.await.unwrap().unwrap_err();
        assert!(
            matches!(bg_err, Error::TokenLimit { store_id: 1 }),
            "{bg_err:?}"
        );
        assert_eq!(pd.store_limit_inflight(1), 0);

        // 4. Raise limit to 2: both regions succeed concurrently and release cleanly on return.
        pd.set_store_limit(2);
        kv.block.store(false, Ordering::Release);
        let bg_req2 = kvrpcpb::BatchGetRequest {
            keys: vec![b"a".to_vec(), b"z".to_vec()],
            version: 100,
            ..Default::default()
        };
        let res = crate::request::PlanBuilder::new(Arc::clone(&pd), Keyspace::Disable, bg_req2)
            .retry_multi_region(Backoff::no_backoff())
            .plan()
            .execute()
            .await
            .unwrap();
        assert_eq!(res.len(), 2);
        assert_eq!(pd.store_limit_inflight(1), 0);
    }
}
