// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Sends one request to one region: client-go's `RegionRequestSender`
//! (`internal/locate/region_request.go`), see `specs/request-sender/spec.md`.
//!
//! [`RegionRequestSender::send`] chooses a replica, sends, and on a send error or a region error
//! does what client-go does: wait, try the same or another replica, or give the region error to
//! the caller. It never asks PD for the region again. When no replica is left, or the region is
//! no longer in the cache, the caller gets a pseudo `EpochNotMatch` and locates its keys again.
//!
//! Only the parts that hold a response are generic, over the type of the response; choosing a
//! replica and handling errors are compiled once.
//!
//! Dropping the future cancels the request and any wait; that is client-go's canceled context.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use log::debug;
use log::error;
use log::warn;

use super::plan::is_grpc_deadline_exceeded;
use super::plan::is_grpc_error;
use super::replica::ReplicaReadType;
use super::send_selector::LeaderHint;
use super::send_selector::SendSelector;
use crate::backoff::Backoff;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::pd::PdClient;
use crate::proto::errorpb;
use crate::proto::metapb;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::region_cache::EpochNotMatchOutcome;
use crate::stats::tikv_stats;
use crate::store::Liveness;
use crate::store::PeerStore;
use crate::store::Request;
use crate::store::RequestSourceState;
use crate::store::READ_TIMEOUT_SHORT;
use crate::transaction::ReadLockHints;
use crate::util::exec_details;
use crate::Error;
use crate::Result;

static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);

// go: client-go tikv.StoreShuttingDown L2
/// Tells the client that the process is going down: from now on a request that cannot be sent
/// fails with [`Error::ShuttingDown`] at once instead of being tried again.
pub fn store_shutting_down(shutting_down: bool) {
    SHUTTING_DOWN.store(shutting_down, Ordering::Release);
}

fn shutting_down() -> bool {
    #[cfg(test)]
    if ShuttingDownInTest::is_set() {
        return true;
    }
    SHUTTING_DOWN.load(Ordering::Acquire)
}

/// Stands in for [`store_shutting_down`], which would reach the other tests of the process: the
/// current thread goes down as long as this lives.
#[cfg(test)]
pub(crate) struct ShuttingDownInTest;

#[cfg(test)]
thread_local! {
    static SHUTTING_DOWN_IN_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
impl ShuttingDownInTest {
    pub(crate) fn new() -> Self {
        SHUTTING_DOWN_IN_TEST.set(true);
        ShuttingDownInTest
    }

    fn is_set() -> bool {
        SHUTTING_DOWN_IN_TEST.get()
    }
}

#[cfg(test)]
impl Drop for ShuttingDownInTest {
    fn drop(&mut self) {
        SHUTTING_DOWN_IN_TEST.set(false);
    }
}

/// The fields of client-go's `tikvrpc.Request` that a send changes. A caller that sends the same
/// request again, to where its key is now, passes the same state again.
#[derive(Clone, Debug)]
pub(crate) struct RequestState {
    /// `ReplicaReadType`.
    pub(crate) kind: ReplicaReadType,
    /// `Context.replica_read`.
    pub(crate) replica_read: bool,
    /// `Context.stale_read`.
    pub(crate) stale_read: bool,
    /// `Context.is_retry_request`: once set, it stays.
    pub(crate) is_retry: bool,
    /// `InputRequestSource` and `ReadType`.
    pub(crate) source: RequestSourceState,
}

impl RequestState {
    // go: client-go tikvrpc.NewReplicaReadRequest L2
    // go: client-go tikvrpc.Request.EnableStaleWithMixedReplicaRead L2
    pub(crate) fn new(kind: ReplicaReadType, stale_read: bool) -> Self {
        let kind = if stale_read {
            ReplicaReadType::Mixed
        } else {
            kind
        };
        RequestState {
            kind,
            replica_read: !stale_read && kind != ReplicaReadType::Leader,
            stale_read,
            is_retry: false,
            source: RequestSourceState::default(),
        }
    }

    // go: client-go tikvrpc.Request.DisableStaleReadMeetLock L1
    pub(crate) fn disable_stale_read_meet_lock(&mut self) {
        self.stale_read = false;
        self.kind = ReplicaReadType::Leader;
    }
}

/// What one [`RegionRequestSender::send`] needs besides the request.
pub(crate) struct RegionRequestOptions<'a> {
    /// Preferred replicas are on stores with these labels.
    pub(crate) match_labels: &'a [metapb::StoreLabel],
    /// The timeout of one RPC, when the request has no deadline of its own.
    pub(crate) timeout: Duration,
    pub(crate) lock_hints: Option<&'a ReadLockHints>,
    pub(crate) rpc_target_observer: Option<&'a crate::RpcTargetObserver>,
    pub(crate) rpc_trace_observer: Option<&'a crate::RpcTraceObserver>,
    pub(crate) runtime_stats: Option<&'a crate::SnapshotRuntimeStats>,
}

/// The replica an attempt went to.
pub(crate) struct SendTarget {
    pub(crate) peer: metapb::Peer,
    pub(crate) store: PeerStore,
}

/// How a [`RegionRequestSender::send`] ended.
pub(crate) struct Sent<T> {
    /// The last response. `None`: no replica was left, or the region was not in the cache.
    /// client-go returns a response with a pseudo `EpochNotMatch` for that.
    pub(crate) response: Option<Box<T>>,
    /// Where `response` came from.
    pub(crate) target: Option<SendTarget>,
}

impl<T> Sent<T> {
    const NO_CANDIDATE: Self = Sent {
        response: None,
        target: None,
    };
}

/// What to do after an attempt.
enum Next {
    Retry,
    /// Give the response, with its region error, to the caller.
    Return,
}

/// An attempt that reached the store or failed on the way.
struct Attempt<T> {
    result: Result<Box<T>>,
    /// `None`: there is no connection to the store.
    store: Option<PeerStore>,
    elapsed: Duration,
}

// go: client-go locate.RegionRequestSender L2
/// A read of many regions has as many of these futures at once, and they are moved around before
/// they run. So what only follows an error is in a `Box`, not in the future.
pub(crate) struct RegionRequestSender<'a, PdC: PdClient> {
    pd_client: &'a Arc<PdC>,
    ver_id: &'a RegionVerId,
    options: RegionRequestOptions<'a>,
    selector: SendSelector,
    /// The timeout is the read's own (`tikv_client_read_timeout`): when it is over, another
    /// replica is tried at once.
    short_timeout: bool,
    send_times: u32,
    state: &'a mut RequestState,
    trace_send_seq: u64,
}

impl<'a, PdC: PdClient> RegionRequestSender<'a, PdC> {
    // go: client-go locate.RegionRequestSender.SendReqCtx L2
    /// Sends `request` to region `ver_id`. The fields of its `Context` that are in `state`, and
    /// the routing fields, are overwritten.
    ///
    /// `located` is that region if the caller has just got it from the cache, which saves getting
    /// it a second time.
    pub(crate) async fn send<T: Any + Send>(
        pd_client: &'a Arc<PdC>,
        bo: &mut Backoff,
        request: &mut dyn Request,
        state: &'a mut RequestState,
        ver_id: &'a RegionVerId,
        located: Option<RegionWithLeader>,
        options: RegionRequestOptions<'a>,
    ) -> Result<Sent<T>> {
        let region = match located {
            Some(region) => region,
            // Like client-go's `GetCachedRegionWithRLock`: a region that was merged away is not in
            // PD either, so there is nothing to ask PD for.
            None => match pd_client.cached_region_for_ver_id(ver_id).await? {
                Some(region) => region,
                None => return Ok(Sent::NO_CANDIDATE),
            },
        };
        let is_read_req = request.is_read_req();
        // go: client-go locate.isReadReqConfigurableTimeout L2
        let deadline = request
            .kvrpc_context()
            .map_or(0, |c| c.max_execution_duration_ms);
        let timeout = match deadline {
            0 => options.timeout,
            ms => Duration::from_millis(ms),
        };
        let short_timeout = is_read_req && !timeout.is_zero() && timeout < READ_TIMEOUT_SHORT;
        let trace_send_seq = match options.rpc_trace_observer {
            Some(_) => exec_details::next_rpc_trace_send_seq(),
            None => 0,
        };
        let mut sender = RegionRequestSender {
            pd_client,
            ver_id,
            selector: SendSelector::new(region, state, options.match_labels, is_read_req),
            options,
            short_timeout,
            send_times: 0,
            state,
            trace_send_seq,
        };
        let result = sender.run(bo, request).await;
        metrics::request_retry_times(sender.send_times as usize);
        if sender.selector.stale_read {
            metrics::stale_read_result(sender.send_times == 1);
        }
        sender.selector.save_to(sender.state);
        result
    }

    // go: client-go locate.sendReqState.next L2
    async fn run<T: Any + Send>(
        &mut self,
        bo: &mut Backoff,
        request: &mut dyn Request,
    ) -> Result<Sent<T>> {
        loop {
            let Some(peer) = self.next_target().await? else {
                if let Some((kind, error)) = self.selector.take_any_pending_backoff() {
                    bo.backoff(kind, error).boxed().await?;
                }
                debug!(region:? = self.ver_id; "no replica is available, locate the region again");
                return Ok(Sent::NO_CANDIDATE);
            };

            self.state.is_retry |= self.send_times > 0;
            request.set_is_retry_request(self.state.is_retry);
            request.set_target(self.selector.region(), &peer, self.selector.replica_read);
            request.set_stale_read(self.selector.stale_read);
            request.patch_request_source(&mut self.state.source, self.selector.target_is_leader());
            if let Some((kind, error)) = self.selector.take_pending_backoff(peer.store_id) {
                bo.backoff(kind, error).boxed().await?;
            }

            let attempt = match self.attempt::<T>(request, &peer).await {
                Ok(attempt) => attempt,
                // The store is gone (client-go: `getStoreAddr` returns an empty address).
                Err(Error::LeaderNotFound { .. }) => return Ok(Sent::NO_CANDIDATE),
                Err(e) => return Err(e),
            };
            self.send_times += 1;

            let response = match attempt.result {
                Ok(response) => response,
                Err(e) => {
                    self.selector.record_attempted_time(attempt.elapsed);
                    if let Some(stats) = self.options.runtime_stats {
                        stats.record_rpc_error(&e.to_string());
                    }
                    self.on_send_fail(bo, &peer, attempt.store.as_ref(), e)
                        .boxed()
                        .await?;
                    continue;
                }
            };
            let store = attempt.store.expect("a response comes from a store");

            let region_error =
                exec_details::extract_region_error(response.as_ref()).map(|e| Box::new(e.clone()));
            if let Some(region_error) = region_error {
                self.selector.record_attempted_time(attempt.elapsed);
                match self
                    .on_region_error(bo, &peer, region_error)
                    .boxed()
                    .await?
                {
                    Next::Retry => continue,
                    Next::Return => {}
                }
            } else {
                // go: client-go locate.replicaSelector.onSendSuccess L2
                let leader_read = !self.selector.replica_read && !self.selector.stale_read;
                if leader_read && !self.selector.target_is_leader() {
                    // It answered a read that only the leader answers.
                    self.pd_client
                        .update_leader(self.ver_id.clone(), peer.clone())
                        .boxed()
                        .await?;
                }
            }
            return Ok(Sent {
                response: Some(response),
                target: Some(SendTarget { peer, store }),
            });
        }
    }

    fn liveness(&self) -> impl Fn(StoreId) -> Liveness + 'a {
        let liveness = self.pd_client.store_liveness();
        move |store_id| liveness.map_or(Liveness::Reachable, |l| l.get(store_id))
    }

    // go: client-go locate.RegionRequestSender.getRPCContext L2
    async fn next_target(&mut self) -> Result<Option<metapb::Peer>> {
        if self.send_times > 0 && !self.selector.take_invalidated_for_retry() {
            // Another request, or this one, may have dropped the region or changed its leader.
            match self.pd_client.cached_region_for_ver_id(self.ver_id).await? {
                Some(region) => self.selector.refresh_region(region),
                None => {
                    metrics::replica_selector_failure("invalid");
                    return Ok(None);
                }
            }
        }
        let liveness = self.liveness();
        let stores = self.selector.stores_to_label(&liveness);
        if !stores.is_empty() {
            let mut labels = HashMap::with_capacity(stores.len());
            for store_id in stores {
                match self.pd_client.store_labels(store_id).await {
                    Ok(l) => {
                        labels.insert(store_id, l);
                    }
                    Err(error) => {
                        debug!(store_id, error:%; "failed to load the labels of a store")
                    }
                }
            }
            self.selector.set_store_labels(|id| labels.remove(&id));
        }
        if let Some(peer) = self.selector.next(&liveness) {
            return Ok(Some(peer.clone()));
        }
        if !self.selector.has_deadline() {
            self.invalidate_region().await;
        }
        Ok(None)
    }

    async fn invalidate_region(&self) {
        self.pd_client
            .invalidate_region_cache(self.ver_id.clone())
            .await;
    }

    // go: client-go locate.sendReqState.send L2
    /// Sends `request` once to `peer`. An error that is not about this attempt, and so must not
    /// lead to another one, is the outer `Err`.
    async fn attempt<T: Any + Send>(
        &self,
        request: &mut dyn Request,
        peer: &metapb::Peer,
    ) -> Result<Attempt<T>> {
        let region = self.selector.region();
        // client-go: "Count the replica number as the RU cost factor."
        let replica_number = region
            .region
            .peers
            .iter()
            .filter(|p| {
                p.role == metapb::PeerRole::Voter as i32
                    || p.role == metapb::PeerRole::Learner as i32
            })
            .count()
            .max(1);
        let connect_start = tokio::time::Instant::now();
        let store = match self.pd_client.store_of_peer(region, peer).await {
            Ok(store) => store,
            Err(e) if is_grpc_error(&e) => {
                return Ok(Attempt {
                    result: Err(e),
                    store: None,
                    elapsed: connect_start.elapsed(),
                })
            }
            Err(e) => return Err(e),
        };

        // go: client-go locate.RegionRequestSender.getStoreToken L2
        let store_token = match self.pd_client.store_limiter() {
            Some(limiter) if peer.store_id != 0 => {
                limiter.acquire_if_enabled(peer.store_id, store.address())?
            }
            _ => None,
        };
        if let Some((resolved, committed)) = self.options.lock_hints.and_then(|h| h.get_all()) {
            request.set_lock_hints(resolved, committed);
        }

        // As in client-go, the time of the attempt includes the wait for tokens.
        let start = tokio::time::Instant::now();
        let mut resource_control = None;
        if let Some(controller) = self.pd_client.resource_control() {
            let (is_write, write_bytes) = crate::resource_control::request_write_info(request);
            let (group, source) = request.kvrpc_context().map_or(("", ""), |c| {
                let group = c.resource_control_context.as_ref();
                (
                    group.map_or("", |rc| rc.resource_group_name.as_str()),
                    c.request_source.as_str(),
                )
            });
            let charged = controller
                .on_request(
                    group,
                    source,
                    crate::RequestInfo {
                        is_write,
                        write_bytes,
                        replica_number: replica_number as i64,
                        store_id: peer.store_id,
                    },
                )
                .await?;
            if let Some(charge) = charged {
                request.set_override_priority_if_unset(u64::from(charge.priority));
                request.set_resource_group_penalty(charge.penalty.into());
                let ru_details = crate::resource_control::current_ru_details();
                if let Some(d) = &ru_details {
                    d.update(&charge.consumption, charge.wait_duration);
                }
                resource_control = Some((controller, charge, ru_details));
            }
        }

        if let Some(observer) = self.options.rpc_target_observer {
            observer.observe(store.address());
        }
        let stats = tikv_stats(request.label());
        let sent = tokio::time::Instant::now();
        let (result, trace) = if self.options.rpc_trace_observer.is_some() {
            let wall_start = std::time::SystemTime::now();
            let dispatch = store.client.dispatch(request);
            let (result, batch_receive) =
                exec_details::capture_batch_receive(dispatch).boxed().await;
            (result, Some((wall_start, batch_receive)))
        } else {
            (store.client.dispatch(request).await, None)
        };
        let rpc_elapsed = sent.elapsed();
        let result = stats.done(result).map(|response| {
            response
                .downcast::<T>()
                .unwrap_or_else(|_| panic!("{}: unexpected response type", request.label()))
        });

        let mut refused = None;
        if let (Some((controller, charge, ru_details)), Ok(response)) = (resource_control, &result)
        {
            let (read_bytes, kv_cpu) =
                crate::resource_control::extract_response_info(response.as_ref());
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
        let elapsed = start.elapsed();
        if let Some(stats) = self.options.runtime_stats {
            stats.record_rpc(exec_details::cmd_type_from_label(request.label()), elapsed);
        }
        if let (Some(observer), Some((wall_start, batch_receive))) =
            (self.options.rpc_trace_observer, trace)
        {
            observer.observe(&crate::RpcTraceEvent {
                send_seq: self.trace_send_seq,
                attempt: self.send_times,
                region_id: self.ver_id.id,
                store_addr: store.address().to_owned(),
                cmd_type: exec_details::cmd_type_from_label(request.label()),
                start: wall_start,
                duration: rpc_elapsed,
                exec_details_v2: result
                    .as_ref()
                    .ok()
                    .and_then(|r| exec_details::extract_exec_details_v2(r.as_ref())),
                batch_receive,
            });
        }
        // Not tried again, as in client-go (`onSendFail`).
        if let Some(err) = refused {
            return Err(err);
        }
        Ok(Attempt {
            result,
            store: Some(store),
            elapsed,
        })
    }

    // go: client-go locate.RegionRequestSender.onSendFail L2
    /// After a send error: `Ok` to try again, any waiting done.
    async fn on_send_fail(
        &mut self,
        bo: &mut Backoff,
        peer: &metapb::Peer,
        store: Option<&PeerStore>,
        error: Error,
    ) -> Result<()> {
        debug!(region:? = self.ver_id, store_id = peer.store_id, error:%; "failed to send");
        if shutting_down() {
            return Err(Error::ShuttingDown);
        }
        if !is_grpc_error(&error) {
            return Err(error);
        }
        if self.short_timeout && is_grpc_deadline_exceeded(&error) {
            self.selector.on_read_timeout();
            return Ok(());
        }
        if let (Error::GrpcAPI(status), Some(store)) = (&error, store) {
            if status.code() == tonic::Code::Cancelled {
                // Not canceled by us, or this future would be gone: keepalive gave up on the
                // connection, or TiKV is going down. Following requests need a new connection.
                warn!(store_id = peer.store_id, error:%; "receive a grpc cancel signal");
                self.pd_client.close_connection(peer.store_id, store).await;
            }
        }
        // go: client-go locate.replicaSelector.onSendFailure L2
        let liveness = match self.pd_client.store_liveness() {
            Some(l) => l.check(peer.store_id).await,
            None => Liveness::Reachable,
        };
        if liveness != Liveness::Reachable {
            self.selector.on_store_not_reachable();
            // The store may have moved: ask PD for its address before the next use.
            self.pd_client.invalidate_store_cache(peer.store_id).await;
        }
        // client-go: "When a store is not available, the leader of related region should be
        // elected quickly."
        bo.backoff(BackoffType::TikvRpc, error).await
    }

    // go: client-go locate.RegionRequestSender.onRegionError L2
    /// The branches are in client-go's order, which decides when an error has several parts.
    async fn on_region_error(
        &mut self,
        bo: &mut Backoff,
        peer: &metapb::Peer,
        e: Box<errorpb::Error>,
    ) -> Result<Next> {
        debug!(region:? = self.ver_id, store_id = peer.store_id, error:? = e; "region error");
        metrics::region_error(&e, peer.store_id);
        if let Some(stats) = self.options.runtime_stats {
            stats.record_rpc_error(metrics::region_error_label(&e));
        }
        let error = || Error::RegionError(e.clone());

        if let Some(not_leader) = &e.not_leader {
            self.selector.on_not_leader();
            let Some(leader) = &not_leader.leader else {
                // The region may be electing a leader.
                bo.backoff(BackoffType::RegionScheduling, error()).await?;
                return Ok(Next::Retry);
            };
            let liveness = self.liveness();
            match self.selector.on_leader_hint(leader, liveness) {
                LeaderHint::Accepted => {
                    self.pd_client
                        .update_leader(self.ver_id.clone(), leader.clone())
                        .await?;
                }
                LeaderHint::Ignored => {}
                LeaderHint::UnknownPeer => self.invalidate_region().await,
            }
            return Ok(Next::Retry);
        }

        if e.disk_full.is_some() {
            // Out of budget, the caller gets the region error, not the exhaustion.
            return Ok(match bo.backoff(BackoffType::DiskFull, error()).await {
                Ok(()) => Next::Retry,
                Err(_) => Next::Return,
            });
        }

        if e.recovery_in_progress.is_some() || e.is_witness.is_some() {
            self.invalidate_region().await;
            let kind = if e.recovery_in_progress.is_some() {
                BackoffType::RegionRecoveryInProgress
            } else {
                BackoffType::IsWitness
            };
            bo.backoff(kind, error()).await?;
            return Ok(Next::Return);
        }

        if e.flashback_in_progress.is_some() {
            if self.selector.on_flashback_in_progress() {
                return Ok(Next::Retry);
            }
            return Err(error());
        }
        if e.flashback_not_prepared.is_some() {
            return Err(error());
        }

        if e.region_not_found.is_some() {
            let retry = self.selector.on_region_not_found();
            self.invalidate_region().await;
            return Ok(if retry { Next::Retry } else { Next::Return });
        }

        if e.key_not_in_region.is_some() {
            error!(region:? = self.ver_id, error:? = e; "tikv reports `KeyNotInRegion`");
            self.invalidate_region().await;
            return Ok(Next::Return);
        }

        if let Some(epoch_not_match) = &e.epoch_not_match {
            let leader = self.selector.region().leader.as_ref();
            let outcome = self
                .pd_client
                .on_region_epoch_not_match(
                    self.ver_id.clone(),
                    leader.map(|l| l.store_id),
                    epoch_not_match.current_regions.clone(),
                )
                .await;
            return match outcome {
                EpochNotMatchOutcome::TikvBehind => {
                    bo.backoff(BackoffType::RegionMiss, error()).await?;
                    Ok(Next::Retry)
                }
                EpochNotMatchOutcome::Updated | EpochNotMatchOutcome::Invalidated => {
                    Ok(Next::Return)
                }
            };
        }

        if let Some(b) = &e.bucket_version_not_match {
            // The caller splits its request again, by the new buckets.
            self.pd_client
                .on_bucket_version_not_match(self.ver_id, b.version, b.keys.clone())
                .await;
            return Ok(Next::Return);
        }

        if let Some(busy) = &e.server_is_busy {
            if self.short_timeout && busy.reason.contains("deadline is exceeded") {
                self.selector.on_read_timeout();
                return Ok(Next::Retry);
            }
            self.selector.on_server_is_busy(busy.estimated_wait_ms);
            if self.selector.can_fast_retry(self.liveness()) {
                self.selector
                    .add_pending_backoff(peer.store_id, BackoffType::ServerBusy, error());
            } else {
                bo.backoff(BackoffType::ServerBusy, error()).await?;
            }
            return Ok(Next::Retry);
        }

        if e.stale_command.is_some() {
            // No wait: the new leader should be there soon, and another replica may be next.
            return Ok(Next::Retry);
        }
        if e.store_not_match.is_some() {
            self.invalidate_region().await;
            // The address may be the same and its DNS name lead to another host: connect again.
            self.pd_client.invalidate_store_cache(peer.store_id).await;
            return Ok(Next::Return);
        }
        if e.raft_entry_too_large.is_some() {
            return Err(error());
        }
        let backoff = if e.max_timestamp_not_synced.is_some() {
            Some(BackoffType::MaxTimestampNotSynced)
        } else if e.region_not_initialized.is_some() {
            Some(BackoffType::RegionNotInitialized)
        } else if e.read_index_not_ready.is_some() || e.proposal_in_merging_mode.is_some() {
            Some(BackoffType::RegionScheduling)
        } else {
            None
        };
        if let Some(kind) = backoff {
            bo.backoff(kind, error()).await?;
            return Ok(Next::Retry);
        }
        if e.data_is_not_ready.is_some() {
            self.selector.on_data_is_not_ready();
            return Ok(Next::Retry);
        }
        if self.short_timeout && e.message.contains("Deadline is exceeded") {
            self.selector.on_read_timeout();
            return Ok(Next::Retry);
        }
        if e.mismatch_peer_id.is_some() {
            self.invalidate_region().await;
            return Ok(Next::Return);
        }
        // An error we do not know: try the next replica.
        Ok(Next::Retry)
    }
}
