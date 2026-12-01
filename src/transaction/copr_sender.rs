// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! One coprocessor RPC to one region, with client-go `ClientHelper.SendReqCtx` semantics, for
//! callers that build and schedule coprocessor tasks themselves (tidb-rs ports TiDB's
//! `store/copr` function by function, block D07.2).
//!
//! [`CopSender::send`] mirrors client-go `RegionRequestSender.SendReqCtx`
//! (`internal/locate/region_request.go`) as TiDB's `copIteratorWorker.handleTaskOnce` uses it
//! (`store/copr/coprocessor.go:1415`):
//! - the region is addressed by its [`RegionVerId`]; when the cache no longer has that epoch,
//!   the caller gets a response carrying an `EpochNotMatch` region error, as client-go's
//!   `genRegionErrorResp` when `GetTiKVRPCContext` returns nil;
//! - gRPC errors and the region errors client-go retries in place (NotLeader, ServerIsBusy,
//!   StaleCommand, ReadIndexNotReady, ProposalInMergingMode, RegionNotInitialized, a
//!   `tikv_client_read_timeout` deadline) are retried here, charged to the caller's [`Backoff`];
//! - the region errors client-go hands back (EpochNotMatch, RegionNotFound, KeyNotInRegion,
//!   StoreNotMatch, unknown ones) update the cache and are returned in the response, so the
//!   caller re-splits its ranges (`handleCopResponse` backs off `BoRegionMiss` and rebuilds
//!   the tasks); terminal ones (RaftEntryTooLarge, MaxTimestampNotSynced, FlashbackInProgress,
//!   FlashbackNotPrepared) return `Err`;
//! - the request's lock hints ([`ReadLockHints`]) are attached to every RPC, as
//!   `NewClientHelper(store, &resolvedLocks, &committedLocks, false)` does.
//!
//! Differences kept (spec D07.2 part 2): no replica read (leader only, as the rest of this
//! client, parity table §3.1), no region buckets (locations carry none), and the store's
//! estimated wait time is always zero (no load-based selection).

use std::sync::Arc;
use std::time::Duration;

use log::debug;

use super::coprocessor::CoprocessorRpc;
use crate::backoff::Backoff;
use crate::internal_err;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::coprocessor;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::region::RegionVerId;
use crate::request::plan::check_store_liveness;
use crate::request::plan::grpc_error_action;
use crate::request::plan::handle_region_error;
use crate::request::plan::is_grpc_error;
use crate::request::plan::liveness_target;
use crate::request::plan::GrpcErrorAction;
use crate::request::Keyspace;
use crate::stats::tikv_stats;
use crate::store::Request;
use crate::transaction::expand_shared_lock;
use crate::transaction::resolve_locks_for_read;
use crate::transaction::LockBackoff;
use crate::transaction::ReadLockHints;
use crate::Error;
use crate::Key;
use crate::Result;
use crate::Timestamp;
use crate::TimestampExt;

/// client-go `tikv.KeyLocation`, without buckets.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionLocation {
    pub ver_id: RegionVerId,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
}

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
    /// The context of the last attempt (`None` when no store was reached).
    pub rpc_ctx: Option<CopRpcContext>,
}

/// Sends coprocessor RPCs region by region at a snapshot's timestamp (see the module docs).
pub struct CopSender<PdC: PdClient = PdRpcClient> {
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    timestamp: Timestamp,
    lock_hints: ReadLockHints,
}

impl<PdC: PdClient> Clone for CopSender<PdC> {
    fn clone(&self) -> Self {
        CopSender {
            pd_client: self.pd_client.clone(),
            keyspace: self.keyspace,
            timestamp: self.timestamp.clone(),
            lock_hints: self.lock_hints.clone(),
        }
    }
}

/// `genRegionErrorResp`: the response the caller sees when the region is gone from the cache.
fn epoch_not_match_resp() -> coprocessor::Response {
    coprocessor::Response {
        region_error: Some(errorpb::Error {
            message: "region epoch is ahead of tikv or the region is not in the cache".into(),
            epoch_not_match: Some(errorpb::EpochNotMatch::default()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Region errors client-go retries inside `SendReqCtx` (`onRegionError` returning true).
fn retried_in_place(e: &errorpb::Error) -> bool {
    e.not_leader.is_some()
        || e.server_is_busy.is_some()
        || e.stale_command.is_some()
        || e.read_index_not_ready.is_some()
        || e.proposal_in_merging_mode.is_some()
        || e.region_not_initialized.is_some()
}

impl<PdC: PdClient> CopSender<PdC> {
    pub(crate) fn new(
        pd_client: Arc<PdC>,
        keyspace: Keyspace,
        timestamp: Timestamp,
    ) -> Result<Self> {
        if !matches!(keyspace, Keyspace::Disable) {
            return Err(internal_err!("CopSender does not support keyspaces"));
        }
        let lock_hints = ReadLockHints::new(timestamp.version());
        Ok(CopSender {
            pd_client,
            keyspace,
            timestamp,
            lock_hints,
        })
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
    pub async fn locate_key_ranges(
        &self,
        _bo: &mut Backoff,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<RegionLocation>> {
        let mut out: Vec<RegionLocation> = Vec::new();
        for (start, end) in ranges {
            let mut key = start.clone();
            loop {
                let region = self
                    .pd_client
                    .region_for_key(&Key::from(key.clone()))
                    .await?;
                let ver_id = region.ver_id();
                let region_end = region.region.end_key.clone();
                if out.last().is_none_or(|l| l.ver_id != ver_id) {
                    out.push(RegionLocation {
                        ver_id,
                        start_key: region.region.start_key.clone(),
                        end_key: region_end.clone(),
                    });
                }
                // ContainsByEnd(end): start < end <= region end.
                let contains_by_end = region.region.start_key.as_slice() < end.as_slice()
                    && (region_end.is_empty() || end.as_slice() <= region_end.as_slice());
                if contains_by_end || region_end.is_empty() {
                    break;
                }
                key = region_end;
            }
        }
        Ok(out)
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

    /// One coprocessor request to region `ver_id` with `SendReqCtx` semantics (module docs).
    /// `req.context` may carry the caller's fields (isolation level, priority, ...); the
    /// region, epoch, peer and lock hints are set here. `timeout` is the RPC timeout; a
    /// `max_execution_duration_ms` already in the context is the first attempt's deadline
    /// (`tikv_client_read_timeout`), dropped after TiKV reports it exceeded.
    pub async fn send(
        &self,
        bo: &mut Backoff,
        ver_id: &RegionVerId,
        mut req: coprocessor::Request,
        timeout: Duration,
    ) -> Result<CopSendResult> {
        if bo.txn_start_ts().is_none() {
            bo.set_txn_start_ts(self.timestamp.version());
        }
        req.context.get_or_insert_with(Default::default).api_version =
            self.keyspace.api_version().into();
        loop {
            // Mirrors client-go `newReplicaSelector` -> `GetCachedRegionWithRLock`
            // (`internal/locate/replica_selector.go:44-50`) and `sendReqState.next`
            // (`internal/locate/region_request.go:955-972`): never query PD by region ID on a
            // cache miss (a merged-away region no longer exists in PD). Return a pseudo
            // `EpochNotMatch` so the caller re-locates by key range and retries.
            let Some(region) = self.pd_client.cached_region_for_ver_id(ver_id).await? else {
                return Ok(CopSendResult {
                    resp: epoch_not_match_resp(),
                    rpc_ctx: None,
                });
            };
            let Some(target) = liveness_target(&*self.pd_client, &region) else {
                // Every peer is unreachable: client-go's selector gives up, invalidates the
                // region and hands back a region error.
                self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                return Ok(CopSendResult {
                    resp: epoch_not_match_resp(),
                    rpc_ctx: None,
                });
            };
            let target_store_id = target.get_store_id().ok();
            let fallback_peer = target
                .leader
                .clone()
                .filter(|_| target.leader != region.leader);
            let region_store = match self.pd_client.clone().map_region_to_store(target).await {
                Ok(rs) => rs,
                Err(e) => {
                    if let Some(store_id) = target_store_id {
                        if is_grpc_error(&e) {
                            check_store_liveness(&self.pd_client, store_id).await;
                        }
                        self.pd_client.invalidate_store_cache(store_id).await;
                    }
                    self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                    let t = if is_grpc_error(&e) {
                        BackoffType::TikvRpc
                    } else {
                        BackoffType::RegionMiss
                    };
                    Self::backoff(bo, t, e).await?;
                    continue;
                }
            };
            let rpc_ctx =
                region_store
                    .region_with_leader
                    .leader
                    .clone()
                    .map(|peer| CopRpcContext {
                        ver_id: ver_id.clone(),
                        store_id: peer.store_id,
                        peer,
                        store_estimated_wait_time: Duration::ZERO,
                        addr: region_store.store_address.clone(),
                    });

            let mut rpc = CoprocessorRpc {
                inner: req.clone(),
                timeout,
            };
            rpc.set_leader(&region_store.region_with_leader)?;
            if let Some((resolved, committed)) = self.lock_hints.get_all() {
                rpc.set_lock_hints(resolved, committed);
            }
            let stats = tikv_stats(rpc.label());
            let result: Result<coprocessor::Response> = stats
                .done(region_store.client.dispatch(&rpc).await)
                .map(|resp| {
                    *resp
                        .downcast()
                        .expect("Downcast failed: request and response type mismatch")
                });
            let mut resp = match result {
                Ok(resp) => resp,
                Err(e) if is_grpc_error(&e) => {
                    debug!(region:? = ver_id, error:? = e; "cop send: grpc error");
                    match grpc_error_action(&e) {
                        GrpcErrorAction::TryNextPeerAndInvalidate => {
                            if let Some(store_id) = target_store_id {
                                check_store_liveness(&self.pd_client, store_id).await;
                                self.pd_client.invalidate_store_cache(store_id).await;
                            }
                            self.pd_client.invalidate_region_cache(ver_id.clone()).await;
                        }
                        GrpcErrorAction::TryNextPeer => {}
                        GrpcErrorAction::Return => return Err(e),
                    }
                    Self::backoff(bo, BackoffType::TikvRpc, e).await?;
                    continue;
                }
                Err(e) => return Err(e),
            };

            if let Some(region_error) = resp.region_error.take() {
                debug!(region:? = ver_id, error:? = region_error; "cop send: region error");
                // TiKV gave up at the `tikv_client_read_timeout` deadline: retry at once with
                // the default timeout (`onReadReqConfigurableTimeout`).
                let ctx = req.context.get_or_insert_with(Default::default);
                if ctx.max_execution_duration_ms > 0
                    && region_error
                        .server_is_busy
                        .as_ref()
                        .is_some_and(|b| b.reason.contains("deadline is exceeded"))
                {
                    ctx.max_execution_duration_ms = 0;
                    continue;
                }
                if !retried_in_place(&region_error) {
                    // Update the cache (or propagate terminal errors such as FlashbackInProgress)
                    // and hand retriable split errors back so the caller re-splits.
                    let _ =
                        handle_region_error(self.pd_client.clone(), &region_error, region_store)
                            .await?;
                    resp.region_error = Some(region_error);
                    return Ok(CopSendResult { resp, rpc_ctx });
                }
                let t = metrics::backoff_type_for_region_error(&region_error);
                let resolved =
                    handle_region_error(self.pd_client.clone(), &region_error, region_store)
                        .await?;
                if !resolved {
                    Self::backoff(bo, t, Error::RegionError(Box::new(region_error))).await?;
                }
                continue;
            }

            if let Some(peer) = fallback_peer {
                // The peer took a leader request: it is the leader now (`onSendSuccess`).
                let _ = self.pd_client.update_leader(ver_id.clone(), peer).await;
            }
            return Ok(CopSendResult { resp, rpc_ctx });
        }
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
            expand_shared_lock(lock),
            self.timestamp.clone(),
            self.pd_client.clone(),
            self.keyspace,
            false,
            bo.clone(),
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
    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use super::*;
    use crate::mock::DeadLeaderFixture;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;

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
            region_error: Some(e),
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

    #[tokio::test]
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
        let res = s
            .send(&mut bo(), &region, req, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(res.resp.data, b"z");
        let d = deadlines.lock().unwrap().clone();
        assert_eq!(d[0], 100);
        // The retry has no deadline of its own: `CoprocessorRpc::dispatch` fills in the RPC
        // timeout on the wire (the mock sees the request before that).
        assert_eq!(d[1], 0);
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
    async fn test_rpc_context_of_cached_and_stale_epochs() {
        let s = sender(pd(|_| ok("")));
        let region = MockPdClient::region1();
        let ctx = s.rpc_context(&region.ver_id()).await.unwrap().unwrap();
        assert_eq!(ctx.store_id, region.leader.unwrap().store_id);
        assert_eq!(ctx.addr, "store-41");
        let mut stale = region.region.clone();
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
    /// querying PD by region ID (dulao5/tidb-rs#511).
    struct CachedMockPd {
        regions_by_key: Mutex<Vec<crate::region::RegionWithLeader>>,
        get_region_by_key_calls: AtomicUsize,
        get_region_by_id_calls: AtomicUsize,
        get_store_calls: AtomicUsize,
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

        async fn get_store(self: Arc<Self>, id: crate::region::StoreId) -> Result<metapb::Store> {
            self.get_store_calls.fetch_add(1, Ordering::SeqCst);
            Ok(metapb::Store {
                id,
                address: format!("10.0.0.{id}:20160"),
                ..Default::default()
            })
        }

        async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
            unimplemented!()
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
            unimplemented!()
        }

        async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
            unimplemented!()
        }

        async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<bool> {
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
    }

    #[async_trait::async_trait]
    impl PdClient for RegionCachePdClient {
        type KvClient = MockKvClient;

        async fn map_region_to_store(
            self: Arc<Self>,
            region: crate::region::RegionWithLeader,
        ) -> Result<crate::store::RegionStore> {
            let store_id = region.get_store_id()?;
            let store = self.cache.get_store_by_id(store_id).await?;
            Ok(
                crate::store::RegionStore::new(region, Arc::new(self.kv.clone()))
                    .with_store_address(store.address),
            )
        }

        async fn store_address(&self, store_id: crate::region::StoreId) -> Result<String> {
            Ok(self.cache.get_store_by_id(store_id).await?.address)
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

        async fn all_stores(&self) -> Result<Vec<crate::store::Store>> {
            unimplemented!()
        }

        async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<bool> {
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

        let mock_pd = Arc::new(CachedMockPd {
            regions_by_key: Mutex::new(vec![r470.clone(), r471.clone()]),
            get_region_by_key_calls: AtomicUsize::new(0),
            get_region_by_id_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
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
        let pd_client = Arc::new(RegionCachePdClient {
            cache: crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        });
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

        // 5. Caller retries by re-locating key ranges and sending to the fresh merged region.
        let fresh_locs = sender
            .locate_key_ranges(&mut bo(), &[(vec![1], vec![20])])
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
        let mock_pd = Arc::new(CachedMockPd {
            regions_by_key: Mutex::new(vec![r470.clone()]),
            get_region_by_key_calls: AtomicUsize::new(0),
            get_region_by_id_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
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
        let pd_client = Arc::new(RegionCachePdClient {
            cache: crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        });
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
        let mock_pd = Arc::new(CachedMockPd {
            regions_by_key: Mutex::new(vec![r470.clone()]),
            get_region_by_key_calls: AtomicUsize::new(0),
            get_region_by_id_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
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
        let pd_client = Arc::new(RegionCachePdClient {
            cache: crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        });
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
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 1);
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
        let mock_pd = Arc::new(CachedMockPd {
            regions_by_key: Mutex::new(vec![r470.clone()]),
            get_region_by_key_calls: AtomicUsize::new(0),
            get_region_by_id_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            kv_calls_hook.fetch_add(1, Ordering::SeqCst);
            region_err(kind.to_errorpb("cop-exhaust"))
        });
        let pd_client = Arc::new(RegionCachePdClient {
            cache: crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        });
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
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_region_by_id_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mock_pd.get_store_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_key_not_in_region_invalidates_region_only_and_hands_back_for_region_miss_backoff()
    {
        let r470 = make_region(470, vec![], vec![10], 1, 41);
        let updated_r470 = make_region(470, vec![], vec![20], 2, 41);
        let mock_pd = Arc::new(CachedMockPd {
            regions_by_key: Mutex::new(vec![r470.clone()]),
            get_region_by_key_calls: AtomicUsize::new(0),
            get_region_by_id_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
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
        let pd_client = Arc::new(RegionCachePdClient {
            cache: crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        });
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
            Error::RegionError(Box::new(region_err)),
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
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 2);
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
        let mock_pd = Arc::new(CachedMockPd {
            regions_by_key: Mutex::new(vec![r470.clone()]),
            get_region_by_key_calls: AtomicUsize::new(0),
            get_region_by_id_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let kv_calls = Arc::new(AtomicUsize::new(0));
        let kv_calls_hook = kv_calls.clone();
        let kv = MockKvClient::with_dispatch_hook(move |_req: &dyn Any| {
            kv_calls_hook.fetch_add(1, Ordering::SeqCst);
            region_err(kind.to_errorpb("cop-flashback"))
        });
        let pd_client = Arc::new(RegionCachePdClient {
            cache: crate::region_cache::RegionCache::new(mock_pd.clone()),
            kv,
        });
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
        assert_eq!(mock_pd.get_region_by_key_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock_pd.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(backoff.total_sleep_ms(), 0);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}
