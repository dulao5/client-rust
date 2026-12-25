// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::any::Any;
use std::time::Duration;

use async_trait::async_trait;
use tonic::transport::Channel;
use tonic::IntoRequest;

use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::tikvpb::tikv_client::TikvClient;
use crate::store::batch::BatchCmd;
use crate::store::batch::BatchRespCmd;
use crate::store::batch::EncodedBatchCmd;
use crate::store::RegionWithLeader;
use crate::Error;
use crate::Result;

/// client-go `ReadTimeoutShort`: the RPC timeout of requests that read or write a few
/// key-values (internal/client/client.go:87; e.g. Get at txnsnapshot/snapshot.go:844,
/// prewrite / commit, lock resolution).
pub const READ_TIMEOUT_SHORT: Duration = Duration::from_secs(30);
/// client-go `ReadTimeoutMedium`: requests that may scan a region (client.go:88): BatchGet
/// (snapshot.go:630), Scan (txnsnapshot/scan.go:265), DeleteRange
/// (txnkv/rangetask/delete_range.go:150).
pub const READ_TIMEOUT_MEDIUM: Duration = Duration::from_secs(60);

/// client-go's RPC timeout for a request, by its label (see [`READ_TIMEOUT_SHORT`] and
/// [`READ_TIMEOUT_MEDIUM`]).
pub fn default_timeout_for(label: &str) -> Duration {
    match label {
        "kv_batch_get" | "kv_scan" | "kv_delete_range" => READ_TIMEOUT_MEDIUM,
        _ => READ_TIMEOUT_SHORT,
    }
}

#[async_trait]
pub trait Request: Any + Sync + Send + 'static {
    async fn dispatch(
        &self,
        client: &TikvClient<Channel>,
        timeout: Duration,
    ) -> Result<Box<dyn Any>>;
    fn label(&self) -> &'static str;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
        None
    }
    // go: client-go locate.isReadReq L1
    /// Whether this request is a transactional KV read eligible for `Context.replica_read`
    /// (client-go `isReadReq`, `internal/locate/replica_selector.go:599-607`:
    /// `Get`, `BatchGet`, `Scan`, `Cop` / `BatchCop` / `CopStream`).
    fn is_read_req(&self) -> bool {
        false
    }
    // go: client-go tikvrpc.Request.SetReplicaReadType L2
    // go: client-go tikvrpc.SetContext L2
    // go: client-go tikvrpc.SetContextNoAttach L3
    /// Set the routing target (`Context.region_id`, `region_epoch`, `peer`, `replica_read`,
    /// `stale_read = false`) on this request.
    ///
    /// Defense-in-depth: `replica_read` is forced to `false` when `!self.is_read_req()`.
    fn set_target(&mut self, region: &RegionWithLeader, peer: &metapb::Peer, replica_read: bool);
    fn set_leader(&mut self, leader: &RegionWithLeader) -> Result<()> {
        let leader_peer = leader.leader.as_ref().ok_or(Error::LeaderNotFound {
            region: leader.ver_id(),
        })?;
        self.set_target(leader, leader_peer, false);
        Ok(())
    }
    fn has_replica_read(&self) -> bool {
        false
    }
    fn clear_replica_read(&mut self) {}
    // go: client-go tikvrpc.Request.EnableStaleWithMixedReplicaRead L3
    /// Set `Context.stale_read` after [`Request::set_target`] (which clears it), for an attempt
    /// the replica selector sends as a stale read. Only reads (`is_read_req`) take it; other
    /// requests ignore it.
    fn set_stale_read(&mut self, _stale_read: bool) {}
    fn set_api_version(&mut self, api_version: kvrpcpb::ApiVersion);
    /// Set `Context.resolved_locks` / `Context.committed_locks` (client-go: the request's
    /// `ResolvedLocks` / `CommittedLocks`, filled in `ClientHelper.SendReqCtx`). Requests
    /// without a `kvrpcpb::Context` ignore it.
    fn set_lock_hints(&mut self, _resolved: Vec<u64>, _committed: Vec<u64>) {}
    /// The RPC timeout when the request does not carry its own deadline: client-go's
    /// `ReadTimeoutShort` / `ReadTimeoutMedium` ([`default_timeout_for`]).
    fn default_timeout(&self) -> Duration {
        default_timeout_for(self.label())
    }
    /// Set `Context.max_execution_duration_ms` (client-go `req.MaxExecutionDurationMs`), the
    /// deadline TiKV gives up at. A request with a deadline is also sent with it as its RPC
    /// timeout. Requests without a `kvrpcpb::Context` ignore it.
    fn set_max_execution_duration(&mut self, _duration: Duration) {}
    /// Mark `Context.is_retry_request` before retrying a request that was already dispatched at
    /// least once (`client-go` `RegionRequestSender.SendReqCtx`,
    /// `internal/locate/region_request.go:937-939`, and `actionPrewrite.handleSingleBatch`,
    /// `txnkv/transaction/prewrite.go:286-288`). Requests without a `kvrpcpb::Context` ignore it.
    fn set_is_retry_request(&mut self, _is_retry: bool) {}
    /// Populate `Context.source_stmt.{connection_id, session_alias}` on outbound TiKV requests
    /// (mirroring TiDB `injectTraceClient`, `pkg/store/driver/tikv_driver.go:416-446`), preserving
    /// any pre-existing `start_ts` / `stmt_id`. Requests without a `kvrpcpb::Context` ignore it.
    fn set_source_stmt(&mut self, _connection_id: u64, _session_alias: &str) {}
    /// Return this request's `kvrpcpb::Context`, if any.
    fn kvrpc_context(&self) -> Option<&kvrpcpb::Context> {
        None
    }
    /// Set `Context.resource_control_context.override_priority` when currently unset (`0`).
    ///
    /// Matches `client-go` `interceptedClient.SendRequest` (`client_interceptor.go:58-60`):
    /// preserves any explicit non-zero override (such as runaway `COOLDOWN = 1`).
    fn set_override_priority_if_unset(&mut self, _priority: u64) {}
    // go: client-go locate.patchRequestSource L2
    /// Rewrite `Context.request_source` for the replica this attempt is sent to, as client-go's
    /// `patchRequestSource` does (see [`patch_request_source`]). Only the transactional reads
    /// client-go gives an `InputRequestSource` (snapshot `Get` / `BatchGet` / `Scan`, coprocessor)
    /// are patched; other requests keep their source as is.
    #[doc(hidden)]
    fn patch_request_source(&mut self, _state: &mut RequestSourceState, _is_leader: bool) {}
    // go: client-go tikvrpc.Request.ToBatchCommandsRequest L2
    /// The request as a command of a `BatchCommands` stream, with its RPC timeout, or `None`
    /// if client-go sends it as a unary RPC (client-go `tikvrpc.Request.ToBatchCommandsRequest`,
    /// tikvrpc/tikvrpc.go:639-706). `timeout` is the default RPC timeout, as in
    /// [`Request::dispatch`].
    fn batch_cmd(&self, _timeout: Duration) -> Option<(BatchCmd, Duration)> {
        None
    }
    /// [`Request::batch_cmd`] encoded, as client-go's `sendBatchRequest` does before queueing
    /// it (`encodeRequestCmd`, internal/client/client_batch.go:1218).
    fn encoded_batch_cmd(&self, timeout: Duration) -> Option<(EncodedBatchCmd, Duration)> {
        self.batch_cmd(timeout)
            .map(|(cmd, timeout)| (EncodedBatchCmd::encode(cmd), timeout))
    }
    // go: client-go tikvrpc.FromBatchCommandsResponse L2
    /// The response of [`Request::batch_cmd`]'s command, recorded in the RPC metrics like a
    /// unary response (client-go `tikvrpc.FromBatchCommandsResponse`).
    fn batch_response(
        &self,
        result: std::result::Result<BatchRespCmd, tonic::Status>,
        _elapsed: Duration,
    ) -> Result<Box<dyn Any>> {
        result?;
        Err(Error::StringError(format!(
            "{} is not sent in a batch",
            self.label()
        )))
    }
}

// go: client-go tikvrpc.AttachContext L3
/// client-go `SendReqCtx` (internal/locate/region_request.go:1393-1397): a request without a
/// deadline gets the RPC timeout as its `MaxExecutionDurationMs`, so TiKV gives up on what
/// the client no longer waits for; a request with one (`tikv_client_read_timeout`) is sent
/// with it as its timeout.
pub(crate) fn with_deadline(ctx: &mut Option<kvrpcpb::Context>, timeout: Duration) -> Duration {
    let ctx = ctx.get_or_insert_with(Default::default);
    if ctx.max_execution_duration_ms > 0 {
        Duration::from_millis(ctx.max_execution_duration_ms)
    } else {
        ctx.max_execution_duration_ms = timeout.as_millis() as u64;
        timeout
    }
}

// go: client-go tikvrpc.Response.GetExecDetailsV2 L3
/// TiKV's own handling time of a request (ExecDetailsV2 `total_rpc_wall_time_ns`), which
/// client-go subtracts from the RPC time for `tidb_tikvclient_rpc_net_latency_seconds`; 0 if
/// the response does not report it.
pub(crate) trait TikvWallTime {
    fn tikv_wall_time_ns(&self) -> u64 {
        0
    }
}

pub(crate) fn exec_details_wall_time_ns(details: Option<&kvrpcpb::ExecDetailsV2>) -> u64 {
    let Some(d) = details else { return 0 };
    match (&d.time_detail_v2, &d.time_detail) {
        (Some(v2), _) => v2.total_rpc_wall_time_ns,
        (None, Some(v1)) => v1.total_rpc_wall_time_ns,
        (None, None) => 0,
    }
}

macro_rules! wall_time_from_exec_details {
    ($($resp: ident),*) => {
        $(impl TikvWallTime for kvrpcpb::$resp {
            fn tikv_wall_time_ns(&self) -> u64 {
                exec_details_wall_time_ns(self.exec_details_v2.as_deref())
            }
        })*
    };
}

macro_rules! no_wall_time {
    ($($resp: ident),*) => {
        $(impl TikvWallTime for kvrpcpb::$resp {})*
    };
}

wall_time_from_exec_details!(
    GetResponse,
    PrewriteResponse,
    CommitResponse,
    BatchGetResponse,
    BatchRollbackResponse,
    PessimisticRollbackResponse,
    ResolveLockResponse,
    ScanLockResponse,
    PessimisticLockResponse,
    TxnHeartBeatResponse,
    CheckTxnStatusResponse,
    CheckSecondaryLocksResponse
);
no_wall_time!(
    RawGetResponse,
    RawBatchGetResponse,
    RawGetKeyTtlResponse,
    RawPutResponse,
    RawBatchPutResponse,
    RawDeleteResponse,
    RawBatchDeleteResponse,
    RawScanResponse,
    RawBatchScanResponse,
    RawDeleteRangeResponse,
    RawCasResponse,
    RawCoprocessorResponse,
    ScanResponse,
    GcResponse,
    DeleteRangeResponse,
    UnsafeDestroyRangeResponse,
    MvccGetByKeyResponse,
    MvccGetByStartTsResponse
);

// go: client-go tikvrpc.patchCmdCtx L3
/// Write routing target fields onto `Context`, enforcing that `replica_read` is never
/// enabled on non-read requests and always clearing `stale_read`.
pub(crate) fn apply_target_to_context(
    ctx: &mut Option<kvrpcpb::Context>,
    region: &RegionWithLeader,
    peer: &metapb::Peer,
    replica_read: bool,
    is_read_req: bool,
) {
    let ctx = ctx.get_or_insert_with(kvrpcpb::Context::default);
    ctx.region_id = region.region.id;
    ctx.region_epoch = region.region.region_epoch.clone();
    ctx.peer = Some(peer.clone());
    ctx.replica_read = replica_read && is_read_req;
    ctx.stale_read = false;
}

/// What [`patch_request_source`] keeps across the attempts of one request: client-go's
/// `tikvrpc.Request.InputRequestSource` and `ReadType`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RequestSourceState {
    /// The caller's `Context.request_source`, taken from the request on its first attempt
    /// (client-go `InputRequestSource`). `None` until then.
    input: Option<String>,
    /// How the first attempt read: `leader`, `follower`, or `stale_` + either (client-go
    /// `ReadType`). A retry keeps it.
    read_type: String,
    /// Whether the last patched attempt went to the leader, for a re-attempt that is sent
    /// again without choosing a replica (a lock retry).
    last_leader: bool,
}

impl RequestSourceState {
    /// Forget the read type: the next attempt is patched as a first attempt.
    pub(crate) fn clear_read_type(&mut self) {
        self.read_type.clear();
    }

    pub(crate) fn last_leader(&self) -> bool {
        self.last_leader
    }

    /// Record that the next re-attempt without a new replica choice goes to the leader or not
    /// (a stale read moved to the leader after a lock).
    pub(crate) fn set_last_leader(&mut self, is_leader: bool) {
        self.last_leader = is_leader;
    }

    /// Whether an attempt was patched already (client-go `req.ReadType != ""`). A scan page
    /// sends every later attempt as a retry once this holds (`txnsnapshot/scan.go:254-257`).
    pub(crate) fn has_read_type(&self) -> bool {
        !self.read_type.is_empty()
    }
}

// go: client-go locate.patchRequestSource L1
/// client-go `patchRequestSource` (`internal/locate/region_request.go:2147-2168`), called before
/// each attempt once the target replica is chosen. TiKV limits by the last `_` part, so the
/// caller's source always stays at the end:
///
/// - first attempt: `{read_type}_{input}`, where `read_type` is `leader` or `follower`
///   (client-go `replicaSelector.replicaType`), prefixed `stale_` for a stale read;
/// - retry (`Context.is_retry_request`): `retry_{read_type}_{replica}_{input}`, with the first
///   attempt's `read_type` and this attempt's replica.
///
/// A request whose caller set no source is left alone (client-go skips the patch when
/// `InputRequestSource` is empty).
pub(crate) fn patch_request_source(
    ctx: &mut Option<kvrpcpb::Context>,
    state: &mut RequestSourceState,
    is_leader: bool,
) {
    let Some(ctx) = ctx.as_mut() else {
        return;
    };
    let input = state
        .input
        .get_or_insert_with(|| ctx.request_source.clone());
    if input.is_empty() {
        return;
    }
    state.last_leader = is_leader;
    let replica = if is_leader { "leader" } else { "follower" };
    ctx.request_source = if ctx.is_retry_request {
        format!("retry_{}_{replica}_{input}", state.read_type)
    } else {
        state.read_type = if ctx.stale_read {
            format!("stale_{replica}")
        } else {
            replica.to_owned()
        };
        format!("{}_{input}", state.read_type)
    };
}

/// Whether `peer` is the region's cached leader (client-go `replicaType`:
/// `target.peer.Id == region.GetLeaderPeerID()`).
pub(crate) fn is_leader_peer(region: &RegionWithLeader, peer: &metapb::Peer) -> bool {
    region.leader.as_ref().is_some_and(|l| l.id == peer.id)
}

/// The store a request is addressed to (`Context.peer.store_id`; client-go labels its RPC
/// metrics with it), 0 if not routed yet.
pub(crate) fn context_store_id(ctx: Option<&kvrpcpb::Context>) -> u64 {
    ctx.and_then(|c| c.peer.as_ref()).map_or(0, |p| p.store_id)
}

macro_rules! impl_request {
    ($name: ident, $resp: ident, $fun: ident, $label: literal, $cmd: ident) => {
        impl_request!(@impl $name, $resp, $fun, $label, $cmd, false, {});
    };
    ($name: ident, $resp: ident, $fun: ident, $label: literal, $cmd: ident, batch $batch: ident) => {
        impl_request!(@impl $name, $resp, $fun, $label, $cmd, false, {
            fn batch_cmd(&self, timeout: Duration) -> Option<(BatchCmd, Duration)> {
                let mut request = self.clone();
                let timeout = with_deadline(&mut request.context, timeout);
                Some((BatchCmd::$batch(request), timeout))
            }

            fn batch_response(
                &self,
                result: std::result::Result<BatchRespCmd, tonic::Status>,
                elapsed: Duration,
            ) -> Result<Box<dyn Any>> {
                let result = result.and_then(|cmd| match cmd {
                    BatchRespCmd::$batch(resp) => Ok(resp),
                    _ => Err(tonic::Status::internal("mismatched batch response")),
                });
                let wall_ns = result.as_ref().map_or(0, |r| {
                    <kvrpcpb::$resp as TikvWallTime>::tikv_wall_time_ns(r)
                });
                crate::metrics::rpc(
                    crate::metrics::CmdType::$cmd,
                    self.context.as_ref(),
                    context_store_id(self.context.as_ref()),
                    elapsed,
                    wall_ns,
                );
                result
                    .map(|r| Box::new(r) as Box<dyn Any>)
                    .map_err(Error::from)
            }
        });
    };
    ($name: ident, $resp: ident, $fun: ident, $label: literal, $cmd: ident, read, batch $batch: ident) => {
        impl_request!(@impl $name, $resp, $fun, $label, $cmd, true, {
            fn batch_cmd(&self, timeout: Duration) -> Option<(BatchCmd, Duration)> {
                let mut request = self.clone();
                let timeout = with_deadline(&mut request.context, timeout);
                Some((BatchCmd::$batch(request), timeout))
            }

            fn batch_response(
                &self,
                result: std::result::Result<BatchRespCmd, tonic::Status>,
                elapsed: Duration,
            ) -> Result<Box<dyn Any>> {
                let result = result.and_then(|cmd| match cmd {
                    BatchRespCmd::$batch(resp) => Ok(resp),
                    _ => Err(tonic::Status::internal("mismatched batch response")),
                });
                let wall_ns = result.as_ref().map_or(0, |r| {
                    <kvrpcpb::$resp as TikvWallTime>::tikv_wall_time_ns(r)
                });
                crate::metrics::rpc(
                    crate::metrics::CmdType::$cmd,
                    self.context.as_ref(),
                    context_store_id(self.context.as_ref()),
                    elapsed,
                    wall_ns,
                );
                crate::metrics::stale_read_traffic(
                    self.context.as_ref(),
                    || prost::Message::encoded_len(self),
                    || result.as_ref().ok().map(prost::Message::encoded_len),
                );
                result
                    .map(|r| Box::new(r) as Box<dyn Any>)
                    .map_err(Error::from)
            }
        });
    };
    (@impl $name: ident, $resp: ident, $fun: ident, $label: literal, $cmd: ident, $is_read: expr, { $($batch_fns: tt)* }) => {
        #[async_trait]
        impl Request for kvrpcpb::$name {
            async fn dispatch(
                &self,
                client: &TikvClient<Channel>,
                timeout: Duration,
            ) -> Result<Box<dyn Any>> {
                let mut request = self.clone();
                let timeout = with_deadline(&mut request.context, timeout);
                let mut req = request.into_request();
                req.set_timeout(timeout);
                let start = std::time::Instant::now();
                let result = client.clone().$fun(req).await;
                let wall_ns = result.as_ref().map_or(0, |r| {
                    <kvrpcpb::$resp as TikvWallTime>::tikv_wall_time_ns(r.get_ref())
                });
                crate::metrics::rpc(
                    crate::metrics::CmdType::$cmd,
                    self.context.as_ref(),
                    context_store_id(self.context.as_ref()),
                    start.elapsed(),
                    wall_ns,
                );
                crate::metrics::stale_read_traffic(
                    self.context.as_ref(),
                    || prost::Message::encoded_len(self),
                    || result.as_ref().ok().map(|r| prost::Message::encoded_len(r.get_ref())),
                );
                result
                    .map(|r| Box::new(r.into_inner()) as Box<dyn Any>)
                    .map_err(Error::from)
            }

            fn label(&self) -> &'static str {
                $label
            }

            fn as_any(&self) -> &dyn Any {
                self
            }

            fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
                Some(self)
            }

            fn is_read_req(&self) -> bool {
                $is_read
            }

            fn set_target(
                &mut self,
                region: &RegionWithLeader,
                peer: &metapb::Peer,
                replica_read: bool,
            ) {
                let is_read_req = self.is_read_req();
                apply_target_to_context(
                    &mut self.context,
                    region,
                    peer,
                    replica_read,
                    is_read_req,
                );
            }

            fn has_replica_read(&self) -> bool {
                self.context.as_ref().is_some_and(|c| c.replica_read)
            }

            fn clear_replica_read(&mut self) {
                if let Some(ctx) = self.context.as_mut() {
                    ctx.replica_read = false;
                }
            }

            fn set_stale_read(&mut self, stale_read: bool) {
                if self.is_read_req() {
                    self.context.get_or_insert_with(kvrpcpb::Context::default).stale_read =
                        stale_read;
                }
            }

            fn set_api_version(&mut self, api_version: kvrpcpb::ApiVersion) {
                let ctx = self.context.get_or_insert(kvrpcpb::Context::default());
                ctx.api_version = api_version.into();
            }

            fn set_lock_hints(&mut self, resolved: Vec<u64>, committed: Vec<u64>) {
                let ctx = self.context.get_or_insert(kvrpcpb::Context::default());
                ctx.resolved_locks = resolved;
                ctx.committed_locks = committed;
            }

            fn set_max_execution_duration(&mut self, duration: Duration) {
                let ctx = self.context.get_or_insert(kvrpcpb::Context::default());
                ctx.max_execution_duration_ms = duration.as_millis() as u64;
            }

            fn set_is_retry_request(&mut self, is_retry: bool) {
                let ctx = self.context.get_or_insert(kvrpcpb::Context::default());
                ctx.is_retry_request = is_retry;
            }

            fn set_source_stmt(&mut self, connection_id: u64, session_alias: &str) {
                let ctx = self.context.get_or_insert_with(kvrpcpb::Context::default);
                let src = ctx
                    .source_stmt
                    .get_or_insert_with(kvrpcpb::SourceStmt::default);
                src.connection_id = connection_id;
                src.session_alias = session_alias.to_owned();
            }

            fn kvrpc_context(&self) -> Option<&kvrpcpb::Context> {
                self.context.as_ref()
            }

            fn set_override_priority_if_unset(&mut self, priority: u64) {
                if priority == 0 {
                    return;
                }
                let rc = self
                    .context
                    .get_or_insert_with(kvrpcpb::Context::default)
                    .resource_control_context
                    .get_or_insert_with(kvrpcpb::ResourceControlContext::default);
                if rc.override_priority == 0 {
                    rc.override_priority = priority;
                }
            }

            fn patch_request_source(&mut self, state: &mut RequestSourceState, is_leader: bool) {
                if self.is_read_req() {
                    patch_request_source(&mut self.context, state, is_leader);
                }
            }

            $($batch_fns)*
        }
    };
}

// go: client-go tikvrpc.Request.RawGet L3
impl_request!(RawGetRequest, RawGetResponse, raw_get, "raw_get", RawGet, batch RawGet);
// go: client-go tikvrpc.Request.RawBatchGet L3
impl_request!(
    RawBatchGetRequest,
    RawBatchGetResponse,
    raw_batch_get,
    "raw_batch_get",
    RawBatchGet, batch RawBatchGet);
// go: client-go tikvrpc.Request.RawGetKeyTTL L3
impl_request!(
    RawGetKeyTtlRequest,
    RawGetKeyTtlResponse,
    raw_get_key_ttl,
    "raw_get_key_ttl",
    RawGetKeyTtl
);
// go: client-go tikvrpc.Request.RawPut L3
impl_request!(RawPutRequest, RawPutResponse, raw_put, "raw_put", RawPut, batch RawPut);
// go: client-go tikvrpc.Request.RawBatchPut L3
impl_request!(
    RawBatchPutRequest,
    RawBatchPutResponse,
    raw_batch_put,
    "raw_batch_put",
    RawBatchPut, batch RawBatchPut);
// go: client-go tikvrpc.Request.RawDelete L3
impl_request!(
    RawDeleteRequest,
    RawDeleteResponse,
    raw_delete,
    "raw_delete",
    RawDelete, batch RawDelete);
// go: client-go tikvrpc.Request.RawBatchDelete L3
impl_request!(
    RawBatchDeleteRequest,
    RawBatchDeleteResponse,
    raw_batch_delete,
    "raw_batch_delete",
    RawBatchDelete, batch RawBatchDelete);
// go: client-go tikvrpc.Request.RawScan L3
impl_request!(
    RawScanRequest,
    RawScanResponse,
    raw_scan,
    "raw_scan",
    RawScan, batch RawScan);
impl_request!(
    RawBatchScanRequest,
    RawBatchScanResponse,
    raw_batch_scan,
    "raw_batch_scan",
    RawBatchScan
);
// go: client-go tikvrpc.Request.RawDeleteRange L3
impl_request!(
    RawDeleteRangeRequest,
    RawDeleteRangeResponse,
    raw_delete_range,
    "raw_delete_range",
    RawDeleteRange, batch RawDeleteRange);
// go: client-go tikvrpc.Request.RawCompareAndSwap L3
impl_request!(
    RawCasRequest,
    RawCasResponse,
    raw_compare_and_swap,
    "raw_compare_and_swap",
    RawCompareAndSwap
);
impl_request!(
    RawCoprocessorRequest,
    RawCoprocessorResponse,
    raw_coprocessor,
    "raw_coprocessor",
    RawCoprocessor
);

// go: client-go tikvrpc.Request.Get L3
impl_request!(GetRequest, GetResponse, kv_get, "kv_get", Get, read, batch Get);
// go: client-go tikvrpc.Request.Scan L3
impl_request!(ScanRequest, ScanResponse, kv_scan, "kv_scan", Scan, read, batch Scan);
// go: client-go tikvrpc.Request.Prewrite L3
impl_request!(
    PrewriteRequest,
    PrewriteResponse,
    kv_prewrite,
    "kv_prewrite",
    Prewrite, batch Prewrite);
// go: client-go tikvrpc.Request.Commit L3
impl_request!(
    CommitRequest,
    CommitResponse,
    kv_commit,
    "kv_commit",
    Commit, batch Commit);
impl_request!(
    // go: client-go tikvrpc.Request.BatchGet L3
    BatchGetRequest,
    BatchGetResponse,
    kv_batch_get,
    "kv_batch_get",
    BatchGet, read, batch BatchGet);
// go: client-go tikvrpc.Request.BatchRollback L3
impl_request!(
    BatchRollbackRequest,
    BatchRollbackResponse,
    kv_batch_rollback,
    "kv_batch_rollback",
    BatchRollback, batch BatchRollback);
// go: client-go tikvrpc.Request.PessimisticRollback L3
impl_request!(
    PessimisticRollbackRequest,
    PessimisticRollbackResponse,
    kv_pessimistic_rollback,
    "kv_pessimistic_rollback",
    PessimisticRollback, batch PessimisticRollback);
// go: client-go tikvrpc.Request.ResolveLock L3
impl_request!(
    ResolveLockRequest,
    ResolveLockResponse,
    kv_resolve_lock,
    "kv_resolve_lock",
    ResolveLock, batch ResolveLock);
// go: client-go tikvrpc.Request.ScanLock L3
impl_request!(
    ScanLockRequest,
    ScanLockResponse,
    kv_scan_lock,
    "kv_scan_lock",
    ScanLock, batch ScanLock);
// go: client-go tikvrpc.Request.PessimisticLock L3
impl_request!(
    PessimisticLockRequest,
    PessimisticLockResponse,
    kv_pessimistic_lock,
    "kv_pessimistic_lock",
    PessimisticLock, batch PessimisticLock);
// go: client-go tikvrpc.Request.TxnHeartBeat L3
impl_request!(
    TxnHeartBeatRequest,
    TxnHeartBeatResponse,
    kv_txn_heart_beat,
    "kv_txn_heart_beat",
    TxnHeartBeat, batch TxnHeartBeat);
// go: client-go tikvrpc.Request.CheckTxnStatus L3
impl_request!(
    CheckTxnStatusRequest,
    CheckTxnStatusResponse,
    kv_check_txn_status,
    "kv_check_txn_status",
    CheckTxnStatus, batch CheckTxnStatus);
// go: client-go tikvrpc.Request.CheckSecondaryLocks L3
impl_request!(
    CheckSecondaryLocksRequest,
    CheckSecondaryLocksResponse,
    kv_check_secondary_locks,
    "kv_check_secondary_locks_request",
    CheckSecondaryLocks, batch CheckSecondaryLocks);
// go: client-go tikvrpc.Request.GC L3
impl_request!(GcRequest, GcResponse, kv_gc, "kv_gc", Gc, batch Gc);
// go: client-go tikvrpc.Request.DeleteRange L3
impl_request!(
    DeleteRangeRequest,
    DeleteRangeResponse,
    kv_delete_range,
    "kv_delete_range",
    DeleteRange, batch DeleteRange);
// go: client-go tikvrpc.Request.UnsafeDestroyRange L3
impl_request!(
    UnsafeDestroyRangeRequest,
    UnsafeDestroyRangeResponse,
    unsafe_destroy_range,
    "unsafe_destroy_range",
    UnsafeDestroyRange
);
// go: client-go tikvrpc.Request.MvccGetByKey L3
impl_request!(
    MvccGetByKeyRequest,
    MvccGetByKeyResponse,
    mvcc_get_by_key,
    "kv_mvcc_get_by_key",
    MvccGetByKey
);
// go: client-go tikvrpc.Request.MvccGetByStartTs L3
impl_request!(
    MvccGetByStartTsRequest,
    MvccGetByStartTsResponse,
    mvcc_get_by_start_ts,
    "kv_mvcc_get_by_start_ts",
    MvccGetByStartTs
);

// go: client-go tikvrpc.Request.StoreSafeTS L2
#[async_trait]
impl Request for kvrpcpb::StoreSafeTsRequest {
    async fn dispatch(
        &self,
        client: &TikvClient<Channel>,
        timeout: Duration,
    ) -> Result<Box<dyn Any>> {
        let mut req = self.clone().into_request();
        req.set_timeout(timeout);
        let start = std::time::Instant::now();
        let result = client.clone().get_store_safe_ts(req).await;
        // client-go sends `StoreSafeTS` from the safe-ts updater, whose context is
        // `WithInternalSourceType(ctx, InternalTxnGC)`, so its `Context.RequestSource` is
        // `internal_gc` (`tikv/kv.go:716`, `:779`).
        let ctx = kvrpcpb::Context {
            request_source: "internal_gc".to_owned(),
            ..Default::default()
        };
        crate::metrics::rpc(
            crate::metrics::CmdType::StoreSafeTs,
            Some(&ctx),
            0,
            start.elapsed(),
            0,
        );
        result
            .map(|r| Box::new(r.into_inner()) as Box<dyn Any>)
            .map_err(Error::from)
    }

    fn label(&self) -> &'static str {
        "store_safe_ts"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn set_target(
        &mut self,
        _region: &RegionWithLeader,
        _peer: &metapb::Peer,
        _replica_read: bool,
    ) {
    }

    fn set_leader(&mut self, _leader: &RegionWithLeader) -> Result<()> {
        Ok(())
    }

    fn set_api_version(&mut self, _api_version: kvrpcpb::ApiVersion) {}
}

// go: client-go tikvrpc.Request.LockWaitInfo L2
#[async_trait]
impl Request for kvrpcpb::GetLockWaitInfoRequest {
    async fn dispatch(
        &self,
        client: &TikvClient<Channel>,
        timeout: Duration,
    ) -> Result<Box<dyn Any>> {
        let mut req = self.clone().into_request();
        req.set_timeout(timeout);
        client
            .clone()
            .get_lock_wait_info(req)
            .await
            .map(|r| Box::new(r.into_inner()) as Box<dyn Any>)
            .map_err(Error::from)
    }

    fn label(&self) -> &'static str {
        "get_lock_wait_info"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn set_target(
        &mut self,
        _region: &RegionWithLeader,
        _peer: &metapb::Peer,
        _replica_read: bool,
    ) {
    }

    fn set_leader(&mut self, _leader: &RegionWithLeader) -> Result<()> {
        Ok(())
    }

    fn set_api_version(&mut self, _api_version: kvrpcpb::ApiVersion) {}
}

// go: client-go tikvrpc.Request.TiFlashSystemTable L2
#[async_trait]
impl Request for kvrpcpb::TiFlashSystemTableRequest {
    async fn dispatch(
        &self,
        client: &TikvClient<Channel>,
        timeout: Duration,
    ) -> Result<Box<dyn Any>> {
        let mut req = self.clone().into_request();
        req.set_timeout(timeout);
        client
            .clone()
            .get_ti_flash_system_table(req)
            .await
            .map(|r| Box::new(r.into_inner()) as Box<dyn Any>)
            .map_err(Error::from)
    }

    fn label(&self) -> &'static str {
        "get_ti_flash_system_table"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn default_timeout(&self) -> Duration {
        Duration::from_secs(300)
    }

    fn set_target(
        &mut self,
        _region: &RegionWithLeader,
        _peer: &metapb::Peer,
        _replica_read: bool,
    ) {
    }

    fn set_leader(&mut self, _leader: &RegionWithLeader) -> Result<()> {
        Ok(())
    }

    fn set_api_version(&mut self, _api_version: kvrpcpb::ApiVersion) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::metapb::RegionEpoch;

    // go: client-go locate.patchRequestSource L2
    // The `{first}_test` / `retry_{first}_{retry}_test` shapes of client-go
    // `TestRetryRequestSource` (`region_request3_test.go:1285-1362`), plus stale reads and a
    // request without a source.
    #[test]
    fn patch_request_source_follows_client_go() {
        let ctx = |source: &str, retry: bool, stale: bool| {
            Some(kvrpcpb::Context {
                request_source: source.to_owned(),
                is_retry_request: retry,
                stale_read: stale,
                ..Default::default()
            })
        };
        let source = |ctx: &Option<kvrpcpb::Context>| ctx.as_ref().unwrap().request_source.clone();

        // First attempt to the leader, then a retry on a follower: the retry keeps the first
        // read type and names this attempt's replica; the caller's source stays last.
        let mut state = RequestSourceState::default();
        let mut first = ctx("external_Select", false, false);
        patch_request_source(&mut first, &mut state, true);
        assert_eq!(source(&first), "leader_external_Select");
        assert!(state.has_read_type());
        // A retry starts again from the caller's context, so the input is not patched twice.
        let mut retry = ctx("external_Select", true, false);
        patch_request_source(&mut retry, &mut state, false);
        assert_eq!(source(&retry), "retry_leader_follower_external_Select");
        // Patching a context that was already patched still uses the caller's source.
        patch_request_source(&mut retry, &mut state, true);
        assert_eq!(source(&retry), "retry_leader_leader_external_Select");

        let mut state = RequestSourceState::default();
        let mut follower = ctx("internal_stats", false, false);
        patch_request_source(&mut follower, &mut state, false);
        assert_eq!(source(&follower), "follower_internal_stats");

        let mut state = RequestSourceState::default();
        let mut stale = ctx("external_Select", false, true);
        patch_request_source(&mut stale, &mut state, false);
        assert_eq!(source(&stale), "stale_follower_external_Select");
        let mut stale_retry = ctx("external_Select", true, true);
        patch_request_source(&mut stale_retry, &mut state, true);
        assert_eq!(
            source(&stale_retry),
            "retry_stale_follower_leader_external_Select"
        );

        // No caller source: left alone, and later attempts are not marked as patched.
        let mut state = RequestSourceState::default();
        let mut empty = ctx("", false, false);
        patch_request_source(&mut empty, &mut state, true);
        assert_eq!(source(&empty), "");
        assert!(!state.has_read_type());
        let mut none = None;
        patch_request_source(&mut none, &mut RequestSourceState::default(), true);
        assert!(none.is_none());
    }

    fn sample_region_and_peer() -> (RegionWithLeader, metapb::Peer) {
        let leader = metapb::Peer {
            id: 1,
            store_id: 41,
            ..Default::default()
        };
        let follower = metapb::Peer {
            id: 2,
            store_id: 44,
            ..Default::default()
        };
        let region = RegionWithLeader::new(
            metapb::Region {
                id: 7,
                region_epoch: Some(RegionEpoch {
                    conf_ver: 3,
                    version: 9,
                }),
                peers: vec![leader.clone(), follower.clone()],
                ..Default::default()
            },
            Some(leader),
        );
        (region, follower)
    }

    #[test]
    fn is_read_req_and_set_target_enforce_read_only_and_clear_stale_read() {
        let (region, follower) = sample_region_and_peer();

        let mut get_req = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                stale_read: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(get_req.is_read_req());
        get_req.set_target(&region, &follower, true);
        let ctx = get_req.context.as_ref().unwrap();
        assert_eq!(ctx.region_id, 7);
        assert_eq!(ctx.region_epoch.as_ref().map(|e| e.version), Some(9));
        assert_eq!(ctx.peer.as_ref(), Some(&follower));
        assert!(ctx.replica_read);
        assert!(!ctx.stale_read);

        let mut batch_get_req = kvrpcpb::BatchGetRequest::default();
        assert!(batch_get_req.is_read_req());
        batch_get_req.set_target(&region, &follower, true);
        assert!(batch_get_req.has_replica_read());
        assert!(!batch_get_req.context.as_ref().unwrap().stale_read);

        let mut scan_req = kvrpcpb::ScanRequest::default();
        assert!(scan_req.is_read_req());
        scan_req.set_target(&region, &follower, false);
        assert!(!scan_req.has_replica_read());
        assert!(!scan_req.context.as_ref().unwrap().stale_read);

        let mut copr_req = crate::transaction::coprocessor::CoprocessorRpc {
            inner: Default::default(),
            timeout: Duration::from_secs(1),
        };
        assert!(copr_req.is_read_req());
        copr_req.set_target(&region, &follower, true);
        assert!(copr_req.has_replica_read());
        assert!(!copr_req.inner.context.as_ref().unwrap().stale_read);

        // Writes, 2PC, lock-resolver, and Raw requests never enable replica_read.
        let mut prewrite = kvrpcpb::PrewriteRequest {
            context: Some(kvrpcpb::Context {
                replica_read: true,
                stale_read: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!prewrite.is_read_req());
        prewrite.set_target(&region, &follower, true);
        let prewrite_ctx = prewrite.context.as_ref().unwrap();
        assert_eq!(prewrite_ctx.peer.as_ref(), Some(&follower));
        assert!(!prewrite_ctx.replica_read);
        assert!(!prewrite_ctx.stale_read);

        let mut commit = kvrpcpb::CommitRequest::default();
        assert!(!commit.is_read_req());
        commit.set_target(&region, &follower, true);
        assert!(!commit.has_replica_read());

        let mut check_txn = kvrpcpb::CheckTxnStatusRequest::default();
        assert!(!check_txn.is_read_req());
        check_txn.set_target(&region, &follower, true);
        assert!(!check_txn.has_replica_read());

        let mut raw_get = kvrpcpb::RawGetRequest::default();
        assert!(!raw_get.is_read_req());
        raw_get.set_target(&region, &follower, true);
        assert!(!raw_get.has_replica_read());

        let mut raw_copr = kvrpcpb::RawCoprocessorRequest::default();
        assert!(!raw_copr.is_read_req());
        raw_copr.set_target(&region, &follower, true);
        assert!(!raw_copr.has_replica_read());

        assert!(!kvrpcpb::ResolveLockRequest::default().is_read_req());
        assert!(!kvrpcpb::ScanLockRequest::default().is_read_req());
        assert!(!kvrpcpb::PessimisticLockRequest::default().is_read_req());
        assert!(!kvrpcpb::RawPutRequest::default().is_read_req());
        assert!(!kvrpcpb::StoreSafeTsRequest::default().is_read_req());

        let lock_wait = kvrpcpb::GetLockWaitInfoRequest::default();
        assert!(!lock_wait.is_read_req());
        assert_eq!(lock_wait.label(), "get_lock_wait_info");
        assert_eq!(lock_wait.default_timeout(), READ_TIMEOUT_SHORT);

        let tiflash_sys = kvrpcpb::TiFlashSystemTableRequest::default();
        assert!(!tiflash_sys.is_read_req());
        assert_eq!(tiflash_sys.label(), "get_ti_flash_system_table");
        assert_eq!(tiflash_sys.default_timeout(), Duration::from_secs(300));
    }
}
