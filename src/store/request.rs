// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::any::Any;
use std::time::Duration;

use async_trait::async_trait;
use tonic::transport::Channel;
use tonic::IntoRequest;

use crate::proto::kvrpcpb;
use crate::proto::tikvpb::tikv_client::TikvClient;
use crate::store::batch::BatchCmd;
use crate::store::batch::BatchRespCmd;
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
    fn set_leader(&mut self, leader: &RegionWithLeader) -> Result<()>;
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
    /// The request as a command of a `BatchCommands` stream, with its RPC timeout, or `None`
    /// if client-go sends it as a unary RPC (client-go `tikvrpc.Request.ToBatchCommandsRequest`,
    /// tikvrpc/tikvrpc.go:639-706). `timeout` is the default RPC timeout, as in
    /// [`Request::dispatch`].
    fn batch_cmd(&self, _timeout: Duration) -> Option<(BatchCmd, Duration)> {
        None
    }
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
                exec_details_wall_time_ns(self.exec_details_v2.as_ref())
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
    MvccGetByKeyResponse
);

/// The store a request is addressed to (`Context.peer.store_id`; client-go labels its RPC
/// metrics with it), 0 if not routed yet.
pub(crate) fn context_store_id(ctx: Option<&kvrpcpb::Context>) -> u64 {
    ctx.and_then(|c| c.peer.as_ref()).map_or(0, |p| p.store_id)
}

macro_rules! impl_request {
    ($name: ident, $resp: ident, $fun: ident, $label: literal, $cmd: ident) => {
        impl_request!(@impl $name, $resp, $fun, $label, $cmd, {});
    };
    ($name: ident, $resp: ident, $fun: ident, $label: literal, $cmd: ident, batch $batch: ident) => {
        impl_request!(@impl $name, $resp, $fun, $label, $cmd, {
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
    (@impl $name: ident, $resp: ident, $fun: ident, $label: literal, $cmd: ident, { $($batch_fns: tt)* }) => {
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
                    context_store_id(self.context.as_ref()),
                    start.elapsed(),
                    wall_ns,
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

            fn set_leader(&mut self, leader: &RegionWithLeader) -> Result<()> {
                let ctx = self.context.get_or_insert(kvrpcpb::Context::default());
                let leader_peer = leader.leader.as_ref().ok_or(Error::LeaderNotFound {
                    region: leader.ver_id(),
                })?;
                ctx.region_id = leader.region.id;
                ctx.region_epoch = leader.region.region_epoch.clone();
                ctx.peer = Some(leader_peer.clone());
                Ok(())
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

            $($batch_fns)*
        }
    };
}

impl_request!(RawGetRequest, RawGetResponse, raw_get, "raw_get", RawGet, batch RawGet);
impl_request!(
    RawBatchGetRequest,
    RawBatchGetResponse,
    raw_batch_get,
    "raw_batch_get",
    RawBatchGet, batch RawBatchGet);
impl_request!(
    RawGetKeyTtlRequest,
    RawGetKeyTtlResponse,
    raw_get_key_ttl,
    "raw_get_key_ttl",
    RawGetKeyTtl
);
impl_request!(RawPutRequest, RawPutResponse, raw_put, "raw_put", RawPut, batch RawPut);
impl_request!(
    RawBatchPutRequest,
    RawBatchPutResponse,
    raw_batch_put,
    "raw_batch_put",
    RawBatchPut, batch RawBatchPut);
impl_request!(
    RawDeleteRequest,
    RawDeleteResponse,
    raw_delete,
    "raw_delete",
    RawDelete, batch RawDelete);
impl_request!(
    RawBatchDeleteRequest,
    RawBatchDeleteResponse,
    raw_batch_delete,
    "raw_batch_delete",
    RawBatchDelete, batch RawBatchDelete);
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
impl_request!(
    RawDeleteRangeRequest,
    RawDeleteRangeResponse,
    raw_delete_range,
    "raw_delete_range",
    RawDeleteRange, batch RawDeleteRange);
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

impl_request!(GetRequest, GetResponse, kv_get, "kv_get", Get, batch Get);
impl_request!(ScanRequest, ScanResponse, kv_scan, "kv_scan", Scan, batch Scan);
impl_request!(
    PrewriteRequest,
    PrewriteResponse,
    kv_prewrite,
    "kv_prewrite",
    Prewrite, batch Prewrite);
impl_request!(
    CommitRequest,
    CommitResponse,
    kv_commit,
    "kv_commit",
    Commit, batch Commit);
impl_request!(
    BatchGetRequest,
    BatchGetResponse,
    kv_batch_get,
    "kv_batch_get",
    BatchGet, batch BatchGet);
impl_request!(
    BatchRollbackRequest,
    BatchRollbackResponse,
    kv_batch_rollback,
    "kv_batch_rollback",
    BatchRollback, batch BatchRollback);
impl_request!(
    PessimisticRollbackRequest,
    PessimisticRollbackResponse,
    kv_pessimistic_rollback,
    "kv_pessimistic_rollback",
    PessimisticRollback, batch PessimisticRollback);
impl_request!(
    ResolveLockRequest,
    ResolveLockResponse,
    kv_resolve_lock,
    "kv_resolve_lock",
    ResolveLock, batch ResolveLock);
impl_request!(
    ScanLockRequest,
    ScanLockResponse,
    kv_scan_lock,
    "kv_scan_lock",
    ScanLock, batch ScanLock);
impl_request!(
    PessimisticLockRequest,
    PessimisticLockResponse,
    kv_pessimistic_lock,
    "kv_pessimistic_lock",
    PessimisticLock, batch PessimisticLock);
impl_request!(
    TxnHeartBeatRequest,
    TxnHeartBeatResponse,
    kv_txn_heart_beat,
    "kv_txn_heart_beat",
    TxnHeartBeat, batch TxnHeartBeat);
impl_request!(
    CheckTxnStatusRequest,
    CheckTxnStatusResponse,
    kv_check_txn_status,
    "kv_check_txn_status",
    CheckTxnStatus, batch CheckTxnStatus);
impl_request!(
    CheckSecondaryLocksRequest,
    CheckSecondaryLocksResponse,
    kv_check_secondary_locks,
    "kv_check_secondary_locks_request",
    CheckSecondaryLocks, batch CheckSecondaryLocks);
impl_request!(GcRequest, GcResponse, kv_gc, "kv_gc", Gc, batch Gc);
impl_request!(
    DeleteRangeRequest,
    DeleteRangeResponse,
    kv_delete_range,
    "kv_delete_range",
    DeleteRange, batch DeleteRange);
impl_request!(
    UnsafeDestroyRangeRequest,
    UnsafeDestroyRangeResponse,
    unsafe_destroy_range,
    "unsafe_destroy_range",
    UnsafeDestroyRange
);
impl_request!(
    MvccGetByKeyRequest,
    MvccGetByKeyResponse,
    mvcc_get_by_key,
    "kv_mvcc_get_by_key",
    MvccGetByKey
);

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
        crate::metrics::rpc(crate::metrics::CmdType::StoreSafeTs, 0, start.elapsed(), 0);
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

    fn set_leader(&mut self, _leader: &RegionWithLeader) -> Result<()> {
        Ok(())
    }

    fn set_api_version(&mut self, _api_version: kvrpcpb::ApiVersion) {}
}
