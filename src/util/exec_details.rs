// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-statement execution timing details (`client-go` `util.ExecDetails`,
//! `util/execdetails.go:365-368`, `util/pd_interceptor.go:54-139`,
//! `internal/client/client.go:598-610`, `config/retry/backoff.go:213-218`) and per-snapshot
//! opt-in runtime stats (`client-go` `txnsnapshot.SnapshotRuntimeStats` / `util.TimeDetail`,
//! `util/execdetails.go:640-729`, `txnkv/txnsnapshot/snapshot.go:404-450, 858-885, 938-946,
//! 1274-1382`).

use std::any::Any;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use crate::proto::coprocessor;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::store::BatchRespCmd;

/// Opt-in callback invoked with the target TiKV store address (`host:port`) immediately before
/// each KV or coprocessor RPC attempt (`client-go` `interceptor.RPCInterceptor`, used by TiDB
/// Top SQL `KvExecCounter`, `pkg/util/topsql/stmtstats/kv_exec_count.go:51-60`).
// go: client-go interceptor.RPCInterceptor L3
#[derive(Clone)]
pub struct RpcTargetObserver(Arc<dyn Fn(&str) + Send + Sync>);

impl RpcTargetObserver {
    /// Creates a new [`RpcTargetObserver`] wrapping `f`.
    pub fn new<F>(f: F) -> Self
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        Self(Arc::new(f))
    }

    /// Invokes the underlying callback with `store_addr`.
    #[inline]
    pub fn observe(&self, store_addr: &str) {
        (self.0)(store_addr);
    }
}

impl std::fmt::Debug for RpcTargetObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RpcTargetObserver(..)")
    }
}

impl PartialEq for RpcTargetObserver {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for RpcTargetObserver {}

/// Per-attempt TiKV RPC trace details passed to [`RpcTraceObserver`] after each KV or
/// coprocessor RPC attempt completes (`client-go` `RPCClient.sendRequest`,
/// `buildSpanInfoFromResp`, `batchRecvLoop`, and `RegionRequestSender.SendReqCtx`:
/// `internal/client/client.go:576-617`, `internal/client/client_batch.go:1084`,
/// `internal/locate/region_request.go:986`).
// go: client-go client.RPCClient.sendRequest L3
#[derive(Clone, Debug, PartialEq)]
pub struct RpcTraceEvent {
    /// Monotonic grouping ID identifying one `client-go` `RegionRequestSender.SendReqCtx` call:
    /// in-loop retries (`NotLeader(hint)`, `ServerIsBusy`, `StaleCommand`, replica-read failover,
    /// etc.) share the same `send_seq`, while each shard of a multi-region request and any outer
    /// re-split/reload (`EpochNotMatch`, `RegionNotFound`, `NotLeader(None)`, post-lock retry)
    /// receives a distinct `send_seq` even if `region_id` is unchanged.
    pub send_seq: u64,
    /// Zero-based attempt index within [`Self::send_seq`] (`0` for the first attempt, `1` for
    /// the first in-loop retry, etc.).
    pub attempt: u32,
    /// Target TiKV region ID (`Context.region_id` / `req.RegionId`).
    pub region_id: u64,
    /// Target TiKV store address (`host:port`).
    pub store_addr: String,
    /// `client-go` `tikvrpc.CmdType.String()` (e.g. `"Get"`, `"BatchGet"`, `"Scan"`, `"Cop"`).
    pub cmd_type: &'static str,
    /// Wall-clock timestamp captured immediately before dispatching the RPC attempt.
    pub start: SystemTime,
    /// Monotonic elapsed duration of the RPC attempt.
    pub duration: Duration,
    /// TiKV server-side `ExecDetailsV2` payload from the response, if present (including
    /// responses carrying a `region_error` or `key_error`, matching `client-go`
    /// `buildSpanInfoFromResp` running in `defer`). `None` on transport error or for
    /// responses without `exec_details_v2`.
    pub exec_details_v2: Option<kvrpcpb::ExecDetailsV2>,
    /// When the attempt was served over a `BatchCommands` stream, the Go protobuf response
    /// wrapper type name (e.g. `"*tikvpb.BatchCommandsResponse_Response_Get"`) and the batch's
    /// total `responses.len()`, matching `client-go` `batchRecvLoop` (`client_batch.go:1084`:
    /// `receive %T response with other %d batched requests from %s`). `None` for unary RPCs or
    /// transport errors before a batch response was received.
    pub batch_receive: Option<(&'static str, usize)>,
}

static NEXT_RPC_TRACE_SEND_SEQ: AtomicU64 = AtomicU64::new(1);

/// Allocates a globally unique non-zero [`RpcTraceEvent::send_seq`] grouping key.
/// Only called when an [`RpcTraceObserver`] is attached.
pub(crate) fn next_rpc_trace_send_seq() -> u64 {
    NEXT_RPC_TRACE_SEND_SEQ.fetch_add(1, Ordering::Relaxed)
}

/// Opt-in callback invoked with [`RpcTraceEvent`] after each KV or coprocessor RPC attempt
/// completes (`client-go` OpenTracing RPC span + `buildSpanInfoFromResp` + `batchRecvLoop`
/// receive event, used by TiDB `TRACE`).
// go: client-go client.buildSpanInfoFromResp L3
#[derive(Clone)]
pub struct RpcTraceObserver(Arc<dyn Fn(&RpcTraceEvent) + Send + Sync>);

impl RpcTraceObserver {
    /// Creates a new [`RpcTraceObserver`] wrapping `f`.
    pub fn new<F>(f: F) -> Self
    where
        F: Fn(&RpcTraceEvent) + Send + Sync + 'static,
    {
        Self(Arc::new(f))
    }

    /// Invokes the underlying callback with `event`.
    #[inline]
    pub fn observe(&self, event: &RpcTraceEvent) {
        (self.0)(event);
    }
}

impl std::fmt::Debug for RpcTraceObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RpcTraceObserver(..)")
    }
}

impl PartialEq for RpcTraceObserver {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for RpcTraceObserver {}

/// Connection and session-alias metadata injected into `kvrpcpb::Context.source_stmt`
/// on outbound TiKV RPCs (mirroring TiDB `injectTraceClient`,
/// `pkg/store/driver/tikv_driver.go:416-446`).
///
/// Only `connection_id` and `session_alias` are written; any pre-existing `start_ts` or
/// `stmt_id` on `Context.source_stmt` is preserved.
// go: tidb driver.injectTraceClient L2
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceStmtInfo {
    pub connection_id: u64,
    pub session_alias: String,
}

impl SourceStmtInfo {
    /// Creates a [`SourceStmtInfo`] with the given `connection_id` and `session_alias`.
    pub fn new(connection_id: u64, session_alias: impl Into<String>) -> Self {
        Self {
            connection_id,
            session_alias: session_alias.into(),
        }
    }
}

/// Maps an internal [`Request::label`](crate::store::Request::label) to `client-go`
/// `tikvrpc.CmdType.String()` (`tikvrpc/tikvrpc.go:129-174`).
// go: client-go tikvrpc.CmdType.String L2
pub(crate) fn cmd_type_from_label(label: &'static str) -> &'static str {
    match label {
        "kv_get" => "Get",
        "kv_scan" => "Scan",
        "kv_prewrite" => "Prewrite",
        "kv_commit" => "Commit",
        "kv_batch_get" => "BatchGet",
        "kv_batch_rollback" => "BatchRollback",
        "kv_pessimistic_rollback" => "PessimisticRollback",
        "kv_resolve_lock" => "ResolveLock",
        "kv_scan_lock" => "ScanLock",
        "kv_pessimistic_lock" => "PessimisticLock",
        "kv_txn_heart_beat" => "TxnHeartBeat",
        "kv_check_txn_status" => "CheckTxnStatus",
        "kv_check_secondary_locks_request" => "CheckSecondaryLocks",
        "kv_gc" => "GC",
        "kv_delete_range" => "DeleteRange",
        "unsafe_destroy_range" => "UnsafeDestroyRange",
        "kv_mvcc_get_by_key" => "MvccGetByKey",
        "kv_mvcc_get_by_start_ts" => "MvccGetByStartTs",
        "coprocessor" => "Cop",
        "raw_get" => "RawGet",
        "raw_batch_get" => "RawBatchGet",
        "raw_get_key_ttl" => "RawGetKeyTTL",
        "raw_put" => "RawPut",
        "raw_batch_put" => "RawBatchPut",
        "raw_delete" => "RawDelete",
        "raw_batch_delete" => "RawBatchDelete",
        "raw_scan" => "RawScan",
        "raw_batch_scan" => "RawBatchScan",
        "raw_delete_range" => "RawDeleteRange",
        "raw_compare_and_swap" => "RawCompareAndSwap",
        "raw_coprocessor" => "RawCoprocessor",
        "store_safe_ts" => "StoreSafeTS",
        "get_lock_wait_info" => "LockWaitInfo",
        "get_ti_flash_system_table" => "GetTiFlashSystemTable",
        _ => "Unknown",
    }
}

/// Extracts `region_error` from any TiKV KV or coprocessor response, matching `client-go`
/// `tikvrpc.Response.GetRegionError` (`tikvrpc/tikvrpc.go`).
// go: client-go tikvrpc.Response.GetRegionError L2
pub(crate) fn extract_region_error(resp: &dyn Any) -> Option<&errorpb::Error> {
    if let Some(r) = resp.downcast_ref::<kvrpcpb::GetResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::BatchGetResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::ScanResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<coprocessor::Response>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::PrewriteResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::CommitResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::ResolveLockResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::CheckTxnStatusResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::CheckSecondaryLocksResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::PessimisticLockResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::PessimisticRollbackResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::BatchRollbackResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::ScanLockResponse>() {
        return r.region_error.as_deref();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::TxnHeartBeatResponse>() {
        return r.region_error.as_deref();
    }
    None
}

/// Extracts `ExecDetailsV2` from any TiKV KV or coprocessor response, regardless of
/// `region_error` or `key_error` (matching `client-go` `tikvrpc.Response.GetExecDetailsV2`
/// called by `buildSpanInfoFromResp` in `RPCClient.sendRequest`'s `defer`).
// go: client-go tikvrpc.Response.GetExecDetailsV2 L2
pub(crate) fn extract_exec_details_v2(resp: &dyn Any) -> Option<kvrpcpb::ExecDetailsV2> {
    if let Some(r) = resp.downcast_ref::<kvrpcpb::GetResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::BatchGetResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<coprocessor::Response>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::PrewriteResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::CommitResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::PessimisticLockResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::PessimisticRollbackResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::BatchRollbackResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::ResolveLockResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::ScanLockResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::TxnHeartBeatResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::CheckTxnStatusResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::CheckSecondaryLocksResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::FlushResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<kvrpcpb::BufferBatchGetResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    if let Some(r) = resp.downcast_ref::<coprocessor::StoreBatchTaskResponse>() {
        return r.exec_details_v2.as_deref().cloned();
    }
    None
}

/// Returns the Go protobuf wrapper type name printed by `fmt.Sprintf("%T", responses[i].GetCmd())`
/// in `client-go` `batchRecvLoop` (`internal/client/client_batch.go:1084`).
// go: client-go client.batchCommandsClient.batchRecvLoop L2
pub(crate) fn batch_resp_go_type(cmd: &BatchRespCmd) -> &'static str {
    match cmd {
        BatchRespCmd::Get(_) => "*tikvpb.BatchCommandsResponse_Response_Get",
        BatchRespCmd::Scan(_) => "*tikvpb.BatchCommandsResponse_Response_Scan",
        BatchRespCmd::Prewrite(_) => "*tikvpb.BatchCommandsResponse_Response_Prewrite",
        BatchRespCmd::Commit(_) => "*tikvpb.BatchCommandsResponse_Response_Commit",
        BatchRespCmd::Import(_) => "*tikvpb.BatchCommandsResponse_Response_Import",
        BatchRespCmd::Cleanup(_) => "*tikvpb.BatchCommandsResponse_Response_Cleanup",
        BatchRespCmd::BatchGet(_) => "*tikvpb.BatchCommandsResponse_Response_BatchGet",
        BatchRespCmd::BatchRollback(_) => "*tikvpb.BatchCommandsResponse_Response_BatchRollback",
        BatchRespCmd::ScanLock(_) => "*tikvpb.BatchCommandsResponse_Response_ScanLock",
        BatchRespCmd::ResolveLock(_) => "*tikvpb.BatchCommandsResponse_Response_ResolveLock",
        BatchRespCmd::Gc(_) => "*tikvpb.BatchCommandsResponse_Response_GC",
        BatchRespCmd::DeleteRange(_) => "*tikvpb.BatchCommandsResponse_Response_DeleteRange",
        BatchRespCmd::RawGet(_) => "*tikvpb.BatchCommandsResponse_Response_RawGet",
        BatchRespCmd::RawBatchGet(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchGet",
        BatchRespCmd::RawPut(_) => "*tikvpb.BatchCommandsResponse_Response_RawPut",
        BatchRespCmd::RawBatchPut(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchPut",
        BatchRespCmd::RawDelete(_) => "*tikvpb.BatchCommandsResponse_Response_RawDelete",
        BatchRespCmd::RawBatchDelete(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchDelete",
        BatchRespCmd::RawScan(_) => "*tikvpb.BatchCommandsResponse_Response_RawScan",
        BatchRespCmd::RawDeleteRange(_) => "*tikvpb.BatchCommandsResponse_Response_RawDeleteRange",
        BatchRespCmd::RawBatchScan(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchScan",
        BatchRespCmd::Coprocessor(_) => "*tikvpb.BatchCommandsResponse_Response_Coprocessor",
        BatchRespCmd::PessimisticLock(_) => {
            "*tikvpb.BatchCommandsResponse_Response_PessimisticLock"
        }
        BatchRespCmd::PessimisticRollback(_) => {
            "*tikvpb.BatchCommandsResponse_Response_PessimisticRollback"
        }
        BatchRespCmd::CheckTxnStatus(_) => "*tikvpb.BatchCommandsResponse_Response_CheckTxnStatus",
        BatchRespCmd::TxnHeartBeat(_) => "*tikvpb.BatchCommandsResponse_Response_TxnHeartBeat",
        BatchRespCmd::CheckSecondaryLocks(_) => {
            "*tikvpb.BatchCommandsResponse_Response_CheckSecondaryLocks"
        }
        BatchRespCmd::RawCoprocessor(_) => "*tikvpb.BatchCommandsResponse_Response_RawCoprocessor",
        BatchRespCmd::FlashbackToVersion(_) => {
            "*tikvpb.BatchCommandsResponse_Response_FlashbackToVersion"
        }
        BatchRespCmd::PrepareFlashbackToVersion(_) => {
            "*tikvpb.BatchCommandsResponse_Response_PrepareFlashbackToVersion"
        }
        BatchRespCmd::Flush(_) => "*tikvpb.BatchCommandsResponse_Response_Flush",
        BatchRespCmd::BufferBatchGet(_) => "*tikvpb.BatchCommandsResponse_Response_BufferBatchGet",
        BatchRespCmd::GetHealthFeedback(_) => {
            "*tikvpb.BatchCommandsResponse_Response_GetHealthFeedback"
        }
        BatchRespCmd::BroadcastTxnStatus(_) => {
            "*tikvpb.BatchCommandsResponse_Response_BroadcastTxnStatus"
        }
        BatchRespCmd::Empty(_) => "*tikvpb.BatchCommandsResponse_Response_Empty",
    }
}

tokio::task_local! {
    static BATCH_RECEIVE: Cell<Option<(&'static str, usize)>>;
}

/// Runs `fut` with a per-attempt task-local slot that captures `(go_resp_type, batch_len)` if the
/// underlying `KvRpcClient::dispatch` was served over `BatchCommands`. Only entered when an
/// [`RpcTraceObserver`] is attached, keeping the untraced path zero-overhead.
pub(crate) async fn capture_batch_receive<F: Future>(
    fut: F,
) -> (F::Output, Option<(&'static str, usize)>) {
    BATCH_RECEIVE
        .scope(Cell::new(None), async {
            let out = fut.await;
            let info = BATCH_RECEIVE.with(Cell::get);
            (out, info)
        })
        .await
}

/// Records the `BatchCommands` response type and total batch length into the active
/// [`capture_batch_receive`] slot, if any. No-op (single TLS check) when no trace observer is
/// active.
pub(crate) fn record_batch_receive_cmd(cmd: &BatchRespCmd, batch_len: usize) {
    let _ = BATCH_RECEIVE.try_with(|slot| {
        slot.set(Some((batch_resp_go_type(cmd), batch_len)));
    });
}

/// Atomic counters matching `client-go` `util.ExecDetails` (`util/execdetails.go:365-368`).
///
/// Durations are accumulated in nanoseconds (`i64`, matching Go `time.Duration`).
/// Read values through [`ExecDetails::snapshot`].
// go: client-go util.ExecDetails L1
#[derive(Debug, Default)]
pub struct ExecDetails {
    pub(crate) backoff_count: AtomicI64,
    pub(crate) backoff_duration: AtomicI64,
    pub(crate) wait_kv_resp_duration: AtomicI64,
    pub(crate) wait_pd_resp_duration: AtomicI64,
}

/// Plain snapshot of [`ExecDetails`] counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecDetailsSnapshot {
    pub backoff_count: i64,
    pub backoff_duration: i64,
    pub wait_kv_resp_duration: i64,
    pub wait_pd_resp_duration: i64,
}

impl ExecDetails {
    /// Returns a point-in-time snapshot of all four counters.
    pub fn snapshot(&self) -> ExecDetailsSnapshot {
        ExecDetailsSnapshot {
            backoff_count: self.backoff_count.load(Ordering::Relaxed),
            backoff_duration: self.backoff_duration.load(Ordering::Relaxed),
            wait_kv_resp_duration: self.wait_kv_resp_duration.load(Ordering::Relaxed),
            wait_pd_resp_duration: self.wait_pd_resp_duration.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn add_wait_kv_resp(&self, elapsed: Duration) {
        self.wait_kv_resp_duration
            .fetch_add(duration_to_nanos_i64(elapsed), Ordering::Relaxed);
    }

    pub(crate) fn add_wait_pd_resp(&self, elapsed: Duration) {
        self.wait_pd_resp_duration
            .fetch_add(duration_to_nanos_i64(elapsed), Ordering::Relaxed);
    }

    pub(crate) fn add_backoff(&self, delay: Duration) {
        self.backoff_duration
            .fetch_add(duration_to_nanos_i64(delay), Ordering::Relaxed);
        self.backoff_count.fetch_add(1, Ordering::Relaxed);
    }
}

/// Plain snapshot of TiKV server-side `TimeDetail` counters accumulated from snapshot
/// `GetResponse` and `BatchGetResponse` `ExecDetailsV2` payloads
/// (`client-go` `util.TimeDetail`, `util/execdetails.go:640-729`).
///
/// All durations are in nanoseconds (`i64`, matching Go `time.Duration`).
// go: client-go util.TimeDetail L1
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeDetailSnapshot {
    pub process_time: i64,
    pub suspend_time: i64,
    pub wait_time: i64,
    pub kv_read_wall_time: i64,
    pub total_rpc_wall_time: i64,
}

/// Plain snapshot of TiKV server-side `ScanDetail` counters accumulated from snapshot
/// `GetResponse` and `BatchGetResponse` `ExecDetailsV2` payloads
/// (`client-go` `util.ScanDetail`, `util/execdetails.go:404-533`).
///
/// Durations are in nanoseconds (`i64`, matching Go `time.Duration`).
// go: client-go util.ScanDetail L1
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanDetailSnapshot {
    pub total_keys: i64,
    pub processed_keys: i64,
    pub processed_keys_size: i64,
    pub rocksdb_delete_skipped_count: u64,
    pub rocksdb_key_skipped_count: u64,
    pub rocksdb_block_cache_hit_count: u64,
    pub rocksdb_block_read_count: u64,
    pub rocksdb_block_read_byte: u64,
    pub rocksdb_block_read_duration: i64,
    pub get_snapshot_duration: i64,
}

/// Per-command RPC count and total wall duration (`client-go` `locate.RPCRuntimeStats`,
/// `internal/locate/region_request.go:151-156`).
// go: client-go locate.RPCRuntimeStats L1
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RpcRuntimeStatSnapshot {
    pub cmd: &'static str,
    pub count: u32,
    pub consume_nanos: i64,
}

/// Point-in-time snapshot of per-command RPC stats and RPC/region error counts
/// (`client-go` `locate.RegionRequestRuntimeStats`, `internal/locate/region_request.go:129-141`).
// go: client-go locate.RegionRequestRuntimeStats L1
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionRequestRuntimeStatsSnapshot {
    pub rpc_stats: Vec<RpcRuntimeStatSnapshot>,
    pub err_stats: BTreeMap<String, usize>,
    pub other_err_cnt: usize,
}

/// Complete point-in-time snapshot of [`SnapshotRuntimeStats`] matching all fields of
/// `client-go` `txnsnapshot.SnapshotRuntimeStats` (`txnkv/txnsnapshot/snapshot.go:1274-1281`).
// go: client-go txnsnapshot.SnapshotRuntimeStats L1
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotRuntimeStatsSnapshot {
    pub rpc_stats: RegionRequestRuntimeStatsSnapshot,
    pub backoff_sleep_ms: BTreeMap<&'static str, u64>,
    pub backoff_times: BTreeMap<&'static str, u32>,
    pub scan_detail: ScanDetailSnapshot,
    pub time_detail: TimeDetailSnapshot,
    pub resolve_lock_time: i64,
}

#[derive(Debug, Default)]
struct SnapshotMutableStats {
    rpc_stats: Vec<RpcRuntimeStatSnapshot>,
    err_stats: BTreeMap<String, usize>,
    other_err_cnt: usize,
    backoff_times: BTreeMap<&'static str, u32>,
    backoff_sleep_ms: BTreeMap<&'static str, u64>,
}

/// Per-snapshot opt-in runtime stats accumulator (`client-go` `txnsnapshot.SnapshotRuntimeStats`,
/// `txnkv/txnsnapshot/snapshot.go:1274-1382`).
///
/// Attached to a [`Snapshot`](crate::Snapshot) or [`Transaction`](crate::Transaction) via
/// `set_runtime_stats(Some(Arc::clone(&stats)))` (mirroring `KVSnapshot.SetRuntimeStats`).
/// When unset (`None`), snapshot reads record nothing.
// go: client-go txnsnapshot.SnapshotRuntimeStats L1
#[derive(Debug, Default)]
pub struct SnapshotRuntimeStats {
    process_time: AtomicI64,
    suspend_time: AtomicI64,
    wait_time: AtomicI64,
    kv_read_wall_time: AtomicI64,
    total_rpc_wall_time: AtomicI64,
    total_keys: AtomicI64,
    processed_keys: AtomicI64,
    processed_keys_size: AtomicI64,
    rocksdb_delete_skipped_count: AtomicU64,
    rocksdb_key_skipped_count: AtomicU64,
    rocksdb_block_cache_hit_count: AtomicU64,
    rocksdb_block_read_count: AtomicU64,
    rocksdb_block_read_byte: AtomicU64,
    rocksdb_block_read_duration: AtomicI64,
    get_snapshot_duration: AtomicI64,
    resolve_lock_time: AtomicI64,
    mu: Mutex<SnapshotMutableStats>,
}

impl SnapshotRuntimeStats {
    /// Creates an empty [`SnapshotRuntimeStats`] accumulator.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a point-in-time snapshot of the accumulated TiKV `TimeDetail` counters
    /// (`client-go` `SnapshotRuntimeStats.GetTimeDetail`, `txnkv/txnsnapshot/snapshot.go:1371`).
    // go: client-go txnsnapshot.SnapshotRuntimeStats.GetTimeDetail L2
    pub fn time_detail(&self) -> TimeDetailSnapshot {
        TimeDetailSnapshot {
            process_time: self.process_time.load(Ordering::Relaxed),
            suspend_time: self.suspend_time.load(Ordering::Relaxed),
            wait_time: self.wait_time.load(Ordering::Relaxed),
            kv_read_wall_time: self.kv_read_wall_time.load(Ordering::Relaxed),
            total_rpc_wall_time: self.total_rpc_wall_time.load(Ordering::Relaxed),
        }
    }

    /// Returns a point-in-time snapshot of the accumulated TiKV `ScanDetail` counters.
    // go: client-go util.ScanDetail L1
    pub fn scan_detail(&self) -> ScanDetailSnapshot {
        ScanDetailSnapshot {
            total_keys: self.total_keys.load(Ordering::Relaxed),
            processed_keys: self.processed_keys.load(Ordering::Relaxed),
            processed_keys_size: self.processed_keys_size.load(Ordering::Relaxed),
            rocksdb_delete_skipped_count: self.rocksdb_delete_skipped_count.load(Ordering::Relaxed),
            rocksdb_key_skipped_count: self.rocksdb_key_skipped_count.load(Ordering::Relaxed),
            rocksdb_block_cache_hit_count: self
                .rocksdb_block_cache_hit_count
                .load(Ordering::Relaxed),
            rocksdb_block_read_count: self.rocksdb_block_read_count.load(Ordering::Relaxed),
            rocksdb_block_read_byte: self.rocksdb_block_read_byte.load(Ordering::Relaxed),
            rocksdb_block_read_duration: self.rocksdb_block_read_duration.load(Ordering::Relaxed),
            get_snapshot_duration: self.get_snapshot_duration.load(Ordering::Relaxed),
        }
    }

    /// Returns a point-in-time snapshot of accumulated RPC counts/durations and error counts.
    // go: client-go locate.RegionRequestRuntimeStats L1
    pub fn rpc_stats(&self) -> RegionRequestRuntimeStatsSnapshot {
        let g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        RegionRequestRuntimeStatsSnapshot {
            rpc_stats: g.rpc_stats.clone(),
            err_stats: g.err_stats.clone(),
            other_err_cnt: g.other_err_cnt,
        }
    }

    /// Returns total accumulated lock-resolution wall time in nanoseconds.
    // go: client-go txnsnapshot.KVSnapshot.GetResolveLockDetail L2
    pub fn resolve_lock_time(&self) -> i64 {
        self.resolve_lock_time.load(Ordering::Relaxed)
    }

    /// Returns a full point-in-time snapshot of all counters in this accumulator.
    pub fn snapshot(&self) -> SnapshotRuntimeStatsSnapshot {
        let (rpc_stats, backoff_times, backoff_sleep_ms) = {
            let g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
            (
                RegionRequestRuntimeStatsSnapshot {
                    rpc_stats: g.rpc_stats.clone(),
                    err_stats: g.err_stats.clone(),
                    other_err_cnt: g.other_err_cnt,
                },
                g.backoff_times.clone(),
                g.backoff_sleep_ms.clone(),
            )
        };
        SnapshotRuntimeStatsSnapshot {
            rpc_stats,
            backoff_sleep_ms,
            backoff_times,
            scan_detail: self.scan_detail(),
            time_detail: self.time_detail(),
            resolve_lock_time: self.resolve_lock_time(),
        }
    }

    /// Merges TiKV's `TimeDetailV2` (preferred) or `TimeDetail` (fallback) into the atomic
    /// `TimeDetail` counters (`client-go` `util.TimeDetail.MergeFromTimeDetail`,
    /// `util/execdetails.go:716-729`).
    // go: client-go util.TimeDetail.MergeFromTimeDetail L1
    pub(crate) fn add_time_detail_from_pb(
        &self,
        time_detail_v2: Option<&kvrpcpb::TimeDetailV2>,
        time_detail: Option<&kvrpcpb::TimeDetail>,
    ) {
        if let Some(v2) = time_detail_v2 {
            self.wait_time
                .fetch_add(u64_to_i64(v2.wait_wall_time_ns), Ordering::Relaxed);
            self.process_time
                .fetch_add(u64_to_i64(v2.process_wall_time_ns), Ordering::Relaxed);
            self.suspend_time.fetch_add(
                u64_to_i64(v2.process_suspend_wall_time_ns),
                Ordering::Relaxed,
            );
            self.kv_read_wall_time
                .fetch_add(u64_to_i64(v2.kv_read_wall_time_ns), Ordering::Relaxed);
            self.total_rpc_wall_time
                .fetch_add(u64_to_i64(v2.total_rpc_wall_time_ns), Ordering::Relaxed);
        } else if let Some(v1) = time_detail {
            self.wait_time.fetch_add(
                u64_to_i64(v1.wait_wall_time_ms.saturating_mul(1_000_000)),
                Ordering::Relaxed,
            );
            self.process_time.fetch_add(
                u64_to_i64(v1.process_wall_time_ms.saturating_mul(1_000_000)),
                Ordering::Relaxed,
            );
            self.kv_read_wall_time.fetch_add(
                u64_to_i64(v1.kv_read_wall_time_ms.saturating_mul(1_000_000)),
                Ordering::Relaxed,
            );
            self.total_rpc_wall_time
                .fetch_add(u64_to_i64(v1.total_rpc_wall_time_ns), Ordering::Relaxed);
        }
    }

    /// Merges TiKV's `ScanDetailV2` into the atomic `ScanDetail` counters
    /// (`client-go` `util.ScanDetail.MergeFromScanDetailV2`, `util/execdetails.go:520-533`).
    // go: client-go util.ScanDetail.MergeFromScanDetailV2 L1
    pub(crate) fn add_scan_detail_from_pb(&self, scan_detail: Option<&kvrpcpb::ScanDetailV2>) {
        let Some(sd) = scan_detail else {
            return;
        };
        if sd.total_versions != 0 {
            self.total_keys
                .fetch_add(u64_to_i64(sd.total_versions), Ordering::Relaxed);
        }
        if sd.processed_versions != 0 {
            self.processed_keys
                .fetch_add(u64_to_i64(sd.processed_versions), Ordering::Relaxed);
        }
        if sd.processed_versions_size != 0 {
            self.processed_keys_size
                .fetch_add(u64_to_i64(sd.processed_versions_size), Ordering::Relaxed);
        }
        if sd.rocksdb_delete_skipped_count != 0 {
            self.rocksdb_delete_skipped_count
                .fetch_add(sd.rocksdb_delete_skipped_count, Ordering::Relaxed);
        }
        if sd.rocksdb_key_skipped_count != 0 {
            self.rocksdb_key_skipped_count
                .fetch_add(sd.rocksdb_key_skipped_count, Ordering::Relaxed);
        }
        if sd.rocksdb_block_cache_hit_count != 0 {
            self.rocksdb_block_cache_hit_count
                .fetch_add(sd.rocksdb_block_cache_hit_count, Ordering::Relaxed);
        }
        if sd.rocksdb_block_read_count != 0 {
            self.rocksdb_block_read_count
                .fetch_add(sd.rocksdb_block_read_count, Ordering::Relaxed);
        }
        if sd.rocksdb_block_read_byte != 0 {
            self.rocksdb_block_read_byte
                .fetch_add(sd.rocksdb_block_read_byte, Ordering::Relaxed);
        }
        if sd.rocksdb_block_read_nanos != 0 {
            self.rocksdb_block_read_duration
                .fetch_add(u64_to_i64(sd.rocksdb_block_read_nanos), Ordering::Relaxed);
        }
        if sd.get_snapshot_nanos != 0 {
            self.get_snapshot_duration
                .fetch_add(u64_to_i64(sd.get_snapshot_nanos), Ordering::Relaxed);
        }
    }

    /// Records one RPC attempt's command type and wall duration
    /// (`client-go` `RegionRequestRuntimeStats.RecordRPCRuntimeStats`,
    /// `internal/locate/region_request.go:159-172`).
    // go: client-go locate.RegionRequestRuntimeStats.RecordRPCRuntimeStats L1
    pub(crate) fn record_rpc(&self, cmd: &'static str, duration: Duration) {
        let nanos = duration_to_nanos_i64(duration);
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        for stat in &mut g.rpc_stats {
            if stat.cmd == cmd {
                stat.count = stat.count.saturating_add(1);
                stat.consume_nanos = stat.consume_nanos.saturating_add(nanos);
                return;
            }
        }
        g.rpc_stats.push(RpcRuntimeStatSnapshot {
            cmd,
            count: 1,
            consume_nanos: nanos,
        });
    }

    /// Records an RPC or region error label, matching `client-go`
    /// `RequestErrorStats.RecordRPCErrorStats` (`internal/locate/region_request.go:190-201`):
    /// checks `err_stats.len() < 16` first, so once 16 distinct keys are recorded every
    /// subsequent error (including already-recorded keys) increments `other_err_cnt`.
    // go: client-go locate.RequestErrorStats.RecordRPCErrorStats L1
    pub(crate) fn record_rpc_error(&self, err_label: &str) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if g.err_stats.len() < 16 {
            *g.err_stats.entry(err_label.to_owned()).or_insert(0) += 1;
        } else {
            g.other_err_cnt += 1;
        }
    }

    /// Records one backoff step of kind `kind` and sleep duration `sleep_ms`
    /// (`client-go` `KVSnapshot.recordBackoffInfo`, `txnkv/txnsnapshot/snapshot.go:1204-1227`).
    // go: client-go txnsnapshot.KVSnapshot.recordBackoffInfo L2
    pub(crate) fn record_backoff(&self, kind: &'static str, sleep_ms: u64) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        *g.backoff_times.entry(kind).or_insert(0) += 1;
        *g.backoff_sleep_ms.entry(kind).or_insert(0) += sleep_ms;
    }

    /// Adds lock-resolution wall time (`client-go` `LockResolver.resolveLocks`,
    /// `txnkv/txnlock/lock_resolver.go:515`).
    // go: client-go txnlock.LockResolver.resolveLocks L2
    pub(crate) fn add_resolve_lock_time(&self, elapsed: Duration) {
        self.resolve_lock_time
            .fetch_add(duration_to_nanos_i64(elapsed), Ordering::Relaxed);
    }

    /// Records TiKV `ExecDetailsV2` `TimeDetail` and `ScanDetail` into `self` for snapshot
    /// `GetResponse` and `BatchGetResponse` payloads, matching `client-go` `KVSnapshot.get`
    /// (`txnkv/txnsnapshot/snapshot.go:858-885`), `collectBatchGetResponseData`
    /// (`txnkv/txnsnapshot/snapshot.go:404-450, 656-667`), and `KVSnapshot.mergeExecDetail`
    /// (`txnkv/txnsnapshot/snapshot.go:938-946`).
    ///
    /// - `GetResponse`: recorded whenever `region_error` is absent (including `not_found` and
    ///   lock/key error responses, because `client-go` merges before inspecting `GetError()`).
    /// - `BatchGetResponse`: recorded whenever `region_error` is absent and no non-lock `KeyError`
    ///   is present on the response or any returned pair.
    /// - Other KV responses are ignored.
    // go: client-go txnsnapshot.KVSnapshot.mergeExecDetail L1
    pub(crate) fn record_response(&self, resp: &dyn Any) {
        if let Some((details, _)) = snapshot_read_details(resp) {
            self.add_scan_detail_from_pb(details.scan_detail_v2.as_ref());
            self.add_time_detail_from_pb(
                details.time_detail_v2.as_ref(),
                details.time_detail.as_ref(),
            );
        }
    }
}

/// RAII guard mirroring `client-go` `ClientHelper.ResolveLocksWithOpts` (`client_helper.go:80-84`)
/// and `LockResolver.resolveLocks` (`lock_resolver.go:515`), recording both `ResolveLock` RPC
/// stats and `ResolveLockDetail.ResolveLockTime` on completion or error.
// go: client-go txnsnapshot.ClientHelper.ResolveLocksWithOpts L2
pub(crate) struct ResolveLockStatsGuard {
    inner: Option<(Arc<SnapshotRuntimeStats>, Instant)>,
}

impl ResolveLockStatsGuard {
    pub(crate) fn start(stats: Option<Arc<SnapshotRuntimeStats>>) -> Self {
        Self {
            inner: stats.map(|s| (s, Instant::now())),
        }
    }
}

impl Drop for ResolveLockStatsGuard {
    fn drop(&mut self) {
        if let Some((stats, start)) = self.inner.take() {
            let elapsed = start.elapsed();
            stats.record_rpc("ResolveLock", elapsed);
            stats.add_resolve_lock_time(elapsed);
        }
    }
}

/// The `ExecDetailsV2` client-go reads from a snapshot `GetResponse` or `BatchGetResponse`, with
/// the key count its read SLI uses (a `Get`'s value length, a `BatchGet`'s pair count; see
/// [`crate::metrics::snapshot_read_sli`]). `None` for other responses, for responses with a
/// region error, for a `BatchGet` with a non-lock `KeyError` (client-go returns the error
/// first), and for responses without `ExecDetailsV2`.
pub(crate) fn snapshot_read_details(resp: &dyn Any) -> Option<(&kvrpcpb::ExecDetailsV2, u64)> {
    if let Some(get) = resp.downcast_ref::<kvrpcpb::GetResponse>() {
        if get.region_error.is_some() {
            return None;
        }
        return get
            .exec_details_v2
            .as_deref()
            .map(|d| (d, get.value.len() as u64));
    }
    let batch = resp.downcast_ref::<kvrpcpb::BatchGetResponse>()?;
    if batch.region_error.is_some() {
        return None;
    }
    if let Some(err) = batch.error.as_ref() {
        // Only a lock error lets client-go go on to read the details.
        err.locked.as_ref()?;
    } else if batch
        .pairs
        .iter()
        .any(|p| p.error.as_ref().is_some_and(|e| e.locked.is_none()))
    {
        return None;
    }
    batch
        .exec_details_v2
        .as_deref()
        .map(|d| (d, batch.pairs.len() as u64))
}

fn duration_to_nanos_i64(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

fn u64_to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

tokio::task_local! {
    static EXEC_DETAILS: Arc<ExecDetails>;
}

/// Runs `fut` with `details` bound as the task-local [`ExecDetails`] (analogous to Go
/// `context.WithValue(ctx, util.ExecDetailsKey, details)`).
// go: client-go util.ExecDetailsKey L2
pub async fn with_exec_details<F: Future>(details: Arc<ExecDetails>, fut: F) -> F::Output {
    EXEC_DETAILS.scope(details, fut).await
}

/// Runs `fut` under `details` if `Some`, or directly if `None`.
pub(crate) async fn scope_optional<F: Future>(
    details: Option<Arc<ExecDetails>>,
    fut: F,
) -> F::Output {
    match details {
        Some(d) => EXEC_DETAILS.scope(d, fut).await,
        None => fut.await,
    }
}

/// Returns the current task-local [`ExecDetails`], if any.
pub fn current_exec_details() -> Option<Arc<ExecDetails>> {
    EXEC_DETAILS.try_with(Arc::clone).ok()
}

/// RAII drop guard recording backoff sleep duration and count even when the sleep future is
/// cancelled mid-sleep (`config/retry/backoff.go:213-218`).
///
/// Call [`BackoffGuard::complete`] once the sleep finishes normally to record the planned
/// sleep duration; if dropped earlier (e.g., on query kill or timeout), `Drop` records the
/// actual elapsed wait clamped to `planned_delay`.
// go: client-go retry.Backoffer.BackoffWithCfgAndMaxSleep L2
pub(crate) struct BackoffGuard {
    inner: Option<(Arc<ExecDetails>, Instant, Duration)>,
}

impl BackoffGuard {
    pub(crate) fn new(planned_delay: Duration) -> Self {
        Self {
            inner: current_exec_details().map(|d| (d, Instant::now(), planned_delay)),
        }
    }

    pub(crate) fn complete(mut self) {
        if let Some((d, _, planned_delay)) = self.inner.take() {
            d.add_backoff(planned_delay);
        }
    }
}

impl Drop for BackoffGuard {
    fn drop(&mut self) {
        if let Some((d, start, planned_delay)) = self.inner.take() {
            d.add_backoff(start.elapsed().min(planned_delay));
        }
    }
}

/// RAII drop guard recording TiKV RPC wait time even on error or future cancellation
/// (`internal/client/client.go:598-610`).
// go: client-go client.RPCClient.sendRequest L2
pub(crate) struct KvWaitGuard {
    inner: Option<(Arc<ExecDetails>, Instant)>,
}

impl KvWaitGuard {
    pub(crate) fn new() -> Self {
        Self {
            inner: current_exec_details().map(|d| (d, Instant::now())),
        }
    }
}

impl Drop for KvWaitGuard {
    fn drop(&mut self) {
        if let Some((d, start)) = &self.inner {
            d.add_wait_kv_resp(start.elapsed());
        }
    }
}

/// RAII drop guard recording PD RPC wait time even on error or future cancellation
/// (`util/pd_interceptor.go:54-139`).
// go: client-go util.recordPDWaitTime L1
pub(crate) struct PdWaitGuard {
    inner: Option<(Arc<ExecDetails>, Instant)>,
}

impl PdWaitGuard {
    pub(crate) fn new() -> Self {
        Self {
            inner: current_exec_details().map(|d| (d, Instant::now())),
        }
    }
}

impl Drop for PdWaitGuard {
    fn drop(&mut self) {
        if let Some((d, start)) = &self.inner {
            d.add_wait_pd_resp(start.elapsed());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_exec_details_scoping_and_isolation() {
        assert!(current_exec_details().is_none());

        let d1 = Arc::new(ExecDetails::default());
        let d2 = Arc::new(ExecDetails::default());

        let h1 = tokio::spawn(with_exec_details(Arc::clone(&d1), async {
            {
                let _g = KvWaitGuard::new();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            BackoffGuard::new(Duration::from_millis(12)).complete();
        }));
        let h2 = tokio::spawn(with_exec_details(Arc::clone(&d2), async {
            {
                let _g = PdWaitGuard::new();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            BackoffGuard::new(Duration::from_millis(7)).complete();
            BackoffGuard::new(Duration::from_millis(3)).complete();
        }));
        h1.await.unwrap();
        h2.await.unwrap();

        let s1 = d1.snapshot();
        assert!(s1.wait_kv_resp_duration >= 4_000_000, "got {s1:?}");
        assert_eq!(s1.wait_pd_resp_duration, 0);
        assert_eq!(s1.backoff_count, 1);
        assert_eq!(s1.backoff_duration, 12_000_000);

        let s2 = d2.snapshot();
        assert_eq!(s2.wait_kv_resp_duration, 0);
        assert!(s2.wait_pd_resp_duration >= 4_000_000, "got {s2:?}");
        assert_eq!(s2.backoff_count, 2);
        assert_eq!(s2.backoff_duration, 10_000_000);
    }

    #[tokio::test]
    async fn test_wait_guards_record_on_drop_cancel() {
        let d = Arc::new(ExecDetails::default());
        let fut = with_exec_details(Arc::clone(&d), async {
            let _kv = KvWaitGuard::new();
            let _pd = PdWaitGuard::new();
            let _bo = BackoffGuard::new(Duration::from_secs(60));
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
        let _ = tokio::time::timeout(Duration::from_millis(10), fut).await;
        let snap = d.snapshot();
        assert!(snap.wait_kv_resp_duration >= 5_000_000, "got {snap:?}");
        assert!(snap.wait_pd_resp_duration >= 5_000_000, "got {snap:?}");
        assert_eq!(snap.backoff_count, 1, "got {snap:?}");
        assert!(
            snap.backoff_duration >= 5_000_000 && snap.backoff_duration < 5_000_000_000,
            "got {snap:?}"
        );
    }

    #[test]
    fn test_add_time_detail_from_pb_v2_and_v1_fallback() {
        let stats = SnapshotRuntimeStats::new();
        let v2 = kvrpcpb::TimeDetailV2 {
            wait_wall_time_ns: 11,
            process_wall_time_ns: 22,
            process_suspend_wall_time_ns: 33,
            kv_read_wall_time_ns: 44,
            total_rpc_wall_time_ns: 55,
            ..Default::default()
        };
        let v1 = kvrpcpb::TimeDetail {
            wait_wall_time_ms: 2,
            process_wall_time_ms: 3,
            kv_read_wall_time_ms: 4,
            total_rpc_wall_time_ns: 5_000_000,
        };

        // When both v2 and v1 are present, v2 wins (client-go MergeFromTimeDetail).
        stats.add_time_detail_from_pb(Some(&v2), Some(&v1));
        assert_eq!(
            stats.time_detail(),
            TimeDetailSnapshot {
                process_time: 22,
                suspend_time: 33,
                wait_time: 11,
                kv_read_wall_time: 44,
                total_rpc_wall_time: 55,
            }
        );

        // When v2 is absent, v1 ms fields are converted to ns and suspend_time stays unchanged.
        stats.add_time_detail_from_pb(None, Some(&v1));
        assert_eq!(
            stats.time_detail(),
            TimeDetailSnapshot {
                process_time: 3_000_022,
                suspend_time: 33,
                wait_time: 2_000_011,
                kv_read_wall_time: 4_000_044,
                total_rpc_wall_time: 5_000_055,
            }
        );

        // Neither present is a no-op.
        stats.add_time_detail_from_pb(None, None);
        assert_eq!(stats.time_detail().process_time, 3_000_022);
    }

    #[test]
    fn test_record_snapshot_time_detail_filtering_rules() {
        use crate::proto::errorpb;

        let make_details = |process_ns: u64| {
            Some(Box::new(kvrpcpb::ExecDetailsV2 {
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    process_wall_time_ns: process_ns,
                    wait_wall_time_ns: process_ns * 2,
                    ..Default::default()
                }),
                ..Default::default()
            }))
        };

        let stats = SnapshotRuntimeStats::new();

        // 1. GetResponse normal -> recorded.
        let get_ok = kvrpcpb::GetResponse {
            value: b"v".to_vec(),
            exec_details_v2: make_details(100),
            ..Default::default()
        };
        stats.record_response(&get_ok);

        // 2. GetResponse not_found -> recorded.
        let get_not_found = kvrpcpb::GetResponse {
            not_found: true,
            exec_details_v2: make_details(200),
            ..Default::default()
        };
        stats.record_response(&get_not_found);

        // 3. GetResponse with lock KeyError -> recorded (Go merges before GetError check).
        let get_locked = kvrpcpb::GetResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo::default()),
                ..Default::default()
            })),
            exec_details_v2: make_details(300),
            ..Default::default()
        };
        stats.record_response(&get_locked);

        // 4. GetResponse with region_error -> SKIPPED.
        let get_region_err = kvrpcpb::GetResponse {
            region_error: Some(Box::new(errorpb::Error::default())),
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&get_region_err);

        // 5. BatchGetResponse normal -> recorded.
        let bg_ok = kvrpcpb::BatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                ..Default::default()
            }],
            exec_details_v2: make_details(400),
            ..Default::default()
        };
        stats.record_response(&bg_ok);

        // 6. BatchGetResponse with response-level lock -> recorded.
        let bg_resp_locked = kvrpcpb::BatchGetResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo::default()),
                ..Default::default()
            })),
            exec_details_v2: make_details(500),
            ..Default::default()
        };
        stats.record_response(&bg_resp_locked);

        // 7. BatchGetResponse with per-pair lock -> recorded.
        let bg_pair_locked = kvrpcpb::BatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                error: Some(Box::new(kvrpcpb::KeyError {
                    locked: Some(kvrpcpb::LockInfo::default()),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            exec_details_v2: make_details(600),
            ..Default::default()
        };
        stats.record_response(&bg_pair_locked);

        // 8. BatchGetResponse with region_error -> SKIPPED.
        let bg_region_err = kvrpcpb::BatchGetResponse {
            region_error: Some(Box::new(errorpb::Error::default())),
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&bg_region_err);

        // 9. BatchGetResponse with response-level non-lock KeyError -> SKIPPED.
        let bg_resp_non_lock_err = kvrpcpb::BatchGetResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                abort: "boom".to_owned(),
                ..Default::default()
            })),
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&bg_resp_non_lock_err);

        // 10. BatchGetResponse with per-pair non-lock KeyError -> SKIPPED.
        let bg_pair_non_lock_err = kvrpcpb::BatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                error: Some(Box::new(kvrpcpb::KeyError {
                    retryable: "retry".to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&bg_pair_non_lock_err);

        // 11. Other responses (ScanResponse, PrewriteResponse, CommitResponse) -> SKIPPED.
        let scan_resp = kvrpcpb::ScanResponse::default();
        stats.record_response(&scan_resp);
        let prewrite_resp = kvrpcpb::PrewriteResponse {
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&prewrite_resp);
        let commit_resp = kvrpcpb::CommitResponse {
            exec_details_v2: make_details(9_000),
            ..Default::default()
        };
        stats.record_response(&commit_resp);

        let td = stats.time_detail();
        assert_eq!(td.process_time, 100 + 200 + 300 + 400 + 500 + 600);
        assert_eq!(td.wait_time, td.process_time * 2);
    }

    #[tokio::test]
    async fn test_rpc_trace_helpers_cmd_type_exec_details_and_batch_capture() {
        use crate::proto::errorpb;

        assert_eq!(cmd_type_from_label("kv_get"), "Get");
        assert_eq!(cmd_type_from_label("kv_batch_get"), "BatchGet");
        assert_eq!(cmd_type_from_label("kv_scan"), "Scan");
        assert_eq!(cmd_type_from_label("coprocessor"), "Cop");
        assert_eq!(cmd_type_from_label("kv_gc"), "GC");
        assert_eq!(
            cmd_type_from_label("kv_check_secondary_locks_request"),
            "CheckSecondaryLocks"
        );
        assert_eq!(cmd_type_from_label("get_lock_wait_info"), "LockWaitInfo");
        assert_eq!(
            cmd_type_from_label("get_ti_flash_system_table"),
            "GetTiFlashSystemTable"
        );
        assert_eq!(cmd_type_from_label("custom_unknown"), "Unknown");

        // extract_exec_details_v2 mirrors client-go `buildSpanInfoFromResp` in `defer`:
        // extracts ExecDetailsV2 even when region_error or key_error is present.
        let details = kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                process_wall_time_ns: 123,
                wait_wall_time_ns: 45,
                ..Default::default()
            }),
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                processed_versions: 7,
                ..Default::default()
            }),
            ..Default::default()
        };
        let get_with_region_err = kvrpcpb::GetResponse {
            region_error: Some(Box::new(errorpb::Error::default())),
            exec_details_v2: Some(Box::new(details.clone())),
            ..Default::default()
        };
        assert_eq!(
            extract_exec_details_v2(&get_with_region_err),
            Some(details.clone())
        );

        let cop_resp = coprocessor::Response {
            exec_details_v2: Some(Box::new(details.clone())),
            ..Default::default()
        };
        assert_eq!(extract_exec_details_v2(&cop_resp), Some(details));
        assert_eq!(
            extract_exec_details_v2(&kvrpcpb::ScanResponse::default()),
            None
        );

        // Exact Go `%T` wrapper names from `client_batch.go:1084`.
        assert_eq!(
            batch_resp_go_type(&BatchRespCmd::Get(Default::default())),
            "*tikvpb.BatchCommandsResponse_Response_Get"
        );
        assert_eq!(
            batch_resp_go_type(&BatchRespCmd::BatchGet(Default::default())),
            "*tikvpb.BatchCommandsResponse_Response_BatchGet"
        );
        assert_eq!(
            batch_resp_go_type(&BatchRespCmd::Scan(Default::default())),
            "*tikvpb.BatchCommandsResponse_Response_Scan"
        );
        assert_eq!(
            batch_resp_go_type(&BatchRespCmd::Coprocessor(Default::default())),
            "*tikvpb.BatchCommandsResponse_Response_Coprocessor"
        );
        assert_eq!(
            batch_resp_go_type(&BatchRespCmd::Gc(Default::default())),
            "*tikvpb.BatchCommandsResponse_Response_GC"
        );

        // Outside capture_batch_receive, record_batch_receive_cmd is a no-op.
        record_batch_receive_cmd(&BatchRespCmd::Get(Default::default()), 3);
        let (out, captured) = capture_batch_receive(async {
            record_batch_receive_cmd(&BatchRespCmd::Coprocessor(Default::default()), 4);
            42
        })
        .await;
        assert_eq!(out, 42);
        assert_eq!(
            captured,
            Some(("*tikvpb.BatchCommandsResponse_Response_Coprocessor", 4))
        );
    }

    #[test]
    fn test_snapshot_runtime_stats_scan_rpc_errors_backoff_and_resolve_lock() {
        let stats = Arc::new(SnapshotRuntimeStats::new());

        // ScanDetailV2 accumulation from GetResponse and BatchGetResponse.
        let get_resp = kvrpcpb::GetResponse {
            value: b"hello".to_vec(),
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    processed_versions: 1,
                    processed_versions_size: 41,
                    total_versions: 2,
                    rocksdb_delete_skipped_count: 3,
                    rocksdb_key_skipped_count: 4,
                    rocksdb_block_cache_hit_count: 5,
                    rocksdb_block_read_count: 6,
                    rocksdb_block_read_byte: 4096,
                    rocksdb_block_read_nanos: 700,
                    get_snapshot_nanos: 15_700,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        stats.record_response(&get_resp);

        let bg_resp = kvrpcpb::BatchGetResponse {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    processed_versions: 2,
                    processed_versions_size: 82,
                    total_versions: 3,
                    rocksdb_block_cache_hit_count: 4,
                    get_snapshot_nanos: 5_200,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        stats.record_response(&bg_resp);

        // Region error response must NOT touch scan_detail.
        let get_region_err = kvrpcpb::GetResponse {
            region_error: Some(Box::new(errorpb::Error {
                not_leader: Some(errorpb::NotLeader::default()),
                ..Default::default()
            })),
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    processed_versions: 99,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        stats.record_response(&get_region_err);
        assert!(extract_region_error(&get_region_err).is_some());

        assert_eq!(
            stats.scan_detail(),
            ScanDetailSnapshot {
                total_keys: 5,
                processed_keys: 3,
                processed_keys_size: 123,
                rocksdb_delete_skipped_count: 3,
                rocksdb_key_skipped_count: 4,
                rocksdb_block_cache_hit_count: 9,
                rocksdb_block_read_count: 6,
                rocksdb_block_read_byte: 4096,
                rocksdb_block_read_duration: 700,
                get_snapshot_duration: 20_900,
            }
        );

        // RPC stats aggregation by cmd order.
        stats.record_rpc("Get", Duration::from_micros(100));
        stats.record_rpc("BatchGet", Duration::from_micros(250));
        stats.record_rpc("Get", Duration::from_micros(50));
        stats.record_backoff("regionMiss", 2);
        stats.record_backoff("regionMiss", 4);
        stats.record_backoff("txnLockFast", 1);

        // Error stats check len < 16 first (client-go region_request.go:195-200):
        // before reaching 16 distinct keys, duplicate labels increment their own counter;
        // once 16 distinct keys are present, EVERY subsequent error (including existing keys)
        // increments other_err_cnt.
        stats.record_rpc_error("err_00");
        for i in 0..16 {
            stats.record_rpc_error(&format!("err_{i:02}"));
        }
        // Now len == 16: both an existing label ("err_00") and new labels go to other_err_cnt.
        stats.record_rpc_error("err_00");
        stats.record_rpc_error("err_overflow_1");
        stats.record_rpc_error("err_overflow_2");

        // ResolveLock guard records both ResolveLock RPC and resolve_lock_time.
        {
            let _guard = ResolveLockStatsGuard::start(Some(Arc::clone(&stats)));
            std::thread::sleep(Duration::from_micros(50));
        }

        let snap = stats.snapshot();
        assert_eq!(snap.rpc_stats.rpc_stats.len(), 3);
        assert_eq!(snap.rpc_stats.rpc_stats[0].cmd, "Get");
        assert_eq!(snap.rpc_stats.rpc_stats[0].count, 2);
        assert_eq!(snap.rpc_stats.rpc_stats[0].consume_nanos, 150_000);
        assert_eq!(snap.rpc_stats.rpc_stats[1].cmd, "BatchGet");
        assert_eq!(snap.rpc_stats.rpc_stats[1].count, 1);
        assert_eq!(snap.rpc_stats.rpc_stats[1].consume_nanos, 250_000);
        assert_eq!(snap.rpc_stats.rpc_stats[2].cmd, "ResolveLock");
        assert_eq!(snap.rpc_stats.rpc_stats[2].count, 1);
        assert!(snap.rpc_stats.rpc_stats[2].consume_nanos > 0);
        assert!(snap.resolve_lock_time > 0);

        assert_eq!(snap.rpc_stats.err_stats.len(), 16);
        assert_eq!(snap.rpc_stats.err_stats.get("err_00"), Some(&2));
        assert_eq!(snap.rpc_stats.other_err_cnt, 3);

        assert_eq!(snap.backoff_times.get("regionMiss"), Some(&2));
        assert_eq!(snap.backoff_sleep_ms.get("regionMiss"), Some(&6));
        assert_eq!(snap.backoff_times.get("txnLockFast"), Some(&1));
        assert_eq!(snap.backoff_sleep_ms.get("txnLockFast"), Some(&1));
    }
}
