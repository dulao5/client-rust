// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Client-side resource control primitives matching Go `pd/client/resource_group/controller`
//! (`config.go`, `model.go`, `controller.go`) and `client-go` (`internal/client/client_interceptor.go`,
//! `internal/resourcecontrol/resource_control.go`):
//!
//! - [`RequestUnitConfig`] and [`KvCalculator`] for read/write Request Unit (RU) accounting.
//! - [`RuDetails`] / [`with_ru_details`] / [`current_ru_details`] for per-statement atomic RU
//!   accumulation across concurrent KV and coprocessor RPCs.
//! - [`ResourceGroupController`] for loading RU coefficients from PD's MetaStorage
//!   (`resource_group/controller`), caching resource group metadata (`resource_group/settings` and
//!   `GetResourceGroup`), hot-reloading both via PD MetaStorage watches, and populating outbound
//!   `ResourceControlContext.override_priority` when unset (`0`).
//!
//! Client-side PD `AcquireTokenBuckets` rate limiting and `penalty` reporting are intentionally
//! omitted here and tracked separately.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::StreamExt;
use log::info;
use log::warn;
use prost::Message as _;
use serde_derive::Deserialize;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::pd::PdRpcClient;
use crate::proto::coprocessor;
use crate::proto::kvrpcpb;
use crate::proto::meta_storagepb;
use crate::proto::resource_manager;
use crate::store::Request;
use crate::Error;
use crate::Result;

/// Default resource group name (`pd/client/resource_group/controller/controller.go:42`).
pub const DEFAULT_RESOURCE_GROUP_NAME: &str = "default";
/// PD MetaStorage key storing the JSON controller config (`controller.go:43`).
pub const CONTROLLER_CONFIG_PATH: &str = "resource_group/controller";
/// PD MetaStorage key prefix storing protobuf-encoded `ResourceGroup` entries
/// (`resource_manager_client.go:37`).
pub const GROUP_SETTINGS_PATH_PREFIX: &str = "resource_group/settings";

/// 1 RU = 8 storage read requests (`config.go:66`).
pub const DEFAULT_READ_BASE_COST: f64 = 1.0 / 8.0;
/// 1 RU = 2 storage read batch requests (`config.go:68`).
pub const DEFAULT_READ_PER_BATCH_BASE_COST: f64 = 1.0 / 2.0;
/// 1 RU = 1 storage write request (`config.go:70`).
pub const DEFAULT_WRITE_BASE_COST: f64 = 1.0;
/// 1 RU = 1 storage write batch request (`config.go:72`).
pub const DEFAULT_WRITE_PER_BATCH_BASE_COST: f64 = 1.0;
/// 1 RU = 64 KiB read bytes (`config.go:74`).
pub const DEFAULT_READ_COST_PER_BYTE: f64 = 1.0 / (64.0 * 1024.0);
/// 1 RU = 1 KiB written bytes (`config.go:76`).
pub const DEFAULT_WRITE_COST_PER_BYTE: f64 = 1.0 / 1024.0;
/// 1 RU = 3 millisecond KV CPU time (`config.go:78`).
pub const DEFAULT_CPU_MS_COST: f64 = 1.0 / 3.0;
/// Average batch proportion multiplier applied to per-batch base cost (`config.go:83`).
pub const DEFAULT_AVG_BATCH_PROPORTION: f64 = 0.7;

const DEFAULT_WATCH_RETRY_INTERVAL: Duration = Duration::from_secs(30);
const INTERNAL_OTHERS_REQUEST_SOURCE: &str = "internal_others";

fn default_read_base_cost() -> f64 {
    DEFAULT_READ_BASE_COST
}
fn default_read_per_batch_base_cost() -> f64 {
    DEFAULT_READ_PER_BATCH_BASE_COST
}
fn default_read_cost_per_byte() -> f64 {
    DEFAULT_READ_COST_PER_BYTE
}
fn default_write_base_cost() -> f64 {
    DEFAULT_WRITE_BASE_COST
}
fn default_write_per_batch_base_cost() -> f64 {
    DEFAULT_WRITE_PER_BATCH_BASE_COST
}
fn default_write_cost_per_byte() -> f64 {
    DEFAULT_WRITE_COST_PER_BYTE
}
fn default_cpu_ms_cost() -> f64 {
    DEFAULT_CPU_MS_COST
}

/// Request Unit (RU) cost coefficients (`pd/client/resource_group/controller/config.go:162-193`).
// go: pd/client/resource_group/controller RequestUnitConfig L1
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
pub struct RequestUnitConfig {
    #[serde(rename = "read-base-cost", default = "default_read_base_cost")]
    pub read_base_cost: f64,
    #[serde(
        rename = "read-per-batch-base-cost",
        default = "default_read_per_batch_base_cost"
    )]
    pub read_per_batch_base_cost: f64,
    #[serde(rename = "read-cost-per-byte", default = "default_read_cost_per_byte")]
    pub read_cost_per_byte: f64,
    #[serde(rename = "write-base-cost", default = "default_write_base_cost")]
    pub write_base_cost: f64,
    #[serde(
        rename = "write-per-batch-base-cost",
        default = "default_write_per_batch_base_cost"
    )]
    pub write_per_batch_base_cost: f64,
    #[serde(
        rename = "write-cost-per-byte",
        default = "default_write_cost_per_byte"
    )]
    pub write_cost_per_byte: f64,
    #[serde(rename = "read-cpu-ms-cost", default = "default_cpu_ms_cost")]
    pub cpu_ms_cost: f64,
}

impl Default for RequestUnitConfig {
    // go: pd/client/resource_group/controller DefaultRequestUnitConfig L1
    fn default() -> Self {
        Self {
            read_base_cost: DEFAULT_READ_BASE_COST,
            read_per_batch_base_cost: DEFAULT_READ_PER_BATCH_BASE_COST,
            read_cost_per_byte: DEFAULT_READ_COST_PER_BYTE,
            write_base_cost: DEFAULT_WRITE_BASE_COST,
            write_per_batch_base_cost: DEFAULT_WRITE_PER_BATCH_BASE_COST,
            write_cost_per_byte: DEFAULT_WRITE_COST_PER_BYTE,
            cpu_ms_cost: DEFAULT_CPU_MS_COST,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct PdControllerConfigPayload {
    #[serde(rename = "request-unit", default)]
    request_unit: RequestUnitConfig,
}

/// Parses a JSON value stored by PD at `resource_group/controller` into [`RequestUnitConfig`].
///
/// Mirrors Go `loadServerConfig` (`controller.go:205-222`): any omitted fields inherit
/// [`RequestUnitConfig::default()`], and extra PD controller fields (such as Go duration strings
/// or string-encoded booleans) are ignored.
// go: pd/client/resource_group/controller loadServerConfig L2
pub fn parse_pd_controller_config(json_bytes: &[u8]) -> Result<RequestUnitConfig> {
    if json_bytes.is_empty() {
        return Ok(RequestUnitConfig::default());
    }
    let payload: PdControllerConfigPayload = serde_json::from_slice(json_bytes).map_err(|e| {
        Error::PdClientError(format!(
            "failed to parse resource_group/controller config: {e}"
        ))
    })?;
    Ok(payload.request_unit)
}

/// Resource consumption computed for a single KV/coprocessor RPC phase
/// (`rmpb.Consumption`, `pd/client/resource_group/controller/model.go`).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RuConsumption {
    pub rru: f64,
    pub wru: f64,
    pub read_bytes: f64,
    pub write_bytes: f64,
    pub total_cpu_time_ms: f64,
    pub kv_read_rpc_count: u64,
    pub kv_write_rpc_count: u64,
}

/// KV-side RU cost calculator (`pd/client/resource_group/controller/model.go:67-144`).
// go: pd/client/resource_group/controller KVCalculator L1
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct KvCalculator {
    pub config: RequestUnitConfig,
}

impl KvCalculator {
    pub const fn new(config: RequestUnitConfig) -> Self {
        Self { config }
    }

    /// Pre-RPC cost calculation (`KVCalculator.BeforeKVRequest`, `model.go:81-103`).
    // go: pd/client/resource_group/controller KVCalculator.BeforeKVRequest L1
    pub fn before_kv_request(
        &self,
        is_write: bool,
        write_bytes: u64,
        replica_number: i64,
    ) -> RuConsumption {
        let mut consumption = RuConsumption::default();
        if is_write {
            consumption.kv_write_rpc_count = 1;
            let write_bytes_f = write_bytes as f64;
            consumption.write_bytes = write_bytes_f;
            let replicas = if replica_number == 0 {
                1.0
            } else {
                replica_number as f64
            };
            consumption.wru = (self.config.write_base_cost
                + self.config.write_per_batch_base_cost * DEFAULT_AVG_BATCH_PROPORTION
                + self.config.write_cost_per_byte * write_bytes_f)
                * replicas;
        } else {
            consumption.kv_read_rpc_count = 1;
            consumption.rru = self.config.read_base_cost
                + self.config.read_per_batch_base_cost * DEFAULT_AVG_BATCH_PROPORTION;
        }
        consumption
    }

    /// Post-RPC cost calculation (`KVCalculator.AfterKVRequest`, `model.go:106-135`).
    // go: pd/client/resource_group/controller KVCalculator.AfterKVRequest L1
    pub fn after_kv_request(
        &self,
        is_write: bool,
        read_bytes: u64,
        kv_cpu: Duration,
    ) -> RuConsumption {
        let mut consumption = RuConsumption::default();
        if !is_write {
            let kv_cpu_ms = kv_cpu.as_nanos() as f64 / 1_000_000.0;
            consumption.total_cpu_time_ms = kv_cpu_ms;
            consumption.rru += self.config.cpu_ms_cost * kv_cpu_ms;
        }
        let read_bytes_f = read_bytes as f64;
        consumption.read_bytes = read_bytes_f;
        consumption.rru += self.config.read_cost_per_byte * read_bytes_f;
        consumption
    }
}

/// Extracts `(is_write, write_bytes)` from a TiKV [`Request`]
/// (`client-go/internal/resourcecontrol/resource_control.go:42-71`).
// go: client-go resourcecontrol.MakeRequestInfo L2
pub(crate) fn request_write_info(req: &dyn Request) -> (bool, u64) {
    let any = req.as_any();
    if let Some(r) = any.downcast_ref::<kvrpcpb::PrewriteRequest>() {
        let mut write_bytes: u64 = 0;
        for m in &r.mutations {
            write_bytes = write_bytes
                .saturating_add(m.key.len() as u64)
                .saturating_add(m.value.len() as u64);
        }
        write_bytes = write_bytes.saturating_add(r.primary_lock.len() as u64);
        for l in &r.secondaries {
            write_bytes = write_bytes.saturating_add(l.len() as u64);
        }
        return (true, write_bytes);
    }
    if let Some(r) = any.downcast_ref::<kvrpcpb::CommitRequest>() {
        let write_bytes: u64 = r.keys.iter().map(|k| k.len() as u64).sum();
        return (true, write_bytes);
    }
    // Exact match with Go `client-go/tikvrpc/tikvrpc.go:1456-1483`
    // (`IsTxnWriteRequest() || IsRawWriteRequest()`):
    //   Txn: PessimisticLock, Prewrite, Commit, BatchRollback, PessimisticRollback,
    //        CheckTxnStatus, CheckSecondaryLocks, Cleanup, TxnHeartBeat, ResolveLock,
    //        FlashbackToVersion, PrepareFlashbackToVersion, Flush
    //   Raw: RawPut, RawBatchPut, RawDelete only.
    let is_write = matches!(
        req.label(),
        "kv_pessimistic_lock"
            | "kv_prewrite"
            | "kv_commit"
            | "kv_batch_rollback"
            | "kv_pessimistic_rollback"
            | "kv_check_txn_status"
            | "kv_check_secondary_locks_request"
            | "kv_cleanup"
            | "kv_txn_heart_beat"
            | "kv_resolve_lock"
            | "kv_flashback_to_version"
            | "kv_prepare_flashback_to_version"
            | "kv_flush"
            | "raw_put"
            | "raw_batch_put"
            | "raw_delete"
    );
    (is_write, 0)
}

/// Extracts `(read_bytes, kv_cpu)` from a TiKV response
/// (`client-go/internal/resourcecontrol/resource_control.go:110-164`).
// go: client-go resourcecontrol.MakeResponseInfo L1
pub fn extract_response_info(resp: &dyn Any) -> (u64, Duration) {
    let mut read_bytes: u64 = 0;
    let details_v2: Option<&kvrpcpb::ExecDetailsV2>;
    let mut details_v1: Option<&kvrpcpb::ExecDetails> = None;

    if let Some(r) = resp.downcast_ref::<coprocessor::Response>() {
        details_v2 = r.exec_details_v2.as_deref();
        details_v1 = r.exec_details.as_ref();
        read_bytes = r.data.len() as u64;
    } else if let Some(r) = resp.downcast_ref::<kvrpcpb::GetResponse>() {
        details_v2 = r.exec_details_v2.as_deref();
    } else if let Some(r) = resp.downcast_ref::<kvrpcpb::BatchGetResponse>() {
        details_v2 = r.exec_details_v2.as_deref();
    } else if let Some(r) = resp.downcast_ref::<kvrpcpb::ScanResponse>() {
        details_v2 = None;
        read_bytes = r.encoded_len() as u64;
    } else {
        return (0, Duration::ZERO);
    }

    if let Some(scan_detail) = details_v2.and_then(|d| d.scan_detail_v2.as_ref()) {
        read_bytes = scan_detail.processed_versions_size;
    }
    let kv_cpu = extract_kv_cpu(details_v2, details_v1);
    (read_bytes, kv_cpu)
}

// go: client-go resourcecontrol.getKVCPU L1
fn extract_kv_cpu(
    details_v2: Option<&kvrpcpb::ExecDetailsV2>,
    details_v1: Option<&kvrpcpb::ExecDetails>,
) -> Duration {
    if let Some(td) = details_v2.and_then(|d| d.time_detail_v2.as_ref()) {
        return Duration::from_nanos(td.process_wall_time_ns);
    }
    if let Some(td) = details_v2.and_then(|d| d.time_detail.as_ref()) {
        return Duration::from_millis(td.process_wall_time_ms);
    }
    if let Some(td) = details_v1.and_then(|d| d.time_detail.as_ref()) {
        return Duration::from_millis(td.process_wall_time_ms);
    }
    Duration::ZERO
}

/// Snapshot of accumulated RU metrics from [`RuDetails`].
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RuDetailsSnapshot {
    pub rru: f64,
    pub wru: f64,
    pub ru_wait_duration: Duration,
    pub read_bytes: u64,
    pub kv_cpu: Duration,
    pub kv_read_rpc_count: u64,
    pub kv_write_rpc_count: u64,
}

/// Lock-free per-statement Request Unit accumulator (`client-go` `util.RUDetails`).
// go: client-go util.RUDetails L2
#[derive(Debug, Default)]
pub struct RuDetails {
    rru_bits: AtomicU64,
    wru_bits: AtomicU64,
    ru_wait_duration_ns: AtomicU64,
    read_bytes: AtomicU64,
    kv_cpu_ns: AtomicU64,
    kv_read_rpc_count: AtomicU64,
    kv_write_rpc_count: AtomicU64,
}

impl RuDetails {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn rru(&self) -> f64 {
        f64::from_bits(self.rru_bits.load(Ordering::Relaxed))
    }

    pub fn wru(&self) -> f64 {
        f64::from_bits(self.wru_bits.load(Ordering::Relaxed))
    }

    pub fn ru_wait_duration(&self) -> Duration {
        Duration::from_nanos(self.ru_wait_duration_ns.load(Ordering::Relaxed))
    }

    pub fn add_rru(&self, delta: f64) {
        if delta != 0.0 {
            atomic_add_f64(&self.rru_bits, delta);
        }
    }

    pub fn add_wru(&self, delta: f64) {
        if delta != 0.0 {
            atomic_add_f64(&self.wru_bits, delta);
        }
    }

    /// Accumulates one RPC phase's [`RuConsumption`] and wait duration into `self`.
    // go: client-go util.RUDetails.Update L2
    pub fn update(&self, consumption: &RuConsumption, wait_duration: Duration) {
        self.add_rru(consumption.rru);
        self.add_wru(consumption.wru);
        let wait_ns = u64::try_from(wait_duration.as_nanos()).unwrap_or(u64::MAX);
        if wait_ns != 0 {
            self.ru_wait_duration_ns
                .fetch_add(wait_ns, Ordering::Relaxed);
        }
        if consumption.read_bytes > 0.0 {
            self.read_bytes
                .fetch_add(consumption.read_bytes as u64, Ordering::Relaxed);
        }
        if consumption.total_cpu_time_ms > 0.0 {
            let cpu_ns = (consumption.total_cpu_time_ms * 1_000_000.0) as u64;
            self.kv_cpu_ns.fetch_add(cpu_ns, Ordering::Relaxed);
        }
        if consumption.kv_read_rpc_count != 0 {
            self.kv_read_rpc_count
                .fetch_add(consumption.kv_read_rpc_count, Ordering::Relaxed);
        }
        if consumption.kv_write_rpc_count != 0 {
            self.kv_write_rpc_count
                .fetch_add(consumption.kv_write_rpc_count, Ordering::Relaxed);
        }
    }

    /// Merges another [`RuDetails`] into `self`.
    // go: client-go util.RUDetails.Merge L2
    pub fn merge(&self, other: &RuDetails) {
        let snap = other.snapshot();
        self.add_rru(snap.rru);
        self.add_wru(snap.wru);
        let wait_ns = u64::try_from(snap.ru_wait_duration.as_nanos()).unwrap_or(u64::MAX);
        if wait_ns != 0 {
            self.ru_wait_duration_ns
                .fetch_add(wait_ns, Ordering::Relaxed);
        }
        if snap.read_bytes != 0 {
            self.read_bytes
                .fetch_add(snap.read_bytes, Ordering::Relaxed);
        }
        let cpu_ns = u64::try_from(snap.kv_cpu.as_nanos()).unwrap_or(u64::MAX);
        if cpu_ns != 0 {
            self.kv_cpu_ns.fetch_add(cpu_ns, Ordering::Relaxed);
        }
        if snap.kv_read_rpc_count != 0 {
            self.kv_read_rpc_count
                .fetch_add(snap.kv_read_rpc_count, Ordering::Relaxed);
        }
        if snap.kv_write_rpc_count != 0 {
            self.kv_write_rpc_count
                .fetch_add(snap.kv_write_rpc_count, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> RuDetailsSnapshot {
        RuDetailsSnapshot {
            rru: self.rru(),
            wru: self.wru(),
            ru_wait_duration: self.ru_wait_duration(),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            kv_cpu: Duration::from_nanos(self.kv_cpu_ns.load(Ordering::Relaxed)),
            kv_read_rpc_count: self.kv_read_rpc_count.load(Ordering::Relaxed),
            kv_write_rpc_count: self.kv_write_rpc_count.load(Ordering::Relaxed),
        }
    }
}

fn atomic_add_f64(slot: &AtomicU64, delta: f64) {
    let mut cur = slot.load(Ordering::Relaxed);
    loop {
        let next = (f64::from_bits(cur) + delta).to_bits();
        match slot.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => cur = observed,
        }
    }
}

tokio::task_local! {
    static RU_DETAILS: Arc<RuDetails>;
}

/// Runs `fut` with `details` bound as the task-local [`RuDetails`]
/// (analogous to Go `context.WithValue(ctx, util.RUDetailsCtxKey, details)`).
// go: client-go util.RUDetailsCtxKey L2
pub async fn with_ru_details<F: Future>(details: Arc<RuDetails>, fut: F) -> F::Output {
    RU_DETAILS.scope(details, fut).await
}

/// Returns the current task-local [`RuDetails`], if any.
pub fn current_ru_details() -> Option<Arc<RuDetails>> {
    RU_DETAILS.try_with(Arc::clone).ok()
}

/// Runs `fut` with `details` bound as the task-local [`RuDetails`] when `Some`, or leaves
/// the task-local unbound when `None` (used to propagate `RU_DETAILS` into `JoinSet::spawn`
/// shard/store workers, mirroring `util::exec_details::scope_optional`).
pub(crate) async fn scope_optional<F: Future>(
    details: Option<Arc<RuDetails>>,
    fut: F,
) -> F::Output {
    match details {
        Some(details) => with_ru_details(details, fut).await,
        None => fut.await,
    }
}

/// Stream of PD MetaStorage watch event batches.
pub type MetaStorageWatchStream = BoxStream<'static, Result<Vec<meta_storagepb::Event>>>;

/// PD backend interface used by [`ResourceGroupController`] for loading and watching RU
/// coefficients and resource group metadata.
#[async_trait]
pub trait ResourceGroupProvider: Send + Sync + 'static {
    async fn get_resource_group(
        &self,
        name: &str,
    ) -> Result<Option<resource_manager::ResourceGroup>>;

    async fn meta_storage_get(
        &self,
        key: Vec<u8>,
        prefix: bool,
    ) -> Result<meta_storagepb::GetResponse>;

    async fn meta_storage_watch(
        &self,
        key: Vec<u8>,
        prefix: bool,
        start_revision: i64,
        prev_kv: bool,
    ) -> Result<MetaStorageWatchStream>;
}

#[async_trait]
impl ResourceGroupProvider for PdRpcClient {
    async fn get_resource_group(
        &self,
        name: &str,
    ) -> Result<Option<resource_manager::ResourceGroup>> {
        self.pd_retry_client()
            .clone()
            .get_resource_group(name)
            .await
    }

    async fn meta_storage_get(
        &self,
        key: Vec<u8>,
        prefix: bool,
    ) -> Result<meta_storagepb::GetResponse> {
        self.pd_retry_client()
            .clone()
            .meta_storage_get(key, prefix)
            .await
    }

    async fn meta_storage_watch(
        &self,
        key: Vec<u8>,
        prefix: bool,
        start_revision: i64,
        prev_kv: bool,
    ) -> Result<MetaStorageWatchStream> {
        let stream = self
            .pd_retry_client()
            .clone()
            .meta_storage_watch(key, prefix, start_revision, prev_kv)
            .await?;
        Ok(stream
            .map(|res| match res {
                Ok(resp) => {
                    if let Some(err) = resp.header.and_then(|h| h.error) {
                        Err(Error::PdClientError(err.message))
                    } else {
                        Ok(resp.events)
                    }
                }
                Err(status) => Err(Error::from(status)),
            })
            .boxed())
    }
}

/// Non-owning [`ResourceGroupProvider`] adapter holding [`Weak<PdRpcClient>`] so installing a
/// [`ResourceGroupController`] on `PdRpcClient.resource_control` does not create an `Arc`
/// reference cycle (`PdRpcClient -> ResourceGroupController -> PdRpcClient`).
struct WeakPdProvider(Weak<PdRpcClient>);

#[async_trait]
impl ResourceGroupProvider for WeakPdProvider {
    async fn get_resource_group(
        &self,
        name: &str,
    ) -> Result<Option<resource_manager::ResourceGroup>> {
        let Some(pd) = self.0.upgrade() else {
            return Err(Error::PdClientError("pd client closed".to_owned()));
        };
        pd.get_resource_group(name).await
    }

    async fn meta_storage_get(
        &self,
        key: Vec<u8>,
        prefix: bool,
    ) -> Result<meta_storagepb::GetResponse> {
        let Some(pd) = self.0.upgrade() else {
            return Err(Error::PdClientError("pd client closed".to_owned()));
        };
        pd.meta_storage_get(key, prefix).await
    }

    async fn meta_storage_watch(
        &self,
        key: Vec<u8>,
        prefix: bool,
        start_revision: i64,
        prev_kv: bool,
    ) -> Result<MetaStorageWatchStream> {
        let Some(pd) = self.0.upgrade() else {
            return Err(Error::PdClientError("pd client closed".to_owned()));
        };
        pd.meta_storage_watch(key, prefix, start_revision, prev_kv)
            .await
    }
}

#[derive(Clone, Debug)]
struct CachedGroup {
    /// Shared: every request looks at it.
    meta: Arc<resource_manager::ResourceGroup>,
    tombstone: bool,
}

/// Client-side resource group controller implementing RU calculation, PD RU coefficient
/// loading/hot-reload, resource group metadata caching/hot-reload, and per-group priority
/// override (`ResourceControlContext.override_priority`).
///
/// Mirrors Go `pd/client/resource_group/controller.ResourceGroupsController` (without client-side
/// token-bucket waiting / `AcquireTokenBuckets`).
// go: pd/client/resource_group/controller ResourceGroupsController L2
pub struct ResourceGroupController {
    provider: Arc<dyn ResourceGroupProvider>,
    enabled: AtomicBool,
    // Every request reads these two; they hardly ever change.
    ru_config: ArcSwap<RequestUnitConfig>,
    groups: ArcSwap<HashMap<String, CachedGroup>>,
    initial_cfg_revision: AtomicU64,
    initial_meta_revision: AtomicU64,
    watch_retry_interval: Duration,
    stop_flag: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    watch_handle: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for ResourceGroupController {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResourceGroupController")
            .field("enabled", &self.is_enabled())
            .field("ru_config", &self.ru_config())
            .finish()
    }
}

impl Drop for ResourceGroupController {
    fn drop(&mut self) {
        self.stop();
    }
}

impl ResourceGroupController {
    /// Creates a [`ResourceGroupController`] from `provider`, loads the initial RU coefficients
    /// from PD (`resource_group/controller`, falling back to [`RequestUnitConfig::default()`] when
    /// unset), and seeds the resource group metadata cache (`resource_group/settings`).
    ///
    /// Starts with resource control **disabled** (`set_enabled(false)`); call
    /// [`Self::set_enabled(true)`] once the host enables resource control and
    /// [`Self::start_watch`] to track PD config/group updates in the background.
    // go: pd/client/resource_group/controller NewResourceGroupController L2
    pub async fn load_with_provider(provider: Arc<dyn ResourceGroupProvider>) -> Result<Arc<Self>> {
        Self::load_with_provider_and_retry(provider, DEFAULT_WATCH_RETRY_INTERVAL).await
    }

    /// Like [`Self::load_with_provider`] with a custom watch reconnect delay (useful in tests).
    pub async fn load_with_provider_and_retry(
        provider: Arc<dyn ResourceGroupProvider>,
        watch_retry_interval: Duration,
    ) -> Result<Arc<Self>> {
        let cfg_resp = provider
            .meta_storage_get(CONTROLLER_CONFIG_PATH.as_bytes().to_vec(), false)
            .await?;
        let cfg_revision = cfg_resp
            .header
            .as_ref()
            .map_or(0, |h| h.revision.max(0) as u64);
        let ru_config = if let Some(kv) = cfg_resp.kvs.first() {
            parse_pd_controller_config(&kv.value)?
        } else {
            warn!("[resource group controller] server does not save config, using default RU coefficients");
            RequestUnitConfig::default()
        };

        let mut groups = HashMap::new();
        let mut meta_revision = 0u64;
        match provider
            .meta_storage_get(GROUP_SETTINGS_PATH_PREFIX.as_bytes().to_vec(), true)
            .await
        {
            Ok(resp) => {
                meta_revision = resp.header.as_ref().map_or(0, |h| h.revision.max(0) as u64);
                for kv in &resp.kvs {
                    if let Ok(group) = resource_manager::ResourceGroup::decode(kv.value.as_slice())
                    {
                        groups.insert(
                            group.name.clone(),
                            CachedGroup {
                                meta: Arc::new(group),
                                tombstone: false,
                            },
                        );
                    }
                }
            }
            Err(err) => {
                warn!(error:% = err; "[resource group controller] initial LoadResourceGroups failed");
            }
        }

        info!(
            "loaded resource controller RU config: {:?} (groups: {})",
            ru_config,
            groups.len()
        );
        Ok(Arc::new(Self {
            provider,
            enabled: AtomicBool::new(false),
            ru_config: ArcSwap::from_pointee(ru_config),
            groups: ArcSwap::from_pointee(groups),
            initial_cfg_revision: AtomicU64::new(cfg_revision),
            initial_meta_revision: AtomicU64::new(meta_revision),
            watch_retry_interval,
            stop_flag: Arc::new(AtomicBool::new(false)),
            stop_notify: Arc::new(Notify::new()),
            watch_handle: Mutex::new(None),
        }))
    }

    /// Loads a [`ResourceGroupController`] from a live [`PdRpcClient`].
    ///
    /// Stores a [`Weak`] handle to `pd` inside the controller so installing the controller on
    /// `pd` (`TransactionClient::init_resource_group_controller`) does not form an `Arc` cycle.
    pub async fn load_from_pd(pd: Arc<PdRpcClient>) -> Result<Arc<Self>> {
        let provider: Arc<dyn ResourceGroupProvider> =
            Arc::new(WeakPdProvider(Arc::downgrade(&pd)));
        // Keep `pd` alive for the initial MetaStorage load; once returned, the controller holds
        // only the Weak handle.
        let ctl = Self::load_with_provider(provider).await?;
        drop(pd);
        Ok(ctl)
    }

    /// Enables or disables request interception (`client-go` `ResourceControlSwitch`).
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }

    /// Returns whether request interception is currently enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Returns the currently active [`RequestUnitConfig`].
    // go: pd/client/resource_group/controller ResourceGroupsController.GetConfig L2
    pub fn ru_config(&self) -> RequestUnitConfig {
        **self.ru_config.load()
    }

    /// Replaces the active [`RequestUnitConfig`] (for tests or explicit overrides).
    pub fn set_ru_config(&self, config: RequestUnitConfig) {
        self.ru_config.store(Arc::new(config));
    }

    /// Returns the [`KvCalculator`] using the current [`RequestUnitConfig`].
    pub fn calculator(&self) -> KvCalculator {
        KvCalculator::new(self.ru_config())
    }

    /// Returns a cached non-tombstone resource group by exact (case-sensitive) name.
    pub fn get_resource_group_cached(&self, name: &str) -> Option<resource_manager::ResourceGroup> {
        self.groups
            .load()
            .get(name)
            .filter(|entry| !entry.tombstone)
            .map(|entry| entry.meta.as_ref().clone())
    }

    /// Looks up a resource group by exact (case-sensitive) name, fetching from PD
    /// (`GetResourceGroup`) on cache miss. Tombstoned or missing groups return
    /// [`Error::ResourceGroupError`], matching Go `ResourceGroupsController.GetResourceGroup`
    /// (`controller.go:464-499, 706-712`).
    // go: pd/client/resource_group/controller ResourceGroupsController.GetResourceGroup L2
    pub async fn get_resource_group(&self, name: &str) -> Result<resource_manager::ResourceGroup> {
        self.try_get_resource_group(name, false).await
    }

    /// Changes a copy of the groups; `change` runs again if another change comes first.
    fn update_groups(&self, change: impl Fn(&mut HashMap<String, CachedGroup>)) {
        self.groups.rcu(|groups| {
            let mut groups = HashMap::clone(groups);
            change(&mut groups);
            groups
        });
    }

    async fn try_get_resource_group_entry(
        &self,
        name: &str,
        use_tombstone: bool,
    ) -> Result<CachedGroup> {
        if let Some(entry) = self.groups.load().get(name) {
            if !use_tombstone && entry.tombstone {
                return Err(Error::ResourceGroupError {
                    name: name.to_owned(),
                    message: format!("{name} does not exist"),
                });
            }
            return Ok(entry.clone());
        }

        let group = self.provider.get_resource_group(name).await?;
        let Some(group) = group else {
            return Err(Error::ResourceGroupError {
                name: name.to_owned(),
                message: format!("{name} does not exist"),
            });
        };

        let fetched = CachedGroup {
            meta: Arc::new(group),
            tombstone: false,
        };
        // The watch may have added it, or its tombstone, in the meantime: that one is newer.
        self.update_groups(|groups| {
            groups
                .entry(name.to_owned())
                .or_insert_with(|| fetched.clone());
        });
        Ok(self.groups.load().get(name).cloned().unwrap_or(fetched))
    }

    async fn try_get_resource_group(
        &self,
        name: &str,
        use_tombstone: bool,
    ) -> Result<resource_manager::ResourceGroup> {
        self.try_get_resource_group_entry(name, use_tombstone)
            .await
            .map(|e| e.meta.as_ref().clone())
    }

    async fn check_background_settings(
        &self,
        bg: Option<&resource_manager::BackgroundSettings>,
        request_source: &str,
    ) -> bool {
        if request_source.is_empty() {
            return false;
        }
        let owned_default;
        let bg = if let Some(bg) = bg {
            Some(bg)
        } else {
            owned_default = self
                .try_get_resource_group(DEFAULT_RESOURCE_GROUP_NAME, false)
                .await
                .ok()
                .and_then(|g| g.background_settings);
            owned_default.as_ref()
        };
        is_background_job(bg, request_source)
    }

    /// Checks whether `request_source` matches a background job type configured on
    /// `resource_group_name` (or on `"default"` when the group has no `background_settings`).
    ///
    /// Mirrors Go `ResourceGroupsController.IsBackgroundRequest` / `checkBackgroundSettings`
    /// (`controller.go:674-703`).
    // go: pd/client/resource_group/controller ResourceGroupsController.IsBackgroundRequest L2
    pub async fn is_background_request(
        &self,
        resource_group_name: &str,
        request_source: &str,
    ) -> bool {
        if request_source.is_empty() {
            return false;
        }
        let Ok(group) = self
            .try_get_resource_group(resource_group_name, false)
            .await
        else {
            return false;
        };
        self.check_background_settings(group.background_settings.as_ref(), request_source)
            .await
    }

    /// Pre-RPC hook matching `client-go` `interceptedClient.SendRequest` (`client_interceptor.go:48-66`)
    /// and `ResourceGroupsController.OnRequestWait` (`controller.go:639-647`, without token-bucket wait).
    ///
    /// Returns `Ok(None)` when resource control is disabled, `resource_group_name` is empty, or the
    /// request is bypassed (`internal_others` or background job). Otherwise returns
    /// `Ok(Some((consumption, group_priority)))`, or `Err(Error::ResourceGroupError)` if the
    /// resource group does not exist in PD.
    // go: pd/client/resource_group/controller ResourceGroupsController.OnRequestWait L2
    pub async fn on_request(
        &self,
        resource_group_name: &str,
        request_source: &str,
        is_write: bool,
        write_bytes: u64,
        replica_number: i64,
    ) -> Result<Option<(RuConsumption, u32)>> {
        if resource_group_name.is_empty() || !self.is_enabled() {
            return Ok(None);
        }
        if request_source.contains(INTERNAL_OTHERS_REQUEST_SOURCE) {
            return Ok(None);
        }
        // Almost always: the group, and the default group if its settings are needed, are cached.
        {
            let groups = self.groups.load();
            if let Some(entry) = groups.get(resource_group_name) {
                let own = entry.meta.background_settings.as_ref();
                let default = groups
                    .get(DEFAULT_RESOURCE_GROUP_NAME)
                    .filter(|default| !default.tombstone);
                if entry.tombstone || own.is_some() || default.is_some() {
                    let settings =
                        own.or_else(|| default.and_then(|d| d.meta.background_settings.as_ref()));
                    if !entry.tombstone && is_background_job(settings, request_source) {
                        return Ok(None);
                    }
                    let consumption =
                        self.calculator()
                            .before_kv_request(is_write, write_bytes, replica_number);
                    return Ok(Some((consumption, entry.meta.priority)));
                }
            }
        }
        let entry = self
            .try_get_resource_group_entry(resource_group_name, true)
            .await?;
        if !entry.tombstone
            && self
                .check_background_settings(entry.meta.background_settings.as_ref(), request_source)
                .await
        {
            return Ok(None);
        }
        let consumption =
            self.calculator()
                .before_kv_request(is_write, write_bytes, replica_number);
        Ok(Some((consumption, entry.meta.priority)))
    }

    /// Post-RPC hook matching `ResourceGroupsController.OnResponseWait`
    /// (`controller.go:662-671`, without token-bucket wait).
    // go: pd/client/resource_group/controller ResourceGroupsController.OnResponseWait L2
    pub fn on_response(&self, is_write: bool, read_bytes: u64, kv_cpu: Duration) -> RuConsumption {
        self.calculator()
            .after_kv_request(is_write, read_bytes, kv_cpu)
    }

    /// Starts the background PD MetaStorage watch loop for `resource_group/controller` (RU
    /// coefficient hot updates) and `resource_group/settings` (group priority / tombstone updates).
    ///
    /// The watch task holds only a [`Weak`] reference to `self`, so dropping the last external
    /// `Arc<ResourceGroupController>` automatically runs [`Drop`] → [`Self::stop`] without leaking
    /// the background task or its PD streams.
    ///
    /// Safe to call once; subsequent calls are no-ops if a watch task is already running.
    // go: pd/client/resource_group/controller ResourceGroupsController.Start L2
    pub fn start_watch(self: &Arc<Self>) {
        let mut handle_guard = self.watch_handle.lock().unwrap_or_else(|e| e.into_inner());
        if handle_guard.is_some() {
            return;
        }
        self.stop_flag.store(false, Ordering::Release);
        let weak = Arc::downgrade(self);
        let provider = Arc::clone(&self.provider);
        let stop_flag = Arc::clone(&self.stop_flag);
        let stop_notify = Arc::clone(&self.stop_notify);
        let watch_retry_interval = self.watch_retry_interval;
        let initial_cfg_rev = self.initial_cfg_revision.load(Ordering::Relaxed) as i64;
        let initial_meta_rev = self.initial_meta_revision.load(Ordering::Relaxed) as i64;
        let handle = tokio::spawn(Self::watch_loop(
            weak,
            provider,
            stop_flag,
            stop_notify,
            watch_retry_interval,
            initial_cfg_rev,
            initial_meta_rev,
        ));
        *handle_guard = Some(handle);
    }

    /// Stops the background watch task, if running.
    // go: pd/client/resource_group/controller ResourceGroupsController.Stop L2
    pub fn stop(&self) {
        self.stop_flag.store(true, Ordering::Release);
        self.stop_notify.notify_waiters();
        if let Some(handle) = self
            .watch_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
    }

    async fn watch_loop(
        weak: Weak<Self>,
        provider: Arc<dyn ResourceGroupProvider>,
        stop_flag: Arc<AtomicBool>,
        stop_notify: Arc<Notify>,
        watch_retry_interval: Duration,
        mut cfg_rev: i64,
        mut meta_rev: i64,
    ) {
        let mut cfg_stream = Self::open_cfg_watch(&provider, cfg_rev).await;
        let mut meta_stream = Self::open_meta_watch(&provider, meta_rev).await;

        let retry_sleep = tokio::time::sleep(watch_retry_interval);
        tokio::pin!(retry_sleep);

        loop {
            if stop_flag.load(Ordering::Acquire) || weak.strong_count() == 0 {
                return;
            }
            tokio::select! {
                _ = stop_notify.notified() => {
                    if stop_flag.load(Ordering::Acquire) || weak.strong_count() == 0 {
                        return;
                    }
                }
                item = next_watch_item(&mut cfg_stream), if cfg_stream.is_some() => {
                    let Some(this) = weak.upgrade() else {
                        return;
                    };
                    match item {
                        Some(Ok(events)) => {
                            for ev in events {
                                if let Some(kv) = ev.kv {
                                    cfg_rev = kv.mod_revision;
                                    match parse_pd_controller_config(&kv.value) {
                                        Ok(cfg) => {
                                            this.set_ru_config(cfg);
                                            info!("reloaded resource controller RU config: {:?}", cfg);
                                        }
                                        Err(err) => {
                                            warn!(error:% = err; "[resource group controller] failed to parse updated RU config");
                                        }
                                    }
                                }
                            }
                        }
                        Some(Err(err)) => {
                            warn!(error:% = err; "[resource group controller] config watch error; scheduling retry");
                            cfg_stream = None;
                            retry_sleep.as_mut().reset(tokio::time::Instant::now() + watch_retry_interval);
                        }
                        None => {
                            cfg_stream = None;
                            retry_sleep.as_mut().reset(tokio::time::Instant::now() + watch_retry_interval);
                        }
                    }
                }
                item = next_watch_item(&mut meta_stream), if meta_stream.is_some() => {
                    let Some(this) = weak.upgrade() else {
                        return;
                    };
                    match item {
                        Some(Ok(events)) => {
                            this.apply_meta_events(events, &mut meta_rev);
                        }
                        Some(Err(err)) => {
                            warn!(error:% = err; "[resource group controller] group meta watch error; scheduling retry");
                            meta_stream = None;
                            retry_sleep.as_mut().reset(tokio::time::Instant::now() + watch_retry_interval);
                        }
                        None => {
                            meta_stream = None;
                            retry_sleep.as_mut().reset(tokio::time::Instant::now() + watch_retry_interval);
                        }
                    }
                }
                _ = &mut retry_sleep => {
                    if weak.strong_count() == 0 {
                        return;
                    }
                    if cfg_stream.is_none() {
                        cfg_stream = Self::open_cfg_watch(&provider, cfg_rev).await;
                    }
                    if meta_stream.is_none() {
                        meta_stream = Self::open_meta_watch(&provider, meta_rev).await;
                    }
                    retry_sleep.as_mut().reset(tokio::time::Instant::now() + watch_retry_interval);
                }
            }
        }
    }

    async fn open_cfg_watch(
        provider: &Arc<dyn ResourceGroupProvider>,
        rev: i64,
    ) -> Option<MetaStorageWatchStream> {
        match provider
            .meta_storage_watch(CONTROLLER_CONFIG_PATH.as_bytes().to_vec(), true, rev, false)
            .await
        {
            Ok(stream) => Some(stream),
            Err(err) => {
                warn!(error:% = err; "[resource group controller] watch resource group config failed");
                None
            }
        }
    }

    async fn open_meta_watch(
        provider: &Arc<dyn ResourceGroupProvider>,
        rev: i64,
    ) -> Option<MetaStorageWatchStream> {
        match provider
            .meta_storage_watch(
                GROUP_SETTINGS_PATH_PREFIX.as_bytes().to_vec(),
                true,
                rev,
                true,
            )
            .await
        {
            Ok(stream) => Some(stream),
            Err(err) => {
                warn!(error:% = err; "[resource group controller] watch resource group meta failed");
                None
            }
        }
    }

    fn apply_meta_events(&self, events: Vec<meta_storagepb::Event>, meta_rev: &mut i64) {
        for ev in events {
            if let Some(kv) = &ev.kv {
                *meta_rev = kv.mod_revision;
            }
            match meta_storagepb::event::EventType::try_from(ev.r#type) {
                Ok(meta_storagepb::event::EventType::Put) => {
                    let Some(kv) = ev.kv else {
                        continue;
                    };
                    let Ok(group) = resource_manager::ResourceGroup::decode(kv.value.as_slice())
                    else {
                        continue;
                    };
                    let entry = CachedGroup {
                        meta: Arc::new(group),
                        tombstone: false,
                    };
                    self.update_groups(|groups| {
                        groups.insert(entry.meta.name.clone(), entry.clone());
                    });
                }
                Ok(meta_storagepb::event::EventType::Delete) => {
                    // Mirrors Go `controller.go:381-393`: decode group name from prev_kv and mark
                    // tombstone (using default group metadata for in-flight requests; never delete
                    // "default").
                    let Some(prev_kv) = ev.prev_kv else {
                        continue;
                    };
                    let Ok(group) =
                        resource_manager::ResourceGroup::decode(prev_kv.value.as_slice())
                    else {
                        continue;
                    };
                    if group.name == DEFAULT_RESOURCE_GROUP_NAME {
                        continue;
                    }
                    self.update_groups(|groups| {
                        let default_meta = groups
                            .get(DEFAULT_RESOURCE_GROUP_NAME)
                            .map(|g| g.meta.clone());
                        if let Some(default_meta) = default_meta {
                            if let Some(entry) = groups.get_mut(&group.name) {
                                entry.meta = default_meta;
                                entry.tombstone = true;
                            }
                        } else {
                            groups.remove(&group.name);
                        }
                    });
                }
                Err(_) => {}
            }
        }
    }
}

/// Whether `request_source` is one of the background jobs of `settings`.
fn is_background_job(
    settings: Option<&resource_manager::BackgroundSettings>,
    request_source: &str,
) -> bool {
    let Some((_, job_type)) = request_source.rsplit_once('_') else {
        return false;
    };
    settings.is_some_and(|s| s.job_types.iter().any(|t| t == job_type))
}

async fn next_watch_item(
    stream: &mut Option<MetaStorageWatchStream>,
) -> Option<Result<Vec<meta_storagepb::Event>>> {
    match stream {
        Some(s) => s.next().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use futures::channel::mpsc;

    use super::*;

    struct FakeProvider {
        cfg_json: Mutex<Option<Vec<u8>>>,
        groups: Mutex<HashMap<String, resource_manager::ResourceGroup>>,
        cfg_watch_tx: Mutex<Option<mpsc::UnboundedSender<Result<Vec<meta_storagepb::Event>>>>>,
        meta_watch_tx: Mutex<Option<mpsc::UnboundedSender<Result<Vec<meta_storagepb::Event>>>>>,
        cfg_watch_opens: AtomicUsize,
        meta_watch_opens: AtomicUsize,
    }

    impl FakeProvider {
        fn new(cfg_json: Option<Vec<u8>>, groups: Vec<resource_manager::ResourceGroup>) -> Self {
            let map = groups.into_iter().map(|g| (g.name.clone(), g)).collect();
            Self {
                cfg_json: Mutex::new(cfg_json),
                groups: Mutex::new(map),
                cfg_watch_tx: Mutex::new(None),
                meta_watch_tx: Mutex::new(None),
                cfg_watch_opens: AtomicUsize::new(0),
                meta_watch_opens: AtomicUsize::new(0),
            }
        }

        fn send_cfg_event(&self, json: Vec<u8>, rev: i64) {
            let tx = self.cfg_watch_tx.lock().unwrap().clone().unwrap();
            let ev = meta_storagepb::Event {
                r#type: meta_storagepb::event::EventType::Put as i32,
                kv: Some(meta_storagepb::KeyValue {
                    key: CONTROLLER_CONFIG_PATH.as_bytes().to_vec(),
                    value: json,
                    mod_revision: rev,
                    ..Default::default()
                }),
                prev_kv: None,
            };
            tx.unbounded_send(Ok(vec![ev])).unwrap();
        }

        fn send_meta_put(&self, group: &resource_manager::ResourceGroup, rev: i64) {
            let tx = self.meta_watch_tx.lock().unwrap().clone().unwrap();
            let ev = meta_storagepb::Event {
                r#type: meta_storagepb::event::EventType::Put as i32,
                kv: Some(meta_storagepb::KeyValue {
                    key: format!("{GROUP_SETTINGS_PATH_PREFIX}/{}", group.name).into_bytes(),
                    value: group.encode_to_vec(),
                    mod_revision: rev,
                    ..Default::default()
                }),
                prev_kv: None,
            };
            tx.unbounded_send(Ok(vec![ev])).unwrap();
        }

        fn send_meta_delete(&self, group: &resource_manager::ResourceGroup, rev: i64) {
            let tx = self.meta_watch_tx.lock().unwrap().clone().unwrap();
            let ev = meta_storagepb::Event {
                r#type: meta_storagepb::event::EventType::Delete as i32,
                kv: Some(meta_storagepb::KeyValue {
                    key: format!("{GROUP_SETTINGS_PATH_PREFIX}/{}", group.name).into_bytes(),
                    mod_revision: rev,
                    ..Default::default()
                }),
                prev_kv: Some(meta_storagepb::KeyValue {
                    key: format!("{GROUP_SETTINGS_PATH_PREFIX}/{}", group.name).into_bytes(),
                    value: group.encode_to_vec(),
                    mod_revision: rev - 1,
                    ..Default::default()
                }),
            };
            tx.unbounded_send(Ok(vec![ev])).unwrap();
        }

        fn close_cfg_watch(&self) {
            *self.cfg_watch_tx.lock().unwrap() = None;
        }
    }

    #[async_trait]
    impl ResourceGroupProvider for FakeProvider {
        async fn get_resource_group(
            &self,
            name: &str,
        ) -> Result<Option<resource_manager::ResourceGroup>> {
            Ok(self.groups.lock().unwrap().get(name).cloned())
        }

        async fn meta_storage_get(
            &self,
            key: Vec<u8>,
            prefix: bool,
        ) -> Result<meta_storagepb::GetResponse> {
            if key == CONTROLLER_CONFIG_PATH.as_bytes() && !prefix {
                let kvs = self
                    .cfg_json
                    .lock()
                    .unwrap()
                    .clone()
                    .map(|value| {
                        vec![meta_storagepb::KeyValue {
                            key,
                            value,
                            mod_revision: 10,
                            ..Default::default()
                        }]
                    })
                    .unwrap_or_default();
                return Ok(meta_storagepb::GetResponse {
                    header: Some(meta_storagepb::ResponseHeader {
                        revision: 10,
                        ..Default::default()
                    }),
                    kvs,
                    ..Default::default()
                });
            }
            if key == GROUP_SETTINGS_PATH_PREFIX.as_bytes() && prefix {
                let kvs = self
                    .groups
                    .lock()
                    .unwrap()
                    .values()
                    .map(|g| meta_storagepb::KeyValue {
                        key: format!("{GROUP_SETTINGS_PATH_PREFIX}/{}", g.name).into_bytes(),
                        value: g.encode_to_vec(),
                        mod_revision: 20,
                        ..Default::default()
                    })
                    .collect();
                return Ok(meta_storagepb::GetResponse {
                    header: Some(meta_storagepb::ResponseHeader {
                        revision: 20,
                        ..Default::default()
                    }),
                    kvs,
                    ..Default::default()
                });
            }
            Ok(Default::default())
        }

        async fn meta_storage_watch(
            &self,
            key: Vec<u8>,
            _prefix: bool,
            _start_revision: i64,
            _prev_kv: bool,
        ) -> Result<MetaStorageWatchStream> {
            let (tx, rx) = mpsc::unbounded();
            if key == CONTROLLER_CONFIG_PATH.as_bytes() {
                self.cfg_watch_opens.fetch_add(1, Ordering::Relaxed);
                *self.cfg_watch_tx.lock().unwrap() = Some(tx);
            } else {
                self.meta_watch_opens.fetch_add(1, Ordering::Relaxed);
                *self.meta_watch_tx.lock().unwrap() = Some(tx);
            }
            Ok(rx.boxed())
        }
    }

    fn make_group(name: &str, priority: u32) -> resource_manager::ResourceGroup {
        resource_manager::ResourceGroup {
            name: name.to_owned(),
            priority,
            ..Default::default()
        }
    }

    #[test]
    fn parse_pd_controller_config_handles_full_partial_and_empty_json() {
        let full = br#"{
            "degraded-mode-wait-duration": "0s",
            "ltb-max-wait-duration": "30s",
            "ltb-token-rpc-max-delay": "1s",
            "request-unit": {
                "read-base-cost": 0.25,
                "read-per-batch-base-cost": 1.0,
                "read-cost-per-byte": 0.0001,
                "write-base-cost": 2.0,
                "write-per-batch-base-cost": 2.0,
                "write-cost-per-byte": 0.002,
                "read-cpu-ms-cost": 0.5
            },
            "enable-controller-trace-log": "false"
        }"#;
        let cfg = parse_pd_controller_config(full).unwrap();
        assert_eq!(cfg.read_base_cost, 0.25);
        assert_eq!(cfg.read_per_batch_base_cost, 1.0);
        assert_eq!(cfg.read_cost_per_byte, 0.0001);
        assert_eq!(cfg.write_base_cost, 2.0);
        assert_eq!(cfg.write_per_batch_base_cost, 2.0);
        assert_eq!(cfg.write_cost_per_byte, 0.002);
        assert_eq!(cfg.cpu_ms_cost, 0.5);

        // Partial JSON inherits Go defaults for omitted keys.
        let partial = br#"{"request-unit":{"read-base-cost":0.5}}"#;
        let cfg = parse_pd_controller_config(partial).unwrap();
        assert_eq!(cfg.read_base_cost, 0.5);
        assert_eq!(
            cfg.read_per_batch_base_cost,
            DEFAULT_READ_PER_BATCH_BASE_COST
        );
        assert_eq!(cfg.read_cost_per_byte, DEFAULT_READ_COST_PER_BYTE);
        assert_eq!(cfg.cpu_ms_cost, DEFAULT_CPU_MS_COST);

        // Empty payload falls back to defaults.
        assert_eq!(
            parse_pd_controller_config(b"").unwrap(),
            RequestUnitConfig::default()
        );
    }

    #[test]
    fn kv_calculator_matches_go_formulas_and_response_extraction() {
        let calc = KvCalculator::new(RequestUnitConfig::default());

        // Read before: 0.125 + 0.5 * 0.7 = 0.475
        let pre = calc.before_kv_request(false, 0, 0);
        assert!((pre.rru - 0.475).abs() < 1e-12);
        assert_eq!(pre.wru, 0.0);
        assert_eq!(pre.kv_read_rpc_count, 1);

        // Read after: 64 KiB read (= 1.0 RRU) + 3 ms CPU (= 1.0 RRU) = 2.0 RRU
        let post = calc.after_kv_request(false, 64 * 1024, Duration::from_millis(3));
        assert!((post.rru - 2.0).abs() < 1e-12);
        assert_eq!(post.read_bytes, (64 * 1024) as f64);
        assert!((post.total_cpu_time_ms - 3.0).abs() < 1e-12);

        // Write before: (1 + 1*0.7 + 2048/1024) * 3 replicas = 3.7 * 3 = 11.1 WRU
        let pre_w = calc.before_kv_request(true, 2048, 3);
        assert!((pre_w.wru - 11.1).abs() < 1e-12);
        assert_eq!(pre_w.kv_write_rpc_count, 1);

        // Extract from Coprocessor response: ScanDetailV2.processed_versions_size overrides data.len(),
        // TimeDetailV2.process_wall_time_ns overrides TimeDetail.process_wall_time_ms.
        let cop_resp = coprocessor::Response {
            data: vec![0u8; 100],
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    processed_versions_size: 4096,
                    ..Default::default()
                }),
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    process_wall_time_ns: 1_500_000,
                    ..Default::default()
                }),
                time_detail: Some(kvrpcpb::TimeDetail {
                    process_wall_time_ms: 99,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(
            extract_response_info(&cop_resp),
            (4096, Duration::from_nanos(1_500_000))
        );

        // Fallback to data.len() + ExecDetails v1 when ExecDetailsV2 is absent.
        let cop_fallback = coprocessor::Response {
            data: vec![0u8; 256],
            exec_details: Some(kvrpcpb::ExecDetails {
                time_detail: Some(kvrpcpb::TimeDetail {
                    process_wall_time_ms: 4,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            extract_response_info(&cop_fallback),
            (256, Duration::from_millis(4))
        );
    }

    /// Requests read the groups and the RU config without a lock while others change them: no
    /// change may be lost, and nobody may see half of one.
    #[tokio::test]
    async fn concurrent_changes_are_neither_lost_nor_seen_in_part() {
        const WRITERS: u32 = 4;
        const CHANGES: u32 = 2_000;
        let provider = Arc::new(FakeProvider::new(None, vec![make_group("rg", 0)]));
        let ctrl = ResourceGroupController::load_with_provider(provider)
            .await
            .unwrap();
        let config = |n: u32| RequestUnitConfig {
            read_base_cost: f64::from(n),
            write_base_cost: f64::from(n),
            ..Default::default()
        };
        ctrl.set_ru_config(config(0));
        let priority = || ctrl.get_resource_group_cached("rg").unwrap().priority;
        let writing = AtomicUsize::new(WRITERS as usize);
        let start = std::sync::Barrier::new(WRITERS as usize + 3);
        std::thread::scope(|scope| {
            for _ in 0..WRITERS {
                scope.spawn(|| {
                    start.wait();
                    for n in 0..CHANGES {
                        ctrl.update_groups(|groups| {
                            let entry = groups.get_mut("rg").unwrap();
                            let mut group = entry.meta.as_ref().clone();
                            group.priority += 1;
                            entry.meta = Arc::new(group);
                        });
                        ctrl.set_ru_config(config(n));
                    }
                    writing.fetch_sub(1, Ordering::SeqCst);
                });
            }
            for _ in 0..3 {
                scope.spawn(|| {
                    start.wait();
                    let mut last = 0;
                    while writing.load(Ordering::SeqCst) > 0 {
                        let now = priority();
                        assert!(now >= last, "{now} after {last}");
                        last = now;
                        let config = ctrl.ru_config();
                        assert_eq!(config.read_base_cost, config.write_base_cost);
                    }
                });
            }
        });
        assert_eq!(priority(), WRITERS * CHANGES);
    }

    #[tokio::test]
    async fn controller_loads_hot_reloads_and_enforces_exact_case_group_lookup() {
        let provider = Arc::new(FakeProvider::new(
            Some(br#"{"request-unit":{"read-base-cost":0.25}}"#.to_vec()),
            vec![make_group("default", 8), make_group("rg1", 16)],
        ));
        let ctrl = ResourceGroupController::load_with_provider_and_retry(
            provider.clone(),
            Duration::from_millis(20),
        )
        .await
        .unwrap();

        assert_eq!(ctrl.ru_config().read_base_cost, 0.25);
        // Disabled by default -> returns Ok(None) even for unknown group.
        assert!(ctrl
            .on_request("nonexistent", "", false, 0, 0)
            .await
            .unwrap()
            .is_none());

        ctrl.set_enabled(true);

        // Known group returns base RU cost + group priority.
        let (cons, pri) = ctrl
            .on_request("rg1", "external_select", false, 0, 0)
            .await
            .unwrap()
            .unwrap();
        assert!((cons.rru - (0.25 + 0.5 * 0.7)).abs() < 1e-12);
        assert_eq!(pri, 16);

        // Case-sensitive mismatch fails with ResourceGroupError (matches Go 8249).
        let err = ctrl
            .on_request("RG1", "external_select", false, 0, 0)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::ResourceGroupError { ref name, .. } if name == "RG1"),
            "unexpected err: {err:?}"
        );

        // internal_others request is bypassed.
        assert!(ctrl
            .on_request("rg1", "internal_others", false, 0, 0)
            .await
            .unwrap()
            .is_none());

        // Start background watch and verify live hot-reload for RU config + group priority + tombstone.
        ctrl.start_watch();
        for _ in 0..50 {
            if provider.cfg_watch_opens.load(Ordering::Relaxed) >= 1
                && provider.meta_watch_opens.load(Ordering::Relaxed) >= 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(provider.cfg_watch_opens.load(Ordering::Relaxed) >= 1);
        assert!(provider.meta_watch_opens.load(Ordering::Relaxed) >= 1);

        // Hot-reload RU config.
        provider.send_cfg_event(br#"{"request-unit":{"read-base-cost":1.0}}"#.to_vec(), 11);
        for _ in 0..50 {
            if (ctrl.ru_config().read_base_cost - 1.0).abs() < 1e-12 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(ctrl.ru_config().read_base_cost, 1.0);

        // Watch reconnects after stream drop and still applies later updates.
        provider.close_cfg_watch();
        for _ in 0..50 {
            if provider.cfg_watch_opens.load(Ordering::Relaxed) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(provider.cfg_watch_opens.load(Ordering::Relaxed) >= 2);
        provider.send_cfg_event(br#"{"request-unit":{"read-base-cost":0.75}}"#.to_vec(), 12);
        for _ in 0..50 {
            if (ctrl.ru_config().read_base_cost - 0.75).abs() < 1e-12 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(ctrl.ru_config().read_base_cost, 0.75);

        // Hot-reload group priority via PUT.
        provider.send_meta_put(&make_group("rg1", 1), 21);
        for _ in 0..50 {
            if ctrl.get_resource_group_cached("rg1").map(|g| g.priority) == Some(1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            ctrl.get_resource_group_cached("rg1").map(|g| g.priority),
            Some(1)
        );

        // Delete event tombstones rg1: GetResourceGroup rejects it, in-flight on_request falls back
        // to default group's priority (8).
        provider.send_meta_delete(&make_group("rg1", 1), 22);
        for _ in 0..50 {
            if ctrl.get_resource_group_cached("rg1").is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(ctrl.get_resource_group("rg1").await.is_err());
        let (_, pri) = ctrl
            .on_request("rg1", "", false, 0, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pri, 8);

        ctrl.stop();
    }

    #[tokio::test]
    async fn ru_details_task_local_scoping_and_background_job_bypass() {
        let mut default_group = make_group("default", 8);
        default_group.background_settings = Some(resource_manager::BackgroundSettings {
            job_types: vec!["br".to_owned(), "lightning".to_owned()],
            utilization_limit: 0,
        });
        let provider = Arc::new(FakeProvider::new(
            None,
            vec![default_group, make_group("rg_no_bg", 16)],
        ));
        let ctrl = ResourceGroupController::load_with_provider(provider)
            .await
            .unwrap();
        ctrl.set_enabled(true);

        // Falls back to default group's background_settings.
        assert!(ctrl
            .on_request("rg_no_bg", "internal_br", false, 0, 0)
            .await
            .unwrap()
            .is_none());
        assert!(ctrl
            .on_request("rg_no_bg", "external_select", false, 0, 0)
            .await
            .unwrap()
            .is_some());

        let ru = Arc::new(RuDetails::new());
        assert!(current_ru_details().is_none());
        with_ru_details(Arc::clone(&ru), async {
            let cur = current_ru_details().unwrap();
            let c1 = ctrl.calculator().before_kv_request(false, 0, 0);
            let c2 = ctrl
                .calculator()
                .after_kv_request(false, 64 * 1024, Duration::from_millis(3));
            cur.update(&c1, Duration::ZERO);
            cur.update(&c2, Duration::ZERO);
        })
        .await;
        assert!(current_ru_details().is_none());
        assert!((ru.rru() - 2.475).abs() < 1e-12);
    }

    #[tokio::test]
    async fn kv_get_and_coprocessor_populate_override_priority_ru_details_and_reject_unknown_group()
    {
        use crate::backoff::Backoff;
        use crate::mock::MockKvClient;
        use crate::mock::MockPdClient;
        use crate::region::RegionVerId;
        use crate::request::Keyspace;
        use crate::timestamp::TimestampExt;
        use crate::transaction::CopSender;
        use crate::transaction::Transaction;
        use crate::transaction::TransactionOptions;
        use crate::Timestamp;

        let provider = Arc::new(FakeProvider::new(
            None,
            vec![make_group("default", 8), make_group("rg_high", 16)],
        ));
        let ctrl = ResourceGroupController::load_with_provider(provider)
            .await
            .unwrap();
        ctrl.set_enabled(true);

        let seen_priorities: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen_priorities);
        let kv_client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                let pri = get
                    .context
                    .as_ref()
                    .and_then(|c| c.resource_control_context.as_ref())
                    .map_or(0, |rc| rc.override_priority);
                seen_clone.lock().unwrap().push(pri);
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"val".to_vec(),
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                            processed_versions_size: 64 * 1024,
                            ..Default::default()
                        }),
                        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                            process_wall_time_ns: 3_000_000,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }));
            }
            if let Some(cop) = req.downcast_ref::<coprocessor::Request>() {
                let pri = cop
                    .context
                    .as_ref()
                    .and_then(|c| c.resource_control_context.as_ref())
                    .map_or(0, |rc| rc.override_priority);
                seen_clone.lock().unwrap().push(pri);
                return Ok(Box::new(coprocessor::Response {
                    data: vec![0u8; 32],
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                            processed_versions_size: 128 * 1024,
                            ..Default::default()
                        }),
                        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                            process_wall_time_ns: 6_000_000,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }));
            }
            panic!("unexpected request type")
        });

        let pd = Arc::new(MockPdClient::new(kv_client).with_resource_control(Arc::clone(&ctrl)));

        // 1. Snapshot Get with unset override_priority -> controller fills group priority (16) and
        // accumulates 0.475 (base) + 1.0 (64 KiB) + 1.0 (3 ms) = 2.475 RRU.
        let ru = Arc::new(RuDetails::new());
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            TransactionOptions::new_optimistic()
                .read_only()
                .resource_group_name("rg_high"),
            Keyspace::Disable,
        );
        let val = with_ru_details(Arc::clone(&ru), txn.get(b"k1".to_vec()))
            .await
            .unwrap();
        assert_eq!(val, Some(b"val".to_vec()));
        assert!((ru.rru() - 2.475).abs() < 1e-12);

        // 2. Snapshot Get with explicit COOLDOWN override_priority = 1 -> preserved (NOT overwritten
        // with group priority 16).
        let mut txn_cd = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            TransactionOptions::new_optimistic()
                .read_only()
                .resource_group_name("rg_high")
                .override_priority(1),
            Keyspace::Disable,
        );
        txn_cd.get(b"k1".to_vec()).await.unwrap();

        // 3. Coprocessor RPC with unset override_priority -> fills group priority (16) and
        // accumulates 0.475 + 2.0 (128 KiB) + 2.0 (6 ms) = 4.475 RRU.
        let sender = CopSender::new(
            Arc::clone(&pd),
            Keyspace::Disable,
            Timestamp::from_version(10),
        )
        .unwrap();
        let cop_req = coprocessor::Request {
            context: Some(kvrpcpb::Context {
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "rg_high".to_owned(),
                    override_priority: 0,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let ru_cop = Arc::new(RuDetails::new());
        let mut bo = Backoff::no_backoff();
        with_ru_details(
            Arc::clone(&ru_cop),
            sender.send(
                &mut bo,
                &RegionVerId {
                    id: 1,
                    conf_ver: 0,
                    ver: 0,
                },
                cop_req,
                Duration::from_secs(5),
            ),
        )
        .await
        .unwrap();
        assert!((ru_cop.rru() - 4.475).abs() < 1e-12);

        // 3b. Coprocessor RPC with explicit COOLDOWN override_priority = 1 -> preserved.
        let cop_cd_req = coprocessor::Request {
            context: Some(kvrpcpb::Context {
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "rg_high".to_owned(),
                    override_priority: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut bo = Backoff::no_backoff();
        sender
            .send(
                &mut bo,
                &RegionVerId {
                    id: 1,
                    conf_ver: 0,
                    ver: 0,
                },
                cop_cd_req,
                Duration::from_secs(5),
            )
            .await
            .unwrap();

        // 4. Case-mismatched resource group ("RG_HIGH") returns Error::ResourceGroupError without
        // dispatching to TiKV.
        let mut txn_bad = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            TransactionOptions::new_optimistic()
                .read_only()
                .resource_group_name("RG_HIGH"),
            Keyspace::Disable,
        );
        let err = txn_bad.get(b"k1".to_vec()).await.unwrap_err();
        assert!(
            matches!(err, Error::ResourceGroupError { ref name, .. } if name == "RG_HIGH"),
            "unexpected err: {err:?}"
        );

        assert_eq!(*seen_priorities.lock().unwrap(), vec![16, 1, 16, 1]);
    }

    #[test]
    fn meta_storage_prefix_end_matches_go_get_prefix() {
        use crate::pd::meta_storage_prefix_end;

        assert_eq!(
            meta_storage_prefix_end(b"resource_group/controller"),
            b"resource_group/controlles"
        );
        assert_eq!(
            meta_storage_prefix_end(b"resource_group/settings"),
            b"resource_group/settingt"
        );
        assert_eq!(meta_storage_prefix_end(&[0x61, 0xff]), vec![0x62]);
        assert_eq!(meta_storage_prefix_end(&[0xff, 0xff]), vec![0]);
        assert_eq!(meta_storage_prefix_end(&[]), vec![0]);
    }

    #[test]
    fn request_write_info_matches_go_is_txn_or_raw_write_request() {
        struct LabelReq(&'static str);
        #[async_trait]
        impl crate::store::Request for LabelReq {
            async fn dispatch(
                &self,
                _client: &crate::proto::tikvpb::tikv_client::TikvClient<tonic::transport::Channel>,
                _timeout: Duration,
            ) -> Result<Box<dyn Any>> {
                unreachable!()
            }
            fn label(&self) -> &'static str {
                self.0
            }
            fn as_any(&self) -> &dyn Any {
                self
            }
            fn set_leader(&mut self, _leader: &crate::region::RegionWithLeader) -> Result<()> {
                Ok(())
            }
            fn set_target(
                &mut self,
                _region: &crate::region::RegionWithLeader,
                _peer: &crate::proto::metapb::Peer,
                _replica_read: bool,
            ) {
            }
            fn set_api_version(&mut self, _api_version: kvrpcpb::ApiVersion) {}
            fn set_is_retry_request(&mut self, _is_retry: bool) {}
        }

        // Exact Go `tikvrpc.Request.IsTxnWriteRequest() || IsRawWriteRequest()` table.
        let cases: &[(&str, bool)] = &[
            // Txn writes (13)
            ("kv_pessimistic_lock", true),
            ("kv_prewrite", true),
            ("kv_commit", true),
            ("kv_batch_rollback", true),
            ("kv_pessimistic_rollback", true),
            ("kv_check_txn_status", true),
            ("kv_check_secondary_locks_request", true),
            ("kv_cleanup", true),
            ("kv_txn_heart_beat", true),
            ("kv_resolve_lock", true),
            ("kv_flashback_to_version", true),
            ("kv_prepare_flashback_to_version", true),
            ("kv_flush", true),
            // Raw writes (3)
            ("raw_put", true),
            ("raw_batch_put", true),
            ("raw_delete", true),
            // Reads / non-writes in Go
            ("kv_get", false),
            ("kv_batch_get", false),
            ("kv_scan", false),
            ("kv_scan_lock", false),
            ("kv_delete_range", false),
            ("kv_gc", false),
            ("coprocessor", false),
            ("raw_get", false),
            ("raw_batch_get", false),
            ("raw_batch_delete", false),
            ("raw_delete_range", false),
            ("raw_compare_and_swap", false),
            ("raw_scan", false),
        ];

        for &(label, expected_is_write) in cases {
            let req = LabelReq(label);
            let (is_write, bytes) = request_write_info(&req);
            assert_eq!(
                is_write, expected_is_write,
                "label {label}: expected is_write={expected_is_write}, got {is_write}"
            );
            assert_eq!(bytes, 0);
        }

        // Typed Prewrite / Commit also compute write_bytes.
        let prewrite = kvrpcpb::PrewriteRequest {
            mutations: vec![kvrpcpb::Mutation {
                key: b"k1".to_vec(),
                value: b"v123".to_vec(),
                ..Default::default()
            }],
            primary_lock: b"pk".to_vec(),
            secondaries: vec![b"s1".to_vec()],
            ..Default::default()
        };
        assert_eq!(request_write_info(&prewrite), (true, 2 + 4 + 2 + 2));

        let commit = kvrpcpb::CommitRequest {
            keys: vec![b"k1".to_vec(), b"k23".to_vec()],
            ..Default::default()
        };
        assert_eq!(request_write_info(&commit), (true, 5));

        // Concrete proto requests for CheckTxnStatus / CheckSecondaryLocks / DeleteRange / RawBatchDelete.
        assert_eq!(
            request_write_info(&kvrpcpb::CheckTxnStatusRequest::default()),
            (true, 0)
        );
        assert_eq!(
            request_write_info(&kvrpcpb::CheckSecondaryLocksRequest::default()),
            (true, 0)
        );
        assert_eq!(
            request_write_info(&kvrpcpb::DeleteRangeRequest::default()),
            (false, 0)
        );
        assert_eq!(
            request_write_info(&kvrpcpb::RawBatchDeleteRequest::default()),
            (false, 0)
        );
    }

    #[tokio::test]
    async fn pd_grpc_resource_group_not_found_returns_typed_error_with_go_text() {
        use std::convert::Infallible;
        use std::task::{Context, Poll};
        use tonic::body::BoxBody;
        use tonic::codegen::http;
        use tonic::codegen::{Body, BoxFuture, Service, StdError};
        use tonic::server::{NamedService, UnaryService};
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct MockPdSvc(String);
        impl NamedService for MockPdSvc {
            const NAME: &'static str = "pdpb.PD";
        }
        struct GetMembersSvc(String);
        impl UnaryService<crate::proto::pdpb::GetMembersRequest> for GetMembersSvc {
            type Response = crate::proto::pdpb::GetMembersResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;
            fn call(
                &mut self,
                _req: tonic::Request<crate::proto::pdpb::GetMembersRequest>,
            ) -> Self::Future {
                let member = crate::proto::pdpb::Member {
                    member_id: 1,
                    client_urls: vec![self.0.clone()],
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(
                    crate::proto::pdpb::GetMembersResponse {
                        header: Some(crate::proto::pdpb::ResponseHeader {
                            cluster_id: 1,
                            ..Default::default()
                        }),
                        members: vec![member.clone()],
                        leader: Some(member),
                        ..Default::default()
                    },
                )))
            }
        }
        impl<B> Service<http::Request<B>> for MockPdSvc
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;
            fn poll_ready(
                &mut self,
                _: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }
            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                let addr = self.0.clone();
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                    Ok(grpc.unary(GetMembersSvc(addr), req).await)
                })
            }
        }

        #[derive(Clone)]
        struct MockRmSvc;
        impl NamedService for MockRmSvc {
            const NAME: &'static str = "resource_manager.ResourceManager";
        }
        struct GetRgSvc;
        impl UnaryService<resource_manager::GetResourceGroupRequest> for GetRgSvc {
            type Response = resource_manager::GetResourceGroupResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;
            fn call(
                &mut self,
                req: tonic::Request<resource_manager::GetResourceGroupRequest>,
            ) -> Self::Future {
                if req.into_inner().resource_group_name == "existing_rg" {
                    futures::future::ready(Ok(tonic::Response::new(
                        resource_manager::GetResourceGroupResponse {
                            error: None,
                            group: Some(resource_manager::ResourceGroup {
                                name: "existing_rg".to_owned(),
                                priority: 12,
                                ..Default::default()
                            }),
                        },
                    )))
                } else {
                    futures::future::ready(Err(tonic::Status::unknown("resource group not found")))
                }
            }
        }
        impl<B> Service<http::Request<B>> for MockRmSvc
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;
            fn poll_ready(
                &mut self,
                _: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }
            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                    Ok(grpc.unary(GetRgSvc, req).await)
                })
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}");
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(MockPdSvc(endpoint))
                .add_service(MockRmSvc)
                .serve_with_incoming(incoming)
                .await;
        });

        let conn = crate::pd::Connection::new(Arc::new(crate::SecurityManager::default()));
        let cluster = conn
            .connect_cluster_with_retry(
                &[addr.to_string()],
                Duration::from_secs(5),
                1,
                Duration::from_millis(10),
            )
            .await
            .unwrap();

        // 1. Existing group succeeds.
        let found = cluster
            .get_resource_group("existing_rg", Duration::from_secs(5))
            .await
            .unwrap()
            .expect("existing_rg must exist");
        assert_eq!(found.priority, 12);

        // 2. Real PD v8.5.8 returns gRPC Status::unknown("resource group not found"):
        // must map to Error::ResourceGroupError with Go's exact comma-separated error text.
        let err = cluster
            .get_resource_group("MISSING_RG", Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::ResourceGroupError { ref name, .. } if name == "MISSING_RG"),
            "expected ResourceGroupError, got {err:?}"
        );
        assert_eq!(
            err.to_string(),
            "get resource group MISSING_RG failed, rpc error: code = Unknown desc = resource group not found"
        );

        // 3. Bare `Ok(None)` from provider yields Go `NewResourceGroupNotExistErr` bare text.
        let provider = Arc::new(FakeProvider::new(None, vec![]));
        let ctl = ResourceGroupController::load_with_provider(provider)
            .await
            .unwrap();
        let err_none = ctl.get_resource_group("bare_missing").await.unwrap_err();
        assert!(
            matches!(err_none, Error::ResourceGroupError { ref name, .. } if name == "bare_missing")
        );
        assert_eq!(err_none.to_string(), "bare_missing does not exist");

        server.abort();
    }

    #[tokio::test]
    async fn watch_task_exits_and_drop_runs_without_explicit_stop() {
        let provider = Arc::new(FakeProvider::new(None, vec![]));
        let ctl = ResourceGroupController::load_with_provider_and_retry(
            provider.clone(),
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        ctl.start_watch();

        // Wait for the watch task to open both streams.
        for _ in 0..50 {
            if provider.cfg_watch_opens.load(Ordering::Relaxed) >= 1
                && provider.meta_watch_opens.load(Ordering::Relaxed) >= 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(provider.cfg_watch_opens.load(Ordering::Relaxed) >= 1);
        assert!(provider.meta_watch_opens.load(Ordering::Relaxed) >= 1);

        let weak = Arc::downgrade(&ctl);
        // Drop the last external Arc WITHOUT calling stop().
        drop(ctl);
        assert_eq!(
            weak.strong_count(),
            0,
            "watch task must not hold a strong Arc<Self>"
        );

        // Drop -> stop() aborts the watch task and drops both stream receivers.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let cfg_closed = provider
                .cfg_watch_tx
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|tx| tx.is_closed());
            let meta_closed = provider
                .meta_watch_tx
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|tx| tx.is_closed());
            if cfg_closed && meta_closed {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "watch streams were not dropped after dropping controller"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn weak_pd_provider_breaks_controller_cycle_and_returns_closed_err() {
        let dead: Weak<PdRpcClient> = Weak::new();
        let provider = WeakPdProvider(dead);

        let err1 = provider.get_resource_group("default").await.unwrap_err();
        assert!(matches!(err1, Error::PdClientError(ref m) if m.contains("closed")));

        let err2 = provider
            .meta_storage_get(CONTROLLER_CONFIG_PATH.as_bytes().to_vec(), false)
            .await
            .unwrap_err();
        assert!(matches!(err2, Error::PdClientError(ref m) if m.contains("closed")));

        let err3 = provider
            .meta_storage_watch(CONTROLLER_CONFIG_PATH.as_bytes().to_vec(), true, 0, false)
            .await
            .err()
            .expect("watch must fail when pd client is closed");
        assert!(matches!(err3, Error::PdClientError(ref m) if m.contains("closed")));

        // Verify an owning PD wrapper holding `resource_control: Arc<ResourceGroupController>`
        // drops cleanly (strong count -> 0 for both owner and controller) when the controller
        // holds only a `Weak` back-reference to the owner.
        struct FakePdOwner {
            inner: FakeProvider,
            rc: Mutex<Option<Arc<ResourceGroupController>>>,
        }
        struct WeakFakePd(Weak<FakePdOwner>);
        #[async_trait]
        impl ResourceGroupProvider for WeakFakePd {
            async fn get_resource_group(
                &self,
                name: &str,
            ) -> Result<Option<resource_manager::ResourceGroup>> {
                let Some(owner) = self.0.upgrade() else {
                    return Err(Error::PdClientError("pd client closed".to_owned()));
                };
                owner.inner.get_resource_group(name).await
            }
            async fn meta_storage_get(
                &self,
                key: Vec<u8>,
                prefix: bool,
            ) -> Result<meta_storagepb::GetResponse> {
                let Some(owner) = self.0.upgrade() else {
                    return Err(Error::PdClientError("pd client closed".to_owned()));
                };
                owner.inner.meta_storage_get(key, prefix).await
            }
            async fn meta_storage_watch(
                &self,
                key: Vec<u8>,
                prefix: bool,
                start_revision: i64,
                prev_kv: bool,
            ) -> Result<MetaStorageWatchStream> {
                let Some(owner) = self.0.upgrade() else {
                    return Err(Error::PdClientError("pd client closed".to_owned()));
                };
                owner
                    .inner
                    .meta_storage_watch(key, prefix, start_revision, prev_kv)
                    .await
            }
        }

        let owner = Arc::new(FakePdOwner {
            inner: FakeProvider::new(None, vec![]),
            rc: Mutex::new(None),
        });
        let ctl = ResourceGroupController::load_with_provider_and_retry(
            Arc::new(WeakFakePd(Arc::downgrade(&owner))),
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        ctl.start_watch();
        *owner.rc.lock().unwrap() = Some(Arc::clone(&ctl));

        let owner_weak = Arc::downgrade(&owner);
        let ctl_weak = Arc::downgrade(&ctl);
        drop(ctl);
        drop(owner);
        assert_eq!(owner_weak.strong_count(), 0, "pd owner must not leak");
        assert_eq!(ctl_weak.strong_count(), 0, "controller must not leak");
    }
}
