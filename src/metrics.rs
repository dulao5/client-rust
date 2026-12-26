// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Metrics under client-go's and PD client's names (feature `client-go-metrics`).
//!
//! TiDB's Grafana dashboard reads the client side of TiKV and PD from the series Go TiDB's
//! client-go (`tidb_tikvclient_*`, namespace `tidb`, subsystem `tikvclient`) and PD client
//! (`pd_client_*`) export. With the feature enabled this crate records the same families, with
//! the same label names, label values and buckets, at the equivalent points, into the default
//! `prometheus` registry. Without it every function here returns at once and nothing is
//! registered (the crate's own `stats` metrics are unaffected either way).
//!
//! Sources: client-go `v2.0.8-0.20261020042752-6ea7c1662c95` (`metrics/metrics.go`,
//! `metrics/shortcuts.go`, `internal/client/client.go`, `internal/locate/region_request.go`,
//! `config/retry/config.go`, `txnkv/txnlock/lock_resolver.go`) and pd/client
//! `v0.0.0-20260804033407-85a975a5ca78` (`metrics/metrics.go`, `clients/tso/request.go`,
//! `clients/tso/stream.go`), the versions TiDB v8.5.8 pins.
//!
//! Recording on the request path touches only pre-resolved children (no label hashing or
//! locks): per store a fixed table of per-command histograms, created on first use.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::time::Duration;

use prometheus::core::Collector;
use prometheus::core::Desc;
use prometheus::exponential_buckets;
use prometheus::Gauge;
use prometheus::GaugeVec;
use prometheus::Histogram;
use prometheus::HistogramOpts;
use prometheus::HistogramVec;
use prometheus::IntCounter;
use prometheus::IntCounterVec;
use prometheus::Opts;

use crate::proto::errorpb;
use crate::proto::kvrpcpb;

pub(crate) const ENABLED: bool = cfg!(feature = "client-go-metrics");

fn histogram_vec(
    ns: &str,
    sub: &str,
    name: &str,
    help: &str,
    buckets: (f64, f64, usize),
    labels: &[&str],
) -> HistogramVec {
    let h = HistogramVec::new(
        HistogramOpts::new(name, help)
            .namespace(ns)
            .subsystem(sub)
            .buckets(exponential_buckets(buckets.0, buckets.1, buckets.2).expect("buckets")),
        labels,
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(h.clone()));
    h
}

fn counter_vec(ns: &str, sub: &str, name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    let c = IntCounterVec::new(Opts::new(name, help).namespace(ns).subsystem(sub), labels)
        .expect("valid metric");
    let _ = prometheus::register(Box::new(c.clone()));
    c
}

// ---------------------------------------------------------------------------------------------
// TiKV RPCs.

// go: client-go tikvrpc.CmdType.String L2
/// client-go `tikvrpc.CmdType`, as named in the `type` label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
#[non_exhaustive]
pub enum CmdType {
    Get,
    Scan,
    Prewrite,
    PessimisticLock,
    PessimisticRollback,
    Commit,
    Cleanup,
    BatchGet,
    BatchRollback,
    ScanLock,
    ResolveLock,
    Gc,
    DeleteRange,
    RawGet,
    RawBatchGet,
    RawPut,
    RawBatchPut,
    RawDelete,
    RawBatchDelete,
    RawDeleteRange,
    RawScan,
    RawBatchScan,
    RawGetKeyTtl,
    RawCompareAndSwap,
    RawCoprocessor,
    UnsafeDestroyRange,
    Cop,
    CheckTxnStatus,
    CheckSecondaryLocks,
    TxnHeartBeat,
    MvccGetByKey,
    MvccGetByStartTs,
    StoreSafeTs,
}

const CMD_COUNT: usize = CmdType::StoreSafeTs as usize + 1;

impl CmdType {
    /// The label value (client-go `CmdType.String`; `RawBatchScan` and `RawCoprocessor` have
    /// no client-go counterpart and are named after the request).
    pub fn as_str(self) -> &'static str {
        match self {
            CmdType::Get => "Get",
            CmdType::Scan => "Scan",
            CmdType::Prewrite => "Prewrite",
            CmdType::PessimisticLock => "PessimisticLock",
            CmdType::PessimisticRollback => "PessimisticRollback",
            CmdType::Commit => "Commit",
            CmdType::Cleanup => "Cleanup",
            CmdType::BatchGet => "BatchGet",
            CmdType::BatchRollback => "BatchRollback",
            CmdType::ScanLock => "ScanLock",
            CmdType::ResolveLock => "ResolveLock",
            CmdType::Gc => "GC",
            CmdType::DeleteRange => "DeleteRange",
            CmdType::RawGet => "RawGet",
            CmdType::RawBatchGet => "RawBatchGet",
            CmdType::RawPut => "RawPut",
            CmdType::RawBatchPut => "RawBatchPut",
            CmdType::RawDelete => "RawDelete",
            CmdType::RawBatchDelete => "RawBatchDelete",
            CmdType::RawDeleteRange => "RawDeleteRange",
            CmdType::RawScan => "RawScan",
            CmdType::RawBatchScan => "RawBatchScan",
            CmdType::RawGetKeyTtl => "RawGetKeyTTL",
            CmdType::RawCompareAndSwap => "RawCompareAndSwap",
            CmdType::RawCoprocessor => "RawCoprocessor",
            CmdType::UnsafeDestroyRange => "UnsafeDestroyRange",
            CmdType::Cop => "Cop",
            CmdType::CheckTxnStatus => "CheckTxnStatus",
            CmdType::CheckSecondaryLocks => "CheckSecondaryLocks",
            CmdType::TxnHeartBeat => "TxnHeartBeat",
            CmdType::MvccGetByKey => "MvccGetByKey",
            CmdType::MvccGetByStartTs => "MvccGetByStartTs",
            CmdType::StoreSafeTs => "StoreSafeTS",
        }
    }
}

// go: client-go metrics.initMetrics L3
static REQUEST_SECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "tidb",
        "tikvclient",
        "request_seconds",
        "Bucketed histogram of sending request duration.",
        (0.0005, 2.0, 24),
        &["type", "store", "stale_read", "scope"],
    )
});

static RPC_NET_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "tidb",
        "tikvclient",
        "rpc_net_latency_seconds",
        "Bucketed histogram of time difference between TiDB and TiKV.",
        (0.0001, 2.0, 20),
        &["store", "scope"],
    )
});

// go: client-go metrics.initMetrics L3
/// client-go `TiKVSendReqBySourceSummary` (`tidb_tikvclient_source_request_seconds`): a summary
/// vector without objectives, so a scrape shows only `_sum` and `_count` per child. The
/// `prometheus` crate has no summary type, so [`SourceSummary`] keeps the children and reports
/// them as a summary family.
static SOURCE_REQUEST_SECONDS: LazyLock<SourceSummary> = LazyLock::new(|| {
    let s = SourceSummary::new();
    let _ = prometheus::register(Box::new(s.clone()));
    s
});

/// Children of `tidb_tikvclient_source_request_seconds` for one store and one request source,
/// indexed by [`SourceSummary::slot`] (command, stale read, internal).
type SourceChildren = [OnceLock<SummaryChild>; CMD_COUNT * 4];

/// store id -> request source -> children (client-go `storeMetrics.rpcSrcLatSum`).
type SourceTable = HashMap<u64, HashMap<String, Arc<SourceChildren>>>;

/// `_count` and `_sum` of one summary child.
struct SummaryChild {
    cmd: CmdType,
    stale: bool,
    internal: bool,
    count: AtomicU64,
    sum_bits: AtomicU64,
}

impl SummaryChild {
    fn new(cmd: CmdType, stale: bool, internal: bool) -> SummaryChild {
        SummaryChild {
            cmd,
            stale,
            internal,
            count: AtomicU64::new(0),
            sum_bits: AtomicU64::new(0f64.to_bits()),
        }
    }

    fn observe(&self, v: f64) {
        let mut cur = self.sum_bits.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(cur) + v).to_bits();
            match self.sum_bits.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct SourceSummary {
    desc: Arc<Desc>,
    children: Arc<RwLock<SourceTable>>,
}

impl SourceSummary {
    const NAME: &'static str = "tidb_tikvclient_source_request_seconds";
    const HELP: &'static str = "Summary of sending request with multi dimensions.";

    fn new() -> SourceSummary {
        let labels = ["type", "store", "stale_read", "scope", "source"];
        SourceSummary {
            desc: Arc::new(
                Desc::new(
                    Self::NAME.to_owned(),
                    Self::HELP.to_owned(),
                    labels.iter().map(|l| (*l).to_owned()).collect(),
                    HashMap::new(),
                )
                .expect("valid metric"),
            ),
            children: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    // go: client-go client.deriveRPCMetrics L2
    /// The children of a new (store, source): client-go creates `Get`, `Cop` and `BatchGet`
    /// (not stale, not internal) at once, so they show up at 0 beside the first request.
    fn new_source_children() -> Arc<SourceChildren> {
        let children: Arc<SourceChildren> = Arc::new([const { OnceLock::new() }; CMD_COUNT * 4]);
        for cmd in [CmdType::Get, CmdType::Cop, CmdType::BatchGet] {
            children[Self::slot(cmd, false, false)]
                .get_or_init(|| SummaryChild::new(cmd, false, false));
        }
        children
    }

    fn slot(cmd: CmdType, stale: bool, internal: bool) -> usize {
        cmd as usize * 4 + usize::from(stale) * 2 + usize::from(internal)
    }

    // go: client-go client.storeMetrics.updateRPCMetrics L3
    fn observe(&self, store_id: u64, source: &str, cmd: CmdType, stale: bool, seconds: f64) {
        let internal = is_internal_request(source);
        let observe = |children: &SourceChildren| {
            children[Self::slot(cmd, stale, internal)]
                .get_or_init(|| SummaryChild::new(cmd, stale, internal))
                .observe(seconds);
        };
        {
            let children = self.children.read().unwrap_or_else(|e| e.into_inner());
            if let Some(children) = children.get(&store_id).and_then(|by| by.get(source)) {
                return observe(children);
            }
        }
        let mut children = self.children.write().unwrap_or_else(|e| e.into_inner());
        observe(
            children
                .entry(store_id)
                .or_default()
                .entry(source.to_owned())
                .or_insert_with(Self::new_source_children),
        );
    }
}

impl Collector for SourceSummary {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        use prometheus::proto;
        fn pair(name: &str, value: &str) -> proto::LabelPair {
            let mut p = proto::LabelPair::default();
            p.set_name(name.to_owned());
            p.set_value(value.to_owned());
            p
        }
        let mut mf = proto::MetricFamily::default();
        mf.set_name(Self::NAME.to_owned());
        mf.set_help(Self::HELP.to_owned());
        mf.set_field_type(proto::MetricType::SUMMARY);
        let children = self.children.read().unwrap_or_else(|e| e.into_inner());
        for (store_id, by_source) in children.iter() {
            let store = store_id.to_string();
            for (source, slots) in by_source.iter() {
                for child in slots.iter().filter_map(OnceLock::get) {
                    let mut summary = proto::Summary::default();
                    summary.set_sample_count(child.count.load(Ordering::Relaxed));
                    summary.set_sample_sum(f64::from_bits(child.sum_bits.load(Ordering::Relaxed)));
                    let mut m = proto::Metric::default();
                    // Label pairs sorted by name, as `prometheus` vectors emit them.
                    let labels = vec![
                        pair("scope", bool_label(child.internal)),
                        pair("source", source),
                        pair("stale_read", bool_label(child.stale)),
                        pair("store", &store),
                        pair("type", child.cmd.as_str()),
                    ];
                    // `prometheus` builds `Metric.label` as a `Vec` without its `protobuf` feature
                    // and as a `RepeatedField` with it (the default `push` feature enables it).
                    #[allow(clippy::useless_conversion)]
                    m.set_label(labels.into());
                    m.set_summary(summary);
                    mf.mut_metric().push(m);
                }
            }
        }
        vec![mf]
    }
}

/// A boolean as client-go writes it in a label (`strconv.FormatBool`).
fn bool_label(b: bool) -> &'static str {
    if b {
        "true"
    } else {
        "false"
    }
}

// go: client-go util.IsInternalRequest L2
/// A request is internal when its source starts with `internal` (client-go
/// `util.InternalRequestPrefix`).
fn is_internal_request(source: &str) -> bool {
    source.starts_with("internal")
}

/// client-go `storeMetrics`: the children of one store, per command, stale read and scope
/// (indexed like [`SourceSummary::slot`]).
struct StoreMetrics {
    store: String,
    by_cmd: [OnceLock<Histogram>; CMD_COUNT * 4],
    net_latency: Histogram,
    net_latency_internal: Histogram,
}

impl StoreMetrics {
    // go: client-go client.deriveRPCMetrics L2
    // go: client-go client.newStoreMetrics L3
    fn new(store_id: u64) -> StoreMetrics {
        let store = store_id.to_string();
        let m = StoreMetrics {
            net_latency: RPC_NET_LATENCY.with_label_values(&[&store, "false"]),
            net_latency_internal: RPC_NET_LATENCY.with_label_values(&[&store, "true"]),
            by_cmd: [const { OnceLock::new() }; CMD_COUNT * 4],
            store,
        };
        // client-go creates these three at once (`deriveRPCMetrics`), and both net-latency
        // children.
        for cmd in [CmdType::Get, CmdType::Cop, CmdType::BatchGet] {
            m.request(cmd, false, false);
        }
        m
    }

    // go: client-go client.rpcMetrics.get L3
    fn request(&self, cmd: CmdType, stale: bool, internal: bool) -> &Histogram {
        self.by_cmd[SourceSummary::slot(cmd, stale, internal)].get_or_init(|| {
            REQUEST_SECONDS.with_label_values(&[
                cmd.as_str(),
                &self.store,
                bool_label(stale),
                bool_label(internal),
            ])
        })
    }
}

/// Stores with small ids (every id in a normal cluster) are cached here; larger ids take the
/// labelled lookup.
const CACHED_STORES: usize = 1024;
static STORES: [OnceLock<StoreMetrics>; CACHED_STORES] = [const { OnceLock::new() }; CACHED_STORES];

// go: client-go client.connArray.updateRPCMetrics L3
// go: client-go client.storeMetrics.updateRPCMetrics L3
/// One TiKV RPC finished after `elapsed` (client-go `RPCClient.sendRequest` →
/// `storeMetrics.updateRPCMetrics`): `request_seconds`, and `rpc_net_latency_seconds` =
/// `elapsed` minus TiKV's `total_rpc_wall_time_ns` when the response reports it.
///
/// `stale_read` comes from the request's `Context.stale_read` and `scope` from its
/// `Context.request_source` (`"true"` for an `internal` source), for these families and for
/// `source_request_seconds`, as client-go derives them from the same request.
pub(crate) fn rpc(
    cmd: CmdType,
    ctx: Option<&kvrpcpb::Context>,
    store_id: u64,
    elapsed: Duration,
    tikv_wall_ns: u64,
) {
    if !ENABLED {
        return;
    }
    let source = ctx.map_or("", |c| c.request_source.as_str());
    let stale = ctx.is_some_and(|c| c.stale_read);
    let internal = is_internal_request(source);
    SOURCE_REQUEST_SECONDS.observe(store_id, source, cmd, stale, elapsed.as_secs_f64());
    let net =
        (tikv_wall_ns > 0).then(|| elapsed.saturating_sub(Duration::from_nanos(tikv_wall_ns)));
    match STORES.get(store_id as usize) {
        Some(slot) => {
            let m = slot.get_or_init(|| StoreMetrics::new(store_id));
            m.request(cmd, stale, internal)
                .observe(elapsed.as_secs_f64());
            if let Some(net) = net {
                let h = if internal {
                    &m.net_latency_internal
                } else {
                    &m.net_latency
                };
                h.observe(net.as_secs_f64());
            }
        }
        None => {
            let store = store_id.to_string();
            REQUEST_SECONDS
                .with_label_values(&[
                    cmd.as_str(),
                    &store,
                    bool_label(stale),
                    bool_label(internal),
                ])
                .observe(elapsed.as_secs_f64());
            if let Some(net) = net {
                RPC_NET_LATENCY
                    .with_label_values(&[&store, bool_label(internal)])
                    .observe(net.as_secs_f64());
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The batch client (client-go metrics/metrics.go `TiKVBatch*`).

static BATCH_PENDING_REQUESTS: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "tidb",
        "tikvclient",
        "batch_pending_requests",
        "number of requests pending in the batch channel",
        (1.0, 2.0, 11),
        &["store"],
    )
});

static BATCH_REQUESTS: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "tidb",
        "tikvclient",
        "batch_requests",
        "number of requests in one batch",
        (1.0, 2.0, 11),
        &["store"],
    )
});

static BATCH_WAIT_OVERLOAD: LazyLock<IntCounter> = LazyLock::new(|| {
    let c = IntCounter::with_opts(
        Opts::new(
            "batch_wait_overload",
            "event of tikv transport layer overload",
        )
        .namespace("tidb")
        .subsystem("tikvclient"),
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(c.clone()));
    c
});

static BATCH_NO_AVAILABLE_CONNECTION: LazyLock<IntCounter> = LazyLock::new(|| {
    let c = IntCounter::with_opts(
        Opts::new(
            "batch_client_no_available_connection_total",
            "Counter of no available batch client.",
        )
        .namespace("tidb")
        .subsystem("tikvclient"),
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(c.clone()));
    c
});

static BATCH_CLIENT_UNAVAILABLE: LazyLock<Histogram> = LazyLock::new(|| {
    let h = Histogram::with_opts(
        HistogramOpts::new(
            "batch_client_unavailable_seconds",
            "batch client unavailable",
        )
        .namespace("tidb")
        .subsystem("tikvclient")
        .buckets(exponential_buckets(0.001, 2.0, 28).expect("buckets")),
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(h.clone()));
    h
});

/// The batch metrics of one store address (client-go `batchConnMetrics`, labelled with the
/// target address).
pub(crate) struct BatchMetrics {
    pending_requests: Option<Histogram>,
    batch_size: Option<Histogram>,
}

impl BatchMetrics {
    // go: client-go client.batchConn.initMetrics L3
    pub(crate) fn new(target: &str) -> BatchMetrics {
        if !ENABLED {
            return BatchMetrics {
                pending_requests: None,
                batch_size: None,
            };
        }
        BatchMetrics {
            pending_requests: Some(BATCH_PENDING_REQUESTS.with_label_values(&[target])),
            batch_size: Some(BATCH_REQUESTS.with_label_values(&[target])),
        }
    }

    /// Requests queued plus collected when a batch is sent (`batch_pending_requests`).
    pub(crate) fn pending(&self, n: usize) {
        if let Some(h) = &self.pending_requests {
            h.observe(n as f64);
        }
    }

    /// Requests in one sent batch (`batch_requests`).
    pub(crate) fn batch_size(&self, n: usize) {
        if let Some(h) = &self.batch_size {
            h.observe(n as f64);
        }
    }

    /// The send loop waited because TiKV reported overload (`batch_wait_overload`).
    pub(crate) fn wait_overload(&self) {
        if ENABLED {
            BATCH_WAIT_OVERLOAD.inc();
        }
    }
}

/// No connection of a store could take a batch (`batch_client_no_available_connection_total`).
pub(crate) fn batch_no_available_connection() {
    if ENABLED {
        BATCH_NO_AVAILABLE_CONNECTION.inc();
    }
}

/// A connection's stream was unusable for `d` before being recreated
/// (`batch_client_unavailable_seconds`).
pub(crate) fn batch_client_unavailable(d: Duration) {
    if ENABLED {
        BATCH_CLIENT_UNAVAILABLE.observe(d.as_secs_f64());
    }
}

// ---------------------------------------------------------------------------------------------
// Region errors.

static REGION_ERR: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "region_err_total",
        "Counter of region errors.",
        &["type", "store"],
    )
});

// go: client-go locate.regionErrorToLabel L1
/// client-go `regionErrorToLabel`.
pub(crate) fn region_error_label(e: &errorpb::Error) -> &'static str {
    if e.not_leader.is_some() {
        "not_leader"
    } else if e.region_not_found.is_some() {
        "region_not_found"
    } else if e.key_not_in_region.is_some() {
        "key_not_in_region"
    } else if e.epoch_not_match.is_some() {
        "epoch_not_match"
    } else if let Some(busy) = &e.server_is_busy {
        if busy.reason.contains("deadline is exceeded") {
            "deadline_exceeded"
        } else {
            "server_is_busy"
        }
    } else if e.stale_command.is_some() {
        "stale_command"
    } else if e.store_not_match.is_some() {
        "store_not_match"
    } else if e.raft_entry_too_large.is_some() {
        "raft_entry_too_large"
    } else if e.max_timestamp_not_synced.is_some() {
        "max_timestamp_not_synced"
    } else if e.read_index_not_ready.is_some() {
        "read_index_not_ready"
    } else if e.proposal_in_merging_mode.is_some() {
        "proposal_in_merging_mode"
    } else if e.data_is_not_ready.is_some() {
        "data_is_not_ready"
    } else if e.region_not_initialized.is_some() {
        "region_not_initialized"
    } else if e.disk_full.is_some() {
        "disk_full"
    } else if e.recovery_in_progress.is_some() {
        "recovery_in_progress"
    } else if e.flashback_in_progress.is_some() {
        "flashback_in_progress"
    } else if e.flashback_not_prepared.is_some() {
        "flashback_not_prepared"
    } else if e.is_witness.is_some() {
        "peer_is_witness"
    // go: client-go locate.isDeadlineExceeded L2
    } else if e.message.contains("Deadline is exceeded") {
        "deadline_exceeded"
    } else if e.mismatch_peer_id.is_some() {
        "mismatch_peer_id"
    } else if e.bucket_version_not_match.is_some() {
        "bucket_version_not_match"
    } else {
        "unknown"
    }
}

/// A region error came back from `store_id` (client-go `RegionRequestSender.onRegionError`).
pub(crate) fn region_error(e: &errorpb::Error, store_id: u64) {
    if !ENABLED {
        return;
    }
    REGION_ERR
        .with_label_values(&[region_error_label(e), &store_id.to_string()])
        .inc();
}

// ---------------------------------------------------------------------------------------------
// Backoff.

// go: client-go retry.NewConfig L3
/// client-go backoff configs, by their metric label (`metrics/shortcuts.go`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BackoffType {
    // go: client-go tikv.BoTiKVRPC L1
    /// `BoTiKVRPC`: gRPC errors.
    TikvRpc,
    /// `BoTxnLockFast` (label `tikvLockFast`): waiting for a live lock on the read path.
    TikvLockFast,
    // go: client-go tikv.BoRegionMiss L1
    /// `BoRegionMiss`: region errors that need a region reload.
    RegionMiss,
    /// `BoRegionScheduling`: a region without a reachable leader or splitting/merging.
    RegionScheduling,
    /// `BoTiKVServerBusy` (label `serverBusy`).
    ServerBusy,
    /// `BoStaleCmd`.
    StaleCommand,
    /// `BoTxnNotFound`, whose metric is client-go's `BackoffHistogramEmpty` (label `""`).
    TxnNotFound,
    /// `BoMaxRegionNotInitialized`, whose metric is client-go's `BackoffHistogramEmpty` (label `""`).
    RegionNotInitialized,
    // go: client-go tikv.BoPDRPC L1
    /// `BoPDRPC` (label `pdRPC`): PD RPC failures or incomplete/leaderless region scans.
    // go: client-go retry.BoPDRPC L1
    PdRpc,
    /// `BoTiKVDiskFull` (label `tikvDiskFull`): TiKV reported disk full.
    // go: client-go retry.BoTiKVDiskFull L1
    DiskFull,
    /// `BoMaxTsNotSynced`, whose metric is client-go's `BackoffHistogramEmpty` (label `""`).
    // go: client-go retry.BoMaxTsNotSynced L1
    MaxTimestampNotSynced,
    /// `BoRegionRecoveryInProgress` (label `regionRecoveryInProgress`): region recovery in progress.
    // go: client-go retry.BoRegionRecoveryInProgress L1
    RegionRecoveryInProgress,
    /// `BoIsWitness` (label `isWitness`): target peer is a Raft witness.
    // go: client-go retry.BoIsWitness L1
    IsWitness,
}

pub(crate) const BACKOFF_COUNT: usize = BackoffType::IsWitness as usize + 1;

impl BackoffType {
    // go: client-go retry.Config.String L2
    /// client-go's config name (`config/retry/config.go:122-140`), which TiDB maps to an error:
    /// `tikvRPC` → `ErrTiKVServerTimeout`, `pdRPC` → `ErrPDServerTimeout`,
    /// `regionMiss` / `regionScheduling` → `ErrRegionUnavailable`,
    /// `regionNotInitialized` → `ErrRegionNotInitialized`,
    /// `tikvServerBusy` → `ErrTiKVServerBusy`, `staleCommand` → `ErrTiKVStaleCommand`,
    /// `txnLockFast` / `txnNotFound` → `ErrResolveLockTimeout`,
    /// `tikvDiskFull` → `ErrTiKVDiskFull`, `maxTsNotSynced` → `ErrTiKVMaxTimestampNotSynced`,
    /// `regionRecoveryInProgress` → `ErrRegionRecoveryInProgress`, `isWitness` → `ErrIsWitness`.
    pub fn go_config(self) -> &'static str {
        match self {
            BackoffType::TikvRpc => "tikvRPC",
            BackoffType::TikvLockFast => "txnLockFast",
            BackoffType::RegionMiss => "regionMiss",
            BackoffType::RegionScheduling => "regionScheduling",
            BackoffType::ServerBusy => "tikvServerBusy",
            BackoffType::StaleCommand => "staleCommand",
            BackoffType::TxnNotFound => "txnNotFound",
            BackoffType::RegionNotInitialized => "regionNotInitialized",
            BackoffType::PdRpc => "pdRPC",
            BackoffType::DiskFull => "tikvDiskFull",
            BackoffType::MaxTimestampNotSynced => "maxTsNotSynced",
            BackoffType::RegionRecoveryInProgress => "regionRecoveryInProgress",
            BackoffType::IsWitness => "isWitness",
        }
    }

    pub(crate) const ALL: [BackoffType; BACKOFF_COUNT] = [
        BackoffType::TikvRpc,
        BackoffType::TikvLockFast,
        BackoffType::RegionMiss,
        BackoffType::RegionScheduling,
        BackoffType::ServerBusy,
        BackoffType::StaleCommand,
        BackoffType::TxnNotFound,
        BackoffType::RegionNotInitialized,
        BackoffType::PdRpc,
        BackoffType::DiskFull,
        BackoffType::MaxTimestampNotSynced,
        BackoffType::RegionRecoveryInProgress,
        BackoffType::IsWitness,
    ];
}
const BACKOFF_LABELS: [&str; BACKOFF_COUNT] = [
    "tikvRPC",
    "tikvLockFast",
    "regionMiss",
    "regionScheduling",
    "serverBusy",
    "staleCommand",
    "",
    "",
    "pdRPC",
    "tikvDiskFull",
    "",
    "regionRecoveryInProgress",
    "isWitness",
];

static BACKOFF: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "tidb",
        "tikvclient",
        "backoff_seconds",
        "total backoff seconds of a single backoffer.",
        (0.0005, 2.0, 29),
        &["type"],
    )
});
// go: client-go metrics.initShortcuts L3
static BACKOFF_CHILDREN: LazyLock<Vec<Histogram>> = LazyLock::new(|| {
    BACKOFF_LABELS
        .iter()
        .map(|l| BACKOFF.with_label_values(&[l]))
        .collect()
});

/// The backoff to record for a region error (client-go `onRegionError`'s choice of config).
pub(crate) fn backoff_type_for_region_error(e: &errorpb::Error) -> BackoffType {
    if e.server_is_busy.is_some() {
        BackoffType::ServerBusy
    } else if e.stale_command.is_some() {
        BackoffType::StaleCommand
    } else if e.disk_full.is_some() {
        BackoffType::DiskFull
    } else if e.max_timestamp_not_synced.is_some() {
        BackoffType::MaxTimestampNotSynced
    } else if e.recovery_in_progress.is_some() {
        BackoffType::RegionRecoveryInProgress
    } else if e.is_witness.is_some() {
        BackoffType::IsWitness
    } else if e.not_leader.as_ref().is_some_and(|nl| nl.leader.is_none())
        || e.read_index_not_ready.is_some()
        || e.proposal_in_merging_mode.is_some()
    {
        BackoffType::RegionScheduling
    } else if e.region_not_initialized.is_some() {
        BackoffType::RegionNotInitialized
    } else {
        BackoffType::RegionMiss
    }
}

/// Record `delay` in the backoff histogram (client-go `Backoffer.BackoffWithCfgAndMaxSleep`
/// observes each sleep; `"backoff"` debug logging happens in `backoff.rs` with `base`, `sleep`,
/// `attempts`).
pub(crate) fn backoff(t: BackoffType, delay: Duration) {
    if !ENABLED {
        return;
    }
    BACKOFF_CHILDREN[t as usize].observe(delay.as_secs_f64());
}

// ---------------------------------------------------------------------------------------------
// Region cache.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum RegionCacheOp {
    /// A key's region was not cached and was loaded from PD.
    GetRegionWhenMiss,
    GetRegionById,
    GetStore,
    ScanRegions,
    BatchScanRegions,
    /// An entry was dropped (only counted with `ok`).
    InvalidateRegionFromCache,
}

const REGION_CACHE_LABELS: [&str; 6] = [
    "get_region_when_miss",
    "get_region_by_id",
    "get_store",
    "scan_regions",
    "batch_scan_regions",
    "invalidate_region_from_cache",
];

static REGION_CACHE_OPS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "region_cache_operations_total",
        "Counter of region cache.",
        &["type", "result"],
    )
});
/// `[ok, err][op]`.
static REGION_CACHE_CHILDREN: [[OnceLock<IntCounter>; 6]; 2] =
    [const { [const { OnceLock::new() }; 6] }; 2];

static LOAD_REGION_CACHE: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "tidb",
        "tikvclient",
        "load_region_cache_seconds",
        "Load region information duration",
        (0.0001, 2.0, 20),
        &["type"],
    )
});
static LOAD_REGION_CHILDREN: [OnceLock<Histogram>; 5] = [const { OnceLock::new() }; 5];

/// A region cache operation finished (client-go `RegionCacheCounterWith*`).
pub(crate) fn region_cache(op: RegionCacheOp, ok: bool) {
    if !ENABLED {
        return;
    }
    REGION_CACHE_CHILDREN[usize::from(!ok)][op as usize]
        .get_or_init(|| {
            REGION_CACHE_OPS.with_label_values(&[
                REGION_CACHE_LABELS[op as usize],
                if ok { "ok" } else { "err" },
            ])
        })
        .inc();
}

/// Loading region or store information from PD took `d` (client-go
/// `LoadRegionCacheHistogram*`, observed on success).
pub(crate) fn load_region(op: RegionCacheOp, d: Duration) {
    if !ENABLED || op == RegionCacheOp::InvalidateRegionFromCache {
        return;
    }
    LOAD_REGION_CHILDREN[op as usize]
        .get_or_init(|| LOAD_REGION_CACHE.with_label_values(&[REGION_CACHE_LABELS[op as usize]]))
        .observe(d.as_secs_f64());
}

// ---------------------------------------------------------------------------------------------
// Lock resolver.

/// client-go `LockResolverCountWith*`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum LockAction {
    /// `ResolveLocks` with at least one lock.
    Resolve,
    /// A lock whose transaction is finished (committed / rolled back) or expired.
    Expired,
    /// A lock of a live transaction.
    NotExpired,
    /// The caller has to wait for live locks.
    WaitExpired,
    /// `CheckTxnStatus` sent.
    QueryTxnStatus,
    QueryTxnStatusCommitted,
    QueryTxnStatusRolledBack,
    /// `CheckSecondaryLocks` sent.
    QueryCheckSecondaryLocks,
    /// `ResolveLock` sent.
    QueryResolveLocks,
    /// A lite `ResolveLock` (one key) sent.
    ResolveLockLite,
    /// An expired async-commit lock's transaction is being resolved.
    ResolveAsyncCommit,
    /// Locks of several transactions resolved in one request (GC path).
    BatchResolve,
}

const LOCK_LABELS: [&str; 12] = [
    "resolve",
    "expired",
    "not_expired",
    "wait_expired",
    "query_txn_status",
    "query_txn_status_committed",
    "query_txn_status_rolled_back",
    "query_check_secondary_locks",
    "query_resolve_locks",
    "query_resolve_lock_lite",
    "resolve_async_commit",
    "batch_resolve",
];

static LOCK_RESOLVER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "lock_resolver_actions_total",
        "Counter of lock resolver actions.",
        &["type"],
    )
});
static LOCK_CHILDREN: LazyLock<Vec<IntCounter>> = LazyLock::new(|| {
    LOCK_LABELS
        .iter()
        .map(|l| LOCK_RESOLVER.with_label_values(&[l]))
        .collect()
});

pub(crate) fn lock_resolver(a: LockAction) {
    if !ENABLED {
        return;
    }
    LOCK_CHILDREN[a as usize].inc();
}

// ---------------------------------------------------------------------------------------------
// Replica selector.

static REPLICA_SELECTOR_FAILURE: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "replica_selector_failure_counter",
        "Counter of the reason why the replica selector cannot yield a potential leader.",
        &["type"],
    )
});

/// Counts a replica selector failure with client-go's reason label (`exhausted`, `invalid` or
/// `stale_store`): `metrics.TiKVReplicaSelectorFailureCounter.WithLabelValues(reason).Inc()`.
pub fn replica_selector_failure(reason: &str) {
    if !ENABLED {
        return;
    }
    REPLICA_SELECTOR_FAILURE.with_label_values(&[reason]).inc();
}

// ---------------------------------------------------------------------------------------------
// Stale read (client-go metrics/metrics.go:803-825, metrics/shortcuts.go:341-350).

static STALE_READ_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "stale_read_counter",
        "Counter of stale read hit/miss",
        &["result"],
    )
});

static STALE_READ_REQ_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "stale_read_req_counter",
        "Counter of stale read requests",
        &["type"],
    )
});

static STALE_READ_BYTES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "stale_read_bytes",
        "Counter of stale read requests bytes",
        &["result", "direction"],
    )
});

static REQUEST_RETRY_TIMES: LazyLock<Histogram> = LazyLock::new(|| {
    let h = Histogram::with_opts(
        HistogramOpts::new(
            "request_retry_times",
            "Bucketed histogram of how many times a region request retries.",
        )
        .namespace("tidb")
        .subsystem("tikvclient")
        .buckets(vec![
            1.0, 2.0, 3.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0,
        ]),
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(h.clone()));
    h
});

/// How often a region request was sent again; one that was sent once is not counted
/// (client-go `SendReqCtx`, internal/locate/region_request.go:1412-1414).
pub(crate) fn request_retry_times(send_times: usize) {
    if ENABLED && send_times > 1 {
        REQUEST_RETRY_TIMES.observe((send_times - 1) as f64);
    }
}

// go: client-go metrics.initShortcuts L3
/// A region request that was still a stale read when it finished: `hit` if it was sent once,
/// `miss` if it took retries (client-go `SendReqCtx`, internal/locate/region_request.go:1415-1421).
pub(crate) fn stale_read_result(hit: bool) {
    if !ENABLED {
        return;
    }
    STALE_READ_COUNTER
        .with_label_values(&[if hit { "hit" } else { "miss" }])
        .inc();
}

// go: client-go client.networkCollector.onReq L2
// go: client-go client.networkCollector.onResp L2
/// The traffic of one RPC sent with `Context.stale_read` (client-go `networkCollector`,
/// internal/client/metrics_collector.go:51-79): request count and bytes out, and bytes in when
/// a response came back. Sizes are the encoded protobuf sizes (`req.GetSize()` /
/// `resp.GetSize()`), computed only for a stale read. The fork does not resolve the access
/// location (client-go `req.AccessLocation`, set only with a `zone` label configured), so all
/// traffic counts as `local`, as client-go counts `AccessUnknown`.
pub(crate) fn stale_read_traffic(
    ctx: Option<&kvrpcpb::Context>,
    req_size: impl FnOnce() -> usize,
    resp_size: impl FnOnce() -> Option<usize>,
) {
    if !ENABLED || !ctx.is_some_and(|c| c.stale_read) {
        return;
    }
    let req_size = req_size();
    if req_size > 0 {
        STALE_READ_BYTES
            .with_label_values(&["local", "out"])
            .inc_by(req_size as u64);
        STALE_READ_REQ_COUNTER.with_label_values(&["local"]).inc();
    }
    if let Some(size) = resp_size().filter(|&size| size > 0) {
        STALE_READ_BYTES
            .with_label_values(&["local", "in"])
            .inc_by(size as u64);
    }
}

// ---------------------------------------------------------------------------------------------
// Oracle / SafeTS.

static VALIDATE_READ_TS_FROM_PD: LazyLock<IntCounter> = LazyLock::new(|| {
    let c = IntCounter::with_opts(
        Opts::new(
            "validate_read_ts_from_pd_count",
            "Counter of validating read ts by getting a timestamp from PD",
        )
        .namespace("tidb")
        .subsystem("tikvclient"),
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(c.clone()));
    c
});

static LOW_RESOLUTION_TSO_UPDATE_INTERVAL: LazyLock<Gauge> = LazyLock::new(|| {
    let g = Gauge::with_opts(
        Opts::new(
            "low_resolution_tso_update_interval_seconds",
            "The working update interval for the low resolution TSO.",
        )
        .namespace("tidb")
        .subsystem("tikvclient"),
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(g.clone()));
    g
});

static SAFE_TS_UPDATE: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "safets_update_counter",
        "Counter of tikv safe_ts being updated.",
        &["result", "store"],
    )
});

static MIN_SAFE_TS_GAP: LazyLock<GaugeVec> = LazyLock::new(|| {
    let g = GaugeVec::new(
        Opts::new(
            "min_safets_gap_seconds",
            "The minimal (non-zero) SafeTS gap for each store.",
        )
        .namespace("tidb")
        .subsystem("tikvclient"),
        &["store"],
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(g.clone()));
    g
});

// ---------------------------------------------------------------------------------------------
// Read SLI (client-go `metrics.ObserveReadSLI`, subsystem `sli` "to make it compatible with TiDB").

fn sli_histogram(name: &str, help: &str, buckets: (f64, f64, usize)) -> Histogram {
    let h = Histogram::with_opts(
        HistogramOpts::new(name, help)
            .namespace("tidb")
            .subsystem("sli")
            .buckets(exponential_buckets(buckets.0, buckets.1, buckets.2).expect("buckets")),
    )
    .expect("valid metric");
    let _ = prometheus::register(Box::new(h.clone()));
    h
}

// go: client-go metrics.initMetrics L3
static SMALL_READ_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    sli_histogram(
        "tikv_small_read_duration",
        "Read time of TiKV small read.",
        (0.0005, 2.0, 28),
    )
});

static READ_THROUGHPUT: LazyLock<Histogram> = LazyLock::new(|| {
    sli_histogram(
        "tikv_read_throughput",
        "Read throughput of TiKV read in Bytes/s.",
        (1024.0, 2.0, 13),
    )
});

/// client-go `smallTxnReadRow` / `smallTxnReadSize`.
const SMALL_READ_ROWS: u64 = 20;
const SMALL_READ_BYTES: f64 = 1024.0 * 1024.0;

// go: client-go metrics.ObserveReadSLI L1
/// One TiKV read returned `read_keys` keys and `read_size` bytes in `read_time` seconds of TiKV
/// read wall time: a small read (at most 20 keys and under 1 MiB) observes its duration, any
/// other its throughput. Nothing is observed when either `read_keys` or `read_time` is zero.
pub fn observe_read_sli(read_keys: u64, read_time: f64, read_size: f64) {
    if ENABLED {
        observe_read_sli_into(
            &SMALL_READ_DURATION,
            &READ_THROUGHPUT,
            read_keys,
            read_time,
            read_size,
        );
    }
}

fn observe_read_sli_into(
    small_read_duration: &Histogram,
    read_throughput: &Histogram,
    read_keys: u64,
    read_time: f64,
    read_size: f64,
) {
    if read_keys == 0 || read_time == 0.0 {
        return;
    }
    if read_keys <= SMALL_READ_ROWS && read_size < SMALL_READ_BYTES {
        small_read_duration.observe(read_time);
    } else {
        read_throughput.observe(read_size / read_time);
    }
}

// go: client-go txnsnapshot.KVSnapshot.get L2
// go: client-go txnsnapshot.collectBatchGetResponseData L2
/// The read SLI of a snapshot `GetResponse` or `BatchGetResponse`, observed where client-go
/// observes it: when the response carries `ExecDetailsV2` and is one client-go reads (see
/// [`crate::util::exec_details::snapshot_read_details`]). As in client-go, a `Get` counts the
/// length of its value in bytes as its key count (`len(cmdGetResp.Value)`), a `BatchGet` its
/// pairs.
pub(crate) fn snapshot_read_sli(resp: &dyn std::any::Any) {
    if !ENABLED {
        return;
    }
    if let Some((read_keys, read_time, read_size)) = snapshot_read_sli_inputs(resp) {
        observe_read_sli(read_keys, read_time, read_size);
    }
}

/// `(read_keys, read_time, read_size)` client-go passes to `ObserveReadSLI` for `resp`.
fn snapshot_read_sli_inputs(resp: &dyn std::any::Any) -> Option<(u64, f64, f64)> {
    let (details, read_keys) = crate::util::exec_details::snapshot_read_details(resp)?;
    let read_time = if let Some(t) = details.time_detail_v2.as_ref() {
        t.kv_read_wall_time_ns as f64 / 1_000_000_000.0
    } else if let Some(t) = details.time_detail.as_ref() {
        t.kv_read_wall_time_ms as f64 / 1000.0
    } else {
        0.0
    };
    let read_size = details
        .scan_detail_v2
        .as_ref()
        .map_or(0, |s| s.processed_versions_size) as f64;
    Some((read_keys, read_time, read_size))
}

/// Singleflight `validate_read_ts` issued a PD timestamp RPC (client-go `TiKVValidateReadTSFromPDCount`).
pub(crate) fn validate_read_ts_from_pd() {
    if ENABLED {
        VALIDATE_READ_TS_FROM_PD.inc();
    }
}

/// Configured low-resolution TSO update interval changed (client-go `TiKVLowResolutionTSOUpdateIntervalSecondsGauge`).
pub(crate) fn low_resolution_tso_update_interval(interval: Duration) {
    if ENABLED {
        LOW_RESOLUTION_TSO_UPDATE_INTERVAL.set(interval.as_secs_f64());
    }
}

/// Store `safe_ts` update outcome for `store_id` (`"success"`, `"skip"`, or `"fail"`).
pub(crate) fn safe_ts_update(result: &str, store_id: u64) {
    if ENABLED {
        let store = store_id.to_string();
        SAFE_TS_UPDATE.with_label_values(&[result, &store]).inc();
    }
}

/// Gap between wall clock now and `store_id`'s latest `safe_ts` (client-go `TiKVMinSafeTSGapSeconds`).
pub(crate) fn min_safe_ts_gap_seconds(store_id: u64, safe_ts: u64) {
    if !ENABLED {
        return;
    }
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64() * 1000.0);
    let safe_ms = (safe_ts >> 18) as f64;
    let gap_secs = (now_ms - safe_ms) / 1000.0;
    let store = store_id.to_string();
    MIN_SAFE_TS_GAP.with_label_values(&[&store]).set(gap_secs);
}

// ---------------------------------------------------------------------------------------------
// PD client.

/// pd/client `cmdDuration` / `cmdFailedDuration` types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PdCmd {
    /// Time a caller waited in `Wait()` for its timestamp.
    Wait,
    /// A timestamp, from request to result.
    Tso,
    /// Time between requesting a timestamp and starting to wait for it.
    TsoAsyncWait,
    GetRegion,
    GetPrevRegion,
    GetRegionById,
    GetStore,
    GetAllStores,
    UpdateGcSafePoint,
    LoadKeyspace,
    ScanRegions,
    BatchScanRegions,
}

const PD_CMD_COUNT: usize = PdCmd::BatchScanRegions as usize + 1;
const PD_CMD_LABELS: [&str; PD_CMD_COUNT] = [
    "wait",
    "tso",
    "tso_async_wait",
    "get_region",
    "get_prev_region",
    "get_region_byid",
    "get_store",
    "get_all_stores",
    "update_gc_safe_point",
    "load_keyspace",
    "scan_regions",
    "batch_scan_regions",
];

static PD_CMD: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "pd_client",
        "cmd",
        "handle_cmds_duration_seconds",
        "Bucketed histogram of processing time (s) of handled success cmds.",
        (0.0005, 2.0, 13),
        &["type"],
    )
});
static PD_CMD_FAILED: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "pd_client",
        "cmd",
        "handle_failed_cmds_duration_seconds",
        "Bucketed histogram of processing time (s) of failed handled cmds.",
        (0.0005, 2.0, 13),
        &["type"],
    )
});
static PD_CMD_CHILDREN: LazyLock<Vec<Histogram>> = LazyLock::new(|| {
    PD_CMD_LABELS
        .iter()
        .map(|l| PD_CMD.with_label_values(&[l]))
        .collect()
});
static PD_CMD_FAILED_CHILDREN: [OnceLock<Histogram>; PD_CMD_COUNT] =
    [const { OnceLock::new() }; PD_CMD_COUNT];

static PD_REQUEST: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        "pd_client",
        "request",
        "handle_requests_duration_seconds",
        "Bucketed histogram of processing time (s) of handled requests.",
        (0.0005, 2.0, 13),
        &["type"],
    )
});
static PD_REQUEST_TSO: LazyLock<Histogram> =
    LazyLock::new(|| PD_REQUEST.with_label_values(&["tso"]));
static PD_REQUEST_TSO_FAILED: LazyLock<Histogram> =
    LazyLock::new(|| PD_REQUEST.with_label_values(&["tso-failed"]));

/// A PD command finished after `d`: successes in `handle_cmds_duration_seconds`, failures in
/// `handle_failed_cmds_duration_seconds`.
pub fn pd_cmd(cmd: PdCmd, d: Duration, ok: bool) {
    if !ENABLED {
        return;
    }
    if ok {
        PD_CMD_CHILDREN[cmd as usize].observe(d.as_secs_f64());
    } else {
        PD_CMD_FAILED_CHILDREN[cmd as usize]
            .get_or_init(|| PD_CMD_FAILED.with_label_values(&[PD_CMD_LABELS[cmd as usize]]))
            .observe(d.as_secs_f64());
    }
}

/// A timestamp future was waited for (pd/client `tso.Request.Wait`): `async_wait` from the
/// request to the start of the wait (`tso_async_wait`), `wait` the wait itself. The request's
/// own `tso` duration is recorded by the client when the timestamp arrives.
pub fn tso_wait(async_wait: Duration, wait: Duration) {
    pd_cmd(PdCmd::TsoAsyncWait, async_wait, true);
    pd_cmd(PdCmd::Wait, wait, true);
}

/// One TSO batch round trip on the stream (pd/client `tsoStream`: `requestDurationTSO`).
pub(crate) fn pd_request_tso(d: Duration, ok: bool) {
    if !ENABLED {
        return;
    }
    if ok {
        PD_REQUEST_TSO.observe(d.as_secs_f64());
    } else {
        PD_REQUEST_TSO_FAILED.observe(d.as_secs_f64());
    }
}

// go: client-go metrics.TiKVStoreLimitErrorCounter L1
static STORE_LIMIT_TOKEN_ERROR: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "tidb",
        "tikvclient",
        "get_store_limit_token_error",
        "store token is up to the limit, probably because one of the stores is the hotspot or unavailable",
        &["address", "store"],
    )
});

// go: client-go locate.RegionRequestSender.getStoreToken L1
/// One request rejected because the target TiKV store reached `tidb_store_limit`.
pub(crate) fn store_limit_token_error(addr: &str, store_id: u64) {
    if !ENABLED {
        return;
    }
    let store = store_id.to_string();
    STORE_LIMIT_TOKEN_ERROR
        .with_label_values(&[addr, &store])
        .inc();
}

// go: client-go metrics.RegisterMetrics L3
/// Register every family and the children Go creates at start-up, so a scrape shows them
/// before any request (and the dashboard lists them). No-op without `client-go-metrics`.
pub fn register() {
    if !ENABLED {
        return;
    }
    LazyLock::force(&REQUEST_SECONDS);
    LazyLock::force(&RPC_NET_LATENCY);
    // No child at start-up: client-go creates one per request source on its first RPC.
    LazyLock::force(&SOURCE_REQUEST_SECONDS);
    LazyLock::force(&REGION_ERR);
    LazyLock::force(&BATCH_PENDING_REQUESTS);
    LazyLock::force(&BATCH_REQUESTS);
    LazyLock::force(&BATCH_WAIT_OVERLOAD);
    LazyLock::force(&BATCH_NO_AVAILABLE_CONNECTION);
    LazyLock::force(&BATCH_CLIENT_UNAVAILABLE);
    LazyLock::force(&REQUEST_RETRY_TIMES);
    LazyLock::force(&BACKOFF_CHILDREN);
    for op in [
        RegionCacheOp::GetRegionWhenMiss,
        RegionCacheOp::GetRegionById,
        RegionCacheOp::GetStore,
        RegionCacheOp::ScanRegions,
        RegionCacheOp::BatchScanRegions,
    ] {
        REGION_CACHE_OPS.with_label_values(&[REGION_CACHE_LABELS[op as usize], "ok"]);
        REGION_CACHE_OPS.with_label_values(&[REGION_CACHE_LABELS[op as usize], "err"]);
        LOAD_REGION_CACHE.with_label_values(&[REGION_CACHE_LABELS[op as usize]]);
    }
    REGION_CACHE_OPS.with_label_values(&["invalidate_region_from_cache", "ok"]);
    LazyLock::force(&LOCK_CHILDREN);
    // `tidb_tikvclient_replica_selector_failure_counter` gets no child here: client-go creates
    // one only when a replica selector fails (`replica_selector_failure`), so the family is
    // absent from the text output until then.
    LazyLock::force(&REPLICA_SELECTOR_FAILURE);
    // `tidb_tikvclient_get_store_limit_token_error` also creates children on demand per
    // `(address, store)` when a request hits `tidb_store_limit`.
    LazyLock::force(&STORE_LIMIT_TOKEN_ERROR);
    // client-go `initShortcuts` creates every stale read child at start-up.
    for result in ["hit", "miss"] {
        STALE_READ_COUNTER.with_label_values(&[result]);
    }
    for location in ["local", "cross-zone"] {
        STALE_READ_REQ_COUNTER.with_label_values(&[location]);
        for direction in ["in", "out"] {
            STALE_READ_BYTES.with_label_values(&[location, direction]);
        }
    }
    LazyLock::force(&SMALL_READ_DURATION);
    LazyLock::force(&READ_THROUGHPUT);
    LazyLock::force(&VALIDATE_READ_TS_FROM_PD);
    LazyLock::force(&LOW_RESOLUTION_TSO_UPDATE_INTERVAL);
    LazyLock::force(&SAFE_TS_UPDATE);
    LazyLock::force(&MIN_SAFE_TS_GAP);
    LazyLock::force(&PD_CMD_CHILDREN);
    // pd/client creates the failure children of these commands at start-up too.
    for cmd in [
        PdCmd::Tso,
        PdCmd::GetRegion,
        PdCmd::GetPrevRegion,
        PdCmd::GetRegionById,
        PdCmd::GetStore,
        PdCmd::GetAllStores,
        PdCmd::UpdateGcSafePoint,
        PdCmd::LoadKeyspace,
        PdCmd::ScanRegions,
        PdCmd::BatchScanRegions,
    ] {
        PD_CMD_FAILED_CHILDREN[cmd as usize]
            .get_or_init(|| PD_CMD_FAILED.with_label_values(&[PD_CMD_LABELS[cmd as usize]]));
    }
    LazyLock::force(&PD_REQUEST_TSO);
    LazyLock::force(&PD_REQUEST_TSO_FAILED);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::kvrpcpb;

    #[test]
    fn region_error_labels_follow_client_go() {
        let e = errorpb::Error {
            not_leader: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "not_leader");
        assert_eq!(
            backoff_type_for_region_error(&e),
            BackoffType::RegionScheduling
        );
        let e = errorpb::Error {
            server_is_busy: Some(errorpb::ServerIsBusy {
                reason: "deadline is exceeded".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "deadline_exceeded");
        assert_eq!(backoff_type_for_region_error(&e), BackoffType::ServerBusy);
        assert_eq!(region_error_label(&errorpb::Error::default()), "unknown");

        let e = errorpb::Error {
            read_index_not_ready: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "read_index_not_ready");
        assert_eq!(
            backoff_type_for_region_error(&e),
            BackoffType::RegionScheduling
        );

        let e = errorpb::Error {
            proposal_in_merging_mode: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "proposal_in_merging_mode");
        assert_eq!(
            backoff_type_for_region_error(&e),
            BackoffType::RegionScheduling
        );

        let e = errorpb::Error {
            region_not_initialized: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "region_not_initialized");
        assert_eq!(
            backoff_type_for_region_error(&e),
            BackoffType::RegionNotInitialized
        );
        assert_eq!(
            BackoffType::RegionNotInitialized.go_config(),
            "regionNotInitialized"
        );
        assert_eq!(
            BackoffType::RegionScheduling.go_config(),
            "regionScheduling"
        );

        let e = errorpb::Error {
            key_not_in_region: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "key_not_in_region");
        assert_eq!(backoff_type_for_region_error(&e), BackoffType::RegionMiss);

        let e = errorpb::Error {
            flashback_in_progress: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "flashback_in_progress");

        let e = errorpb::Error {
            flashback_not_prepared: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&e), "flashback_not_prepared");
    }

    #[test]
    fn read_sli_splits_small_reads_from_throughput_like_client_go() {
        let small = Histogram::with_opts(HistogramOpts::new("s", "s")).unwrap();
        let tp = Histogram::with_opts(HistogramOpts::new("t", "t")).unwrap();
        // Nothing without keys or without read time.
        observe_read_sli_into(&small, &tp, 0, 0.5, 10.0);
        observe_read_sli_into(&small, &tp, 3, 0.0, 10.0);
        assert_eq!((small.get_sample_count(), tp.get_sample_count()), (0, 0));
        // At most 20 keys and under 1 MiB: a small read, its duration observed.
        observe_read_sli_into(&small, &tp, 20, 0.25, 1024.0 * 1024.0 - 1.0);
        assert_eq!(
            (small.get_sample_count(), small.get_sample_sum()),
            (1, 0.25)
        );
        // 21 keys, or 1 MiB: throughput in bytes per second.
        observe_read_sli_into(&small, &tp, 21, 0.5, 4096.0);
        observe_read_sli_into(&small, &tp, 1, 2.0, 1024.0 * 1024.0);
        assert_eq!(small.get_sample_count(), 1);
        assert_eq!(tp.get_sample_count(), 2);
        assert_eq!(tp.get_sample_sum(), 8192.0 + 524_288.0);
    }

    #[test]
    fn snapshot_read_sli_inputs_follow_client_go() {
        let details = |ns: u64, ms: u64, size: u64| kvrpcpb::ExecDetailsV2 {
            time_detail_v2: (ns > 0).then(|| kvrpcpb::TimeDetailV2 {
                kv_read_wall_time_ns: ns,
                ..Default::default()
            }),
            time_detail: (ms > 0).then(|| kvrpcpb::TimeDetail {
                kv_read_wall_time_ms: ms,
                ..Default::default()
            }),
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                processed_versions_size: size,
                ..Default::default()
            }),
            ..Default::default()
        };
        // Get: the value's length in bytes is the key count (client-go `len(cmdGetResp.Value)`),
        // and TimeDetailV2 wins over TimeDetail.
        let get = kvrpcpb::GetResponse {
            value: b"abcde".to_vec(),
            exec_details_v2: Some(Box::new(details(250_000_000, 9_000, 77))),
            ..Default::default()
        };
        assert_eq!(snapshot_read_sli_inputs(&get), Some((5, 0.25, 77.0)));
        // BatchGet: the pair count; TimeDetail (ms) when there is no TimeDetailV2.
        let batch = kvrpcpb::BatchGetResponse {
            pairs: vec![Default::default(); 3],
            exec_details_v2: Some(Box::new(details(0, 1_500, 4_096))),
            ..Default::default()
        };
        assert_eq!(snapshot_read_sli_inputs(&batch), Some((3, 1.5, 4096.0)));
        // A region error, a non-lock key error, or no ExecDetailsV2: client-go observes nothing.
        let region_err = kvrpcpb::GetResponse {
            region_error: Some(Default::default()),
            exec_details_v2: Some(Box::new(details(1, 0, 1))),
            ..Default::default()
        };
        assert_eq!(snapshot_read_sli_inputs(&region_err), None);
        let key_err = kvrpcpb::BatchGetResponse {
            error: Some(Default::default()),
            exec_details_v2: Some(Box::new(details(1, 0, 1))),
            ..Default::default()
        };
        assert_eq!(snapshot_read_sli_inputs(&key_err), None);
        assert_eq!(
            snapshot_read_sli_inputs(&kvrpcpb::GetResponse::default()),
            None
        );
        // Other responses are not snapshot reads.
        assert_eq!(
            snapshot_read_sli_inputs(&kvrpcpb::ScanResponse::default()),
            None
        );
    }

    #[cfg(feature = "client-go-metrics")]
    #[test]
    fn source_request_seconds_is_a_summary_per_request_source() {
        use prometheus::Encoder;
        register();
        // A store id no other test uses, so the children below are this test's alone.
        let store = 4_242_u64;
        let ctx = |source: &str, stale: bool| kvrpcpb::Context {
            request_source: source.to_owned(),
            stale_read: stale,
            ..Default::default()
        };
        let ms = Duration::from_millis;
        rpc(
            CmdType::Get,
            Some(&ctx("external_Select", false)),
            store,
            ms(10),
            0,
        );
        rpc(
            CmdType::Get,
            Some(&ctx("external_Select", false)),
            store,
            ms(30),
            0,
        );
        rpc(
            CmdType::Cop,
            Some(&ctx("internal_stats", true)),
            store,
            ms(5),
            0,
        );

        let families = prometheus::gather();
        let f = families
            .iter()
            .find(|f| f.get_name() == "tidb_tikvclient_source_request_seconds")
            .expect("family exposed after an RPC");
        assert_eq!(f.get_field_type(), prometheus::proto::MetricType::SUMMARY);

        let mut text = Vec::new();
        prometheus::TextEncoder::new()
            .encode(std::slice::from_ref(f), &mut text)
            .unwrap();
        let text = String::from_utf8(text).unwrap();
        assert!(
            text.contains("# TYPE tidb_tikvclient_source_request_seconds summary"),
            "{text}"
        );
        assert!(
            text.contains(
                "tidb_tikvclient_source_request_seconds_count{scope=\"false\",source=\"external_Select\",stale_read=\"false\",store=\"4242\",type=\"Get\"} 2"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "tidb_tikvclient_source_request_seconds_sum{scope=\"false\",source=\"external_Select\",stale_read=\"false\",store=\"4242\",type=\"Get\"} 0.04"
            ),
            "{text}"
        );
        // The first request of a source also creates client-go's three static children at 0
        // (`deriveRPCMetrics`), whatever the source.
        for (source, cmd) in [
            ("external_Select", "BatchGet"),
            ("external_Select", "Cop"),
            ("internal_stats", "Get"),
        ] {
            let line = format!(
                "tidb_tikvclient_source_request_seconds_count{{scope=\"false\",source=\"{source}\",stale_read=\"false\",store=\"4242\",type=\"{cmd}\"}} 0"
            );
            assert!(text.contains(&line), "{line} missing in {text}");
        }
        // An `internal` source is labelled `scope="true"` (client-go `IsInternalRequest`).
        assert!(
            text.contains(
                "tidb_tikvclient_source_request_seconds_count{scope=\"true\",source=\"internal_stats\",stale_read=\"true\",store=\"4242\",type=\"Cop\"} 1"
            ),
            "{text}"
        );
    }

    #[cfg(feature = "client-go-metrics")]
    #[test]
    fn request_seconds_takes_stale_read_and_scope_from_the_request() {
        use prometheus::Encoder;
        register();
        let ctx = |source: &str, stale: bool| kvrpcpb::Context {
            request_source: source.to_owned(),
            stale_read: stale,
            ..Default::default()
        };
        // Store ids no other test uses: one on the cached path, one on the label path.
        for store in [1_003_u64, 4_343] {
            // TiKV reports 1 ms of wall time, so each RPC also observes network latency.
            let wall = 1_000_000;
            let elapsed = Duration::from_millis(4);
            rpc(
                CmdType::Get,
                Some(&ctx("internal_gc", false)),
                store,
                elapsed,
                wall,
            );
            rpc(
                CmdType::Get,
                Some(&ctx("external_Select", true)),
                store,
                elapsed,
                wall,
            );

            let wanted = [
                "tidb_tikvclient_request_seconds",
                "tidb_tikvclient_rpc_net_latency_seconds",
            ];
            let picked: Vec<_> = prometheus::gather()
                .into_iter()
                .filter(|f| wanted.contains(&f.get_name()))
                .collect();
            let mut text = Vec::new();
            prometheus::TextEncoder::new()
                .encode(&picked, &mut text)
                .unwrap();
            let text = String::from_utf8(text).unwrap();
            for line in [
                // `internal_gc` is internal: scope="true" (client-go `IsInternalRequest`).
                format!("tidb_tikvclient_request_seconds_count{{scope=\"true\",stale_read=\"false\",store=\"{store}\",type=\"Get\"}} 1"),
                // A stale read: stale_read="true" (client-go `req.GetStaleRead()`).
                format!("tidb_tikvclient_request_seconds_count{{scope=\"false\",stale_read=\"true\",store=\"{store}\",type=\"Get\"}} 1"),
                // Net latency goes to the internal or external child by scope.
                format!("tidb_tikvclient_rpc_net_latency_seconds_count{{scope=\"true\",store=\"{store}\"}} 1"),
                format!("tidb_tikvclient_rpc_net_latency_seconds_count{{scope=\"false\",store=\"{store}\"}} 1"),
            ] {
                assert!(text.contains(&line), "{line} missing in {text}");
            }
        }
    }

    #[cfg(feature = "client-go-metrics")]
    #[test]
    fn only_requests_sent_again_count_as_retries() {
        let read = || {
            (
                REQUEST_RETRY_TIMES.get_sample_count(),
                REQUEST_RETRY_TIMES.get_sample_sum(),
            )
        };
        let (count, sum) = read();
        request_retry_times(0);
        request_retry_times(1);
        request_retry_times(1001);
        let (count_after, sum_after) = read();
        // Other tests send requests at the same time.
        assert!(count_after > count);
        assert!(sum_after >= sum + 1000.0);
    }

    #[cfg(feature = "client-go-metrics")]
    #[test]
    fn replica_selector_failure_family_appears_only_after_a_failure() {
        register();
        let family = || {
            prometheus::gather()
                .into_iter()
                .find(|f| f.get_name() == "tidb_tikvclient_replica_selector_failure_counter")
        };
        // As in client-go, the vector has no child until a replica selector fails, and the text
        // encoder leaves out a family with no series.
        assert!(family().is_none());
        replica_selector_failure("exhausted");
        let f = family().expect("family exposed after a failure");
        assert_eq!(f.get_metric().len(), 1);
        assert_eq!(f.get_metric()[0].get_label()[0].get_value(), "exhausted");
        assert_eq!(f.get_metric()[0].get_counter().get_value(), 1.0);
    }

    #[cfg(feature = "client-go-metrics")]
    #[test]
    fn stale_read_counters_follow_client_go() {
        register();
        // Every child exists from start-up (client-go `initShortcuts`).
        let names: Vec<_> = prometheus::gather()
            .into_iter()
            .filter(|f| f.get_name().starts_with("tidb_tikvclient_stale_read"))
            .map(|f| (f.get_name().to_owned(), f.get_metric().len()))
            .collect();
        assert!(names.contains(&("tidb_tikvclient_stale_read_counter".to_owned(), 2)));
        assert!(names.contains(&("tidb_tikvclient_stale_read_req_counter".to_owned(), 2)));
        assert!(names.contains(&("tidb_tikvclient_stale_read_bytes".to_owned(), 4)));

        // Other tests record too (one registry): compare deltas.
        let get = |v: &IntCounterVec, l: &[&str]| v.with_label_values(l).get();
        let (hit, miss) = (
            get(&STALE_READ_COUNTER, &["hit"]),
            get(&STALE_READ_COUNTER, &["miss"]),
        );
        stale_read_result(true);
        stale_read_result(false);
        assert!(get(&STALE_READ_COUNTER, &["hit"]) > hit);
        assert!(get(&STALE_READ_COUNTER, &["miss"]) > miss);

        let reqs = get(&STALE_READ_REQ_COUNTER, &["local"]);
        let out = get(&STALE_READ_BYTES, &["local", "out"]);
        let inb = get(&STALE_READ_BYTES, &["local", "in"]);
        let stale = kvrpcpb::Context {
            stale_read: true,
            ..Default::default()
        };
        stale_read_traffic(Some(&stale), || 7, || Some(11));
        assert!(get(&STALE_READ_REQ_COUNTER, &["local"]) > reqs);
        assert!(get(&STALE_READ_BYTES, &["local", "out"]) >= out + 7);
        assert!(get(&STALE_READ_BYTES, &["local", "in"]) >= inb + 11);
        // Not a stale read: the sizes are not even computed.
        stale_read_traffic(None, || unreachable!(), || unreachable!());
        stale_read_traffic(
            Some(&kvrpcpb::Context::default()),
            || unreachable!(),
            || unreachable!(),
        );
    }

    #[cfg(feature = "client-go-metrics")]
    #[test]
    fn records_under_client_go_names() {
        register();
        rpc(CmdType::Get, None, 1, Duration::from_micros(300), 100_000);
        rpc(CmdType::Cop, None, 5000, Duration::from_millis(2), 0);
        rpc(
            CmdType::MvccGetByKey,
            None,
            2,
            Duration::from_micros(250),
            0,
        );
        rpc(CmdType::StoreSafeTs, None, 3, Duration::from_micros(150), 0);
        validate_read_ts_from_pd();
        low_resolution_tso_update_interval(Duration::from_secs(2));
        safe_ts_update("success", 3);
        min_safe_ts_gap_seconds(3, 1 << 18);
        pd_cmd(PdCmd::Tso, Duration::from_micros(200), true);
        pd_cmd(PdCmd::GetPrevRegion, Duration::from_micros(150), true);
        pd_cmd(PdCmd::ScanRegions, Duration::from_micros(120), true);
        pd_cmd(PdCmd::BatchScanRegions, Duration::from_micros(130), true);
        region_cache(RegionCacheOp::ScanRegions, true);
        region_cache(RegionCacheOp::BatchScanRegions, true);
        load_region(RegionCacheOp::ScanRegions, Duration::from_micros(120));
        load_region(RegionCacheOp::BatchScanRegions, Duration::from_micros(130));
        tso_wait(Duration::ZERO, Duration::from_micros(100));
        assert_eq!(BackoffType::PdRpc.go_config(), "pdRPC");
        backoff(BackoffType::RegionScheduling, Duration::from_millis(2));
        backoff(BackoffType::RegionNotInitialized, Duration::from_millis(4));
        backoff(BackoffType::PdRpc, Duration::from_millis(250));
        let families = prometheus::gather();
        let find = |name: &str| families.iter().find(|f| f.get_name() == name);
        for name in [
            "tidb_tikvclient_request_seconds",
            "tidb_tikvclient_rpc_net_latency_seconds",
            "tidb_tikvclient_backoff_seconds",
            "tidb_tikvclient_region_cache_operations_total",
            "tidb_tikvclient_load_region_cache_seconds",
            "tidb_tikvclient_lock_resolver_actions_total",
            "tidb_sli_tikv_small_read_duration",
            "tidb_sli_tikv_read_throughput",
            "tidb_tikvclient_validate_read_ts_from_pd_count",
            "tidb_tikvclient_low_resolution_tso_update_interval_seconds",
            "tidb_tikvclient_safets_update_counter",
            "tidb_tikvclient_min_safets_gap_seconds",
            "pd_client_cmd_handle_cmds_duration_seconds",
            "pd_client_request_handle_requests_duration_seconds",
        ] {
            assert!(find(name).is_some(), "{name} not registered");
        }
        let req = find("tidb_tikvclient_request_seconds").unwrap();
        let labels: Vec<Vec<(String, String)>> = req
            .get_metric()
            .iter()
            .map(|m| {
                m.get_label()
                    .iter()
                    .map(|l| (l.get_name().to_owned(), l.get_value().to_owned()))
                    .collect()
            })
            .collect();
        let want = |t: &str, s: &str| {
            vec![
                ("scope".to_owned(), "false".to_owned()),
                ("stale_read".to_owned(), "false".to_owned()),
                ("store".to_owned(), s.to_owned()),
                ("type".to_owned(), t.to_owned()),
            ]
        };
        assert!(labels.contains(&want("Get", "1")), "{labels:?}");
        assert!(labels.contains(&want("Cop", "5000")), "{labels:?}");
        assert!(labels.contains(&want("MvccGetByKey", "2")), "{labels:?}");
        assert!(labels.contains(&want("StoreSafeTS", "3")), "{labels:?}");

        let pd_cmd_family = find("pd_client_cmd_handle_cmds_duration_seconds").unwrap();
        let has_get_prev = pd_cmd_family.get_metric().iter().any(|m| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == "type" && l.get_value() == "get_prev_region")
                && m.get_histogram().get_sample_count() >= 1
        });
        assert!(has_get_prev, "get_prev_region histogram sample missing");

        let bo_family = find("tidb_tikvclient_backoff_seconds").unwrap();
        let has_bo_label = |val: &str| {
            bo_family.get_metric().iter().any(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "type" && l.get_value() == val)
                    && m.get_histogram().get_sample_count() >= 1
            })
        };
        assert!(has_bo_label("regionScheduling"));
        assert!(has_bo_label("pdRPC"));
        assert!(has_bo_label(""));

        let before = STORE_LIMIT_TOKEN_ERROR
            .with_label_values(&["10.0.0.1:20160", "1"])
            .get();
        store_limit_token_error("10.0.0.1:20160", 1);
        assert_eq!(
            STORE_LIMIT_TOKEN_ERROR
                .with_label_values(&["10.0.0.1:20160", "1"])
                .get(),
            before + 1
        );
        let families = prometheus::gather();
        assert!(
            families
                .iter()
                .any(|f| f.get_name() == "tidb_tikvclient_get_store_limit_token_error"),
            "tidb_tikvclient_get_store_limit_token_error not registered"
        );
    }
}
